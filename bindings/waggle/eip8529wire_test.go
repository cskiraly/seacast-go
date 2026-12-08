package waggle_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/sukunrt/go-waggle/pb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
	"github.com/cskiraly/seacast-go/wire"
)

// woofType is an attached type in EIP-8529's format: its objectID is 0xa6, the group id and zeros, 48
// bytes in all, and its pieces are a chunk's index and data.
type woofType struct {
	mu   sync.Mutex
	dead map[seacast.GroupID]bool // groups no longer Live

	ignore      atomic.Bool  // Group answers ErrIgnore
	attach      atomic.Bool  // Write gives an attachment
	refuse      atomic.Bool  // Write writes nothing
	unofferable atomic.Bool  // Offerable answers false
	writes      atomic.Int32 // chunks written
	told        atomic.Int32 // Told calls
	parses      atomic.Int32 // Parse calls
	groups      atomic.Int32 // Group calls: a type's per-sender rules record there
	kept        atomic.Int32 // Take's keeps that ran: what a piece brings, recorded
	// onWrite, when set, runs once, inside the next Write: what another writer does meanwhile.
	onWrite atomic.Pointer[func()]
}

func newWoofType() *woofType { return &woofType{dead: map[seacast.GroupID]bool{}} }

const objectIDLen = 48

func objectIDOf(g seacast.GroupID) []byte {
	id := append([]byte{0xa6}, g...)
	return append(id, make([]byte, objectIDLen-len(id))...)
}

func (w *woofType) ObjectID(g seacast.GroupID) ([]byte, bool) { return objectIDOf(g), g.Valid() }

func (w *woofType) Parse(id, pieces []byte) error {
	w.parses.Add(1)
	if len(id) != objectIDLen || id[0] != 0xa6 || len(pieces) > 1024 {
		return wire.ErrViolation
	}
	return nil
}

func (w *woofType) Group(_ peer.ID, id []byte) (seacast.GroupID, error) {
	w.groups.Add(1)
	if w.ignore.Load() {
		return "", waggle.ErrIgnore
	}
	g := seacast.GroupID(id[1 : 1+len(aggregate(0)[0].Group)])
	if !g.Valid() {
		return "", wire.ErrViolation
	}
	return g, nil
}

func (w *woofType) Live(g seacast.GroupID) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return !w.dead[g]
}

func (w *woofType) kill(g seacast.GroupID, dead bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.dead[g] = dead
}

func (w *woofType) Write(_ peer.ID, c seacast.Chunk) (attachment, pieces []byte, ok bool) {
	w.writes.Add(1)
	if f := w.onWrite.Swap(nil); f != nil {
		(*f)()
	}
	if w.refuse.Load() {
		return nil, nil, false
	}
	if w.attach.Load() {
		attachment = []byte{1}
	}
	return attachment, append(binary.BigEndian.AppendUint32(nil, c.Index), c.Data...), true
}

func (w *woofType) Read(_ peer.ID, g seacast.GroupID, attachment, pieces []byte) (seacast.Chunk, bool, error) {
	if attachment != nil || len(pieces) < 4 {
		return seacast.Chunk{}, false, wire.ErrViolation
	}
	return seacast.Chunk{Group: g, Index: binary.BigEndian.Uint32(pieces), Data: slices.Clone(pieces[4:])}, true, nil
}

func (w *woofType) Take(p peer.ID, g seacast.GroupID, pieces []byte) (seacast.Chunk, bool, func(), error) {
	c, admit, err := w.Read(p, g, nil, pieces)
	if !admit {
		return c, false, nil, err
	}
	return c, true, func() { w.kept.Add(1) }, err
}

func (w *woofType) Offerable(seacast.GroupID) bool { return !w.unofferable.Load() }
func (w *woofType) Told(seacast.GroupID, peer.ID)  { w.told.Add(1) }
func (w *woofType) ChunkID(c seacast.Chunk) (string, error) {
	return string(c.Group) + string(binary.BigEndian.AppendUint32(nil, c.Index)), nil
}

// woofConfig is node i's config in EIP-8529's format, with w the aggregates' type.
func woofConfig(cfg *waggle.Config, w *woofType) {
	cfg.Types = []seacast.TypeID{typeAggregate}
	cfg.Attached = map[seacast.TypeID]waggle.Attached{typeAggregate: w}
	cfg.Driver.Node.Relations = false
	cfg.Driver.Registry = aggregatesOnly{}
	cfg.Wire = waggle.WireEIP8529
}

// woofBinding is a binding in EIP-8529's format that isn't run: its encode and decode alone.
func woofBinding(t *testing.T, rejects bool) (*waggle.Binding, *woofType) {
	t.Helper()
	w := newWoofType()
	cfg := waggle.Config{Driver: driver.Config{Node: seacasttest.NodeConfig()}}
	woofConfig(&cfg, w)
	cfg.EIP8529Rejects = rejects
	b, err := waggle.New(nil, nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return b, w
}

const peerP = peer.ID("p")

// md is an ObjectPieces about g with metadata {have, request} and, if chunk is set, chunk's pieces.
func md(g seacast.GroupID, have, request uint64, chunk ...uint32) *pb.ObjectPieces {
	op := &pb.ObjectPieces{ObjectID: objectIDOf(g), PiecesMetadata: waggle.Metadata{Have: have, Request: request}.Bytes()}
	for _, i := range chunk {
		op.Pieces = binary.BigEndian.AppendUint32(nil, i)
	}
	return op
}

// piece is an ObjectPieces about g that carries chunk i and no metadata.
func piece(g seacast.GroupID, i uint32) *pb.ObjectPieces {
	return &pb.ObjectPieces{ObjectID: objectIDOf(g), Pieces: binary.BigEndian.AppendUint32(nil, i)}
}

// TestEIP8529Metadata: seacast-woof's known answers, byte for byte. A ProofChunkMetadata is have and
// then request, eight bytes each, little-endian, so bit i is chunk i; 15 or 17 bytes don't read. The
// frame of objectID [7;48] with {have: 1, request: 2} and no pieces is 69 bytes in go-waggle's
// ObjectPieces (objectID field 2, piecesMetadata 3) behind its length.
func TestEIP8529Metadata(t *testing.T) {
	got := waggle.Metadata{Have: 1 | 1<<9, Request: 1 << 63}.Bytes()
	if want := []byte{1, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x80}; !bytes.Equal(got, want) {
		t.Errorf("metadata bytes %v, want %v", got, want)
	}
	if m, err := waggle.ParseMetadata(got); err != nil || m != (waggle.Metadata{Have: 1 | 1<<9, Request: 1 << 63}) {
		t.Errorf("read back %+v, %v", m, err)
	}
	for _, n := range []int{15, 17, 0} {
		if _, err := waggle.ParseMetadata(make([]byte, n)); !errors.Is(err, wire.ErrViolation) {
			t.Errorf("%d bytes read with %v, want a violation", n, err)
		}
	}
	id := bytes.Repeat([]byte{7}, 48)
	body, err := proto.Marshal(&pb.ObjectPieces{ObjectID: id, PiecesMetadata: waggle.Metadata{Have: 1, Request: 2}.Bytes()})
	if err != nil {
		t.Fatal(err)
	}
	frame := protowire.AppendVarint(nil, uint64(len(body)))
	frame = append(frame, body...)
	want := append([]byte{68, 0x12, 48}, id...)
	want = append(want, 0x1a, 16, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0)
	if len(frame) != 69 || !bytes.Equal(frame, want) {
		t.Errorf("frame %d bytes %x, want 69 bytes %x", len(frame), frame, want)
	}
}

// TestEIP8529Events: a message stands for its chunk first, then an offer and a holding of its have,
// then a WANT of its request, as seacast-woof maps a ProofChunkMetadata ({have: 0b11, request:
// 0b100}: an offer and a holding of {0, 1} and a WANT of {2}). A have of all 64 is complete. An empty
// field stands for nothing, and a message with neither stands for nothing.
func TestEIP8529Events(t *testing.T) {
	b, w := woofBinding(t, false)
	g := aggregate(1)[0].Group
	msgs, err := waggle.DecodeEIP(b, peerP, md(g, 0b11, 0b100, 3))
	if err != nil {
		t.Fatal(err)
	}
	want := []wire.Message{
		seacast.Chunk{Group: g, Index: 3, Data: []byte{}},
		wire.Have{Group: g, Bits: wire.Bits{0b11}, Offer: true},
		wire.Have{Group: g, Bits: wire.Bits{0b11}},
		wire.Want{Group: g, Bits: wire.Bits{0b100}},
	}
	if len(msgs) != len(want) {
		t.Fatalf("got %d messages %+v, want %d", len(msgs), msgs, len(want))
	}
	for k := range want {
		if !equalMessage(msgs[k], want[k]) {
			t.Errorf("message %d is %+v, want %+v", k, msgs[k], want[k])
		}
	}
	if w.told.Load() != 2 {
		t.Errorf("Told %d times, want 2: for the chunk and for the have", w.told.Load())
	}
	g2 := aggregate(2)[0].Group
	msgs, err = waggle.DecodeEIP(b, peerP, md(g2, ^uint64(0), 0))
	if err != nil || len(msgs) != 2 || !msgs[1].(wire.Have).Complete || msgs[0].(wire.Have).Complete {
		t.Errorf("a have of all 64: %+v, %v; want an offer and a complete holding", msgs, err)
	}
	g3 := aggregate(3)[0].Group
	if msgs, err := waggle.DecodeEIP(b, peerP, &pb.ObjectPieces{ObjectID: objectIDOf(g3)}); err != nil || len(msgs) != 0 {
		t.Errorf("a message with neither field: %+v, %v; want nothing", msgs, err)
	}
}

func equalMessage(a, b wire.Message) bool {
	switch a := a.(type) {
	case seacast.Chunk:
		c, ok := b.(seacast.Chunk)
		return ok && a.Group == c.Group && a.Index == c.Index && bytes.Equal(a.Data, c.Data)
	case wire.Have:
		h, ok := b.(wire.Have)
		return ok && a.Group == h.Group && bytes.Equal(a.Bits.Trim(), h.Bits.Trim()) && a.Offer == h.Offer &&
			a.Complete == h.Complete && a.ClaimAll == h.ClaimAll
	case wire.Want:
		x, ok := b.(wire.Want)
		return ok && a.Group == x.Group && bytes.Equal(a.Bits.Trim(), x.Bits.Trim()) && a.Standing == x.Standing &&
			a.Probe == x.Probe && a.Hops == x.Hops
	}
	return false
}

// TestEIP8529Shape: the whole message's shape is checked before anything is recorded. No objectID,
// metadata of other than 16 bytes, what the type's Parse refuses, or a group of another type is a
// violation, an id the type's Group ignores is dropped without one, and none of them counts as the
// peer's have or chunk. A message with no objectID never reaches the type, a malformed one never
// reaches its Group (where a type's per-sender rules record the sender's id), and none of them
// reaches its Told, which comes only after a Read without error.
func TestEIP8529Shape(t *testing.T) {
	b, w := woofBinding(t, false)
	g := aggregate(1)[0].Group
	other := seacast.NewGroupID(seacast.TypePayload, [32]byte{0xa9, 1}, 0)
	if _, err := waggle.DecodeEIP(b, peerP, &pb.ObjectPieces{PiecesMetadata: waggle.Metadata{Have: 1}.Bytes()}); !errors.Is(err, wire.ErrViolation) || w.parses.Load() != 0 {
		t.Errorf("no objectID: %v and %d Parse calls, want a violation and none", err, w.parses.Load())
	}
	for _, c := range []struct {
		name  string
		op    *pb.ObjectPieces
		group bool // it reaches the type's Group
	}{
		{"17 metadata bytes", &pb.ObjectPieces{ObjectID: objectIDOf(g), PiecesMetadata: make([]byte, 17)}, false},
		{"15 metadata bytes", &pb.ObjectPieces{ObjectID: objectIDOf(g), PiecesMetadata: make([]byte, 15)}, false},
		{"17 metadata bytes with a chunk", &pb.ObjectPieces{ObjectID: objectIDOf(g), PiecesMetadata: make([]byte, 17), Pieces: []byte{0, 0, 0, 1}}, false},
		{"an objectID of 47 bytes", &pb.ObjectPieces{ObjectID: objectIDOf(g)[:47], Pieces: []byte{0, 0, 0, 1}}, false},
		{"pieces past the bound", &pb.ObjectPieces{ObjectID: objectIDOf(g), Pieces: make([]byte, 1025)}, false},
		{"a group of another type", md(other, 0b1, 0), true},
		{"a piece the type can't read", &pb.ObjectPieces{ObjectID: objectIDOf(g), Pieces: []byte{1}}, true},
		{"chunk 64", piece(g, 64), true},
	} {
		before := w.groups.Load()
		if _, err := waggle.DecodeEIP(b, peerP, c.op); !errors.Is(err, wire.ErrViolation) {
			t.Errorf("%s: %v, want a violation", c.name, err)
		}
		if reached := w.groups.Load() != before; reached != c.group {
			t.Errorf("%s: reached the type's Group %v, want %v", c.name, reached, c.group)
		}
	}
	if n := w.told.Load(); n != 0 {
		t.Errorf("%d Told calls for malformed messages, want none", n)
	}
	w.ignore.Store(true)
	if _, err := waggle.DecodeEIP(b, peerP, md(g, 0b1, 0, 0)); !errors.Is(err, waggle.ErrIgnore) {
		t.Errorf("an ignored id: %v, want ErrIgnore", err)
	}
	w.ignore.Store(false)
	// Nothing above was recorded: a have of {1} alone drops no chunk, and chunk 0 is new.
	if _, err := waggle.DecodeEIP(b, peerP, md(g, 0b10, 0, 0)); err != nil {
		t.Errorf("after the dropped messages, a have of {1} with chunk 0: %v", err)
	}
}

// TestEIP8529Rejects: EIP-8529's REJECTs on one connection, each with its pass case: a have that
// drops a chunk announced before; a chunk the peer sent before; a request of a chunk in the same
// message's have, in an earlier have, sent before, or carried by the same message (sukunrt's
// md.Request&(md.Have|pa.announced|pa.sentBy)). With EIP8529Rejects each is a violation. By default
// those that depend on what came before are counted instead, and a repeated chunk is dropped; a
// request of a chunk the same message announces or carries is a violation either way.
func TestEIP8529Rejects(t *testing.T) {
	g := aggregate(1)[0].Group
	type counts struct{ shrunk, repeated, requested uint64 }
	for _, c := range []struct {
		name     string
		before   []*pb.ObjectPieces
		op       *pb.ObjectPieces
		violates bool   // with EIP8529Rejects
		self     bool   // a violation by default too
		counted  counts // by default
	}{
		{"a have that keeps every chunk", []*pb.ObjectPieces{md(g, 0b011, 0)}, md(g, 0b111, 0), false, false, counts{}},
		{"a have that drops a chunk", []*pb.ObjectPieces{md(g, 0b011, 0)}, md(g, 0b101, 0), true, false, counts{shrunk: 1}},
		{"a have-less chunk keeps the have", []*pb.ObjectPieces{md(g, 0b011, 0)}, piece(g, 5), false, false, counts{}},
		{"a new chunk", []*pb.ObjectPieces{piece(g, 1)}, piece(g, 2), false, false, counts{}},
		{"a chunk sent before", []*pb.ObjectPieces{piece(g, 1)}, piece(g, 1), true, false, counts{repeated: 1}},
		{"a request of chunks never named", []*pb.ObjectPieces{md(g, 0b1, 0, 1)}, md(g, 0b1, 0b100), false, false, counts{}},
		{"a request in its own have", nil, md(g, 0b11, 0b10), true, true, counts{}},
		{"a request of a chunk announced before, in its own have", []*pb.ObjectPieces{md(g, 0b100, 0)}, md(g, 0b100|0b1, 0b100), true, true, counts{}},
		{"a request of a chunk announced before, which its have drops", []*pb.ObjectPieces{md(g, 0b100, 0)}, md(g, 0b1, 0b100), true, false, counts{shrunk: 1, requested: 1}},
		{"a request of a chunk sent before", []*pb.ObjectPieces{piece(g, 2)}, md(g, 0, 0b100), true, false, counts{requested: 1}},
		{"a request of the chunk it carries", nil, md(g, 0, 0b1000, 3), true, true, counts{}},
	} {
		for _, rejects := range []bool{true, false} {
			b, w := woofBinding(t, rejects)
			for _, op := range c.before {
				if _, err := waggle.DecodeEIP(b, peerP, op); err != nil {
					t.Fatalf("%s: before: %v", c.name, err)
				}
			}
			kept := w.kept.Load()
			msgs, err := waggle.DecodeEIP(b, peerP, c.op)
			want := c.violates
			if !rejects {
				want = c.self
			}
			if got := errors.Is(err, wire.ErrViolation); got != want {
				t.Errorf("%s, EIP8529Rejects %t: %v, want a violation %t", c.name, rejects, err, want)
			}
			// What a piece brings (its header) is kept only with a message that stands and a chunk
			// the peer didn't send before.
			wantKept := len(c.op.GetPieces()) != 0 && err == nil && c.counted.repeated == 0
			if got := w.kept.Load() != kept; got != wantKept {
				t.Errorf("%s, EIP8529Rejects %t: the piece kept %t, want %t", c.name, rejects, got, wantKept)
			}
			n := b.EIP8529Counts()
			got := counts{n.Shrunk, n.Repeated, n.Requested}
			if rejects || err != nil {
				if got != (counts{}) {
					t.Errorf("%s, EIP8529Rejects %t: counted %+v, want none", c.name, rejects, got)
				}
				continue
			}
			if got != c.counted || n.ShrunkAcross+n.RepeatedAcross+n.RequestedAcross != 0 {
				t.Errorf("%s: counted %+v (%+v), want %+v on this connection", c.name, got, n, c.counted)
			}
			for _, m := range msgs {
				if _, ok := m.(seacast.Chunk); ok && c.counted.repeated != 0 {
					t.Errorf("%s: the repeated chunk was handed on", c.name)
				}
			}
		}
	}
}

// TestEIP8529AcrossReconnects: what a peer told and sent the node on an earlier connection is kept,
// but by default a have that drops a chunk of it, a chunk sent on it and a request of a chunk it
// named are counted as across, not violations (gattaca-com/pq-silver forgets a peer at each close).
// Such a chunk is dropped and the rest of the message stands. With EIP8529Rejects they are
// violations, as on one connection.
func TestEIP8529AcrossReconnects(t *testing.T) {
	g := aggregate(1)[0].Group
	for _, reject := range []bool{false, true} {
		b, _ := woofBinding(t, reject)
		// The earlier connection: a have of {1, 2} with chunk 1, then chunk 3.
		for _, op := range []*pb.ObjectPieces{md(g, 0b0110, 0, 1), piece(g, 3)} {
			if _, err := waggle.DecodeEIP(b, peerP, op); err != nil {
				t.Fatal(err)
			}
		}
		waggle.Reconnected(b, peerP)
		cases := []struct {
			name string
			op   *pb.ObjectPieces
			want int // messages, without the violation
		}{
			{"a have without chunk 1", md(g, 0b0100, 0), 2},
			{"chunk 1 again, with a have", md(g, 0b0110, 0, 1), 2},
			{"a request of chunk 3", md(g, 0b0110, 0b1000), 3},
		}
		for _, c := range cases {
			// Each case on a connection of its own: what it tells is the only thing on it.
			msgs, err := waggle.DecodeEIP(b, peerP, c.op)
			waggle.Reconnected(b, peerP)
			if reject {
				if !errors.Is(err, wire.ErrViolation) {
					t.Errorf("rejecting across reconnects, %s: %v, want a violation", c.name, err)
				}
				continue
			}
			if err != nil || len(msgs) != c.want {
				t.Errorf("%s across a reconnect: %d messages, %v; want %d and no violation", c.name, len(msgs), err, c.want)
			}
			for _, m := range msgs {
				if _, ok := m.(seacast.Chunk); ok {
					t.Errorf("%s: a chunk sent on an earlier connection was handed on", c.name)
				}
			}
		}
		if reject {
			continue
		}
		if n := b.EIP8529Counts(); n != (waggle.EIP8529Counts{ShrunkAcross: 1, RepeatedAcross: 1, RequestedAcross: 1}) {
			t.Errorf("counts %+v, want one of each across", n)
		}
		// On the same connection, the shrink is counted as on it.
		if _, err := waggle.DecodeEIP(b, peerP, md(g, 0b0110, 0)); err != nil {
			t.Fatal(err)
		}
		if _, err := waggle.DecodeEIP(b, peerP, md(g, 0b0100, 0)); err != nil {
			t.Errorf("a have that drops a chunk on its own connection: %v, want no violation", err)
		}
		if n := b.EIP8529Counts(); n.Shrunk != 1 || n.ShrunkAcross != 1 {
			t.Errorf("counts %+v, want the second shrink on its own connection", n)
		}
	}
}

// connTo is a network.Conn to p, which answers RemotePeer alone.
type connTo struct {
	network.Conn
	p peer.ID
}

func (c connTo) RemotePeer() peer.ID { return c.p }

// TestEIP8529ConnectionNotices: each of libp2p's notices that a connection to p opened or closed
// starts p's next connection, whatever connections are left (a replacement that came up before the
// old one closed, or overlapping ones); a notice about another peer changes nothing of p's. The
// counts tell the two apart: a chunk p sent again is counted as on its connection, or as across.
func TestEIP8529ConnectionNotices(t *testing.T) {
	g := aggregate(1)[0].Group
	for _, c := range []struct {
		name   string
		notice func(network.Notifiee, network.Network, network.Conn)
	}{
		{"opened", network.Notifiee.Connected},
		{"closed", network.Notifiee.Disconnected},
	} {
		b, _ := woofBinding(t, false)
		if _, err := waggle.DecodeEIP(b, peerP, piece(g, 1)); err != nil {
			t.Fatal(err)
		}
		c.notice(waggle.EIPNotifee(b), nil, connTo{p: "q"})
		if msgs, err := waggle.DecodeEIP(b, peerP, piece(g, 1)); err != nil || len(msgs) != 0 {
			t.Errorf("a connection to q %s, then p's chunk 1 again: %v, %v; want it dropped, with no violation", c.name, msgs, err)
		}
		if n := b.EIP8529Counts(); n.Repeated != 1 || n.RepeatedAcross != 0 {
			t.Errorf("a connection to q %s, then p's chunk 1 again: counted %+v, want repeated on p's connection", c.name, n)
		}
		c.notice(waggle.EIPNotifee(b), nil, connTo{p: peerP})
		if msgs, err := waggle.DecodeEIP(b, peerP, piece(g, 1)); err != nil || len(msgs) != 0 {
			t.Errorf("a connection to p %s, then chunk 1 again: %v, %v; want it dropped, with no violation", c.name, msgs, err)
		}
		if n := b.EIP8529Counts(); n.Repeated != 1 || n.RepeatedAcross != 1 {
			t.Errorf("a connection to p %s, then chunk 1 again: counted %+v, want repeated across", c.name, n)
		}
	}
}

// TestEIP8529HandOff: at its hand-off to Waggle, a message's metadata carries what p was told by then,
// so messages encoded in one order and handed in another never show p a have that shrank, nor a
// request of a chunk announced meanwhile. A chunk handed stays sent to p even if its batch then
// releases it. A message of a group past its deadline by its hand-off isn't handed.
func TestEIP8529HandOff(t *testing.T) {
	b, w := woofBinding(t, false)
	g := aggregate(1)[0].Group
	enc := func(m wire.Message) *pb.ObjectPieces {
		t.Helper()
		op, _, err := waggle.EncodeTo(b, peerP, m)
		if op == nil || err != nil {
			t.Fatalf("encode %+v: %v", m, err)
		}
		return op
	}
	handed := func(m wire.Message, op *pb.ObjectPieces) waggle.Metadata {
		t.Helper()
		if !waggle.HandOff(b, peerP, m, op) {
			t.Fatalf("%+v not handed", m)
		}
		md, err := waggle.ParseMetadata(op.GetPiecesMetadata())
		if err != nil {
			t.Fatal(err)
		}
		return md
	}
	small := enc(wire.Have{Group: g, Bits: wire.Bits{0b1}})   // {0}
	want := enc(wire.Want{Group: g, Bits: wire.Bits{0b1100}}) // have {0}, request {2, 3}
	big := enc(wire.Have{Group: g, Bits: wire.Bits{0b110}})   // {0, 1, 2}
	if md := handed(wire.Have{Group: g}, big); md != (waggle.Metadata{Have: 0b111}) {
		t.Errorf("the larger have, handed first: %+v", md)
	}
	if md := handed(wire.Want{Group: g}, want); md != (waggle.Metadata{Have: 0b111, Request: 0b1000}) {
		t.Errorf("the want, handed second: %+v, want the have told by then and chunk 2 no longer requested", md)
	}
	if md := handed(wire.Have{Group: g}, small); md != (waggle.Metadata{Have: 0b111}) {
		t.Errorf("the smaller have, handed last: %+v, want it no smaller than the one handed before", md)
	}
	// A want of chunks 6 and 7, and then chunk 6 encoded to p, which reserves it (the node came to
	// hold it meanwhile): the want, handed after, no longer requests 6.
	want67 := enc(wire.Want{Group: g, Bits: wire.Bits{0b1100_0000}})
	enc(seacast.Chunk{Group: g, Index: 6, Data: []byte("x")})
	if md := handed(wire.Want{Group: g}, want67); md != (waggle.Metadata{Have: 0b111, Request: 0b1000_0000}) {
		t.Errorf("the want, handed after chunk 6 was sent: %+v, want chunk 6 no longer requested", md)
	}
	c := seacast.Chunk{Group: g, Index: 4, Data: []byte("x")}
	if !waggle.HandOff(b, peerP, c, enc(c)) {
		t.Fatal("chunk 4 not handed")
	}
	waggle.Release(b, peerP, c)
	if op, _, _ := waggle.EncodeTo(b, peerP, c); op != nil {
		t.Error("chunk 4, handed to Waggle and then released by its batch, was written again")
	}
	late := seacast.Chunk{Group: g, Index: 5, Data: []byte("x")}
	op := enc(late)
	w.kill(g, true)
	if waggle.HandOff(b, peerP, late, op) {
		t.Error("chunk 5 was handed after its group's deadline")
	}
	enc(wire.Have{Group: aggregate(2)[0].Group, Bits: wire.Bits{0b1}}) // p's record outlives g
	waggle.Sweep(b)
	if h := waggle.Handed(b, peerP, g); h != 0 {
		t.Errorf("chunks %b of g still recorded as handed after g's end", h)
	}
}

// TestEIP8529HandOffOrder: a hand-off to p waits until the one before it has reached Waggle, so a have
// another sender writes meanwhile, larger, reaches Waggle after it, and p never sees a have shrink.
func TestEIP8529HandOffOrder(t *testing.T) {
	b, _ := woofBinding(t, false)
	g := aggregate(1)[0].Group
	var mu sync.Mutex
	var order []uint64 // the haves, in the order they reached Waggle
	sending := func(op *pb.ObjectPieces) func() {
		return func() {
			md, err := waggle.ParseMetadata(op.GetPiecesMetadata())
			if err != nil {
				t.Error(err)
			}
			mu.Lock()
			order = append(order, md.Have)
			mu.Unlock()
		}
	}
	small, _, _ := waggle.EncodeTo(b, peerP, wire.Have{Group: g, Bits: wire.Bits{0b1}})
	done := make(chan struct{})
	waggle.HandOffSending(b, peerP, wire.Have{Group: g}, small, func() {
		// While the first is in Waggle's SendMessage, another sender writes a larger have and
		// hands it off. It has to wait; this one waits for it 100 ms at most. On a busy machine the
		// second can start later than that, and a hand-off without the lock then passes too; the
		// lock's code never fails here.
		big, _, _ := waggle.EncodeTo(b, peerP, wire.Have{Group: g, Bits: wire.Bits{0b10}})
		go func() {
			waggle.HandOffSending(b, peerP, wire.Have{Group: g}, big, sending(big))
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(100 * time.Millisecond):
		}
		sending(small)()
	})
	<-done
	if want := []uint64{0b1, 0b11}; !slices.Equal(order, want) {
		t.Errorf("the haves reached Waggle as %b, want %b", order, want)
	}
}

// TestEIP8529SweepWaitsForHandOff: the sweep waits for a hand-off that passed its Live check, so it
// never drops a group's records while a message of the group goes to Waggle stamped from them; a
// later hand-off finds the group past its deadline.
func TestEIP8529SweepWaitsForHandOff(t *testing.T) {
	b, w := woofBinding(t, false)
	g := aggregate(1)[0].Group
	op, _, _ := waggle.EncodeTo(b, peerP, wire.Have{Group: g, Bits: wire.Bits{0b11}})
	swept := make(chan struct{})
	early := false
	waggle.HandOffSending(b, peerP, wire.Have{Group: g}, op, func() {
		w.kill(g, true) // the deadline passes while the have is in Waggle's SendMessage
		go func() {
			waggle.Sweep(b)
			close(swept)
		}()
		select {
		case <-swept:
			early = true
		case <-time.After(100 * time.Millisecond):
		}
	})
	<-swept
	if early {
		t.Error("the sweep dropped g's records while its have was being handed to Waggle")
	}
	if waggle.HandOff(b, peerP, wire.Have{Group: g}, op) {
		t.Error("a have of g was handed after the sweep")
	}
}

// TestEIP8529PastDeadlineAtHandOff: a chunk whose group ends while it waits for room is not written:
// its batch reports it skipped, and its reservation goes.
func TestEIP8529PastDeadlineAtHandOff(t *testing.T) {
	b, w := woofBinding(t, false)
	g := aggregate(1)[0].Group
	c := seacast.Chunk{Group: g, Index: 2, Data: []byte("x")}
	end := func() { w.kill(g, true) } // during the type's Write, after encode's own Live check
	w.onWrite.Store(&end)
	skipped, err := waggle.SendLive(b, peerP, []wire.Message{c})
	if err != nil || !slices.Equal(skipped, []int{0}) {
		t.Errorf("a chunk past its deadline at the hand-off: skipped %v, %v; want it skipped with no error", skipped, err)
	}
	w.kill(g, false)
	if op, _, _ := waggle.EncodeTo(b, peerP, c); op == nil {
		t.Error("the chunk stayed reserved after its hand-off was declined")
	}
}

// TestEIP8529DroppedChunk: a chunk the binding drops before the driver (its peer's early frames full,
// before the link is up) is forgotten, so the peer sending it again is no violation.
func TestEIP8529DroppedChunk(t *testing.T) {
	b, _ := woofBinding(t, false)
	g := aggregate(1)[0].Group
	for range driver.EarlyFrames / 2 { // an offer and a holding each
		if err := waggle.ReadEIP(b, peerP, md(g, 0b1, 0)); err != nil {
			t.Fatal(err)
		}
	}
	if err := waggle.ReadEIP(b, peerP, piece(g, 7)); err != nil {
		t.Fatal(err)
	}
	if _, err := waggle.DecodeEIP(b, peerP, piece(g, 7)); err != nil {
		t.Errorf("chunk 7 again, after the first copy was dropped: %v, want no violation", err)
	}
	if msgs, err := waggle.DecodeEIP(b, peerP, piece(g, 7)); err != nil || len(msgs) != 0 || b.EIP8529Counts().Repeated != 1 {
		t.Errorf("chunk 7 a third time: %v, %v, counted %+v; want it dropped and counted repeated", msgs, err, b.EIP8529Counts())
	}
}

// TestEIP8529Writes: a HAVE, offer or holding alike, is the union of every have told to the peer,
// and one that adds nothing isn't written. A WANT carries that union and requests what the node
// neither told nor sent the peer; with nothing left, it isn't written. A chunk is its pieces, with no
// metadata. JOIN, GRAFT, PRUNE, a standing WANT, a probe and an index past 63 have no form, and
// are counted. An offer of a group the type can't offer isn't written, and isn't counted; its
// holding is written. Nothing of a group that is no longer Live is written.
func TestEIP8529Writes(t *testing.T) {
	b, w := woofBinding(t, false)
	g := aggregate(1)[0].Group
	enc := func(m wire.Message) *pb.ObjectPieces {
		t.Helper()
		op, typ, err := waggle.EncodeTo(b, peerP, m)
		if err != nil || (op != nil && typ != typeAggregate) {
			t.Fatalf("encode %+v: type %d, %v", m, typ, err)
		}
		return op
	}
	meta := func(op *pb.ObjectPieces) waggle.Metadata {
		t.Helper()
		m, err := waggle.ParseMetadata(op.GetPiecesMetadata())
		if err != nil || !bytes.Equal(op.GetObjectID(), objectIDOf(g)) || len(op.GetPieces()) != 0 {
			t.Fatalf("not a metadata message about g: %+v, %v", op, err)
		}
		return m
	}
	if m := meta(enc(wire.Have{Group: g, Bits: wire.Bits{0b01}, Offer: true})); m != (waggle.Metadata{Have: 0b01}) {
		t.Errorf("first have %+v", m)
	}
	if m := meta(enc(wire.Have{Group: g, Bits: wire.Bits{0b10}})); m != (waggle.Metadata{Have: 0b11}) {
		t.Errorf("second have %+v, want the union", m)
	}
	if op := enc(wire.Have{Group: g, Bits: wire.Bits{0b01}, Offer: true}); op != nil {
		t.Errorf("a have that adds nothing was written: %+v", op)
	}
	if m := meta(enc(wire.Want{Group: g, Bits: wire.Bits{0b1110}})); m != (waggle.Metadata{Have: 0b11, Request: 0b1100}) {
		t.Errorf("want %+v, want the union and the chunks not told", m)
	}
	c := seacast.Chunk{Group: g, Index: 2, Data: []byte("x")}
	op := enc(c)
	if op == nil || len(op.GetPiecesMetadata()) != 0 || !bytes.Equal(op.GetPieces(), []byte{0, 0, 0, 2, 'x'}) {
		t.Errorf("chunk %+v, want its pieces alone", op)
	}
	if m := meta(enc(wire.Want{Group: g, Bits: wire.Bits{0b1110}})); m != (waggle.Metadata{Have: 0b11, Request: 0b1000}) {
		t.Errorf("want after sending chunk 2: %+v, want only chunk 3 requested", m)
	}
	if op := enc(wire.Want{Group: g, Bits: wire.Bits{0b0110}}); op != nil {
		t.Errorf("a want of chunks told or sent was written: %+v", op)
	}
	big := wire.Bits(make([]byte, 9))
	big.Set(64)
	for _, m := range []wire.Message{
		wire.Join{ObjectType: typeAggregate}, wire.Graft{ObjectType: typeAggregate}, wire.Prune{ObjectType: typeAggregate},
		wire.Want{Group: g, Bits: wire.Bits{0b10000}, Standing: true}, wire.Want{Group: g, Bits: wire.Bits{0b10000}, Probe: true},
		wire.Have{Group: g, Bits: big}, seacast.Chunk{Group: g, Index: 64},
	} {
		if op := enc(m); op != nil {
			t.Errorf("%T %+v was written: %+v", m, m, op)
		}
	}
	w.unofferable.Store(true)
	g2 := aggregate(2)[0].Group
	if op := enc(wire.Have{Group: g2, Bits: wire.Bits{0b1}, Offer: true}); op != nil {
		t.Errorf("an offer of a group its type can't offer was written: %+v", op)
	}
	if op := enc(wire.Have{Group: g2, Bits: wire.Bits{0b1}}); op == nil {
		t.Error("a holding of a group its type can't offer wasn't written")
	}
	w.unofferable.Store(false)
	if n := b.EIP8529Counts().Unwritten; n != 7 {
		t.Errorf("%d counted unwritten, want 7", n)
	}
	w.kill(g, true)
	for _, m := range []wire.Message{wire.Have{Group: g, Bits: wire.Bits{0b100000}}, wire.Want{Group: g, Bits: wire.Bits{0b100000}},
		seacast.Chunk{Group: g, Index: 5}} {
		if op := enc(m); op != nil {
			t.Errorf("%T of a group past its deadline was written", m)
		}
	}
}

// TestEIP8529SendOnce: send-once per peer (piece 3). A chunk handed to Waggle for p is never written
// to p again, on any link, and its room goes back at once (skipped). Two writers of one peer at once
// with one chunk write it once. A chunk that never reached Waggle (its link died while it queued, or
// its type refused it) can go later. What was sent goes with the group, once it is no longer Live.
func TestEIP8529SendOnce(t *testing.T) {
	b, w := woofBinding(t, false)
	g := aggregate(1)[0].Group
	c := func(i uint32) seacast.Chunk { return seacast.Chunk{Group: g, Index: i, Data: []byte("x")} }
	if op, _, _ := waggle.EncodeTo(b, peerP, c(0)); op == nil {
		t.Fatal("chunk 0 not written")
	}
	skipped, err := waggle.SendDead(b, peerP, []wire.Message{c(0)})
	if err != nil || !slices.Equal(skipped, []int{0}) {
		t.Errorf("chunk 0 again, on another link: skipped %v, %v; want it skipped with no error", skipped, err)
	}
	if n := b.EIP8529Counts().SentBefore; n != 1 {
		t.Errorf("%d counted sent before, want 1", n)
	}
	var wg sync.WaitGroup
	var written atomic.Int32
	for range 2 {
		wg.Go(func() {
			if op, _, _ := waggle.EncodeTo(b, peerP, c(1)); op != nil {
				written.Add(1)
			}
		})
	}
	wg.Wait()
	if written.Load() != 1 {
		t.Errorf("two writers of chunk 1 wrote it %d times, want once", written.Load())
	}
	// The same, in a set order: a second writer of chunk 5 comes while the first is in the type's
	// Write, and finds the chunk taken.
	var second *pb.ObjectPieces
	during := func() { second, _, _ = waggle.EncodeTo(b, peerP, c(5)) }
	w.onWrite.Store(&during)
	if first, _, _ := waggle.EncodeTo(b, peerP, c(5)); first == nil || second != nil {
		t.Errorf("chunk 5 written by the first writer: %t, by a second during the first's Write: %t; want the first only",
			first != nil, second != nil)
	}
	if _, err := waggle.SendDead(b, peerP, []wire.Message{c(2)}); err == nil {
		t.Fatal("a send on a dead link succeeded")
	}
	if op, _, _ := waggle.EncodeTo(b, peerP, c(2)); op == nil {
		t.Error("chunk 2, which never reached Waggle, can't be written later")
	}
	w.refuse.Store(true)
	if op, _, _ := waggle.EncodeTo(b, peerP, c(3)); op != nil {
		t.Fatal("a refused chunk was written")
	}
	w.refuse.Store(false)
	if op, _, _ := waggle.EncodeTo(b, peerP, c(3)); op == nil {
		t.Error("chunk 3, which its type refused before, can't be written later")
	}
	w.attach.Store(true)
	if _, _, err := waggle.EncodeTo(b, peerP, c(4)); err == nil {
		t.Error("a type's attachment in EIP-8529's format is no error")
	}
	w.attach.Store(false)
	if op, _, _ := waggle.EncodeTo(b, peerP, c(4)); op == nil {
		t.Error("chunk 4, refused for its attachment, can't be written later")
	}
	if op, _, _ := waggle.EncodeTo(b, peer.ID("q"), c(0)); op == nil {
		t.Error("chunk 0 to another peer was not written")
	}
	waggle.Reconnected(b, peerP)
	if op, _, _ := waggle.EncodeTo(b, peerP, c(0)); op != nil {
		t.Error("chunk 0 was written to p again after p reconnected")
	}
	w.kill(g, true)
	waggle.Sweep(b)
	w.kill(g, false) // as if the group were tracked again: nothing of it is kept
	if op, _, _ := waggle.EncodeTo(b, peerP, c(0)); op == nil {
		t.Error("what was sent was kept after the group's end")
	}
}

// TestEIP8529Announcement: a new link to p first carries, for every Live group the node holds some of,
// what it holds: every have it told any peer, every chunk it wrote, and the whole of a group it
// decoded. Once told, a have that adds nothing to it isn't written. A group the core expired is not
// announced again.
func TestEIP8529Announcement(t *testing.T) {
	b, w := woofBinding(t, false)
	g1, g2, g3 := aggregate(1)[0].Group, aggregate(2)[0].Group, aggregate(3)[0].Group
	q := peer.ID("q")
	for _, m := range []wire.Message{wire.Have{Group: g1, Bits: wire.Bits{0b11}}, wire.Have{Group: g2, Bits: wire.Bits{0b1}},
		wire.Have{Group: g3, Bits: wire.Bits{0b1}}} {
		if op, _, _ := waggle.EncodeTo(b, q, m); op == nil {
			t.Fatalf("%+v to q not written", m)
		}
	}
	if op, _, _ := waggle.EncodeTo(b, peerP, wire.Have{Group: g2, Bits: wire.Bits{0b100}}); op == nil {
		t.Fatal("g2's have to p not written")
	}
	// g4 decoded and g5's chunk 2 written, with no have written of either: the node holds them all
	// the same.
	g4, g5 := aggregate(4)[0].Group, aggregate(5)[0].Group
	waggle.Event(b, seacast.EventDecoded, g4)
	if op, _, _ := waggle.EncodeTo(b, q, seacast.Chunk{Group: g5, Index: 2, Data: []byte("x")}); op == nil {
		t.Fatal("g5's chunk 2 to q not written")
	}
	w.kill(g3, true)
	announced := func(p peer.ID) map[seacast.GroupID]uint64 {
		t.Helper()
		got := map[seacast.GroupID]uint64{}
		for _, op := range waggle.Announcement(b, p) {
			m, err := waggle.ParseMetadata(op.GetPiecesMetadata())
			if err != nil || m.Request != 0 || len(op.GetPieces()) != 0 {
				t.Fatalf("announcement %+v, %v", op, err)
			}
			g, _ := newWoofType().Group(p, op.GetObjectID())
			got[g] = m.Have
		}
		return got
	}
	if got, want := announced(peerP), map[seacast.GroupID]uint64{g1: 0b11, g2: 0b101, g4: 1<<chunks - 1, g5: 0b100}; !maps.Equal(got, want) {
		t.Errorf("announced %v, want %v", got, want)
	}
	// g4 expired in the core: the node no longer holds it, and a new peer doesn't hear of it.
	waggle.Event(b, seacast.EventExpired, g4)
	if got, want := announced("r"), map[seacast.GroupID]uint64{g1: 0b11, g2: 0b101, g5: 0b100}; !maps.Equal(got, want) {
		t.Errorf("after g4 expired, announced to a new peer %v, want %v", got, want)
	}
	// A chunk of g4 written after the core expired it (one its writer popped before) doesn't bring
	// g4 back.
	if op, _, _ := waggle.EncodeTo(b, q, seacast.Chunk{Group: g4, Index: 3, Data: []byte("x")}); op == nil {
		t.Fatal("g4's chunk 3 to q not written")
	}
	if got, ok := announced(peerP)[g4]; ok {
		t.Errorf("after g4 expired and its chunk 3 was written, announced to p as %b, want it not announced", got)
	}
	// Nor does a have of g4 written after the expiry, nor a decode of g4 reported after it.
	if op, _, _ := waggle.EncodeTo(b, q, wire.Have{Group: g4, Bits: wire.Bits{0b10000}}); op == nil {
		t.Fatal("g4's have to q not written")
	}
	if got, ok := announced("s")[g4]; ok {
		t.Errorf("after g4 expired and a have of it was written, announced to a new peer as %b, want it not announced", got)
	}
	waggle.Event(b, seacast.EventDecoded, g4)
	if got, ok := announced("u")[g4]; ok {
		t.Errorf("after g4 expired and was reported decoded, announced to a new peer as %b, want it not announced", got)
	}
	if op, _, _ := waggle.EncodeTo(b, peerP, wire.Have{Group: g1, Bits: wire.Bits{0b10}}); op != nil {
		t.Error("a have the announcement already told was written again")
	}
	waggle.Reconnected(b, peerP)
	if op, _, _ := waggle.EncodeTo(b, peerP, wire.Have{Group: g1, Bits: wire.Bits{0b10}}); op != nil {
		t.Error("what was told p was forgotten when p reconnected")
	}
}

// TestEIP8529Validate: EIP-8529's format runs one type other than the payload, alone, with no control
// topic, attached as ObjectIDs; an unknown format is refused.
func TestEIP8529Validate(t *testing.T) {
	base := func() waggle.Config {
		cfg := waggle.Config{Driver: driver.Config{Node: seacasttest.NodeConfig()}}
		woofConfig(&cfg, newWoofType())
		return cfg
	}
	if err := base().Validate(); err != nil {
		t.Fatalf("the base config: %v", err)
	}
	for _, c := range []struct {
		name string
		set  func(*waggle.Config)
		want error
	}{
		{"the payload", func(c *waggle.Config) {
			c.Types, c.Attached, c.Driver.Registry = nil, nil, nil
		}, waggle.ErrWire},
		{"a second type, with relations", func(c *waggle.Config) {
			c.Types, c.Driver.Node.Relations, c.Driver.Registry = append(c.Types, seacast.TypePayload), true, bothTypes{}
		}, waggle.ErrWire},
		{"a control topic", func(c *waggle.Config) { c.Split = waggle.SplitControl }, waggle.ErrWire},
		{"not ObjectIDs", func(c *waggle.Config) {
			c.Attached = map[seacast.TypeID]waggle.Attached{typeAggregate: newTagged()}
		}, waggle.ErrWire},
		{"an unknown format", func(c *waggle.Config) { c.Wire = 2 }, waggle.ErrWire},
		{"with relations", func(c *waggle.Config) { c.Driver.Node.Relations = true }, waggle.ErrTypes},
	} {
		cfg := base()
		c.set(&cfg)
		if err := cfg.Validate(); !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", c.name, err, c.want)
		}
	}
}

// TestEIP8529Delivers runs the aggregates in EIP-8529's format on a line of libp2p hosts over Waggle: a
// group published at one end completes at every node once, with no fault or violation. A node that
// connects after the group completed hears of it from the new link's announcement, and completes it
// too, which the core alone wouldn't bring about.
func TestEIP8529Delivers(t *testing.T) {
	ws := []*woofType{newWoofType(), newWoofType(), newWoofType()}
	nt := newNetWith(t, 3, func(i int, cfg *waggle.Config) { woofConfig(cfg, ws[i]) })
	nt.connect(0, 1)
	nt.settle(1, 1, 0)
	shards := aggregate(9)
	if res, err := nt.bs[0].Driver().Publish(context.Background(), seacast.PublishInput{Shards: shards}); err != nil || res.Refused {
		t.Fatalf("publish: %+v, %v", res, err)
	}
	g := shards[0].Group
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end) && nt.rec.Completed(1, g) == 0; {
		time.Sleep(20 * time.Millisecond)
	}
	if nt.rec.Completed(1, g) != 1 {
		t.Fatalf("node 1 completed the group %d times, want 1", nt.rec.Completed(1, g))
	}
	// Node 1's only peer was node 0, so each chunk went from node 0's senders through the hand-off.
	if h := waggle.Handed(nt.bs[0], nt.hosts[1].ID(), g); h != 1<<chunks-1 {
		t.Errorf("node 0 handed node 1 chunks %b, want all %d", h, chunks)
	}
	nt.connect(1, 2)
	nt.await(g, 10*time.Second)
	nt.noFaults()
	for i, b := range nt.bs {
		if n := b.EIP8529Counts(); n.ShrunkAcross+n.RepeatedAcross+n.RequestedAcross != 0 {
			t.Errorf("node %d counted %+v", i, n)
		}
	}
}
