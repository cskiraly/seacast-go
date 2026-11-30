package waggle_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/sukunrt/go-waggle/pb"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
	"github.com/cskiraly/seacast-go/wire"
)

// typeAggregate is pq-silver's wire number of the aggregates, the attached type of these tests.
const typeAggregate seacast.TypeID = 3

// bothTypes runs the payload and the aggregates, each a payload type of `chunks` chunks.
type bothTypes struct{}

func (bothTypes) Type(t seacast.TypeID) (seacast.ObjectType, bool) {
	return seacasttest.PayloadType{N: chunks}, t == seacast.TypePayload || t == typeAggregate
}

// tagged is an attached type that writes each peer an attachment naming the peer and pieces of the
// chunk's index and data, and counts what it reads.
type tagged struct {
	mu   sync.Mutex
	self peer.ID
	told map[seacast.GroupID]int

	wrong   atomic.Int32 // attachments read that were not written for this node
	read    atomic.Int32 // chunks read
	refused atomic.Bool  // Offerable refuses every offer
	drop    atomic.Bool  // Read admits nothing, without a fault
}

func newTagged() *tagged { return &tagged{told: map[seacast.GroupID]int{}} }

func (a *tagged) setSelf(p peer.ID) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.self = p
}

func (a *tagged) Write(p peer.ID, c seacast.Chunk) (attachment, pieces []byte, ok bool) {
	return []byte("to " + p.String()), append(binary.BigEndian.AppendUint32(nil, c.Index), c.Data...), true
}

func (a *tagged) Read(_ peer.ID, g seacast.GroupID, attachment, pieces []byte) (seacast.Chunk, bool, error) {
	a.mu.Lock()
	self := a.self
	a.mu.Unlock()
	if string(attachment) != "to "+self.String() {
		a.wrong.Add(1)
	}
	if len(pieces) < 4 {
		return seacast.Chunk{}, false, wire.ErrViolation
	}
	if a.drop.Load() {
		return seacast.Chunk{}, false, nil
	}
	a.read.Add(1)
	return seacast.Chunk{Group: g, Index: binary.BigEndian.Uint32(pieces), Data: slices.Clone(pieces[4:])}, true, nil
}

func (a *tagged) Offerable(seacast.GroupID) bool { return !a.refused.Load() }

func (a *tagged) Told(g seacast.GroupID, _ peer.ID) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.told[g]++
}

func (a *tagged) ChunkID(c seacast.Chunk) (string, error) {
	return string(c.Group) + string(binary.BigEndian.AppendUint32(nil, c.Index)) + string(c.Data), nil
}

func (a *tagged) toldOf(g seacast.GroupID) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.told[g]
}

// aggregate is group k's chunks of the aggregates' type.
func aggregate(k byte) []seacast.Chunk {
	cs := seacasttest.Payload(k, chunks)
	g := seacast.NewGroupID(typeAggregate, [32]byte{0xa9, k}, 0)
	for i := range cs {
		cs[i].Group = g
	}
	return cs
}

// TestBindingTwoTypes runs the payload and an attached type on a line of three nodes. A
// group of each type published at one end completes at every node once, with no fault: the middle
// node forwards the attached type, so each node joined the other on both types. Every attachment
// read is the one written for the reader, and each node that received the attached group was told
// of it.
func TestBindingTwoTypes(t *testing.T) {
	tags := []*tagged{newTagged(), newTagged(), newTagged()}
	nt := newNetWith(t, 3, func(i int, c *waggle.Config) {
		c.Types = []seacast.TypeID{seacast.TypePayload, typeAggregate}
		c.Attached = map[seacast.TypeID]waggle.Attached{typeAggregate: tags[i]}
		c.Driver.Registry = bothTypes{}
	})
	for i, a := range tags {
		a.setSelf(nt.hosts[i].ID())
	}
	nt.connect(0, 1)
	nt.connect(1, 2)
	nt.settle(1, 2, 1)
	payload := nt.publish(0, 1)
	shards := aggregate(2)
	if res, err := nt.bs[0].Driver().Publish(seacast.PublishInput{Shards: shards}); err != nil || res.Refused {
		t.Fatalf("publish the aggregate: %+v, %v", res, err)
	}
	nt.await(payload, 10*time.Second)
	nt.await(shards[0].Group, 10*time.Second)
	nt.noFaults()
	for i, a := range tags {
		if n := a.wrong.Load(); n != 0 {
			t.Errorf("node %d read %d attachments written for another node", i, n)
		}
		if i > 0 && (a.read.Load() == 0 || a.toldOf(shards[0].Group) == 0) {
			t.Errorf("node %d read %d chunks of the attached type and was told of the group %d times", i,
				a.read.Load(), a.toldOf(shards[0].Group))
		}
	}
}

// silverChunk is an aggregate chunk as seacast-rs 20f5d59's write_chunk lays it out
// (crates/seacast-waggle/src/frame.rs): objectID the group id, piecesMetadata the kind byte 0x06 and
// the attachment, pieces the compressed frame.
func silverChunk(g seacast.GroupID, attachment, compressed []byte) *pb.ObjectPieces {
	return &pb.ObjectPieces{ObjectID: []byte(g), PiecesMetadata: append([]byte{0x06}, attachment...), Pieces: compressed}
}

// TestAttachedWireForm checks an attached type's chunk against pq-silver's layout both ways,
// and what the binding does with what the type refuses.
func TestAttachedWireForm(t *testing.T) {
	a := newTagged()
	self, from := peer.ID("self"), peer.ID("from")
	a.setSelf(self)
	b, err := waggle.New(nil, nil, waggle.Config{Types: []seacast.TypeID{seacast.TypePayload, typeAggregate},
		Attached: map[seacast.TypeID]waggle.Attached{typeAggregate: a},
		Driver:   driver.Config{Node: seacasttest.NodeConfig(), Registry: bothTypes{}}})
	if err != nil {
		t.Fatal(err)
	}
	g := seacast.NewGroupID(typeAggregate, [32]byte{0xa9, 7}, 0)
	pieces := append(binary.BigEndian.AppendUint32(nil, 5), "frame"...)

	// Read: Silver's bytes reach the type as they were written, and the chunk goes to the node.
	m, skip, err := waggle.DecodeFrom(b, from, typeAggregate, silverChunk(g, []byte("to "+self.String()), pieces))
	c, ok := m.(wire.Chunk)
	if err != nil || skip || !ok || c.Group != g || c.Index != 5 || string(c.Data) != "frame" {
		t.Fatalf("decode: %+v, skip %v, %v", m, skip, err)
	}
	if a.wrong.Load() != 0 || a.toldOf(g) != 1 {
		t.Errorf("attachment wrong %d times, told %d times", a.wrong.Load(), a.toldOf(g))
	}

	// Write: the binding lays the type's attachment and pieces out as Silver reads them.
	op, typ, err := waggle.EncodeTo(b, from, c)
	want := silverChunk(g, []byte("to "+from.String()), pieces)
	if err != nil || typ != typeAggregate || !bytes.Equal(op.ObjectID, want.ObjectID) ||
		!bytes.Equal(op.PiecesMetadata, want.PiecesMetadata) || !bytes.Equal(op.Pieces, want.Pieces) {
		t.Fatalf("encode: %x %x %x (type %d), want %x %x %x, %v", op.GetObjectID(), op.GetPiecesMetadata(),
			op.GetPieces(), typ, want.ObjectID, want.PiecesMetadata, want.Pieces, err)
	}

	// A chunk of another type's group on the type's topic, or one with no pieces, is a violation.
	other := seacast.NewGroupID(seacast.TypePayload, [32]byte{0xa9, 7}, 0)
	for name, op := range map[string]*pb.ObjectPieces{
		"another type": silverChunk(other, nil, pieces),
		"no pieces":    silverChunk(g, nil, nil),
	} {
		if _, _, err := waggle.DecodeFrom(b, from, typeAggregate, op); !errors.Is(err, wire.ErrViolation) {
			t.Errorf("%s: %v, want a violation", name, err)
		}
	}
	// The type's violation is the binding's; a chunk the type does not admit is skipped without a fault.
	if _, skip, err := waggle.DecodeFrom(b, from, typeAggregate, silverChunk(g, nil, []byte{1})); err == nil || skip {
		t.Errorf("short pieces: skip %v, %v, want the type's violation", skip, err)
	}
	a.drop.Store(true)
	if m, skip, err := waggle.DecodeFrom(b, from, typeAggregate, silverChunk(g, nil, pieces)); m != nil || !skip || err != nil {
		t.Errorf("a chunk not admitted: %v, skip %v, %v, want it skipped", m, skip, err)
	}
	// A holding tells the type, as each chunk did, the one it did not admit too; an offer it refuses
	// is not written.
	var bits seacast.Bits
	bits.Set(1)
	have := wire.Have{Group: g, Bits: bits}
	hop, _, err := waggle.Encode(have)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := waggle.DecodeFrom(b, from, typeAggregate, hop); err != nil || a.toldOf(g) != 4 {
		t.Errorf("holding: told %d times, %v", a.toldOf(g), err)
	}
	a.refused.Store(true)
	have.Offer = true
	if op, _, err := waggle.EncodeTo(b, from, have); op != nil || err != nil {
		t.Errorf("a refused offer: %v, %v, want nothing written", op, err)
	}
}

// TestAttachedTakesItsKindOnly: a chunk of another kind on an attached type's topic, which would pass
// the type's Read by, is a violation; here a cell (kind 0x07) on an attached column's topic.
func TestAttachedTakesItsKindOnly(t *testing.T) {
	a := newTagged()
	b, err := waggle.New(nil, nil, waggle.Config{Types: []seacast.TypeID{seacast.TypePayload, seacast.TypeColumn},
		Attached: map[seacast.TypeID]waggle.Attached{seacast.TypeColumn: a},
		Driver:   driver.Config{Node: seacasttest.NodeConfig(), Registry: twoTypes{}}})
	if err != nil {
		t.Fatal(err)
	}
	cell := wire.Chunk{Group: seacast.NewGroupID(seacast.TypeColumn, [32]byte{0xc0}, 2), Index: 1,
		Data: make([]byte, wire.BytesPerCell), Proof: make([]byte, wire.KZGProofLen)}
	op, _, err := waggle.Encode(cell)
	if err != nil || op.GetPiecesMetadata()[0] != byte(wire.KindCellChunk) {
		t.Fatalf("encode a cell: %v, %v", op, err)
	}
	if m, err := waggle.Decode(seacast.TypeColumn, op); err != nil {
		t.Fatalf("the cell is not one Decode takes: %v, %v", m, err)
	}
	if m, _, err := waggle.DecodeFrom(b, "from", seacast.TypeColumn, op); !errors.Is(err, wire.ErrViolation) {
		t.Errorf("a cell on the attached column's topic: a %T, %v, want a violation", m, err)
	}
	if a.read.Load() != 0 {
		t.Errorf("the type read %d chunks", a.read.Load())
	}
}

// TestKeptJoinsPerType: a peer with no link that JOINs on each of the node's types has each JOIN
// kept for its next link, apart from its messages; a JOIN of a type the node doesn't run is kept
// among them.
func TestKeptJoinsPerType(t *testing.T) {
	node := seacasttest.NodeConfig()
	b, err := waggle.New(nil, nil, waggle.Config{Types: []seacast.TypeID{seacast.TypePayload, typeAggregate},
		Attached: map[seacast.TypeID]waggle.Attached{typeAggregate: newTagged()},
		Driver:   driver.Config{Node: node, Registry: bothTypes{}}})
	if err != nil {
		t.Fatal(err)
	}
	join := func(typ seacast.TypeID) wire.Join {
		return wire.Join{ObjectType: typ, ForkDigest: node.ForkDigest, Colours: node.RelationParams.M}
	}
	for _, typ := range []seacast.TypeID{seacast.TypePayload, typeAggregate, 2} {
		if err := waggle.Deliver(b, "a", join(typ)); err != nil {
			t.Fatal(err)
		}
	}
	for _, typ := range []seacast.TypeID{seacast.TypePayload, typeAggregate} {
		if j, ok := waggle.KeptJoinOf(b, "a", typ); !ok || j != join(typ) {
			t.Errorf("a's kept JOIN of type %d is %v (%v), want %v", typ, j, ok, join(typ))
		}
	}
	if _, ok := waggle.KeptJoinOf(b, "a", 2); ok {
		t.Error("a's JOIN of a type the node doesn't run is kept as its JOIN")
	}
	if got, want := waggle.Kept(b, "a"), []wire.Message{join(2)}; !slices.EqualFunc(got, want,
		func(x, y wire.Message) bool { return x == y }) {
		t.Errorf("kept of a: %v, want %v", got, want)
	}
}
