package waggle_test

import (
	"bytes"
	"context"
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
	mu    sync.Mutex
	self  peer.ID
	told  map[seacast.GroupID]int
	links map[peer.ID]int // the new links the binding told of, per peer

	wrong   atomic.Int32 // attachments read that were not written for this node
	writes  atomic.Int32 // chunks written
	read    atomic.Int32 // chunks read
	refused atomic.Bool  // Offerable refuses every offer
	drop    atomic.Bool  // Read admits nothing, without a fault

	onWrite atomic.Pointer[func(seacast.Chunk)] // called with each chunk written, if set
}

func newTagged() *tagged { return &tagged{told: map[seacast.GroupID]int{}, links: map[peer.ID]int{}} }

func (a *tagged) setSelf(p peer.ID) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.self = p
}

func (a *tagged) Write(p peer.ID, c seacast.Chunk) (attachment, pieces []byte, ok bool) {
	a.writes.Add(1)
	if f := a.onWrite.Load(); f != nil {
		(*f)(c)
	}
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

func (a *tagged) Linked(p peer.ID) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.links[p]++
}

func (a *tagged) linksTo(p peer.ID) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.links[p]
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
	if res, err := nt.bs[0].Driver().Publish(context.Background(), seacast.PublishInput{Shards: shards}); err != nil || res.Refused {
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

// aggregatesOnly runs the aggregates alone, a payload type of `chunks` chunks.
type aggregatesOnly struct{}

func (aggregatesOnly) Type(t seacast.TypeID) (seacast.ObjectType, bool) {
	return seacasttest.PayloadType{N: chunks}, t == typeAggregate
}

// TestBindingLoneType runs the aggregates alone, attached, on nodes without relations, on a line and
// on a star of libp2p hosts over Waggle. Each node takes every link as joined on the aggregates
// (seacast.Config.LoneType), as it would on the payload, so a group published at one node reaches
// every other, and each completes it once, with no fault; every attachment read is the one written
// for the reader. On the star the hub pushes each chunk to RNode (2) of its three other leaves, which
// may differ from chunk to chunk, and offers it to the third, which asks for it only from a link
// joined on its type.
func TestBindingLoneType(t *testing.T) {
	for _, c := range []struct {
		name   string
		n, src int
		links  [][2]int
	}{
		{"line", 4, 0, [][2]int{{0, 1}, {1, 2}, {2, 3}}},
		{"star from a leaf", 5, 3, [][2]int{{0, 1}, {0, 2}, {0, 3}, {0, 4}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			tags := make([]*tagged, c.n)
			for i := range tags {
				tags[i] = newTagged()
			}
			nt := newNetWith(t, c.n, func(i int, cfg *waggle.Config) {
				cfg.Types = []seacast.TypeID{typeAggregate}
				cfg.Attached = map[seacast.TypeID]waggle.Attached{typeAggregate: tags[i]}
				cfg.Driver.Node.Relations = false
				cfg.Driver.Registry = aggregatesOnly{}
			})
			for i, a := range tags {
				a.setSelf(nt.hosts[i].ID())
			}
			deg := make([]int, c.n)
			for _, l := range c.links {
				nt.connect(l[0], l[1])
				deg[l[0]]++
				deg[l[1]]++
			}
			nt.settle(deg...)
			shards := aggregate(byte(c.src))
			if res, err := nt.bs[c.src].Driver().Publish(context.Background(), seacast.PublishInput{Shards: shards}); err != nil || res.Refused {
				t.Fatalf("publish the aggregate: %+v, %v", res, err)
			}
			nt.await(shards[0].Group, 10*time.Second)
			nt.noFaults()
			for i, a := range tags {
				if n := a.wrong.Load(); n != 0 {
					t.Errorf("node %d read %d attachments written for another node", i, n)
				}
				if i != c.src && a.read.Load() == 0 {
					t.Errorf("node %d read no chunk of the aggregates", i)
				}
			}
		})
	}
}

// TestAttachedToldOfLinks: an attached type that is LinkAware is told of each new link to a peer, so
// a link that closes and comes up again is told of twice at each end. A link's send whose context
// has ended asks the type to write nothing, so nothing of a link that went down is marked written.
// A send whose context ends after the type wrote a chunk, before Waggle took it, tells the type
// again that the peer may lack what it wrote.
func TestAttachedToldOfLinks(t *testing.T) {
	tags := []*tagged{newTagged(), newTagged()}
	nt := newNetWith(t, 2, func(i int, c *waggle.Config) {
		c.Types = []seacast.TypeID{seacast.TypePayload, typeAggregate}
		c.Attached = map[seacast.TypeID]waggle.Attached{typeAggregate: tags[i]}
		c.Driver.Registry = bothTypes{}
	})
	links := func() [2]int {
		return [2]int{tags[0].linksTo(nt.hosts[1].ID()), tags[1].linksTo(nt.hosts[0].ID())}
	}
	nt.connect(0, 1)
	nt.settle(1, 1)
	if got := links(); got != [2]int{1, 1} {
		t.Fatalf("after the first link: told of %v links, want [1 1]", got)
	}
	if err := nt.hosts[0].Network().ClosePeer(nt.hosts[1].ID()); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && !nt.hasLinked([]int{0, 0}); {
		time.Sleep(20 * time.Millisecond)
	}
	nt.linked("after the close", 0, 0)
	nt.connect(0, 1)
	nt.settle(1, 1)
	if got := links(); got != [2]int{2, 2} {
		t.Errorf("after the link came up again: told of %v links, want [2 2]", got)
	}
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	before := tags[0].writes.Load()
	_, err, ok := waggle.SendOn(ended, nt.bs[0], nt.hosts[1].ID(), []wire.Message{aggregate(4)[0]})
	if !ok || !errors.Is(err, context.Canceled) || tags[0].writes.Load() != before {
		t.Errorf("a send with its context ended: link %v, %v, the type wrote %d chunks", ok, err,
			tags[0].writes.Load()-before)
	}
	ending, end := context.WithCancel(context.Background())
	defer end()
	c := aggregate(5)[0]
	hook := func(w seacast.Chunk) {
		if w.Group == c.Group {
			end() // the link goes down between the type's write and Waggle's queue
		}
	}
	tags[0].onWrite.Store(&hook)
	before = tags[0].writes.Load()
	_, err, ok = waggle.SendOn(ending, nt.bs[0], nt.hosts[1].ID(), []wire.Message{c})
	if !ok || !errors.Is(err, context.Canceled) || tags[0].writes.Load() != before+1 {
		t.Errorf("a send whose context ended after the write: link %v, %v, the type wrote %d chunks", ok,
			err, tags[0].writes.Load()-before)
	}
	if got := links(); got[0] != 3 {
		t.Errorf("after a written chunk was not queued: node 0 told of %d links to node 1, want 3", got[0])
	}
}

// refusing is a tagged type that writes no chunk to the peer to.
type refusing struct {
	*tagged
	to atomic.Value // peer.ID
}

func (a *refusing) Write(p peer.ID, c seacast.Chunk) (attachment, pieces []byte, ok bool) {
	if to, _ := a.to.Load().(peer.ID); p == to {
		return nil, nil, false
	}
	return a.tagged.Write(p, c)
}

// TestRefusedWriteFreesRoom: node 0's attached type writes no chunk to node 1, and node 0's room
// holds two chunks, with a room timeout of an hour. A group of the type published at node 0 still
// completes at node 2 within seconds, since each chunk the type refused gives its room back at
// once; node 1 never completes it.
func TestRefusedWriteFreesRoom(t *testing.T) {
	shards := aggregate(3)
	g := shards[0].Group
	one := driver.EstimateSize(seacast.End{}, seacast.Entry{Items: []seacast.EntryItem{{Msg: shards[0]}}})
	src := &refusing{tagged: newTagged()}
	types := []waggle.Attached{src, newTagged(), newTagged()}
	nt := newNetWith(t, 3, func(i int, c *waggle.Config) {
		c.Types = []seacast.TypeID{seacast.TypePayload, typeAggregate}
		c.Attached = map[seacast.TypeID]waggle.Attached{typeAggregate: types[i]}
		c.Driver.Registry = bothTypes{}
		c.Driver.RoomBytes, c.Driver.RoomTimeout = 2*one, time.Hour
	})
	src.to.Store(nt.hosts[1].ID())
	nt.connect(0, 1)
	nt.connect(0, 2)
	nt.settle(2, 1, 1)
	if res, err := nt.bs[0].Driver().Publish(context.Background(), seacast.PublishInput{Shards: shards}); err != nil || res.Refused {
		t.Fatalf("publish: %+v, %v", res, err)
	}
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end) && nt.rec.Completed(2, g) == 0; {
		time.Sleep(20 * time.Millisecond)
	}
	if k := nt.rec.Completed(2, g); k != 1 {
		t.Errorf("node 2 completed the group %d times, want 1", k)
	}
	if k := nt.rec.Completed(1, g); k != 0 {
		t.Errorf("node 1 completed the group %d times with every chunk to it refused", k)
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

// TestWrittenAttachedBytes: Config.Written tells of the chunks of an attached type, which package
// wire does not encode, each with the bytes the binding wrote for it (its attachment and pieces),
// and of the payload's chunks with their encoding less the kind byte, as before.
func TestWrittenAttachedBytes(t *testing.T) {
	tags := []*tagged{newTagged(), newTagged()}
	payload, shards := seacasttest.Payload(1, chunks), aggregate(2)
	var mu sync.Mutex
	told := map[seacast.TypeID]int{}
	nt := newNetWith(t, 2, func(i int, c *waggle.Config) {
		c.Types = []seacast.TypeID{seacast.TypePayload, typeAggregate}
		c.Attached = map[seacast.TypeID]waggle.Attached{typeAggregate: tags[i]}
		c.Driver.Registry = bothTypes{}
		if i != 0 {
			return
		}
		c.Written = func(to peer.ID, cs []driver.WrittenChunk) {
			mu.Lock()
			defer mu.Unlock()
			for _, w := range cs {
				want := -1
				switch w.Group {
				case payload[0].Group:
					enc, err := wire.Encode(payload[w.Index])
					if err != nil {
						t.Error(err)
					}
					want = len(enc) - 1
				case shards[0].Group:
					want = len("to "+to.String()) + 4 + len(shards[w.Index].Data) // tagged's attachment and pieces
				}
				if w.Bytes != want {
					t.Errorf("chunk %d of type %d told with %d bytes, want %d", w.Index, w.Group.Type(), w.Bytes, want)
				}
				told[w.Group.Type()]++
			}
		}
	})
	for i, a := range tags {
		a.setSelf(nt.hosts[i].ID())
	}
	nt.connect(0, 1)
	nt.settle(1, 1)
	g := nt.publish(0, 1)
	if res, err := nt.bs[0].Driver().Publish(context.Background(), seacast.PublishInput{Shards: shards}); err != nil || res.Refused {
		t.Fatalf("publish the aggregate: %+v, %v", res, err)
	}
	nt.await(g, 10*time.Second)
	nt.await(shards[0].Group, 10*time.Second)
	nt.noFaults()
	mu.Lock()
	defer mu.Unlock()
	if told[seacast.TypePayload] == 0 || told[typeAggregate] == 0 {
		t.Errorf("chunks told: %v; want some of each type", told)
	}
}
