package gossipsub_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/gossipsub"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
	"github.com/cskiraly/seacast-go/wire"
)

// typeAggregate is pq-silver's wire number of the aggregates, the attached type of these tests, and
// aggTopic its topic.
const (
	typeAggregate seacast.TypeID = 3
	aggTopic                     = "/seacast/test/aggregate"
)

// checked is the test payload type with a level 1 that rejects a chunk whose data starts with "bad"
// and ignores one whose data starts with "ignore".
type checked struct{ seacasttest.PayloadType }

func (checked) Verify(c seacast.Chunk) seacast.Verdict {
	switch {
	case bytes.HasPrefix(c.Data, []byte("bad")):
		return seacast.VerdictReject
	case bytes.HasPrefix(c.Data, []byte("ignore")):
		return seacast.VerdictIgnore
	}
	return seacast.VerdictAccept
}

// bothTypes runs the payload and the aggregates, each a checked type of `chunks` chunks.
type bothTypes struct{}

func (bothTypes) Type(t seacast.TypeID) (seacast.ObjectType, bool) {
	return checked{seacasttest.PayloadType{N: chunks}}, t == seacast.TypePayload || t == typeAggregate
}

// tagged is an attached type whose message to a peer is an attachment naming the peer, a NUL, the
// group's key, the index and the chunk's data. It places the keys that start with 0xa9, and counts
// what it reads and is told.
type tagged struct {
	mu     sync.Mutex
	self   peer.ID
	told   map[seacast.GroupID]map[peer.ID]int
	linked map[peer.ID]int // Linked's calls, by peer

	wrong   atomic.Int32            // attachments read that were not written for this node
	read    atomic.Int32            // chunks read
	refused atomic.Bool             // Offerable refuses every offer
	skipTo  atomic.Pointer[peer.ID] // Write writes no chunk to this peer
	early   atomic.Int32            // chunks written to a peer before Linked was called for it
}

var (
	_ gossipsub.Attached  = (*tagged)(nil)
	_ gossipsub.LinkAware = (*tagged)(nil)
)

func newTagged() *tagged {
	return &tagged{told: map[seacast.GroupID]map[peer.ID]int{}, linked: map[peer.ID]int{}}
}

func (a *tagged) setSelf(p peer.ID) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.self = p
}

// taggedData is c's message to p.
func taggedData(p peer.ID, c seacast.Chunk) []byte {
	key := c.Group.Key()
	out := append([]byte("to "+p.String()+"\x00"), key[:]...)
	out = binary.BigEndian.AppendUint32(out, c.Index)
	return append(out, c.Data...)
}

func (a *tagged) Write(p peer.ID, c seacast.Chunk) ([]byte, bool) {
	if s := a.skipTo.Load(); s != nil && *s == p {
		return nil, false
	}
	a.mu.Lock()
	if a.linked[p] == 0 {
		a.early.Add(1)
	}
	a.mu.Unlock()
	return taggedData(p, c), true
}

func (a *tagged) Linked(p peer.ID) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.linked[p]++
}

func (a *tagged) linkedTo(p peer.ID) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.linked[p]
}

func (a *tagged) Read(_ peer.ID, data []byte) (seacast.Chunk, bool, error) {
	i := bytes.IndexByte(data, 0)
	if i < 0 || len(data) < i+1+36 {
		return seacast.Chunk{}, false, wire.ErrViolation
	}
	a.mu.Lock()
	self := a.self
	a.mu.Unlock()
	if string(data[:i]) != "to "+self.String() {
		a.wrong.Add(1)
	}
	rest := data[i+1:]
	a.read.Add(1)
	return seacast.Chunk{Group: seacast.NewGroupID(typeAggregate, [32]byte(rest[:32]), 0),
		Index: binary.BigEndian.Uint32(rest[32:36]), Data: slices.Clone(rest[36:])}, true, nil
}

func (a *tagged) Offerable(seacast.GroupID) bool { return !a.refused.Load() }

func (a *tagged) Told(g seacast.GroupID, p peer.ID) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.told[g] == nil {
		a.told[g] = map[peer.ID]int{}
	}
	a.told[g][p]++
}

func (a *tagged) Places(key [32]byte) bool { return key[0] == 0xa9 }

func (a *tagged) ChunkID(topic string, c seacast.Chunk) (string, error) {
	return topic + string(c.Group) + string(binary.BigEndian.AppendUint32(nil, c.Index)) + string(c.Data), nil
}

func (a *tagged) toldBy(g seacast.GroupID, p peer.ID) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.told[g][p]
}

// aggregate is group k's chunks of the aggregates' type, its key starting with 0xa9.
func aggregate(k byte) []seacast.Chunk {
	cs := seacasttest.Payload(k, chunks)
	g := seacast.NewGroupID(typeAggregate, [32]byte{0xa9, k}, 0)
	for i := range cs {
		cs[i].Group = g
	}
	return cs
}

// rawRecorder is router hooks that claim both types' topics and take every control id, recording the
// messages they bring and the offers by topic.
type rawRecorder struct {
	pubsub.NopHooks

	mu     sync.Mutex
	h      *pubsub.HookHandle
	msgs   []*pb.Message
	offers map[string]int
}

func (r *rawRecorder) Attach(h *pubsub.HookHandle) { r.mu.Lock(); r.h = h; r.mu.Unlock() }
func (r *rawRecorder) Claims(t string) bool        { return t == topic || t == aggTopic }

func (r *rawRecorder) Message(_ peer.ID, msg *pb.Message) {
	r.mu.Lock()
	r.msgs = append(r.msgs, msg)
	r.mu.Unlock()
}

func (r *rawRecorder) Offers(_ peer.ID, ihave []*pb.ControlIHave) []*pb.ControlIHave {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.offers == nil {
		r.offers = map[string]int{}
	}
	for _, e := range ihave {
		r.offers[e.GetTopicID()] += len(e.GetMessageIDs())
	}
	return nil
}

func (r *rawRecorder) offersOn(topic string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.offers[topic]
}

func (r *rawRecorder) Asks(peer.ID, []*pb.ControlIWant) []*pb.ControlIWant             { return nil }
func (r *rawRecorder) Holdings(peer.ID, []*pb.ControlIDontWant) []*pb.ControlIDontWant { return nil }

// take is the messages recorded so far on topic, which it forgets.
func (r *rawRecorder) take(topic string) []*pb.Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out, rest []*pb.Message
	for _, m := range r.msgs {
		if m.GetTopic() == topic {
			out = append(out, m)
		} else {
			rest = append(rest, m)
		}
	}
	r.msgs = rest
	return out
}

func (r *rawRecorder) send(t *testing.T, p peer.ID, rpc *pubsub.RPC) {
	t.Helper()
	r.mu.Lock()
	h := r.h
	r.mu.Unlock()
	errc := make(chan error, 1)
	h.Do(func() { errc <- h.Send(p, rpc, false, nil) })
	if err := <-errc; err != nil {
		t.Fatalf("send: %v", err)
	}
}

// twoNet is n hosts, each subscribed to both types' topics: host i runs o.hooks[i] as its router's
// hooks where o.hooks names it, and otherwise a driver of both types with tags[i] as the attached
// type, its configuration given to o.set where set. Host i's router takes o.opts[i] too.
type twoNet struct {
	t     *testing.T
	hosts []host.Host
	ds    []*gossipsub.Driver
	tags  []*tagged
	rec   *seacasttest.Record
}

type twoOpts struct {
	hooks map[int]pubsub.RouterHooks
	opts  map[int][]pubsub.Option
	set   func(*gossipsub.Config)
}

func newTwoNet(t *testing.T, n int, o twoOpts) *twoNet {
	nt := &twoNet{t: t, rec: &seacasttest.Record{}}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() {
		cancel()
		for _, h := range nt.hosts {
			h.Close()
		}
	})
	for i := range n {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
		if err != nil {
			t.Fatal(err)
		}
		nt.hosts = append(nt.hosts, h)
		tag := newTagged()
		tag.setSelf(h.ID())
		nt.tags = append(nt.tags, tag)
		hk, ok := o.hooks[i]
		var d *gossipsub.Driver
		if !ok {
			cfg := gossipsub.Config{
				Node:     seacasttest.NodeConfig(),
				Registry: bothTypes{},
				Topics:   map[seacast.TypeID]string{seacast.TypePayload: topic, typeAggregate: aggTopic},
				Attached: map[seacast.TypeID]gossipsub.Attached{typeAggregate: tag},
				KeyType:  seacast.TypePayload,
				Events:   nt.rec.Events(i),
			}
			if o.set != nil {
				o.set(&cfg)
			}
			d = gossipsub.New(cfg)
			hk = d
		}
		nt.ds = append(nt.ds, d)
		ro := append(unsigned(), pubsub.WithRouterHooks(hk))
		ps, err := pubsub.NewGossipSub(ctx, h, append(ro, o.opts[i]...)...)
		if err != nil {
			t.Fatal(err)
		}
		for _, tp := range []string{topic, aggTopic} {
			jt, err := ps.Join(tp)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := jt.Subscribe(); err != nil {
				t.Fatal(err)
			}
		}
	}
	return nt
}

func (nt *twoNet) connect(a, b int) {
	nt.t.Helper()
	hb := nt.hosts[b]
	if err := nt.hosts[a].Connect(nt.t.Context(), peer.AddrInfo{ID: hb.ID(), Addrs: hb.Addrs()}); err != nil {
		nt.t.Fatal(err)
	}
}

func (nt *twoNet) publish(i int, shards []seacast.Chunk) {
	nt.t.Helper()
	if res, err := nt.ds[i].Publish(nt.t.Context(), seacast.PublishInput{Shards: shards}); err != nil || res.Refused {
		nt.t.Fatalf("publish: %+v, %v", res, err)
	}
}

// The payload and an attached type run on a line of three drivers. A group of each type published at
// one end completes at the far end once, with no fault. Every attachment read is the one written for
// the reader, and the far node was told of the attached group by the middle one.
func TestAttachedTwoTypes(t *testing.T) {
	nt := newTwoNet(t, 3, twoOpts{})
	nt.connect(0, 1)
	nt.connect(1, 2)
	time.Sleep(2 * time.Second)
	payload := seacasttest.Payload(1, chunks)
	agg := aggregate(2)
	nt.publish(0, payload)
	nt.publish(0, agg)
	for _, g := range []seacast.GroupID{payload[0].Group, agg[0].Group} {
		if k := awaitRec(nt.rec, 2, g, 10*time.Second); k != 1 {
			t.Errorf("group of type %d completed %d times at the far end, want 1", g.Type(), k)
		}
	}
	if f := nt.rec.Faults(); len(f) > 0 {
		t.Errorf("faults: %v", f)
	}
	for i, a := range nt.tags {
		if n := a.wrong.Load(); n != 0 {
			t.Errorf("node %d read %d attachments written for another node", i, n)
		}
	}
	if n := nt.tags[2].read.Load(); n == 0 {
		t.Error("the far node read no chunk of the attached type")
	}
	if n := nt.tags[2].toldBy(agg[0].Group, nt.hosts[1].ID()); n == 0 {
		t.Error("the far node was never told that the middle node has the attached group")
	}
}

// A WANT and a holding carry a key and no topic: one whose key the attached type places is that
// type's. The driver answers a WANT of an attached group's chunk with the type's message to the
// asker, and tells the type of the holding.
func TestAttachedPlacement(t *testing.T) {
	rec := &rawRecorder{}
	nt := newTwoNet(t, 2, twoOpts{hooks: map[int]pubsub.RouterHooks{0: rec}})
	nt.connect(0, 1)
	time.Sleep(2 * time.Second)
	agg := aggregate(3)
	nt.publish(1, agg)
	time.Sleep(time.Second)
	rec.take(aggTopic)

	a, b := nt.hosts[0].ID(), nt.hosts[1].ID()
	var bits wire.Bits
	bits.Set(1)
	holding, err := gossipsub.HaveBitmap{Version: gossipsub.Version4, Key: agg[0].Group.Key(), Bits: bits,
		ClaimAll: true}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	rec.send(t, b, &pubsub.RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
		Iwant:     []*pb.ControlIWant{{MessageIDs: []string{gossipsub.WantIndex{Key: agg[0].Group.Key(), Index: 2}.Encode()}}},
		Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{holding}}},
	}}})
	time.Sleep(time.Second)

	var answered bool
	for _, m := range rec.take(aggTopic) {
		if bytes.Equal(m.GetData(), taggedData(a, agg[2])) {
			answered = true
		}
	}
	if !answered {
		t.Error("the driver didn't answer the WANT of the attached group's chunk 2 with the type's message to the asker")
	}
	if n := nt.tags[1].toldBy(agg[0].Group, a); n == 0 {
		t.Error("the driver didn't tell the attached type of the asker's holding")
	}
}

// Every copy of an attached type's chunk tells the type that its sender has the group, before any
// holding of it.
func TestAttachedToldByChunk(t *testing.T) {
	rec := &rawRecorder{}
	nt := newTwoNet(t, 2, twoOpts{hooks: map[int]pubsub.RouterHooks{0: rec}})
	nt.connect(0, 1)
	time.Sleep(2 * time.Second)

	a, b := nt.hosts[0].ID(), nt.hosts[1].ID()
	c := aggregate(7)[0]
	tp := aggTopic
	rec.send(t, b, &pubsub.RPC{RPC: pb.RPC{Publish: []*pb.Message{{Topic: &tp, Data: taggedData(b, c)}}}})
	time.Sleep(time.Second)
	if n := nt.tags[1].toldBy(c.Group, a); n != 1 {
		t.Fatalf("the type was told %d times that the chunk's sender has its group, want 1", n)
	}
}

// An offer of an attached group goes out only where the type allows it: a node whose type refuses
// every offer offers a newly grafted peer the payload's group by join_push, and not the attached one.
func TestAttachedOfferHeldBack(t *testing.T) {
	rec := &rawRecorder{}
	nt := newTwoNet(t, 3, twoOpts{hooks: map[int]pubsub.RouterHooks{2: rec},
		set: func(c *gossipsub.Config) { c.Node.JoinPush = true }})
	nt.tags[1].refused.Store(true)
	nt.connect(0, 1)
	time.Sleep(2 * time.Second)
	payload, agg := seacasttest.Payload(8, chunks), aggregate(8)
	nt.publish(0, payload)
	nt.publish(0, agg)
	for _, g := range []seacast.GroupID{payload[0].Group, agg[0].Group} {
		if k := awaitRec(nt.rec, 1, g, 10*time.Second); k != 1 {
			t.Fatalf("group of type %d completed %d times at node 1, want 1", g.Type(), k)
		}
	}

	nt.connect(2, 1)
	time.Sleep(2 * time.Second)
	if n := rec.offersOn(topic); n == 0 {
		t.Fatal("node 1 offered the new peer nothing on the payload's topic: join_push never ran")
	}
	if n := rec.offersOn(aggTopic); n != 0 {
		t.Fatalf("node 1 offered the new peer %d ids on the attached type's topic, which its type refuses", n)
	}
}

// A source whose room holds two chunks, with a room timeout of an hour, publishes an attached group
// to two peers, and its type writes no chunk to peer 1. Those chunks' room goes back once each write
// is done, so peer 2 completes the group within seconds; peer 1 never gets a chunk, and no node
// reports a fault.
func TestAttachedUnwrittenFreesRoom(t *testing.T) {
	agg := aggregate(9)
	one := driver.EstimateSize(seacast.End{}, seacast.Entry{Items: []seacast.EntryItem{{Msg: agg[0]}}})
	nt := newTwoNet(t, 3, twoOpts{set: func(c *gossipsub.Config) {
		c.RoomBytes, c.RoomTimeout = 2*one, time.Hour
	}})
	skip := nt.hosts[1].ID()
	nt.tags[0].skipTo.Store(&skip)
	nt.connect(0, 1)
	nt.connect(0, 2)
	time.Sleep(2 * time.Second)
	nt.publish(0, agg)
	if k := awaitRec(nt.rec, 2, agg[0].Group, 10*time.Second); k != 1 {
		t.Errorf("peer 2 completed the group %d times, want 1", k)
	}
	if n := nt.tags[1].read.Load(); n != 0 {
		t.Errorf("peer 1 read %d chunks its source's type never wrote to it", n)
	}
	if f := nt.rec.Faults(); len(f) > 0 {
		t.Errorf("faults: %v", f)
	}
}

// The attached type is told of each new link before anything of it is written on the link, and again
// after a write to the peer fails, whether the router refuses it at once or reports it failed later:
// a type that writes a claim once per peer then writes it again.
func TestAttachedLinked(t *testing.T) {
	for _, late := range []bool{false, true} {
		t.Run(fmt.Sprintf("late=%v", late), func(t *testing.T) {
			nt := newTwoNet(t, 2, twoOpts{})
			nt.connect(0, 1)
			time.Sleep(2 * time.Second)
			a, b := nt.hosts[0].ID(), nt.hosts[1].ID()
			base := nt.tags[0].linkedTo(b)
			if base == 0 || nt.tags[1].linkedTo(a) == 0 {
				t.Fatalf("the types were told of the new link %d and %d times, want at least once each",
					base, nt.tags[1].linkedTo(a))
			}
			gossipsub.FailWrites(nt.ds[0], b, 1, late)
			nt.publish(0, aggregate(10))
			for end := time.Now().Add(5 * time.Second); nt.tags[0].linkedTo(b) == base && time.Now().Before(end); {
				time.Sleep(10 * time.Millisecond)
			}
			if n := nt.tags[0].linkedTo(b); n == base {
				t.Errorf("the type was not told after a write to the peer failed (told %d times)", n)
			}
			for i, tg := range nt.tags {
				if n := tg.early.Load(); n != 0 {
					t.Errorf("node %d's type wrote %d chunks to a peer before it was told of the link", i, n)
				}
			}
		})
	}
}

// verdictTracer records the deliveries and the rejections the router traces, by the message's data.
type verdictTracer struct {
	mu        sync.Mutex
	delivered []string
	rejected  []string
}

func (r *verdictTracer) DeliverMessage(msg *pubsub.Message) {
	r.mu.Lock()
	r.delivered = append(r.delivered, string(msg.GetData()))
	r.mu.Unlock()
}

func (r *verdictTracer) RejectMessage(msg *pubsub.Message, reason string) {
	r.mu.Lock()
	r.rejected = append(r.rejected, string(msg.GetData())+":"+reason)
	r.mu.Unlock()
}

func (r *verdictTracer) OnNewOutboundStream(peer.ID, protocol.ID)             {}
func (r *verdictTracer) OnClosedOutboundStream(peer.ID)                       {}
func (r *verdictTracer) Join(string)                                          {}
func (r *verdictTracer) Leave(string)                                         {}
func (r *verdictTracer) Graft(peer.ID, string)                                {}
func (r *verdictTracer) Prune(peer.ID, string)                                {}
func (r *verdictTracer) ValidateMessage(*pubsub.Message)                      {}
func (r *verdictTracer) DuplicateMessage(*pubsub.Message)                     {}
func (r *verdictTracer) ThrottlePeer(peer.ID)                                 {}
func (r *verdictTracer) RecvRPC(*pubsub.RPC)                                  {}
func (r *verdictTracer) SendRPC(*pubsub.RPC, peer.ID)                         {}
func (r *verdictTracer) DropRPC(*pubsub.RPC, peer.ID)                         {}
func (r *verdictTracer) UndeliverableMessage(*pubsub.Message)                 {}
func (r *verdictTracer) SendRPCCompleted(*pubsub.RPC, peer.ID, time.Duration) {}

var _ pubsub.RawTracer = (*verdictTracer)(nil)

// The router's tracers hear of each chunk's verdict with its sender: a chunk level 1 accepts is
// delivered, one it rejects is rejected, one it ignores is rejected as ignored, and a message that is
// no chunk is rejected too.
func TestVerdictsTraced(t *testing.T) {
	rec := &rawRecorder{}
	tr := &verdictTracer{}
	nt := newTwoNet(t, 2, twoOpts{hooks: map[int]pubsub.RouterHooks{0: rec},
		opts: map[int][]pubsub.Option{1: {pubsub.WithRawTracer(tr)}}})
	nt.connect(0, 1)
	time.Sleep(2 * time.Second)

	good := seacasttest.Payload(4, chunks)[0]
	bad := seacasttest.Payload(5, chunks)[0]
	bad.Data = []byte("bad chunk")
	ign := seacasttest.Payload(7, chunks)[0]
	ign.Data = []byte("ignore this chunk")
	tp := topic
	junk := &pb.Message{Topic: &tp, Data: []byte("no chunk")}
	rec.send(t, nt.hosts[1].ID(), &pubsub.RPC{RPC: pb.RPC{Publish: []*pb.Message{chunkMsg(t, good), chunkMsg(t, bad),
		chunkMsg(t, ign), junk}}})
	time.Sleep(time.Second)

	goodData, badData := string(chunkMsg(t, good).GetData()), string(chunkMsg(t, bad).GetData())
	ignData := string(chunkMsg(t, ign).GetData())
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if len(tr.delivered) != 1 || tr.delivered[0] != goodData {
		t.Errorf("the router traced %d deliveries, want the good chunk's alone", len(tr.delivered))
	}
	want := []string{badData + ":" + pubsub.RejectValidationFailed, "no chunk:" + pubsub.RejectValidationFailed,
		ignData + ":" + pubsub.RejectValidationIgnored}
	slices.Sort(want)
	got := slices.Clone(tr.rejected)
	slices.Sort(got)
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Errorf("the router traced the rejections %q, want the bad chunk's, the junk's and the ignored chunk's", got)
	}
}

// A forwarded chunk is a new message with only its topic and data: under a signing policy that lets a
// sequence number through, the driver doesn't pass it on.
func TestForwardFresh(t *testing.T) {
	src, dst := &rawRecorder{}, &rawRecorder{}
	lax := []pubsub.Option{pubsub.WithMessageSignaturePolicy(pubsub.LaxNoSign)}
	nt := newTwoNet(t, 3, twoOpts{hooks: map[int]pubsub.RouterHooks{0: src, 2: dst},
		opts: map[int][]pubsub.Option{0: lax, 1: lax, 2: lax}})
	nt.connect(0, 1)
	nt.connect(1, 2)
	time.Sleep(2 * time.Second)

	m := chunkMsg(t, seacasttest.Payload(6, chunks)[0])
	m.Seqno = []byte{7}
	src.send(t, nt.hosts[1].ID(), &pubsub.RPC{RPC: pb.RPC{Publish: []*pb.Message{m}}})
	time.Sleep(time.Second)

	got := dst.take(topic)
	if len(got) != 1 {
		t.Fatalf("the far end got %d messages, want the forwarded chunk", len(got))
	}
	if !bytes.Equal(got[0].GetData(), m.GetData()) || got[0].Seqno != nil || got[0].From != nil {
		t.Fatalf("the forwarded copy: data equal %v, seqno %x, from %x; want the data alone",
			bytes.Equal(got[0].GetData(), m.GetData()), got[0].Seqno, got[0].From)
	}
}
