package gossipsub_test

import (
	"sync"
	"testing"
	"time"

	"github.com/golang/snappy"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/gossipsub"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
	"github.com/cskiraly/seacast-go/wire"
)

// recRPC is what one RPC brought a recorder: its chunks and the ids of its control entries.
type recRPC struct {
	chunks                 []wire.Chunk
	offers, asks, holdings []string
}

func (r recRPC) empty() bool {
	return len(r.chunks)+len(r.offers)+len(r.asks)+len(r.holdings) == 0
}

// recorder is router hooks that claim the payload's topic and take every control id, recording
// what each RPC brought.
type recorder struct {
	pubsub.NopHooks

	mu   sync.Mutex
	h    *pubsub.HookHandle
	cur  recRPC
	rpcs []recRPC
}

func (r *recorder) Attach(h *pubsub.HookHandle) { r.mu.Lock(); r.h = h; r.mu.Unlock() }
func (r *recorder) Claims(t string) bool        { return t == topic }

func (r *recorder) Message(_ peer.ID, msg *pb.Message) {
	m, err := wire.DecodeBody(wire.KindPayloadChunk, msg.GetData())
	if c, ok := m.(wire.Chunk); err == nil && ok {
		r.mu.Lock()
		r.cur.chunks = append(r.cur.chunks, c)
		r.mu.Unlock()
	}
}

func (r *recorder) Offers(_ peer.ID, ihave []*pb.ControlIHave) []*pb.ControlIHave {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range ihave {
		r.cur.offers = append(r.cur.offers, e.GetMessageIDs()...)
	}
	return nil
}

func (r *recorder) Asks(_ peer.ID, iwant []*pb.ControlIWant) []*pb.ControlIWant {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range iwant {
		r.cur.asks = append(r.cur.asks, e.GetMessageIDs()...)
	}
	return nil
}

func (r *recorder) Holdings(_ peer.ID, idontwant []*pb.ControlIDontWant) []*pb.ControlIDontWant {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range idontwant {
		r.cur.holdings = append(r.cur.holdings, e.GetMessageIDs()...)
	}
	return nil
}

func (r *recorder) EndRPC(peer.ID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.cur.empty() {
		r.rpcs = append(r.rpcs, r.cur)
	}
	r.cur = recRPC{}
}

// take is the RPCs recorded so far, which it forgets.
func (r *recorder) take() []recRPC {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.rpcs
	r.rpcs = nil
	return out
}

// send has the recorder's router send rpc to p, from its loop.
func (r *recorder) send(t *testing.T, p peer.ID, rpc *pubsub.RPC) {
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

// newRecNet is two hosts: host 0 runs a recorder as its router's hooks, host 1 a driver, both
// subscribed to the payload's topic and connected, their mesh formed.
func newRecNet(t *testing.T) (*net, *recorder) { return newRecNetWith(t, nil) }

// newRecNetWith is newRecNet with set given the driver's configuration.
func newRecNetWith(t *testing.T, set func(*gossipsub.Config)) (*net, *recorder) {
	rec := &recorder{}
	nt := newMixedNet(t, 2, set, map[int][]pubsub.Option{0: {pubsub.WithRouterHooks(rec)}})
	nt.connect(0, 1)
	time.Sleep(2 * time.Second)
	return nt, rec
}

// offerID is the version 1 HaveBitmap that offers chunk i of g.
func offerID(t *testing.T, g seacast.GroupID, i uint32) string {
	t.Helper()
	var bits wire.Bits
	bits.Set(i)
	id, err := gossipsub.HaveBitmap{Version: gossipsub.Version1, Key: g.Key(), Bits: bits}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// One RPC brings the node one frame, so its reply is one RPC: an offer and an ask that arrive
// together are answered together, the answer's chunk and the offer's ask in one RPC.
func TestOneReplyPerRPC(t *testing.T) {
	nt, rec := newRecNet(t)
	h := seacasttest.Payload(4, chunks)
	if res, err := nt.ds[1].Publish(t.Context(), seacast.PublishInput{Shards: h}); err != nil || res.Refused {
		t.Fatalf("publish: %+v, %v", res, err)
	}
	time.Sleep(time.Second)
	rec.take()

	g := seacasttest.Payload(9, chunks)[0].Group // a group the driver has never seen
	tp := topic
	want := gossipsub.WantIndex{Key: h[0].Group.Key(), Index: 1}.Encode()
	rec.send(t, nt.hosts[1].ID(), &pubsub.RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
		Ihave: []*pb.ControlIHave{{TopicID: &tp, MessageIDs: []string{offerID(t, g, 0)}}},
		Iwant: []*pb.ControlIWant{{MessageIDs: []string{want}}},
	}}})
	time.Sleep(time.Second)

	answered, asked := -1, -1
	rpcs := rec.take()
	for k, r := range rpcs {
		for _, c := range r.chunks {
			if c.Group == h[0].Group && c.Index == 1 {
				answered = k
			}
		}
		for _, id := range r.asks {
			if w, ok := gossipsub.ParseWantIndex(id, 0); ok && w.Key == g.Key() && w.Index == 0 {
				asked = k
			}
		}
	}
	if answered < 0 || asked < 0 || answered != asked || len(rpcs) != 1 {
		t.Fatalf("the driver's reply: %d RPCs, the answer in RPC %d and the ask in RPC %d; want one RPC with both",
			len(rpcs), answered, asked)
	}
}

// structuredID is chunk c's structured message id, as the driver gives it: its content id over its
// SSZ, decompressed from the data it travels as.
func structuredID(t *testing.T, c seacast.Chunk) string {
	t.Helper()
	enc, err := wire.Encode(c)
	if err != nil {
		t.Fatal(err)
	}
	ssz, err := snappy.Decode(nil, enc[1:])
	if err != nil {
		t.Fatal(err)
	}
	return gossipsub.MessageID{Key: c.Group.Key(), Index: c.Index,
		Content: gossipsub.AltairID(topic, ssz, true)}.Encode()
}

// An IDONTWANT entry that is not a holding is an opaque id: the driver doesn't answer an ask of a
// chunk whose id its peer sent that way.
func TestUnwantedNotAnswered(t *testing.T) {
	nt, rec := newRecNet(t)
	h := seacasttest.Payload(5, chunks)
	if res, err := nt.ds[1].Publish(t.Context(), seacast.PublishInput{Shards: h}); err != nil || res.Refused {
		t.Fatalf("publish: %+v, %v", res, err)
	}
	time.Sleep(time.Second)
	rec.take()

	b := nt.hosts[1].ID()
	rec.send(t, b, &pubsub.RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
		Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{structuredID(t, h[1])}}},
	}}})
	time.Sleep(500 * time.Millisecond)
	key := h[0].Group.Key()
	rec.send(t, b, &pubsub.RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
		Iwant: []*pb.ControlIWant{{MessageIDs: []string{
			gossipsub.WantIndex{Key: key, Index: 1}.Encode(), gossipsub.WantIndex{Key: key, Index: 2}.Encode()}}},
	}}})
	time.Sleep(time.Second)

	var answered []uint32
	for _, r := range rec.take() {
		for _, c := range r.chunks {
			if c.Group == h[0].Group {
				answered = append(answered, c.Index)
			}
		}
	}
	if len(answered) != 1 || answered[0] != 2 {
		t.Fatalf("the driver answered %v of the WANTs of 1 and 2, with 1's id unwanted; want [2]", answered)
	}
}

// answeredOf is the indices of g's chunks that rpcs brought, in order.
func answeredOf(rpcs []recRPC, g seacast.GroupID) []uint32 {
	var out []uint32
	for _, r := range rpcs {
		for _, c := range r.chunks {
			if c.Group == g {
				out = append(out, c.Index)
			}
		}
	}
	return out
}

// An RPC's own IDONTWANT doesn't suppress its asks: the node serves them before gossipsub keeps the
// RPC's opaque ids (seacast-bindings.md §4: holdings come after the frame's asks). A later ask of
// the chunk goes unanswered.
func TestUnwantedAfterAsks(t *testing.T) {
	nt, rec := newRecNet(t)
	h := seacasttest.Payload(6, chunks)
	if res, err := nt.ds[1].Publish(t.Context(), seacast.PublishInput{Shards: h}); err != nil || res.Refused {
		t.Fatalf("publish: %+v, %v", res, err)
	}
	time.Sleep(time.Second)
	rec.take()

	b, key := nt.hosts[1].ID(), h[0].Group.Key()
	want := func(i uint32) string { return gossipsub.WantIndex{Key: key, Index: i}.Encode() }
	rec.send(t, b, &pubsub.RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
		Iwant:     []*pb.ControlIWant{{MessageIDs: []string{want(1)}}},
		Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{structuredID(t, h[1])}}},
	}}})
	time.Sleep(time.Second)
	if got := answeredOf(rec.take(), h[0].Group); len(got) != 1 || got[0] != 1 {
		t.Fatalf("an RPC with a WANT of 1 and an IDONTWANT of 1's id: answered %v, want [1]", got)
	}

	rec.send(t, b, &pubsub.RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
		Iwant: []*pb.ControlIWant{{MessageIDs: []string{want(1), want(2)}}},
	}}})
	time.Sleep(time.Second)
	if got := answeredOf(rec.take(), h[0].Group); len(got) != 1 || got[0] != 2 {
		t.Fatalf("a later WANT of 1 and 2, with 1's id unwanted: answered %v, want [2]", got)
	}
}

// An RPC's holding cancels its own asks' answers, with the writer's Cancel: the reply leaves after
// the whole frame, its holdings included (seacast.md §4's on_frame).
func TestHoldingCancelsOwnAnswer(t *testing.T) {
	nt, rec := newRecNetWith(t, func(c *gossipsub.Config) { c.Writer.Cancel = true })
	h := seacasttest.Payload(7, chunks)
	if res, err := nt.ds[1].Publish(t.Context(), seacast.PublishInput{Shards: h}); err != nil || res.Refused {
		t.Fatalf("publish: %+v, %v", res, err)
	}
	time.Sleep(time.Second)
	rec.take()

	key := h[0].Group.Key()
	want := func(i uint32) string { return gossipsub.WantIndex{Key: key, Index: i}.Encode() }
	var bits wire.Bits
	bits.Set(1)
	holding, err := gossipsub.HaveBitmap{Version: gossipsub.Version1, Key: key, Bits: bits}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	rec.send(t, nt.hosts[1].ID(), &pubsub.RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
		Iwant:     []*pb.ControlIWant{{MessageIDs: []string{want(1), want(2)}}},
		Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{holding}}},
	}}})
	time.Sleep(time.Second)
	if got := answeredOf(rec.take(), h[0].Group); len(got) != 1 || got[0] != 2 {
		t.Fatalf("an RPC with WANTs of 1 and 2 and a holding of 1: answered %v, want [2]", got)
	}
}
