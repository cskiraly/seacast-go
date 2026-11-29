package gossipsub_test

import (
	"sync/atomic"
	"testing"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/gossipsub"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
	"github.com/cskiraly/seacast-go/wire"
)

// chunkMsg is chunk c as a message on the payload's topic, as the driver sends it.
func chunkMsg(t *testing.T, c seacast.Chunk) *pb.Message {
	t.Helper()
	enc, err := wire.Encode(c)
	if err != nil {
		t.Fatal(err)
	}
	tp := topic
	return &pb.Message{Topic: &tp, Data: enc[1:]}
}

// A peer that doesn't subscribe to the topic has its asks answered, as gossipsub answers an IWANT
// from any peer (seacast.md §6's sampler).
func TestUnsubscribedAsksAnswered(t *testing.T) {
	rec := &recorder{}
	nt := newNetOpts(t, 2, netOpts{
		stock:        map[int][]pubsub.Option{0: {pubsub.WithRouterHooks(rec)}},
		unsubscribed: map[int]bool{0: true},
	})
	nt.connect(0, 1)
	time.Sleep(time.Second)
	h := seacasttest.Payload(11, chunks)
	if res, err := nt.ds[1].Publish(t.Context(), seacast.PublishInput{Shards: h}); err != nil || res.Refused {
		t.Fatalf("publish: %+v, %v", res, err)
	}
	time.Sleep(time.Second)
	rec.take()

	want := gossipsub.WantIndex{Key: h[0].Group.Key(), Index: 1}.Encode()
	rec.send(t, nt.hosts[1].ID(), &pubsub.RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
		Iwant: []*pb.ControlIWant{{MessageIDs: []string{want}}},
	}}})
	time.Sleep(time.Second)
	if got := answeredOf(rec.take(), h[0].Group); len(got) != 1 || got[0] != 1 {
		t.Fatalf("a WANT of 1 from a peer not subscribed: answered %v, want [1]", got)
	}
}

// A WANT from a peer that doesn't subscribe, of a chunk the node doesn't hold yet, stands (seacast.md
// §4.5): it is answered when the node publishes the group, and nothing else of the group goes to
// the peer.
func TestUnsubscribedWantStands(t *testing.T) {
	rec := &recorder{}
	var kept atomic.Int32 // the standing requests B's node kept
	nt := newNetOpts(t, 2, netOpts{
		stock:        map[int][]pubsub.Option{0: {pubsub.WithRouterHooks(rec)}},
		unsubscribed: map[int]bool{0: true},
		set: func(cfg *gossipsub.Config) {
			cfg.Node.Counted = func(c seacast.Counter) {
				if seacast.CounterName(c) == "StandingKept" {
					kept.Add(1)
				}
			}
		},
	})
	nt.connect(0, 1)
	time.Sleep(time.Second)
	h := seacasttest.Payload(11, chunks)
	want := gossipsub.WantIndex{Key: h[0].Group.Key(), Index: 1}.Encode()
	rec.send(t, nt.hosts[1].ID(), &pubsub.RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
		Iwant: []*pb.ControlIWant{{MessageIDs: []string{want}}},
	}}})
	for deadline := time.Now().Add(2 * time.Second); kept.Load() == 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("B's node kept no standing request within 2 s of the WANT")
		}
	}
	rec.take()
	if res, err := nt.ds[1].Publish(t.Context(), seacast.PublishInput{Shards: h}); err != nil || res.Refused {
		t.Fatalf("publish: %+v, %v", res, err)
	}
	time.Sleep(time.Second)
	if got := answeredOf(rec.take(), h[0].Group); len(got) != 1 || got[0] != 1 {
		t.Fatalf("a WANT of 1 before the publish, from a peer not subscribed: received %v, want [1]", got)
	}
}

// A node that doesn't subscribe to the topic has as its links only the peers that do
// (seacast-bindings.md §6): it doesn't ask a peer that doesn't subscribe either.
func TestUnsubscribedAsksOnlySubscribers(t *testing.T) {
	rec := &recorder{}
	nt := newNetOpts(t, 2, netOpts{
		stock:        map[int][]pubsub.Option{0: {pubsub.WithRouterHooks(rec)}},
		unsubscribed: map[int]bool{0: true, 1: true},
	})
	nt.connect(0, 1)
	time.Sleep(time.Second)
	g := seacasttest.Payload(14, chunks)[0].Group
	tp := topic
	rec.send(t, nt.hosts[1].ID(), &pubsub.RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
		Ihave: []*pb.ControlIHave{{TopicID: &tp, MessageIDs: []string{offerID(t, g, 0)}}},
	}}})
	time.Sleep(time.Second)
	for _, r := range rec.take() {
		for _, id := range r.asks {
			if w, ok := gossipsub.ParseWantIndex(id, 0); ok && w.Key == g.Key() {
				t.Fatalf("the node asked a peer not subscribed for chunk %d of the group it offered", w.Index)
			}
		}
	}
}

// A node that doesn't subscribe to the topic takes a chunk only as the answer to its ask (seacast.md
// §6): a group pushed to it unasked isn't taken, and a group offered to it is, by its asks' answers.
func TestUnsubscribedTakesOnlyAnswers(t *testing.T) {
	rec := &recorder{}
	nt := newNetOpts(t, 2, netOpts{
		stock:        map[int][]pubsub.Option{0: {pubsub.WithRouterHooks(rec)}},
		unsubscribed: map[int]bool{1: true},
	})
	nt.connect(0, 1)
	time.Sleep(time.Second)
	b := nt.hosts[1].ID()

	g1 := seacasttest.Payload(12, chunks)
	var pushed []*pb.Message
	for _, c := range g1 {
		pushed = append(pushed, chunkMsg(t, c))
	}
	rec.send(t, b, &pubsub.RPC{RPC: pb.RPC{Publish: pushed}})
	if k := nt.awaitCompleted(1, g1[0].Group, time.Second); k != 0 {
		t.Fatalf("the node completed a group pushed to it unasked %d times, want 0", k)
	}

	g2 := seacasttest.Payload(13, chunks)
	var bits wire.Bits
	for i := range uint32(chunks) {
		bits.Set(i)
	}
	offer, err := gossipsub.HaveBitmap{Version: gossipsub.Version1, Key: g2[0].Group.Key(), Bits: bits}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	tp := topic
	rec.send(t, b, &pubsub.RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
		Ihave: []*pb.ControlIHave{{TopicID: &tp, MessageIDs: []string{offer}}},
	}}})
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end) && nt.rec.Completed(1, g2[0].Group) == 0; {
		for _, r := range rec.take() {
			var answers []*pb.Message
			for _, id := range r.asks {
				if w, ok := gossipsub.ParseWantIndex(id, 0); ok && w.Key == g2[0].Group.Key() && w.Index < chunks {
					answers = append(answers, chunkMsg(t, g2[w.Index]))
				}
			}
			if len(answers) > 0 {
				rec.send(t, b, &pubsub.RPC{RPC: pb.RPC{Publish: answers}})
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if k := nt.rec.Completed(1, g2[0].Group); k != 1 {
		t.Fatalf("the node completed a group it was offered, its asks answered, %d times, want 1", k)
	}
}
