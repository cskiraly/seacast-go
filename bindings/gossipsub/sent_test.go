package gossipsub_test

import (
	"crypto/rand"
	"testing"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/gossipsub"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
)

// watchedPublish publishes shards at d with a watch on their group (WatchSent), as a caller does that
// waits for the router to take the group.
func watchedPublish(t *testing.T, d *gossipsub.Driver, shards []seacast.Chunk) (<-chan struct{}, func(), seacast.PublishResult) {
	t.Helper()
	var sent <-chan struct{}
	var stop func()
	var res seacast.PublishResult
	err := d.Do(t.Context(), func(n *seacast.Node[peer.ID], now time.Time) {
		sent, stop = d.WatchSent(shards[0].Group)
		res = n.Publish(now, seacast.PublishInput{Shards: shards})
	})
	if err != nil || res.Refused {
		t.Fatalf("publish: %+v, %v", res, err)
	}
	t.Cleanup(stop)
	return sent, stop, res
}

// closedWithin says whether ch closes within wait.
func closedWithin(ch <-chan struct{}, wait time.Duration) bool {
	select {
	case <-ch:
		return true
	case <-time.After(wait):
		return false
	}
}

// A watch on a published group closes once the router takes a write of one of its chunks to a peer.
// Stopping a watch that closed, or stopping it twice, does nothing.
func TestWatchSent(t *testing.T) {
	nt := newNetWith(t, 2, nil)
	nt.connect(0, 1)
	time.Sleep(2 * time.Second)

	sent, stop, res := watchedPublish(t, nt.ds[0], seacasttest.Payload(3, chunks))
	if res.PeersAdmitted != 1 {
		t.Fatalf("the writer admitted the group to %d peers, want 1", res.PeersAdmitted)
	}
	if !closedWithin(sent, 5*time.Second) {
		t.Fatal("the watch stayed open, though the router took the group's chunks")
	}
	stop()
	stop()
	if !loopFree(t, nt.ds[0]) {
		t.Fatal("the router's loop stopped after the watch's stops")
	}
}

// The writer admits a group whose every chunk is over the router's size limit, and the router refuses
// each write of one: the group's watch stays open. A group of small chunks published after it, to
// the same peer, closes its own watch.
func TestWatchSentRefused(t *testing.T) {
	nt := newTwoNet(t, 2, twoOpts{opts: map[int][]pubsub.Option{0: {pubsub.WithMaxMessageSize(2048)}}})
	nt.connect(0, 1)
	time.Sleep(2 * time.Second)

	big := seacasttest.Payload(4, chunks)
	for i := range big {
		big[i].Data = make([]byte, 4096)
		rand.Read(big[i].Data)
	}
	sent, _, res := watchedPublish(t, nt.ds[0], big)
	if res.PeersAdmitted != 1 {
		t.Fatalf("the writer admitted the group to %d peers, want 1", res.PeersAdmitted)
	}
	if closedWithin(sent, 2*time.Second) {
		t.Fatal("the watch closed, though the router refused every chunk over its size limit")
	}

	small, _, _ := watchedPublish(t, nt.ds[0], seacasttest.Payload(5, chunks))
	if !closedWithin(small, 5*time.Second) {
		t.Fatal("the small group's watch stayed open: the router took nothing to the peer")
	}
}

// A write the router refuses for a full queue is handed to it again once the link's wait ends: a
// group whose first writes are all refused that way still reaches the peer, which completes it, and
// its watch closes.
func TestRefusedFullResent(t *testing.T) {
	nt := newNetWith(t, 2, nil)
	nt.connect(0, 1)
	time.Sleep(2 * time.Second)

	gossipsub.RefuseFull(nt.ds[0], 20)
	shards := seacasttest.Payload(6, chunks)
	sent, _, res := watchedPublish(t, nt.ds[0], shards)
	if res.PeersAdmitted != 1 {
		t.Fatalf("the writer admitted the group to %d peers, want 1", res.PeersAdmitted)
	}
	if k := nt.awaitCompleted(1, shards[0].Group, 10*time.Second); k != 1 {
		t.Fatalf("the peer completed the group %d times, want 1", k)
	}
	if !closedWithin(sent, time.Second) {
		t.Fatal("the watch stayed open, though the peer completed the group")
	}
	if f := nt.rec.Faults(); len(f) > 0 {
		t.Errorf("faults: %v", f)
	}
}
