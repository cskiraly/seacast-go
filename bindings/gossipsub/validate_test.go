package gossipsub_test

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/gossipsub"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
)

// held is the test payload type with a level 1 that waits until release closes for a chunk whose
// data starts with "slow", rejects one whose data starts with "bad", and counts the checks that run at
// once.
type held struct {
	seacasttest.PayloadType
	release chan struct{}
	running atomic.Int32
	most    atomic.Int32
}

func (h *held) Verify(c seacast.Chunk) seacast.Verdict {
	n := h.running.Add(1)
	defer h.running.Add(-1)
	for m := h.most.Load(); n > m && !h.most.CompareAndSwap(m, n); m = h.most.Load() {
	}
	if bytes.HasPrefix(c.Data, []byte("slow")) {
		<-h.release
	}
	if bytes.HasPrefix(c.Data, []byte("bad")) {
		return seacast.VerdictReject
	}
	return seacast.VerdictAccept
}

// heldTypes runs the payload alone, as a held type.
type heldTypes struct{ h *held }

func (r heldTypes) Type(t seacast.TypeID) (seacast.ObjectType, bool) {
	return r.h, t == seacast.TypePayload
}

// heldNet is two hosts: host 0 sends raw RPCs, and host 1 runs a driver of the payload alone, of
// type h, with validators and queue as its level 1's workers and queue, and its router traced by tr.
func heldNet(t *testing.T, h *held, validators, queue int, tr *verdictTracer) (*twoNet, *rawRecorder) {
	rec := &rawRecorder{}
	nt := newTwoNet(t, 2, twoOpts{
		hooks: map[int]pubsub.RouterHooks{0: rec},
		opts:  map[int][]pubsub.Option{1: {pubsub.WithRawTracer(tr)}},
		set: func(c *gossipsub.Config) {
			c.Registry = heldTypes{h}
			c.Topics = map[seacast.TypeID]string{seacast.TypePayload: topic}
			c.Attached = nil
			c.Validators, c.ValidateQueue = validators, queue
		},
	})
	nt.connect(0, 1)
	time.Sleep(2 * time.Second)
	return nt, rec
}

// payloadChunk is chunk 0 of the test group numbered g, with data.
func payloadChunk(g byte, data string) seacast.Chunk {
	c := seacasttest.Payload(g, chunks)[0]
	c.Data = []byte(data)
	return c
}

// waitUntil waits up to d for ok, and reports whether it came.
func waitUntil(d time.Duration, ok func() bool) bool {
	for end := time.Now().Add(d); time.Now().Before(end); {
		if ok() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return ok()
}

// loopFree says whether the router's loop of d runs a call within a second.
func loopFree(t *testing.T, d *gossipsub.Driver) bool {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	return d.Do(ctx, func(*seacast.Node[peer.ID], time.Time) {}) == nil
}

// With Validators, level 1 runs off the router's loop: while a chunk's check waits, the loop runs
// other calls, and the router traces nothing of the chunk. Once the check ends, its verdict reaches
// the router's tracers with the chunk's sender, as at once: an accept is a delivery, a reject a
// rejection.
func TestLevelOneOffTheLoop(t *testing.T) {
	h := &held{PayloadType: seacasttest.PayloadType{N: chunks}, release: make(chan struct{})}
	tr := &verdictTracer{}
	nt, rec := heldNet(t, h, 2, 4, tr)

	slow, bad := payloadChunk(6, "slow chunk"), payloadChunk(7, "bad chunk")
	rec.send(t, nt.hosts[1].ID(), &pubsub.RPC{RPC: pb.RPC{Publish: []*pb.Message{chunkMsg(t, slow), chunkMsg(t, bad)}}})
	if !waitUntil(5*time.Second, func() bool { return h.running.Load() == 1 }) {
		t.Fatal("the slow chunk's check never started")
	}
	if !loopFree(t, nt.ds[1]) {
		t.Fatal("the router's loop waited for a check of level 1")
	}
	if !waitUntil(5*time.Second, func() bool { tr.mu.Lock(); defer tr.mu.Unlock(); return len(tr.rejected) == 1 }) {
		t.Fatal("the bad chunk's rejection never reached the router while the slow chunk's check ran")
	}
	tr.mu.Lock()
	early := len(tr.delivered)
	tr.mu.Unlock()
	if early != 0 {
		t.Fatalf("the router traced %d deliveries before the slow chunk's check ended", early)
	}

	close(h.release)
	if !waitUntil(5*time.Second, func() bool { tr.mu.Lock(); defer tr.mu.Unlock(); return len(tr.delivered) == 1 }) {
		t.Fatal("the slow chunk's accept never reached the router")
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if tr.delivered[0] != string(chunkMsg(t, slow).GetData()) {
		t.Error("the router traced a delivery of another message than the slow chunk")
	}
	if tr.rejected[0] != string(chunkMsg(t, bad).GetData())+":"+pubsub.RejectValidationFailed {
		t.Errorf("the router traced the rejection %q, want the bad chunk's", tr.rejected[0])
	}
}

// Level 1 runs at most Validators checks at once off the loop, and keeps up to ValidateQueue more
// waiting for a worker. A chunk beyond both runs on the loop, at once, as without Validators: the
// router reads no more until it ends. Every chunk's verdict comes once its check ends.
func TestLevelOneBound(t *testing.T) {
	h := &held{PayloadType: seacasttest.PayloadType{N: chunks}, release: make(chan struct{})}
	tr := &verdictTracer{}
	nt, rec := heldNet(t, h, 2, 1, tr)

	var msgs []*pb.Message
	for g := range 4 {
		msgs = append(msgs, chunkMsg(t, payloadChunk(byte(10+g), "slow chunk")))
	}
	rec.send(t, nt.hosts[1].ID(), &pubsub.RPC{RPC: pb.RPC{Publish: msgs}})
	// Two workers and the loop: the queued check waits for a worker.
	if !waitUntil(5*time.Second, func() bool { return h.running.Load() == 3 }) {
		t.Fatalf("%d checks ran at once, want 3: two workers and the loop", h.running.Load())
	}
	if loopFree(t, nt.ds[1]) {
		t.Fatal("the router's loop was free while a check beyond the queue ran")
	}
	close(h.release)
	if !waitUntil(5*time.Second, func() bool { tr.mu.Lock(); defer tr.mu.Unlock(); return len(tr.delivered) == 4 }) {
		tr.mu.Lock()
		defer tr.mu.Unlock()
		t.Fatalf("the router traced %d deliveries, want 4", len(tr.delivered))
	}
	if m := h.most.Load(); m != 3 {
		t.Errorf("at most %d checks ran at once, want 3", m)
	}
}

// A group published at one end of a line reaches the other end, with level 1 off the loop.
func TestLineOffTheLoop(t *testing.T) {
	nt := newNetWith(t, 3, func(c *gossipsub.Config) { c.Validators, c.ValidateQueue = 4, 16 })
	nt.connect(0, 1)
	nt.connect(1, 2)
	time.Sleep(2 * time.Second)

	shards := seacasttest.Payload(1, chunks)
	res, err := nt.ds[0].Publish(t.Context(), seacast.PublishInput{Shards: shards})
	if err != nil || res.Refused {
		t.Fatalf("publish: %+v, %v", res, err)
	}
	g := shards[0].Group
	for _, i := range []int{1, 2} {
		if k := nt.awaitCompleted(i, g, 10*time.Second); k != 1 {
			t.Errorf("node %d completed the group %d times, want 1", i, k)
		}
	}
	if f := nt.rec.Faults(); len(f) > 0 {
		t.Errorf("faults: %v", f)
	}
}
