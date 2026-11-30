package waggle

import (
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/wire"
)

// gateRun records what a gate hands on, per peer, in order.
type gateRun struct {
	g   *gate
	got map[peer.ID][]wire.Message
}

func newGateRun() *gateRun { return &gateRun{g: newGate(), got: map[peer.ID][]wire.Message{}} }

func (r *gateRun) read(p peer.ID, onTopic bool, m wire.Message) {
	r.g.read(p, onTopic, m, func(m wire.Message) error {
		r.got[p] = append(r.got[p], m)
		return nil
	})
}

func gateChunk(i uint32) wire.Message {
	return wire.Chunk{Group: wire.GroupID("g"), Index: i}
}

// TestGateHoldsUntilJoin: what a peer sends on a type's topic before its JOIN follows the JOIN, in
// the order read; a JOIN on either topic is never held; once joined, nothing is held; the control
// topic is never held; peers are apart.
func TestGateHoldsUntilJoin(t *testing.T) {
	r := newGateRun()
	have := wire.Have{Group: wire.GroupID("g"), Offer: true}
	r.read("a", true, gateChunk(0))
	r.read("a", true, have)
	r.read("b", true, gateChunk(7))
	r.read("a", false, wire.Graft{})
	if got := r.got["a"]; !reflect.DeepEqual(got, []wire.Message{wire.Graft{}}) {
		t.Fatalf("before a's JOIN, a got %v, want only the control topic's GRAFT", got)
	}
	r.read("a", false, wire.Join{})
	r.read("a", true, gateChunk(1))
	want := []wire.Message{wire.Graft{}, wire.Join{}, gateChunk(0), have, gateChunk(1)}
	if got := r.got["a"]; !reflect.DeepEqual(got, want) {
		t.Errorf("a got %v, want %v", got, want)
	}
	if got := r.got["b"]; len(got) != 0 {
		t.Errorf("b, which sent no JOIN, got %v", got)
	}
	r.read("b", true, wire.Join{})
	if got := r.got["b"]; !reflect.DeepEqual(got, []wire.Message{wire.Join{}, gateChunk(7)}) {
		t.Errorf("b got %v, want its JOIN read on the type's topic, then its chunk", got)
	}
}

// TestGateBounds: at most driver.EarlyFrames-1 messages per peer, and driver.EarlyPeers peers, are
// held; the rest are dropped.
func TestGateBounds(t *testing.T) {
	r := newGateRun()
	for i := range driver.EarlyFrames + 3 {
		r.read("a", true, gateChunk(uint32(i)))
	}
	r.read("a", true, wire.Join{})
	if n := len(r.got["a"]); n != driver.EarlyFrames {
		t.Errorf("a got %d messages, want its JOIN and %d held", n, driver.EarlyFrames-1)
	}
	for i := range driver.EarlyPeers + 1 {
		r.read(peer.ID(fmt.Sprint("p", i)), true, gateChunk(0))
	}
	last := peer.ID(fmt.Sprint("p", driver.EarlyPeers))
	r.read(last, true, wire.Join{})
	if got := r.got[last]; !reflect.DeepEqual(got, []wire.Message{wire.Join{}}) {
		t.Errorf("the peer past EarlyPeers got %v, want its JOIN alone", got)
	}
}

// TestGatePrune: prune drops the held messages of the peers that are gone, and holds what they send
// until their next JOIN; a connected peer's JOIN still counts.
func TestGatePrune(t *testing.T) {
	r := newGateRun()
	r.read("a", true, wire.Join{})
	r.read("b", true, wire.Join{})
	r.read("c", true, gateChunk(0))
	r.g.prune(func(p peer.ID) bool { return p == "a" })
	r.read("a", true, gateChunk(1))
	r.read("b", true, gateChunk(2))
	r.read("c", true, wire.Join{})
	if got := r.got["a"]; !reflect.DeepEqual(got, []wire.Message{wire.Join{}, gateChunk(1)}) {
		t.Errorf("a, connected, got %v, want its JOIN, then its chunk at once", got)
	}
	if got := r.got["b"]; !reflect.DeepEqual(got, []wire.Message{wire.Join{}}) {
		t.Errorf("b, gone, got %v, want its first JOIN alone", got)
	}
	if got := r.got["c"]; !reflect.DeepEqual(got, []wire.Message{wire.Join{}}) {
		t.Errorf("c, gone, got %v, want its JOIN alone: the chunk held before prune dropped", got)
	}
	r.read("b", false, wire.Join{})
	want := []wire.Message{wire.Join{}, wire.Join{}, gateChunk(2)}
	if got := r.got["b"]; !reflect.DeepEqual(got, want) {
		t.Errorf("b got %v, want %v", got, want)
	}
}

// TestGateDeliverError: read stops at deliver's first error and returns it.
func TestGateDeliverError(t *testing.T) {
	g := newGate()
	stop := errors.New("stopped")
	g.read("a", true, gateChunk(0), nil)
	n := 0
	err := g.read("a", false, wire.Join{}, func(wire.Message) error {
		n++
		return stop
	})
	if !errors.Is(err, stop) || n != 1 {
		t.Errorf("read returned %v after %d deliveries, want %v after 1", err, n, stop)
	}
}
