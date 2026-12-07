package seacast_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
	"github.com/cskiraly/seacast-go/wire"
)

// chunksSent has m tell, for each group, the indices of the chunks node from sends node to, in the
// order sent.
func chunksSent(m *memNet, from, to int) map[seacast.GroupID][]uint32 {
	got := map[seacast.GroupID][]uint32{}
	m.sent = func(a, b int, f seacast.Frame) {
		if a != from || b != to {
			return
		}
		for _, msg := range f {
			if c, ok := msg.(wire.Chunk); ok {
				got[c.Group] = append(got[c.Group], c.Index)
			}
		}
	}
	return got
}

// reversed is cs in the opposite order.
func reversed(cs []seacast.Chunk) []seacast.Chunk {
	r := slices.Clone(cs)
	slices.Reverse(r)
	return r
}

// TestTwoNodesThroughTheAPI runs two nodes on an in-memory link through the exported API only. Node
// 0 publishes a group, sends node 1 each chunk once, in index order, and node 1 completes the group
// once. Each publish gives its outcome. An empty input, one out of index order and one of an expired
// group publish nothing and write nothing, and a node with no link publishes to no peer.
func TestTwoNodesThroughTheAPI(t *testing.T) {
	var rec seacasttest.Record
	m := newMemNet(t, 3, seacasttest.NodeConfig(), rec.Events)
	m.link(0, 1)
	m.run(time.Second, func() bool { return false }) // the relations settle
	sent := chunksSent(m, 0, 1)
	src := m.nodes[0].n

	g := payload(1)[0].Group
	if res := src.Publish(m.now, seacast.PublishInput{Shards: payload(1)}); res != (seacast.PublishResult{
		PeersAdmitted: 1, Outcome: seacast.PublishDone}) {
		t.Fatalf("the publish of group 1: %+v, want done to 1 peer", res)
	}
	if !m.run(5*time.Second, func() bool { return rec.Completed(1, g) > 0 }) {
		t.Fatal("node 1 did not complete group 1")
	}
	m.run(2*time.Second, func() bool { return false })
	if n := rec.Completed(1, g); n != 1 {
		t.Errorf("node 1 completed group 1 %d times, want once", n)
	}
	if got := sent[g]; !slices.Equal(got, []uint32{0, 1, 2, 3}) {
		t.Errorf("node 0 sent node 1 chunks %v of group 1, want 0 to 3 once each", got)
	}

	expired := payload(3)[0].Group
	src.Expire(m.now, expired)
	m.step()
	for _, c := range []struct {
		name   string
		node   int
		shards []seacast.Chunk
		want   seacast.PublishResult
	}{
		{"empty", 0, nil, seacast.PublishResult{Outcome: seacast.PublishEmpty}},
		{"out of order", 0, reversed(payload(2)), seacast.PublishResult{Refused: true,
			Outcome: seacast.PublishRefused}},
		{"expired", 0, payload(3), seacast.PublishResult{Outcome: seacast.PublishExpired}},
		{"to no peer", 2, payload(4), seacast.PublishResult{Outcome: seacast.PublishNoPeer}},
	} {
		if res := m.nodes[c.node].n.Publish(m.now, seacast.PublishInput{Shards: c.shards}); res != c.want {
			t.Errorf("%s: %+v, want %+v", c.name, res, c.want)
		}
		if m.step() {
			t.Errorf("%s: the publish wrote something", c.name)
		}
	}
	if faults := rec.Faults(); len(faults) > 0 {
		t.Errorf("faults: %v", faults)
	}
}

// TestRefusedPublishLeavesNoSlot: with a live window of 2 slots, an input out of index order at slot
// 10 leaves no trace of its group. Published in order at slot 11, the group reaches node 1, and at
// node 0 it expires once the window has passed slot 11, at slot 13. (Publish once registered the
// group before it checked the input: the refused input set its slot to 10, and the published group
// expired at slot 12.)
func TestRefusedPublishLeavesNoSlot(t *testing.T) {
	var rec seacasttest.Record
	var slot uint64
	expired := map[seacast.GroupID]uint64{} // the slot each group expired at, at node 0
	cfg := seacasttest.NodeConfig()
	cfg.LiveWindow = 2
	m := newMemNet(t, 2, cfg, func(i int) func(seacast.NodeEvent) {
		record := rec.Events(i)
		return func(e seacast.NodeEvent) {
			record(e)
			if i == 0 && e.Kind == seacast.EventExpired {
				expired[e.Group] = slot
			}
		}
	})
	advance := func(s uint64) {
		slot = s
		for _, mn := range m.nodes {
			mn.n.AdvanceSlot(m.now, s)
		}
		m.step()
	}
	m.link(0, 1)
	advance(10)
	m.run(time.Second, func() bool { return false })
	src, g := m.nodes[0].n, payload(1)[0].Group
	if res := src.Publish(m.now, seacast.PublishInput{Shards: reversed(payload(1))}); !res.Refused {
		t.Fatalf("the input out of order: %+v, want refused", res)
	}
	advance(11)
	if res := src.Publish(m.now, seacast.PublishInput{Shards: payload(1)}); res.Outcome != seacast.PublishDone {
		t.Fatalf("the publish in order at slot 11: %+v, want done", res)
	}
	if !m.run(5*time.Second, func() bool { return rec.Completed(1, g) > 0 }) {
		t.Fatal("node 1 did not complete the group")
	}
	advance(12)
	if s, ok := expired[g]; ok {
		t.Fatalf("the group expired at slot %d, before the window passed slot 11", s)
	}
	advance(13)
	if s, ok := expired[g]; !ok || s != 13 {
		t.Fatalf("the group expired at slot %d (%v), want 13, once the window passed slot 11", s, ok)
	}
}

// TestTypedTrace: a trace hook given to NewNodeWith (NodeOptions.Trace), typed by the node's peer
// type, is told of each chunk of node 0's publication that reaches node 1, from node 0, in the
// order they come.
func TestTypedTrace(t *testing.T) {
	var rec seacasttest.Record
	var arrivals []string
	g := payload(1)[0].Group
	m := newMemNetWith(t, 2, seacasttest.NodeConfig(), rec.Events, func(i int) seacast.NodeOptions[int] {
		if i != 1 {
			return seacast.NodeOptions[int]{}
		}
		return seacast.NodeOptions[int]{Trace: func(e seacast.TraceEvent[int]) {
			if e.Kind == seacast.TraceArrival && e.Group == g {
				arrivals = append(arrivals, fmt.Sprintf("chunk %d from node %d", e.Index, e.Peer))
			}
		}}
	})
	m.link(0, 1)
	m.run(time.Second, func() bool { return false }) // the relations settle
	if res := m.nodes[0].n.Publish(m.now, seacast.PublishInput{Shards: payload(1)}); res.Outcome != seacast.PublishDone {
		t.Fatalf("the publish: %+v", res)
	}
	if !m.run(5*time.Second, func() bool { return rec.Completed(1, g) > 0 }) {
		t.Fatal("node 1 did not complete the group")
	}
	m.run(2*time.Second, func() bool { return false })
	want := []string{"chunk 0 from node 0", "chunk 1 from node 0", "chunk 2 from node 0", "chunk 3 from node 0"}
	if !slices.Equal(arrivals, want) {
		t.Errorf("node 1's trace: %q, want %q", arrivals, want)
	}
}
