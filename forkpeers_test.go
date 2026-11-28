package seacast

import (
	"testing"
)

// The host's peers, replayed from the recorded binding's traces: what arrives from a peer before
// the node has a queue to it.

// TestForkTraceRecvBeforeQueue is a subscription and an answerable ask from B while S has no queue
// to B, as when B's stream is handled before S's pending peers are. The host records the
// subscription in its own table, which the node reads and doesn't keep. The node's answer goes to
// the writer with the whole reply and is dropped there, and nothing is owed: there is no queue to
// owe it on.
func TestForkTraceRecvBeforeQueue(t *testing.T) {
	r := newFTRig(t, Config{}, "B", 8)
	g := rigGroup(1)
	c := rigChunk(g, 0)
	r.n.keep(c)
	subscribed := map[string]map[Topic]bool{} // the host's subscriptions, by peer
	r.rec.mark("the case: B's subscription to t2 and ask for chunk 0, with no queue to B")
	r.n.DetachQueue(r.now, r.refs["B"])
	subscribed["B"] = map[Topic]bool{"t2": true} // the RPC's subscription, the host's
	fr := r.n.Begin(r.now, r.n.ends["B"])
	fr.Asks([]WireAsk{{WireID: r.ChunkID(c), Cell: Projection{Group: g, Index: 0}}})
	fr.End(HostParts{})
	r.rec.line("B subscribed to t2 at S: %v", subscribed["B"]["t2"])
	r.refs["B"] = r.n.AttachQueue(r.now, r.n.ends["B"], r.q)
	r.rec.line("%s; %s", r.owed(g), r.q.occupancy())
	r.rec.line("answers owed (counter) %d", r.q.owedAnswers)
	ftCheck(t, "recv-before-queue", r.rec)
}
