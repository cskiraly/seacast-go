package seacast

import "time"

// The trace (NodeOptions.Trace, or Config.Trace): each ask the node makes, with its reason, and
// each chunk a peer's frame carries, for a binding's diagnostics. It reads the node's state and
// changes nothing: what the node sends is the same with it as without it, and the node allocates
// nothing for it.

// AskWhy is why the node made an ask.
type AskWhy uint8

const (
	// AskWhyOffer: an index offered, on the offer (on_offer).
	AskWhyOffer AskWhy = iota + 1
	// AskWhyRetry: the retry, IWANT_WINDOW after an ask of the chunk (retry_offer), or later where
	// every announcer had an ask outstanding then.
	AskWhyRetry
	// AskWhyHeldBack: an ask the IHAVE limits held back, at the heartbeat.
	AskWhyHeldBack
	// AskWhyRefill: an ask the ask cap held back, once there was room (Config.AskCap).
	AskWhyRefill
	// AskWhyGate: at a gate's opening, an index offered while the gate was shut, or one a released
	// tie (Ties.Release) left to retry.
	AskWhyGate
	// AskWhyLastResort: the last resort, an announcer parked asked once more.
	AskWhyLastResort
	// AskWhyProbe: a claim's probe (defer_on_claim).
	AskWhyProbe
	// AskWhyStart: at the end of a group's start delay, an index offered meanwhile (Config.StartDelay).
	AskWhyStart
)

var askWhyNames = [...]string{AskWhyOffer: "offer", AskWhyRetry: "retry", AskWhyHeldBack: "heldback",
	AskWhyRefill: "refill", AskWhyGate: "gate", AskWhyLastResort: "lastresort", AskWhyProbe: "probe",
	AskWhyStart: "start"}

// String is w's name: offer, retry, heldback, refill, gate, lastresort, probe or start.
func (w AskWhy) String() string {
	if int(w) < len(askWhyNames) && askWhyNames[w] != "" {
		return askWhyNames[w]
	}
	return "unknown"
}

// TraceKind is what a TraceEvent records.
type TraceKind uint8

const (
	// TraceAsk: the node asked Peer for chunk Index of Group, for Why. An ask on an offer goes in
	// the frame's reply; the node hands any other to the writer at once. The event comes as the
	// node makes the ask, before the writer queues it or drops it (the peer's queue full, or none).
	TraceAsk TraceKind = iota + 1
	// TraceArrival: a frame from Peer carried chunk Index of Group. Held: the node held the chunk
	// before it came; Expired: its group had expired.
	TraceArrival
)

// TraceEvent is one event of the trace, at the node's time At.
type TraceEvent[P any] struct {
	Kind          TraceKind
	At            time.Time
	Peer          P
	Group         GroupID
	Index         uint32
	Why           AskWhy
	Held, Expired bool
}

// traceAsk tells the trace, if any, of an ask of chunk i of g to p, for why.
func (n *Node[P]) traceAsk(p P, g GroupID, i uint32, why AskWhy) {
	if n.trace != nil {
		n.trace(TraceEvent[P]{Kind: TraceAsk, At: n.now, Peer: p, Group: g, Index: i, Why: why})
	}
}

// traceArrival tells the trace, if any, of c from p, before the node takes it.
func (n *Node[P]) traceArrival(p P, c Chunk) {
	if n.trace != nil {
		n.trace(TraceEvent[P]{Kind: TraceArrival, At: n.now, Peer: p, Group: c.Group, Index: c.Index,
			Held: n.mine.Held(c.Group, c.Index), Expired: n.isExpired(c.Group)})
	}
}
