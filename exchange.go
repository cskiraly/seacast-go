package seacast

// An exchange is one end of the node's traffic with one remote: a link, or later a fetch. The node
// allocates each End; its kind, number and generation form a small comparable key, which the node
// maps to the binding's peer. A queue attached to an end is named by a QueueRef of its own, so a
// queue replaced on the same end is told apart from the one before.

// ExchangeKind is what an exchange is.
type ExchangeKind uint8

const (
	// ExchangeLink is a link to a peer, which carries the protocol's messages both ways.
	ExchangeLink ExchangeKind = iota + 1
	// ExchangeFetch is a fetch from one remote (later).
	ExchangeFetch
)

// End names one exchange of the node.
type End struct {
	kind               ExchangeKind
	number, generation uint64
}

// Kind is the exchange's kind.
func (e End) Kind() ExchangeKind { return e.kind }

// Link is a link's end, as LinkUp returns it.
type Link struct{ end End }

// End is the link's end, for the calls that take one.
func (l Link) End() End { return l.end }

// QueueRef names one queue attached to an end: each attachment has its own.
type QueueRef struct {
	// End is the end the queue is attached to.
	End        End
	generation uint64
}

// Lane is an entry's priority (seacast.md §4.11): the writer takes a queue's urgent entries before its
// normal ones.
type Lane uint8

const (
	// LaneNormal is the lane of most entries.
	LaneNormal Lane = iota
	// LaneUrgent's entries are taken from a queue before LaneNormal's.
	LaneUrgent
)
