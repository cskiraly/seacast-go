package seacast

import "time"

// TypeParams is an object type's parameters (seacast.md §6.3). The fork runs the
// payload's values of the others (§6.1): EAGER, its rebuilt chunks to the push relation
// (REPAIR_TO), and the heartbeat's gossip beyond the relations (ANNOUNCE_EXTRA SAMPLE). A group is
// named here by the binding's root string, as the gossipsub binding's callers name it, until they
// name it by GroupID.
type TypeParams struct {
	// RNode is the per-chunk push budget of a forwarding node for this type (v0.3's R_NODE; the
	// fast class's larger value is the node's own instance's).
	RNode int
	// RSource is the per-chunk push budget of the node's own chunks, at the source (seacast-lite.md
	// §5.1 gives the source R whatever its uplink). Zero: RNode, the source pushing as a
	// forwarding node of its class does.
	RSource int
	// ServeLimit is the chunks served per peer and group (§6.3's SERVE_LIMIT, [R6]; §4.5): an ask
	// at the limit is refused without penalty, and a standing request is not answered past it.
	// Zero: no limit.
	ServeLimit int
	// DecodeAtK and DecodeLater are §6.3's DECODE_AT_K and DECODE_LATER ([D4]): whether this node
	// decodes a group the moment K of it are in, and whether, and how long after known_at, it
	// decodes a group still short then. Nil: never.
	DecodeAtK   func(root string) bool
	DecodeLater func(root string) (time.Duration, bool)
	// DeferWindow is §6.3's DEFER_WINDOW (1 s when zero): a claim's deferral and its probe's
	// promise.
	DeferWindow time.Duration
	// ProjectFanIn is the window's projection fan-in for the type's groups (§4.9, [c12]): the other
	// pushers taken to have delivered as much unacknowledged as this node; 1 when zero. The
	// projection applies to a type with a code only (K < N).
	ProjectFanIn int
}

// Limits bounds the node's state (X6: limits before state).
type Limits struct {
	// PendingPerPeer caps the chunks kept per peer while their group's gate is closed.
	PendingPerPeer int
	// LiveWindow is the live window in slots (v0.3 §8.1): a group whose slot is this many behind
	// the node's current slot has left it. More slots than a group needs to reach every honest
	// node from its slot's start; the harness's groups complete within 2 s of a 12 s slot, so 2.
	LiveWindow uint64
	// UnknownGroupsPerPeer is MAX_PENDING_GROUPS (seacast-lite.md §8.2): the groups whose header is not
	// yet validated that a peer's deferred copies may name. A copy of a further one is ignored,
	// neither kept nor tied (seacast.md §4.2's defer, admitted). Zero: no limit, the toy's
	// default ("the client's").
	UnknownGroupsPerPeer int
}

// DefaultLimits is the toy's: a closed gate holds a block's worth of a column per peer; the window
// two slots.
var DefaultLimits = Limits{PendingPerPeer: 64, LiveWindow: 2}
