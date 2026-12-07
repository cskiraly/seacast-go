package seacast

import (
	"iter"
	"time"
)

// The group machine (seacast.md §4.6): a group is COLLECTING until the node's interest in it is
// satisfied (K distinct chunks for an interest of every index in a coded group, else every wanted
// index held), then COMPLETE, or DECODING where the type decodes at once. At completion the group's
// asks stop (stop_pull), its queued asks go and its promises close. A later duty (the type's
// DecodeLater) is armed from known_at and fires unless the group became whole meanwhile
// (reconsider). A decode carries a token, so a result for an earlier one is stale; a failed decode
// leaves the group INVALID.
//
// The machine owns each group's state and its transitions, and reads the node's holdings
// (Holdings). What else it reads (the node's interest, the type's parameters, the clock) and what
// it does (drop asks, close promises, send the holding, start the decode) go through machineEnv, which the
// binding gives on each call. The machine is
// single-threaded: every call, and every timer's return, comes on one goroutine.

// groupState is a group's place in the machine.
type groupState uint8

const (
	// groupCollecting is a group that takes chunks until the node's interest in it is satisfied.
	groupCollecting groupState = iota
	// groupComplete is a group whose node's interest is satisfied and that no decode runs for; a later
	// duty may still start one.
	groupComplete
	// groupDecoding is a group gone to its decode (decode_group). The machineEnv's StartDecode may start none,
	// for a type without a decode.
	groupDecoding
	// groupInvalid is a group that failed to decode (drop_group): the node stops asking for it and
	// serves none of its chunks.
	groupInvalid
)

// machineGroup is one group's state. E is the machine user's own per-group state, made and dropped with
// the group; the node keeps none (struct{}).
type machineGroup[E any] struct {
	State    groupState
	StopPull bool
	// ReconsiderAt is the armed later duty's instant; zero when none is armed.
	ReconsiderAt time.Time
	// Ext is the binding's state for the group.
	Ext E
	// DecodeOp names the group's decode in flight; a result for another is stale. DecodeHeld is the
	// held count its snapshot took; DecodedOK that a decode from K held installed.
	DecodeOp   uint64
	DecodeHeld int
	DecodedOK  bool
}

// Event is what a group's state machine (seacast.md §4.6) reports: the host hears it as a
// NodeEvent's Event, of kind EventGroup, for its counters and its event log.
type Event uint8

const (
	EvCompleted     Event = iota // the group completed (check_completion)
	EvArmed                      // a later duty armed
	EvDutyCancelled              // a later duty found the group whole in the node's holdings
	EvLateDecode                 // a later duty decodes
	EvDecodeStarted              // a decode asked for (the type may have none)
	EvDecodeStale                // a decode's result dropped: another decode, another state, or expired
	EvDecodeFailed               // a decode failed: the group is INVALID
	EvDecodeDone                 // a decode's cells installed
)

// Timer names a later duty: the binding calls machine.Timer with it after the delay machineEnv.After got.
type Timer struct {
	Group GroupID
	At    time.Time
}

// machineEnv is what the machine asks of its binding for one call.
type machineEnv interface {
	Now() time.Time
	// After calls machine.Timer(t) on the machine's goroutine once d has passed.
	After(d time.Duration, t Timer)
	Event(g GroupID, e Event)

	// Known says whether the binding knows g's object type; a later duty of an unknown one does
	// nothing more.
	Known(g GroupID) bool
	// Holdings is the node's holdings.
	Holdings() Holdings
	// Interest is the node's own interest in g; nil or empty for none.
	Interest(g GroupID) *Bits
	// IndexCount is g's number of indices, and Threshold K, the count a decode needs.
	IndexCount(g GroupID) int
	Threshold(g GroupID) int
	// DecodeAtK says whether the node decodes g as soon as it completes.
	DecodeAtK(g GroupID) bool
	// DecodeLater is the later duty's delay after known_at, if the type sets one.
	DecodeLater(g GroupID) (time.Duration, bool)
	// KnownAt is known_at(g), if recorded.
	KnownAt(g GroupID) (time.Time, bool)
	// Expired says whether g passed its lifetime.
	Expired(g GroupID) bool

	DropQueuedAsks(g GroupID)
	ClosePromises(g GroupID)
	SendHolding(g GroupID)
	// DropGroup drops a failed group's queued traffic, offers and store (drop_group).
	DropGroup(g GroupID)
	// StartDecode takes the decode's snapshot now and runs its work on a worker; the result comes
	// back as machine.Decoded with op. started is false for a type without a decode (the claim
	// alone); held is the count the snapshot took.
	StartDecode(g GroupID, op uint64) (held int, started bool)

	// The claims (§1.5) are the machineEnv's: the Node keeps them (nodeprobe.go). JudgeProbe gives the
	// verdict on a claimant's probe, once, before a later duty does anything else; SettleByClaims
	// says whether the views and the claims settled the group, so the late decode doesn't run.
	JudgeProbe(g GroupID)
	SettleByClaims(g GroupID) bool
}

// machine is the group machine over the groups it knows.
type machine[E any] struct {
	groups map[GroupID]*machineGroup[E]
}

// newMachine is a machine with no groups.
func newMachine[E any]() *machine[E] {
	return &machine[E]{groups: make(map[GroupID]*machineGroup[E])}
}

// Group is g's state, made COLLECTING on first use.
func (m *machine[E]) Group(g GroupID) *machineGroup[E] {
	s := m.groups[g]
	if s == nil {
		s = &machineGroup[E]{}
		m.groups[g] = s
	}
	return s
}

// Lookup is g's state, nil when the machine has none.
func (m *machine[E]) Lookup(g GroupID) *machineGroup[E] { return m.groups[g] }

// Put sets g's state.
func (m *machine[E]) Put(g GroupID, s *machineGroup[E]) { m.groups[g] = s }

// Forget drops g's state.
func (m *machine[E]) Forget(g GroupID) { delete(m.groups, g) }

// Len is the number of groups with a state.
func (m *machine[E]) Len() int { return len(m.groups) }

// All is every group with its state, in no set order.
func (m *machine[E]) All() iter.Seq2[GroupID, *machineGroup[E]] {
	return func(yield func(GroupID, *machineGroup[E]) bool) {
		for g, s := range m.groups {
			if !yield(g, s) {
				return
			}
		}
	}
}

// CheckCompletion is check_completion(g), after a chunk of g was accepted or filled: a COLLECTING
// group whose interest is satisfied completes, stops its asks, closes its promises, and either
// decodes at once or arms its later duty. The holding the binding sends next carries the claims.
func (m *machine[E]) CheckCompletion(env machineEnv, g GroupID) {
	s := m.Group(g)
	if s.State != groupCollecting || !env.Holdings().InterestSatisfied(g, env.Interest(g), env.IndexCount(g), env.Threshold(g)) {
		return
	}
	s.StopPull = true
	env.Event(g, EvCompleted)
	env.DropQueuedAsks(g)
	if env.DecodeAtK(g) {
		s.State = groupDecoding
	} else {
		s.State = groupComplete
		if d, ok := env.DecodeLater(g); ok {
			at, known := env.KnownAt(g)
			if !known {
				at = env.Now()
			}
			m.Arm(env, g, at.Add(d))
		}
	}
	env.ClosePromises(g)
	if s.State == groupDecoding {
		m.StartDecode(env, g)
	}
}

// Published is publish's completion (seacast.md §5.1): the source holds every chunk of g from the
// start, so g is COMPLETE and its pull stopped at once, with no decode. Its asks and promises go, as
// at check_completion. A later duty armed before stays, as publish leaves reconsider_at (seacast.md
// §4.7): it gives a probe still waiting its verdict, and then finds the group whole.
func (m *machine[E]) Published(env machineEnv, g GroupID) {
	s := m.Group(g)
	s.State, s.StopPull = groupComplete, true
	env.Event(g, EvCompleted)
	env.DropQueuedAsks(g)
	env.ClosePromises(g)
}

// Arm is arm(g, at): a later duty that fires at at unless re-armed or the group was taken up
// meanwhile.
func (m *machine[E]) Arm(env machineEnv, g GroupID, at time.Time) {
	m.Group(g).ReconsiderAt = at
	env.Event(g, EvArmed)
	env.After(max(0, at.Sub(env.Now())), Timer{Group: g, At: at})
}

// Timer is a later duty's return: reconsider(t.Group, t.At).
func (m *machine[E]) Timer(env machineEnv, t Timer) { m.Reconsider(env, t.Group, t.At) }

// Reconsider is reconsider(g, at): a stale or re-armed timer, or a group no longer COMPLETE, does
// nothing; a group whole in the node's holdings needs nothing rebuilt; then the views and the
// claims; otherwise the late decode, as at K.
func (m *machine[E]) Reconsider(env machineEnv, g GroupID, at time.Time) {
	s := m.groups[g]
	if s == nil || !s.ReconsiderAt.Equal(at) || s.State != groupComplete {
		return
	}
	s.ReconsiderAt = time.Time{}
	if !env.Known(g) {
		return
	}
	env.JudgeProbe(g)
	if h := env.Holdings()[g]; h != nil && h.Bits.Count() >= env.IndexCount(g) {
		env.Event(g, EvDutyCancelled)
		return
	}
	if env.SettleByClaims(g) {
		return
	}
	s.State = groupDecoding
	env.Event(g, EvLateDecode)
	env.SendHolding(g)
	m.StartDecode(env, g)
}

// StartDecode starts decode_group(g) with a new token, if the type has a decode.
func (m *machine[E]) StartDecode(env machineEnv, g GroupID) {
	env.Event(g, EvDecodeStarted)
	s := m.Group(g)
	if held, ok := env.StartDecode(g, s.DecodeOp+1); ok {
		s.DecodeOp++
		s.DecodeHeld = held
	}
}

// Decoding says whether g waits for decode op's result.
func (m *machine[E]) Decoding(g GroupID, op uint64) bool {
	s := m.groups[g]
	return s != nil && s.State == groupDecoding && s.DecodeOp == op
}

// Decoded takes a decode's result. A result for another decode, for a group no longer DECODING or
// for an expired group is stale. A failed decode drops the group's traffic and promises and
// leaves it INVALID, its pull stopped (drop_group). install is true when the binding installs the result's cells and then
// calls Installed.
func (m *machine[E]) Decoded(env machineEnv, g GroupID, op uint64, ok bool) (install bool) {
	s := m.groups[g]
	if s == nil || s.DecodeOp != op || s.State != groupDecoding || env.Expired(g) {
		env.Event(g, EvDecodeStale)
		return false
	}
	if !ok {
		env.Event(g, EvDecodeFailed)
		env.DropGroup(g)
		env.ClosePromises(g)
		m.groups[g] = &machineGroup[E]{State: groupInvalid, StopPull: true}
		return false
	}
	s.DecodedOK = s.DecodeHeld >= env.Threshold(g)
	return true
}

// Installed ends a decode whose cells the binding installed: the group is COMPLETE and its
// holding goes out.
func (m *machine[E]) Installed(env machineEnv, g GroupID) {
	m.Group(g).State = groupComplete
	env.Event(g, EvDecodeDone)
	env.SendHolding(g)
}
