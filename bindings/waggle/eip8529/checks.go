package eip8529

import (
	"math"
	"time"
)

// InclusionDelay is MIN_ATTESTATION_INCLUSION_DELAY_PQ: an aggregate of slot X is tracked until the
// end of slot X + InclusionDelay, the slot of the first block that can include it.
const InclusionDelay = 2

// Checks is the client's part of EIP-8529's validation: the checks that need the chain, the
// header's hash_tree_root (the PQ fork's progressive SSZ) and leanXMSS. The package makes the others:
// the shape of each message, the header's layout among it (ParseHeader), the tracking window, the
// ids per sender, the first header per slot and aggregator, the header's root, slot and aggregator
// against the id, and the chunks' inclusion proofs.
type Checks interface {
	// CheckID makes the checks of an AggregateID that need the chain: the message's topic is the fork
	// digest of the epoch of id.Slot (an IGNORE, ErrIgnore of package waggle), and id.Aggregator is in
	// the aggregation committee of one of the committees of id.Slot (a REJECT, wire.ErrViolation).
	CheckID(id AggregateID) error
	// HeaderRoot is the hash_tree_root of message, an AggregateHeader whose layout ParseHeader read.
	// An error is a REJECT.
	HeaderRoot(message []byte) (Root, error)
	// VerifyHeader makes the header's checks of the beacon_aggregate_and_proof gossip validation of
	// the PQ fork, its leanXMSS signature among them, off the caller's goroutine. It calls done once,
	// with nil or the REJECT's error. id is the message's, whose root, slot and aggregator the package
	// checked against the header before.
	VerifyHeader(id AggregateID, signed []byte, done func(error))
	// VerifyAggregate makes the checks of a complete aggregate that the header's left out,
	// stark_verify_aggregates among them, on the decode worker. An error makes the aggregate
	// invalid, and no peer is penalised for it.
	VerifyAggregate(id AggregateID, signed, proof []byte) error
}

// Clock is the slot clock the package holds aggregates to their tracking window with.
type Clock struct {
	Genesis   time.Time
	Slot      time.Duration // the length of a slot
	Disparity time.Duration // MAXIMUM_GOSSIP_CLOCK_DISPARITY
	Now       func() time.Time
}

// Window is the tracking window of an aggregate of slot: from the slot's start less the disparity,
// before which it is from a future slot, to the disparity after the end of slot + InclusionDelay. ok
// is false for a slot too far ahead for the clock to place, which is from the future.
func (c Clock) Window(slot uint64) (from, to time.Time, ok bool) {
	if c.Slot <= 0 || slot > uint64(math.MaxInt64/int64(c.Slot))-InclusionDelay-1 {
		return time.Time{}, time.Time{}, false
	}
	start := c.Genesis.Add(time.Duration(slot) * c.Slot)
	return start.Add(-c.Disparity), start.Add((InclusionDelay+1)*c.Slot + c.Disparity), true
}

// InWindow says whether now is within the tracking window of an aggregate of slot, its edges
// included.
func (c Clock) InWindow(slot uint64) bool {
	from, to, ok := c.Window(slot)
	if !ok {
		return false
	}
	now := c.Now()
	return !now.Before(from) && !now.After(to)
}
