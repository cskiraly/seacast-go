package eip8529

import (
	"crypto/sha256"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
)

// Config is an aggregate type's setting.
type Config struct {
	// Type is the type's id among the node's types.
	Type seacast.TypeID
	// Checks is the client's part of the validation.
	Checks Checks
	// Clock holds the aggregates to their tracking window.
	Clock Clock
}

// seat is an aggregate's slot and aggregator. A node holds the header of one aggregate per seat, the
// first valid one it received.
type seat struct{ slot, aggregator uint64 }

// aggregate is what the type keeps of one tracked aggregate, a group of the node.
type aggregate struct {
	id AggregateID
	// gone: the type stopped tracking it before its window ended, as another aggregate's header
	// holds its seat.
	gone bool
}

// Type is EIP-8529's aggregate as an object type of the node and an attached type of the Waggle
// binding in EIP-8529's format (waggle.ObjectIDs): a group is an aggregate, named by its
// AggregateID, and its 64 chunks are the proof's.
type Type struct {
	cfg Config

	mu     sync.Mutex
	groups map[seacast.GroupID]*aggregate
	// held is the aggregate whose header the node holds, per seat.
	held map[seat]seacast.GroupID
	// first is the AggregateID each sender sent first per seat: a second one is a REJECT, also after
	// the type dropped the first's aggregate, until the seat's window ends.
	first map[peer.ID]map[seat]Root
	// swept is when the type last dropped what is past its window.
	swept time.Time
}

// New is an aggregate type with cfg.
func New(cfg Config) *Type {
	return &Type{cfg: cfg, groups: map[seacast.GroupID]*aggregate{}, held: map[seat]seacast.GroupID{},
		first: map[peer.ID]map[seat]Root{}}
}

// groupOf is the group of the aggregate id names. Its key is the SHA-256 of the whole id, not the
// header's root alone: two ids with one root and another slot or aggregator, of which one is made
// up, are two groups, so one that arrives first doesn't take the other's place. A header that
// arrives under the made-up one fails the check of its slot and aggregator. The key is the type's
// own: EIP-8529's messages carry the id, and the header's check opens the gate of this key.
func (t *Type) groupOf(id AggregateID) seacast.GroupID {
	return seacast.NewGroupID(t.cfg.Type, sha256.Sum256(id.Bytes()), 0)
}

// IndexCount is a group's number of chunks, TotalChunks (seacast.ObjectType).
func (t *Type) IndexCount(seacast.GroupID) int { return TotalChunks }

// Threshold is the chunks a group needs: all of them.
func (t *Type) Threshold(seacast.GroupID) int { return TotalChunks }

// SlotOf is the slot of g's aggregate (seacast.Slotted).
func (t *Type) SlotOf(g seacast.GroupID) (uint64, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if a := t.groups[g]; a != nil {
		return a.id.Slot, true
	}
	return 0, false
}

// ended says whether the tracking window of an aggregate of slot ended at now.
func (t *Type) ended(slot uint64, now time.Time) bool {
	_, to, ok := t.cfg.Clock.Window(slot)
	return !ok || now.After(to)
}

// sweep drops what is past its window, at most once a slot; under t.mu.
func (t *Type) sweep(now time.Time) {
	if now.Sub(t.swept) < t.cfg.Clock.Slot {
		return
	}
	t.swept = now
	for g, a := range t.groups {
		if t.ended(a.id.Slot, now) {
			delete(t.groups, g)
		}
	}
	for s := range t.held {
		if t.ended(s.slot, now) {
			delete(t.held, s)
		}
	}
	for p, seats := range t.first {
		for s := range seats {
			if t.ended(s.slot, now) {
				delete(seats, s)
			}
		}
		if len(seats) == 0 {
			delete(t.first, p)
		}
	}
}
