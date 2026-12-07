package eip8529

import (
	"fmt"

	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/wire"
)

// ObjectID is g's AggregateID, SSZ serialized; false for a group the type doesn't track.
func (t *Type) ObjectID(g seacast.GroupID) ([]byte, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if a := t.groups[g]; a != nil {
		return a.id.Bytes(), true
	}
	return nil, false
}

// Parse checks that a message is well-formed, recording nothing: objectID is an AggregateID, and
// pieces, if any, are an AggregatePiece within EIP-8529's limits, its header, if any, with a
// SignedAggregateHeader's layout. An error is ErrMalformed, a REJECT.
func (t *Type) Parse(objectID, pieces []byte) error {
	if _, err := ParseID(objectID); err != nil {
		return err
	}
	if len(pieces) == 0 {
		return nil
	}
	p, err := DecodePieces(pieces)
	if err != nil {
		return err
	}
	if p.Header != nil {
		if _, err := ParseHeader(p.Header); err != nil {
			return err
		}
	}
	return nil
}

// Group is the group of the aggregate a well-formed message's objectID names, after the checks of
// its AggregateID in EIP-8529's order: the tracking window (IGNORE), the client's CheckID (the fork
// digest, an IGNORE, and the aggregator, a REJECT), no other AggregateID of the same slot and
// aggregator from p before (REJECT), and no header held of another aggregate of them (IGNORE). It
// starts to track the aggregate, and records the id as p's for its slot and aggregator once the
// checks before that rule pass.
func (t *Type) Group(p peer.ID, objectID []byte) (seacast.GroupID, error) {
	id, err := ParseID(objectID)
	if err != nil {
		return "", err
	}
	if !t.cfg.Clock.InWindow(id.Slot) {
		return "", fmt.Errorf("%w: eip8529: an aggregate of slot %d, outside its tracking window", waggle.ErrIgnore, id.Slot)
	}
	if err := t.cfg.Checks.CheckID(id); err != nil {
		return "", err
	}
	s, g := seat{id.Slot, id.Aggregator}, t.groupOf(id)
	t.mu.Lock()
	defer t.mu.Unlock()
	t.sweep(t.cfg.Clock.Now())
	seats := t.first[p]
	if seats == nil {
		seats = map[seat]Root{}
		t.first[p] = seats
	}
	if r, ok := seats[s]; !ok {
		seats[s] = id.HeaderRoot
	} else if r != id.HeaderRoot {
		return "", fmt.Errorf("%w: eip8529: a second aggregate of slot %d and aggregator %d", wire.ErrViolation, id.Slot, id.Aggregator)
	}
	if h, ok := t.held[s]; ok && h != g {
		return "", fmt.Errorf("%w: eip8529: another aggregate's header holds slot %d and aggregator %d", waggle.ErrIgnore, id.Slot, id.Aggregator)
	}
	if t.groups[g] == nil {
		t.groups[g] = &aggregate{id: id}
	}
	return g, nil
}

// Live says whether the type still tracks g: its tracking window has not ended, and no other
// aggregate's header holds its seat.
func (t *Type) Live(g seacast.GroupID) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	a := t.groups[g]
	return a != nil && !a.gone && !t.ended(a.id.Slot, t.cfg.Clock.Now())
}
