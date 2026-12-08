package eip8529

import (
	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
)

// candidate is a header that arrived with a chunk whose branch checks against it, for a group whose
// header the node doesn't hold: the client checks it (Checks.VerifyHeader), or it waits its turn.
type candidate struct {
	g      seacast.GroupID
	id     AggregateID
	signed []byte
	root   Root // its proof_chunks_root
	from   peer.ID
}

// seatCheck is a seat's headers under the client's check: one at a time (cur), and the latest other
// that arrived meanwhile (next), checked if cur fails. EIP-8529 bounds what a node keeps of a seat's
// aggregates before it holds a header; this keeps two headers.
type seatCheck struct{ cur, next *candidate }

// pending says whether a header of g, of seat s, is under check or waits as the seat's next: g's
// gate is closed, so its chunks wait (VerdictDefer) and its offers aren't asked. Under t.mu.
func (t *Type) pending(g seacast.GroupID, s seat) bool {
	sc := t.checking[s]
	return sc != nil && (sc.cur.g == g || sc.next != nil && sc.next.g == g)
}

// pendingRoot is the proof_chunks_root of g's header under check or waiting as its seat's next, if
// there is one. Two headers of one group have one root: the group's key names the header's
// hash_tree_root, which commits to it. Under t.mu.
func (t *Type) pendingRoot(g seacast.GroupID, s seat) (Root, bool) {
	sc := t.checking[s]
	switch {
	case sc == nil:
		return Root{}, false
	case sc.cur.g == g:
		return sc.cur.root, true
	case sc.next != nil && sc.next.g == g:
		return sc.next.root, true
	}
	return Root{}, false
}

// offer takes a candidate of seat s: it is checked now if the seat has none under check, and
// otherwise replaces the seat's next. Under t.mu. It returns the candidate to check now, if any, and
// a group whose gate opens since the candidate it waited with was replaced, if any.
func (t *Type) offer(s seat, c *candidate) (start *candidate, reopen seacast.GroupID) {
	sc := t.checking[s]
	if sc == nil {
		t.checking[s] = &seatCheck{cur: c}
		return c, ""
	}
	if old := sc.next; old != nil && old.g != c.g && old.g != sc.cur.g {
		reopen = old.g
	}
	sc.next = c
	return nil, reopen
}

// hold makes signed, whose proof_chunks_root is root, the header the node holds of seat s, for its
// aggregate g, which the type tracks: the seat's other aggregates are no longer tracked, and the
// checks of its headers end. It returns the groups whose gates were closed for those checks, which
// the caller opens (Config.Gate) once it released t.mu. Under t.mu.
func (t *Type) hold(s seat, g seacast.GroupID, signed []byte, root Root) (open []seacast.GroupID) {
	if sc := t.checking[s]; sc != nil {
		delete(t.checking, s)
		open = append(open, sc.cur.g)
		if sc.next != nil && sc.next.g != sc.cur.g {
			open = append(open, sc.next.g)
		}
	}
	t.held[s] = g
	for o, a := range t.groups {
		if a.seat() == s && o != g {
			a.gone = true
		}
	}
	if a := t.groups[g]; a != nil {
		a.signed, a.root = signed, root
	}
	return open
}

// verify has the client check c, of seat s, off the caller's goroutine. Not under t.mu.
func (t *Type) verify(s seat, c *candidate) {
	t.cfg.Checks.VerifyHeader(c.id, c.signed, func(err error) { t.checked(s, c, err) })
}

// checked is the end of c's check, with err nil if it passed. The type's outcome is set first, so
// that the groups it opens are authenticable when the host runs HeaderValidated (Config.Gate):
//   - a header that passed is held, and its seat's other aggregates are no longer tracked; its
//     group's gate opens, and the next's, if another group's, so that its chunks go;
//   - one that failed is dropped and its sender reported (Config.Violation). The seat's next, if
//     any, is checked now, and the failed one's group stays closed if it is the next's; otherwise it
//     opens, and its chunks, with no header, go. Its offers are asked again, which brings another
//     peer's header.
//
// A check whose seat's window ended meanwhile is dropped with it, whether or not the type swept it:
// no header is held and no gate opens. The copies that wait for it in the node's deferred store go
// at the node's heartbeat once their group expires or their slot leaves the live window. A header
// that failed is reported whatever became of its check: swept, or ended by a header the seat came
// to hold.
func (t *Type) checked(s seat, c *candidate, err error) {
	t.mu.Lock()
	sc := t.checking[s]
	if sc == nil || sc.cur != c {
		t.mu.Unlock()
		if err != nil && t.cfg.Violation != nil {
			t.cfg.Violation(c.from, err)
		}
		return
	}
	if t.ended(s.slot, t.cfg.Clock.Now()) {
		delete(t.checking, s)
		t.mu.Unlock()
		if err != nil && t.cfg.Violation != nil {
			t.cfg.Violation(c.from, err)
		}
		return
	}
	var open []seacast.GroupID
	var next *candidate
	if err == nil {
		open = t.hold(s, c.g, c.signed, c.root)
		if a := t.groups[c.g]; a != nil {
			a.holders[c.from] = true
		}
	} else {
		if next = sc.next; next != nil {
			sc.cur, sc.next = next, nil
		} else {
			delete(t.checking, s)
		}
		if next == nil || next.g != c.g {
			open = append(open, c.g)
		}
	}
	t.mu.Unlock()
	if err != nil && t.cfg.Violation != nil {
		t.cfg.Violation(c.from, err)
	}
	for _, g := range open {
		t.cfg.Gate(g.Key())
	}
	if next != nil {
		t.verify(s, next)
	}
}
