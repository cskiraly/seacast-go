package seacast

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// fakeEnv answers the machine's questions from its fields and logs every effect and event in order.
type fakeEnv struct {
	now       time.Time
	known     bool
	n         int // the group's index count
	threshold int
	holdings  Holdings
	interest  *Bits
	atK       bool
	later     time.Duration // 0: the type sets none
	knownAt   time.Time     // zero: not recorded
	expired   bool
	settle    bool
	decodes   bool // the type has a decode
	held      int
	log       []string
}

func (e *fakeEnv) Now() time.Time { return e.now }
func (e *fakeEnv) After(d time.Duration, t Timer) {
	e.log = append(e.log, fmt.Sprintf("after %v at %v", d, t.At.Sub(e.now)))
}
func (e *fakeEnv) Event(_ GroupID, ev Event) {
	e.log = append(e.log, [...]string{"completed", "armed", "cancelled", "late", "started", "stale", "failed", "done"}[ev])
}
func (e *fakeEnv) Known(GroupID) bool     { return e.known }
func (e *fakeEnv) Holdings() Holdings     { return e.holdings }
func (e *fakeEnv) Interest(GroupID) *Bits { return e.interest }
func (e *fakeEnv) IndexCount(GroupID) int { return e.n }
func (e *fakeEnv) Threshold(GroupID) int  { return e.threshold }
func (e *fakeEnv) DecodeAtK(GroupID) bool { return e.atK }
func (e *fakeEnv) DecodeLater(GroupID) (time.Duration, bool) {
	return e.later, e.later > 0
}
func (e *fakeEnv) KnownAt(GroupID) (time.Time, bool) { return e.knownAt, !e.knownAt.IsZero() }
func (e *fakeEnv) Expired(GroupID) bool              { return e.expired }
func (e *fakeEnv) DropQueuedAsks(GroupID)            { e.log = append(e.log, "drop asks") }
func (e *fakeEnv) ClosePromises(GroupID)             { e.log = append(e.log, "close promises") }
func (e *fakeEnv) SendHolding(GroupID)               { e.log = append(e.log, "holding") }
func (e *fakeEnv) DropGroup(GroupID)                 { e.log = append(e.log, "drop group") }
func (e *fakeEnv) StartDecode(_ GroupID, op uint64) (int, bool) {
	if !e.decodes {
		return 0, false
	}
	e.log = append(e.log, fmt.Sprintf("decode op %d", op))
	return e.held, true
}
func (e *fakeEnv) JudgeProbe(GroupID) { e.log = append(e.log, "judge") }
func (e *fakeEnv) SettleByClaims(GroupID) bool {
	e.log = append(e.log, "claims")
	return e.settle
}

// hold makes the node hold g's first count indices.
func (e *fakeEnv) hold(g GroupID, count int) {
	var b Bits
	for i := range count {
		b.Set(uint32(i)) // lint:ignore uintcast -- a small index.
	}
	e.holdings[g] = &Holding{Bits: b}
}

// complete makes g complete for the node: an interest of every index, K = 2 of 4, both held.
func (e *fakeEnv) complete(g GroupID) {
	e.n, e.threshold = 4, 2
	e.interest = new(Bits)
	for i := range uint32(4) {
		e.interest.Set(i)
	}
	e.hold(g, 2)
}

func env(e fakeEnv) *fakeEnv {
	e.holdings = Holdings{}
	if e.n == 0 {
		e.n = 4
	}
	return &e
}

func (e *fakeEnv) expect(t *testing.T, what string, want ...string) {
	t.Helper()
	if !slices.Equal(e.log, want) {
		t.Fatalf("%s: calls %q, want %q", what, e.log, want)
	}
	e.log = nil
}

// TestMachine is §4.6's group machine against the fork's order of effects: completion at K with a
// decode at once, completion with a later duty from known_at or from now, the later duty's stale,
// whole, settled and late-decode outcomes, and a decode's stale, failed and installed results.
func TestMachine(t *testing.T) {
	t0 := time.Unix(1000, 0)
	var key [32]byte
	g := NewGroupID(TypePayload, key, 0)

	t.Run("interest not satisfied: nothing", func(t *testing.T) {
		m, e := newMachine[int](), env(fakeEnv{now: t0})
		m.CheckCompletion(e, g)
		e.expect(t, "unsatisfied")
		if s := m.Lookup(g); s == nil || s.State != groupCollecting || s.StopPull {
			t.Fatalf("group %+v, want a COLLECTING one made", s)
		}
	})

	t.Run("decode at K", func(t *testing.T) {
		m, e := newMachine[int](), env(fakeEnv{now: t0, atK: true, decodes: true, held: 5})
		e.complete(g)
		m.CheckCompletion(e, g)
		e.expect(t, "at K", "completed", "drop asks", "close promises", "started", "decode op 1")
		s := m.Lookup(g)
		if s.State != groupDecoding || !s.StopPull || s.DecodeOp != 1 || s.DecodeHeld != 5 {
			t.Fatalf("group %+v", s)
		}
		m.CheckCompletion(e, g)
		e.expect(t, "a second completion")
	})

	t.Run("later duty from known_at, then from now", func(t *testing.T) {
		m, e := newMachine[int](), env(fakeEnv{now: t0, later: 2 * time.Second, knownAt: t0.Add(-500 * time.Millisecond)})
		e.complete(g)
		m.CheckCompletion(e, g)
		e.expect(t, "from known_at", "completed", "drop asks", "armed", "after 1.5s at 1.5s", "close promises")
		if s := m.Lookup(g); s.State != groupComplete || !s.ReconsiderAt.Equal(t0.Add(1500*time.Millisecond)) {
			t.Fatalf("group %+v", s)
		}
		m2, e2 := newMachine[int](), env(fakeEnv{now: t0, later: 2 * time.Second})
		e2.complete(g)
		m2.CheckCompletion(e2, g)
		e2.expect(t, "from now", "completed", "drop asks", "armed", "after 2s at 2s", "close promises")
		m3, e3 := newMachine[int](), env(fakeEnv{now: t0, later: time.Second, knownAt: t0.Add(-5 * time.Second)})
		e3.complete(g)
		m3.CheckCompletion(e3, g)
		e3.expect(t, "past", "completed", "drop asks", "armed", "after 0s at -4s", "close promises")
	})

	armed := func(e *fakeEnv) (*machine[int], time.Time) {
		m := newMachine[int]()
		e.complete(g)
		e.later = 2 * time.Second
		m.CheckCompletion(e, g)
		e.log = nil
		return m, m.Lookup(g).ReconsiderAt
	}

	t.Run("later duty: stale, unknown, whole, settled, late decode", func(t *testing.T) {
		e := env(fakeEnv{now: t0, known: true})
		m, at := armed(e)
		m.Reconsider(e, g, at.Add(time.Millisecond))
		e.expect(t, "another instant")
		if !m.Lookup(g).ReconsiderAt.Equal(at) {
			t.Fatal("a stale timer disarmed the duty")
		}

		e = env(fakeEnv{now: t0})
		m, at = armed(e)
		m.Timer(e, Timer{Group: g, At: at})
		e.expect(t, "unknown type")
		if s := m.Lookup(g); !s.ReconsiderAt.IsZero() || s.State != groupComplete {
			t.Fatalf("group %+v, want disarmed and COMPLETE", s)
		}

		e = env(fakeEnv{now: t0, known: true})
		m, at = armed(e)
		e.hold(g, 4)
		m.Reconsider(e, g, at)
		e.expect(t, "whole", "judge", "cancelled")

		e = env(fakeEnv{now: t0, known: true, settle: true})
		m, at = armed(e)
		m.Reconsider(e, g, at)
		e.expect(t, "settled", "judge", "claims")
		if m.Lookup(g).State != groupComplete {
			t.Fatal("settled by the claims, yet not COMPLETE")
		}

		e = env(fakeEnv{now: t0, known: true, decodes: true, held: 3})
		m, at = armed(e)
		m.Reconsider(e, g, at)
		e.expect(t, "late", "judge", "claims", "late", "holding", "started", "decode op 1")
		if s := m.Lookup(g); s.State != groupDecoding || s.DecodeOp != 1 || s.DecodeHeld != 3 {
			t.Fatalf("group %+v", s)
		}
		m.Reconsider(e, g, at)
		e.expect(t, "the same timer again")
	})

	t.Run("a type without a decode keeps its token", func(t *testing.T) {
		m, e := newMachine[int](), env(fakeEnv{now: t0, atK: true})
		e.complete(g)
		m.CheckCompletion(e, g)
		e.expect(t, "no decode", "completed", "drop asks", "close promises", "started")
		if s := m.Lookup(g); s.DecodeOp != 0 || s.State != groupDecoding {
			t.Fatalf("group %+v", s)
		}
	})

	decoding := func(e *fakeEnv) *machine[int] {
		m := newMachine[int]()
		th := e.threshold
		e.complete(g)
		e.atK, e.decodes = true, true
		m.CheckCompletion(e, g)
		e.threshold = th // the decode's own K, for DecodedOK
		m.Group(g).Ext = 7
		e.log = nil
		return m
	}

	t.Run("decode results", func(t *testing.T) {
		e := env(fakeEnv{now: t0, held: 4, threshold: 4})
		m := decoding(e)
		if m.Decoded(e, g, 2, true) {
			t.Fatal("another decode's result installed")
		}
		e.expect(t, "other op", "stale")
		e.expired = true
		if m.Decoded(e, g, 1, true) {
			t.Fatal("an expired group's result installed")
		}
		e.expect(t, "expired", "stale")
		e.expired = false
		if !m.Decoded(e, g, 1, true) {
			t.Fatal("a fresh result refused")
		}
		e.expect(t, "fresh")
		if s := m.Lookup(g); !s.DecodedOK || s.State != groupDecoding {
			t.Fatalf("group %+v, want DECODING with DecodedOK (4 held, K 4)", s)
		}
		m.Installed(e, g)
		e.expect(t, "installed", "done", "holding")
		if s := m.Lookup(g); s.State != groupComplete || s.Ext != 7 {
			t.Fatalf("group %+v", s)
		}
		if m.Decoded(e, g, 1, true) {
			t.Fatal("a COMPLETE group's result installed")
		}
		e.expect(t, "after install", "stale")

		e = env(fakeEnv{now: t0, held: 3, threshold: 4})
		m = decoding(e)
		if !m.Decoded(e, g, 1, true) || m.Lookup(g).DecodedOK {
			t.Fatal("a decode from 3 held, K 4, marked DecodedOK")
		}

		e = env(fakeEnv{now: t0})
		m = decoding(e)
		if m.Decoded(e, g, 1, false) {
			t.Fatal("a failed decode installed")
		}
		e.expect(t, "failed", "failed", "drop group", "close promises")
		if s := m.Lookup(g); s.State != groupInvalid || s.Ext != 0 || s.DecodeOp != 0 || !s.StopPull {
			t.Fatalf("group %+v, want a fresh INVALID one, its pull stopped (drop_group)", s)
		}
	})

	t.Run("groups", func(t *testing.T) {
		m := newMachine[int]()
		key[0] = 1
		h := NewGroupID(TypePayload, key, 0)
		m.Group(g)
		m.Put(h, &machineGroup[int]{State: groupInvalid})
		n := 0
		for k, s := range m.All() {
			n++
			if (k == h) != (s.State == groupInvalid) {
				t.Fatalf("group %x has %+v", k, s)
			}
		}
		m.Forget(g)
		if n != 2 || m.Len() != 1 || m.Lookup(g) != nil || m.Lookup(h) == nil {
			t.Fatalf("groups: ranged %d, len %d", n, m.Len())
		}
	})
}
