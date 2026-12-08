package interop

import (
	"testing"
	"time"
)

// TestPair links one of ours to one of theirs, under each profile; each publishes an aggregate, and
// each reassembles the other's once, with no REJECT on either side and the header at most once per
// directed pair and aggregate.
func TestPair(t *testing.T) {
	for _, p := range []profile{eipTimes, draftTimes} {
		t.Run(p.name, func(t *testing.T) {
			tn := newNet(t, p, true, false)
			tn.connect(0, 1)
			a := tn.publish(0, nowSlot, 1, 100_000)
			b := tn.publish(1, nowSlot, 2, 100_000)
			tn.await(10*time.Second, a, b)
			tn.clean()
		})
	}
}

// TestLines runs the lines ours–theirs–ours and theirs–ours–theirs under each profile, so that each
// side relays the other's aggregates. Both ends publish one; every node reassembles each aggregate
// but its own, once.
func TestLines(t *testing.T) {
	for _, p := range []profile{eipTimes, draftTimes} {
		for _, c := range []struct {
			name  string
			kinds []bool
		}{
			{"ours-theirs-ours", []bool{true, false, true}},
			{"theirs-ours-theirs", []bool{false, true, false}},
		} {
			t.Run(p.name+"/"+c.name, func(t *testing.T) {
				tn := newNet(t, p, c.kinds...)
				tn.connect(0, 1)
				tn.connect(1, 2)
				a := tn.publish(0, nowSlot, 1, 100_000)
				b := tn.publish(2, nowSlot, 2, 100_000)
				tn.await(10*time.Second, a, b)
				tn.clean()
			})
		}
	}
}
