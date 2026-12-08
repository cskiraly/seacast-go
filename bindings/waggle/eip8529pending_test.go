package waggle_test

import (
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/bindings/waggle/eip8529"
)

// pendingProfile is a timing profile of a node's pushes and asks: EIP-8529's, where only the source
// pushes and the others ask at once, and the 27 November draft's (KW1's), where a relay pushes to
// two peers for 250 ms and asks once 100 ms have run.
type pendingProfile struct {
	name string
	set  func(c *seacast.Config)
}

var pendingProfiles = []pendingProfile{
	{"0/0", func(c *seacast.Config) { c.RNode, c.SourceR = 0, 2 }},
	{"250/100", func(c *seacast.Config) {
		c.RNode, c.SourceR, c.PushPhase, c.StartDelay = 2, 2, 250*time.Millisecond, 100*time.Millisecond
	}},
}

// pendingResult is what a run of runPending came to: the copies the nodes' cores deferred during a
// header's check (the counter Defer), the most copies of one sender a node's deferred store can
// have held at once (pendingTrack's peak, at least the store's), and the aggregates a node other
// than their aggregator never decoded.
type pendingResult struct {
	deferred      int64
	peak, missing int
}

// runPending runs, in t's bubble, n nodes linked in memory on a circulant graph of degree 8 (each
// node to those 1, 3, 9 and 27 away), each the aggregator of one aggregate a slot over three slots,
// all of a slot published at once, under profile p and with perPeer as the core's PendingPerPeer. A
// node checks one header at a time, each check taking check. A proof is 64 chunks of 64 bytes: the
// links carry no rate, so a peer's pushes and answers arrive during the check, and with chunks this
// small the writer's room of DefaultRoomBytes bounds none of them.
func runPending(t *testing.T, p pendingProfile, n, perPeer int, check time.Duration) pendingResult {
	const slots = 3
	var links [][2]int
	for i := range n {
		for _, d := range []int{1, 3, 9, 27} {
			links = append(links, [2]int{i, (i + d) % n})
		}
	}
	var deferred atomic.Int64
	track := newPendingTrack(n)
	m := newMemWoofNet(t, n, links, track, func(_ int, w *woofNode, c *waggle.Config) {
		w.checks.per = check
		c.Driver.Node.PendingPerPeer = perPeer
		p.set(&c.Driver.Node)
		c.Driver.Node.Counted = func(r seacast.Counter) {
			if seacast.CounterName(r) == "Defer" {
				deferred.Add(1)
			}
		}
	})
	for s := range uint64(slots) {
		if s > 0 {
			time.Sleep(12 * time.Second)
		}
		for i := range n {
			proof := make([]byte, 64*64)
			for k := range proof {
				proof[k] = byte(k*31 + i + int(s)*7)
			}
			m.publish(i, 10+s, uint64(i), proof)
		}
	}
	time.Sleep(12 * time.Second)
	synctest.Wait()
	m.clean()
	var missing int
	for _, w := range m.ws {
		ids := map[eip8529.AggregateID]bool{}
		for _, a := range w.aggregates() {
			ids[a.ID] = true
		}
		missing += (n-1)*slots - len(ids)
	}
	return pendingResult{deferred: deferred.Load(), peak: track.Peak(), missing: missing}
}

// TestEIP8529PendingPerPeer runs 64 aggregates a slot over three slots (runPending) under each
// timing profile, with PendingPerPeer at seacast.DefaultLimits.PendingPerPeer and a header check of
// 2 ms. It checks only that every node decodes every aggregate but its own, with no fault and no
// violation. It logs pendingTrack's peak, an upper bound on the copies of one sender that a node's
// deferred store held at once, which may overcount. That bound passes 64 under EIP-8529's timings,
// as a node asks for chunks while their header is under check, so copies may be refused. The nodes
// complete here only because each has 8 peers to get a refused copy from. On a line a refused copy
// has no other source, and its sender's send-once never sends it again: with PendingPerPeer 0,
// TestEIP8529PackageDelivers, a line of four over go-waggle, failed to complete in four runs of
// four (newWoofNet sets it for that reason). Under the race detector it runs 16 nodes, for the
// races alone.
func TestEIP8529PendingPerPeer(t *testing.T) {
	if testing.Short() {
		t.Skip("64 nodes over 48 s of the bubble's time")
	}
	n := 64
	if raceOn {
		n = 16
	}
	for _, p := range pendingProfiles {
		t.Run(p.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := runPending(t, p, n, seacast.DefaultLimits.PendingPerPeer, 2*time.Millisecond)
				t.Logf("%d nodes: %d copies deferred; at most %d of one sender held at once", n, r.deferred, r.peak)
				if r.missing > 0 {
					t.Errorf("%d aggregates not decoded", r.missing)
				}
			})
		})
	}
}
