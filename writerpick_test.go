package seacast

import (
	"math/rand/v2"
	"sync"
	"testing"
	"time"
)

// pickScan is pick as it was before the writer counted holders: for each candidate it asks every
// peer's record whether it holds the candidate's index. It is the reference of TestPickMatchesScan.
func pickScan(w *Writer, q Queue, ks []int) int {
	if w.cfg.pickOrder() != PickRarest {
		return ks[0]
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	best, bestK := -1, ks[0]
	for _, k := range ks {
		e := q.At(LaneNormal, k)
		c, _ := e.Items[e.chunkItem()].chunk()
		h := 0
		for _, m := range w.peerHas {
			if m.has(c.Group, c.Index) {
				h++
			}
		}
		if best < 0 || h < best {
			best, bestK = h, k
		}
	}
	return bestK
}

// checkHolders fails the test unless w's holder counts equal a scan of the peers' records for every
// index of groups up to the longest record's or count's end and 16 past it, and every group counted
// has a positive sum that equals its counts'.
func checkHolders(t *testing.T, w *Writer, groups []GroupID, what string) {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.cfg.pickOrder() != PickRarest { // the counts serve PickRarest alone
		if len(w.holders) != 0 {
			t.Fatalf("%s: without card 9, %d groups counted", what, len(w.holders))
		}
		return
	}
	top := uint32(16)
	for _, m := range w.peerHas {
		for _, b := range m {
			top = max(top, uint32(len(b))*8+16)
		}
	}
	for _, hc := range w.holders {
		top = max(top, uint32(len(hc.n))+16)
	}
	for _, g := range groups {
		for i := range top {
			n := 0
			for _, m := range w.peerHas {
				if m.has(g, i) {
					n++
				}
			}
			if got := w.holdersOf(g, i); got != n {
				t.Fatalf("%s: %x index %d: holders %d, the records %d", what, g, i, got, n)
			}
		}
	}
	for g, hc := range w.holders {
		sum := int64(0)
		for _, x := range hc.n {
			if x < 0 {
				t.Fatalf("%s: %x: a negative count", what, g)
			}
			sum += int64(x)
		}
		if len(hc.n) > 0 && hc.n[len(hc.n)-1] == 0 {
			t.Fatalf("%s: %x: counts kept past the highest index held", what, g)
		}
		if hc.total <= 0 || hc.total != sum {
			t.Fatalf("%s: %x: total %d, counts' sum %d", what, g, hc.total, sum)
		}
	}
}

// randBits is a bitmap of up to four bytes, empty one time in five.
func randBits(rng *rand.Rand) Bits {
	if rng.IntN(5) == 0 {
		return nil
	}
	b := make(Bits, 1+rng.IntN(4))
	for x := range b {
		b[x] = byte(rng.Uint32())
		if rng.IntN(2) == 0 {
			b[x] |= byte(rng.Uint32())
		}
	}
	return b
}

// TestPickMatchesScan drives a writer's peers' records through random holdings, claims (some past
// MaxHaveBytes' bound), forgotten holdings, expiries, and ends closed and opened, and checks after
// each change that the holder counts equal a scan of the records, and now and then that pick, over a
// random queue, gives the entry pickScan gives: with ties, entries no peer holds, indices past a
// bitmap's end, and without card 9. Under the race detector, which makes it about five times slower,
// and under -short it runs a fifth of the trials; a plain run checks them all.
func TestPickMatchesScan(t *testing.T) {
	rng := rand.New(rand.NewPCG(649, 1))
	clock := func() time.Time { return time.Unix(100, 0) }
	trials := 300
	if raceOn || testing.Short() {
		trials = 60
	}
	calls, zero, some, ties := 0, 0, 0, 0 // some: the rarest held by a peer or more
	for trial := range trials {
		cfg := WriterConfig{Pick: PickRarest}
		switch trial % 10 {
		case 0:
			cfg = WriterConfig{}
		case 1:
			cfg = WriterConfig{Rarest: true} // the deprecated form
		}
		w := NewWriter(wideRoom(clock), clock, func(End, Report) {}, cfg)
		rarest := cfg.pickOrder() == PickRarest
		groups := make([]GroupID, 1+rng.IntN(5))
		for j := range groups {
			groups[j] = rigGroup(byte(j))
		}
		ends := make([]End, 1+rng.IntN(12))
		for e := range ends {
			ends[e] = End{kind: ExchangeLink, number: uint64(e + 1), generation: 1}
			w.open(ends[e])
		}
		const top = 40 // the indices checked and drawn
		for op := range 80 {
			g := groups[rng.IntN(len(groups))]
			end := ends[rng.IntN(len(ends))]
			what := ""
			switch r := rng.IntN(100); {
			case r < 45:
				what = "holding"
				w.notePeerHas(end, g, randBits(rng))
			case r < 55:
				what = "claim"
				n := rng.IntN(top)
				if rng.IntN(10) == 0 {
					n = MaxHaveBytes*8 + rng.IntN(16) // past the bound, which Set ignores
				}
				w.notePeerClaims(end, g, n)
			case r < 66:
				what = "forget the holding"
				w.forgetPeerHas(end, g)
			case r < 71:
				what = "expiry"
				w.forgetGroup(g)
			case r < 77:
				what = "close"
				w.close(end)
			default:
				what = "open"
				w.open(end)
			}
			checkHolders(t, w, groups, what)
			if op%4 != 3 {
				continue
			}
			q := NewQueue(1000, nil)
			n := 1 + rng.IntN(30)
			for range n {
				e := Entry{Lane: LaneNormal}
				if rng.IntN(4) == 0 { // a control item ahead of the chunk
					e.Items = append(e.Items, EntryItem{Msg: Prune{ObjectType: TypePayload}})
				}
				e.Items = append(e.Items, EntryItem{Msg: rigChunk(groups[rng.IntN(len(groups))], uint32(rng.IntN(top)))})
				q.Push(e)
			}
			var ks []int
			for k := range n {
				if rng.IntN(3) != 0 {
					ks = append(ks, k)
				}
			}
			if len(ks) == 0 {
				ks = []int{rng.IntN(n)}
			}
			want, got := pickScan(w, q, ks), w.pick(q, ks)
			calls++
			if got != want {
				t.Fatalf("trial %d op %d (rarest %v, ks %v): pick %d, the scan %d", trial, op, rarest, ks, got, want)
			}
			if !rarest {
				continue
			}
			held := func(k int) int {
				e := q.At(LaneNormal, k)
				c, _ := e.Items[e.chunkItem()].chunk()
				w.mu.Lock()
				defer w.mu.Unlock()
				return w.holdersOf(c.Group, c.Index)
			}
			if held(want) == 0 {
				zero++
			} else {
				some++
			}
			for _, k := range ks {
				if k != want && held(k) == held(want) {
					ties++
					break
				}
			}
		}
	}
	// The draw must reach the cases it names, or the test checks less than it says.
	t.Logf("%d picks; under card 9, %d pick an entry no peer holds, %d one a peer or more holds, %d with a tie", calls, zero, some, ties)
	if zero < trials || some < trials || ties < trials {
		t.Fatalf("the draw reached %d picks; %d no peer holds, %d a peer holds, %d with a tie: too few", calls, zero, some, ties)
	}
}

// TestPickConcurrent runs picks from two goroutines beside the node's changes to the peers'
// records, as the writer's ends and the node's goroutine do, and then checks the counts against
// the records. Under -race it checks that the counts are read and written under the writer's lock.
func TestPickConcurrent(t *testing.T) {
	clock := func() time.Time { return time.Unix(100, 0) }
	w := NewWriter(wideRoom(clock), clock, func(End, Report) {}, WriterConfig{Pick: PickRarest})
	groups := []GroupID{rigGroup(1), rigGroup(2), rigGroup(3)}
	ends := make([]End, 6)
	for e := range ends {
		ends[e] = End{kind: ExchangeLink, number: uint64(e + 1), generation: 1}
		w.open(ends[e])
	}
	q := NewQueue(100, nil)
	var ks []int
	for k := range 20 {
		q.Push(Entry{Lane: LaneNormal, Items: []EntryItem{{Msg: rigChunk(groups[k%3], uint32(k))}}})
		ks = append(ks, k)
	}
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 2 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				q.Lock()
				w.pick(q, ks)
				q.Unlock()
			}
		})
	}
	rng := rand.New(rand.NewPCG(649, 3))
	for range 3000 {
		g, end := groups[rng.IntN(3)], ends[rng.IntN(len(ends))]
		switch rng.IntN(4) {
		case 0, 1:
			w.notePeerHas(end, g, randBits(rng))
		case 2:
			w.notePeerClaims(end, g, rng.IntN(24))
		default:
			w.forgetPeerHas(end, g)
		}
	}
	close(stop)
	wg.Wait()
	checkHolders(t, w, groups, "after the concurrent run")
}
