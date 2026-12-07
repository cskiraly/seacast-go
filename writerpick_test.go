package seacast

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

// pickScan is pick as it was before it gathered each group's bitmaps once a call: for each candidate
// it asks every peer's record whether it holds the candidate's index. It is the reference of
// TestPickMatchesScan.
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

// TestPickMatchesScan checks pick against pickScan on random peers' records and queues: the same
// entry each time, with ties, entries no peer holds, bitmaps shorter than an index, peers with no
// record of a group, and a writer whose scratch an earlier call left. After each call the scratch
// keeps no peer's bitmap.
func TestPickMatchesScan(t *testing.T) {
	rng := rand.New(rand.NewPCG(649, 1))
	clock := func() time.Time { return time.Unix(100, 0) }
	calls, zero, some, ties := 0, 0, 0, 0 // some: the rarest held by a peer or more
	for trial := range 1000 {
		cfg := WriterConfig{Pick: PickRarest}
		switch trial % 10 {
		case 0:
			cfg = WriterConfig{}
		case 1:
			cfg = WriterConfig{Rarest: true} // the deprecated form
		}
		w := NewWriter(wideRoom(clock), clock, func(End, Report) {}, cfg)
		rarest := cfg.pickOrder() == PickRarest
		groups := make([]GroupID, 1+rng.IntN(6))
		for j := range groups {
			groups[j] = rigGroup(byte(j))
		}
		peers := rng.IntN(16)
		dense := rng.IntN(2) == 0         // about three bits in four set, else one in two
		width := uint32(1 + rng.IntN(24)) // the indices drawn
		for round := range 6 {
			// The peers' records, drawn again each round: some groups with no record, some bitmaps
			// cut short, some empty.
			clear(w.peerHas)
			for p := range peers {
				m := groupSet{}
				for _, g := range groups {
					switch rng.IntN(4) {
					case 0:
						continue
					case 1:
						m[g] = Bits{}
					default:
						b := make(Bits, rng.IntN(int(width/8)+2))
						for x := range b {
							b[x] = byte(rng.Uint32())
							if dense {
								b[x] |= byte(rng.Uint32())
							}
						}
						m[g] = b
					}
				}
				w.peerHas[End{kind: ExchangeLink, number: uint64(p + 1), generation: 1}] = m
			}
			q := NewQueue(1000, nil)
			n := 1 + rng.IntN(30)
			for range n {
				e := Entry{Lane: LaneNormal}
				if rng.IntN(4) == 0 { // a control item ahead of the chunk
					e.Items = append(e.Items, EntryItem{Msg: Prune{ObjectType: TypePayload}})
				}
				e.Items = append(e.Items, EntryItem{Msg: rigChunk(groups[rng.IntN(len(groups))], uint32(rng.IntN(int(width))))})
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
			want := pickScan(w, q, ks)
			got := w.pick(q, ks)
			calls++
			if got != want {
				t.Fatalf("trial %d round %d (rarest %v, %d peers, ks %v): pick %d, the scan %d", trial, round, rarest, peers, ks, got, want)
			}
			if len(w.pickAt) != 0 {
				t.Fatalf("trial %d round %d: pick left %d groups in its scratch", trial, round, len(w.pickAt))
			}
			for j, bs := range w.pickHeld[:cap(w.pickHeld)] {
				if slices.ContainsFunc(bs, func(b Bits) bool { return b != nil }) {
					t.Fatalf("trial %d round %d: pick kept a peer's bitmap in its scratch (group %d)", trial, round, j)
				}
			}
			if rarest {
				h := func(k int) int {
					e := q.At(LaneNormal, k)
					c, _ := e.Items[e.chunkItem()].chunk()
					c2 := 0
					for _, m := range w.peerHas {
						if m.has(c.Group, c.Index) {
							c2++
						}
					}
					return c2
				}
				if h(want) == 0 {
					zero++
				} else {
					some++
				}
				for _, k := range ks {
					if k != want && h(k) == h(want) {
						ties++
						break
					}
				}
			}
		}
	}
	// The draw must reach the cases it names, or the test checks less than it says.
	t.Logf("%d calls; under card 9, %d picks no peer holds, %d picks a peer or more holds, %d with a tie", calls, zero, some, ties)
	if zero < 300 || some < 300 || ties < 300 {
		t.Fatalf("the draw reached %d calls; %d picks no peer holds, %d a peer holds, %d with a tie: too few", calls, zero, some, ties)
	}
}
