package seacast

import (
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The striping source's refused pushes:
// seacast.md §4.7's open item, a chunk that is never acknowledged, in miniature. Node A,
// joined ALL on the column type, stripes family 2's group of 4 cells at SourceR 1 over its links B,
// C, D and E, all joined ALL. Family 2's out-pushees, A's source_pool for the group, are B and E.
// Every link's queue refuses every entry during the publish, as a full queue does, and takes
// everything after it (the probe tests' refusingQueue).

// stripeRefusedRun is what stripeRefused saw: the publish's result, the writer's counts at its end,
// the link each chunk's one push was planned to, and the indices of the group each link was sent,
// in pushes, offers, holdings or asks, once the queues took entries again (drained, then drained
// again after the clock moved 5 s on).
type stripeRefusedRun struct {
	res     PublishResult
	counts  map[Counter]int
	planned map[uint32]string
	named   map[string][]uint32
	lines   map[string][]string
}

// stripeRefused publishes the group with every queue refusing, at SOURCE_OFFERS = ACK and the
// default refusals but for what set changes.
func stripeRefused(t *testing.T, set func(*Config)) stripeRefusedRun {
	t.Helper()
	refuse := false
	counts := map[Counter]int{}
	r := custSiteRigWith(t, custRigOpts{
		cfg:    func(c *Config) { c.Stripe, c.SourceR = true, 1; set(c) },
		writer: WriterConfig{Counted: func(c Counter) { counts[c]++ }},
		queue:  func() Queue { return refusingQueue{NewQueue(64, nil), func() bool { return refuse }} },
	})
	g := custGroup(2)
	var shards []Chunk
	for i := range uint32(custCells) {
		shards = append(shards, custCell(g, i))
	}
	refuse = true
	run := stripeRefusedRun{res: r.n.Publish(r.now, PublishInput{Shards: shards}), planned: map[uint32]string{},
		named: map[string][]uint32{}, lines: map[string][]string{}}
	refuse = false
	run.counts = maps.Clone(counts)
	if o := r.n.origin[g]; o != nil {
		for i, ps := range o.planned {
			if len(ps) != 1 {
				t.Errorf("chunk %d planned to %q, want one link", i, ps)
				continue
			}
			run.planned[i] = ps[0]
		}
	}
	links := []string{"B", "C", "D", "E"}
	for range 2 {
		for _, p := range links {
			for _, l := range r.drain(p, map[GroupID]string{g: "g"}) {
				run.lines[p] = append(run.lines[p], l)
				run.named[p] = append(run.named[p], namedIndices(l)...)
			}
		}
		r.advance(5 * time.Second)
	}
	for p := range run.named {
		slices.Sort(run.named[p])
		run.named[p] = slices.Compact(run.named[p])
	}
	return run
}

var (
	namedChunk = regexp.MustCompile(`(?:^|\s|ask:)g/(\d+)`)
	namedBits  = regexp.MustCompile(`(?:offer|have):g\[([0-9 ]*)\]`)
)

// namedIndices is the indices of group g a drained line names: chunks g/i (answers too), asks
// ask:g/i, and offers and holdings offer:g[…] and have:g[…].
func namedIndices(line string) []uint32 {
	var out []uint32
	for _, m := range namedChunk.FindAllStringSubmatch(line, -1) {
		i, _ := strconv.Atoi(m[1])
		out = append(out, uint32(i)) // lint:ignore uintcast -- a chunk index below custCells.
	}
	for _, m := range namedBits.FindAllStringSubmatch(line, -1) {
		for _, f := range strings.Fields(m[1]) {
			i, _ := strconv.Atoi(f)
			out = append(out, uint32(i)) // lint:ignore uintcast -- a chunk index below custCells.
		}
	}
	return out
}

// TestStripeRefusedNeverOffered: at SOURCE_OFFERS = ACK the publish admits no peer, and each chunk's
// one push goes to a different link. All four are unpushed; the two to B and E, A's source_pool, are
// owed as offers, and the two to C and D are forgotten. Once the queues take entries again, B and E
// are each offered their own chunk and nothing else, and C and D get nothing; with no holding sent
// to A, A sends nothing more after 5 s. So the two chunks first planned for C and D are named to no
// one, and no peer can complete the group.
func TestStripeRefusedNeverOffered(t *testing.T) {
	run := stripeRefused(t, func(*Config) {})
	if run.res.PeersAdmitted != 0 || run.res.Refused {
		t.Errorf("the publish: %+v, want no peer admitted and not refused", run.res)
	}
	to := slices.Sorted(maps.Values(run.planned))
	if !slices.Equal(to, []string{"B", "C", "D", "E"}) {
		t.Fatalf("the chunks' pushes were planned to %v, want one to each link", run.planned)
	}
	if run.counts[nrUnpushed] != 4 || run.counts[nrOfferOwed] != 2 {
		t.Errorf("at the publish: Unpushed %d, OfferOwed %d; want 4 and 2", run.counts[nrUnpushed], run.counts[nrOfferOwed])
	}
	own := map[string]uint32{}
	for i, p := range run.planned {
		own[p] = i
	}
	for _, p := range []string{"B", "E"} {
		want := []string{"offer:g" + "[" + strconv.Itoa(int(own[p])) + "]"}
		if !slices.Equal(run.lines[p], want) {
			t.Errorf("%s was sent %q, want %q, its own chunk's owed offer alone", p, run.lines[p], want)
		}
	}
	for _, p := range []string{"C", "D"} {
		if len(run.lines[p]) != 0 {
			t.Errorf("%s was sent %q, want nothing", p, run.lines[p])
		}
	}
	for _, p := range []string{"C", "D"} {
		i := own[p]
		for q, idx := range run.named {
			if slices.Contains(idx, i) {
				t.Errorf("chunk %d, planned for %s, was named to %s: %q", i, p, q, run.lines[q])
			}
		}
	}
}

// TestStripeRefusedOffersAtPublish is TestStripeRefusedNeverOffered's control at SOURCE_OFFERS =
// PUBLISH: the offers at publish to B and E are refused too, and owed, so once the queues take
// entries again B and E are each offered all four chunks.
func TestStripeRefusedOffersAtPublish(t *testing.T) {
	run := stripeRefused(t, func(c *Config) { c.SourceOffersPublish = true })
	if run.res.PeersAdmitted != 0 || run.res.Refused {
		t.Errorf("the publish: %+v, want no peer admitted and not refused", run.res)
	}
	t.Logf("at the publish: Unpushed %d, OfferOwed %d; planned %v", run.counts[nrUnpushed], run.counts[nrOfferOwed], run.planned)
	for _, p := range []string{"B", "E"} {
		if !slices.Equal(run.named[p], []uint32{0, 1, 2, 3}) {
			t.Errorf("%s was sent %q, naming %v; want all four chunks offered", p, run.lines[p], run.named[p])
		}
		for _, l := range run.lines[p] {
			if !strings.HasPrefix(l, "offer:") {
				t.Errorf("%s was sent %q, want offers only", p, l)
			}
		}
	}
}

// TestStripeRefusedOwed: with SourceOwesRefused all four refused pushes are owed, the two to C and D
// outside A's source_pool too. Once the queues take entries again each link is offered the chunk
// chosen for it and nothing else, so every chunk is named to a peer.
func TestStripeRefusedOwed(t *testing.T) {
	run := stripeRefused(t, func(c *Config) { c.SourceOwesRefused = true })
	if run.res.PeersAdmitted != 0 || run.res.Refused {
		t.Errorf("the publish: %+v, want no peer admitted and not refused", run.res)
	}
	if to := slices.Sorted(maps.Values(run.planned)); !slices.Equal(to, []string{"B", "C", "D", "E"}) {
		t.Fatalf("the chunks' pushes were planned to %v, want one to each link", run.planned)
	}
	if run.counts[nrUnpushed] != 4 || run.counts[nrOfferOwed] != 4 {
		t.Errorf("at the publish: Unpushed %d, OfferOwed %d; want 4 and 4", run.counts[nrUnpushed], run.counts[nrOfferOwed])
	}
	for i, p := range run.planned {
		if want := []string{"offer:g[" + strconv.Itoa(int(i)) + "]"}; !slices.Equal(run.lines[p], want) {
			t.Errorf("%s was sent %q, want %q, its own chunk's owed offer alone", p, run.lines[p], want)
		}
	}
}

// TestSourceOwesRefusedPoolOffers: SourceOwesRefused leaves the offers at the acknowledgement to the
// source_pool. Every push is admitted, and once its peer acknowledges the chunk the source offers it
// to the other out-pushee alone, as TestSourcePoolRelation has it without the option.
func TestSourceOwesRefusedPoolOffers(t *testing.T) {
	g := rigGroup(1)
	r := relPoolRig(t, false)
	r.n.cfg.SourceOwesRefused = true
	r.n.Publish(r.now, PublishInput{Shards: []Chunk{rigChunk(g, 0)}})
	pushed := ""
	for _, p := range []string{"B", "C", "D", "E"} {
		if slices.Equal(chunksTo(r, p, g), []string{"g/0"}) {
			pushed = p
		}
	}
	other := map[string]string{"B": "C", "C": "B"}[pushed]
	if other == "" {
		t.Fatalf("pushed to %q, want an out-pushee", pushed)
	}
	r.frame(pushed, Have{Group: g, Bits: bitsOf(0)})
	want := map[string][]string{other: {"offer:g[0]"}}
	for _, p := range []string{other, "D", "E"} {
		if got := chunksTo(r, p, g); !slices.Equal(got, want[p]) {
			t.Errorf("after the acknowledgement %s got %q, want %q", p, got, want[p])
		}
	}
}
