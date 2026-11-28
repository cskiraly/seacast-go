package seacast

import (
	"iter"
	"slices"
	"strings"
	"testing"
)

// fwdRig is a forwarding node with R_NODE r, linked to p, q and s.
func fwdRig(t *testing.T, cfg Config, r int) *nodeRig {
	cfg.Duty, cfg.RNode = DutyForward, r
	return newNodeRig(t, cfg, func() Queue { return NewQueue(64, nil) }, "p", "q", "s")
}

// chunksTo is what the writer sent p of g: its chunks, as "g/i", and its offers.
func chunksTo(r *nodeRig, p string, g GroupID) []string {
	var out []string
	for _, w := range r.drain(p, map[GroupID]string{g: "g"}) {
		for _, f := range strings.Fields(w) {
			if strings.HasPrefix(f, "g/") || strings.HasPrefix(f, "offer:") {
				out = append(out, f)
			}
		}
	}
	return out
}

// TestForwardPerID: a second copy of chunk 0, with other bytes and so another id, is accepted from p.
// With ForwardPerID it is forwarded as the first was, to a peer of the budget; without it, the chunk
// held, it goes nowhere.
func TestForwardPerID(t *testing.T) {
	g := rigGroup(1)
	for _, on := range []bool{false, true} {
		r := fwdRig(t, Config{ForwardPerID: on}, 1)
		r.frame("p", rigChunk(g, 0))
		for _, p := range []string{"p", "q", "s"} {
			r.drain(p, nil)
		}
		again := rigChunk(g, 0)
		again.Data = []byte("chunk 0, again")
		if r.ChunkID(again) == r.ChunkID(rigChunk(g, 0)) {
			t.Fatal("the second copy has the first's id")
		}
		r.frame("p", again)
		var pushed []string
		for _, p := range []string{"q", "s"} {
			for _, w := range chunksTo(r, p, g) {
				if w == "g/0" {
					pushed = append(pushed, p)
				}
			}
		}
		if want := map[bool]int{false: 0, true: 1}[on]; len(pushed) != want {
			t.Errorf("ForwardPerID %v: the second copy pushed to %q, want %d peer(s)", on, pushed, want)
		}
	}
}

// TestSenderInForward: z sends chunk 0 at R_NODE 2, to a node linked to a, b and z. Without
// SenderInForward the budget covers a and b. With it z is a candidate too; the rank with no counts
// orders the peers by name, last first, and the draw takes the first places, so z takes one: it is
// not pushed back the chunk, b takes the other place, and a is offered the chunk. z is offered
// nothing.
func TestSenderInForward(t *testing.T) {
	g := rigGroup(1)
	peers := []string{"a", "b", "z"}
	got := map[bool]map[string][]string{}
	for _, on := range []bool{false, true} {
		r := newNodeRig(t, Config{Duty: DutyForward, RNode: 2, SenderInForward: on},
			func() Queue { return NewQueue(64, nil) }, peers...)
		rules := map[nodeRule]int{}
		r.n.hooks.rule = func(nr nodeRule) { rules[nr]++ }
		r.frame("z", rigChunk(g, 0))
		got[on] = map[string][]string{}
		for _, p := range peers {
			got[on][p] = chunksTo(r, p, g)
		}
		if want := map[bool]int{false: 0, true: 1}[on]; rules[nrForwardSender] != want {
			t.Errorf("SenderInForward %v: the sender's place counted %d, want %d", on, rules[nrForwardSender], want)
		}
	}
	want := map[bool]map[string][]string{
		false: {"a": {"g/0"}, "b": {"g/0"}, "z": nil},
		true:  {"a": {"offer:g[0]"}, "b": {"g/0"}, "z": nil},
	}
	for _, on := range []bool{false, true} {
		for _, p := range peers {
			if !slices.Equal(got[on][p], want[on][p]) {
				t.Errorf("SenderInForward %v: %s got %q, want %q", on, p, got[on][p], want[on][p])
			}
		}
	}
	// a, the sender, ranks last: past the budget, it is not offered the chunk either.
	r := newNodeRig(t, Config{Duty: DutyForward, RNode: 2, SenderInForward: true},
		func() Queue { return NewQueue(64, nil) }, peers...)
	r.frame("a", rigChunk(g, 0))
	for p, w := range map[string][]string{"a": nil, "b": {"g/0"}, "z": {"g/0"}} {
		if got := chunksTo(r, p, g); !slices.Equal(got, w) {
			t.Errorf("the sender ranked last: %s got %q, want %q", p, got, w)
		}
	}
}

// TestOwnFirst: the source's pushes carry MarkOwn with OwnFirst, and not without it, with a
// scheduler and without one.
func TestOwnFirst(t *testing.T) {
	g := rigGroup(1)
	for _, on := range []bool{false, true} {
		for _, sched := range []bool{false, true} {
			r := fwdRig(t, Config{OwnFirst: on}, 2)
			in := PublishInput{Shards: []Chunk{rigChunk(g, 0), rigChunk(g, 1)}}
			if sched {
				in.Scheduler = &listScheduler{}
			}
			r.n.Publish(r.now, in)
			own, pushes := 0, 0
			for _, p := range []string{"p", "q", "s"} {
				for {
					b, ok := r.pop(p)
					if !ok {
						break
					}
					for _, it := range b.Entry.Items {
						if _, ok := it.Msg.(Chunk); ok {
							pushes++
							if it.Marks&MarkOwn != 0 {
								own++
							}
						}
					}
					r.done(p, b)
				}
			}
			want := 0
			if on {
				want = pushes
			}
			if pushes == 0 || own != want {
				t.Errorf("OwnFirst %v, scheduler %v: %d of %d pushes own, want %d", on, sched, own, pushes, want)
			}
		}
	}
}

// listScheduler is a BatchScheduler that sends in the order added.
type listScheduler struct {
	ends    []End
	entries []Entry
}

func (s *listScheduler) Add(end End, _ string, e Entry) {
	s.ends, s.entries = append(s.ends, end), append(s.entries, e)
}
func (s *listScheduler) All() iter.Seq2[End, Entry] {
	return func(yield func(End, Entry) bool) {
		for k := range s.ends {
			if !yield(s.ends[k], s.entries[k]) {
				return
			}
		}
	}
}

// beyondHost is a host mesh with peers beyond the push budget, recording its queries.
type beyondHost struct {
	*meshHost
	beyond  []string
	queries []PushQuery
}

func (h *beyondHost) Beyond(q PushQuery) []string {
	h.queries = append(h.queries, q)
	return h.beyond
}

// beyondRig is a forwarding node at R_NODE 1 on a host mesh of B, with B and C subscribed, and D and
// S beyond the budget.
func beyondRig(t *testing.T) (*nodeRig, *beyondHost) {
	var h *beyondHost
	r := newNodeRigWith(t, Config{Duty: DutyForward, RNode: 1},
		func(nr *nodeRig) Host {
			h = &beyondHost{meshHost: newMeshHost(nr), beyond: []string{"D", "S"}}
			return h
		},
		func() Queue { return NewQueue(64, nil) }, "B", "C", "D", "S")
	h.subscribe("B", true)
	h.subscribe("C", true)
	h.mesh["B"] = true
	for _, p := range []string{"B", "C", "D", "S"} {
		r.drain(p, nil)
	}
	return r, h
}

// TestMeshBeyond: S sends chunk 0. B, of the mesh, is pushed it within the budget, once, though it
// is beyond the budget too; D, beyond it, is pushed it, though its holding names it already; S,
// beyond it but the sender, is not; C, outside the mesh, is not.
func TestMeshBeyond(t *testing.T) {
	g := rigGroup(1)
	r, h := beyondRig(t)
	h.beyond = append(h.beyond, "B") // B, chosen within the budget too, is pushed once
	r.frame("D", Have{Group: g, Bits: bitsOf(0)})
	r.drain("D", nil)
	r.frame("S", rigChunk(g, 0))
	want := map[string][]string{"B": {"g/0"}, "C": nil, "D": {"g/0"}, "S": nil}
	for _, p := range []string{"B", "C", "D", "S"} {
		if got := chunksTo(r, p, g); !slices.Equal(got, want[p]) {
			t.Errorf("%s got %q, want %q", p, got, want[p])
		}
	}
	if len(h.queries) != 1 || h.queries[0].Source || h.queries[0].Group != g {
		t.Errorf("the host asked %+v, want one relay query", h.queries)
	}
}

// TestMeshBeyondSource: at the source, the peers beyond the budget get every chunk, after each
// chunk's targets chosen, and the host is asked for each chunk as the source.
func TestMeshBeyondSource(t *testing.T) {
	g := rigGroup(1)
	r, h := beyondRig(t)
	h.beyond = []string{"D"}
	r.n.Publish(r.now, PublishInput{Shards: []Chunk{rigChunk(g, 0), rigChunk(g, 1)}})
	if got := chunksTo(r, "D", g); !sameSet(got, []string{"g/0", "g/1"}) {
		t.Errorf("D got %q, want both chunks", got)
	}
	if len(h.queries) != 2 || !h.queries[0].Source || h.queries[1].Index != 1 {
		t.Errorf("the host asked %+v, want a source query per chunk", h.queries)
	}
}
