package seacast

import (
	"slices"
	"testing"
)

// The host's authorities one at a time and all together (the seen cache, the store and level 1 are
// three separate choices of the host), and the chunk handles that travel through them uncopied.

// seenHost is the rig's host with a seen cache of its own.
type seenHost struct {
	*nodeRig
	seen map[string]bool
}

func (h *seenHost) Seen(id string) bool { return h.seen[id] }
func (h *seenHost) MarkSeen(id string)  { h.seen[id] = true }

// storeHost is the rig's host with a store of its own, which records each chunk put.
type storeHost struct {
	*nodeRig
	store mapStore
	puts  []Chunk
}

func (h *storeHost) Put(g GroupID, i uint32, c Chunk) {
	h.puts = append(h.puts, c)
	h.store.Put(g, i, c)
}
func (h *storeHost) Get(g GroupID, i uint32) (Chunk, bool) { return h.store.Get(g, i) }
func (h *storeHost) Drop(g GroupID)                        { h.store.Drop(g) }

// allHost is the rig's host with all three: a seen cache, a store and a Validator.
type allHost struct {
	*nodeRig
	seen  map[string]bool
	store mapStore
	puts  []Chunk
	jobs  []valJob
}

func (h *allHost) Seen(id string) bool { return h.seen[id] }
func (h *allHost) MarkSeen(id string)  { h.seen[id] = true }
func (h *allHost) Put(g GroupID, i uint32, c Chunk) {
	h.puts = append(h.puts, c)
	h.store.Put(g, i, c)
}
func (h *allHost) Get(g GroupID, i uint32) (Chunk, bool) { return h.store.Get(g, i) }
func (h *allHost) Drop(g GroupID)                        { h.store.Drop(g) }
func (h *allHost) Validate(tok Token, job ValidateJob)   { h.jobs = append(h.jobs, valJob{tok, job}) }
func (h *allHost) verdict(k int)                         { h.n.Verified(h.now, h.jobs[k].tok, h.jobs[k].job.Work()) }
func q8() Queue                                          { return NewQueue(8, nil) }
func sameData(a, b Chunk) bool                           { return len(a.Data) > 0 && len(b.Data) > 0 && &a.Data[0] == &b.Data[0] }
func (r *nodeRig) popChunks(p string) (out []Chunk) {
	for {
		b, ok := r.pop(p)
		if !ok {
			return out
		}
		for _, it := range b.Entry.Items {
			if c, ok := it.Msg.(Chunk); ok {
				out = append(out, c)
			}
		}
		r.done(p, b)
	}
}

// TestNodeHostSeenCacheAlone: the host keeps the seen cache, the node its store. p's chunk 0 is
// marked in the host's cache and stored in the node's own store. A chunk whose id the host's cache
// already holds goes no further: it is not held, and nothing is written for it, where the node with
// its own seen cache takes it. A later copy of chunk 0 is acknowledged by the node's own record. The
// chunks the node publishes go into the host's cache too (publish marks a source's chunks seen).
func TestNodeHostSeenCacheAlone(t *testing.T) {
	g := rigGroup(1)
	names := map[GroupID]string{g: "g"}
	c0, c1 := rigChunk(g, 0), rigChunk(g, 1)

	own := newNodeRig(t, Config{}, q8, "p", "q")
	own.n.Known(own.now, g)
	own.frame("q", c1)
	if !own.n.mine.Held(g, 1) {
		t.Fatal("the node with its own seen cache doesn't hold chunk 1")
	}

	var h *seenHost
	r := newNodeRigWith(t, Config{}, func(r *nodeRig) Host {
		h = &seenHost{nodeRig: r, seen: map[string]bool{}}
		return h
	}, q8, "p", "q")
	if r.n.seen == nil || r.n.store != nil {
		t.Fatal("the node didn't take the host's seen cache alone")
	}
	r.n.Known(r.now, g)
	r.frame("p", c0)
	if !h.seen[r.ChunkID(c0)] || r.n.chunks[g][0].Data == nil {
		t.Errorf("chunk 0: in the host's cache %v, in the node's store %v; want both", h.seen[r.ChunkID(c0)],
			r.n.chunks[g][0].Data != nil)
	}
	r.drain("p", names)
	r.drain("q", names)
	h.seen[r.ChunkID(c1)] = true
	r.frame("q", c1)
	if w := r.drain("q", names); r.n.mine.Held(g, 1) || len(w) != 0 {
		t.Errorf("chunk 1, seen by the host: held %v, written to q %q; want neither", r.n.mine.Held(g, 1), w)
	}
	r.frame("q", c0)
	if w := r.drain("q", names); !slices.Contains(w, "have:g[0]") {
		t.Errorf("written to q for its copy of chunk 0: %q, want the holding", w)
	}
	o := rigGroup(2)
	shards := []Chunk{rigChunk(o, 0), rigChunk(o, 1)}
	r.n.Publish(r.now, PublishInput{Shards: shards})
	for _, c := range shards {
		if !h.seen[r.ChunkID(c)] {
			t.Errorf("the node's own chunk %d of group o is not in the host's cache", c.Index)
		}
	}
}

// TestNodeHostStoreAlone: the host keeps the store, the node its seen cache. p's chunk 0 goes to the
// host's store, none to the node's, and its id to the node's record. q's ask for it is answered from
// the host's store, and q's copy of it is acknowledged.
func TestNodeHostStoreAlone(t *testing.T) {
	g := rigGroup(1)
	names := map[GroupID]string{g: "g"}
	var h *storeHost
	r := newNodeRigWith(t, Config{}, func(r *nodeRig) Host {
		h = &storeHost{nodeRig: r, store: mapStore{}}
		return h
	}, q8, "p", "q")
	if r.n.seen != nil || r.n.store == nil {
		t.Fatal("the node didn't take the host's store alone")
	}
	r.n.Known(r.now, g)
	c0 := rigChunk(g, 0)
	r.frame("p", c0)
	if len(h.puts) != 1 || len(r.n.chunks) != 0 || !r.n.ids[r.ChunkID(c0)].stored {
		t.Errorf("chunk 0: put %d times, the node's store %v, stored in the node's record %v; want 1, empty, true",
			len(h.puts), r.n.chunks, r.n.ids[r.ChunkID(c0)].stored)
	}
	r.drain("p", names)
	r.frame("q", Want{Group: g, Bits: bitsOf(0)})
	if got := r.popChunks("q"); len(got) != 1 || !sameData(got[0], h.puts[0]) {
		t.Errorf("q's ask for chunk 0: answered with %d chunks, want the one in the host's store", len(got))
	}
	r.frame("q", c0)
	if w := r.drain("q", names); !slices.Contains(w, "have:g[0]") {
		t.Errorf("written to q for its copy of chunk 0: %q, want the holding", w)
	}
}

// TestNodeHostAllThree: the host keeps the seen cache, the store and level 1. p's chunk 0 goes to
// the Validator, and once accepted, to the host's cache and store. q's ask for it is answered from
// the host's store, and q's copy is acknowledged.
func TestNodeHostAllThree(t *testing.T) {
	g := rigGroup(1)
	names := map[GroupID]string{g: "g"}
	var h *allHost
	r := newNodeRigWith(t, Config{}, func(r *nodeRig) Host {
		h = &allHost{nodeRig: r, seen: map[string]bool{}, store: mapStore{}}
		return h
	}, q8, "p", "q")
	if r.n.seen == nil || r.n.store == nil || r.n.validator == nil {
		t.Fatal("the node didn't take all three of the host's authorities")
	}
	r.n.Known(r.now, g)
	c0 := rigChunk(g, 0)
	r.frame("p", c0)
	if len(h.jobs) != 1 || len(h.puts) != 0 || h.seen[r.ChunkID(c0)] {
		t.Fatalf("before the verdict: %d jobs, %d puts, seen %v; want 1, 0, false", len(h.jobs), len(h.puts),
			h.seen[r.ChunkID(c0)])
	}
	h.verdict(0)
	r.written()
	if len(h.puts) != 1 || !h.seen[r.ChunkID(c0)] || len(r.n.chunks) != 0 {
		t.Errorf("after the accept: %d puts, seen %v, the node's store %v; want 1, true, empty", len(h.puts),
			h.seen[r.ChunkID(c0)], r.n.chunks)
	}
	r.drain("p", names)
	r.frame("q", Want{Group: g, Bits: bitsOf(0)})
	if got := r.popChunks("q"); len(got) != 1 || !sameData(got[0], h.puts[0]) {
		t.Errorf("q's ask for chunk 0: answered with %d chunks, want the one in the host's store", len(got))
	}
	r.frame("q", c0)
	if w := r.drain("q", names); !slices.Contains(w, "have:g[0]") {
		t.Errorf("written to q for its copy of chunk 0: %q, want the holding", w)
	}
}

// TestNodeChunkHandles: chunks travel as handles, never copied. The chunk a frame brings is the one
// the Validator's job holds, the one its work hands the type's Verify, the one the host's store
// keeps, and the one the node pushes on, by its bytes' address. A copy the host's pipeline had kept
// at a shut gate comes back at the opening as that same handle.
func TestNodeChunkHandles(t *testing.T) {
	g := rigGroup(1)
	var h *allHost
	r := newNodeRigWith(t, Config{Duty: DutyForward, RNode: 1, PendingPerPeer: 4}, func(r *nodeRig) Host {
		h = &allHost{nodeRig: r, seen: map[string]bool{}, store: mapStore{}}
		return h
	}, q8, "p", "q")
	var verified []Chunk
	r.reject = func(c Chunk) bool { verified = append(verified, c); return false }
	r.n.Known(r.now, g)
	c0 := rigChunk(g, 0)
	r.frame("p", c0)
	if len(h.jobs) != 1 || !sameData(h.jobs[0].job.Chunk, c0) {
		t.Fatal("the Validator's job doesn't hold the frame's chunk")
	}
	h.verdict(0)
	if len(verified) != 1 || !sameData(verified[0], c0) {
		t.Error("the job's work doesn't hand the type's Verify the frame's chunk")
	}
	if len(h.puts) != 1 || !sameData(h.puts[0], c0) {
		t.Error("the host's store doesn't keep the frame's chunk")
	}
	if got := r.popChunks("q"); len(got) != 1 || !sameData(got[0], c0) {
		t.Errorf("pushed to q: %d chunks, want the frame's chunk", len(got))
	}
	r.gateShut = true
	c1 := rigChunk(g, 1)
	if adm, _ := r.n.Admit(r.now, r.n.ends["p"], c1, r.ChunkID(c1)); adm != AdmitKept {
		t.Fatalf("chunk 1 with the gate shut: %v, want kept", adm)
	}
	r.gateShut = false
	work := r.n.GroupKnown(r.now, g)
	if len(work.Copies) != 1 || !sameData(work.Copies[0].Chunk, c1) {
		t.Error("the opening doesn't hand back the kept chunk itself")
	}
}
