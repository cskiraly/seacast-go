package seacast_test

import (
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
	"github.com/cskiraly/seacast-go/wire"
)

// memChunks is the chunks of each group a memNet's payload type has.
const memChunks = 4

// memNet is nodes joined by in-memory links, run as a binding runs a node, through the exported API
// only, but on one goroutine and on a clock of its own. Each node has a writer, and each link a queue
// at each of its ends. step takes each writer's batches, hands each to the node at the link's other
// end as a frame and reports it written, and gives each node its writer's reports. run also fires the
// nodes' and the writers' deadlines, moving the clock to the next one when nothing else is left.
type memNet struct {
	t     *testing.T
	now   time.Time
	nodes []*memNode
	// sent, if set, is told of each frame as it goes, with the nodes it goes from and to.
	sent func(from, to int, f seacast.Frame)
}

type memNode struct {
	n       *seacast.Node[int]
	w       *seacast.Writer
	reports []memReport
	ends    map[int]memEnd // the node's end of its link with each peer
}

type memEnd struct {
	end seacast.End
	ref seacast.QueueRef
}

type memReport struct {
	end seacast.End
	r   seacast.Report
}

// memHost is a node's host: its events go to events, if set, and its draws (seacast.Draws) come from
// rng, so that a run goes the same way each time.
type memHost struct {
	events func(seacast.NodeEvent)
	rng    *rand.Rand
}

func (h memHost) Event(e seacast.NodeEvent) {
	if h.events != nil {
		h.events(e)
	}
}

func (h memHost) PushChoice(seacast.GroupID, uint32) seacast.PushChoice[int] {
	return seacast.PushChoice[int]{Rank: func(int) uint64 { return 0 }, Intn: h.rng.IntN}
}

func (h memHost) OfferDraw(n int) int                  { return h.rng.IntN(n) }
func (h memHost) GossipSample(ps []int, k int) []int   { return h.sample(ps, k) }
func (h memHost) RelationSample(ps []int, k int) []int { return h.sample(ps, k) }

// sample is k of ps drawn without replacement, in the order drawn.
func (h memHost) sample(ps []int, k int) []int {
	c := slices.Clone(ps)
	for j := range k {
		r := j + h.rng.IntN(len(c)-j)
		c[j], c[r] = c[r], c[j]
	}
	return c[:k]
}

// ChunkID is c's id on the wire. A chunk the wire can't carry has none, and the node rejects it.
func (memHost) ChunkID(c seacast.Chunk) string {
	id, err := wire.ChunkID(c)
	if err != nil {
		return ""
	}
	return id
}

// newMemNet makes n nodes of cfg with no link, whose payload type has memChunks chunks a group.
// events, if set, gives node i's host its events. Node i draws from a generator seeded with i.
func newMemNet(t *testing.T, n int, cfg seacast.Config, events func(i int) func(seacast.NodeEvent)) *memNet {
	return newMemNetWith(t, n, cfg, events, nil)
}

// newMemNetWith is newMemNet, with opts, if set, making node i through NewNodeWith with opts(i).
func newMemNetWith(t *testing.T, n int, cfg seacast.Config, events func(i int) func(seacast.NodeEvent),
	opts func(i int) seacast.NodeOptions[int]) *memNet {
	m := &memNet{t: t, now: time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)}
	clock := func() time.Time { return m.now }
	reg := seacasttest.Registry{Payload: seacasttest.PayloadType{N: memChunks}}
	for i := range n {
		mn := &memNode{ends: map[int]memEnd{}}
		post := func(end seacast.End, r seacast.Report) { mn.reports = append(mn.reports, memReport{end, r}) }
		mn.w = seacast.NewWriter(seacast.NewByteRoom(1<<20, time.Second, clock, func() {}), clock, post,
			seacast.WriterConfig{})
		h := memHost{rng: rand.New(rand.NewPCG(uint64(i), 1))}
		if events != nil {
			h.events = events(i)
		}
		if opts == nil {
			mn.n = seacast.NewNode[int](cfg, h, mn.w, reg)
		} else {
			var err error
			if mn.n, err = seacast.NewNodeWith(cfg, h, mn.w, reg, opts(i)); err != nil {
				t.Fatalf("node %d: %v", i, err)
			}
		}
		m.nodes = append(m.nodes, mn)
	}
	return m
}

// link brings up a link between nodes a and b, with a queue at each end.
func (m *memNet) link(a, b int) {
	for _, ab := range [][2]int{{a, b}, {b, a}} {
		mn := m.nodes[ab[0]]
		l := mn.n.LinkUp(m.now, ab[1], seacast.ConnUnknown, nil)
		ref := mn.n.AttachQueue(m.now, l.End(), seacast.NewQueue(64, memSize))
		mn.ends[ab[1]] = memEnd{l.End(), ref}
	}
}

// memSize is an entry's bytes for the room: a chunk's data, and a few bytes for each item.
func memSize(_ seacast.End, e seacast.Entry) int {
	n := 0
	for _, it := range e.Items {
		if c, ok := it.Msg.(wire.Chunk); ok {
			n += len(c.Data)
		}
		n += 16
	}
	return n
}

// step writes what the writers have ready and gives the nodes the writers' reports, until neither
// is left. It says whether it did anything.
func (m *memNet) step() bool {
	did := false
	for moved := true; moved; {
		moved = false
		for a, mn := range m.nodes {
			for _, p := range slices.Sorted(maps.Keys(mn.ends)) {
				for m.write(a, p) {
					moved = true
				}
			}
			for len(mn.reports) > 0 {
				rs := mn.reports
				mn.reports = nil
				for _, r := range rs {
					mn.n.Written(m.now, r.end, r.r)
				}
				moved = true
			}
		}
		did = did || moved
	}
	return did
}

// write takes one batch from node a's queue for peer p, if one is ready, and writes it: the
// messages its items carry, as one frame to p's node, then the report that it was written.
func (m *memNet) write(a, p int) bool {
	mn, e := m.nodes[a], m.nodes[a].ends[p]
	b, ok, err := mn.w.Poll(e.ref)
	if err != nil {
		m.t.Fatalf("node %d's writer to node %d: %v", a, p, err)
	}
	if !ok {
		return false
	}
	b, mode := mn.w.Finalize(e.ref, b)
	switch mode {
	case seacast.SkipWrite:
		return true
	case seacast.LostOnly:
		mn.w.Done(e.ref, b, seacast.WriteOK, m.now)
		return true
	}
	if f := frameOf(b.Entry.Items); len(f) > 0 {
		if m.sent != nil {
			m.sent(a, p, f)
		}
		peer := m.nodes[p]
		peer.n.Frame(m.now, peer.ends[a].end, f)
	}
	mn.w.Done(e.ref, b, seacast.WriteOK, m.now)
	return true
}

// frameOf is the messages a batch's items carry, in order, then its asks as one WANT for each group
// and probe flag, in the order of each one's first ask. An ask of a stock message has no message here.
func frameOf(items []seacast.EntryItem) seacast.Frame {
	var f seacast.Frame
	var wants []wire.Want
	for _, it := range items {
		a := it.Ask
		if a == nil {
			if it.Msg != nil {
				f = append(f, it.Msg)
			}
			continue
		}
		if a.Ask.Stock {
			continue
		}
		g, probe := a.Ask.Cell.Group, a.Ask.Flags.Probe
		k := slices.IndexFunc(wants, func(w wire.Want) bool { return w.Group == g && w.Probe == probe })
		if k < 0 {
			wants = append(wants, wire.Want{Group: g, Probe: probe})
			k = len(wants) - 1
		}
		wants[k].Bits.Set(a.Ask.Cell.Index)
	}
	for _, w := range wants {
		f = append(f, w)
	}
	return f
}

// run steps the network and fires its deadlines, moving the clock to the next one when nothing else
// is left, until done holds or the next deadline is more than d away from where run started. It
// says whether done holds.
func (m *memNet) run(d time.Duration, done func() bool) bool {
	end := m.now.Add(d)
	for range 100_000 {
		m.step()
		if done() {
			return true
		}
		at, ok := m.next()
		if !ok || at.After(end) {
			return false
		}
		if at.After(m.now) {
			m.now = at
		}
		for _, mn := range m.nodes {
			mn.n.Tick(m.now)
			mn.w.Tick(m.now)
		}
	}
	m.t.Fatal("the network did not settle in 100,000 rounds")
	return false
}

// next is the earliest deadline of the nodes and their writers, if any has one.
func (m *memNet) next() (time.Time, bool) {
	var at time.Time
	ok := false
	for _, mn := range m.nodes {
		for _, f := range []func() (time.Time, bool){mn.n.Deadline, mn.w.Deadline} {
			if t, has := f(); has && (!ok || t.Before(at)) {
				at, ok = t, true
			}
		}
	}
	return at, ok
}

// payload is group k's memChunks chunks, in index order.
func payload(k byte) []seacast.Chunk { return seacasttest.Payload(k, memChunks) }
