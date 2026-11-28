package seacast

import (
	"fmt"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// The second fixture: traces recorded on a gossipsub binding of the code before Node, replayed
// through the node, its writer and a passive bounded queue. Each trace in testdata/fork-traces is
// what that binding admitted to one peer's queue, dropped and wrote, in order, with notes at
// barriers; its first line names the test that recorded it. A scene here builds the same case on
// the node and records the same kinds of lines. Where the node differs by design, the scene says
// which lines differ and why; every other line must match.

// ftRec records one node's sends to one peer in the recorded traces' terms: a chunk is msg:<role>,
// roles handed out a, b, … at first sight; an offer ihave:1 and a holding idontwant:1 (one bitmap
// message each),
// the asks of an entry iwant:<count>, a GRAFT graft:1, a PRUNE prune:1 and a JOIN sub:+t. With
// detail, offers and asks show their content (ihave:[have:G1{1 2}], iwant:[want:G1/0], a probe's
// iwant:[probe:G1/0] or a stock ask's iwant:["id"]), and the named groups their names (ihave:["filler"]); with askRoles an ask
// names its chunk's role (want:G1/a); with topic a chunk its wire topic (msg:a@seg/col/1). A host
// control (ftCtl) renders as itself.
type ftRec struct {
	lines    []string
	roles    map[chunkKey]string
	groups   map[GroupID]string // a named group's offers render as its name
	gnames   map[GroupID]string // G1, G2, … in order of first sight, with detail
	detail   bool
	askRoles bool
	// wire4 renders a holding as the recorded binding's v4 wire names it (have4).
	wire4 bool
	topic func(Chunk) Topic
}

func newFTRec() *ftRec {
	return &ftRec{roles: map[chunkKey]string{}, groups: map[GroupID]string{}, gnames: map[GroupID]string{}}
}

func (r *ftRec) line(format string, args ...any) {
	r.lines = append(r.lines, fmt.Sprintf(format, args...))
}
func (r *ftRec) mark(s string) { r.lines = append(r.lines, "# "+s) }

func (r *ftRec) role(c Chunk) string { return r.roleOf(chunkKey{c.Group, c.Index}) }

func (r *ftRec) roleOf(k chunkKey) string {
	if s, ok := r.roles[k]; ok {
		return s
	}
	s := string(rune('a' + len(r.roles)))
	r.roles[k] = s
	return s
}

func (r *ftRec) gname(g GroupID) string {
	if s, ok := r.gnames[g]; ok {
		return s
	}
	s := fmt.Sprintf("G%d", len(r.gnames)+1)
	r.gnames[g] = s
	return s
}

// entry renders e's items, in order, with an entry's asks as one token.
func (r *ftRec) entry(e Entry) string {
	var parts, asks []string
	for _, it := range e.Items {
		switch m := it.Msg.(type) {
		case Chunk:
			s := "msg:" + r.role(m)
			if r.topic != nil {
				s += "@" + string(r.topic(m))
			}
			parts = append(parts, s)
		case Have:
			parts = append(parts, r.have(m))
		case Join:
			parts = append(parts, "sub:+t")
		case Graft:
			parts = append(parts, "graft:1")
		case Prune:
			parts = append(parts, "prune:1")
		default:
			switch w := it.Wire.(type) {
			case ftHost:
				parts = append(parts, fmt.Sprintf("ihave:[%q]", string(w)))
			case ftCtl:
				parts = append(parts, string(w))
			}
			if a := it.Ask; a != nil {
				asks = append(asks, r.ask(a.Ask))
			}
		}
	}
	if len(asks) > 0 {
		if r.detail {
			parts = append(parts, fmt.Sprintf("iwant:[%s]", strings.Join(asks, " ")))
		} else {
			parts = append(parts, fmt.Sprintf("iwant:%d", len(asks)))
		}
	}
	if len(parts) == 0 {
		return "empty"
	}
	return strings.Join(parts, " ")
}

func (r *ftRec) ask(a WireAsk) string {
	if a.Stock {
		return fmt.Sprintf("%q", a.WireID)
	}
	g, i := a.Cell.Group, a.Cell.Index
	kind := "want"
	if a.Flags.Probe {
		kind = "probe"
	}
	if r.askRoles {
		return fmt.Sprintf("%s:%s/%s", kind, r.gname(g), r.roleOf(chunkKey{g, i}))
	}
	return fmt.Sprintf("%s:%s/%d", kind, r.gname(g), i)
}

func (r *ftRec) have(h Have) string {
	kind := "idontwant"
	if h.Offer {
		kind = "ihave"
	}
	if name, ok := r.groups[h.Group]; ok {
		if r.detail {
			return fmt.Sprintf("%s:[%q]", kind, name)
		}
		return kind + ":1"
	}
	if r.detail {
		ix := h.Bits.Indices()
		s := make([]string, len(ix))
		for k, i := range ix {
			s[k] = fmt.Sprint(i)
		}
		tag := "have"
		if r.wire4 {
			tag = "have4"
		}
		return fmt.Sprintf("%s:[%s:%s{%s}]", kind, tag, r.gname(h.Group), strings.Join(s, " "))
	}
	return kind + ":1" // one bitmap message on the recorded wire
}

// ftQueue is the binding's passive bounded queue for one peer: the library's storage, counted in
// entries, that records each push it stores or refuses. As a FragmentPusher it splits a logical
// entry as the recorded binding did. With a size limit, the chunks go in fragments packed up to
// the limit, the first fragment put even if no chunk fits, and the other items in fragments of
// their own after them; a chunk over the limit is dropped. Without a limit it is the library's
// split, one chunk per fragment and the other items on the first. lost drops an item at admission,
// as an injected loss, with no line; popLost takes an ask at its pop, as the recorded binding's
// IWANT class loss does under promises at the write (AskLoss).
type ftQueue struct {
	Queue
	rec     *ftRec
	cap     int
	limit   int
	lost    func(EntryItem) bool
	popLost func(AskItem) bool
	// owedAnswers, unpushed and owedOffers count the recoveries of this queue's refusals: answers
	// owed, pushes unpushed, and offers owed (a refused offer, or an unpushed chunk owed as one).
	owedAnswers, unpushed, owedOffers int
}

func newFTQueue(rec *ftRec, capacity int) *ftQueue {
	q := &ftQueue{rec: rec, cap: capacity}
	q.Queue = NewQueue(capacity, func(_ End, e Entry) int { return ftSize(e.Items) })
	return q
}

func (q *ftQueue) LoseAsk(_ End, a AskItem) bool { return q.popLost != nil && q.popLost(a) }

// aside sets the queue's storage aside, leaving it empty, until back puts it back. The recorded
// binding's missing queue was a lookup that missed while the queue kept what it held; a detached
// queue here is retired, and what it holds recovered.
func (q *ftQueue) aside() (back func()) {
	saved := q.Queue
	q.Queue = NewQueue(q.cap, func(_ End, e Entry) int { return ftSize(e.Items) })
	return func() { q.Queue = saved }
}

// ftSize is items' bytes on the wire, as the size limit counts them: a chunk its data and a frame's
// worth of framing, any other item a small control.
func ftSize(items []EntryItem) int {
	n := 0
	for _, it := range items {
		if c, ok := it.Msg.(Chunk); ok {
			n += len(c.Data) + len(c.Header) + len(c.Context) + 64
		} else {
			n += 64
		}
	}
	return n
}

func (q *ftQueue) Push(e Entry) PushResult {
	res := q.Queue.Push(e)
	if res.Stored {
		q.rec.line("admit %s", q.rec.entry(e))
	} else {
		q.rec.line("drop %s", q.rec.entry(e))
	}
	return res
}

func (q *ftQueue) occupancy() string {
	q.Lock()
	defer q.Unlock()
	return fmt.Sprintf("occupancy %d of %d", q.Len(LaneUrgent)+q.Len(LaneNormal), q.cap)
}

func (q *ftQueue) PushParts(e Entry, put func(Entry) Admitted) Admitted {
	out := Admitted{Items: make([]ItemReceipt, len(e.Items))}
	var kept []EntryItem
	var at []int
	for k, it := range e.Items {
		out.Items[k].Item = it.ID
		if q.lost != nil && q.lost(it) {
			out.Items[k].QueueResult = QueueResult{Fate: Discarded, Cause: CauseLoss}
			continue
		}
		kept = append(kept, it)
		at = append(at, k)
	}
	e.Items = kept
	// The recorded binding's boolean for the RPC: admitted when every fragment was, a fragment over
	// the size limit dropped makes it false, and so does nothing put at all.
	ok, any := true, false
	answer := func(f Entry, pos []int) {
		got := put(f)
		ok, any = ok && got.RPCOK, true
		for j, rec := range got.Items {
			out.Items[at[pos[j]]] = rec
			switch rec.Recovery {
			case RecoverOwedAnswer:
				q.owedAnswers++
			case RecoverOwedOffer:
				q.owedOffers++
			}
			if _, ok := f.Items[j].chunk(); ok && (rec.Recovery == RecoverOwedOffer || rec.Recovery == RecoverUnpushed) {
				q.unpushed++
			}
		}
	}
	if q.limit == 0 {
		frags, pos := splitEntry(e)
		for f, frag := range frags {
			if pos[f] == nil { // splitEntry's one fragment is e itself
				pos[f] = make([]int, len(frag.Items))
				for j := range pos[f] {
					pos[f][j] = j
				}
			}
			answer(frag, pos[f])
		}
		out.RPCOK = ok && any
		return out
	}
	// The size limit: chunks first, packed; then the other items.
	var chunks, rest, over []int
	for j, it := range e.Items {
		switch _, ok := it.Msg.(Chunk); {
		case ok && ftSize(e.Items[j:j+1]) > q.limit:
			over = append(over, j)
		case ok:
			chunks = append(chunks, j)
		default:
			rest = append(rest, j)
		}
	}
	pack := func(idx []int, first bool) [][]int {
		var frags [][]int
		var cur []int
		size := 0
		for _, j := range idx {
			s := ftSize(e.Items[j : j+1])
			if len(cur) > 0 && size+s > q.limit {
				frags = append(frags, cur)
				cur, size = nil, 0
			}
			cur, size = append(cur, j), size+s
		}
		if len(cur) > 0 || first {
			frags = append(frags, cur)
		}
		return frags
	}
	frag := func(idx []int) Entry {
		f := Entry{Lane: e.Lane}
		for _, j := range idx {
			f.Items = append(f.Items, e.Items[j])
		}
		return f
	}
	for f, idx := range pack(chunks, true) {
		answer(frag(idx), idx)
		if f == 0 {
			for _, j := range over {
				q.rec.line("drop %s", q.rec.entry(frag([]int{j})))
				out.Items[at[j]].QueueResult = QueueResult{Fate: Discarded, Cause: CauseOversize}
				ok = false
			}
		}
	}
	for _, idx := range pack(rest, false) {
		answer(frag(idx), idx)
	}
	out.RPCOK = ok && any
	return out
}

// ftRig is a node S linked to one peer through an ftQueue, with the binding's writer loop: a batch
// popped and held, and the writes that follow.
type ftRig struct {
	*nodeRig
	t    *testing.T
	rec  *ftRec
	q    *ftQueue
	peer string
	held *Batch
	// got, offers and offersSent are what the peer was written: its chunks, and the offers apart
	// from the named groups' (offers since the scene last read them, and their count).
	got        map[chunkKey]bool
	offers     []Have
	offersSent int
}

func newFTRig(t *testing.T, cfg Config, peer string, capacity int) *ftRig {
	return newFTRigRoom(t, cfg, nil, peer, capacity)
}

// newFTRigRoom is newFTRig with the writer's room, when it is set (newNodeRigRoom).
func newFTRigRoom(t *testing.T, cfg Config, room Room, peer string, capacity int) *ftRig {
	return newFTRigWith(t, cfg, nil, room, peer, capacity)
}

// newFTRigWith is newFTRigRoom whose node's host is host(r), when host is set (newNodeRigWith).
func newFTRigWith(t *testing.T, cfg Config, host func(r *nodeRig) Host, room Room, peer string, capacity int) *ftRig {
	rec := newFTRec()
	q := newFTQueue(rec, capacity)
	r := &ftRig{nodeRig: newNodeRigRoom(t, cfg, host, room, func() Queue { return q }, peer), t: t, rec: rec, q: q,
		peer: peer, got: map[chunkKey]bool{}}
	r.n.w.hooks.discarded = func(_ End, e Entry) { rec.line("drop %s", rec.entry(e)) }
	return r
}

// filler queues one offer of the named filler group, through the writer.
func (r *ftRig) filler() {
	g := rigGroup(0xf0)
	r.rec.groups[g] = "filler"
	r.n.w.Enqueue(r.n.ends[r.peer], Entry{Lane: LaneNormal, Items: []EntryItem{{Msg: Have{Group: g, Bits: bitsOf(0), Offer: true}}}})
}

// hold pops the next batch and holds its write.
func (r *ftRig) hold() {
	b, ok := r.pop(r.peer)
	if !ok {
		r.t.Fatal("nothing to hold")
	}
	r.held = &b
}

// write writes b: its line, then its report to the node. It counts the chunks and the offers the
// peer was written, apart from the named groups'.
func (r *ftRig) write(b Batch) {
	b, mode := r.n.w.Finalize(r.refs[r.peer], b)
	if mode == WriteBytes {
		r.rec.line("written %s", r.rec.entry(b.Entry))
		for _, it := range b.Entry.Items {
			switch m := it.Msg.(type) {
			case Chunk:
				r.got[chunkKey{m.Group, m.Index}] = true
			case Have:
				if _, named := r.rec.groups[m.Group]; m.Offer && !named {
					r.offers = append(r.offers, m)
					r.offersSent++
				}
			}
		}
		r.n.w.Done(r.refs[r.peer], b, WriteOK, r.now)
	}
	r.written()
}

// owed renders the writer's owed answers to the peer and its owed offers of g.
func (r *ftRig) owed(g GroupID) string {
	we := r.n.w.ends[r.n.ends[r.peer]]
	we.mu.Lock()
	ix := we.owed[g].Indices()
	we.mu.Unlock()
	s := make([]string, len(ix))
	for k, i := range ix {
		s[k] = fmt.Sprint(i)
	}
	return fmt.Sprintf("owed answers %s, offers [%s]", r.owedAnswers(), strings.Join(s, " "))
}

// fill queues fillers until the queue holds n entries.
func (r *ftRig) fill(n int) {
	for {
		r.q.Lock()
		k := r.q.Len(LaneUrgent) + r.q.Len(LaneNormal)
		r.q.Unlock()
		if k >= n {
			return
		}
		r.filler()
	}
}

// run ends the held write, then writes every batch until the queue is empty and nothing is owed.
func (r *ftRig) run() {
	if r.held != nil {
		r.write(*r.held)
		r.held = nil
	}
	for {
		b, ok := r.pop(r.peer)
		if !ok {
			return
		}
		r.write(b)
	}
}

// owedAnswers renders the writer's owed answers to the peer.
func (r *ftRig) owedAnswers() string {
	we := r.n.w.ends[r.n.ends[r.peer]]
	we.mu.Lock()
	defer we.mu.Unlock()
	s := make([]string, len(we.owedAnswers))
	for k, it := range we.owedAnswers {
		s[k] = "msg:" + r.rec.role(it.Msg.(Chunk))
	}
	return "[" + strings.Join(s, " ") + "]"
}

// ftData is a recorded trace's lines, without its comments.
func ftData(t *testing.T, name string) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "fork-traces", name+".txt"))
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, l := range strings.Split(strings.TrimRight(string(data), "\n"), "\n") {
		if !strings.HasPrefix(l, "#") {
			out = append(out, l)
		}
	}
	return out
}

// ftDiff is a line where the node differs from the recorded binding by design: the recorded line
// at index At (counted without comments) is replaced by With, or removed when With is empty; a
// line inserted before At has Insert set.
type ftDiff struct {
	At     int
	With   []string
	Insert bool
	Why    string
}

// ftCheck compares the scene's lines with the recorded trace after the scene's differences.
func ftCheck(t *testing.T, name string, rec *ftRec, diffs ...ftDiff) {
	t.Helper()
	ftCheckProjected(t, name, rec, nil, diffs...)
}

// ftCheckProjected is ftCheck on the recorded lines as project renders them, when it is set: the
// parts of a line the node keeps no record of are left out.
func ftCheckProjected(t *testing.T, name string, rec *ftRec, project func(string) string, diffs ...ftDiff) {
	t.Helper()
	want := ftData(t, name)
	if project != nil {
		for k, l := range want {
			want[k] = project(l)
		}
	}
	for k := len(diffs) - 1; k >= 0; k-- { // from the end, so that each index is the recorded one
		d := diffs[k]
		switch {
		case d.Insert:
			want = slices.Insert(want, d.At, d.With...)
		default:
			want = slices.Replace(want, d.At, d.At+1, d.With...)
		}
	}
	var got []string
	for _, l := range rec.lines {
		if !strings.HasPrefix(l, "# ") {
			got = append(got, l)
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("%s: the node's trace differs from the recorded one after its differences\nnode:\n  %s\nwant:\n  %s",
			name, strings.Join(rec.lines, "\n  "), strings.Join(want, "\n  "))
	}
}

// owedTries is why an owed answer shows at the queue's push: the writer offers it to the queue at
// each pop (next_to_send's owed answer, which the spec queues when there is room), and the queue's
// push refuses it while the queue is full. The recorded binding requeued its owed answers inside its
// queue, where its trace saw neither the refusal nor the admission. The order written is the same.
const owedTries = "the owed answer's tries at the queue's push"

// TestForkTraceReplyInPart is trace 1: one frame's reply of two answers and an ask, at a queue with
// one free place and the writer holding a write. The peer offers chunk 2, which S asks for, and asks
// for chunks 0 and 1, which S holds: the reply is the answers a (0) and b (1) and the ask.
func TestForkTraceReplyInPart(t *testing.T) {
	for _, c := range []struct {
		name  string
		limit int
		loss  bool
		noQ   bool
		diffs []ftDiff
	}{
		{name: "reply-in-part", diffs: []ftDiff{
			{At: 13, With: []string{"drop msg:b"}, Insert: true, Why: owedTries},
			{At: 14, With: []string{"admit msg:b"}, Insert: true, Why: owedTries},
		}},
		{name: "reply-split", limit: 3000, diffs: []ftDiff{
			{At: 14, With: []string{"drop msg:b"}, Insert: true, Why: owedTries},
			{At: 15, With: []string{"admit msg:b"}, Insert: true, Why: owedTries},
		}},
		{name: "reply-oversize", limit: 1500, diffs: []ftDiff{
			{At: 22, Why: "a batch with nothing left is not written (Finalize's SkipWrite); the recorded binding wrote an empty frame"},
		}},
		{name: "reply-no-queue", noQ: true},
		{name: "reply-class-loss", loss: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			g := rigGroup(1)
			r := newFTRig(t, Config{AskOnOffer: true, Window: 200 * time.Millisecond}, "B", 8)
			r.n.Known(r.now, g)
			for i := range uint32(2) {
				ch := rigChunk(g, i)
				ch.Data = make([]byte, 2000)
				ch.Data[0] = byte(i)
				r.n.hold(ch)
			}
			r.filler()
			r.hold()
			r.rec.lines = nil // the trace starts with the case, as the recorded one does
			r.rec.mark("the case: one free place, the writer held")
			for {
				r.q.Lock()
				n := r.q.Len(LaneUrgent) + r.q.Len(LaneNormal)
				r.q.Unlock()
				if n >= r.q.cap-1 {
					break
				}
				r.filler()
			}
			r.rec.line("%s", r.q.occupancy())
			r.q.limit = c.limit
			if c.loss {
				r.q.lost = func(it EntryItem) bool { _, ok := it.Msg.(Chunk); return ok }
			}
			back := func() {}
			if c.noQ {
				back = r.q.aside()
				r.n.DetachQueue(r.now, r.refs["B"])
			}
			r.frame("B", Have{Group: g, Bits: bitsOf(2), Offer: true}, Want{Group: g, Bits: bitsOf(0, 1)})
			if c.noQ {
				back()
				r.refs["B"] = r.n.AttachQueue(r.now, r.n.ends["B"], r.q)
			}
			r.q.limit, r.q.lost = 0, nil
			r.rec.line("owed answers %s; %s", r.owedAnswers(), r.q.occupancy())
			r.rec.line("answers owed (counter) %d", r.q.owedAnswers)
			r.rec.mark("the held write ends, and the writer runs")
			r.run()
			ftCheck(t, c.name, r.rec, c.diffs...)
		})
	}
}

// mergeScheduler yields, for each end in the order of its first add, one entry with every chunk
// added for it, as the recorded binding's one RPC to a peer carried a batch's chunks.
type mergeScheduler struct {
	order []End
	by    map[End]Entry
}

func (s *mergeScheduler) Add(end End, _ string, e Entry) {
	if s.by == nil {
		s.by = map[End]Entry{}
	}
	m, seen := s.by[end]
	if !seen {
		s.order = append(s.order, end)
		m = Entry{ID: e.ID, Lane: e.Lane}
	}
	m.Items = append(m.Items, e.Items...)
	s.by[end] = m
}

func (s *mergeScheduler) All() iter.Seq2[End, Entry] {
	return func(yield func(End, Entry) bool) {
		for _, end := range s.order {
			if !yield(end, s.by[end]) {
				return
			}
		}
	}
}

// oneStep is why a pop can't come between a push and its recovery: the writer pushes a fragment
// and recovers its refusal in one step under the peer lock. The recorded binding pushed, then owed
// the refused chunk, in two steps a writer pop could come between; there the pop came before the
// offer was owed, and here it comes after and takes the offer with the filler it pops.
const oneStep = "a push and its recovery in one step under the peer lock"

// slotDiffs are the frame-slot batch's differences: the holding written before the owed offer that
// rides on it (with_owed on the urgent entry), where the recorded binding's frame put its IHAVE
// before its IDONTWANT.
var slotDiffs = []ftDiff{
	{At: 10, With: []string{"written idontwant:1 ihave:1"}, Why: "an entry's items in order: the holding, then the owed offer riding on it"},
}

// oneChunkEntry is why a batch of two chunks takes two places: an entry carries at most one chunk
// (seacast.md's Entry), as in frame-slot mode. The recorded binding without frame slots put both in
// one frame and one place.
const oneChunkEntry = "an entry carries at most one chunk, so a batch of two chunks takes two places"

// TestForkTracePushRecovery is trace 2: a push at a full queue to P, S's one link. Refused, it is
// unpushed and owed to P as an offer, which rides on a later write; P asks, and S answers.
func TestForkTracePushRecovery(t *testing.T) {
	for _, c := range []struct {
		name   string
		places int  // the queue's places, all but free ones taken by fillers
		free   int  // free places when the case starts
		chunks int  // the chunks published
		direct bool // the push alone, without Publish's holding
		pop    bool // a writer pop and write right after the push
		merge  bool // the batch's chunks to P in one entry, as the recorded binding's one RPC
		diffs  []ftDiff
	}{
		{name: "push-refused", places: 4, chunks: 1},
		{name: "push-refused-split", places: 4, chunks: 1, direct: true, diffs: []ftDiff{
			{At: 5, Why: oneStep},
		}},
		{name: "push-refused-pop-between", places: 4, chunks: 1, direct: true, pop: true, diffs: []ftDiff{
			{At: 5, With: []string{"drop msg:a"}, Why: oneStep},
			{At: 6, With: []string{"written ihave:1 ihave:1"}, Why: oneStep + ": the pop takes the owed offer with its filler"},
			{At: 8, Why: oneStep},
			{At: 9, With: []string{"owed answers [], offers []; occupancy 3 of 4"}, Why: oneStep},
			{At: 12, With: []string{"written ihave:1"}, Why: oneStep},
		}},
		{name: "batch-two-chunks", places: 4, free: 2, chunks: 2, diffs: []ftDiff{
			{At: 4, With: []string{"admit msg:a", "drop msg:b"}, Why: oneChunkEntry},
			{At: 6, With: []string{"owed answers [], offers [1]; occupancy 4 of 4"}, Why: oneChunkEntry + ": b, refused, is unpushed and owed as an offer"},
			{At: 7, With: []string{"unpushed 1, offers owed 1"}, Why: oneChunkEntry + ": b, refused, is unpushed and owed as an offer"},
			{At: 9, With: []string{"written idontwant:1 ihave:1"}, Why: "an entry's items in order: the holding, then the owed offer riding on it"},
			{At: 12, With: []string{"written msg:a", "admit msg:b", "written msg:b"}, Why: oneChunkEntry + ": P asks for the offered b, and S answers"},
			{At: 13, With: []string{"P holds 2 chunks; offers sent 1"}, Why: oneChunkEntry + ": the offer of b"},
		}},
		{name: "batch-two-chunks-frame-slots", places: 4, free: 2, chunks: 2, merge: true, diffs: slotDiffs},
	} {
		t.Run(c.name, func(t *testing.T) {
			g := rigGroup(1)
			r := newFTRig(t, Config{AskOnOffer: true, SourceR: 1, Window: 200 * time.Millisecond}, "P", c.places)
			r.n.Known(r.now, g)
			r.filler()
			r.hold()
			r.rec.lines = nil
			r.rec.mark("the case")
			r.fill(c.places - c.free)
			r.rec.line("%s", r.q.occupancy())
			var shards []Chunk
			for i := range uint32(c.chunks) {
				shards = append(shards, rigChunk(g, i))
			}
			if c.direct {
				r.n.hold(shards[0])
				r.n.push("P", shards[0])
			} else {
				in := PublishInput{Shards: shards}
				if c.merge {
					in.Scheduler = &mergeScheduler{}
				}
				res := r.n.Publish(r.now, in)
				r.rec.line("batch admitted whole to %d peers", res.PeersAdmitted)
			}
			if c.pop {
				b, ok := r.pop("P")
				if !ok {
					t.Fatal("nothing to pop")
				}
				r.write(b)
				r.rec.line("the writer popped: %s", r.q.occupancy())
			}
			r.rec.line("%s; %s", r.owed(g), r.q.occupancy())
			r.rec.line("unpushed %d, offers owed %d", r.q.unpushed, r.q.owedOffers)
			r.rec.mark("the held write ends, and the writer runs")
			r.run()
			for len(r.offers) > 0 { // P asks for what it is offered and doesn't hold
				var want Bits
				for _, o := range r.offers {
					for _, i := range o.Bits.Indices() {
						if !r.got[chunkKey{g, i}] {
							want.Set(i)
						}
					}
				}
				r.offers = nil
				if len(want) > 0 {
					r.frame("P", Want{Group: g, Bits: want})
					r.run()
				}
			}
			r.rec.line("P holds %d chunks; offers sent %d", len(r.got), r.offersSent)
			ftCheck(t, c.name, r.rec, c.diffs...)
		})
	}
}

// TestForkTraceHello is trace 3's hello: S's queue to B made and filled before anything else goes
// to it. With its own relations S's JOIN, sent when the link comes up, waits for the queue; the
// queue full, the writer owes it (send_relation) and queues it at the first place that frees, on
// the urgent lane. Then a GRAFT.
func TestForkTraceHello(t *testing.T) {
	params := RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2, DOutMax: 3, Symmetric: true}
	cfg := Config{Duty: DutyForward, Relations: true, RelationParams: params, ForkDigest: [4]byte{1, 2, 3, 4}}
	rec := newFTRec()
	q := newFTQueue(rec, 8)
	r := &ftRig{nodeRig: newNodeRig(t, cfg, nil), t: t, rec: rec, q: q, peer: "B", got: map[chunkKey]bool{}}
	end := r.n.LinkUp(r.now, "B", ConnUnknown, nil).End()
	rec.mark("the case: the queue to B full before its stream opens")
	g := rigGroup(0xf0)
	rec.groups[g] = "filler"
	for range 8 {
		q.Queue.Push(Entry{Lane: LaneNormal, Items: []EntryItem{{Msg: Have{Group: g, Bits: bitsOf(0), Offer: true}}}})
	}
	rec.line("queue made and filled directly (no admit lines): %s", q.occupancy())
	r.refs["B"] = r.n.AttachQueue(r.now, end, q)
	r.run()
	r.n.rel.sendRelation(r.n.relEnv(), "B", Graft{ObjectType: TypePayload, Direction: DirectionOut})
	r.run()
	joined := r.n.w.Joined(end, TypePayload)
	rec.line("fillers pushed 8; B has S subscribed to t: %v", joined)
	const why = "the node's JOIN goes through the queue (send_relation): the full queue refuses it at the " +
		"attachment and at the first pop, and it is queued, urgent, at the first place that frees; the " +
		"recorded binding wrote its hello apart from the queue"
	ftCheck(t, "hello", rec,
		ftDiff{At: 1, With: []string{"drop sub:+t", "drop sub:+t", "written ihave:1", "admit sub:+t", "written sub:+t"}, Why: why},
		ftDiff{At: 2, Why: why})
}

// TestForkTraceQueueReplaced is trace 3's replaced queue: B offers a chunk and S asks; the ask's
// write report is held while S's queue to B is replaced. Delivered before the replacement, it opens
// the ask's promise; delivered after it, from a queue no longer B's, it opens none. The relations
// are the host's, whose new stream starts with its hello, written by the binding.
func TestForkTraceQueueReplaced(t *testing.T) {
	for _, c := range []struct {
		name string
		late bool
	}{{"queue-replaced-report-first", false}, {"queue-replaced-report-late", true}} {
		t.Run(c.name, func(t *testing.T) {
			g := rigGroup(1)
			r := newFTRig(t, Config{AskOnOffer: true, Retry: true, Window: 200 * time.Millisecond,
				Promise: time.Second}, "B", 8)
			r.n.Known(r.now, g)
			r.rec.mark("the case: B offers a chunk, S asks")
			r.n.Frame(r.now, r.n.ends["B"], Frame{Have{Group: g, Bits: bitsOf(0), Offer: true}})
			b, ok := r.pop("B")
			if !ok {
				t.Fatal("no ask to write")
			}
			b, _ = r.n.w.Finalize(r.refs["B"], b)
			r.rec.line("written %s", r.rec.entry(b.Entry))
			r.n.w.Done(r.refs["B"], b, WriteOK, r.now)
			asks := 0
			for _, rep := range r.reports {
				rep.r.WrittenAsks(func(AskItem) { asks++ })
			}
			r.rec.line("the ask's write report held: %d asks", asks)
			promises := func() int {
				n := 0
				for _, k := range r.timers {
					if k == TimerPromise {
						n++
					}
				}
				return n
			}
			replace := func() {
				r.rec.mark("S's outgoing stream to B is reset")
				r.n.DetachQueue(r.now, r.refs["B"])
				r.q = newFTQueue(r.rec, 8)
				r.refs["B"] = r.n.AttachQueue(r.now, r.n.ends["B"], r.q)
				r.rec.line("written sub:+t") // the binding's hello on its new stream
				r.rec.line("the queue to B replaced, and the new stream's hello written")
			}
			if !c.late {
				r.written()
				r.rec.line("the report delivered: promises opened at write (counters): score 0, park %d", promises())
				replace()
				ftCheck(t, c.name, r.rec)
				return
			}
			replace()
			r.written()
			r.rec.line("the old queue's report delivered: promises opened at write (counters): score 0, park %d", promises())
			ftCheck(t, c.name, r.rec)
		})
	}
}

// TestForkTracePendingRefused is trace 7's pending gossip: an offer of chunks 1 and 2 for B, then a
// scheduled frame, at a full queue. The refused offer is owed; the scheduled frame, a host control
// here, is dropped, and its result read from its receipt. With a pop between, the pop takes the
// owed offer with the filler it pops, and the scheduled frame is admitted.
func TestForkTracePendingRefused(t *testing.T) {
	for _, c := range []struct {
		name string
		pop  bool
	}{{"pending-refused-whole", false}, {"pending-refused-pop-between", true}} {
		t.Run(c.name, func(t *testing.T) {
			g := rigGroup(1)
			r := newFTRig(t, Config{Window: 200 * time.Millisecond}, "B", 8)
			r.rec.detail = true
			r.n.Known(r.now, g)
			r.filler()
			r.hold()
			r.fill(8)
			r.rec.lines = nil
			r.rec.mark("the case: " + c.name)
			r.rec.line("a bitmap IHAVE of chunks 1 and 2 pending for B")
			r.rec.line("%s; %s", r.owed(g), r.q.occupancy())
			r.n.send("B", Have{Group: g, Bits: bitsOf(1, 2), Offer: true}, 0)
			scheduled := func() bool {
				got := r.n.w.Enqueue(r.n.ends["B"], Entry{Lane: LaneNormal, Items: []EntryItem{{Wire: ftHost("scheduled")}}})
				return got.Items[0].Fate == Queued
			}
			if !c.pop {
				ok := scheduled()
				r.rec.line("sendRPC's result for the scheduled RPC: %v", ok)
				r.rec.line("%s; %s", r.owed(g), r.q.occupancy())
				r.run()
				ftCheck(t, c.name, r.rec)
				return
			}
			r.rec.line("the pending RPC admitted false")
			r.rec.line("%s; %s", r.owed(g), r.q.occupancy())
			r.write(*r.held)
			r.held = nil
			r.hold()
			r.rec.line("the writer popped")
			r.rec.line("%s; %s", r.owed(g), r.q.occupancy())
			ok := scheduled()
			r.rec.line("the scheduled RPC admitted %v", ok)
			r.rec.line("%s; %s", r.owed(g), r.q.occupancy())
			r.run()
			ftCheck(t, c.name, r.rec)
		})
	}
}

// ftHost is a host control: an item of the binding's own, which the node neither owes nor reads.
// It renders as the recorded binding's stand-in, an IHAVE of its name.
type ftHost string

// ftCtl is a control of the host's own in a frame's reply (HostParts), rendered as itself.
type ftCtl string
