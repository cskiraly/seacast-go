package eip8529

import (
	"crypto/sha256"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/wire"
)

// agg is an aggregate of the tests: its proof's chunks and tree, its signed header, and its id.
type agg struct {
	chunks [TotalChunks][]byte
	tree   *Tree
	signed []byte
	id     AggregateID
}

// newAgg is an aggregate of slot and aggregator with a proof of n bytes, its header for a committee
// of 8; the fake client's root is the SHA-256 of the AggregateHeader.
func newAgg(slot, aggregator uint64, n int) *agg {
	a := &agg{chunks: Chunks(proofOf(n))}
	a.tree = NewTree(&a.chunks)
	a.signed = signedHeader(slot, aggregator, a.tree.Root(), 8)
	a.id = AggregateID{Slot: slot, Aggregator: aggregator, HeaderRoot: sha256.Sum256(a.signed[signedFixed:])}
	return a
}

// chunk is chunk i as a ProofChunk.
func (a *agg) chunk(i int) ProofChunk {
	return ProofChunk{Index: uint8(i), Chunk: a.chunks[i], Branch: a.tree.Branch(i)}
}

// piece is chunk i's pieces, with the header or without.
func (a *agg) piece(i int, header bool) []byte {
	p := Piece{Chunk: a.chunk(i)}
	if header {
		p.Header = a.signed
	}
	return EncodePieces(p)
}

// gated is a test type whose gate openings and reported peers are recorded.
type gated struct {
	*Type
	f      *fakeChecks
	now    *time.Time
	opened []seacast.GroupID
	blamed []peer.ID
}

func newGated() *gated {
	ty, f, now := testType()
	g := &gated{Type: ty, f: f, now: now}
	ty.cfg.Gate = func(key [32]byte) { g.opened = append(g.opened, seacast.NewGroupID(ty.cfg.Type, key, 0)) }
	ty.cfg.Violation = func(p peer.ID, _ error) { g.blamed = append(g.blamed, p) }
	return g
}

// answer ends the oldest header check not answered yet with err.
func (g *gated) answer(t *testing.T, err error) {
	t.Helper()
	g.f.mu.Lock()
	if len(g.f.checks) == 0 {
		g.f.mu.Unlock()
		t.Fatal("no header under check")
	}
	done := g.f.checks[0]
	g.f.checks = g.f.checks[1:]
	g.f.mu.Unlock()
	done(err)
}

func (g *gated) group(t *testing.T, p peer.ID, a *agg) seacast.GroupID {
	t.Helper()
	gr, err := g.Group(p, a.id.Bytes())
	if err != nil {
		t.Fatalf("%s's id: %v", p, err)
	}
	return gr
}

func (g *gated) read(t *testing.T, p peer.ID, gr seacast.GroupID, pieces []byte) (seacast.Chunk, bool) {
	t.Helper()
	c, admit, err := g.Read(p, gr, nil, pieces)
	if err != nil {
		t.Fatalf("%s's piece: %v", p, err)
	}
	return c, admit
}

// TestHeaderPasses: the first header comes with a chunk, is checked while the group's gate is
// closed and its chunks wait, and once it passes the gate opens and every chunk checks against it.
func TestHeaderPasses(t *testing.T) {
	g := newGated()
	a := newAgg(10, 3, 1000)
	gr := g.group(t, "p", a)
	if !g.Authenticable(gr) || g.Offerable(gr) {
		t.Fatalf("before any header: authenticable %v, offerable %v", g.Authenticable(gr), g.Offerable(gr))
	}
	if _, admit := g.read(t, "q", gr, a.piece(5, false)); admit {
		t.Error("a chunk with no header held or under check taken")
	}
	c0, admit := g.read(t, "p", gr, a.piece(0, true))
	if !admit || g.Authenticable(gr) || g.Verify(c0) != seacast.VerdictDefer || len(g.f.checks) != 1 || g.f.ids[0] != a.id {
		t.Fatalf("the first header: admit %v, authenticable %v, verdict %v, checks %v", admit, g.Authenticable(gr), g.Verify(c0), g.f.ids)
	}
	c1, admit := g.read(t, "q", gr, a.piece(1, false))
	if !admit || g.Verify(c1) != seacast.VerdictDefer {
		t.Errorf("a chunk during the check: admit %v, verdict %v", admit, g.Verify(c1))
	}
	g.answer(t, nil)
	if !slices.Equal(g.opened, []seacast.GroupID{gr}) || !g.Authenticable(gr) || !g.Offerable(gr) || len(g.blamed) != 0 {
		t.Fatalf("after it passed: opened %v, authenticable %v, offerable %v, blamed %v", g.opened, g.Authenticable(gr), g.Offerable(gr), g.blamed)
	}
	for _, c := range []seacast.Chunk{c0, c1} {
		if v := g.Verify(c); v != seacast.VerdictAccept {
			t.Errorf("chunk %d after the header passed: %v", c.Index, v)
		}
	}
	bad := c1
	bad.Data = slices.Clone(bad.Data)
	bad.Data[len(bad.Data)-1] ^= 1
	if v := g.Verify(bad); v != seacast.VerdictReject {
		t.Errorf("a chunk whose bytes changed: %v", v)
	}
	// A piece's header is ignored once one is held, even a broken one.
	broken := EncodePieces(Piece{Header: signedHeader(10, 3, Root{9}, 8), Chunk: a.chunk(2)})
	if _, admit := g.read(t, "r", gr, broken); !admit || len(g.f.checks) != 0 {
		t.Errorf("a piece with another header after one is held: admit %v, checks %d", admit, len(g.f.checks))
	}
}

// TestHeaderFails: a header the client refuses is dropped and its sender reported; the gate opens,
// and the chunks that waited go with no header.
func TestHeaderFails(t *testing.T) {
	g := newGated()
	a := newAgg(10, 3, 1000)
	gr := g.group(t, "p", a)
	c0, _ := g.read(t, "p", gr, a.piece(0, true))
	g.answer(t, errors.New("bad signature"))
	if !slices.Equal(g.blamed, []peer.ID{"p"}) || !slices.Equal(g.opened, []seacast.GroupID{gr}) || !g.Authenticable(gr) {
		t.Fatalf("blamed %v, opened %v, authenticable %v", g.blamed, g.opened, g.Authenticable(gr))
	}
	if v := g.Verify(c0); v != seacast.VerdictIgnore {
		t.Errorf("a chunk that waited for a header that failed: %v", v)
	}
	if g.Offerable(gr) {
		t.Error("offerable with no header")
	}
	// Another peer's header then starts a check.
	g.read(t, "q", gr, a.piece(1, true))
	g.answer(t, nil)
	if v := g.Verify(c0); v != seacast.VerdictAccept {
		t.Errorf("chunk 0 after q's header passed: %v", v)
	}
}

// TestHeaderNext: a header that arrives during another's check of its seat waits; if the first
// fails, it is checked next, its group's gate staying closed; the latest replaces an earlier next,
// whose group's gate then opens.
func TestHeaderNext(t *testing.T) {
	g := newGated()
	a := newAgg(10, 3, 1000)
	gr := g.group(t, "p", a)
	g.group(t, "q", a)
	g.read(t, "p", gr, a.piece(0, true))
	g.read(t, "q", gr, a.piece(1, true))
	if len(g.f.checks) != 1 {
		t.Fatalf("%d checks at once", len(g.f.checks))
	}
	g.answer(t, errors.New("bad signature"))
	if len(g.opened) != 0 || g.Authenticable(gr) || len(g.f.checks) != 1 {
		t.Fatalf("after the first failed with a next of its group: opened %v, authenticable %v, %d checks", g.opened, g.Authenticable(gr), len(g.f.checks))
	}
	g.answer(t, nil)
	if !slices.Equal(g.opened, []seacast.GroupID{gr}) || !slices.Equal(g.blamed, []peer.ID{"p"}) {
		t.Fatalf("after the next passed: opened %v, blamed %v", g.opened, g.blamed)
	}

	// Another seat: b's header under check, c's (the same seat, another aggregate) next, then d's in
	// its place: c's gate opens.
	b, c, d := newAgg(10, 4, 500), newAgg(10, 4, 600), newAgg(10, 4, 700)
	gb, gc, gd := g.group(t, "p", b), g.group(t, "q", c), g.group(t, "r", d)
	g.opened = nil
	g.read(t, "p", gb, b.piece(0, true))
	g.read(t, "q", gc, c.piece(0, true))
	if g.Authenticable(gc) {
		t.Error("an aggregate whose header waits as the next is authenticable")
	}
	g.read(t, "r", gd, d.piece(0, true))
	if !slices.Equal(g.opened, []seacast.GroupID{gc}) || !g.Authenticable(gc) {
		t.Errorf("after d's header took c's place: opened %v, c authenticable %v", g.opened, g.Authenticable(gc))
	}
	// b's passes: the seat is b's, d's aggregate is no longer tracked, and its gate opens too.
	g.answer(t, nil)
	if !slices.Equal(g.opened, []seacast.GroupID{gc, gb, gd}) || g.Live(gd) || g.Live(gc) || !g.Live(gb) {
		t.Errorf("after b's passed: opened %v, live b %v, c %v, d %v", g.opened, g.Live(gb), g.Live(gc), g.Live(gd))
	}
	if _, err := g.Group("s", d.id.Bytes()); err == nil {
		t.Error("d's id taken after b's header holds the seat")
	}
	// A piece of d that is still on its way goes, unchecked: the seat's header comes first in
	// EIP-8529's order, an IGNORE, even with a header that isn't d's.
	if _, admit, err := g.Read("s", gd, nil, c.piece(1, true)); admit || err != nil || len(g.f.checks) != 0 {
		t.Errorf("a piece of d with c's header after b's passed: admit %v, %v, %d checks", admit, err, len(g.f.checks))
	}
}

// TestReadRejects: a piece's REJECTs, in EIP-8529's order.
func TestReadRejects(t *testing.T) {
	g := newGated()
	a := newAgg(10, 3, 1000)
	gr := g.group(t, "p", a)
	other := newAgg(10, 3, 999) // another proof under the same slot and aggregator
	wrongSeat := signedHeader(10, 4, a.tree.Root(), 8)
	for _, tc := range []struct {
		name   string
		pieces []byte
	}{
		// Its low bits are chunk 0's, whose branch it carries: only the index's bound tells.
		{"chunk 64", EncodePieces(Piece{Header: a.signed, Chunk: ProofChunk{Index: 64, Chunk: a.chunks[0], Branch: a.tree.Branch(0)}})},
		{"a header that isn't the id's", other.piece(0, true)},
		{"a chunk whose branch doesn't lead to the header's root", EncodePieces(Piece{Header: a.signed, Chunk: ProofChunk{Index: 0, Chunk: a.chunks[1], Branch: a.tree.Branch(0)}})},
	} {
		if _, _, err := g.Read("p", gr, nil, tc.pieces); !errors.Is(err, wire.ErrViolation) {
			t.Errorf("%s: %v, want REJECT", tc.name, err)
		}
	}
	// A header of another slot or aggregator under an id that names it: its root is the id's.
	mis := AggregateID{Slot: 10, Aggregator: 3, HeaderRoot: sha256.Sum256(wrongSeat[signedFixed:])}
	gm := g.group(t, "q", newAggWith(mis))
	if _, _, err := g.Read("q", gm, nil, EncodePieces(Piece{Header: wrongSeat, Chunk: a.chunk(0)})); !errors.Is(err, wire.ErrViolation) {
		t.Errorf("a header of aggregator 4 under an id of aggregator 3: %v, want REJECT", err)
	}
	if len(g.f.checks) != 0 {
		t.Errorf("%d headers sent to the client's check", len(g.f.checks))
	}
	// With the header held, a chunk whose branch fails.
	g.read(t, "p", gr, a.piece(0, true))
	g.answer(t, nil)
	if _, _, err := g.Read("r", gr, nil, EncodePieces(Piece{Chunk: ProofChunk{Index: 2, Chunk: a.chunks[3], Branch: a.tree.Branch(2)}})); !errors.Is(err, wire.ErrViolation) {
		t.Errorf("a chunk whose branch fails against the held header: %v, want REJECT", err)
	}
}

func newAggWith(id AggregateID) *agg { return &agg{id: id} }

// TestHeaderPerPeer: the header goes with the first chunk to a peer not known to hold it, not to one
// that sent a valid chunk or a have, nor twice, and again after the peer's next link.
func TestHeaderPerPeer(t *testing.T) {
	g := newGated()
	a := newAgg(10, 3, 1000)
	gr := g.group(t, "p", a)
	g.read(t, "p", gr, a.piece(0, true))
	g.answer(t, nil)
	g.read(t, "q", gr, a.piece(1, false))
	g.Told(gr, "s")
	c := seacast.Chunk{Group: gr, Index: 2, Data: a.chunk(2).Bytes()}
	withHeader := func(p peer.ID) bool {
		t.Helper()
		_, pieces, ok := g.Write(p, c)
		if !ok {
			t.Fatalf("chunk 2 to %s not written", p)
		}
		piece, err := DecodePieces(pieces)
		if err != nil || piece.Chunk.Index != 2 {
			t.Fatalf("chunk 2 to %s: %+v, %v", p, piece.Chunk, err)
		}
		return piece.Header != nil
	}
	for _, tc := range []struct {
		p    peer.ID
		want bool
	}{{"p", false}, {"q", false}, {"s", false}, {"r", true}, {"r", false}} {
		if got := withHeader(tc.p); got != tc.want {
			t.Errorf("to %s: header %v, want %v", tc.p, got, tc.want)
		}
	}
	g.Linked("r")
	if !withHeader("r") {
		t.Error("no header to r after its next link")
	}
	b := newAgg(10, 5, 10)
	if _, _, ok := g.Write("r", seacast.Chunk{Group: g.group(t, "x", b), Index: 0, Data: b.chunk(0).Bytes()}); ok {
		t.Error("a chunk of an aggregate with no header held written")
	}
}

// TestHeaderOutcomes: the gates a check's end opens with a next of the same group or another, and a
// check that ends after its seat's window is dropped with it.
func TestHeaderOutcomes(t *testing.T) {
	g := newGated()
	a := newAgg(10, 3, 1000)
	gr := g.group(t, "p", a)
	g.group(t, "q", a)
	g.read(t, "p", gr, a.piece(0, true))
	g.read(t, "q", gr, a.piece(1, true))
	g.answer(t, nil)
	if !slices.Equal(g.opened, []seacast.GroupID{gr}) || len(g.f.checks) != 0 {
		t.Errorf("a header passed with a next of its group: opened %v, %d checks", g.opened, len(g.f.checks))
	}

	// b's header fails with c's, of another aggregate of its seat, next: b's gate opens, c's is
	// checked, and holds the seat once it passes.
	b, c := newAgg(10, 4, 500), newAgg(10, 4, 600)
	gb, gc := g.group(t, "p", b), g.group(t, "q", c)
	g.opened = nil
	g.read(t, "p", gb, b.piece(0, true))
	cb, _ := g.read(t, "q", gc, c.piece(0, true))
	g.answer(t, errors.New("bad signature"))
	if !slices.Equal(g.opened, []seacast.GroupID{gb}) || !g.Authenticable(gb) || g.Authenticable(gc) || len(g.f.checks) != 1 || g.f.ids[len(g.f.ids)-1] != c.id {
		t.Fatalf("b failed with c next: opened %v, authenticable b %v, c %v, last checked %v", g.opened, g.Authenticable(gb), g.Authenticable(gc), g.f.ids)
	}
	g.answer(t, nil)
	if !slices.Equal(g.opened, []seacast.GroupID{gb, gc}) || g.Live(gb) || g.Verify(cb) != seacast.VerdictAccept {
		t.Errorf("c passed: opened %v, b live %v, c's chunk %v", g.opened, g.Live(gb), g.Verify(cb))
	}

	// d's and e's checks end after their seats' windows, before the type swept: d's header passes and
	// isn't held, e's fails and its sender is reported; no gate opens. f's check, from s, is still
	// on when the type sweeps; it fails then, and s is still reported.
	d, e, f := newAgg(10, 6, 500), newAgg(10, 7, 500), newAgg(10, 8, 500)
	gd, ge, gf := g.group(t, "p", d), g.group(t, "p", e), g.group(t, "s", f)
	g.read(t, "p", gd, d.piece(0, true))
	g.read(t, "p", ge, e.piece(0, true))
	g.read(t, "s", gf, f.piece(0, true))
	*g.now = g.cfg.Clock.Genesis.Add(13*12*time.Second + 500*time.Millisecond + time.Nanosecond)
	g.opened = nil
	g.answer(t, nil)
	g.answer(t, errors.New("bad signature"))
	g.mu.Lock()
	_, held := g.held[seat{10, 6}]
	checking := len(g.checking)
	g.mu.Unlock()
	if held || checking != 1 || len(g.opened) != 0 || !slices.Equal(g.blamed, []peer.ID{"p", "p"}) || g.Offerable(gd) {
		t.Errorf("checks that ended after their window: d held %v, %d checks (want f's), opened %v, blamed %v, d offerable %v",
			held, checking, g.opened, g.blamed, g.Offerable(gd))
	}
	g.group(t, "p", newAgg(13, 6, 500)) // its sweep
	if g.Live(gd) || g.Live(ge) || g.Live(gf) {
		t.Error("an aggregate tracked after its window and a sweep")
	}
	g.answer(t, errors.New("bad signature"))
	if !slices.Equal(g.blamed, []peer.ID{"p", "p", "s"}) || len(g.opened) != 0 {
		t.Errorf("a check that failed after the sweep: blamed %v, opened %v", g.blamed, g.opened)
	}
}

// TestTakeKeepsNothing: Take records nothing of a piece until its keep runs. A header it carries is
// checked only then, its sender is taken to hold a header held only then, and a headerless chunk
// during a check has nothing to keep. A header whose keep runs after the group's header came to be
// held isn't checked again; its sender holds it.
func TestTakeKeepsNothing(t *testing.T) {
	g := newGated()
	a := newAgg(10, 3, 1000)
	gr := g.group(t, "p", a)
	holds := func(p peer.ID) bool {
		g.mu.Lock()
		defer g.mu.Unlock()
		return g.groups[gr].holders[p]
	}
	c0, admit, keep, err := g.Take("p", gr, a.piece(0, true))
	if err != nil || !admit || keep == nil || len(g.f.checks) != 0 || !g.Authenticable(gr) {
		t.Fatalf("a piece with a header, taken: admit %v, keep %v, %v, %d checks, authenticable %v",
			admit, keep != nil, err, len(g.f.checks), g.Authenticable(gr))
	}
	keep()
	if len(g.f.checks) != 1 || g.Authenticable(gr) || g.Verify(c0) != seacast.VerdictDefer {
		t.Fatalf("kept: %d checks, authenticable %v, chunk 0 %v", len(g.f.checks), g.Authenticable(gr), g.Verify(c0))
	}
	if _, admit, keep, err := g.Take("q", gr, a.piece(1, false)); err != nil || !admit || keep != nil {
		t.Errorf("a headerless chunk during the check: admit %v, keep %v, %v", admit, keep != nil, err)
	}
	_, admit, keepR, err := g.Take("r", gr, a.piece(2, true))
	if err != nil || !admit || keepR == nil {
		t.Fatalf("r's piece with the header during the check: admit %v, keep %v, %v", admit, keepR != nil, err)
	}
	g.answer(t, nil)
	keepR()
	if len(g.f.checks) != 0 || !holds("r") {
		t.Errorf("r's header kept once p's passed: %d checks, r holds %v", len(g.f.checks), holds("r"))
	}
	_, admit, keep, err = g.Take("s", gr, a.piece(3, false))
	if err != nil || !admit || keep == nil || holds("s") {
		t.Fatalf("s's chunk with the header held, taken: admit %v, keep %v, %v, s holds %v", admit, keep != nil, err, holds("s"))
	}
	keep()
	if !holds("s") {
		t.Error("s's chunk kept, but s doesn't hold the header")
	}
}

// TestKeepAfterWindow: a header whose keep runs once its aggregate's window ended starts no check
// and leaves no seat under check, whether or not the sweep dropped the aggregate in between.
func TestKeepAfterWindow(t *testing.T) {
	for _, swept := range []bool{false, true} {
		g := newGated()
		a := newAgg(10, 3, 1000)
		gr := g.group(t, "p", a)
		_, admit, keep, err := g.Take("p", gr, a.piece(0, true))
		if err != nil || !admit || keep == nil {
			t.Fatalf("swept %v: a piece with a header, taken: admit %v, keep %v, %v", swept, admit, keep != nil, err)
		}
		_, to, _ := g.cfg.Clock.Window(10)
		*g.now = to.Add(time.Millisecond)
		if swept {
			later := newAgg(13, 3, 1000)
			g.group(t, "q", later) // sweeps slot 10's aggregate
			g.mu.Lock()
			tracked := g.groups[gr] != nil
			g.mu.Unlock()
			if tracked {
				t.Fatalf("swept %v: slot 10's aggregate still tracked past its window", swept)
			}
		}
		keep()
		g.mu.Lock()
		checking := len(g.checking)
		g.mu.Unlock()
		if len(g.f.checks) != 0 || checking != 0 || len(g.opened) != 0 {
			t.Errorf("swept %v: kept past the window: %d checks, %d seats under check, %d gates opened",
				swept, len(g.f.checks), checking, len(g.opened))
		}
	}
}

// TestReadDuringCheck: with no header held, under check or carried, a chunk goes (an IGNORE) before
// its index is looked at; with a header of its group under check, as the seat's current one or its
// next, a headerless chunk is checked against that header's root and waits.
func TestReadDuringCheck(t *testing.T) {
	g := newGated()
	a, b := newAgg(10, 3, 1000), newAgg(10, 3, 999)
	ga, gb := g.group(t, "p", a), g.group(t, "r", b)
	bad := func(x *agg) []ProofChunk {
		return []ProofChunk{
			{Index: 64, Chunk: x.chunks[0], Branch: x.tree.Branch(0)},
			{Index: 2, Chunk: x.chunks[3], Branch: x.tree.Branch(2)},
		}
	}
	for _, pc := range bad(a) {
		if _, admit, err := g.Read("q", ga, nil, EncodePieces(Piece{Chunk: pc})); admit || err != nil {
			t.Errorf("chunk %d with no header: admit %v, %v; want an IGNORE", pc.Index, admit, err)
		}
	}
	g.read(t, "p", ga, a.piece(0, true)) // a's header under check
	g.read(t, "r", gb, b.piece(0, true)) // b's waits as the next
	for _, x := range []struct {
		g seacast.GroupID
		a *agg
	}{{ga, a}, {gb, b}} {
		for _, pc := range bad(x.a) {
			if _, _, err := g.Read("q", x.g, nil, EncodePieces(Piece{Chunk: pc})); !errors.Is(err, wire.ErrViolation) {
				t.Errorf("chunk %d during the check: %v, want REJECT", pc.Index, err)
			}
		}
		if c, admit := g.read(t, "q", x.g, x.a.piece(1, false)); !admit || g.Verify(c) != seacast.VerdictDefer {
			t.Errorf("a valid chunk during the check: admit %v, verdict %v", admit, g.Verify(c))
		}
	}
}

// TestVerifyShape: a chunk whose data isn't a ProofChunk of its index is a REJECT.
func TestVerifyShape(t *testing.T) {
	g := newGated()
	a := newAgg(10, 3, 1000)
	gr := g.group(t, "p", a)
	for _, c := range []seacast.Chunk{
		{Group: gr, Index: 1, Data: a.chunk(0).Bytes()},
		{Group: gr, Index: 0, Data: a.chunk(0).Bytes()[:chunkFixed-1]},
	} {
		if v := g.Verify(c); v != seacast.VerdictReject {
			t.Errorf("chunk %d of %d bytes: %v", c.Index, len(c.Data), v)
		}
	}
}

// TestRetained: Config.Retained is told of a chunk the first time Verify accepts it, at the clock's
// time: not while its header is under check, once after the gate opened, and not for a later copy
// or a chunk that fails. The aggregator's own chunks are not reported.
func TestRetained(t *testing.T) {
	g := newGated()
	type report struct {
		id    AggregateID
		index int
		at    time.Time
	}
	var got []report
	g.cfg.Retained = func(id AggregateID, index int, at time.Time) { got = append(got, report{id, index, at}) }
	a := newAgg(10, 3, 1000)
	gr := g.group(t, "p", a)
	c0, _ := g.read(t, "p", gr, a.piece(0, true))
	c1, _ := g.read(t, "q", gr, a.piece(1, false))
	for _, c := range []seacast.Chunk{c0, c1} {
		if v := g.Verify(c); v != seacast.VerdictDefer {
			t.Fatalf("chunk %d during the check: %v", c.Index, v)
		}
	}
	if len(got) != 0 {
		t.Fatalf("reported during the check: %v", got)
	}
	g.answer(t, nil)
	*g.now = g.now.Add(time.Second)
	bad, _ := g.read(t, "q", gr, a.piece(2, false))
	bad.Data = slices.Clone(bad.Data)
	bad.Data[len(bad.Data)-1] ^= 1
	if v := g.Verify(bad); v != seacast.VerdictReject {
		t.Fatalf("chunk 2 with its bytes changed: %v", v)
	}
	for _, c := range []seacast.Chunk{c1, c0, c1, c0} {
		if v := g.Verify(c); v != seacast.VerdictAccept {
			t.Fatalf("chunk %d after the header passed: %v", c.Index, v)
		}
	}
	if want := []report{{a.id, 1, *g.now}, {a.id, 0, *g.now}}; !slices.Equal(got, want) {
		t.Errorf("reported %v, want %v", got, want)
	}

	got = nil
	b := newAgg(10, 5, 900)
	_, shards, err := g.shards(b.signed, proofOf(900))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range shards {
		if v := g.Verify(c); v != seacast.VerdictAccept {
			t.Fatalf("the aggregator's chunk %d: %v", c.Index, v)
		}
	}
	if len(got) != 0 {
		t.Errorf("the aggregator's own chunks reported: %v", got)
	}
}
