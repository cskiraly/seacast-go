package seacast

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// The probe at the writer and the promise's clock, replayed from the recorded binding's traces: our
// probe settled while its write waits, the answer to a peer's probe exempt from the cancel once,
// a plain ask and a probe of one index, and the clock a promise runs on.

// sized is why a written line has no size: the core encodes nothing, and a write's bytes are the
// binding's encoding.
const sized = "the core encodes nothing: a write's size is the binding's"

// unsized is the recorded line at index at without its size, as the node writes it.
func unsized(t *testing.T, name string, at int) ftDiff {
	t.Helper()
	l := ftData(t, name)[at]
	k := strings.LastIndex(l, " (")
	if k < 0 || !strings.HasSuffix(l, " bytes)") {
		t.Fatalf("%s: line %d has no size: %q", name, at, l)
	}
	return ftDiff{At: at, With: []string{l[:k]}, Why: sized}
}

// lostOnly is why a loss at the pop shows no report: Finalize's LostOnly, which accounts at the
// simulated write for the asks the binding's loss took at the pop, is B0's.
const lostOnly = "Finalize's LostOnly, B0's"

// probeAsk is our probe of index i of g, as the node will send it (its rule comes later).
func probeAsk(item ItemID, g GroupID, i uint32) AskItem {
	return AskItem{Item: item, Ask: WireAsk{ByIndex: true, Cell: Projection{Group: g, Index: i}, Flags: WantFlags{Probe: true}},
		Purpose: AskWant}
}

// writeHeld is the binding's write of b after its send delay, with outcome: finalized, written, and
// the write's report read as the recorded binding's write hooks read it, before its trace's written
// line: the asks it reports, and the probes it notifies as written.
func (r *ftRig) writeHeld(b Batch, outcome WriteOutcome) {
	b, mode := r.n.w.Finalize(r.refs[r.peer], b)
	if mode != WriteBytes {
		return
	}
	r.n.w.Done(r.refs[r.peer], b, outcome, r.now)
	for _, rep := range r.reports {
		if rep.r.Kind != ReportWritten {
			continue
		}
		var asks, probes []string
		rep.r.WrittenAsks(func(a AskItem) { asks = append(asks, r.rec.ask(a.Ask)) })
		rep.r.LiveProbes(func(a AskItem) { probes = append(probes, r.rec.ask(a.Ask)) })
		if len(asks) > 0 {
			r.rec.line("the write reports asks [%s]", strings.Join(asks, " "))
		}
		if len(probes) > 0 {
			r.rec.line("probes notified written [%s]", strings.Join(probes, " "))
		}
	}
	if outcome == WriteOK {
		r.rec.line("written %s", r.rec.entry(b.Entry))
	}
	r.written()
}

// TestForkTraceProbeSettled is our probe of B at S's writer, popped and held in the binding's send
// delay. Settled there, it is taken out at the write: alone, nothing is written; beside another
// ask, the write goes without it. The trace records what is written, the asks the write reports
// and the probes it notifies as written. In probe-write-fails the write fails instead: nothing is
// reported. In probe-lost and probe-settled-lost the binding's IWANT class loss takes every ask at
// the pop, and nothing is written.
func TestForkTraceProbeSettled(t *testing.T) {
	for _, c := range []struct {
		name                       string
		beside, settle, fail, lose bool
		diffs                      func(t *testing.T, name string) []ftDiff
	}{
		{name: "probe-unsettled", diffs: func(t *testing.T, name string) []ftDiff { return []ftDiff{unsized(t, name, 3)} }},
		{name: "probe-settled-alone", settle: true},
		{name: "probe-unsettled-beside-ask", beside: true, diffs: func(t *testing.T, name string) []ftDiff {
			return []ftDiff{unsized(t, name, 3)}
		}},
		{name: "probe-settled-beside-ask", beside: true, settle: true, diffs: func(t *testing.T, name string) []ftDiff {
			return []ftDiff{
				{At: 2, Insert: true, With: []string{"the write reports asks [want:G2/1]"},
					Why: "the ask beside a settled probe is reported at its write, and its promise opens: the recorded " +
						"binding's copy without the probe kept no ask marker (shallowRPCCopy), and reported none"},
				unsized(t, name, 2),
			}
		}},
		{name: "probe-write-fails", fail: true, diffs: func(t *testing.T, name string) []ftDiff { return []ftDiff{unsized(t, name, 2)} }},
		{name: "probe-lost", lose: true, diffs: func(t *testing.T, name string) []ftDiff {
			return []ftDiff{{At: 1, Why: lostOnly}}
		}},
		{name: "probe-settled-lost", settle: true, lose: true, diffs: func(t *testing.T, name string) []ftDiff {
			return []ftDiff{{At: 2, Why: lostOnly}}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newFTRig(t, Config{}, "B", 8)
			r.rec.detail = true
			gp, gb := rigGroup(1), rigGroup(2)
			r.rec.mark("the case: S's probe of B popped and held in the send delay")
			probe := probeAsk(r.n.item(), gp, 5)
			items := []EntryItem{{ID: probe.Item, Ask: &probe}}
			if c.beside {
				a := indexAsk(r.n.item(), gb, 1)
				items = append(items, EntryItem{ID: a.Item, Ask: &a})
			}
			r.n.w.Enqueue(r.n.ends["B"], Entry{ID: r.n.entry(), Lane: LaneNormal, Items: items})
			b, ok := r.pop("B")
			if !ok {
				t.Fatal("the scene: nothing popped")
			}
			switch {
			case c.settle:
				r.n.w.settleProbe(r.n.ends["B"], gp, 5)
				r.rec.line("the probe settled during the send delay")
			case c.fail:
				r.rec.line("S's outgoing stream to B reset during the send delay")
			}
			switch {
			case c.lose: // every ask lost on the wire at the pop: nothing to write
			case c.fail:
				r.writeHeld(b, WriteFailed)
				r.n.DetachQueue(r.now, r.refs["B"])
				r.q = newFTQueue(r.rec, 8)
				r.refs["B"] = r.n.AttachQueue(r.now, r.n.ends["B"], r.q)
				r.rec.line("written sub:+t") // the binding's hello on its new stream
			default:
				r.writeHeld(b, WriteOK)
			}
			r.rec.line("the send delay is over")
			var diffs []ftDiff
			if c.diffs != nil {
				diffs = c.diffs(t, c.name)
			}
			ftCheck(t, c.name, r.rec, diffs...)
		})
	}
}

// TestForkTraceProbeExemption is the answerer's side of a probe, the writer cancelling a chunk the
// peer holds. The peer's holding of chunk 3 comes after its asks, so an answer of it is cancelled
// at the pop, except an answer to the peer's probe, once. In ordinary-first an ordinary answer of
// the chunk is queued before the probe's answer is decided; in probe-alone only the probe's answer
// is. The exemption is installed as the writer's fact, as serve_probe will set it.
func TestForkTraceProbeExemption(t *testing.T) {
	for _, ordinary := range []bool{true, false} {
		name := "probe-exemption-ordinary-first"
		if !ordinary {
			name = "probe-exemption-probe-alone"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rec := newFTRec()
				r := newNodeRig(t, Config{}, func() Queue { return NewQueue(8, nil) }, "B")
				r.n.w.cfg.Cancel = true
				g := rigGroup(1)
				r.n.keep(rigChunk(g, 3))
				end := r.n.ends["B"]
				exempt := func() bool {
					we := r.n.w.ends[end]
					we.mu.Lock()
					defer we.mu.Unlock()
					return we.exempt.has(g, 3)
				}
				ask := func() { r.frame("B", Want{Group: g, Bits: bitsOf(3)}) }
				rec.mark("the case: the peer holds chunk 3; answers of it queued")
				if ordinary {
					ask()
					rec.line("an ordinary answer of chunk 3 queued")
				}
				r.n.w.exemptAnswer(end, g, 3)
				ask()
				rec.line("the probe's answer of chunk 3 decided (its exemption marked) and queued; exemption %v", exempt())
				r.frame("B", Have{Group: g, Bits: bitsOf(3)}) // the peer's holding, after its asks
				for k := 1; ; k++ {
					ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
					b, err := r.n.w.Dispatch(ctx, r.refs["B"])
					cancel()
					if err != nil {
						if errors.Is(err, context.DeadlineExceeded) {
							err = errors.New("rpc queue operation cancelled") // the recorded binding's word
						}
						rec.line("pop %d: nothing more (%v)", k, err)
						break
					}
					rec.line("pop %s", rec.entry(b.Entry))
					r.done("B", b)
					rec.line("after pop %d: exemption %v", k, exempt())
				}
				ftCheck(t, name, rec)
			})
		})
	}
}

// TestForkTraceFramePlainThenProbe is a plain ask of chunk 0, then a probe of index 0 in a later
// frame, from B, which claims nothing: each is answered from S's message cache, and S records no
// holding of B's.
func TestForkTraceFramePlainThenProbe(t *testing.T) {
	r, auth := newFTRigAuth(t, 4)
	g := rigGroup(1)
	c := rigChunk(g, 0)
	r.n.keep(c)
	auth.cached[r.ChunkID(c)] = c
	fromStore := 0
	r.n.hooks.rule = func(nr nodeRule) {
		if nr == nrServeStore {
			fromStore++
		}
	}
	r.rec.mark("the case: a plain ask for chunk 0, then a probe of index 0")
	plain := WireAsk{WireID: r.ChunkID(c), Cell: Projection{Group: g, Index: 0}} // by id, as the binding's
	probe := WireAsk{ByIndex: true, Cell: Projection{Group: g, Index: 0}, Flags: WantFlags{Probe: true}}
	for _, ask := range []WireAsk{plain, probe} {
		s := r.rec.ask(ask)
		if ask.WireID != "" {
			s = fmt.Sprintf("%s/%d", r.rec.gname(g), ask.Cell.Index) // an id, named by its group and index
		}
		r.rec.line("recv iwant:[%s]", s)
		fr := r.n.Begin(r.now, r.n.ends["B"])
		fr.Asks([]WireAsk{ask})
		fr.End(HostParts{})
		r.run()
	}
	r.rec.line("S's record of B's holding of chunk 0: %v; served from the store (counter) %d",
		r.n.peers.Of("B", g) != nil && r.n.peers.Of("B", g).Bits.Has(0), fromStore)
	ftCheck(t, "frame-plain-then-probe", r.rec)
}

// TestForkTracePromiseClock is S's ask of an offered chunk that B never sends. The write report
// reaches the node at once in pickup-prompt and 150ms late in pickup-late, under the 200ms after
// which the retry asks again while no promise is open. The promise (400ms) runs from the write
// either way: late, it falls due 250ms after the report is taken. Its break shows as B parked for
// the group. The recorded binding took its time 1ms after it handed the report over; so does the
// scene.
func TestForkTracePromiseClock(t *testing.T) {
	for _, late := range []bool{false, true} {
		name := "promise-clock-pickup-prompt"
		if late {
			name = "promise-clock-pickup-late"
		}
		t.Run(name, func(t *testing.T) {
			g := rigGroup(1)
			r := newFTRig(t, Config{AskOnOffer: true, Retry: true, Window: 200 * time.Millisecond,
				Promise: 400 * time.Millisecond, ParkTTL: 10 * time.Second}, "B", 8)
			r.n.Known(r.now, g)
			r.rec.mark("the case: B offers chunk 0, S asks, B never sends it")
			r.n.Frame(r.now, r.n.ends["B"], Frame{Have{Group: g, Bits: bitsOf(0), Offer: true}})
			b, ok := r.pop("B")
			if !ok {
				t.Fatal("no ask to write")
			}
			b, _ = r.n.w.Finalize(r.refs["B"], b)
			r.rec.line("written %s", r.rec.entry(b.Entry))
			written := r.now
			r.n.w.Done(r.refs["B"], b, WriteOK, written)
			if late {
				r.advance(150 * time.Millisecond)
			}
			r.written()
			r.advance(time.Millisecond)
			taken := r.now
			r.rec.line("the report taken %v after the write", taken.Sub(written).Round(time.Millisecond))
			parked := func() bool { return r.n.promises.Parked("B", g, r.now) }
			if parked() {
				t.Fatal("the scene: B parked before its promise fell due")
			}
			for !parked() {
				r.advance(time.Millisecond)
				if r.now.Sub(written) > 2*time.Second {
					t.Fatal("B not parked within 2s of the write")
				}
			}
			r.rec.line("the promise broken (B parked for the group) %v after the write, %v after the report was taken",
				r.now.Sub(written).Round(10*time.Millisecond), r.now.Sub(taken).Round(10*time.Millisecond))
			ftCheck(t, name, r.rec)
		})
	}
}

// TestFrameIndexOnceAFrame is §4.5's "an index is answered once a frame": a frame of two WANTs of
// index 1 and one of index 2, at a SERVE_LIMIT of 2. Index 1 is answered once and counted once, so
// index 2 is answered too.
func TestFrameIndexOnceAFrame(t *testing.T) {
	r := newNodeRig(t, Config{ServeLimit: 2}, func() Queue { return NewQueue(8, nil) }, "B")
	g := rigGroup(1)
	r.n.keep(rigChunk(g, 1))
	r.n.keep(rigChunk(g, 2))
	r.frame("B", Want{Group: g, Bits: bitsOf(1)}, Want{Group: g, Bits: bitsOf(1)}, Want{Group: g, Bits: bitsOf(2)})
	got := r.drain("B", map[GroupID]string{g: "g"})
	if want := []string{"g/1:answer", "g/2:answer"}; !slices.Equal(got, want) {
		t.Errorf("written %v, want %v", got, want)
	}
	if n := r.n.served.Of(g, "B"); n != 2 {
		t.Errorf("served %d, want 2", n)
	}
}

// TestServeCountAcrossSources is GOSSIP_RETRANSMISSION counted per chunk and peer whichever of the
// message cache and the store has the copy: at a limit of 2, two asks answered from the cache, then
// the cache lets the chunk go, and a third ask is refused although the store has it. Another peer's
// count is its own.
func TestServeCountAcrossSources(t *testing.T) {
	r, auth := newFTRigAuth(t, 4)
	r.n.cfg.Retransmissions = 2
	g := rigGroup(1)
	c := rigChunk(g, 0)
	r.n.keep(c)
	id := r.ChunkID(c)
	auth.cached[id] = c
	ask := func() int {
		fr := r.n.Begin(r.now, r.n.ends["B"])
		fr.Asks([]WireAsk{{WireID: id, Cell: Projection{Group: g, Index: 0}}})
		n := len(fr.answers)
		fr.End(HostParts{})
		return n
	}
	var got []string
	for k := range 3 {
		if k == 2 {
			delete(auth.cached, id) // aged out of the cache: the store has it
		}
		got = append(got, fmt.Sprint(ask()))
	}
	if s := strings.Join(got, " "); s != "1 1 0" {
		t.Errorf("answers per ask %s, want 1 1 0", s)
	}
}
