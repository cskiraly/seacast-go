package seacast

import (
	"math/bits"
	"slices"
	"time"
)

// holderCount is one group's holders by index, and their sum, which says when the group's entry can
// go. An index's count is at most the writer's ends, fewer than 2^31; the sum of a group's counts
// can pass that, and is 64 bits wide on every platform.
type holderCount struct {
	n     []int32
	total int64
}

// grow makes room for indices below n.
func (hc *holderCount) grow(n int) {
	if n > len(hc.n) {
		hc.n = append(hc.n, make([]int32, n-len(hc.n))...)
	}
}

// addHolders counts the indices that enc newly sets in a peer's bitmap had: enc's set indices that
// had are not. Under w.mu, before the bitmap takes enc.
func (w *Writer) addHolders(g GroupID, had Bits, enc []byte) {
	if w.cfg.pickOrder() != PickRarest {
		return
	}
	top := -1 // the highest index enc newly sets
	for i := len(enc) - 1; i >= 0 && top < 0; i-- {
		x := enc[i]
		if i < len(had) {
			x &^= had[i]
		}
		if x != 0 {
			top = i*8 + 7 - bits.LeadingZeros8(x)
		}
	}
	if top < 0 {
		return
	}
	hc := w.holders[g]
	hc.grow(top + 1)
	for i, x := range enc {
		if i < len(had) {
			x &^= had[i]
		}
		for x != 0 {
			hc.n[i*8+bits.TrailingZeros8(x)]++
			hc.total++
			x &= x - 1
		}
	}
	w.holders[g] = hc
}

// dropHolders uncounts every index a peer's bitmap of g holds, as the bitmap goes, and lets the
// counts past the highest index still held go. Under w.mu.
func (w *Writer) dropHolders(g GroupID, had Bits) {
	hc, ok := w.holders[g]
	if !ok {
		return
	}
	for i, x := range had {
		for x != 0 {
			hc.n[i*8+bits.TrailingZeros8(x)]--
			hc.total--
			x &= x - 1
		}
	}
	if hc.total == 0 {
		delete(w.holders, g)
		return
	}
	for hc.n[len(hc.n)-1] == 0 { // total > 0: some count is not 0
		hc.n = hc.n[:len(hc.n)-1]
	}
	if cap(hc.n) > 64 && len(hc.n) <= cap(hc.n)/4 {
		hc.n = slices.Clone(hc.n)
	}
	w.holders[g] = hc
}

// holdersOf is how many peers' records hold index i of g. Under w.mu.
func (w *Writer) holdersOf(g GroupID, i uint32) int {
	if hc := w.holders[g]; uint64(i) < uint64(len(hc.n)) {
		return int(hc.n[i])
	}
	return 0
}

// groupSet is indices by group, each group's bitmap held by value.
type groupSet map[GroupID]Bits

func (m groupSet) set(g GroupID, i uint32) {
	b := m[g]
	b.Set(i)
	m[g] = b
}

func (m groupSet) clear(g GroupID, i uint32) {
	if b, ok := m[g]; ok {
		b.Clear(i)
		m[g] = b
	}
}

// or folds enc into g's bitmap and returns the indices newly set, appended to dst.
func (m groupSet) or(g GroupID, enc []byte, dst []uint32) []uint32 {
	b := m[g]
	dst = b.OrInto(enc, dst)
	m[g] = b
	return dst
}

func (m groupSet) has(g GroupID, i uint32) bool { return m[g].Has(i) }

// union folds enc into g's bitmap.
func (m groupSet) union(g GroupID, enc []byte) {
	b := m[g]
	if len(b) < len(enc) {
		b = append(b, make([]byte, len(enc)-len(b))...)
	}
	for i, x := range enc {
		b[i] |= x
	}
	m[g] = b
}

// notePeerHas records that the peer at end holds bits of g, a holding on_holding accepted, and
// releases the room of every index's flight: a bit the peer held already too, for a copy written
// to it since (seacast.md §4.3's on_holding, window_release). The node's goroutine calls it.
func (w *Writer) notePeerHas(end End, g GroupID, bits Bits) {
	w.mu.Lock()
	m := w.peerHas[end]
	if m == nil {
		w.mu.Unlock()
		return
	}
	w.addHolders(g, m[g], bits.Bytes())
	m.union(g, bits.Bytes())
	idx := bits.AppendIndices(w.newly[:0])
	w.newly = idx[:0]
	we := w.ends[end]
	w.mu.Unlock()
	if we == nil || len(idx) == 0 {
		return
	}
	we.mu.Lock()
	ref, attached := we.ref, we.q != nil
	we.mu.Unlock()
	if attached {
		w.room.Release(ref, g, idx, w.now())
	}
}

// notePeerClaims records that the peer at end claims the whole of g, a group of n indices, for the
// cancel (Config.CancelClaimed): every index counts as held by it. The room is not released. The
// node's goroutine calls it.
func (w *Writer) notePeerClaims(end End, g GroupID, n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	m := w.peerHas[end]
	if m == nil {
		return
	}
	n = min(n, MaxHaveBytes*8) // Set ignores an index past the bound
	if n <= 0 {
		return
	}
	if w.cfg.pickOrder() != PickRarest { // the counts serve PickRarest alone
		for i := range n {
			m.set(g, uint32(i))
		}
		return
	}
	hc := w.holders[g]
	hc.grow(n)
	for i := range n {
		if !m.has(g, uint32(i)) {
			hc.n[i]++
			hc.total++
			m.set(g, uint32(i))
		}
	}
	if hc.total > 0 {
		w.holders[g] = hc
	}
}

// forgetPeerHas drops the writer's record of the peer at end's holding of g, and the room's copy of
// it, when the node's record of it ages out. The node's goroutine calls it.
func (w *Writer) forgetPeerHas(end End, g GroupID) {
	w.mu.Lock()
	if m := w.peerHas[end]; m != nil {
		w.dropHolders(g, m[g])
		delete(m, g)
	}
	we := w.ends[end]
	w.mu.Unlock()
	fr, ok := w.room.(ForgettingRoom)
	if we == nil || !ok {
		return
	}
	we.mu.Lock()
	ref, attached := we.ref, we.q != nil
	we.mu.Unlock()
	if attached {
		fr.Forget(ref, g)
	}
}

// forgetGroup drops each end's record of g at g's expiry (seacast-lite.md §8.1): the peer's holding
// of g, with the room's copy of it, and what the end was sent and offered of g. The node's goroutine
// calls it.
func (w *Writer) forgetGroup(g GroupID) {
	w.mu.Lock()
	for _, m := range w.peerHas {
		delete(m, g)
	}
	delete(w.holders, g)
	w.mu.Unlock()
	fr, forgetting := w.room.(ForgettingRoom)
	for _, we := range w.endList() {
		we.mu.Lock()
		delete(we.sentTo, g)
		delete(we.offeredTo, g)
		pruneAsked(we, g)
		prunePushQ(we)
		ref, attached := we.ref, we.q != nil
		we.mu.Unlock()
		if forgetting && attached {
			fr.Forget(ref, g)
		}
	}
}

// markProbed records that g has a probe mark at some end.
func (w *Writer) markProbed(g GroupID) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.probed == nil {
		w.probed = map[GroupID]bool{}
	}
	w.probed[g] = true
}

// settleProbe records that our probe of index i of g to end's peer is settled: a write takes it out.
func (w *Writer) settleProbe(end End, g GroupID, i uint32) {
	w.markProbed(g)
	if we := w.endOfEnd(end); we != nil {
		we.mu.Lock()
		if we.settled == nil {
			we.settled = groupSet{}
		}
		we.settled.set(g, i)
		we.mu.Unlock()
	}
}

// probeWaits records whether our probe of index i of g to end's peer still waits for its answer or
// verdict: while it does, its ask is written though the node holds the chunk.
func (w *Writer) probeWaits(end End, g GroupID, i uint32, on bool) {
	if on {
		w.markProbed(g)
	}
	if we := w.endOfEnd(end); we != nil {
		we.mu.Lock()
		if on {
			if we.waits == nil {
				we.waits = groupSet{}
			}
			we.waits.set(g, i)
		} else {
			we.waits.clear(g, i)
		}
		we.mu.Unlock()
	}
}

// forgetProbes drops g's probe marks at every end, at its expiry (seacast.md §3: the probe's tables
// go with the group). A group that never had one costs no look at the ends.
func (w *Writer) forgetProbes(g GroupID) {
	w.mu.Lock()
	had := w.probed[g]
	delete(w.probed, g)
	w.mu.Unlock()
	if !had {
		return
	}
	for _, we := range w.endList() {
		we.mu.Lock()
		delete(we.waits, g)
		delete(we.settled, g)
		delete(we.exempt, g)
		for k := range we.written {
			if k.g == g {
				delete(we.written, k)
			}
		}
		we.mu.Unlock()
	}
}

// probeWrittenAt is when our probe of index i of g to end's peer was written, if a write of it ended
// with the probe unsettled.
func (w *Writer) probeWrittenAt(end End, g GroupID, i uint32) (time.Time, bool) {
	we := w.endOfEnd(end)
	if we == nil {
		return time.Time{}, false
	}
	we.mu.Lock()
	defer we.mu.Unlock()
	at, ok := we.written[chunkKey{g, i}]
	return at, ok
}

// exemptAnswer records that our answer of index i of g to end's peer answers its probe: the answer
// passes the cancel of a chunk the peer holds, once, and the pop of a solicited copy spends it. g is
// the answer's own group, which can have expired while the group asked is live (a cell's twin): its
// marks went at its expiry (forgetProbes), and none is made again.
func (w *Writer) exemptAnswer(end End, g GroupID, i uint32) {
	if !w.live(g) {
		return
	}
	w.markProbed(g)
	if we := w.endOfEnd(end); we != nil {
		we.mu.Lock()
		if we.exempt == nil {
			we.exempt = groupSet{}
		}
		we.exempt.set(g, i)
		we.mu.Unlock()
	}
}

func (w *Writer) endOfEnd(end End) *writerEnd {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.ends[end]
}

// noteHeld records that the node holds index i of g: a queued ask for it is dropped at dispatch.
func (w *Writer) noteHeld(g GroupID, i uint32) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.mine.set(g, i)
}

// noteExpired records that g expired: nothing of it is owed or asked from now on.
func (w *Writer) noteExpired(g GroupID) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.expired[g] = true
	delete(w.mine, g)
}

// forgetExpired drops g's expiry, which the window has passed: the node keeps g out.
func (w *Writer) forgetExpired(g GroupID) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.expired, g)
}

// pruneAsked is g's expiry at we.asked: g goes when the queue holds no ask of g that stop-pull
// drops, since no drop of g's asks may come to take it out, and stays while the queue holds one.
// Groups left there by asks that a pop took out are cleared by making the set again from the queue,
// in a map of its own so that the old one's room goes too, once it holds more than askedRebuild
// groups and twice what it held when last made. Under we's lock.
func pruneAsked(we *writerEnd, g GroupID) {
	if len(we.asked) > max(askedRebuild, 2*we.askedKept) {
		we.asked = make(map[GroupID]struct{}, 4)
		startAsked(we)
		return
	}
	if _, ok := we.asked[g]; ok && !holdsStopAsk(we.q, g) {
		delete(we.asked, g)
	}
}

func (w *Writer) live(g GroupID) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return !w.expired[g]
}

// OfferedTo is what the node has written to end as offers of g (seacast.md §4.5's offered_to).
func (w *Writer) OfferedTo(end End, g GroupID) Bits {
	w.mu.Lock()
	we := w.ends[end]
	w.mu.Unlock()
	if we == nil {
		return nil
	}
	we.mu.Lock()
	defer we.mu.Unlock()
	if b := we.offeredTo[g]; len(b) > 0 {
		return append(Bits(nil), b...)
	}
	return nil
}

// Joined says whether our JOIN for t has been admitted to end's queue (seacast.md §4.1's joined, our
// side).
func (w *Writer) Joined(end End, t TypeID) bool {
	w.mu.Lock()
	we := w.ends[end]
	w.mu.Unlock()
	if we == nil {
		return false
	}
	we.mu.Lock()
	defer we.mu.Unlock()
	return we.joined[t]
}
