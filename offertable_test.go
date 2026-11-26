package seacast

import (
	"fmt"
	"slices"
	"testing"
)

// TestOffersAdd: every offer is kept in its peer's bitmap; a chunk's ordered list takes its first
// MaxAnnouncers announcers, in announcement order, once each (p00 offers A0 three times); and an
// announcer joins at most MaxListed lists. Chunk A0's arrival takes its list and every offer of it,
// and q's offer of A3 dropped makes room for q in another list.
func TestOffersAdd(t *testing.T) {
	var o Offers[string]
	var first []string
	o.Add("p00", tieA, 0)
	for k := range MaxAnnouncers + 1 {
		p := fmt.Sprintf("p%02d", k)
		o.Add(p, tieA, 0)
		if k < MaxAnnouncers {
			first = append(first, p)
		}
	}
	o.Add("p00", tieA, 0)
	if got := o.List(tieA, 0); !slices.Equal(got, first) {
		t.Fatalf("A0's list %q, want %q", got, first)
	}
	if !o.Offered("p16", tieA, 0) {
		t.Fatal("p16's offer of A0, beyond the list, not kept")
	}
	for i := range uint32(MaxListed + 1) {
		o.Add("q", tieA, i+1)
	}
	if got := o.List(tieA, MaxListed+1); len(got) != 0 || !o.Offered("q", tieA, MaxListed+1) {
		t.Fatalf("q's %dth list: A%d's list %q, offered %v; want none, true", MaxListed+1, MaxListed+1, got,
			o.Offered("q", tieA, MaxListed+1))
	}
	if got := o.List(tieA, MaxListed); !slices.Equal(got, []string{"q"}) {
		t.Fatalf("q's %dth list: A%d's list %q, want [q]", MaxListed, MaxListed, got)
	}
	o.Close(tieA, 0)
	for k := range MaxAnnouncers + 1 {
		if p := fmt.Sprintf("p%02d", k); o.Offered(p, tieA, 0) {
			t.Fatalf("%s's offer of A0 kept after its arrival", p)
		}
	}
	if len(o.List(tieA, 0)) != 0 || len(o.listed) != 1 {
		t.Fatalf("after A0's arrival: its list %q, announcers listed %v; want none, q alone", o.List(tieA, 0), o.listed)
	}
	o.Drop("q", tieA, 3)
	o.Add("q", tieB, 0)
	if got := o.List(tieB, 0); !slices.Equal(got, []string{"q"}) || o.Offered("q", tieA, 3) {
		t.Fatalf("after q's A3 dropped: B0's list %q, q's offer of A3 %v; want [q], false", got, o.Offered("q", tieA, 3))
	}
	// An index no group can have is not kept, in the bitmap or a list; the last one a group can have is.
	o.Add("r", tieB, MaxPlainChunks)
	o.Add("r", tieB, MaxPlainChunks-1)
	if o.Offered("r", tieB, MaxPlainChunks) || len(o.List(tieB, MaxPlainChunks)) != 0 ||
		!slices.Equal(o.List(tieB, MaxPlainChunks-1), []string{"r"}) || o.listed["r"] != 1 {
		t.Fatalf("r's offers of B%d and B%d: lists %q and %q, r listed %d; want none, [r], 1", MaxPlainChunks,
			MaxPlainChunks-1, o.List(tieB, MaxPlainChunks), o.List(tieB, MaxPlainChunks-1), o.listed["r"])
	}
}

// fullListed puts p in MaxListed ordered lists, of B's chunks.
func fullListed(o *Offers[string], p string) {
	for i := range uint32(MaxListed) {
		o.Add(p, tieB, i)
	}
}

// TestOffersAnnouncers: A1's list, then the other peers given that offered it, by rank, larger
// first, then the larger peer: c and a are listed; y and z, each in MaxListed lists already,
// offered it unlisted; w did not offer it.
func TestOffersAnnouncers(t *testing.T) {
	var o Offers[string]
	fullListed(&o, "y")
	fullListed(&o, "z")
	fullListed(&o, "x")
	o.Add("c", tieA, 1)
	o.Add("a", tieA, 1)
	o.Add("y", tieA, 1)
	o.Add("x", tieA, 1)
	o.Add("z", tieA, 1)
	rank := map[string]uint64{"y": 1, "z": 2, "x": 1}
	r := func(p string) uint64 { return rank[p] }
	for _, c := range []struct{ peers, want []string }{
		{[]string{"a", "c", "w", "x", "y", "z"}, []string{"c", "a", "z", "y", "x"}},
		{[]string{"x", "w"}, []string{"c", "a", "x"}},
		{nil, []string{"c", "a"}},
	} {
		if got := o.Announcers(tieA, 1, c.peers, r); !slices.Equal(got, c.want) {
			t.Errorf("peers %q: announcers %q, want %q", c.peers, got, c.want)
		}
	}
}

// TestOffersLedger: A's ledger is the union of the offers of the peers given, without what is
// held, in index order: p offered A7 and A1, q A3, A1 and A9, r (not given) A5; A3 is held.
func TestOffersLedger(t *testing.T) {
	var o Offers[string]
	o.Add("p", tieA, 7)
	o.Add("q", tieA, 3)
	o.Add("p", tieA, 1)
	o.Add("q", tieA, 1)
	o.Add("q", tieA, 9)
	o.Add("r", tieA, 5)
	o.Add("p", tieB, 2)
	held := func(i uint32) bool { return i == 3 }
	if got := o.Ledger(tieA, []string{"p", "q"}, held); !slices.Equal(got, []uint32{1, 7, 9}) {
		t.Fatalf("A's ledger %v, want [1 7 9]", got)
	}
	if got := o.Ledger(tieB, []string{"q"}, held); len(got) != 0 {
		t.Fatalf("B's ledger of q %v, want none", got)
	}
}

// TestOffersDrop: p's offer of A1 dropped leaves q's, and p's of A2; q's dropped too, A1 has no
// list; p's connection closing takes the rest, and the table is empty.
func TestOffersDrop(t *testing.T) {
	var o Offers[string]
	o.Add("p", tieA, 1)
	o.Add("q", tieA, 1)
	o.Add("p", tieA, 2)
	o.Drop("p", tieA, 1)
	if got := o.List(tieA, 1); !slices.Equal(got, []string{"q"}) || o.Offered("p", tieA, 1) || !o.Offered("p", tieA, 2) {
		t.Fatalf("p's A1 dropped: A1's list %q, p's A1 %v, p's A2 %v; want [q], false, true", got,
			o.Offered("p", tieA, 1), o.Offered("p", tieA, 2))
	}
	o.Drop("q", tieA, 1)
	if _, ok := o.lists[chunkKey{tieA, 1}]; ok || o.Empty() || o.listed["q"] != 0 {
		t.Fatalf("q's A1 dropped: A1's list kept %v, empty %v, q listed %d; want false, false, 0", ok, o.Empty(),
			o.listed["q"])
	}
	o.Forget("p")
	if !o.Empty() || len(o.listed) != 0 {
		t.Fatalf("p gone: empty %v, listed %v; want true, none", o.Empty(), o.listed)
	}
}

// TestOffersIndicesAndForgetGroup: a peer's indices of a group, in index order; a group's expiry
// drops every offer of it and its lists, and their places in the announcers' counts, and nothing of
// another group.
func TestOffersIndicesAndForgetGroup(t *testing.T) {
	var o Offers[string]
	o.Add("p", tieA, 3)
	o.Add("p", tieA, 1)
	o.Add("q", tieA, 1)
	o.Add("p", tieB, 0)
	if got := o.Indices("p", tieA); !slices.Equal(got, []uint32{1, 3}) {
		t.Fatalf("p's indices of A %v; want [1 3]", got)
	}
	if got := o.Indices("q", tieB); got != nil {
		t.Fatalf("q's indices of B %v; want none", got)
	}
	o.ForgetGroup(tieA)
	if o.Offered("p", tieA, 1) || o.Offered("q", tieA, 1) || o.List(tieA, 1) != nil || !o.Offered("p", tieB, 0) ||
		!slices.Equal(o.List(tieB, 0), []string{"p"}) || o.listed["p"] != 1 || o.listed["q"] != 0 {
		t.Fatalf("A expired: p's A1 %v, q's A1 %v, A1's list %v, p's B0 %v, B0's list %v, listed %v; want false, "+
			"false, none, true, [p], p in 1", o.Offered("p", tieA, 1), o.Offered("q", tieA, 1), o.List(tieA, 1),
			o.Offered("p", tieB, 0), o.List(tieB, 0), o.listed)
	}
	if _, in := o.offered["q"]; in {
		t.Fatalf("q's emptied table kept")
	}
}
