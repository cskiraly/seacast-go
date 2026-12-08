package interop

import (
	"maps"
	"slices"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle/eip8529"
	"github.com/cskiraly/seacast-go/wire"
)

// The requests check: at most MAX_REQUESTS_PER_PEER (1) request outstanding per peer and aggregate
// between an ours and a theirs, each way, counted from the messages themselves. A pair of theirs is
// not this test's business, and a pair of ours is the core's. With it, send-once per peer on our
// side: ours writes no chunk to a theirs twice, whatever the link (theirs' REJECTs cover theirs).
//
// Ours asking theirs is counted where the asks are made: our node's trace tells each ask and each
// chunk a peer's message carries, in the order the node handles them. An ask is outstanding until
// its chunk comes from that peer or woofWindow has run since, which is when the core's one ask per
// peer frees it. The trace tells an ask before the writer queues it, so an ask the wire format
// leaves out (a chunk told or sent to that peer) is counted too: the count can only be high.
//
// Theirs asking ours is counted where ours read the requests, and where theirs received the chunks.
// A request of theirs is outstanding until its chunk reached theirs from ours. Theirs' OnMessage
// tells when a chunk came but not which, and a link carries the chunks in the order written, so the
// k-th chunk of an aggregate theirs received from an ours is the k-th one that ours' Written hook
// told of. A request read before the chunk asked earlier reached theirs was sent before it, too:
// it overlaps. The check passes over a request read REQUEST_TIMEOUT less 50 ms or more after an
// earlier one, since theirs may ask again then, and our reading comes after their sending.

// want is a request one of theirs sent one of ours, as ours read it.
type want struct {
	p   peer.ID
	g   seacast.GroupID
	at  time.Time
	idx []uint32
}

// link is a peer and a group, on one of ours.
type link struct {
	p peer.ID
	g seacast.GroupID
}

// recvKey is a peer of ours and an aggregate, on one of theirs.
type recvKey struct {
	p  peer.ID
	id eip8529.AggregateID
}

// requestTimeout is EIP-8529's REQUEST_TIMEOUT, without the time per byte.
const requestTimeout = 500 * time.Millisecond

func groupOf(m wire.Message) seacast.GroupID {
	switch m := m.(type) {
	case wire.Chunk:
		return m.Group
	case wire.Have:
		return m.Group
	case wire.Want:
		return m.Group
	}
	var none seacast.GroupID
	return none
}

// checkRequests reports each request between an ours and a theirs made while another of the same
// aggregate was outstanding at the same peer, outside the pairs relinked.
func (tn *tnet) checkRequests() {
	tn.t.Helper()
	for _, n := range tn.nodes {
		if !n.ours {
			continue
		}
		n.mu.Lock()
		asks, wants, ids := slices.Clone(n.asks), slices.Clone(n.wants), maps.Clone(n.ids)
		written := map[link][]uint32{}
		for k, v := range n.written {
			written[k] = slices.Clone(v)
		}
		n.mu.Unlock()
		me := n.h.ID()

		// Send-once per peer, across links: ours wrote no chunk to a theirs twice.
		for k, sent := range written {
			seen := map[uint32]bool{}
			for _, i := range sent {
				if seen[i] {
					tn.t.Errorf("%v wrote chunk %d of %v to %s twice", n, i, tn.aggregate(ids, k.g), tn.name(k.p))
				}
				seen[i] = true
			}
		}

		// Ours asking theirs.
		type ask struct {
			at  time.Time
			idx uint32
		}
		open, made := map[link][]ask{}, 0
		for _, e := range asks {
			k := link{e.Peer, e.Group}
			switch e.Kind {
			case seacast.TraceArrival:
				open[k] = slices.DeleteFunc(open[k], func(a ask) bool { return a.idx == e.Index })
			case seacast.TraceAsk:
				made++
				open[k] = slices.DeleteFunc(open[k], func(a ask) bool { return e.At.Sub(a.at) >= woofWindow })
				if len(open[k]) > 0 && !tn.relinked(me, e.Peer) {
					tn.t.Errorf("%v asked %s for chunk %d of %v (%s) with chunk %d of it outstanding since %v", n,
						tn.name(e.Peer), e.Index, tn.aggregate(ids, e.Group), e.Why, open[k][0].idx, e.At.Sub(open[k][0].at))
				}
				open[k] = append(open[k], ask{e.At, e.Index})
			}
		}

		// Theirs asking ours.
		byLink := map[link][]want{}
		for _, w := range wants {
			k := link{w.p, w.g}
			byLink[k] = append(byLink[k], w)
		}
		for k, ws := range byLink {
			if tn.relinked(me, k.p) {
				continue
			}
			id, named := ids[k.g]
			th := tn.node(k.p)
			th.mu.Lock()
			recv := slices.Clone(th.recv[recvKey{me, id}])
			th.mu.Unlock()
			sent := written[k]
			if !named || len(recv) > len(sent) {
				tn.t.Errorf("%s asked %v of %v: %d chunks received of %d written, no reading of the requests", tn.name(k.p),
					n, tn.aggregate(ids, k.g), len(recv), len(sent))
				continue
			}
			came := map[uint32]time.Time{}
			for j, at := range recv {
				if _, ok := came[sent[j]]; !ok {
					came[sent[j]] = at
				}
			}
			type asked struct {
				at  time.Time
				idx uint32
			}
			var before []asked
			for _, w := range ws {
				if len(w.idx) > 1 {
					tn.t.Errorf("%s asked %v for chunks %v of %v in one request", tn.name(k.p), n, w.idx, id)
				}
				for _, b := range before {
					at, ok := came[b.idx]
					if (!ok || !at.Before(w.at)) && w.at.Sub(b.at) < requestTimeout-50*time.Millisecond {
						tn.t.Errorf("%s asked %v for chunks %v of %v with chunk %d asked %v before and not yet received",
							tn.name(k.p), n, w.idx, id, b.idx, w.at.Sub(b.at))
					}
				}
				for _, i := range w.idx {
					before = append(before, asked{w.at, i})
				}
			}
		}
		tn.t.Logf("%v asked theirs %d times, and read %d requests of theirs", n, made, len(wants))
	}
}

// node is the node of peer p.
func (tn *tnet) node(p peer.ID) *tnode {
	for _, n := range tn.nodes {
		if n.h.ID() == p {
			return n
		}
	}
	tn.t.Fatalf("no node of %s", p)
	return nil
}

// aggregate names g by its aggregate where ids has it.
func (tn *tnet) aggregate(ids map[seacast.GroupID]eip8529.AggregateID, g seacast.GroupID) any {
	if id, ok := ids[g]; ok {
		return id
	}
	return g
}
