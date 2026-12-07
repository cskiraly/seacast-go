package seacast

import (
	"slices"
	"time"
)

// ConnDirection is which side opened a link's connection.
type ConnDirection uint8

const (
	ConnUnknown  ConnDirection = iota // not known
	ConnInbound                       // the peer opened it
	ConnOutbound                      // this node opened it
)

// OpenRequest names an open the node asked for. It is opaque, and empty while the node opens no
// link itself.
type OpenRequest struct{}

// LinkUp is a link to p coming up: its end, made known to the writer. With the node's relations it
// sends its JOIN (§4.1's send_join), owed until a queue is attached.
func (n *Node[P]) LinkUp(now time.Time, p P, _ ConnDirection, _ *OpenRequest) Link {
	n.now = now
	n.nextEnd++
	e := End{kind: ExchangeLink, number: n.nextEnd, generation: 1}
	n.ends[p], n.endPeer[e] = e, p
	n.links = append(n.links, p)
	n.w.open(e)
	if n.cfg.Relations {
		n.joinLink(p)
		n.armBeat() // the relations are kept at each heartbeat (§4.8)
	}
	if n.ages() {
		n.armBeat() // what the peer says and is sent ages at each heartbeat
	}
	return Link{end: e}
}

// AttachQueue gives end its storage: the writer takes entries for it from q, and what the node owes
// the peer is queued, the answers of its kept probes among it. q serves end alone, and while it is
// attached only the writer puts entries into it: the writer keeps, beside q, which groups' asks q
// may hold. The entries q holds at the attach are the writer's from then on, as Enqueue's are: the
// caller changes none of their items, nor what an item's Ask points to.
func (n *Node[P]) AttachQueue(now time.Time, end End, q Queue) QueueRef {
	n.now = now
	ref := n.w.attach(end, q)
	if p, ok := n.endPeer[end]; ok {
		n.rel.QueueOwedRelations(n.relEnv(), p)
		n.serveKeptOf(p)
		n.serveStandingOf(p)
	}
	return ref
}

// DetachQueue takes q's storage away; what the writer owes the end stays for the next queue.
func (n *Node[P]) DetachQueue(now time.Time, q QueueRef) {
	n.now = now
	n.w.detach(q)
}

// LinkDown is l's link closing (seacast-lite.md §8.1): the peer's state goes through peerGone, its
// relations through Relations.Close, its answer counts, and its end and what the writer keeps for it
// go.
func (n *Node[P]) LinkDown(now time.Time, l Link) {
	n.now = now
	p, ok := n.endPeer[l.end]
	if !ok {
		return
	}
	closed := peerGone(peerState[P]{Holdings: n.peers, Pushes: n.pushed, Offers: &n.offers, Asks: &n.asks,
		LastResorts: &n.lastResorts, Promises: &n.promises, IHave: &n.ihave, Ties: &n.ties}, p)
	for range closed {
		n.count(nrPromiseClosedWithConn)
	}
	n.forgetOneAskPeer(p)
	delete(n.lastOffer, p)
	n.forgetServed(p)
	n.probesClose(p)
	n.claimantClose(p)
	n.standingClose(p)
	n.rel.Close(p)
	delete(n.subs, p)
	for k := range n.queued {
		if k.p == p {
			delete(n.queued, k)
		}
	}
	n.links = slices.DeleteFunc(n.links, func(q P) bool { return q == p })
	delete(n.ends, p)
	delete(n.endPeer, l.end)
	n.w.close(l.end)
}

// Peer is the peer at end, if a link to it is up.
func (n *Node[P]) Peer(end End) (P, bool) {
	p, ok := n.endPeer[end]
	return p, ok
}

// Relation is the node's relation of type t for the colour c of family fam: the peers it pushes
// (push_out) and the peers that push it (push_in), each sorted. Without Config.Relations both are
// empty. A measurement reads it, on the node's goroutine. The lists are the caller's.
func (n *Node[P]) Relation(t TypeID, fam FamilyID, c Colour) (out, in []P) {
	return n.rel.OutPushees(t, fam, c), n.rel.InPushers(t, fam, c)
}

// Asked reports whether the node queued an ask of index i of g to p, on any link to p, whatever its
// write's fate. It is false once g has expired, and always false without Config.KeepAsked or
// Config.ServeLimit, which keep the record.
func (n *Node[P]) Asked(p P, g GroupID, i uint32) bool {
	b := n.askedOf[g][p]
	return b != nil && b.Has(i)
}

// Known makes g known: its group is open from now on (in T_of), so its first chunk opens nothing.
// With Config.StartDelay, it is known_at(g), as seacast-rs stamps it at the group's open.
func (n *Node[P]) Known(now time.Time, g GroupID) {
	n.now = now
	n.noteKnown(g)
	n.open[g] = true
	n.releaseWantGroup(g)
	n.dropWantsBeyond(g)
}
