package seacast

// The heartbeat's gossip (seacast-lite.md §6.4's on_heartbeat after its first lines, and
// send_gossip; seacast.md §4.8 carries them for every object type). The node keeps the chunks it
// forwarded or published in the last few heartbeats (gossip_history), and at each heartbeat offers
// them, less what each peer holds or was pushed, to a sample of the peers outside its relations.
// The core keeps the history, the sample's size and the offers. The heartbeat's timer, which peers
// are eligible, the draw, the send and the pacing ([c15]) stay the binding's.

// GossipCount is the sample's size: min(eligible, max(dLazy, floor(factor·eligible))) (D_LAZY,
// GOSSIP_FACTOR).
func GossipCount(eligible, dLazy int, factor float64) int {
	return min(eligible, max(dLazy, int(factor*float64(eligible))))
}

// GroupBits is a group and indices of it.
type GroupBits struct {
	Group GroupID
	Bits  Bits
}

// GossipHistory is gossip_history: the chunks put in each of the last heartbeats, the current one
// first. The zero value is ready to use.
type GossipHistory struct {
	windows [][]chunkKey
}

// Put records chunk i of g in the current heartbeat's window.
func (h *GossipHistory) Put(g GroupID, i uint32) {
	if len(h.windows) == 0 {
		h.windows = [][]chunkKey{nil}
	}
	h.windows[0] = append(h.windows[0], chunkKey{g, i})
}

// RemoveGroup is remove_group: g's chunks leave every window, so no heartbeat offers them.
func (h *GossipHistory) RemoveGroup(g GroupID) {
	for w, keys := range h.windows {
		kept := keys[:0]
		for _, k := range keys {
			if k.g != g {
				kept = append(kept, k)
			}
		}
		h.windows[w] = kept
	}
}

// Gossip is group_bits(gossip_ids()): the chunks of every window kept, by group, the groups in the
// order their first chunk was put, the current window first, as stock gossipsub lists its ids.
func (h *GossipHistory) Gossip() []GroupBits {
	var out []GroupBits
	at := map[GroupID]int{}
	for _, keys := range h.windows {
		for _, k := range keys {
			j, seen := at[k.g]
			if !seen {
				j = len(out)
				at[k.g] = j
				out = append(out, GroupBits{Group: k.g})
			}
			out[j].Bits.Set(k.i)
		}
	}
	return out
}

// Shift starts a new heartbeat's window and keeps at most windows of them (the gossip's: stock
// gossipsub's 3).
func (h *GossipHistory) Shift(windows int) {
	h.windows = append([][]chunkKey{nil}, h.windows...)
	if len(h.windows) > windows {
		h.windows = h.windows[:windows]
	}
}

// Empty says whether no window holds a chunk.
func (h *GossipHistory) Empty() bool {
	for _, keys := range h.windows {
		if len(keys) > 0 {
			return false
		}
	}
	return true
}

// GossipEnv is what the heartbeat's gossip reads of the node and the client, and how it sends.
type GossipEnv[P comparable] interface {
	// Eligible is the peers the gossip may go to: joined, outside the node's relations, and admitted
	// by the client's score (gossip_eligible).
	Eligible() []P
	// Sample is sample_without_replacement: n of ps, drawn.
	Sample(ps []P, n int) []P
	// Gossiped says whether the heartbeat offers g, a group of a type whose ANNOUNCE_EXTRA is SAMPLE.
	Gossiped(g GroupID) bool
	// Interest is p's interest in g (interest_of_peer; nil: all).
	Interest(p P, g GroupID) *Bits
	// Announce sends p the offer of b in g (announce's send, owed if the queue refuses it).
	Announce(p P, g GroupID, b Bits)
}

// gossipTargets is a GossipEnv that, when targeted, offers a peer only the groups GossipTo names
// for it: on gossipsub's wires, the groups of the topics the peer is eligible on.
type gossipTargets[P comparable] interface {
	targeted() bool
	GossipTo(p P, g GroupID) bool
}

// gossipBatch is a GossipEnv that, when batched, sends a job's offers to one peer together
// (AnnounceAll), as gossipsub sends a peer's IHAVEs in one RPC.
type gossipBatch[P comparable] interface {
	batched() bool
	AnnounceAll(p P, offers []Have)
}

// SendGossip is send_gossip(q, ids): each group of ids the heartbeat offers goes to q as an offer,
// less what q holds or was pushed and outside its interest (OfferBits). An empty offer is not sent.
// A batched env takes two or more offers together.
func SendGossip[P comparable](env GossipEnv[P], peers PeerHoldings[P], pushed Pushes[P], q P, ids []GroupBits) {
	var batch []Have
	be, ok := env.(gossipBatch[P])
	batched := ok && be.batched()
	for _, gb := range ids {
		if !env.Gossiped(gb.Group) {
			continue
		}
		if b := OfferBits(peers, pushed, q, gb.Group, gb.Bits, env.Interest(q, gb.Group)); b.Count() > 0 {
			if batched {
				batch = append(batch, Have{Group: gb.Group, Bits: b, Offer: true})
				continue
			}
			env.Announce(q, gb.Group, b)
		}
	}
	switch len(batch) {
	case 0:
	case 1:
		env.Announce(q, batch[0].Group, batch[0].Bits)
	default:
		be.AnnounceAll(q, batch)
	}
}

// gossipPeers is gossip_eligible over the history's ids: the eligible peers, and for a targeted env
// each one's groups (GossipTo), where a peer that may be offered none of them is not eligible.
// Without targets every eligible peer takes every group, and of is nil.
func gossipPeers[P comparable](env GossipEnv[P], ids []GroupBits) (eligible []P, of map[P][]GroupBits) {
	eligible = env.Eligible()
	t, ok := env.(gossipTargets[P])
	if !ok || !t.targeted() {
		return eligible, nil
	}
	of = map[P][]GroupBits{}
	kept := eligible[:0:0]
	for _, p := range eligible {
		var mine []GroupBits
		for _, gb := range ids {
			if t.GossipTo(p, gb.Group) {
				mine = append(mine, gb)
			}
		}
		if len(mine) > 0 {
			kept = append(kept, p)
			of[p] = mine
		}
	}
	return kept, of
}

// HeartbeatGossip is on_heartbeat's gossip, unpaced: the history's chunks go to GossipCount of the
// eligible peers, drawn, and the history moves on to the next heartbeat, keeping windows of them.
func HeartbeatGossip[P comparable](env GossipEnv[P], h *GossipHistory, peers PeerHoldings[P], pushed Pushes[P],
	dLazy int, factor float64, windows int) {
	ids := h.Gossip()
	eligible, of := gossipPeers(env, ids)
	for _, q := range env.Sample(eligible, GossipCount(len(eligible), dLazy, factor)) {
		qi := ids
		if of != nil {
			qi = of[q]
		}
		SendGossip(env, peers, pushed, q, qi)
	}
	h.Shift(windows)
}
