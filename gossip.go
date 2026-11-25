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

// SendGossip is send_gossip(q, ids): each group of ids the heartbeat offers goes to q as an offer,
// less what q holds or was pushed and outside its interest (OfferBits). An empty offer is not sent.
func SendGossip[P comparable](env GossipEnv[P], peers PeerHoldings[P], pushed Pushes[P], q P, ids []GroupBits) {
	for _, gb := range ids {
		if !env.Gossiped(gb.Group) {
			continue
		}
		if b := OfferBits(peers, pushed, q, gb.Group, gb.Bits, env.Interest(q, gb.Group)); b.Count() > 0 {
			env.Announce(q, gb.Group, b)
		}
	}
}

// HeartbeatGossip is on_heartbeat's gossip, unpaced: the history's chunks go to GossipCount of the
// eligible peers, drawn, and the history moves on to the next heartbeat, keeping windows of them.
func HeartbeatGossip[P comparable](env GossipEnv[P], h *GossipHistory, peers PeerHoldings[P], pushed Pushes[P],
	dLazy int, factor float64, windows int) {
	ids := h.Gossip()
	eligible := env.Eligible()
	for _, q := range env.Sample(eligible, GossipCount(len(eligible), dLazy, factor)) {
		SendGossip(env, peers, pushed, q, ids)
	}
	h.Shift(windows)
}
