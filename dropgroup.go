package seacast

// drop_group (seacast-lite.md §4.6): a group whose level 2 or level 3 failed leaves the node's
// traffic. The machine marks it INVALID, stops its pull and closes its promises (Machine.Decoded);
// the rest is DropGroup's, which the binding's Env.DropGroup calls.

// DropGroupEnv is what drop_group asks of the binding.
type DropGroupEnv interface {
	// DiscardQueued removes g's chunks, IHAVEs and IWANTs from every queue, and what is owed of g;
	// the HAVEs stay (discard_queued).
	DiscardQueued(g GroupID)
}

// DropGroup is drop_group(g)'s traffic: g's queued traffic goes, then g leaves the heartbeat's
// gossip history (remove_group) and every paced job (discard_paced), so that no announcement of it
// follows.
func DropGroup[P comparable](env DropGroupEnv, history *GossipHistory, pace *PaceQueue[P], g GroupID) {
	env.DiscardQueued(g)
	history.RemoveGroup(g)
	pace.Discard(g)
}
