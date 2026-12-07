package seacast

import (
	"slices"
	"time"
)

// The pacing of the heartbeat's gossip ([c15]: seacast-lite.md §6.4's pace_queue and on_pace_tick,
// and discard_paced). Paced, a heartbeat queues a job for each peer it draws, with the history's
// chunks as they stand, instead of offering them at once. Each tick, every HEARTBEAT / 16 from the
// first job queued, offers the first job still fresh to a peer still connected: one peer a tick,
// even when the job has nothing left to offer. The core keeps the queue and what the heartbeat and
// a tick do with it. The ticker, and when it starts and stops, stay the binding's.

// paceStale says whether a job queued at at is stale at now: queued a heartbeat or more before.
func paceStale(at, now time.Time, heartbeat time.Duration) bool {
	return now.Sub(at) >= heartbeat
}

// paceJob is a job of pace_queue: the peer, the chunks to offer it, and when it was queued.
type paceJob[P comparable] struct {
	Peer P
	IDs  []groupBits
	At   time.Time
}

// paceQueue is pace_queue: the jobs in the order queued. The zero value is ready to use.
type paceQueue[P comparable] struct {
	jobs []paceJob[P]
}

// Push queues the offer of ids to q, queued at at.
func (pq *paceQueue[P]) Push(q P, ids []groupBits, at time.Time) {
	pq.jobs = append(pq.jobs, paceJob[P]{Peer: q, IDs: ids, At: at})
}

// Len is the number of jobs queued.
func (pq *paceQueue[P]) Len() int {
	return len(pq.jobs)
}

// Discard is discard_paced(g): g leaves every job's chunks. A job left with none stays queued, and
// its tick offers nothing. The jobs of one heartbeat share their chunks, so each gets its own copy.
func (pq *paceQueue[P]) Discard(g GroupID) {
	for k, j := range pq.jobs {
		pq.jobs[k].IDs = slices.DeleteFunc(slices.Clone(j.IDs), func(gb groupBits) bool { return gb.Group == g })
	}
}

// Next is on_pace_tick's loop: it takes the first job still fresh and to a peer still connected out
// of the queue, and drops the jobs before it. It says whether there was one.
func (pq *paceQueue[P]) Next(now time.Time, heartbeat time.Duration, connected func(P) bool) (paceJob[P], bool) {
	for len(pq.jobs) > 0 {
		j := pq.jobs[0]
		pq.jobs = pq.jobs[1:]
		if paceStale(j.At, now, heartbeat) || !connected(j.Peer) {
			continue
		}
		return j, true
	}
	return paceJob[P]{}, false
}

// paceEnv is what the paced gossip reads of the node and the client, and how it sends: the
// heartbeat gossip's, and whether a peer is still connected.
type paceEnv[P comparable] interface {
	gossipEnv[P]
	// Connected says whether p is still connected (connected).
	Connected(p P) bool
}

// onPaceTick is on_pace_tick: the first job still fresh and to a peer still connected goes out
// through sendGossip, which leaves out what the peer holds or was pushed by now, and the tick ends,
// even when the offer was empty. It says whether a job went.
func onPaceTick[P comparable](env paceEnv[P], pq *paceQueue[P], peers peerHoldings[P], pushed pushes[P],
	now time.Time, heartbeat time.Duration) bool {
	j, ok := pq.Next(now, heartbeat, env.Connected)
	if ok {
		sendGossip(env, peers, pushed, j.Peer, j.IDs)
	}
	return ok
}

// onPaceTickSkipHeld is onPaceTick where a job whose every chunk the peer holds by the tick is passed
// over within the tick, and the next job goes instead. It says whether a job went.
func onPaceTickSkipHeld[P comparable](env paceEnv[P], pq *paceQueue[P], peers peerHoldings[P], pushed pushes[P],
	now time.Time, heartbeat time.Duration) bool {
	for {
		j, ok := pq.Next(now, heartbeat, env.Connected)
		if !ok {
			return false
		}
		if holdsAll(peers, j.Peer, j.IDs) {
			continue
		}
		sendGossip(env, peers, pushed, j.Peer, j.IDs)
		return true
	}
}

// holdsAll says whether p's holdings name every chunk of ids.
func holdsAll[P comparable](peers peerHoldings[P], p P, ids []groupBits) bool {
	for _, gb := range ids {
		h := peers.Of(p, gb.Group)
		if h == nil {
			return false
		}
		if h.Complete {
			continue
		}
		for _, i := range gb.Bits.Indices() {
			if !h.Bits.Has(i) {
				return false
			}
		}
	}
	return true
}

// paceHeartbeat is on_heartbeat's gossip, paced: as heartbeatGossip, but each peer drawn gets a job
// queued at now with the history's chunks (its own, for a targeted env), for the ticks to offer, and
// the heartbeat itself offers nothing.
func paceHeartbeat[P comparable](env gossipEnv[P], h *gossipHistory, pq *paceQueue[P], now time.Time,
	dLazy int, factor float64, windows int) {
	ids := h.Gossip()
	eligible, of := gossipPeers(env, ids)
	for _, q := range env.Sample(eligible, gossipCount(len(eligible), dLazy, factor)) {
		qi := ids
		if of != nil {
			qi = of[q]
		}
		pq.Push(q, qi, now)
	}
	h.Shift(windows)
}
