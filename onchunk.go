package seacast

import "slices"

// A chunk arrives (seacast.md §4.2's on_chunk, on_validated and fill). The core decides what an
// arrival does, in the spec's order but for one step: the group machine's check_completion runs in
// fill, before the holding goes, so that one holding carries the claims, as the machine's
// CheckCompletion expects. What it doesn't hold yet stays the binding's: the seen cache and the
// ids stored, the gate's deferred copies and the ties, level 1, the store, the promises and the
// probes, the standing asks, the node's claims, the group machine, the suppression scope, the sends
// and the forward's pushes and offers.

// Verdict is level 1's answer for a chunk (T.verify).
type Verdict uint8

const (
	// VerdictAccept: the chunk passed level 1.
	VerdictAccept Verdict = iota
	// VerdictReject: it failed, and the failure is the sender's.
	VerdictReject
	// VerdictDefer: its gate is closed; it waits in the bounded per-peer store.
	VerdictDefer
	// VerdictIgnore: it goes without a fault for its sender, and it is neither stored, forwarded nor
	// claimed. It counts as its sender's answer: the sender's promise of the chunk closes without a
	// charge. Its id stays unseen, so that a later copy is checked again: the host's reason to ignore
	// may pass. It is the host's verdict, for a chunk its own checks drop; level 1 has none.
	VerdictIgnore
)

// Projection is one group and index a chunk fills (T.project(f), R4): the payload's chunk has
// one, a cell one in its column and one in its row.
type Projection struct {
	Group GroupID
	Index uint32
}

// chunkEnv is what on_chunk reads of the node and asks of it.
type chunkEnv[P comparable] interface {
	// Seen says whether mid is in the seen cache: accepted or rejected before.
	Seen(mid string) bool
	// Pending says whether a copy under mid waits for its gate (pending_ids).
	Pending(mid string) bool
	// Accepted says whether a chunk was stored under mid.
	Accepted(mid string) bool
	// Tie ties p to the root c names, for c's group and index: another copy of one that waits.
	Tie(p P, c Chunk)
	// Project is every group and index c fills.
	Project(c Chunk) []Projection
	// ProbeAnswer is probe_answer: p's copy of chunk i of g answers p's probe, if one waits (R5).
	ProbeAnswer(g GroupID, i uint32, p P)
	// Expired says whether g is past its active lifetime.
	Expired(g GroupID) bool
	// Live says whether c's slot is in the node's live window (seacast-lite.md §8.1). It reads c's
	// group only: a projection's group is asked as a chunk with that group (liveProjections).
	Live(c Chunk) bool
	// Verify is level 1, T.verify(c, T.header_of(c)).
	Verify(c Chunk) Verdict
	// Defer keeps c, from p, while its gate is closed (defer: the bounded per-peer store).
	Defer(p P, c Chunk)
	// MarkSeen puts mid in the seen cache: it is never validated again.
	MarkSeen(mid string)
	// Fault hands a fault against p to the node's score.
	Fault(p P, f Fault)
	// Opened says whether g is open (in T_of). Open opens it at its first valid chunk, c:
	// release_wanted_groups, open_group, drop_wants_beyond and drop_beyond.
	Opened(g GroupID) bool
	Open(g GroupID, c Chunk)
	// Invalid says whether g was dropped (its state is INVALID).
	Invalid(g GroupID) bool
	// Received and Rebuilt say whether the node holds chunk i of g from the network, or from its
	// own decode.
	Received(g GroupID, i uint32) bool
	Rebuilt(g GroupID, i uint32) bool
	// Store keeps c as chunk i of g, records its id as stored, and sets the chunk received (net) or
	// rebuilt.
	Store(g GroupID, i uint32, c Chunk, net bool)
	// ClosePromises is close_promises for chunk i of g, which arrived from anyone; a probe's own
	// promise stays open (probe_promise).
	ClosePromises(g GroupID, i uint32)
	// ServeStanding answers the WANTs that waited for chunk i of g (serve_standing), and
	// ServeWaitingProbe a probe that reached the node while it decoded.
	ServeStanding(g GroupID, i uint32)
	ServeWaitingProbe(g GroupID, i uint32)
	// Claim sets chunk i of g in the node's claims (mine), and says whether it was not there yet.
	Claim(g GroupID, i uint32) bool
	// CheckCompletion is check_completion(g).
	CheckCompletion(g GroupID)
	// Scope is suppression_scope(g): whoever may push g's family to the node.
	Scope(g GroupID) []P
	// SendHave sends the node's holding of g to each of to (send_have). claim says it names a
	// chunk newly claimed; otherwise it acknowledges a copy.
	SendHave(to []P, g GroupID, claim bool)
	// Duty is the node's duty on g (duty_for).
	Duty(g GroupID) Duty
	// Forward is forward(c, p, acting) (§4.4): c, from p, on the axes acting names.
	Forward(p P, c Chunk, acting []Projection)
}

// seenIn is a chunkEnv that keeps its record of an id with the group of its chunk, which the
// record's lifetime follows; onValidated marks an id there in place of MarkSeen.
type seenIn interface {
	markSeenIn(g GroupID, mid string)
}

// ignoredBy is a chunkEnv that takes p's copy c, under id mid, which level 1 ignored
// (VerdictIgnore), as p's answer: it counts the copy, and p's promise of the chunk closes without a
// charge.
type ignoredBy[P comparable] interface {
	ignored(p P, c Chunk, mid string)
}

// rejectIn is a chunkEnv that records a rejected id as such, beside its record of it as seen.
type rejectIn interface {
	markRejectedIn(g GroupID, mid string)
}

// everyID is a chunkEnv that forwards a copy accepted under a new id also where its chunk was held
// before: onValidated then acts on every axis the copy projects into, not only the new ones.
type everyID interface {
	forwardEveryID() bool
}

// validateStarter is a chunkEnv that may run level 1 off its goroutine: startValidate takes c, under
// mid, from p, and true says it did, so that onChunk goes no further. keepCopy is told of p's copy c
// of an id seen or under validation, neither stored nor waiting: a copy whose id is under validation
// may be p's answer to a probe (seacast.md §4.6's probe_answer, once the first copy is accepted).
type validateStarter[P comparable] interface {
	startValidate(p P, c Chunk, mid string) bool
	keepCopy(p P, c Chunk, mid string)
}

// onChunk is on_chunk: c, under id mid, from p. A copy of an id seen or waiting goes no further:
// where a chunk was stored under the id, it answers p's probe and is acknowledged; where a copy
// waits for its gate, p is tied too. A chunk of an expired group, or whose slot is out of the
// live window, is ignored. Otherwise level 1 decides (onValidated).
func onChunk[P comparable](env chunkEnv[P], asks *Asks[P], p P, c Chunk, mid string) {
	if env.Seen(mid) || env.Pending(mid) {
		if env.Accepted(mid) {
			for _, x := range env.Project(c) {
				env.ProbeAnswer(x.Group, x.Index, p)
			}
			env.SendHave([]P{p}, c.Group, false)
		} else if env.Pending(mid) {
			env.Tie(p, c)
		} else if s, ok := env.(validateStarter[P]); ok {
			s.keepCopy(p, c, mid)
		}
		return
	}
	if env.Expired(c.Group) || !env.Live(c) {
		return
	}
	if s, ok := env.(validateStarter[P]); ok && s.startValidate(p, c, mid) {
		return // level 1 off the node's goroutine: the verdict goes on as OnValidated
	}
	onValidated(env, asks, p, c, mid, env.Verify(c))
}

// onValidated is on_validated: level 1's verdict v on c, under id mid, from p. It is ignored if
// the group expired or the slot left the live window meanwhile. A chunk whose gate is closed is
// deferred. An ignored chunk goes no further, as p's answer, and its id stays unseen, so that a
// later copy is checked again. Otherwise its id is seen, and a rejected chunk is a fault. An
// accepted one fills every group it belongs to but those whose slot is ahead of the node's
// (liveProjections), and is forwarded on the axes that had not received its index, are neither
// expired nor dropped, where the node's duty on one of them is FORWARD.
func onValidated[P comparable](env chunkEnv[P], asks *Asks[P], p P, c Chunk, mid string, v Verdict) {
	if env.Expired(c.Group) || !env.Live(c) {
		return
	}
	if v == VerdictDefer {
		env.Defer(p, c)
		return
	}
	if v == VerdictIgnore {
		if k, ok := env.(ignoredBy[P]); ok {
			k.ignored(p, c, mid)
		}
		return
	}
	if s, ok := env.(seenIn); ok {
		s.markSeenIn(c.Group, mid)
	} else {
		env.MarkSeen(mid)
	}
	if v == VerdictReject {
		if r, ok := env.(rejectIn); ok {
			r.markRejectedIn(c.Group, mid)
		}
		env.Fault(p, FaultChunkRejected)
		return
	}
	proj := liveProjections(env, env.Project(c))
	var fresh []Projection
	for _, x := range proj {
		if !env.Received(x.Group, x.Index) {
			fresh = append(fresh, x)
		}
	}
	for _, x := range proj {
		fill(env, asks, x.Group, x.Index, c, p, true)
	}
	var acting []Projection
	forward := false
	if e, ok := env.(everyID); ok && e.forwardEveryID() {
		fresh = proj
	}
	for _, x := range fresh {
		if env.Expired(x.Group) || env.Invalid(x.Group) {
			continue
		}
		acting = append(acting, x)
		forward = forward || env.Duty(x.Group) == DutyForward
	}
	if forward {
		env.Forward(p, c, acting)
	}
}

// liveProjections is proj without its projections into a group whose slot is ahead of the node's,
// the check a chunk received directly passes (Live): a projection doesn't open, fill or forward on
// a group that a chunk of it would be ignored for. Each one skipped is counted, where env counts
// (futureProjCounter). It returns proj itself where it skips none.
func liveProjections[P comparable](env chunkEnv[P], proj []Projection) []Projection {
	for k, x := range proj {
		if env.Live(Chunk{Group: x.Group, Index: x.Index}) {
			continue
		}
		out := slices.Clone(proj[:k])
		for _, y := range proj[k:] {
			if env.Live(Chunk{Group: y.Group, Index: y.Index}) {
				out = append(out, y)
			} else if f, ok := env.(futureProjCounter); ok {
				f.countFutureProjection()
			}
		}
		return out
	}
	return proj
}

// futureProjCounter is a chunkEnv that counts the projections liveProjections skips.
type futureProjCounter interface {
	countFutureProjection()
}

// fill is fill: c as chunk i of g, from p when net, else from the node's own decode. An expired
// group is not taken up again; a group not open yet opens; a dropped one goes no further. A copy
// of a chunk held answers p's probe and is acknowledged to p. Otherwise the chunk is stored, p's
// probe is answered, the asks and promises for it close, the asks and the probe that waited for
// it are answered, and it is claimed. The group machine then checks the group's completion, and
// the holding goes to the suppression scope when the chunk is newly claimed, and to p (haveTargets).
func fill[P comparable](env chunkEnv[P], asks *Asks[P], g GroupID, i uint32, c Chunk, p P, net bool) {
	if env.Expired(g) {
		return
	}
	if !env.Opened(g) {
		env.Open(g, c)
	}
	if env.Invalid(g) {
		return
	}
	if env.Received(g, i) || env.Rebuilt(g, i) {
		if net {
			env.ProbeAnswer(g, i, p)
			env.SendHave([]P{p}, g, false)
		}
		return
	}
	env.Store(g, i, c, net)
	if net {
		env.ProbeAnswer(g, i, p)
	}
	asks.Forget(g, i)
	env.ClosePromises(g, i)
	env.ServeStanding(g, i)
	env.ServeWaitingProbe(g, i)
	claim := env.Claim(g, i)
	env.CheckCompletion(g)
	if to := haveTargets(env.Scope(g), p, net, claim); len(to) > 0 {
		env.SendHave(to, g, claim)
	}
}
