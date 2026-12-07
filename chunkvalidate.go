package seacast

import (
	"cmp"
	"slices"
	"time"
)

// Level 1 off the node's goroutine. A standalone node runs a chunk's level 1 in Frame, at once,
// unless its host has a Validator: then the node hands the check to it and goes on, and the verdict
// comes back with Verified under the job's token. Until the verdict applies, the chunk's id is being
// validated: a later copy of it goes no further and is not acknowledged, as a copy of an id the
// host's seen cache marks before validation. A verdict of another lifetime of the group, or one handed back already,
// is stale and acts on nothing.
//
// A gate's opening resumes level 1 for the copies Frame kept, in the order they came; with a
// Validator, the rest of the opening (the ties' release and the ledger's retry) waits until every
// one of those verdicts is in, and until FinishGate where the host's pipeline kept copies too.

// Validator is an optional authority: it runs level 1 off the node's goroutine, as a pool of workers
// does, and hands each verdict back with Node.Verified under the job's token. Validate returns
// without calling the node. A type used with a Validator answers Verify off the node's goroutine,
// alongside the node's own calls.
type Validator interface {
	Validate(tok Token, job ValidateJob)
}

// ValidateJob is level 1 of Chunk: Work, run off the node's goroutine, is its type's Verify.
type ValidateJob struct {
	Chunk Chunk
	Work  func() Verdict
}

// validation is a level 1 job the node waits for: the copy, its sender and the end it came on, its
// id, its group's lifetime, and the gate opening whose rest waits for it (0 for none). A job of an
// opening keeps its verdict v, once done, until the verdicts of the copies before it are in.
type validation[P cmp.Ordered] struct {
	peer  P
	end   End
	id    string
	chunk Chunk
	group GroupToken
	gate  uint64
	v     Verdict
	done  bool
}

// validate hands level 1 of c, under mid, from p on end, to the host's Validator, for the gate
// opening numbered gate, if any.
func (n *Node[P]) validate(p P, end End, c Chunk, mid string, gate uint64) {
	t, ok := n.objectType(c.Group)
	if !ok {
		panic("seacast: a chunk of a type the node doesn't run, handed to the validator")
	}
	n.op++
	tok := Token{Group: n.takeToken(c.Group), Op: n.op}
	if n.validating == nil {
		n.validating, n.validatingIDs = map[uint64]validation[P]{}, map[string]uint64{}
	}
	n.validating[n.op] = validation[P]{peer: p, end: end, id: mid, chunk: c, group: tok.Group, gate: gate}
	n.validatingIDs[mid] = n.op
	if gate != 0 {
		o := n.gates[gate]
		o.order = append(o.order, n.op)
		n.gates[gate] = o
	}
	n.count(nrValidate)
	n.validator.Validate(tok, ValidateJob{Chunk: c, Work: func() Verdict { return t.Verify(c) }})
}

// Verified is level 1's verdict v on the job of tok (Validator), on the node's goroutine. A stale
// verdict acts on nothing: one of a job the node doesn't wait for, or of another lifetime of the
// group. Otherwise it goes on as on_validated: a group that expired meanwhile takes nothing, a
// deferral keeps the copy for its gate, a reject marks the id and is a fault against the sender,
// and an accept fills and forwards. Where the sender's connection closed or was replaced
// meanwhile, an accept still fills and forwards, and its acknowledgement goes to the peer: nowhere
// for a closed connection, the new one for a replaced connection, as on the host's pipeline
// (Delivered); a reject marks the id and reports the fault on the end the copy came on; and a
// deferral keeps nothing, since what a connection kept goes with it. The verdicts of a gate opening's copies apply in the order the copies came, and
// the opening's rest runs after the last.
func (n *Node[P]) Verified(now time.Time, tok Token, v Verdict) {
	n.now = now
	j, ok := n.validating[tok.Op]
	if !ok || j.done || tok.Group != j.group {
		return
	}
	n.count(nrVerified)
	if j.gate == 0 {
		n.endValidation(tok.Op, j)
		n.applyVerdict(j, v)
		n.releaseDues(j.chunk)
		return
	}
	j.v, j.done = v, true
	n.validating[tok.Op] = j
	n.drainGate(j.gate)
}

// drainGate applies the verdicts of the gate opening numbered id that are in, in the order its
// copies came, up to the first still out; then the opening's rest runs if nothing waits for it.
func (n *Node[P]) drainGate(id uint64) {
	for {
		o, ok := n.gates[id]
		if !ok || len(o.order) == 0 {
			break
		}
		op := o.order[0]
		j := n.validating[op]
		if !j.done {
			return
		}
		n.endValidation(op, j)
		o.order = o.order[1:]
		n.gates[id] = o
		n.applyVerdict(j, j.v)
		n.releaseDues(j.chunk)
	}
	n.finishGate(id)
}

// applyVerdict applies v to j's copy if its group is in the job's lifetime still. Where the sender's
// connection closed or was replaced meanwhile, a deferral keeps nothing, an ignore is counted and
// closes nothing, since the promises it would close went with the connection, and a reject is
// reported on the copy's end; an accept goes on as on_validated, addressed to the peer.
func (n *Node[P]) applyVerdict(j validation[P], v Verdict) {
	if j.group != n.groupToken(j.chunk.Group) {
		return
	}
	if end, up := n.ends[j.peer]; !up || end != j.end {
		switch v {
		case VerdictDefer:
			return
		case VerdictIgnore:
			if !n.isExpired(j.chunk.Group) {
				n.count(nrIgnored)
			}
			return
		case VerdictReject:
			if n.isExpired(j.chunk.Group) {
				return
			}
			n.markSeen(j.chunk.Group, j.id)
			n.host.Event(NodeEvent{Kind: EventFault, End: j.end, Fault: FaultChunkRejected})
			return
		}
	}
	onValidated(nodeChunkEnv[P]{n}, &n.asks, j.peer, j.chunk, j.id, v)
	if v == VerdictAccept {
		n.answerKept(j.chunk, j.id)
	}
}

// endValidation ends job op, j, as its verdict applies: until then its id is under validation, even
// once the verdict is back and waits behind an earlier copy's.
func (n *Node[P]) endValidation(op uint64, j validation[P]) {
	delete(n.validating, op)
	if n.validatingIDs[j.id] == op {
		delete(n.validatingIDs, j.id)
	}
}

// endValidations ends the jobs of g's chunks at g's expiry (seacast-lite.md §8.1: a group's ids go
// with it): their ids are no longer under validation, their verdicts are stale, and the gate
// openings they held up go on without them.
func (n *Node[P]) endValidations(g GroupID) {
	for k := range n.heldDues {
		if k.g == g {
			delete(n.heldDues, k) // its promises went with it
		}
	}
	var gates []uint64
	var ended []Chunk
	for op, j := range n.validating {
		if j.chunk.Group != g {
			continue
		}
		n.endValidation(op, j)
		ended = append(ended, j.chunk)
		if o, ok := n.gates[j.gate]; ok && j.gate != 0 {
			o.order = slices.DeleteFunc(o.order, func(x uint64) bool { return x == op })
			n.gates[j.gate] = o
			gates = append(gates, j.gate)
		}
	}
	for _, c := range ended {
		n.releaseDues(c)
	}
	slices.Sort(gates)
	for _, id := range slices.Compact(gates) {
		n.drainGate(id)
	}
}

// heldDue is a promise of p's, opened at at, that fell due at due while a copy of its chunk was with
// the Validator.
type heldDue[P cmp.Ordered] struct {
	p       P
	at, due time.Time
}

// holdDue keeps p's promise of chunk i of g, opened at at and due now, until the verdicts of the
// copies of the chunk with the Validator are in, and says whether it did. A copy that passes level 1
// closes the promise, from anyone (seacast-lite.md's close_promises), and with level 1 at once it
// does so as it arrives: a copy that came before the due, and passes after it, keeps the promise
// too. Where no copy passes, the due parks p as it would have, until the same end (releaseDues).
func (n *Node[P]) holdDue(g GroupID, i uint32, p P, at time.Time) bool {
	if !n.validatingChunk(g, i) {
		return false
	}
	if n.heldDues == nil {
		n.heldDues = map[chunkKey][]heldDue[P]{}
	}
	k := chunkKey{g, i}
	n.heldDues[k] = append(n.heldDues[k], heldDue[P]{p: p, at: at, due: n.now})
	return true
}

// validatingChunk says whether a copy of chunk i of g, in any group it projects into, is with the
// Validator, its verdict not yet applied.
func (n *Node[P]) validatingChunk(g GroupID, i uint32) bool {
	env := nodeChunkEnv[P]{n}
	for _, j := range n.validating {
		if slices.Contains(env.Project(j.chunk), Projection{g, i}) {
			return true
		}
	}
	return false
}

// releaseDues runs the dues held for the chunks c projects into, once no copy of them is with the
// Validator: an accept applied before closed the promise, and Due does nothing; otherwise Due parks
// the peer from the instant the promise fell due.
func (n *Node[P]) releaseDues(c Chunk) {
	if len(n.heldDues) == 0 {
		return
	}
	for _, x := range (nodeChunkEnv[P]{n}).Project(c) {
		k := chunkKey{x.Group, x.Index}
		ds := n.heldDues[k]
		if len(ds) == 0 || n.validatingChunk(x.Group, x.Index) {
			continue
		}
		delete(n.heldDues, k)
		for _, d := range ds {
			n.due(x.Group, x.Index, d.p, d.at, d.due)
		}
	}
}

// isValidating says whether a copy under mid is with the Validator: a later copy goes no further.
func (n *Node[P]) isValidating(mid string) bool {
	_, ok := n.validatingIDs[mid]
	return ok
}

// startValidate is the node's on_chunk at level 1 with a Validator: a chunk whose gate is open goes
// to it, and true says so. Without a Validator, or with the gate closed, which defers the chunk
// without a check, level 1 runs at once (false).
// keepCopy is onChunk's word on p's copy c of an id seen and neither stored nor waiting: while the id
// is under validation, the copy may be p's answer to our probe (keepProbeCopy).
func (e nodeChunkEnv[P]) keepCopy(p P, c Chunk, mid string) {
	if e.n.isValidating(mid) {
		e.n.keepProbeCopy(p, c, mid)
	}
}

func (e nodeChunkEnv[P]) startValidate(p P, c Chunk, mid string) bool {
	n := e.n
	if n.validator == nil || !n.authenticable(c.Group) {
		return false
	}
	if _, ok := n.objectType(c.Group); !ok {
		return false
	}
	n.validate(p, n.ends[p], c, mid, 0)
	return true
}

// finishGate runs the rest of the gate opening numbered id (releaseGate) once nothing waits for it:
// neither the host's FinishGate nor a verdict.
func (n *Node[P]) finishGate(id uint64) {
	o, ok := n.gates[id]
	if !ok || o.host || len(o.order) > 0 {
		return
	}
	delete(n.gates, id)
	releaseGate(nodeGateEnv[P]{nodeReleaseEnv[P]{n, o.commits}}, &n.ties, o.root, o.gate, o.groups)
}
