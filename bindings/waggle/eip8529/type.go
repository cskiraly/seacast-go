package eip8529

import (
	"bytes"
	"crypto/sha256"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
)

// Config is an aggregate type's setting.
type Config struct {
	// Type is the type's id among the node's types.
	Type seacast.TypeID
	// Checks is the client's part of the validation.
	Checks Checks
	// Clock holds the aggregates to their tracking window.
	Clock Clock
	// Gate is called when a header's check ended, once the type's outcome is set: the host has the
	// node run HeaderValidated(key) on its goroutine (driver.Driver.Do), which opens the gate of the
	// group with that key. It must not block: Read may call it. The chunks that arrive while the
	// gate is closed wait in the node's deferred store, which the node's seacast.Config
	// PendingPerPeer bounds: with none kept (0), they are lost, since a peer sends a chunk once.
	Gate func(key [32]byte)
	// Violation, when set, is told of a peer whose header failed the client's check: a REJECT that
	// came after the binding took the message.
	Violation func(p peer.ID, err error)
	// Retained, when set, is told of each chunk of an aggregate the first time Verify accepts it, at
	// the clock's time: a chunk from a peer that checks against the header the type holds, among
	// them a copy that waited while its header was under check, which the node verifies again when
	// the gate opens. A chunk index of an aggregate is reported once. The aggregator's own chunks,
	// which Publish gives the node, are not reported. Verify calls it on the node's goroutine, after
	// it released the type's lock; it must not block. The aggregate's EventDecoded comes after the
	// Retained of each of its chunks.
	Retained func(id AggregateID, index int, at time.Time)
}

// seat is an aggregate's slot and aggregator. A node holds the header of one aggregate per seat, the
// first valid one it received.
type seat struct{ slot, aggregator uint64 }

// aggregate is what the type keeps of one tracked aggregate, a group of the node.
type aggregate struct {
	id AggregateID
	// gone: the type stopped tracking it before its window ended, as another aggregate's header
	// holds its seat.
	gone bool
	// signed is the header the node holds, once one passed its checks, and root its
	// proof_chunks_root.
	signed []byte
	root   Root
	// holders is the peers known to hold the header: they sent a chunk that checked against it, or
	// a have (Told). sent is those the type wrote it to, until their next link (Linked).
	holders, sent map[peer.ID]bool
	// retained is the chunks reported to Config.Retained, a bit per index; Publish sets every bit,
	// so that the aggregator's own chunks are not reported.
	retained uint64
	// unsent: the header held is the aggregator's own, from a Publish whose chunks no driver took
	// yet, so that a Publish of the aggregate may try again (ErrAlreadyTracked).
	unsent bool
}

func newAggregate(id AggregateID) *aggregate {
	return &aggregate{id: id, holders: map[peer.ID]bool{}, sent: map[peer.ID]bool{}}
}

// seat is a's slot and aggregator.
func (a *aggregate) seat() seat { return seat{a.id.Slot, a.id.Aggregator} }

// Type is EIP-8529's aggregate as an object type of the node and an attached type of the Waggle
// binding in EIP-8529's format (waggle.ObjectIDs): a group is an aggregate, named by its
// AggregateID, and its 64 chunks are the proof's.
type Type struct {
	cfg Config

	mu     sync.Mutex
	groups map[seacast.GroupID]*aggregate
	// held is the aggregate whose header the node holds, per seat.
	held map[seat]seacast.GroupID
	// checking is each seat's headers under the client's check.
	checking map[seat]*seatCheck
	// first is the AggregateID each sender sent first per seat: a second one is a REJECT, also after
	// the type dropped the first's aggregate, until the seat's window ends.
	first map[peer.ID]map[seat]Root
	// swept is when the type last dropped what is past its window.
	swept time.Time
}

// New is an aggregate type with cfg.
func New(cfg Config) *Type {
	return &Type{cfg: cfg, groups: map[seacast.GroupID]*aggregate{}, held: map[seat]seacast.GroupID{},
		checking: map[seat]*seatCheck{}, first: map[peer.ID]map[seat]Root{}}
}

// groupOf is the group of the aggregate id names. Its key is the SHA-256 of the whole id, not the
// header's root alone: two ids with one root and another slot or aggregator, of which one is made
// up, are two groups, so one that arrives first doesn't take the other's place. A header that
// arrives under the made-up one fails the check of its slot and aggregator. The key is the type's
// own: EIP-8529's messages carry the id, and the header's check opens the gate of this key.
func (t *Type) groupOf(id AggregateID) seacast.GroupID {
	return seacast.NewGroupID(t.cfg.Type, sha256.Sum256(id.Bytes()), 0)
}

// IndexCount is a group's number of chunks, TotalChunks (seacast.ObjectType).
func (t *Type) IndexCount(seacast.GroupID) int { return TotalChunks }

// Threshold is the chunks a group needs: all of them.
func (t *Type) Threshold(seacast.GroupID) int { return TotalChunks }

// SlotOf is the slot of g's aggregate (seacast.Slotted).
func (t *Type) SlotOf(g seacast.GroupID) (uint64, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if a := t.groups[g]; a != nil {
		return a.id.Slot, true
	}
	return 0, false
}

// ended says whether the tracking window of an aggregate of slot ended at now.
func (t *Type) ended(slot uint64, now time.Time) bool {
	_, to, ok := t.cfg.Clock.Window(slot)
	return !ok || now.After(to)
}

// sweep drops what is past its window, at most once a slot; under t.mu.
func (t *Type) sweep(now time.Time) {
	if now.Sub(t.swept) < t.cfg.Clock.Slot {
		return
	}
	t.swept = now
	for g, a := range t.groups {
		if t.ended(a.id.Slot, now) {
			delete(t.groups, g)
		}
	}
	for s := range t.held {
		if t.ended(s.slot, now) {
			delete(t.held, s)
		}
	}
	for s := range t.checking {
		if t.ended(s.slot, now) {
			delete(t.checking, s)
		}
	}
	for p, seats := range t.first {
		for s := range seats {
			if t.ended(s.slot, now) {
				delete(seats, s)
			}
		}
		if len(seats) == 0 {
			delete(t.first, p)
		}
	}
}

// Verify is level 1 (seacast.ObjectType): a chunk checks against the header held of its aggregate
// (VerdictAccept, or VerdictReject); it waits while a header of it is under check (VerdictDefer);
// with no header, or for an aggregate no longer tracked, it goes (VerdictIgnore).
func (t *Type) Verify(c seacast.Chunk) seacast.Verdict {
	pc, err := ParseChunk(c.Data)
	if err != nil || uint32(pc.Index) != c.Index {
		return seacast.VerdictReject
	}
	t.mu.Lock()
	a := t.groups[c.Group]
	var root Root
	switch {
	case a == nil || a.gone:
		t.mu.Unlock()
		return seacast.VerdictIgnore
	case a.signed != nil:
		root = a.root
	case t.pending(c.Group, a.seat()):
		t.mu.Unlock()
		return seacast.VerdictDefer
	default:
		t.mu.Unlock()
		return seacast.VerdictIgnore
	}
	t.mu.Unlock()
	if !VerifyBranch(int(pc.Index), pc.Chunk, &pc.Branch, root) {
		return seacast.VerdictReject
	}
	if t.cfg.Retained != nil {
		t.retain(a, int(pc.Index))
	}
	return seacast.VerdictAccept
}

// retain reports chunk i of a to Config.Retained, the first time Verify accepts it.
func (t *Type) retain(a *aggregate, i int) {
	bit := uint64(1) << i
	t.mu.Lock()
	first := a.retained&bit == 0
	a.retained |= bit
	t.mu.Unlock()
	if first {
		t.cfg.Retained(a.id, i, t.cfg.Clock.Now())
	}
}

// Aggregate is a decoded aggregate, the object of EventDecoded: its id, the header the node holds,
// and the proof its 64 chunks make, which the client's VerifyAggregate took.
type Aggregate struct {
	ID     AggregateID
	Header []byte
	Proof  []byte
}

// Decode is level 2 (seacast.Decoder): on the node's goroutine it takes g's id and header; its work
// joins the 64 chunks the node holds, each of the length compute_proof_chunks gives it (Join), and
// has the client check the aggregate (Checks.VerifyAggregate). The result is the Aggregate, or a
// failed decode, which drops g and penalises no peer.
func (t *Type) Decode(g seacast.GroupID, held []seacast.IndexedChunk) func() seacast.DecodeResult {
	failed := func() seacast.DecodeResult { return seacast.DecodeResult{Status: seacast.DecodeFailed} }
	t.mu.Lock()
	a := t.groups[g]
	if a == nil || a.signed == nil || a.gone {
		t.mu.Unlock()
		return failed
	}
	id, signed := a.id, a.signed
	t.mu.Unlock()
	return func() seacast.DecodeResult {
		var chunks [TotalChunks][]byte
		if len(held) != TotalChunks {
			return failed()
		}
		for i, h := range held {
			pc, err := ParseChunk(h.Chunk.Data)
			if err != nil || h.Index != uint32(i) || uint32(pc.Index) != h.Index {
				return failed()
			}
			chunks[i] = pc.Chunk
		}
		proof, ok := Join(&chunks)
		if !ok || t.cfg.Checks.VerifyAggregate(id, signed, proof) != nil {
			return failed()
		}
		return seacast.DecodeResult{Status: seacast.DecodeDone, Payload: Aggregate{ID: id, Header: bytes.Clone(signed), Proof: proof}}
	}
}

// DecodeAtK is true (seacast.DecodePolicy): a group is decoded once it holds its 64 chunks.
func (t *Type) DecodeAtK(seacast.GroupID) bool { return true }

// DecodeLater is none (seacast.DecodePolicy): a group short of its chunks isn't decoded.
func (t *Type) DecodeLater(seacast.GroupID) (time.Duration, bool) { return 0, false }

// Authenticable says whether g's chunks can be checked now (seacast.ObjectType): not while a header
// of it is under check or waits its turn. Before any header, offers are asked, so that the first pull
// brings one.
func (t *Type) Authenticable(g seacast.GroupID) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	a := t.groups[g]
	return a == nil || !t.pending(g, a.seat())
}
