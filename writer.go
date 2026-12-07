package seacast

import (
	"errors"
	"sync"
	"time"
)

// Writer is the node's writer side (seacast.md §4.11, seacast-lite.md §7.2): it admits what the node
// sends to each end's queue, keeps what a full queue refused and owes (relations in order, answers,
// offers), and hands each end's binding writer the next entry to write, with the room taken for it.
// It keeps its own copies of the facts its rules read (what each peer holds, what the node holds,
// which groups expired), which the node updates before the next dependent send.
//
// Enqueue runs on the node's goroutine or a binding's producer; Dispatch, Finalize and Done on the
// end's binding writer. Locks are taken in one order: an end's peer lock, then the queue's own,
// then the shared facts' lock, then the room's. No wait, write or node call runs under them.
type Writer struct {
	room  Room
	timed TimedRoom
	now   func() time.Time
	post  func(End, Report)
	cfg   WriterConfig

	mu      sync.Mutex // the shared facts and the ends map
	ends    map[End]*writerEnd
	peerHas map[End]groupSet
	mine    groupSet
	expired map[GroupID]bool
	// probed is the groups with a probe mark at some end, which their expiry clears (forgetProbes).
	probed   map[GroupID]bool
	nextItem ItemID
	popOrder uint64
	nextRef  uint64
	// newly is the node side's scratch for the indices a holding newly names: only the node's
	// goroutine calls notePeerHas.
	newly []uint32
	// holders is, for each group and index, how many peers' records in peerHas hold the index: what
	// pick counts with card 9. Every change to peerHas keeps it (addHolders, dropHolders,
	// notePeerClaims, forgetGroup), under mu, and only with card 9.
	holders map[GroupID]holderCount
	hooks   writerHooks
}

// writerHooks are the tests' view of what the writer discards with no queue to put it on.
type writerHooks struct {
	discarded func(end End, e Entry)
	idle      func(q QueueRef) // Dispatch found nothing to write and is about to wait
}

// FragmentPusher is an optional Queue that splits a logical entry into its physical fragments
// itself: a size limit, one frame per slot, a loss it injects. Enqueue hands it the whole entry, on
// the producer's goroutine and outside the peer lock. put pushes one fragment under the peer lock,
// recovers what the queue refuses as Enqueue does, and answers the fragment's items in order.
// PushParts answers every item of e in e's order, with its cause for each item it drops itself,
// whether its scheduled RPC was admitted (RPCOK), and the asks its loss took at the send
// (Simulated).
type FragmentPusher interface {
	PushParts(e Entry, put func(Entry) Admitted) Admitted
}

// AskLoss is an optional Queue whose loss takes asks at their pop, standing for the wire: a
// binding's injected loss, drawn at the pop when an ask's promise starts at its write. LoseAsk is
// asked for each ask of a popped batch, in order, after the owed offers join it, under the peer
// lock. A lost ask goes out in no bytes, and the batch's write accounts for it all the same
// (Report.AccountedAsks). When the loss leaves nothing to write, Finalize says LostOnly.
type AskLoss interface {
	LoseAsk(end End, a AskItem) bool
}

// WriterConfig is the writer's cards (seacast-lite.md §7.2): Cancel drops a chunk the peer came to
// hold before its write [c8]; Pick chooses the next chunk, PickRarest the rarest first [c9];
// Project drops a push the peer reaches its threshold without [c12], with FanIn and Need (the
// group's threshold). SendOnce writes a chunk to an end at most once, pushed or served: a chunk
// kept at its pop is recorded as sent to the end, and a later copy of it, an answer to the peer's
// probe among them, is dropped at its pop (EIP-8529's "MUST NOT send a peer a chunk it sent the
// peer before"; seacast-rs's send_once). A chunk the binding then leaves unwritten (Unwritten), or
// whose write fails or is aborted (Done), is no longer recorded. The record is the end's, so it
// holds per link, until the group expires: a new link to the peer starts with none. That differs
// from EIP-8529's rule, which is per peer, on purpose for the simulations, which count their relinks
// (none expected). A per-peer record, which EIP-8529's message format needs, belongs in the binding
// that writes that format: bindings/waggle keeps one with WireEIP8529 (eip8529wire.go), whether or
// not SendOnce is set, and checks it after this one when it is. The record is kept on the normal
// lane, where the node sends every chunk; an entry enqueued on the urgent lane is not filtered.
//
// The writer keeps the WriterConfig NewWriter is given; its funcs are the caller's, and none may
// call the writer or the node. Need is called at a pop, on the goroutine that pops, under the
// writer's lock. Counted, when set, hears each of the writer's counters (Unpushed, OfferOwed,
// AnswerOwed, OwedSent, ExpiredDiscard, Cancelled, SentOnce) once per count; it is called on any
// goroutine, under the writer's locks, or after them for ExpiredDiscard, and must only count.
// PopStamp, when set, is called once for each batch the writer forms (Batch: a popped entry, or
// the offers owed alone), under the writer's lock, and the batch's report carries its value
// (Report.PopStamp). A host that numbers its asks on the same counter before it queues them knows
// that each ask the batch carried is numbered lower, and that one numbered higher was queued
// after the batch was formed; it must only take the next number from its counter. Popped, when
// set, hears at its pop on the normal lane each chunk item the writer timed into the queue (an
// owed answer's replay is not), with the end, the item, what filter_entry did with it and how long
// it waited in the queue (writerobs.go); it is called under the writer's locks, and must only
// record. Measurement only.
type WriterConfig struct {
	Cancel bool
	// Rarest sets PickRarest: the writer chooses the rarest chunk first [c9] when Rarest is set or
	// Pick is PickRarest.
	//
	// Deprecated: set Pick to PickRarest.
	Rarest  bool
	Project bool
	// Pick is the writer's choice of the next chunk among its normal lane (PickOrder): PickQueued,
	// the zero value, or PickRarest.
	Pick     PickOrder
	SendOnce bool
	FanIn    int
	Need     func(GroupID) int
	Counted  func(Counter)
	PopStamp func() uint64
	Popped   func(end End, it EntryItem, fate PopFate, waited time.Duration)
}

// NewWriter is a writer over room, on now's clock, whose reports go to post, which must not block.
// It panics on a cfg whose Pick is outside its set, which WriterConfig.Validate reports.
func NewWriter(room Room, now func() time.Time, post func(End, Report), cfg WriterConfig) *Writer {
	if err := cfg.pickErr(); err != nil {
		panic(err.Error())
	}
	w := &Writer{room: room, now: now, post: post, cfg: cfg, ends: map[End]*writerEnd{},
		peerHas: map[End]groupSet{}, mine: make(groupSet, 8), expired: map[GroupID]bool{},
		holders: map[GroupID]holderCount{}, newly: make([]uint32, 0, 64)}
	if t, ok := room.(TimedRoom); ok {
		w.timed = t
	}
	return w
}

// Validate reports, joined (errors.Join), the faults NewWriter panics on: a Pick outside its set.
func (c WriterConfig) Validate() error {
	return errors.Join(c.pickErr())
}

// askedRebuild is the size past which an end's asked is made again from its queue at a group's
// expiry: groups whose asks left the queue by a pop, which no drop takes out, stay in asked until
// then. A variable, so that a test can reach the rebuild with few groups.
var askedRebuild = 256

// ErrStaleQueue is Dispatch's answer for a queue no longer attached.
var ErrStaleQueue = errors.New("seacast: queue no longer attached")

// Wake makes q's writer try again.
func (w *Writer) Wake(q QueueRef) {
	if we := w.endOf(q); we != nil {
		we.signal()
	}
}

// Deadline is the room's earliest timeout, when the room runs on the writer's clock.
func (w *Writer) Deadline() (time.Time, bool) {
	if w.timed == nil {
		return time.Time{}, false
	}
	return w.timed.Deadline()
}

// Tick runs the room's timeouts due by now.
func (w *Writer) Tick(now time.Time) {
	if w.timed != nil {
		w.timed.Tick(now)
	}
}
