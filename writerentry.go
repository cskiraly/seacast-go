package seacast

import "time"

// What the node hands its writer, and what the writer answers. One logical entry (a reply, a push,
// a relation) holds items: a chunk, an offer, an ask, a relation, a holding, or a binding's own
// constituent. The writer pushes it to the end's queue as one or more physical entries, the
// fragments, and answers each item: queued, refused at a full queue, or discarded, with the cause.

// ItemID names one item, one occurrence across splits and merges; an ask keeps its item's id from
// the node's choice to its write report. EntryID names one logical entry, FragmentID one physical
// entry of it, numbered from 1 in the order they were tried (0: no fragment was formed).
type (
	ItemID     uint64
	EntryID    uint64
	FragmentID uint32
)

// ChunkMarks say what a chunk item is to the rules that act on it.
type ChunkMarks uint8

const (
	// MarkSolicited: an answer to the peer's ask. A full queue owes it (seacast-lite.md §4.1).
	MarkSolicited ChunkMarks = 1 << iota
	// MarkPush: a push. A full queue unpushes it.
	MarkPush
	// MarkOweOffer: with MarkPush, an unpush owes the chunk to the peer as an offer: a peer of the
	// relation, or of the source pool when the source has none (seacast.md §5.2), or any peer a
	// source chose with SourceOwesRefused.
	MarkOweOffer
	// MarkOwn: a push of a chunk the node held before any peer, which the writer sends first
	// (seacast.md §4.12, own_chunk).
	MarkOwn
	// MarkRepair: a rebuilt chunk pushed after a decode.
	MarkRepair
	// MarkReplay: an owed answer the writer replayed into the queue. It takes no place from a later
	// push: a queue admits it only below its capacity in all, and counts the other entries without
	// it.
	MarkReplay
	// MarkData: a binding's own item that is data, as a stock publish: the room's wait counts it as
	// it counts a chunk, and its pop takes no slot.
	MarkData
)

// AskPurpose is why the node asks: on an offer, or by its own want (seacast.md §3).
type AskPurpose uint8

const (
	// AskOnOffer is an ask of a chunk a peer offered.
	AskOnOffer AskPurpose = iota + 1
	// AskWant is an ask by the node's own want, with no offer behind it.
	AskWant
)

// AskItem is one ask of one peer: the node's ask of one index of one group, or with Ask.Stock the
// host's ask of a stock message, which the node only carries (SelectOffers).
type AskItem struct {
	Item    ItemID
	Ask     WireAsk
	Purpose AskPurpose
}

// WireAsk is one ask as the wire carries it: chunk Cell by its id (WireID) or, with ByIndex, by its
// group and index; with Stock, the stock message WireID, which the host serves.
type WireAsk struct {
	WireID         string
	ByIndex, Stock bool
	Cell           Projection
	Flags          WantFlags
}

// WantFlags are an ask's flags on the wire: Probe marks the probe of the receiver's claim (§4.6, R5).
type WantFlags struct {
	Probe bool
}

// indexAsk is the node's ask of index i of g, by index, on an offer.
func indexAsk(item ItemID, g GroupID, i uint32) AskItem {
	return AskItem{Item: item, Ask: WireAsk{ByIndex: true, Cell: Projection{Group: g, Index: i}}, Purpose: AskOnOffer}
}

// EntryItem is one item of an entry. Msg is the protocol message the item carries; for an ask, Ask
// names it and Msg is nil (the writer encodes the asks of a fragment as one WANT per group). Wire
// is a binding's own constituent, which the core passes on untouched.
type EntryItem struct {
	ID    ItemID
	Msg   Message
	Ask   *AskItem
	Marks ChunkMarks
	Wire  any
}

// chunk is the item's chunk, if it carries one.
func (it EntryItem) chunk() (Chunk, bool) {
	c, ok := it.Msg.(Chunk)
	return c, ok
}

// relation says whether the item is a JOIN, GRAFT or PRUNE, which no queue may lose.
func (it EntryItem) relation() bool {
	switch it.Msg.(type) {
	case Join, Graft, Prune:
		return true
	}
	return false
}

// Entry is one entry: a logical one as the node hands it to Enqueue, or a physical one in a queue.
type Entry struct {
	// ID names the logical entry.
	ID EntryID
	// Fragment is which of the logical entry's physical entries this is.
	Fragment FragmentID
	// Lane is the entry's priority.
	Lane Lane
	// Items is what the entry carries, in order.
	Items []EntryItem
}

// chunkItem is the index in e.Items of its chunk, or -1.
func (e Entry) chunkItem() int {
	for k, it := range e.Items {
		if _, ok := it.chunk(); ok {
			return k
		}
	}
	return -1
}

// replay says whether e is an owed answer the writer replayed (MarkReplay on each item).
func (e Entry) replay() bool {
	for _, it := range e.Items {
		if it.Marks&MarkReplay == 0 {
			return false
		}
	}
	return len(e.Items) > 0
}

// data says whether e carries data for the room's wait: a chunk, or a binding's data item.
func (e Entry) data() bool {
	for _, it := range e.Items {
		if _, ok := it.chunk(); ok || it.Marks&MarkData != 0 {
			return true
		}
	}
	return false
}

// payload says whether e carries the protocol's chunks and no binding's data: what an owed answer
// may be chosen among.
func (e Entry) payload() bool {
	chunk := false
	for _, it := range e.Items {
		if it.Marks&MarkData != 0 {
			return false
		}
		if _, ok := it.chunk(); ok {
			chunk = true
		}
	}
	return chunk
}

// Disposition is what became of an item at its enqueue.
type Disposition uint8

const (
	// Queued: the item is in the queue.
	Queued Disposition = iota + 1
	// QueueFull: the queue refused the fragment that carried it.
	QueueFull
	// Discarded: the item was dropped before any queue took it.
	Discarded
)

// DropCause says why an item was not queued.
type DropCause uint8

const (
	// CauseNone is no cause: the item was queued.
	CauseNone DropCause = iota
	// CauseMissingQueue: the end has no queue attached.
	CauseMissingQueue
	// CauseFull: the queue was full.
	CauseFull
	// CauseOversize: the binding's size limit refused the fragment.
	CauseOversize
	// CauseLoss: the binding's injected loss took the item.
	CauseLoss
	// CauseBehindOwed: a relation behind one already owed, owed in order without a try.
	CauseBehindOwed
)

// Recovery is what the writer did with a refused item.
type Recovery uint8

const (
	// RecoverNone is no recovery: the item was queued, or no recovery applies to it.
	RecoverNone Recovery = iota
	// RecoverOwedAnswer: a live answer, owed and queued again when there is room.
	RecoverOwedAnswer
	// RecoverOwedOffer: a push unpushed and owed to the peer as an offer.
	RecoverOwedOffer
	// RecoverUnpushed: a push unpushed, owed to nobody.
	RecoverUnpushed
	// RecoverOwedRelation: a relation, owed in order behind the ones before it.
	RecoverOwedRelation
	// RecoverAskDropped: an ask, which opens no promise.
	RecoverAskDropped
)

// QueueResult is an item's disposition and its cause.
type QueueResult struct {
	Fate     Disposition
	Cause    DropCause
	Recovery Recovery
}

// ItemReceipt is the writer's answer for one item.
type ItemReceipt struct {
	Item     ItemID
	Fragment FragmentID
	QueueResult
}

// Admitted is the writer's answer for one logical entry: a receipt for each of its items, in the
// order the items were given. RPCOK says whether the entry was admitted: each fragment the writer
// split it into was stored. Through a FragmentPusher it is the binding's answer for its scheduled
// RPC, and the answer of put for one fragment is that push's Stored, so that a fragment with no
// protocol item that takes a place reads as admitted. Simulated is the asks a FragmentPusher's
// injected loss took at the send, in send order: the node takes each as written at its instant.
type Admitted struct {
	Items     []ItemReceipt
	RPCOK     bool
	Simulated []LocalWrite
}

// LocalWrite is the asks a binding's loss took at their send, at At: written, as far as the node
// can tell, and lost on the wire. Their receipts are Discarded, with CauseLoss.
type LocalWrite struct {
	At   time.Time
	Asks []AskItem
}

// PushResult is a queue's answer to one physical push. Stored says the entry took a place, even if
// it carries no protocol item; Evicted the entries the queue removed to make room, whole.
type PushResult struct {
	Stored  bool
	Evicted []Entry
}
