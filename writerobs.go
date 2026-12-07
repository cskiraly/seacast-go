package seacast

import "time"

// PopFate is what filter_entry did with a chunk item at its pop (WriterConfig.Popped).
type PopFate int

const (
	// PopKept chunks stay in the batch for the write.
	PopKept PopFate = iota
	// PopCancelled chunks are dropped because the peer came to hold them [c8].
	PopCancelled
	// PopProjected chunks are dropped because the peer reaches its threshold without them [c12].
	PopProjected
	// PopSentOnce chunks are dropped because the end's record holds them at filtering: a copy was
	// kept for the peer earlier, at this pop or at one whose write has not failed (its write may
	// still fail) (WriterConfig.SendOnce).
	PopSentOnce
)

// stampQueued records when frag's chunk items entered we's queue, with WriterConfig.Popped only.
// Under we's lock.
func (w *Writer) stampQueued(we *writerEnd, frag Entry) {
	if w.cfg.Popped == nil {
		return
	}
	if we.queuedAt == nil {
		we.queuedAt = map[ItemID]time.Time{}
	}
	now := w.now()
	for _, it := range frag.Items {
		if _, ok := it.chunk(); ok {
			we.queuedAt[it.ID] = now
		}
	}
}

// unstampQueued forgets the items of an entry that left we's queue without a pop (evicted or
// retired). Under we's lock.
func (w *Writer) unstampQueued(we *writerEnd, e Entry) {
	if we.queuedAt == nil {
		return
	}
	for _, it := range e.Items {
		delete(we.queuedAt, it.ID)
	}
}

// notePopped tells WriterConfig.Popped of a chunk item's fate at its pop, with how long it waited
// in the queue. An item the writer never stamped is not told. Under we's lock.
func (w *Writer) notePopped(we *writerEnd, it EntryItem, fate PopFate) {
	if w.cfg.Popped == nil {
		return
	}
	at, ok := we.queuedAt[it.ID]
	if !ok {
		return
	}
	delete(we.queuedAt, it.ID)
	w.cfg.Popped(we.end, it, fate, w.now().Sub(at))
}
