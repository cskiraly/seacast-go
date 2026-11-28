package seacast

import "time"

// nodeTimer is one timer of a node: f runs at the first Tick at or after due. seq is the order armed,
// which breaks ties at one instant.
type nodeTimer struct {
	due  time.Time
	seq  uint64
	kind TimerKind
	f    func()
}

// timerHeap is a node's timers, a binary min-heap by due time and then by the order armed.
type timerHeap struct {
	ts  []nodeTimer
	seq uint64
}

func (h *timerHeap) less(a, b int) bool {
	x, y := &h.ts[a], &h.ts[b]
	if !x.due.Equal(y.due) {
		return x.due.Before(y.due)
	}
	return x.seq < y.seq
}

// push adds t, numbered after every timer armed before it.
func (h *timerHeap) push(t nodeTimer) {
	h.seq++
	t.seq = h.seq
	h.ts = append(h.ts, t)
	for i := len(h.ts) - 1; i > 0; {
		p := (i - 1) / 2
		if !h.less(i, p) {
			break
		}
		h.ts[i], h.ts[p] = h.ts[p], h.ts[i]
		i = p
	}
}

// pop removes and returns the earliest timer. The heap must not be empty.
func (h *timerHeap) pop() nodeTimer {
	t := h.ts[0]
	last := len(h.ts) - 1
	h.ts[0] = h.ts[last]
	h.ts[last] = nodeTimer{}
	h.ts = h.ts[:last]
	for i := 0; ; {
		l, r, m := 2*i+1, 2*i+2, i
		if l < last && h.less(l, m) {
			m = l
		}
		if r < last && h.less(r, m) {
			m = r
		}
		if m == i {
			break
		}
		h.ts[i], h.ts[m] = h.ts[m], h.ts[i]
		i = m
	}
	return t
}
