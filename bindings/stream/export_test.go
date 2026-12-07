package stream

import "github.com/libp2p/go-libp2p/core/peer"

// Ends is the number of peers whose link endings the binding counts.
func (b *Binding) Ends() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.ends)
}

// EndsOf is the number of p's link endings the binding counts.
func (b *Binding) EndsOf(p peer.ID) uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ends[p]
}

// Took reports whether the binding holds a current stream from p: its handler took p's stream.
func (b *Binding) Took(p peer.ID) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ins[p] != nil
}
