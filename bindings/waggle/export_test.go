package waggle

import "github.com/libp2p/go-libp2p/core/peer"

// Held is the number of p's messages b's gate holds, and whether b has a gate.
func Held(b *Binding, p peer.ID) (n int, gated bool) {
	if b.gate == nil {
		return 0, false
	}
	b.gate.mu.Lock()
	defer b.gate.mu.Unlock()
	return len(b.gate.held[p]), true
}
