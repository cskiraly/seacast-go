package waggle

import (
	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/cskiraly/seacast-go/wire"
)

// Gated reports whether b has a gate.
func Gated(b *Binding) bool { return b.gate != nil }

// HeldChunks is the number of distinct chunks of group g among p's messages that b's gate holds.
func HeldChunks(b *Binding, p peer.ID, g string) int {
	if b.gate == nil {
		return 0
	}
	b.gate.mu.Lock()
	defer b.gate.mu.Unlock()
	seen := map[uint32]bool{}
	for _, m := range b.gate.held[p] {
		if c, ok := m.(wire.Chunk); ok && string(c.Group) == g {
			seen[c.Index] = true
		}
	}
	return len(seen)
}
