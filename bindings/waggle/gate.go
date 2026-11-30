package waggle

import (
	"sync"

	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/wire"
)

// gate holds what a peer sends on a type's topic until the peer's JOIN has been read, where a type
// has a control topic too. The two topics are separate streams, with no order between them, and the
// node's link starts with the peer's JOIN, where the node keeps its relations. A peer's JOIN counts
// until its connection goes (prune, at each disconnect): only then is the peer sure to start its link
// again with a new JOIN, which the gate passes in any case.
type gate struct {
	mu     sync.Mutex
	joined map[peer.ID]bool           // peers whose JOIN was read since they last connected
	held   map[peer.ID][]wire.Message // what each other peer sent on the type's topic, in order
}

func newGate() *gate {
	return &gate{joined: map[peer.ID]bool{}, held: map[peer.ID][]wire.Message{}}
}

// read hands deliver m, which p sent on the type's topic (onTopic) or on its control topic, or holds
// it. A JOIN is never held, and p's held messages follow it, in the order read. A message held
// beyond driver.EarlyFrames-1 for p, or for a peer beyond driver.EarlyPeers, is dropped, so that the
// JOIN and the held messages fit in what the driver keeps for a link not yet up, unless messages read
// on the control topic before the JOIN take some of it. read stops at deliver's first error and
// returns it.
func (g *gate) read(p peer.ID, onTopic bool, m wire.Message, deliver func(wire.Message) error) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, join := m.(wire.Join); join {
		if err := deliver(m); err != nil {
			return err
		}
		held := g.held[p]
		delete(g.held, p)
		g.joined[p] = true
		for _, h := range held {
			if err := deliver(h); err != nil {
				return err
			}
		}
		return nil
	}
	if !onTopic || g.joined[p] {
		return deliver(m)
	}
	kept, ok := g.held[p]
	if (!ok && len(g.held) >= driver.EarlyPeers) || len(kept) >= driver.EarlyFrames-1 {
		return nil
	}
	g.held[p] = append(kept, m)
	return nil
}

// prune drops the held messages of each peer that connected says is gone, and holds what it sends
// on the type's topic, once it is back, until its next JOIN.
func (g *gate) prune(connected func(peer.ID) bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for p := range g.joined {
		if !connected(p) {
			delete(g.joined, p)
		}
	}
	for p := range g.held {
		if !connected(p) {
			delete(g.held, p)
		}
	}
}
