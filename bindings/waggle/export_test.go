package waggle

import (
	"context"
	"slices"
	"sync"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/sukunrt/go-waggle/pb"

	seacast "github.com/cskiraly/seacast-go"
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

// OnRead has f called with each message b's readers take, from then on.
func OnRead(b *Binding, f func(peer.ID, wire.Message)) { b.onRead.Store(&f) }

// OnHand has f called with each message b hands its driver, from then on.
func OnHand(b *Binding, f func(peer.ID, wire.Message)) { b.onHand.Store(&f) }

// Deliver has b take m from p, as its readers do.
func Deliver(b *Binding, p peer.ID, m wire.Message) error { return b.deliver(p, m) }

// KeptJoin is the payload's JOIN of p that b keeps for p's next link, if any.
func KeptJoin(b *Binding, p peer.ID) (wire.Join, bool) { return KeptJoinOf(b, p, seacast.TypePayload) }

// KeptJoinOf is type t's JOIN of p that b keeps for p's next link, if any.
func KeptJoinOf(b *Binding, p peer.ID, t seacast.TypeID) (wire.Join, bool) {
	b.jmu.Lock()
	defer b.jmu.Unlock()
	j, ok := b.joins[p][t]
	return j, ok
}

// Kept is what b keeps of p's messages while p has no link.
func Kept(b *Binding, p peer.ID) []wire.Message {
	b.jmu.Lock()
	defer b.jmu.Unlock()
	return slices.Clone(b.early[p])
}

// LinkFailed has b take p's messages as for a link whose sender failed.
func LinkFailed(b *Binding, p peer.ID) {
	s := &sender{dead: make(chan struct{})}
	close(s.dead)
	b.jmu.Lock()
	defer b.jmu.Unlock()
	b.linked[p] = s
}

// Linked reports whether, in b's view, b's driver has a link to p.
func Linked(b *Binding, p peer.ID) bool {
	b.jmu.Lock()
	defer b.jmu.Unlock()
	return b.linked[p] != nil
}

// DecodeFrom is what b's reader makes of op, read from p on a topic of type t.
func DecodeFrom(b *Binding, p peer.ID, t seacast.TypeID, op *pb.ObjectPieces) (wire.Message, bool, error) {
	return b.decode(p, t, op)
}

// EncodeTo is how b's sender writes m to p.
func EncodeTo(b *Binding, p peer.ID, m wire.Message) (*pb.ObjectPieces, seacast.TypeID, error) {
	return b.encode(p, m)
}

// SendOn sends msgs on p's link as the driver's writer does, with ctx; false if p has no link.
func SendOn(ctx context.Context, b *Binding, p peer.ID, msgs []wire.Message) (skipped []int, err error, ok bool) {
	b.mu.Lock()
	s := b.senders[p]
	b.mu.Unlock()
	if s == nil {
		return nil, nil, false
	}
	skipped, err = s.SendSkipping(ctx, msgs)
	return skipped, err, true
}

// DecodeEIP is what b's reader makes of op, read from p, in EIP-8529's format.
func DecodeEIP(b *Binding, p peer.ID, op *pb.ObjectPieces) ([]wire.Message, error) {
	return b.eip.decode(p, op)
}

// Closed has b take p's last connection as closed, as libp2p reports it.
func Closed(b *Binding, p peer.ID) {
	b.eip.mu.Lock()
	defer b.eip.mu.Unlock()
	b.eip.closes[p]++
}

// ClosedOn has b hear libp2p's notice that a connection to p closed, n saying what is left of p's.
func ClosedOn(b *Binding, n network.Network, p peer.ID) { b.eip.closed(n, p) }

// EventDecoded has b's driver report that the node decoded g.
func EventDecoded(b *Binding, g seacast.GroupID) {
	b.cfg.Driver.Events(seacast.NodeEvent{Kind: seacast.EventDecoded, Group: g})
}

// Sweep has b forget the groups that are no longer Live.
func Sweep(b *Binding) { b.eip.sweep() }

// Announcement is what a new link to p would carry first.
func Announcement(b *Binding, p peer.ID) []*pb.ObjectPieces { return b.eip.announcement(p) }

// SendDead sends msgs to p on a link whose sender failed before Waggle took anything: what a batch
// meets when its link dies while it queues.
func SendDead(b *Binding, p peer.ID, msgs []wire.Message) ([]int, error) {
	n := len(b.topicTypes)
	s := &sender{b: b, p: p, sent: make([]int, n), done: make([]int, n), streams: make([]context.Context, n),
		progress: make(chan struct{}, 1), dead: make(chan struct{})}
	s.die = sync.OnceFunc(func() { close(s.dead) })
	s.die()
	return s.SendSkipping(context.Background(), msgs)
}
