package gossipsub

import (
	"errors"
	"fmt"
	"slices"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
)

// loopWait bounds how long a test helper waits for its call to run on a router's loop.
const loopWait = time.Minute

// onLoop runs f on h's router's loop, after the calls queued there before, and returns its
// result. It panics if the router stops before f has run, or if the loop hasn't run f within
// loopWait, so that a test waiting on a stuck or stopped router fails with this helper's stack
// rather than hanging.
func onLoop[T any](h *pubsub.HookHandle, f func() T) T {
	out := make(chan T, 1)
	h.Do(func() { out <- f() })
	select {
	case v := <-out:
		return v
	case <-h.Done():
		select {
		case v := <-out:
			return v
		default:
			panic("gossipsub: the router stopped before a test's call ran on its loop")
		}
	case <-time.After(loopWait):
		panic(fmt.Sprintf("gossipsub: a test's call did not run on the router's loop within %v", loopWait))
	}
}

// RefuseFull has d's next n writes refused as by a full queue, before they reach the router.
func RefuseFull(d *Driver, n int) {
	onLoop(d.h, func() struct{} {
		send := d.h.Send
		d.send = func(p peer.ID, rpc *pubsub.RPC, urgent bool, done func(error)) error {
			if n > 0 {
				n--
				return pubsub.ErrQueueFull
			}
			return send(p, rpc, urgent, done)
		}
		return struct{}{}
	})
}

// ErrTestWrite is the error of a write FailWrites fails.
var ErrTestWrite = errors.New("gossipsub: test write failed")

// FailWrites has d's next n writes to p fail before they reach the router: refused at once, or, when
// late, taken and then reported failed.
func FailWrites(d *Driver, p peer.ID, n int, late bool) {
	onLoop(d.h, func() struct{} {
		send := d.send
		d.send = func(to peer.ID, rpc *pubsub.RPC, urgent bool, done func(error)) error {
			if to != p || n == 0 {
				return send(to, rpc, urgent, done)
			}
			n--
			if !late {
				return ErrTestWrite
			}
			go done(ErrTestWrite)
			return nil
		}
		return struct{}{}
	})
}

// Runs says whether m runs d: read on the router's loop once the router has attached m, after the
// calls queued on it before.
func Runs(m *Mux, d *Driver) bool {
	m.mu.Lock()
	select {
	case <-m.attached:
		m.mu.Unlock()
	default:
		defer m.mu.Unlock()
		return slices.Contains(m.drivers, d)
	}
	return onLoop(m.h, func() bool { return slices.Contains(m.drivers, d) })
}

// RouterAttached reports whether a router has attached d.
func RouterAttached(d *Driver) bool {
	select {
	case <-d.attached:
		return true
	default:
		return false
	}
}

// OnLoop is what a publish's pool reads, from within Do: the number of peers subscribed to topic
// whose link is up, and topic's mesh.
func OnLoop(d *Driver, topic string) (linked int, mesh []peer.ID) {
	for _, p := range d.h.Peers(topic) {
		if d.links[p] != nil {
			linked++
		}
	}
	return linked, d.h.Mesh(topic)
}

// Mesh is topic's mesh at d's router, read on the router's loop.
func Mesh(d *Driver, topic string) []peer.ID {
	return onLoop(d.h, func() []peer.ID { return d.h.Mesh(topic) })
}

// Idle reports whether d has nothing to write: read on the router's loop, after the writes each
// earlier event started, no link has a write out or one the router refused, and no report of a
// write waits. The driver starts a write whenever its writer has a batch, so an idle driver's
// queues hold nothing writable.
func Idle(d *Driver) bool {
	return onLoop(d.h, func() bool {
		d.mu.Lock()
		waiting := len(d.reports) > 0
		d.mu.Unlock()
		for _, lk := range d.links {
			if lk.busy || lk.held != nil {
				return false
			}
		}
		return !waiting
	})
}
