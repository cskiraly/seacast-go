package gossipsub

import (
	"errors"
	"slices"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
)

// RefuseFull has d's next n writes refused as by a full queue, before they reach the router.
func RefuseFull(d *Driver, n int) {
	set := make(chan struct{})
	d.h.Do(func() {
		send := d.h.Send
		d.send = func(p peer.ID, rpc *pubsub.RPC, urgent bool, done func(error)) error {
			if n > 0 {
				n--
				return pubsub.ErrQueueFull
			}
			return send(p, rpc, urgent, done)
		}
		close(set)
	})
	<-set
}

// ErrTestWrite is the error of a write FailWrites fails.
var ErrTestWrite = errors.New("gossipsub: test write failed")

// FailWrites has d's next n writes to p fail before they reach the router: refused at once, or, when
// late, taken and then reported failed.
func FailWrites(d *Driver, p peer.ID, n int, late bool) {
	set := make(chan struct{})
	d.h.Do(func() {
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
		close(set)
	})
	<-set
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
	runs := make(chan bool, 1)
	m.h.Do(func() { runs <- slices.Contains(m.drivers, d) })
	return <-runs
}
