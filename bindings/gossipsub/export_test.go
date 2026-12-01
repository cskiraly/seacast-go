package gossipsub

import (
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
