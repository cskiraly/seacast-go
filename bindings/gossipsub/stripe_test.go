package gossipsub_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/gossipsub"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
)

// stripeParams is a mesh of at most 3: node 0, which every other node dials, accepts GRAFTs only
// below Dhi, and its own heartbeat grafts only below Dlo.
func stripeParams() pubsub.GossipSubParams {
	p := pubsub.DefaultGossipSubParams()
	p.D, p.Dlo, p.Dhi, p.Dscore, p.Dout = 2, 1, 3, 1, 0
	return p
}

// sourcePushes runs 8 drivers on loopback TCP, every node dialing those before it, so that node 0's
// links are all inbound and its mesh never exceeds Dhi. Node 0, with stripe as given, publishes one
// group of 8 chunks at SourceR 2; it returns, per peer, the chunks node 0 wrote to it as its own
// pushes.
func sourcePushes(t *testing.T, stripe bool) map[peer.ID]int {
	const n = 8
	ctx, cancel := context.WithCancel(t.Context())
	var hosts []host.Host
	t.Cleanup(func() {
		cancel()
		for _, h := range hosts {
			h.Close()
		}
	})
	var mu sync.Mutex
	pushes := map[peer.ID]int{}
	var ds []*gossipsub.Driver
	for i := range n {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
		if err != nil {
			t.Fatal(err)
		}
		hosts = append(hosts, h)
		cfg := gossipsub.Config{
			Node:     seacasttest.NodeConfig(),
			Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}},
			Topics:   map[seacast.TypeID]string{seacast.TypePayload: topic},
			KeyType:  seacast.TypePayload,
		}
		if i == 0 {
			cfg.Stripe = stripe
			cfg.Written = func(to peer.ID, cs []gossipsub.WrittenChunk) {
				mu.Lock()
				defer mu.Unlock()
				for _, c := range cs {
					if c.Marks&seacast.MarkPush != 0 && c.Marks&seacast.MarkRepair == 0 {
						pushes[to]++
					}
				}
			}
		}
		d := gossipsub.New(cfg)
		ps, err := pubsub.NewGossipSub(ctx, h, append(unsigned(), pubsub.WithGossipSubParams(stripeParams()),
			pubsub.WithRouterHooks(d))...)
		if err != nil {
			t.Fatal(err)
		}
		tp, err := ps.Join(topic)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tp.Subscribe(); err != nil {
			t.Fatal(err)
		}
		ds = append(ds, d)
		for _, ha := range hosts[:i] {
			if err := h.Connect(t.Context(), peer.AddrInfo{ID: ha.ID(), Addrs: ha.Addrs()}); err != nil {
				t.Fatal(err)
			}
		}
	}
	time.Sleep(2 * time.Second)
	res, err := ds[0].Publish(t.Context(), seacast.PublishInput{Shards: seacasttest.Payload(1, chunks)})
	if err != nil || res.Refused {
		t.Fatalf("publish: %+v, %v", res, err)
	}
	time.Sleep(2 * time.Second)
	mu.Lock()
	defer mu.Unlock()
	out := map[peer.ID]int{}
	for p, k := range pushes {
		out[p] = k
	}
	return out
}

// TestStripe: a source whose mesh holds at most 3 of its 7 peers pushes its own chunks to more than
// 3 of them with Stripe, every peer subscribed to the topic being in its pool, and to at most 3
// without it, its pool being the mesh. SourceR is 2: with Stripe every chunk goes to two peers;
// without, to as many as the mesh has, up to two.
func TestStripe(t *testing.T) {
	for _, stripe := range []bool{false, true} {
		got := sourcePushes(t, stripe)
		total := 0
		for _, k := range got {
			total += k
		}
		t.Logf("Stripe %v: own pushes to %d peers, %d in all: %v", stripe, len(got), total, got)
		if stripe && total != 2*chunks || !stripe && (total < chunks || total > 2*chunks) {
			t.Errorf("Stripe %v: %d own pushes written, want 2 × %d with it, %d to 2 × %d without",
				stripe, total, chunks, chunks, chunks)
		}
		switch dhi := stripeParams().Dhi; {
		case stripe && len(got) <= dhi:
			t.Errorf("Stripe on: own pushes reached %d peers, want more than the mesh's %d", len(got), dhi)
		case !stripe && len(got) > dhi:
			t.Errorf("Stripe off: own pushes reached %d peers, more than the mesh's %d", len(got), dhi)
		}
	}
}
