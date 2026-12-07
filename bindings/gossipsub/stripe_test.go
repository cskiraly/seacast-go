package gossipsub_test

import (
	"context"
	"maps"
	"slices"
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
// group of 8 chunks at SourceR 2, on its router's loop, at the first look that finds every peer
// subscribed with its link up and a mesh: the pool its pushes are planned from. Once node 0 has
// nothing left to write, it returns, per peer, how often node 0 wrote each chunk to it as its own
// push, and the mesh at the publish. The publish queues every push at once, so all of them are
// written by then; a later write on a timer is a repair or an offer, not counted.
func sourcePushes(t *testing.T, stripe bool) (map[peer.ID]map[uint32]int, []peer.ID) {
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
	pushes := map[peer.ID]map[uint32]int{}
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
						if pushes[to] == nil {
							pushes[to] = map[uint32]int{}
						}
						pushes[to][c.Index]++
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
	in := seacast.PublishInput{Shards: seacasttest.Payload(1, chunks)}
	var res seacast.PublishResult
	var mesh []peer.ID
	published := false
	waitFor(t, "node 0's links to every peer, their subscriptions and a mesh", func() bool {
		err := ds[0].Do(t.Context(), func(nd *seacast.Node[peer.ID], now time.Time) {
			if linked, m := gossipsub.OnLoop(ds[0], topic); linked == n-1 && len(m) > 0 {
				res, mesh, published = nd.Publish(now, in), m, true
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		return published
	})
	if res.Refused || res.PeersAdmitted == 0 { // the fields the released core v0.7.0 has too
		t.Fatalf("publish: %+v", res)
	}
	waitFor(t, "node 0's last write", func() bool { return gossipsub.Idle(ds[0]) })
	mu.Lock()
	defer mu.Unlock()
	out := map[peer.ID]map[uint32]int{}
	for p, byIndex := range pushes {
		out[p] = maps.Clone(byIndex)
	}
	return out, mesh
}

// waitFor polls cond until it holds, and fails the test at its deadline (less 5 s to report, or a
// minute without one): it waits for an event, not for a time.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	end := time.Now().Add(time.Minute)
	if d, ok := t.Deadline(); ok {
		end = d.Add(-5 * time.Second)
	}
	for !cond() {
		if time.Now().After(end) {
			t.Fatalf("%s did not come before the test's deadline", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestStripe: a source whose mesh holds at most 3 of its 7 peers pushes its own chunks to more than
// 3 of them with Stripe, every peer subscribed to the topic being in its pool, and to at most 3
// without it, its pool being the mesh. SourceR is 2: with Stripe each chunk goes to two peers;
// without, to as many of the mesh at the publish as there are, up to two, and only to those. No peer
// gets a chunk twice.
func TestStripe(t *testing.T) {
	for _, stripe := range []bool{false, true} {
		got, mesh := sourcePushes(t, stripe)
		t.Logf("Stripe %v: own pushes to %d peers, mesh %v: %v", stripe, len(got), mesh, got)
		peersOf := map[uint32]int{} // per chunk, the peers it was pushed to
		for p, byIndex := range got {
			for i, k := range byIndex {
				if k != 1 {
					t.Errorf("Stripe %v: chunk %d written %d times to %s, want once", stripe, i, k, p)
				}
				peersOf[i]++
			}
			if !stripe && !slices.Contains(mesh, p) {
				t.Errorf("Stripe off: own pushes to %s, outside the mesh at the publish", p)
			}
		}
		want := min(len(mesh), 2)
		if stripe {
			want = 2
		}
		for i := range uint32(chunks) {
			if k := peersOf[i]; k != want {
				t.Errorf("Stripe %v: chunk %d pushed to %d peers, want %d", stripe, i, k, want)
			}
		}
		switch dhi := stripeParams().Dhi; {
		case stripe && len(got) <= dhi:
			t.Errorf("Stripe on: own pushes reached %d peers, want more than the mesh's %d", len(got), dhi)
		case !stripe && len(got) > dhi:
			t.Errorf("Stripe off: own pushes reached %d peers, more than the mesh's %d", len(got), dhi)
		}
	}
}
