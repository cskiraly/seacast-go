package gossipsub_test

import (
	"context"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/gossipsub"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
)

const (
	chunks = 8
	topic  = "/seacast/test/payload"
)

// net is n libp2p hosts on loopback TCP, each with gossipsub and, unless it runs stock gossipsub,
// a driver as its hooks, its application subscribed to the payload's topic unless netOpts says not.
type net struct {
	t     *testing.T
	hosts []host.Host
	ds    []*gossipsub.Driver // nil at a stock host
	subs  []*pubsub.Subscription
	rec   *seacasttest.Record
}

func newNet(t *testing.T, n int) *net { return newNetWith(t, n, nil) }

// newNetWith is newNet with set, if not nil, given each driver's configuration before the driver
// is made.
func newNetWith(t *testing.T, n int, set func(*gossipsub.Config)) *net {
	return newMixedNet(t, n, set, nil)
}

// newMixedNet is newNetWith with each host that stock names running stock gossipsub, with the
// options stock gives it, and no driver.
func newMixedNet(t *testing.T, n int, set func(*gossipsub.Config), stock map[int][]pubsub.Option) *net {
	return newNetOpts(t, n, netOpts{set: set, stock: stock})
}

// netOpts is a net's options: set, stock as for newMixedNet, and the hosts whose application
// doesn't subscribe to the payload's topic.
type netOpts struct {
	set          func(*gossipsub.Config)
	stock        map[int][]pubsub.Option
	unsubscribed map[int]bool
}

// newNetOpts is newNet with o. An unsubscribed host's entry in subs is nil.
func newNetOpts(t *testing.T, n int, o netOpts) *net {
	set, stock := o.set, o.stock
	nt := &net{t: t, rec: &seacasttest.Record{}}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() {
		cancel()
		for _, h := range nt.hosts {
			h.Close()
		}
	})
	for i := range n {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
		if err != nil {
			t.Fatal(err)
		}
		nt.hosts = append(nt.hosts, h)
		opts, isStock := stock[i]
		var d *gossipsub.Driver
		if !isStock {
			cfg := gossipsub.Config{
				Node:     seacasttest.NodeConfig(),
				Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}},
				Topics:   map[seacast.TypeID]string{seacast.TypePayload: topic},
				KeyType:  seacast.TypePayload,
				Events:   nt.rec.Events(i),
			}
			if set != nil {
				set(&cfg)
			}
			d = gossipsub.New(cfg)
			opts = []pubsub.Option{pubsub.WithRouterHooks(d)}
		}
		ps, err := pubsub.NewGossipSub(ctx, h, append(unsigned(), opts...)...)
		if err != nil {
			t.Fatal(err)
		}
		nt.ds = append(nt.ds, d)
		if o.unsubscribed[i] {
			nt.subs = append(nt.subs, nil)
			continue
		}
		tp, err := ps.Join(topic)
		if err != nil {
			t.Fatal(err)
		}
		sub, err := tp.Subscribe()
		if err != nil {
			t.Fatal(err)
		}
		nt.subs = append(nt.subs, sub)
	}
	return nt
}

// connect has host a dial host b.
func (nt *net) connect(a, b int) {
	nt.t.Helper()
	hb := nt.hosts[b]
	if err := nt.hosts[a].Connect(nt.t.Context(), peer.AddrInfo{ID: hb.ID(), Addrs: hb.Addrs()}); err != nil {
		nt.t.Fatal(err)
	}
}

// A group published at one end of a line reaches the other end through the middle's driver.
func TestLine(t *testing.T) {
	nt := newNet(t, 3)
	nt.connect(0, 1)
	nt.connect(1, 2)
	time.Sleep(2 * time.Second)

	shards := seacasttest.Payload(1, chunks)
	res, err := nt.ds[0].Publish(t.Context(), seacast.PublishInput{Shards: shards})
	if err != nil || res.Refused {
		t.Fatalf("publish: %+v, %v", res, err)
	}
	g := shards[0].Group
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); {
		if nt.rec.Completed(1, g) > 0 && nt.rec.Completed(2, g) > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, i := range []int{1, 2} {
		if k := nt.rec.Completed(i, g); k != 1 {
			t.Errorf("node %d completed the group %d times, want 1", i, k)
		}
	}
	if f := nt.rec.Faults(); len(f) > 0 {
		t.Errorf("faults: %v", f)
	}
}

// awaitCompleted waits up to d for node i to complete g, and reports how many times it did.
func (nt *net) awaitCompleted(i int, g seacast.GroupID, d time.Duration) int {
	for end := time.Now().Add(d); time.Now().Before(end) && nt.rec.Completed(i, g) == 0; {
		time.Sleep(20 * time.Millisecond)
	}
	return nt.rec.Completed(i, g)
}

// A peer that joins the mesh after a group went by is offered it (join_push) and completes it.
func TestJoinPush(t *testing.T) {
	nt := newNetWith(t, 3, func(c *gossipsub.Config) { c.Node.JoinPush = true })
	nt.connect(0, 1)
	time.Sleep(2 * time.Second)

	shards := seacasttest.Payload(2, chunks)
	res, err := nt.ds[0].Publish(t.Context(), seacast.PublishInput{Shards: shards})
	if err != nil || res.Refused {
		t.Fatalf("publish: %+v, %v", res, err)
	}
	g := shards[0].Group
	if k := nt.awaitCompleted(1, g, 10*time.Second); k != 1 {
		t.Fatalf("node 1 completed the group %d times, want 1", k)
	}

	nt.connect(2, 1)
	if k := nt.awaitCompleted(2, g, 5*time.Second); k != 1 {
		t.Fatalf("node 2, connected after the group, completed it %d times, want 1", k)
	}
	if f := nt.rec.Faults(); len(f) > 0 {
		t.Errorf("faults: %v", f)
	}
}

// A group crosses a host that runs stock gossipsub, with no driver: to that host each chunk is an
// ordinary message, which it delivers to its application and forwards.
func TestStockRelay(t *testing.T) {
	altair := func(m *pb.Message) string {
		id := gossipsub.AltairID(m.GetTopic(), m.GetData(), false)
		return string(id[:])
	}
	nt := newMixedNet(t, 3, nil, map[int][]pubsub.Option{1: {
		pubsub.WithMessageSignaturePolicy(pubsub.StrictNoSign),
		pubsub.WithMessageIdFn(altair),
	}})
	got := make(chan []byte, 4*chunks)
	go func() {
		for {
			m, err := nt.subs[1].Next(t.Context())
			if err != nil {
				return
			}
			select {
			case got <- m.GetData():
			case <-t.Context().Done():
				return
			}
		}
	}()
	nt.connect(0, 1)
	nt.connect(1, 2)
	time.Sleep(2 * time.Second)

	shards := seacasttest.Payload(3, chunks)
	res, err := nt.ds[0].Publish(t.Context(), seacast.PublishInput{Shards: shards})
	if err != nil || res.Refused {
		t.Fatalf("publish: %+v, %v", res, err)
	}
	g := shards[0].Group
	if k := nt.awaitCompleted(2, g, 10*time.Second); k != 1 {
		t.Errorf("node 2, behind the stock host, completed the group %d times, want 1", k)
	}
	time.Sleep(500 * time.Millisecond)
	n, distinct := 0, map[string]bool{}
	for len(got) > 0 {
		distinct[string(<-got)] = true
		n++
	}
	if n != chunks || len(distinct) != chunks {
		t.Errorf("the stock host's application got %d messages, %d distinct, want %d of each", n, len(distinct), chunks)
	}
	if f := nt.rec.Faults(); len(f) > 0 {
		t.Errorf("faults: %v", f)
	}
}

// unsigned is the routers' signing policy, as on Ethereum's networks: a chunk carries no signature,
// sequence number or source, and the router refuses one that does before the driver sees it.
func unsigned() []pubsub.Option {
	return []pubsub.Option{pubsub.WithMessageSignaturePolicy(pubsub.StrictNoSign), pubsub.WithNoAuthor()}
}
