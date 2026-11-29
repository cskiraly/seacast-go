package gossipsub_test

import (
	"context"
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

const (
	chunks = 8
	topic  = "/seacast/test/payload"
)

// net is n libp2p hosts on loopback TCP, each with gossipsub and a driver as its hooks, its
// application subscribed to the payload's topic.
type net struct {
	t     *testing.T
	hosts []host.Host
	ds    []*gossipsub.Driver
	rec   *seacasttest.Record
}

func newNet(t *testing.T, n int) *net {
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
		d := gossipsub.New(gossipsub.Config{
			Node:     seacasttest.NodeConfig(),
			Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}},
			Topics:   map[seacast.TypeID]string{seacast.TypePayload: topic},
			KeyType:  seacast.TypePayload,
			Events:   nt.rec.Events(i),
		})
		ps, err := pubsub.NewGossipSub(ctx, h, pubsub.WithRouterHooks(d))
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
		nt.hosts = append(nt.hosts, h)
		nt.ds = append(nt.ds, d)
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
