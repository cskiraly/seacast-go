package stream_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/stream"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
)

const chunks = 8

// net is n libp2p hosts on loopback TCP, each with a binding running, and what their nodes report.
type net struct {
	t     *testing.T
	hosts []host.Host
	bs    []*stream.Binding
	rec   *seacasttest.Record
}

func newNet(t *testing.T, n int) *net {
	nt := &net{t: t, rec: &seacasttest.Record{}}
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		wg.Wait()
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
		b := stream.New(h, stream.Config{Driver: driver.Config{Node: seacasttest.NodeConfig(),
			Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}},
			Events:   nt.rec.Events(i)}})
		nt.bs = append(nt.bs, b)
		wg.Go(func() { b.Run(ctx) })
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

// publish publishes group k at node src.
func (nt *net) publish(src int, k byte) seacast.GroupID {
	nt.t.Helper()
	shards := seacasttest.Payload(k, chunks)
	res, err := nt.bs[src].Driver().Publish(seacast.PublishInput{Shards: shards})
	if err != nil || res.Refused {
		nt.t.Fatalf("publish: %+v, %v", res, err)
	}
	return shards[0].Group
}

// await waits up to d for every node to complete g, then checks that each did exactly once.
func (nt *net) await(g seacast.GroupID, d time.Duration) {
	nt.t.Helper()
	n := len(nt.hosts)
	for end := time.Now().Add(d); time.Now().Before(end) && !nt.rec.AllCompleted(n, g); {
		time.Sleep(20 * time.Millisecond)
	}
	for i := range n {
		if k := nt.rec.Completed(i, g); k != 1 {
			nt.t.Errorf("node %d completed group %x… %d times, want 1", i, g[:4], k)
		}
	}
}

func (nt *net) noFaults() {
	nt.t.Helper()
	if f := nt.rec.Faults(); len(f) > 0 {
		nt.t.Errorf("faults: %v", f)
	}
}

// TestBindingDelivers publishes one group on a line and on a star of libp2p hosts, and every node
// completes it once, with no fault.
func TestBindingDelivers(t *testing.T) {
	for _, c := range []struct {
		name   string
		n, src int
		links  [][2]int
	}{
		{"line", 4, 0, [][2]int{{0, 1}, {1, 2}, {2, 3}}},
		{"star from a leaf", 5, 3, [][2]int{{0, 1}, {0, 2}, {0, 3}, {0, 4}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			nt := newNet(t, c.n)
			for _, l := range c.links {
				nt.connect(l[0], l[1])
			}
			deg := make([]int, c.n)
			for _, l := range c.links {
				deg[l[0]]++
				deg[l[1]]++
			}
			nt.settle(deg...)
			nt.await(nt.publish(c.src, 1), 10*time.Second)
			nt.noFaults()
		})
	}
}

// TestBindingRelinks closes and redials one connection of a line, and a group published after it
// still reaches the far end over the new link.
func TestBindingRelinks(t *testing.T) {
	nt := newNet(t, 3)
	nt.connect(0, 1)
	nt.connect(1, 2)
	nt.settle(1, 2, 1)
	nt.await(nt.publish(0, 1), 10*time.Second)
	nt.linked("before the close", 1, 2, 1)

	if err := nt.hosts[2].Network().ClosePeer(nt.hosts[1].ID()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	nt.linked("after the close", 1, 1, 0)
	nt.connect(2, 1)
	nt.settle(1, 2, 1)
	nt.await(nt.publish(0, 2), 10*time.Second)
	nt.noFaults()
}

// linked checks each node's count of linked peers.
func (nt *net) linked(when string, want ...int) {
	nt.t.Helper()
	for i, w := range want {
		if n := len(nt.bs[i].Peers()); n != w {
			nt.t.Errorf("%s: node %d has %d linked peers, want %d", when, i, n, w)
		}
	}
}

// settle waits up to 5 s until each node has its count of linked peers, then a little more for the
// links' JOINs and GRAFTs, which the node doesn't report.
func (nt *net) settle(want ...int) {
	nt.t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && !nt.hasLinked(want); {
		time.Sleep(20 * time.Millisecond)
	}
	nt.linked("settled", want...)
	time.Sleep(300 * time.Millisecond)
}

func (nt *net) hasLinked(want []int) bool {
	for i, w := range want {
		if len(nt.bs[i].Peers()) != w {
			return false
		}
	}
	return true
}

// outbound is host a's outbound stream of the binding's protocol to host b, or nil.
func (nt *net) outbound(a, b int) network.Stream {
	for _, c := range nt.hosts[a].Network().ConnsToPeer(nt.hosts[b].ID()) {
		for _, s := range c.GetStreams() {
			if s.Protocol() == stream.ProtocolID && s.Stat().Direction == network.DirOutbound {
				return s
			}
		}
	}
	return nil
}

// TestBindingOneWayReset resets one end's outbound stream of a link, as a failed write would, with
// the connection kept: both ends take the link down and bring it back with new streams, and a group
// published after it reaches every node.
func TestBindingOneWayReset(t *testing.T) {
	nt := newNet(t, 3)
	nt.connect(0, 1)
	nt.connect(1, 2)
	nt.settle(1, 2, 1)
	nt.await(nt.publish(0, 1), 10*time.Second)

	s01, s10 := nt.outbound(0, 1), nt.outbound(1, 0)
	if s01 == nil || s10 == nil {
		t.Fatalf("no outbound streams between nodes 0 and 1: %v, %v", s01, s10)
	}
	s01.Reset()
	renewed := func() bool {
		n01, n10 := nt.outbound(0, 1), nt.outbound(1, 0)
		return n01 != nil && n10 != nil && n01 != s01 && n10 != s10 && nt.hasLinked([]int{1, 2, 1})
	}
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && !renewed(); {
		time.Sleep(20 * time.Millisecond)
	}
	if !renewed() {
		t.Fatalf("the link between nodes 0 and 1 did not come back at both ends with new streams")
	}
	time.Sleep(300 * time.Millisecond)
	nt.await(nt.publish(0, 2), 10*time.Second)
	nt.noFaults()
}

// TestDoCallsPeers has a Do call Peers while the binding brings a link up: the node's goroutine is
// busy in the Do when the link comes, and the Do still returns.
func TestDoCallsPeers(t *testing.T) {
	nt := newNet(t, 2)
	started, done := make(chan struct{}), make(chan int, 1)
	go nt.bs[0].Driver().Do(func(*seacast.Node[peer.ID], time.Time) {
		close(started)
		time.Sleep(time.Second)
		done <- len(nt.bs[0].Peers())
	})
	<-started
	nt.connect(0, 1)
	select {
	case n := <-done:
		t.Logf("the Do saw %d linked peers", n)
	case <-time.After(5 * time.Second):
		t.Fatal("the Do did not return within 5 s")
	}
	nt.settle(1, 1)
}
