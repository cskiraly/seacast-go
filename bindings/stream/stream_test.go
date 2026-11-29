package stream_test

import (
	"context"
	"errors"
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
	time.Sleep(500 * time.Millisecond) // a second completion would come in this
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

// settle waits up to 5 s until each node has its count of linked peers, then one heartbeat
// (seacasttest.NodeConfig's 700 ms) and a little more for the links' JOINs and GRAFTs, which the
// node doesn't report.
func (nt *net) settle(want ...int) {
	nt.t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && !nt.hasLinked(want); {
		time.Sleep(20 * time.Millisecond)
	}
	nt.linked("settled", want...)
	time.Sleep(time.Second)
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

	conn := nt.hosts[0].Network().ConnsToPeer(nt.hosts[1].ID())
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
	if c := nt.hosts[0].Network().ConnsToPeer(nt.hosts[1].ID()); len(c) != 1 || len(conn) != 1 || c[0] != conn[0] {
		t.Errorf("the connection changed: %v, then %v", conn, c)
	}
	time.Sleep(300 * time.Millisecond)
	nt.await(nt.publish(0, 2), 10*time.Second)
	nt.noFaults()
}

// TestDoCallsPeers has a Do call Peers while the binding brings a link up: the node's goroutine is
// busy in the Do, which polls Peers until the link shows, so the link's LinkUp waits for the Do. The
// Do sees the link and returns. A binding that holds what Peers takes across LinkUp hangs here, and
// the test fails on its timeout.
func TestDoCallsPeers(t *testing.T) {
	nt := newNet(t, 2)
	started, done := make(chan struct{}), make(chan bool, 1)
	go nt.bs[0].Driver().Do(func(*seacast.Node[peer.ID], time.Time) {
		close(started)
		end := time.Now().Add(5 * time.Second)
		for len(nt.bs[0].Peers()) == 0 && time.Now().Before(end) {
			time.Sleep(10 * time.Millisecond)
		}
		done <- len(nt.bs[0].Peers()) == 1
	})
	<-started
	nt.connect(0, 1)
	select {
	case saw := <-done:
		if !saw {
			t.Fatal("the Do never saw the link")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the Do did not return within 10 s")
	}
	nt.settle(1, 1)
}

// streams counts host a's streams of the protocol with host b, outbound and inbound, but skip.
func (nt *net) streams(a, b int, skip network.Stream) (out, in int) {
	for _, c := range nt.hosts[a].Network().ConnsToPeer(nt.hosts[b].ID()) {
		for _, s := range c.GetStreams() {
			if s.Protocol() != stream.ProtocolID || (skip != nil && s.ID() == skip.ID()) {
				continue
			}
			if s.Stat().Direction == network.DirOutbound {
				out++
			} else {
				in++
			}
		}
	}
	return out, in
}

// TestPeerReopens has node 1's host open a second stream of the protocol to node 0 by hand, beside
// its binding's: node 0 takes it as node 1's current stream (§2.1), ends the link, and both
// bindings settle at one link each way, with one stream of the binding each way on each host. The
// hand-opened stream is reset; node 1's muxer still lists it, unread, so it is counted apart.
func TestPeerReopens(t *testing.T) {
	nt := newNet(t, 2)
	nt.connect(0, 1)
	nt.settle(1, 1)
	nt.await(nt.publish(0, 1), 10*time.Second)
	conn := nt.hosts[0].Network().ConnsToPeer(nt.hosts[1].ID())

	extra, err := nt.hosts[1].NewStream(t.Context(), nt.hosts[0].ID(), stream.ProtocolID)
	if err != nil {
		t.Fatal(err)
	}
	defer extra.Reset()
	// The host negotiates a stream lazily, at its first write: one frame of a kind this version
	// doesn't define, which the reader skips (§1.1).
	if _, err := extra.Write([]byte{0x02, 0x09, 0x00}); err != nil {
		t.Fatal(err)
	}
	one := func() bool {
		for _, ab := range [][2]int{{0, 1}, {1, 0}} {
			if out, in := nt.streams(ab[0], ab[1], extra); out != 1 || in != 1 {
				return false
			}
		}
		return nt.hasLinked([]int{1, 1})
	}
	time.Sleep(500 * time.Millisecond)
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && !one(); {
		time.Sleep(20 * time.Millisecond)
	}
	if !one() {
		o01, i01 := nt.streams(0, 1, extra)
		o10, i10 := nt.streams(1, 0, extra)
		t.Fatalf("not one stream each way: node 0 has %d out, %d in; node 1 has %d out, %d in; peers %d, %d",
			o01, i01, o10, i10, len(nt.bs[0].Peers()), len(nt.bs[1].Peers()))
	}
	if c := nt.hosts[0].Network().ConnsToPeer(nt.hosts[1].ID()); len(c) != 1 || len(conn) != 1 || c[0] != conn[0] {
		t.Errorf("the connection changed: %v, then %v", conn, c)
	}
	_ = extra.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := extra.Read(make([]byte, 1)); !errors.Is(err, network.ErrReset) {
		t.Errorf("the hand-opened stream: %v, want a reset", err)
	}
	time.Sleep(time.Second)
	nt.await(nt.publish(0, 2), 10*time.Second)
	nt.noFaults()
}
