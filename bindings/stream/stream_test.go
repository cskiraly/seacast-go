package stream_test

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	msmux "github.com/multiformats/go-multistream"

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
	return newNetWith(t, n, nil)
}

// newNetWith is newNet with set, if not nil, given each binding's host and configuration before
// the binding is made; the binding runs on the host set returns.
func newNetWith(t *testing.T, n int, set func(i int, h host.Host, c *stream.Config) host.Host) *net {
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
		cfg := stream.Config{Driver: driver.Config{Node: seacasttest.NodeConfig(),
			Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}},
			Events:   nt.rec.Events(i)}}
		bh := host.Host(h)
		if set != nil {
			bh = set(i, h, &cfg)
		}
		b := stream.New(bh, cfg)
		nt.bs = append(nt.bs, b)
		wg.Go(func() { b.Run(ctx) })
	}
	return nt
}

// deadline is when a test that waits for an event gives up: the test's own deadline less 5 s to
// report, or a minute from now without one. Under load an event comes late, but it comes.
func deadline(t *testing.T) time.Time {
	if d, ok := t.Deadline(); ok {
		return d.Add(-5 * time.Second)
	}
	return time.Now().Add(time.Minute)
}

// waitFor polls cond until it holds, and fails the test at deadline: it waits for an event, not for
// a time.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := deadline(t); !cond(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("%s did not come before the test's deadline", what)
		}
	}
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
	res, err := nt.bs[src].Driver().Publish(context.Background(), seacast.PublishInput{Shards: shards})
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
// the test fails at its deadline.
//
// The peer is a bare host that takes the binding's stream and writes nothing. A binding there would
// link too and write its JOIN, which node 0's reader hands the node under lmu. Node 0's connect
// takes lmu before the link shows, so the link would wait for the Do, and the Do for the link: lmu
// waits for the node by design, and only what Peers takes must not.
//
// The Do calls Peers on a goroutine of its own and gives up at the deadline: a binding that hangs
// here fails the test by name, and its Do returns, which frees the link and the test's cleanup.
func TestDoCallsPeers(t *testing.T) {
	nt := newNet(t, 1)
	bare, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bare.Close() })
	bare.SetStreamHandler(stream.ProtocolID, func(s network.Stream) {
		_, _ = io.Copy(io.Discard, s)
		s.Reset()
	})
	end := deadline(t)
	started, done := make(chan struct{}), make(chan bool, 1)
	go nt.bs[0].Driver().Do(context.Background(), func(*seacast.Node[peer.ID], time.Time) {
		close(started)
		k := peersBy(nt.bs[0], end)
		for ; k == 0 && time.Now().Before(end); k = peersBy(nt.bs[0], end) {
			time.Sleep(10 * time.Millisecond)
		}
		done <- k == 1
	})
	select {
	case <-started:
	case <-time.After(time.Until(end)):
		t.Fatal("the Do did not start before the test's deadline")
	}
	if err := nt.hosts[0].Connect(t.Context(), peer.AddrInfo{ID: bare.ID(), Addrs: bare.Addrs()}); err != nil {
		t.Fatal(err)
	}
	select {
	case saw := <-done:
		if !saw {
			t.Fatal("the Do never saw the link")
		}
	case <-time.After(time.Until(end) + time.Second):
		t.Fatal("the Do did not return before the test's deadline")
	}
}

// peersBy is the number of b's linked peers, or -1 if Peers doesn't answer by end. It calls Peers on
// a goroutine of its own, so that a Peers that waits for the node can't hold its caller past end.
func peersBy(b *stream.Binding, end time.Time) int {
	c := make(chan int, 1)
	go func() { c <- len(b.Peers()) }()
	select {
	case k := <-c:
		return k
	case <-time.After(time.Until(end)):
		return -1
	}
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

// oneEachWay waits up to d until two nodes have one link and one stream of the binding each way,
// skip apart, and fails the test if they don't.
func (nt *net) oneEachWay(skip network.Stream, d time.Duration) {
	nt.t.Helper()
	one := func() bool {
		for _, ab := range [][2]int{{0, 1}, {1, 0}} {
			if out, in := nt.streams(ab[0], ab[1], skip); out != 1 || in != 1 {
				return false
			}
		}
		return nt.hasLinked([]int{1, 1})
	}
	for end := time.Now().Add(d); time.Now().Before(end) && !one(); {
		time.Sleep(20 * time.Millisecond)
	}
	if !one() {
		o01, i01 := nt.streams(0, 1, skip)
		o10, i10 := nt.streams(1, 0, skip)
		nt.t.Fatalf("not one stream each way: node 0 has %d out, %d in; node 1 has %d out, %d in; peers %d, %d",
			o01, i01, o10, i10, len(nt.bs[0].Peers()), len(nt.bs[1].Peers()))
	}
}

// openExtra has host a open a stream of the protocol to host b by hand and write one frame of a
// kind this version doesn't define, which the reader skips (§1.1): the host negotiates a stream
// lazily, at its first write.
func (nt *net) openExtra(a, b int) network.Stream {
	nt.t.Helper()
	s, err := nt.hosts[a].NewStream(nt.t.Context(), nt.hosts[b].ID(), stream.ProtocolID)
	if err != nil {
		nt.t.Fatal(err)
	}
	nt.t.Cleanup(func() { s.Reset() })
	if _, err := s.Write([]byte{0x02, 0x09, 0x00}); err != nil {
		nt.t.Fatal(err)
	}
	return s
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

	extra := nt.openExtra(1, 0)
	time.Sleep(500 * time.Millisecond)
	nt.oneEachWay(extra, 2*stream.DefaultRelinkDelay+5*time.Second)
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

// TestReopenWaits has node 1's host open a second stream of the protocol by hand, as in
// TestPeerReopens, with RelinkDelay 2 s at both nodes: node 0 ends the link and opens its new
// outbound stream only after RelinkDelay, so a peer's reopens can't drive link endings faster
// than that. The bindings then settle at one stream each way and deliver a group.
func TestReopenWaits(t *testing.T) {
	const delay = 2 * time.Second
	nt := newNetWith(t, 2, func(_ int, h host.Host, c *stream.Config) host.Host {
		c.RelinkDelay = delay
		return h
	})
	nt.connect(0, 1)
	nt.settle(1, 1)
	extra := nt.openExtra(1, 0)
	time.Sleep(800 * time.Millisecond)
	if out, _ := nt.streams(0, 1, extra); out != 0 {
		t.Fatalf("node 0 has %d outbound streams to node 1 800 ms after the reopen, want none before RelinkDelay", out)
	}
	nt.oneEachWay(extra, 2*delay+5*time.Second)
	time.Sleep(time.Second)
	nt.await(nt.publish(0, 1), 10*time.Second)
	nt.noFaults()
}

// gated is a host whose first NewStream waits until release is closed, if release isn't nil. With
// refuse that call fails as a refusal of the protocol, and with always every call does; the other
// calls open streams as the host does.
type gated struct {
	host.Host
	refuse, always   bool
	calls            atomic.Int32
	entered, release chan struct{}
	// retry, when set, is sent the time of the second NewStream, which then waits for retryGo.
	retry   chan time.Time
	retryGo chan struct{}
	// first, when set, is closed once the first NewStream returns, with its error in firstErr; and
	// firstReset once the binding resets the stream it opened.
	first, firstReset chan struct{}
	firstErr          error

	mu       sync.Mutex
	arrivals []time.Time // when each inbound stream reached the binding's handler
}

// SetStreamHandler notes when each inbound stream reaches handler, the binding's.
func (h *gated) SetStreamHandler(pid protocol.ID, handler network.StreamHandler) {
	h.Host.SetStreamHandler(pid, func(s network.Stream) {
		h.mu.Lock()
		h.arrivals = append(h.arrivals, time.Now())
		h.mu.Unlock()
		handler(s)
	})
}

// lastArrival is when the latest inbound stream reached the binding's handler.
func (h *gated) lastArrival() time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.arrivals[len(h.arrivals)-1]
}

// watchedReset is a stream that closes reset when it is reset.
type watchedReset struct {
	network.Stream
	once  *sync.Once
	reset chan struct{}
}

func (s watchedReset) Reset() error {
	s.once.Do(func() { close(s.reset) })
	return s.Stream.Reset()
}

func (h *gated) NewStream(ctx context.Context, p peer.ID, pids ...protocol.ID) (network.Stream, error) {
	n := h.calls.Add(1)
	if n == 1 && h.release != nil {
		close(h.entered)
		select {
		case <-h.release:
		case <-ctx.Done():
		}
	}
	if n == 2 && h.retry != nil {
		h.retry <- time.Now()
		select {
		case <-h.retryGo:
		case <-ctx.Done():
		}
	}
	if h.always || (n == 1 && h.refuse) {
		return nil, msmux.ErrNotSupported[protocol.ID]{Protos: pids}
	}
	s, err := h.Host.NewStream(ctx, p, pids...)
	if n == 1 && h.first != nil {
		h.firstErr = err
		if err == nil {
			s = watchedReset{Stream: s, once: &sync.Once{}, reset: h.firstReset}
		}
		close(h.first)
	}
	return s, err
}

// newGated makes a gated host whose first NewStream waits for release.
func newGated(refuse bool) *gated {
	return &gated{refuse: refuse, entered: make(chan struct{}), release: make(chan struct{})}
}

// wait waits for the gated host's first NewStream to start.
func (h *gated) wait(t *testing.T) {
	t.Helper()
	select {
	case <-h.entered:
	case <-time.After(time.Until(deadline(t))):
		t.Fatal("node 0 opened no stream before the test's deadline")
	}
}

// at0 has node 0's binding run on g, with RelinkDelay d at both nodes.
func at0(g *gated, d time.Duration) func(int, host.Host, *stream.Config) host.Host {
	return func(i int, h host.Host, c *stream.Config) host.Host {
		c.RelinkDelay = d
		if i == 0 {
			g.Host = h
			return g
		}
		return h
	}
}

// arrived waits until node 1's link is up and its stream has reached node 0's host, and node 0's
// handler has taken it.
func (nt *net) arrived() {
	nt.t.Helper()
	id1 := nt.hosts[1].ID()
	waitFor(nt.t, "node 1's stream, taken at node 0", func() bool {
		_, in := nt.streams(0, 1, nil)
		return in == 1 && len(nt.bs[1].Peers()) == 1 && nt.bs[0].Took(id1)
	})
}

// TestRefusedOpenRetried holds node 0's first open to node 1 while node 1's link comes up and its
// stream reaches node 0, then has the open fail as a refusal of the protocol. Node 1 has shown it
// speaks the protocol, so node 0 opens again after RelinkDelay and both links come up.
func TestRefusedOpenRetried(t *testing.T) {
	g := newGated(true)
	nt := newNetWith(t, 2, at0(g, 500*time.Millisecond))
	nt.connect(0, 1)
	g.wait(t)
	nt.arrived()
	close(g.release)
	nt.settle(1, 1)
	nt.await(nt.publish(0, 1), 10*time.Second)
	nt.noFaults()
}

// TestRefusalRetriedOnce has node 0's host refuse every open while node 1's link stays up: node 0
// tries again once for node 1's stream, not every RelinkDelay.
func TestRefusalRetriedOnce(t *testing.T) {
	g := &gated{always: true}
	nt := newNetWith(t, 2, at0(g, 300*time.Millisecond))
	nt.connect(0, 1)
	time.Sleep(3 * time.Second)
	if n := g.calls.Load(); n > 3 {
		t.Errorf("node 0 opened %d streams in 3 s, want at most 3", n)
	}
	if len(nt.bs[1].Peers()) != 1 {
		t.Errorf("node 1 lists %d peers, want 1", len(nt.bs[1].Peers()))
	}
}

// TestCrossedOpenWaits holds node 0's first open while a second stream opened by hand on node 1's
// host ends the link, and releases it once node 0 has counted the ending: the open succeeds, node 0
// drops the stream it opened across the ending (it resets it), and opens again only RelinkDelay
// after the ending, timed from when the second stream reached node 0's handler, just before the
// binding counts the ending. (The ending's own relink finds the open pending, or the drop arms
// another.) The test holds that second open: until it goes, node 0 has no outbound stream to
// node 1. The opens it holds may take until the test's deadline (OpenTimeout). The binding counts
// the ending after the stream's arrival, so a reopen early by less than the handler's delay between
// the two would pass: the test logs that delay, the time from the arrival until it saw the count.
func TestCrossedOpenWaits(t *testing.T) {
	const delay = time.Second
	g := newGated(false)
	g.retry, g.retryGo = make(chan time.Time, 1), make(chan struct{})
	g.first, g.firstReset = make(chan struct{}), make(chan struct{})
	nt := newNetWith(t, 2, func(i int, h host.Host, c *stream.Config) host.Host {
		c.OpenTimeout = time.Until(deadline(t))
		return at0(g, delay)(i, h, c)
	})
	nt.connect(0, 1)
	g.wait(t)
	nt.arrived()
	id1 := nt.hosts[1].ID()
	ends := nt.bs[0].EndsOf(id1)
	extra := nt.openExtra(1, 0)
	waitFor(t, "node 0's count of the ending", func() bool { return nt.bs[0].EndsOf(id1) > ends })
	ended := g.lastArrival()
	t.Logf("the ending's count was seen %v after the stream's arrival", time.Since(ended))
	close(g.release)
	for _, w := range []struct {
		ch   chan struct{}
		what string
	}{{g.first, "node 0's first open"}, {g.firstReset, "node 0's reset of its first open's stream"}} {
		select {
		case <-w.ch:
		case <-time.After(time.Until(deadline(t))):
			t.Fatalf("%s did not come before the test's deadline", w.what)
		}
		if g.firstErr != nil {
			t.Fatalf("node 0's first open failed: %v; want it to succeed, and its stream dropped as crossed", g.firstErr)
		}
	}
	var at time.Time
	select {
	case at = <-g.retry:
	case <-time.After(time.Until(deadline(t))):
		t.Fatal("node 0 did not open again before the test's deadline")
	}
	if gap := at.Sub(ended); gap < delay {
		t.Errorf("node 0 opened again %v after the ending, want RelinkDelay (%v) at least", gap, delay)
	}
	if out, _ := nt.streams(0, 1, extra); out != 0 {
		t.Fatalf("node 0 has %d outbound streams to node 1 while its second open is held, want none", out)
	}
	close(g.retryGo)
	nt.oneEachWay(extra, time.Until(deadline(t)))
	nt.await(nt.publish(0, 1), time.Until(deadline(t)))
	nt.noFaults()
}

// TestEndsForgottenAfterOpen holds node 0's first open while node 0's host closes its connection to
// node 1: once the open fails, node 0's binding keeps no count of node 1's link endings.
func TestEndsForgottenAfterOpen(t *testing.T) {
	g := newGated(false)
	nt := newNetWith(t, 2, at0(g, 300*time.Millisecond))
	nt.connect(0, 1)
	g.wait(t)
	if err := nt.hosts[0].Network().ClosePeer(nt.hosts[1].ID()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond) // the disconnect is handled while the open is held
	close(g.release)
	for end := time.Now().Add(2 * time.Second); time.Now().Before(end) && nt.bs[0].Ends() > 0; {
		time.Sleep(20 * time.Millisecond)
	}
	if k := nt.bs[0].Ends(); k != 0 {
		t.Errorf("node 0 counts endings of %d peers, want none", k)
	}
}

// TestEndsForgotten closes node 0's connection to node 1 once their link is up: node 0's binding
// keeps no count of node 1's link endings after the link went down.
func TestEndsForgotten(t *testing.T) {
	nt := newNet(t, 2)
	nt.connect(0, 1)
	nt.settle(1, 1)
	if err := nt.hosts[0].Network().ClosePeer(nt.hosts[1].ID()); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && len(nt.bs[0].Peers()) > 0; {
		time.Sleep(20 * time.Millisecond)
	}
	for end := time.Now().Add(2 * time.Second); time.Now().Before(end) && nt.bs[0].Ends() > 0; {
		time.Sleep(20 * time.Millisecond)
	}
	if k := nt.bs[0].Ends(); k != 0 || len(nt.bs[0].Peers()) != 0 {
		t.Errorf("node 0 counts endings of %d peers and lists %d, want none", k, len(nt.bs[0].Peers()))
	}
}
