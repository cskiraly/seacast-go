package waggle_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	wlibp2p "github.com/sukunrt/go-waggle/libp2p"
	"github.com/sukunrt/go-waggle/pb"
	gw "github.com/sukunrt/go-waggle/waggle"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
	"github.com/cskiraly/seacast-go/wire"
)

// TestEncodeDecode takes each message the node sends through one ObjectPieces and back, and checks
// the fields seacast-bindings.md §3 fixes.
func TestEncodeDecode(t *testing.T) {
	g := seacasttest.Payload(0, 1)[0].Group
	var bits wire.Bits
	bits.Set(0)
	bits.Set(5)
	chunk := seacasttest.Payload(0, 1)[0]
	for _, c := range []struct {
		name  string
		m     wire.Message
		group bool
	}{
		{"join", wire.Join{ObjectType: seacast.TypePayload, ForkDigest: [4]byte{1, 2, 3, 4}, Duty: seacast.DutyForward, Colours: 1}, false},
		{"graft", wire.Graft{ObjectType: seacast.TypePayload, Direction: seacast.DirectionBoth, Answer: true}, false},
		{"prune", wire.Prune{ObjectType: seacast.TypePayload, Direction: seacast.DirectionOut}, false},
		{"have", wire.Have{Group: g, Bits: bits, Offer: true}, true},
		{"want", wire.Want{Group: g, Bits: bits, Probe: true}, true},
		{"chunk", chunk, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			enc, err := wire.Encode(c.m)
			if err != nil {
				t.Fatal(err)
			}
			op, typ, err := waggle.Encode(c.m)
			if err != nil {
				t.Fatal(err)
			}
			if typ != seacast.TypePayload {
				t.Errorf("type %d, want the payload's", typ)
			}
			wantID := []byte{0x00}
			if c.group {
				wantID = []byte(g)
			}
			if !bytes.Equal(op.GetObjectID(), wantID) || (c.group && len(op.GetObjectID()) != wire.GroupIDLen) {
				t.Errorf("objectID %x, want %x", op.GetObjectID(), wantID)
			}
			if _, isChunk := c.m.(wire.Chunk); isChunk {
				if !bytes.Equal(op.GetPiecesMetadata(), []byte{0x06}) || !bytes.Equal(op.GetPieces(), enc[1:]) {
					t.Errorf("chunk: metadata %x, pieces %d bytes; want 06 and the %d bytes after the kind",
						op.GetPiecesMetadata(), len(op.GetPieces()), len(enc)-1)
				}
			} else if !bytes.Equal(op.GetPiecesMetadata(), enc) || len(op.GetPieces()) != 0 {
				t.Errorf("metadata %x, pieces %x; want the encoded message %x and none", op.GetPiecesMetadata(),
					op.GetPieces(), enc)
			}

			m, err := waggle.Decode(seacast.TypePayload, op)
			if err != nil {
				t.Fatal(err)
			}
			if ch, isChunk := c.m.(wire.Chunk); isChunk {
				got := m.(wire.Chunk)
				if got.Group != ch.Group || got.Index != ch.Index || !bytes.Equal(got.Data, ch.Data) ||
					!bytes.Equal(got.Proof, ch.Proof) || !bytes.Equal(got.Header, ch.Header) ||
					!bytes.Equal(got.Context, ch.Context) {
					t.Errorf("decoded %+v, want %+v", got, ch)
				}
			} else if !reflect.DeepEqual(m, c.m) {
				t.Errorf("decoded %+v, want %+v", m, c.m)
			}

			if _, err := waggle.Decode(seacast.TypePayload+1, op); !errors.Is(err, waggle.ErrMismatch) {
				t.Errorf("on another type's topic: %v, want ErrMismatch", err)
			}
			other := &pb.ObjectPieces{ObjectID: []byte{0x01}, PiecesMetadata: op.PiecesMetadata, Pieces: op.Pieces}
			if c.group {
				other.ObjectID = []byte(seacasttest.Payload(1, 1)[0].Group)
			}
			if _, err := waggle.Decode(seacast.TypePayload, other); !errors.Is(err, waggle.ErrMismatch) {
				t.Errorf("another objectID: %v, want ErrMismatch", err)
			}
		})
	}
	op, _, err := waggle.Encode(chunk)
	if err != nil {
		t.Fatal(err)
	}
	op.PiecesMetadata = append(op.PiecesMetadata, 0)
	if _, err := waggle.Decode(seacast.TypePayload, op); !errors.Is(err, wire.ErrViolation) {
		t.Errorf("a chunk's metadata past the kind: %v, want ErrViolation", err)
	}
}

const chunks = 8

// net is n libp2p hosts on loopback TCP, each with a Waggle and a binding on it, and what their
// nodes report.
type net struct {
	t     *testing.T
	hosts []host.Host
	bs    []*waggle.Binding
	rec   *seacasttest.Record

	violations atomic.Int32 // what the bindings reported to Config.Violation
}

func newNet(t *testing.T, n int) *net { return newNetWith(t, n, nil) }

// newNetWith is newNet with set changing node i's waggle.Config first, if set is not nil.
func newNetWith(t *testing.T, n int, set func(i int, c *waggle.Config)) *net {
	return newNetOn(t, n, set, nil)
}

// newNetOn is newNetWith with node i's binding run on wrap's host, if wrap is not nil.
func newNetOn(t *testing.T, n int, set func(i int, c *waggle.Config), wrap func(i int, h host.Host) host.Host) *net {
	nt := &net{t: t, rec: &seacasttest.Record{}}
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	var stops []func()
	var ws []*gw.Waggle
	t.Cleanup(func() {
		cancel()
		wg.Wait()
		for _, stop := range stops {
			stop()
		}
		for _, w := range ws {
			w.Close()
		}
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
		w := gw.NewWaggle()
		w.Start()
		ws = append(ws, w)
		stop, err := wlibp2p.ConfigureHost(w, h)
		if err != nil {
			t.Fatal(err)
		}
		stops = append(stops, stop)
		cfg := waggle.Config{Driver: driver.Config{Node: seacasttest.NodeConfig(),
			Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}},
			Events:   nt.rec.Events(i)},
			Violation: func(peer.ID, error) { nt.violations.Add(1) }}
		if set != nil {
			set(i, &cfg)
		}
		bh := host.Host(h)
		if wrap != nil {
			bh = wrap(i, h)
		}
		b, err := waggle.New(bh, w, cfg)
		if err != nil {
			t.Fatal(err)
		}
		nt.bs = append(nt.bs, b)
		wg.Go(func() { b.Run(ctx) })
	}
	return nt
}

func (nt *net) connect(a, b int) {
	nt.t.Helper()
	hb := nt.hosts[b]
	if err := nt.hosts[a].Connect(nt.t.Context(), peer.AddrInfo{ID: hb.ID(), Addrs: hb.Addrs()}); err != nil {
		nt.t.Fatal(err)
	}
}

func (nt *net) publish(src int, k byte) seacast.GroupID {
	nt.t.Helper()
	shards := seacasttest.Payload(k, chunks)
	res, err := nt.bs[src].Driver().Publish(context.Background(), seacast.PublishInput{Shards: shards})
	if err != nil || res.Refused {
		nt.t.Fatalf("publish: %+v, %v", res, err)
	}
	return shards[0].Group
}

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
	if v := nt.violations.Load(); v > 0 {
		nt.t.Errorf("%d violations", v)
	}
}

// TestBindingDelivers publishes one group on a line and on a star of libp2p hosts over Waggle, and
// every node completes it once, with no fault.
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
	nt.keptJoins("before the close", true)

	if err := nt.hosts[2].Network().ClosePeer(nt.hosts[1].ID()); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && !nt.hasLinked([]int{1, 1, 0}); {
		time.Sleep(20 * time.Millisecond)
	}
	nt.linked("after the close", 1, 1, 0)
	nt.keptJoins("after the close", false)
	nt.connect(2, 1)
	nt.settle(1, 2, 1)
	nt.await(nt.publish(0, 2), 10*time.Second)
	nt.noFaults()
}

// keptJoins checks, within 5 s, whether nodes 1 and 2 each keep the other's JOIN for a next link.
func (nt *net) keptJoins(when string, want bool) {
	nt.t.Helper()
	pairs := [][2]int{{1, 2}, {2, 1}}
	kept := func(c [2]int) bool { _, ok := waggle.KeptJoin(nt.bs[c[0]], nt.hosts[c[1]].ID()); return ok }
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if kept(pairs[0]) == want && kept(pairs[1]) == want {
			break
		}
	}
	for _, c := range pairs {
		if got := kept(c); got != want {
			nt.t.Errorf("%s: node %d keeps node %d's JOIN: %v, want %v", when, c[0], c[1], got, want)
		}
	}
}

// TestKeptWhileUnlinked: what a peer with no link, or with a failed sender, sends is kept in order,
// within driver.EarlyFrames and driver.EarlyPeers. Its last JOIN that the node would take is kept
// apart, past those bounds too, and not among the messages; a JOIN of another fork digest is not
// kept as its last. The watch forgets both for a peer not connected.
func TestKeptWhileUnlinked(t *testing.T) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	w := gw.NewWaggle()
	w.Start()
	defer w.Close()
	node := seacasttest.NodeConfig()
	b, err := waggle.New(h, w, waggle.Config{Poll: 10 * time.Millisecond, Driver: driver.Config{Node: node,
		Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}}}})
	if err != nil {
		t.Fatal(err)
	}
	ours := wire.Join{ObjectType: seacast.TypePayload, ForkDigest: node.ForkDigest, Colours: node.RelationParams.M}
	other := ours
	other.ForkDigest[0]++
	chunk := func(i int) wire.Message { return wire.Chunk{Group: wire.GroupID("g"), Index: uint32(i)} }
	deliver := func(p peer.ID, m wire.Message) { // b does not run yet: its driver takes nothing
		errc := make(chan error, 1)
		go func() { errc <- waggle.Deliver(b, p, m) }()
		select {
		case err := <-errc:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a message went to the driver, though its peer has no link")
		}
	}
	for _, m := range []wire.Message{ours, chunk(0), other} {
		deliver("a", m)
	}
	if j, ok := waggle.KeptJoin(b, "a"); !ok || !reflect.DeepEqual(j, ours) {
		t.Errorf("a's kept JOIN is %v (%v), want %v: a JOIN of another fork digest is not kept", j, ok, ours)
	}
	if got, want := waggle.Kept(b, "a"), []wire.Message{chunk(0), other}; !reflect.DeepEqual(got, want) {
		t.Errorf("kept of a: %v, want %v: the JOIN the node takes is kept apart", got, want)
	}
	for i := range driver.EarlyFrames {
		deliver("a", chunk(1+i))
	}
	if n := len(waggle.Kept(b, "a")); n != driver.EarlyFrames {
		t.Errorf("%d of a's messages kept, want %d", n, driver.EarlyFrames)
	}
	later := ours
	later.Duty++
	deliver("a", later)
	if j, _ := waggle.KeptJoin(b, "a"); !reflect.DeepEqual(j, later) {
		t.Errorf("a's kept JOIN is %v, want the later %v", j, later)
	}
	for _, m := range waggle.Kept(b, "a") {
		if reflect.DeepEqual(m, ours) || reflect.DeepEqual(m, later) {
			t.Errorf("a JOIN the node takes, %v, is among a's kept messages, where it would follow the later one", m)
		}
	}
	waggle.LinkFailed(b, "d")
	deliver("d", chunk(0))
	if got := waggle.Kept(b, "d"); !reflect.DeepEqual(got, []wire.Message{chunk(0)}) {
		t.Errorf("kept of d, whose sender failed: %v, want its chunk", got)
	}
	for i := range driver.EarlyPeers {
		deliver(peer.ID(fmt.Sprint("p", i)), chunk(0))
	}
	last := peer.ID(fmt.Sprint("p", driver.EarlyPeers-1))
	deliver(last, ours)
	if got := waggle.Kept(b, last); len(got) != 0 {
		t.Errorf("the peer past EarlyPeers has %v kept, want nothing", got)
	}
	if _, ok := waggle.KeptJoin(b, last); !ok {
		t.Error("the JOIN of the peer past EarlyPeers is not kept")
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); b.Run(ctx) }()
	defer func() { cancel(); <-done }()
	gone := func() bool { _, ok := waggle.KeptJoin(b, "a"); return !ok && len(waggle.Kept(b, "a")) == 0 }
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && !gone(); {
		time.Sleep(10 * time.Millisecond)
	}
	if !gone() {
		t.Error("the watch kept a's JOIN or messages, though a is not connected")
	}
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

// sweeps is a host whose Network counts the binding's calls of Peers: the watch makes one at the
// start of each look.
type sweeps struct {
	host.Host
	n *atomic.Int32
}

func (h sweeps) Network() network.Network { return sweptNet{h.Host.Network(), h.n} }

type sweptNet struct {
	network.Network
	n *atomic.Int32
}

func (s sweptNet) Peers() []peer.ID {
	s.n.Add(1)
	return s.Network.Peers()
}

// deadline is when a test that waits for an event gives up: the test's own deadline less 5 s to
// report, or a minute from now without one.
func deadline(t *testing.T) time.Time {
	if d, ok := t.Deadline(); ok {
		return d.Add(-5 * time.Second)
	}
	return time.Now().Add(time.Minute)
}

// TestDoCallsPeers has a Do call Peers while the binding brings a link up: the node's goroutine is
// busy in the Do, which polls Peers until the link shows, so the link's LinkUp waits for the Do.
// Meanwhile node 2, connected to node 0 before, publishes. Node 1 connects only once node 0's
// driver is being handed a message of node 2's (the publish's, or another such as a JOIN: every
// delivery waits for the node's goroutine), and the watch has looked at the peers twice since, so
// that one whole look met the delivery. The Do sees the link and returns. A binding that holds
// what Peers takes across LinkUp, or waits for a delivery before it looks at the peers again,
// hangs here, and the test fails at its deadline. The Do calls Peers on a goroutine of its own and
// gives up at the deadline, so that its return frees the binding and the test's cleanup. The links
// are waited for until the deadline, not for set times.
func TestDoCallsPeers(t *testing.T) {
	var looks atomic.Int32
	nt := newNetOn(t, 3, nil, func(i int, h host.Host) host.Host {
		if i == 0 {
			return sweeps{h, &looks}
		}
		return h
	})
	end := deadline(t)
	nt.connect(0, 2)
	nt.linkedBy(end, 1, 0, 1)
	started, done := make(chan struct{}), make(chan bool, 1)
	go nt.bs[0].Driver().Do(context.Background(), func(*seacast.Node[peer.ID], time.Time) {
		close(started)
		k := peersBy(nt.bs[0], end)
		for ; k >= 0 && k < 2 && time.Now().Before(end); k = peersBy(nt.bs[0], end) {
			time.Sleep(10 * time.Millisecond)
		}
		done <- k == 2
	})
	select {
	case <-started:
	case <-time.After(time.Until(end)):
		t.Fatal("the Do did not start before the test's deadline")
	}
	handed, id2 := make(chan struct{}), nt.hosts[2].ID()
	var once sync.Once
	waggle.OnHand(nt.bs[0], func(p peer.ID, _ wire.Message) {
		if p == id2 {
			once.Do(func() { close(handed) })
		}
	})
	nt.publish(2, 1)
	select {
	case <-handed:
	case <-time.After(time.Until(end)):
		t.Fatal("node 0's driver was handed nothing of node 2's during the Do")
	}
	for since := looks.Load(); looks.Load() < since+2; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("node 0's watch did not look at the peers twice while the delivery waited")
		}
	}
	nt.connect(0, 1)
	select {
	case saw := <-done:
		if !saw {
			t.Fatal("the Do never saw the link")
		}
	case <-time.After(time.Until(end) + time.Second):
		t.Fatal("the Do did not return before the test's deadline")
	}
	nt.linkedBy(end, 2, 1, 1)
}

// linkedBy waits until each node has its count of linked peers, and fails the test at end.
func (nt *net) linkedBy(end time.Time, want ...int) {
	nt.t.Helper()
	for !nt.hasLinked(want) {
		if time.Now().After(end) {
			nt.linked("at the deadline", want...)
			nt.t.FailNow()
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// peersBy is the number of b's linked peers, or -1 if Peers doesn't answer by end. It calls Peers on
// a goroutine of its own, so that a Peers that waits for the node can't hold its caller past end.
func peersBy(b *waggle.Binding, end time.Time) int {
	c := make(chan int, 1)
	go func() { c <- len(b.Peers()) }()
	select {
	case k := <-c:
		return k
	case <-time.After(time.Until(end)):
		return -1
	}
}

// twoTypes runs the payload and the column.
type twoTypes struct{}

func (twoTypes) Type(t seacast.TypeID) (seacast.ObjectType, bool) {
	return seacasttest.PayloadType{N: chunks}, t == seacast.TypePayload || t == seacast.TypeColumn
}

// TestNewRefuses checks that New refuses types that disagree: Types and the Registry on a type, a type
// twice, an attached type not among the types, a type package wire can't encode left unattached (or
// attached to nil), and a Driver.Node.LoneType that isn't Types' one type.
func TestNewRefuses(t *testing.T) {
	reg := seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}}
	both := []seacast.TypeID{seacast.TypePayload, seacast.TypeColumn}
	for _, c := range []struct {
		name     string
		types    []seacast.TypeID
		reg      seacast.Registry
		attached map[seacast.TypeID]waggle.Attached
		ok       bool
	}{
		{"the payload", nil, reg, nil, true},
		{"the payload, named", []seacast.TypeID{seacast.TypePayload}, reg, nil, true},
		{"the column", []seacast.TypeID{seacast.TypeColumn}, reg, nil, false},
		{"both", both, reg, nil, false},
		{"a Registry of both", nil, twoTypes{}, nil, false},
		{"both, with a Registry of both", both, twoTypes{}, nil, true},
		{"a type twice", []seacast.TypeID{seacast.TypePayload, seacast.TypePayload}, reg, nil, false},
		{"both, the column attached", both, twoTypes{}, map[seacast.TypeID]waggle.Attached{seacast.TypeColumn: nil}, true},
		{"an attached type not run", nil, reg, map[seacast.TypeID]waggle.Attached{seacast.TypeColumn: nil}, false},
		{"no type", []seacast.TypeID{}, nil, nil, false},
		{"both, without a Registry", both, nil, nil, false},
		{"the column alone, with a Registry of it", []seacast.TypeID{seacast.TypeColumn}, columnOnly{}, nil, false},
		{"the payload and the aggregates, unattached", []seacast.TypeID{seacast.TypePayload, typeAggregate}, bothTypes{}, nil, false},
		{"the payload and the aggregates, attached", []seacast.TypeID{seacast.TypePayload, typeAggregate}, bothTypes{},
			map[seacast.TypeID]waggle.Attached{typeAggregate: newTagged()}, true},
		{"the payload and the aggregates, attached to nil", []seacast.TypeID{seacast.TypePayload, typeAggregate}, bothTypes{},
			map[seacast.TypeID]waggle.Attached{typeAggregate: nil}, false},
		// The rows have a chunk kind of package wire's, as the columns do: they run unattached.
		{"the payload and the rows, unattached", []seacast.TypeID{seacast.TypePayload, seacast.TypeRow},
			typeSet{seacast.TypePayload, seacast.TypeRow}, nil, true},
		{"the aggregates alone, attached, with relations", []seacast.TypeID{typeAggregate}, aggregatesOnly{},
			map[seacast.TypeID]waggle.Attached{typeAggregate: newTagged()}, false},
	} {
		_, err := waggle.New(nil, nil, waggle.Config{Types: c.types, Attached: c.attached,
			Driver: driver.Config{Node: seacasttest.NodeConfig(), Registry: c.reg}})
		if c.ok && err != nil || !c.ok && !errors.Is(err, waggle.ErrTypes) {
			t.Errorf("%s: %v", c.name, err)
		}
	}
	_, err := waggle.New(nil, nil, waggle.Config{Types: both, Split: waggle.SplitUrgent,
		Driver: driver.Config{Node: seacasttest.NodeConfig(), Registry: twoTypes{}}})
	if !errors.Is(err, waggle.ErrSplit) {
		t.Errorf("a control topic with both types: %v, want ErrSplit", err)
	}
	// Without relations, the payload alone runs under each Split and builds no gate, as before several
	// types ran, and so do the aggregates alone, attached, whose Registry runs them: the node takes
	// every link as joined on them (seacast.Config.LoneType), and Driver.Node.LoneType may name them.
	// The aggregates alone without a Registry, with one that doesn't run them (none yet, unlike the
	// payload's) or runs another type too, unattached or attached to nil, or with a LoneType of another
	// type; a cell type alone whose type projects, its cells filling the other's groups; both types;
	// and the payload with a LoneType are refused. A cell type alone whose type doesn't project runs.
	// A Registry without the payload, which registers it later, still runs it.
	push := seacasttest.NodeConfig()
	push.Relations = false
	pushLone := push
	pushLone.LoneType = typeAggregate
	pushOther := push
	pushOther.LoneType = 5
	aggs := []seacast.TypeID{typeAggregate}
	tag := func() map[seacast.TypeID]waggle.Attached {
		return map[seacast.TypeID]waggle.Attached{typeAggregate: newTagged()}
	}
	for _, split := range []waggle.Split{waggle.SplitNone, waggle.SplitControl, waggle.SplitUrgent} {
		b, err := waggle.New(nil, nil, waggle.Config{Split: split, Driver: driver.Config{Node: push, Registry: reg}})
		if err != nil || waggle.Gated(b) {
			t.Errorf("the payload without relations, Split %d: %v, gated %v", split, err, err == nil && waggle.Gated(b))
		}
		for name, node := range map[string]seacast.Config{"": push, ", LoneType named": pushLone} {
			b, err = waggle.New(nil, nil, waggle.Config{Types: aggs, Split: split, Attached: tag(),
				Driver: driver.Config{Node: node, Registry: aggregatesOnly{}}})
			if err != nil || waggle.Gated(b) {
				t.Errorf("the aggregates alone, attached%s, without relations, Split %d: %v, gated %v", name, split, err,
					err == nil && waggle.Gated(b))
			}
		}
		for _, cell := range []seacast.TypeID{seacast.TypeColumn, seacast.TypeRow} {
			b, err = waggle.New(nil, nil, waggle.Config{Types: []seacast.TypeID{cell}, Split: split,
				Driver: driver.Config{Node: push, Registry: loneCell{cell, false}}})
			if err != nil || waggle.Gated(b) {
				t.Errorf("cell type %d alone, not projecting, without relations, Split %d: %v, gated %v", cell, split, err,
					err == nil && waggle.Gated(b))
			}
		}
		for name, c := range map[string]waggle.Config{
			"the aggregates alone, without a Registry":             {Types: aggs, Attached: tag(), Driver: driver.Config{Node: push}},
			"the aggregates alone, with a Registry of the payload": {Types: aggs, Attached: tag(), Driver: driver.Config{Node: push, Registry: reg}},
			"the aggregates alone, with a Registry of no type":     {Types: aggs, Attached: tag(), Driver: driver.Config{Node: push, Registry: noTypes{}}},
			"the aggregates alone, with a Registry of both":        {Types: aggs, Attached: tag(), Driver: driver.Config{Node: push, Registry: bothTypes{}}},
			"the aggregates alone, LoneType 5":                     {Types: aggs, Attached: tag(), Driver: driver.Config{Node: pushOther, Registry: aggregatesOnly{}}},
			// The aggregates have no chunk kind of package wire's: they go only attached.
			"the aggregates alone, unattached":      {Types: aggs, Driver: driver.Config{Node: push, Registry: aggregatesOnly{}}},
			"the aggregates alone, attached to nil": {Types: aggs, Attached: map[seacast.TypeID]waggle.Attached{typeAggregate: nil}, Driver: driver.Config{Node: push, Registry: aggregatesOnly{}}},
			"the column alone, projecting":          {Types: []seacast.TypeID{seacast.TypeColumn}, Driver: driver.Config{Node: push, Registry: loneCell{seacast.TypeColumn, true}}},
			"the rows alone, projecting":            {Types: []seacast.TypeID{seacast.TypeRow}, Driver: driver.Config{Node: push, Registry: loneCell{seacast.TypeRow, true}}},
			"the payload, LoneType 3":               {Driver: driver.Config{Node: pushLone, Registry: reg}},
			"both":                                  {Types: both, Driver: driver.Config{Node: push, Registry: twoTypes{}}},
		} {
			c.Split = split
			if _, err := waggle.New(nil, nil, c); !errors.Is(err, waggle.ErrTypes) {
				t.Errorf("%s without relations, Split %d: %v, want ErrTypes", name, split, err)
			}
		}
	}
	if _, err := waggle.New(nil, nil, waggle.Config{Driver: driver.Config{Node: seacasttest.NodeConfig(), Registry: columnOnly{}}}); !errors.Is(err, waggle.ErrTypes) {
		t.Errorf("the payload with a Registry of the column: %v, want ErrTypes", err)
	}
	relLone := seacasttest.NodeConfig()
	relLone.LoneType = typeAggregate // refused by New, before NewNode's panic
	if _, err := waggle.New(nil, nil, waggle.Config{Driver: driver.Config{Node: relLone, Registry: reg}}); !errors.Is(err, waggle.ErrTypes) {
		t.Errorf("the payload with relations and LoneType 3: %v, want ErrTypes", err)
	}
	if _, err := waggle.New(nil, nil, waggle.Config{Driver: driver.Config{Node: seacasttest.NodeConfig(), Registry: noTypes{}}}); err != nil {
		t.Errorf("the payload with a Registry that has no type yet: %v", err)
	}
	if _, err := waggle.New(nil, nil, waggle.Config{Types: both, Driver: driver.Config{Node: seacasttest.NodeConfig(), Registry: columnOnly{}}}); !errors.Is(err, waggle.ErrTypes) {
		t.Errorf("both with a Registry of the column alone: %v, want ErrTypes", err)
	}
}

// typeSet runs its types, each a payload type of `chunks` chunks.
type typeSet []seacast.TypeID

func (s typeSet) Type(t seacast.TypeID) (seacast.ObjectType, bool) {
	return seacasttest.PayloadType{N: chunks}, slices.Contains(s, t)
}

// noTypes runs no type yet.
type noTypes struct{}

func (noTypes) Type(seacast.TypeID) (seacast.ObjectType, bool) { return nil, false }

// lateRegistry runs the payload once registered is set, as a Registry filled in after New.
type lateRegistry struct{ registered *atomic.Bool }

func (r lateRegistry) Type(t seacast.TypeID) (seacast.ObjectType, bool) {
	if t != seacast.TypePayload || !r.registered.Load() {
		return nil, false
	}
	return seacasttest.PayloadType{N: chunks}, true
}

// TestPayloadRegisteredAfterNew: a node whose Registry runs no type at New, and the payload once the
// node runs, takes a link and completes a group of the payload, as before the binding ran several
// types.
func TestPayloadRegisteredAfterNew(t *testing.T) {
	var registered atomic.Bool
	nt := newNetWith(t, 2, func(i int, c *waggle.Config) {
		if i == 1 {
			c.Driver.Registry = lateRegistry{&registered}
		}
	})
	registered.Store(true)
	nt.connect(0, 1)
	nt.settle(1, 1)
	nt.await(nt.publish(0, 1), 10*time.Second)
	nt.noFaults()
}

// growing runs the payload, and the column too once column is set.
type growing struct{ column *atomic.Bool }

func (r growing) Type(t seacast.TypeID) (seacast.ObjectType, bool) {
	return seacasttest.PayloadType{N: chunks}, t == seacast.TypePayload || t == seacast.TypeColumn && r.column.Load()
}

// TestRegistryGainsATypeInNew: a payload node whose Registry gains the column during New, after its
// check (here from TopicName), runs the payload alone: it sends no JOIN of the column, which has no
// topic, and keeps its link and delivers.
func TestRegistryGainsATypeInNew(t *testing.T) {
	var column atomic.Bool
	nt := newNetWith(t, 2, func(i int, c *waggle.Config) {
		if i == 0 {
			c.Driver.Registry = growing{&column}
			c.TopicName = func(t seacast.TypeID) string {
				column.Store(true)
				return waggle.DefaultTopicName(t)
			}
		}
	})
	nt.connect(0, 1)
	nt.settle(1, 1)
	nt.await(nt.publish(0, 1), 10*time.Second)
	nt.await(nt.publish(1, 2), 10*time.Second)
	nt.linked("after", 1, 1)
	nt.noFaults()
}

// columnOnly runs the column alone.
type columnOnly struct{}

func (columnOnly) Type(t seacast.TypeID) (seacast.ObjectType, bool) {
	return seacasttest.PayloadType{N: chunks}, t == seacast.TypeColumn
}

// loneCell runs one cell type, of custCells cells a group, whose type projects when projects is set.
type loneCell struct {
	t        seacast.TypeID
	projects bool
}

func (r loneCell) Type(t seacast.TypeID) (seacast.ObjectType, bool) {
	pt := seacasttest.PayloadType{N: custCells}
	if r.projects {
		return projectingCell{pt}, t == r.t
	}
	return pt, t == r.t
}

// projectingCell is a cell type that projects (R4): the cell at index i of column c fills column c
// at i and row i at c, whichever of the two is its own group.
type projectingCell struct{ seacasttest.PayloadType }

func (projectingCell) Project(c seacast.Chunk) []seacast.Projection {
	k, own, i := c.Group.Key(), c.Group.Index(), c.Index
	col := seacast.Projection{Group: seacast.NewGroupID(seacast.TypeColumn, k, uint16(i)), Index: uint32(own)}
	row := seacast.Projection{Group: seacast.NewGroupID(seacast.TypeRow, k, uint16(i)), Index: uint32(own)}
	if c.Group.Type() == seacast.TypeColumn {
		return []seacast.Projection{{Group: c.Group, Index: i}, row}
	}
	return []seacast.Projection{col, {Group: c.Group, Index: i}}
}

// TestBindingLoneColumn runs the column alone on nodes without relations, on a line of three libp2p
// hosts over Waggle, with a column type that doesn't project: a column published at one end reaches
// the other, each node completes it once, with no fault, and each node has its peers linked at the
// end (a link that went down and came back between the checks also passes). (New refuses a column
// type that projects: its cells fill rows, which such a node has no topic for.)
func TestBindingLoneColumn(t *testing.T) {
	nt := newNetWith(t, 3, func(i int, cfg *waggle.Config) {
		cfg.Types = []seacast.TypeID{seacast.TypeColumn}
		cfg.Driver.Node.Relations = false
		cfg.Driver.Registry = loneCell{seacast.TypeColumn, false}
	})
	nt.connect(0, 1)
	nt.connect(1, 2)
	nt.settle(1, 2, 1)
	cs := colGroup(0)
	if res, err := nt.bs[0].Driver().Publish(context.Background(), seacast.PublishInput{Shards: cs}); err != nil || res.Refused {
		t.Fatalf("publish the column: %+v, %v", res, err)
	}
	nt.await(cs[0].Group, 10*time.Second)
	nt.noFaults()
	nt.linked("after", 1, 2, 1)
}

// TestEncodeOwnsObjectID changes one encoded JOIN's objectID, and the next JOIN's is still 0x00.
func TestEncodeOwnsObjectID(t *testing.T) {
	j := wire.Join{ObjectType: seacast.TypePayload, ForkDigest: [4]byte{1, 2, 3, 4}, Duty: seacast.DutyForward, Colours: 1}
	op, _, err := waggle.Encode(j)
	if err != nil {
		t.Fatal(err)
	}
	op.ObjectID[0] = 0x7f
	op, _, err = waggle.Encode(j)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(op.GetObjectID(), []byte{0x00}) {
		t.Errorf("the next JOIN's objectID is %x, want 00", op.GetObjectID())
	}
	if _, err := waggle.Decode(seacast.TypePayload, op); err != nil {
		t.Errorf("the next JOIN: %v", err)
	}
}

// TestDecodeBounds checks that a message longer than a frame is a violation whatever its kind, a
// short one of an unknown kind is skipped, and that ErrMismatch is a violation.
func TestDecodeBounds(t *testing.T) {
	long := &pb.ObjectPieces{ObjectID: []byte{0x00}, PiecesMetadata: append([]byte{0x09}, make([]byte, wire.MaxFrameLen)...)}
	if _, err := waggle.Decode(seacast.TypePayload, long); !errors.Is(err, wire.ErrViolation) {
		t.Errorf("an unknown kind past MaxFrameLen: %v, want ErrViolation", err)
	}
	short := &pb.ObjectPieces{ObjectID: []byte{0x00}, PiecesMetadata: []byte{0x09, 0x01}}
	if _, err := waggle.Decode(seacast.TypePayload, short); !errors.Is(err, wire.ErrUnknownKind) {
		t.Errorf("a short unknown kind: %v, want ErrUnknownKind", err)
	}
	if !errors.Is(waggle.ErrMismatch, wire.ErrViolation) {
		t.Errorf("ErrMismatch is not a violation")
	}
	pieced := &pb.ObjectPieces{ObjectID: []byte{0x00}, PiecesMetadata: []byte{0x09}, Pieces: make([]byte, 100)}
	if _, err := waggle.Decode(seacast.TypePayload, pieced); !errors.Is(err, wire.ErrUnknownKind) {
		t.Errorf("an unknown kind with pieces: %v, want ErrUnknownKind", err)
	}
	split := &pb.ObjectPieces{ObjectID: []byte{0x00}, PiecesMetadata: append([]byte{0x09}, make([]byte, 100)...),
		Pieces: make([]byte, wire.MaxFrameLen)}
	if _, err := waggle.Decode(seacast.TypePayload, split); !errors.Is(err, wire.ErrViolation) {
		t.Errorf("an unknown kind past MaxFrameLen across metadata and pieces: %v, want ErrViolation", err)
	}
}

// TestEncodeFailureRelinks publishes at node 0 a group whose chunks the encoding refuses (a header
// one byte too long), with a ChunkID that lets the node take them: node 0's batch fails, its link
// to node 1 goes down and comes back, and a valid group published after it at either node reaches
// the other. Node 1 kept its side of the link and sends no new JOIN. A group node 1 publishes while
// node 0 has no link reaches node 0 too. On the new link node 0's driver gets node 1's last JOIN
// first, then what node 1 sent meanwhile, and node 1 reads a GRAFT from node 0 again.
func TestEncodeFailureRelinks(t *testing.T) {
	for _, split := range []waggle.Split{waggle.SplitNone, waggle.SplitControl} {
		t.Run(fmt.Sprint("split", split), func(t *testing.T) { encodeFailureRelinks(t, split) })
	}
}

func encodeFailureRelinks(t *testing.T, split waggle.Split) {
	nt := newNetWith(t, 2, func(i int, c *waggle.Config) {
		c.Split = split
		if i == 0 {
			c.Driver.ChunkID = func(c seacast.Chunk) (string, error) {
				return fmt.Sprintf("%x/%d/%d", []byte(c.Group), c.Index, len(c.Header)), nil
			}
		}
	})
	// Node 1 counts node 0's JOINs and GRAFTs, and the GRAFTs after node 0's second JOIN, which
	// share a topic with it. Node 0 counts node 1's JOINs, and notes the first message its driver
	// gets from node 1 once the link is down.
	id0, id1 := nt.hosts[0].ID(), nt.hosts[1].ID()
	var joins0, grafts0, rejoinedGrafts0, joins1 atomic.Int32
	waggle.OnRead(nt.bs[1], func(p peer.ID, m wire.Message) {
		if p != id0 {
			return
		}
		switch m.(type) {
		case wire.Join:
			joins0.Add(1)
		case wire.Graft:
			grafts0.Add(1)
			if joins0.Load() > 1 {
				rejoinedGrafts0.Add(1)
			}
		}
	})
	waggle.OnRead(nt.bs[0], func(p peer.ID, m wire.Message) {
		if _, ok := m.(wire.Join); ok && p == id1 {
			joins1.Add(1)
		}
	})
	var unlinked atomic.Bool
	first := make(chan wire.Message, 1)
	waggle.OnHand(nt.bs[0], func(p peer.ID, m wire.Message) {
		if p == id1 && unlinked.Load() {
			select {
			case first <- m:
			default:
			}
		}
	})
	nt.connect(0, 1)
	nt.settle(1, 1)
	nt.await(nt.publish(0, 1), 10*time.Second)
	if grafts0.Load() == 0 {
		t.Fatal("node 1 read no GRAFT from node 0 on the first link")
	}

	bad := seacasttest.Payload(2, chunks)
	for i := range bad {
		bad[i].Header = make([]byte, wire.DescriptorLen+1)
	}
	if _, _, err := waggle.Encode(bad[0]); err == nil {
		t.Fatal("the bad chunk encodes")
	}
	res, err := nt.bs[0].Driver().Publish(context.Background(), seacast.PublishInput{Shards: bad})
	if err != nil || res.Refused {
		t.Fatalf("publish of the bad group: %+v, %v", res, err)
	}
	down := false
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && !down; {
		down = !waggle.Linked(nt.bs[0], id1)
		time.Sleep(5 * time.Millisecond)
	}
	if !down {
		t.Fatal("node 0's link did not go down after its batch failed to encode")
	}
	unlinked.Store(true)
	meanwhile := nt.publish(1, 9)
	ofMeanwhile := func(m wire.Message) bool {
		switch m := m.(type) {
		case wire.Chunk:
			return m.Group == meanwhile
		case wire.Have:
			return m.Group == meanwhile
		}
		return false
	}
	kept := false
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && !kept && !waggle.Linked(nt.bs[0], id1); {
		kept = slices.ContainsFunc(waggle.Kept(nt.bs[0], id1), ofMeanwhile)
		time.Sleep(2 * time.Millisecond)
	}
	if !kept {
		t.Error("node 0 kept nothing of the group node 1 published before the link came back")
	}
	nt.settle(1, 1)
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && rejoinedGrafts0.Load() == 0; {
		time.Sleep(20 * time.Millisecond)
	}
	if rejoinedGrafts0.Load() == 0 {
		t.Error("node 1 read no GRAFT from node 0 after node 0's second JOIN: node 0's node lacks node 1's JOIN")
	}
	if n := joins1.Load(); n != 1 {
		t.Errorf("node 0 read %d JOINs from node 1, want 1: node 1 kept its link", n)
	}
	select {
	case m := <-first:
		if _, ok := m.(wire.Join); !ok {
			t.Errorf("node 0's driver got a %T from node 1 first on the new link, want node 1's JOIN", m)
		}
	default:
		t.Error("node 0's driver got nothing from node 1 on the new link")
	}
	nt.await(meanwhile, 10*time.Second)
	for _, src := range []int{0, 1} {
		g := nt.publish(src, byte(3+src))
		for end := time.Now().Add(10 * time.Second); time.Now().Before(end) && nt.rec.Completed(1-src, g) == 0; {
			time.Sleep(20 * time.Millisecond)
		}
		if k := nt.rec.Completed(1-src, g); k != 1 {
			t.Errorf("node %d completed node %d's valid group %d times, want 1", 1-src, src, k)
		}
	}
}

// TestControlTopicFollowsTopicName checks that the control topic's default name is the configured
// topic name and "/control", so that bindings with names of their own don't collide on one Waggle.
// TestGateNeedsRelations: a binding with a control topic gates where its node keeps relations, and
// only there, since without them no node sends a JOIN.
func TestGateNeedsRelations(t *testing.T) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	w := gw.NewWaggle()
	w.Start()
	defer w.Close()
	for _, c := range []struct {
		split            waggle.Split
		relations, gated bool
	}{
		{waggle.SplitNone, true, false},
		{waggle.SplitControl, true, true},
		{waggle.SplitUrgent, true, true},
		{waggle.SplitControl, false, false},
	} {
		nc := seacasttest.NodeConfig()
		nc.Relations = c.relations
		b, err := waggle.New(h, w, waggle.Config{Split: c.split, Driver: driver.Config{Node: nc,
			Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}}}})
		if err != nil {
			t.Fatal(err)
		}
		if gated := waggle.Gated(b); gated != c.gated {
			t.Errorf("split %d, relations %v: gated %v, want %v", c.split, c.relations, gated, c.gated)
		}
	}
}

func TestControlTopicFollowsTopicName(t *testing.T) {
	name := func(ty seacast.TypeID) string { return fmt.Sprintf("/custom/%d", ty) }
	run := func(taken string) error {
		h, err := libp2p.New(libp2p.NoListenAddrs)
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		w := gw.NewWaggle()
		w.Start()
		defer w.Close()
		tp, err := w.NewTopic(taken, 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tp.Close()
		b, err := waggle.New(h, w, waggle.Config{TopicName: name, Split: waggle.SplitControl, Driver: driver.Config{
			Node: seacasttest.NodeConfig(), Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}}}})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		return b.Run(ctx)
	}
	if err := run(waggle.DefaultControlTopicName(seacast.TypePayload)); !errors.Is(err, context.Canceled) {
		t.Fatalf("with the default control topic taken, Run returned %v, want context.Canceled", err)
	}
	ctl := name(seacast.TypePayload) + "/control"
	if err := run(ctl); err == nil || errors.Is(err, context.Canceled) {
		t.Fatalf("with %s taken, Run returned %v, want the topic's error", ctl, err)
	}
}
