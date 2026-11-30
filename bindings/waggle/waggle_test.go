package waggle_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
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
}

func newNet(t *testing.T, n int) *net { return newNetWith(t, n, nil) }

// newNetWith is newNet with set changing node i's waggle.Config first, if set is not nil.
func newNetWith(t *testing.T, n int, set func(i int, c *waggle.Config)) *net {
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
			Events:   nt.rec.Events(i)}}
		if set != nil {
			set(i, &cfg)
		}
		b, err := waggle.New(h, w, cfg)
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
	res, err := nt.bs[src].Driver().Publish(seacast.PublishInput{Shards: shards})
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

// twoTypes runs the payload and the column.
type twoTypes struct{}

func (twoTypes) Type(t seacast.TypeID) (seacast.ObjectType, bool) {
	return seacasttest.PayloadType{N: chunks}, t == seacast.TypePayload || t == seacast.TypeColumn
}

// TestNewRefuses checks that New refuses a type other than the payload, in Types or in the
// Registry.
func TestNewRefuses(t *testing.T) {
	reg := seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}}
	for _, c := range []struct {
		name  string
		types []seacast.TypeID
		reg   seacast.Registry
		ok    bool
	}{
		{"the payload", nil, reg, true},
		{"the payload, named", []seacast.TypeID{seacast.TypePayload}, reg, true},
		{"the column", []seacast.TypeID{seacast.TypeColumn}, reg, false},
		{"both", []seacast.TypeID{seacast.TypePayload, seacast.TypeColumn}, reg, false},
		{"a Registry of both", nil, twoTypes{}, false},
	} {
		_, err := waggle.New(nil, nil, waggle.Config{Types: c.types,
			Driver: driver.Config{Node: seacasttest.NodeConfig(), Registry: c.reg}})
		if c.ok && err != nil || !c.ok && !errors.Is(err, waggle.ErrTypes) {
			t.Errorf("%s: %v", c.name, err)
		}
	}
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
// the other. With a control topic, node 0 keeps node 1's JOIN through the relink: node 1 kept its
// side of the link and sends no new one.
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
	nt.connect(0, 1)
	nt.settle(1, 1)
	nt.await(nt.publish(0, 1), 10*time.Second)

	bad := seacasttest.Payload(2, chunks)
	for i := range bad {
		bad[i].Header = make([]byte, wire.DescriptorLen+1)
	}
	if _, _, err := waggle.Encode(bad[0]); err == nil {
		t.Fatal("the bad chunk encodes")
	}
	res, err := nt.bs[0].Driver().Publish(seacast.PublishInput{Shards: bad})
	if err != nil || res.Refused {
		t.Fatalf("publish of the bad group: %+v, %v", res, err)
	}
	down := false
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && !down; {
		down = len(nt.bs[0].Peers()) == 0
		time.Sleep(5 * time.Millisecond)
	}
	if !down {
		t.Fatal("node 0's link did not go down after its batch failed to encode")
	}
	nt.settle(1, 1)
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
		if _, gated := waggle.Held(b, ""); gated != c.gated {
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
