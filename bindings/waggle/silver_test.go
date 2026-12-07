// These tests need a go-waggle with WithOutboundSendStreams (proposed upstream). Run them with
// -tags waggleoutbound and a go.work that replaces github.com/sukunrt/go-waggle with that version.

//go:build waggleoutbound

package waggle_test

import (
	"bufio"
	"context"
	"encoding/binary"
	"io"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	wconn "github.com/sukunrt/go-waggle/conn"
	wlibp2p "github.com/sukunrt/go-waggle/libp2p"
	"github.com/sukunrt/go-waggle/pb"
	gw "github.com/sukunrt/go-waggle/waggle"
	"google.golang.org/protobuf/proto"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
	"github.com/cskiraly/seacast-go/wire"
)

// pq-silver's topic ids for the payload: the fork digest's 4 bytes, then the topic's name. The digest
// is the one the test nodes put in their JOINs (seacasttest.NodeConfig).
var (
	silverDigest       = "\x01\x02\x03\x04"
	silverChunkTopic   = silverDigest + "execution_payload_segment"
	silverControlTopic = silverDigest + "execution_payload_segment_control"
)

// silverFrame is a message the stand-in read from our node, with the topic of its stream.
type silverFrame struct {
	topic string
	msg   wire.Message
}

// silverPeer stands in for pq-silver's Waggle (gattaca-com/pq-silver 0dbaa15): it opens one stream
// per topic at the topic's first send and writes on it, reads the streams the other side opens,
// links up when the connection opens and takes the link down when a stream it reads ends.
type silverPeer struct {
	t            *testing.T
	h            host.Host
	d            *driver.Driver[peer.ID]
	chunkTopic   string // where it writes chunks
	controlTopic string // where it writes the other messages
	reads        map[string]bool

	cmu sync.Mutex // orders the control topic's writes

	mu       sync.Mutex
	out      map[string]network.Stream // its streams to our node, by topic
	in       map[string]network.Stream // our node's streams to it, by topic
	frames   []silverFrame
	released bool                      // control-topic messages go out (holdControl)
	kept     []keptFrame               // the control-topic messages held back, in order
	wrote    map[string]map[uint32]int // the chunks it began to write on its chunk topic, by group and index
	cut      map[string]bool           // groups whose chunks it should no longer write (cutoff)
	late     map[string]int            // the chunks of a cut group it began to write all the same
	readers  int                       // its readers of our node's streams still running
	cleanups int                       // the disconnects it has cleaned up after
}

// keptFrame is a control-topic message the stand-in holds back (holdControl).
type keptFrame struct {
	p  peer.ID
	op proto.Message
}

func newSilverPeer(t *testing.T, ctx context.Context, rec *seacasttest.Record, chunkTopic, controlTopic string,
	reads ...string) *silverPeer {
	h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	sp := &silverPeer{t: t, h: h, chunkTopic: chunkTopic, controlTopic: controlTopic, reads: map[string]bool{},
		released: true, out: map[string]network.Stream{}, in: map[string]network.Stream{},
		wrote: map[string]map[uint32]int{}, cut: map[string]bool{}, late: map[string]int{}}
	for _, r := range reads {
		sp.reads[r] = true
	}
	sp.d = driver.New[peer.ID](driver.Config{Node: seacasttest.NodeConfig(),
		Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}}, Events: rec.Events(1)})
	var wg sync.WaitGroup
	wg.Go(func() { sp.d.Run(ctx) })
	t.Cleanup(wg.Wait)
	h.SetStreamHandler(protocol.ID(wconn.WaggleProtocolID), sp.handle)
	h.Network().Notify(&network.NotifyBundle{ConnectedF: func(_ network.Network, c network.Conn) {
		p := c.RemotePeer()
		go sp.d.LinkUp(context.Background(), p, silverSender{sp: sp, p: p})
	}, DisconnectedF: func(n network.Network, c network.Conn) {
		if n.Connectedness(c.RemotePeer()) != network.Connected {
			sp.mu.Lock()
			clear(sp.out) // its streams, and what it queued for them, went with the connection
			clear(sp.in)
			sp.kept = nil
			sp.cleanups++
			sp.mu.Unlock()
		}
	}})
	return sp
}

type silverSender struct {
	sp *silverPeer
	p  peer.ID
}

func (s silverSender) Send(ctx context.Context, msgs []wire.Message) error {
	for _, m := range msgs {
		op, _, err := waggle.Encode(m)
		if err != nil {
			return err
		}
		c, ok := m.(wire.Chunk)
		if !ok {
			if err := s.sp.writeControl(ctx, s.p, op); err != nil {
				return err
			}
			continue
		}
		s.sp.mu.Lock()
		g := string(c.Group)
		if s.sp.wrote[g] == nil {
			s.sp.wrote[g] = map[uint32]int{}
		}
		s.sp.wrote[g][c.Index]++
		if s.sp.cut[g] {
			s.sp.late[g]++
		}
		s.sp.mu.Unlock()
		st, err := s.sp.stream(ctx, s.p, s.sp.chunkTopic)
		if err != nil {
			return err
		}
		if err := writeFrame(st, op); err != nil {
			return err
		}
	}
	return nil
}

// writeControl writes op to p on the control topic, or holds it back (holdControl).
func (sp *silverPeer) writeControl(ctx context.Context, p peer.ID, op proto.Message) error {
	sp.cmu.Lock()
	defer sp.cmu.Unlock()
	sp.mu.Lock()
	if !sp.released {
		sp.kept = append(sp.kept, keptFrame{p: p, op: op})
		sp.mu.Unlock()
		return nil
	}
	sp.mu.Unlock()
	st, err := sp.stream(ctx, p, sp.controlTopic)
	if err != nil {
		return err
	}
	return writeFrame(st, op)
}

// holdControl holds back what the stand-in writes on its control topic from now on, until release
// writes it, in order, and lets later writes through.
func (sp *silverPeer) holdControl(ctx context.Context) (release func()) {
	sp.cmu.Lock()
	defer sp.cmu.Unlock()
	sp.mu.Lock()
	sp.released = false
	sp.mu.Unlock()
	return func() { sp.release(ctx) }
}

func (sp *silverPeer) release(ctx context.Context) {
	sp.cmu.Lock()
	defer sp.cmu.Unlock()
	sp.mu.Lock()
	kept := sp.kept
	sp.kept, sp.released = nil, true
	sp.mu.Unlock()
	for _, k := range kept {
		st, err := sp.stream(ctx, k.p, sp.controlTopic)
		if err != nil {
			return // the test sees what wasn't delivered
		}
		if err := writeFrame(st, k.op); err != nil {
			return
		}
	}
}

// stream is the stand-in's stream to p for topic, opened with its subscription at the first send.
func (sp *silverPeer) stream(ctx context.Context, p peer.ID, topic string) (network.Stream, error) {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	if st, ok := sp.out[topic]; ok {
		return st, nil
	}
	st, err := sp.h.NewStream(ctx, p, protocol.ID(wconn.WaggleProtocolID))
	if err != nil {
		return nil, err
	}
	if err := writeFrame(st, &pb.TopicSubscription{TopicID: []byte(topic)}); err != nil {
		st.Reset()
		return nil, err
	}
	sp.out[topic] = st
	return st, nil
}

// chunksOf is how many of group g's chunks the stand-in began to write.
func (sp *silverPeer) chunksOf(g string) int {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	return len(sp.wrote[g])
}

// cutoff marks group g's chunks as not to be written from now on; late counts those begun after it.
func (sp *silverPeer) cutoff(g string) (late func() int) {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	sp.cut[g] = true
	return func() int {
		sp.mu.Lock()
		defer sp.mu.Unlock()
		return sp.late[g]
	}
}

// state is the stand-in's readers still running and the disconnects it has cleaned up after.
func (sp *silverPeer) state() (readers, cleanups int) {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	return sp.readers, sp.cleanups
}

func (sp *silverPeer) handle(st network.Stream) {
	sp.mu.Lock()
	sp.readers++
	sp.mu.Unlock()
	defer func() {
		sp.mu.Lock()
		sp.readers--
		sp.mu.Unlock()
	}()
	p := st.Conn().RemotePeer()
	r := bufio.NewReader(st)
	sub := &pb.TopicSubscription{}
	if err := readFrame(r, sub); err != nil || !sp.reads[string(sub.TopicID)] {
		st.Reset()
		return
	}
	topic := string(sub.TopicID)
	sp.mu.Lock()
	sp.in[topic] = st
	sp.mu.Unlock()
	for {
		op := &pb.ObjectPieces{}
		if err := readFrame(r, op); err != nil {
			sp.d.LinkDown(context.Background(), p)
			return
		}
		m, err := waggle.Decode(seacast.TypePayload, op)
		if err != nil {
			sp.t.Errorf("stand-in: decode on %q: %v", topic, err)
			continue
		}
		sp.mu.Lock()
		sp.frames = append(sp.frames, silverFrame{topic: topic, msg: m})
		sp.mu.Unlock()
		sp.d.Receive(context.Background(), p, seacast.Frame{m})
	}
}

func (sp *silverPeer) read() []silverFrame {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	return append([]silverFrame(nil), sp.frames...)
}

func writeFrame(w io.Writer, m proto.Message) error {
	buf, err := proto.Marshal(m)
	if err != nil {
		return err
	}
	_, err = w.Write(append(binary.AppendUvarint(nil, uint64(len(buf))), buf...))
	return err
}

func readFrame(r *bufio.Reader, m proto.Message) error {
	n, err := binary.ReadUvarint(r)
	if err != nil {
		return err
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return err
	}
	return proto.Unmarshal(buf, m)
}

// silverNet is our node, on a Waggle that sends on the streams it opens, and the stand-in.
type silverNet struct {
	t   *testing.T
	h   host.Host
	b   *waggle.Binding
	sp  *silverPeer
	rec *seacasttest.Record
}

func newSilverNet(t *testing.T, cfg waggle.Config, chunkTopic, controlTopic string, reads ...string) *silverNet {
	sn, _ := startSilverNet(t, cfg, false, chunkTopic, controlTopic, reads...)
	return sn
}

// newHeldSilverNet is newSilverNet with what the stand-in writes on its control topic held back
// from the start, its JOIN first, until release (silverPeer.holdControl).
func newHeldSilverNet(t *testing.T, cfg waggle.Config, chunkTopic, controlTopic string,
	reads ...string) (sn *silverNet, release func()) {
	return startSilverNet(t, cfg, true, chunkTopic, controlTopic, reads...)
}

func startSilverNet(t *testing.T, cfg waggle.Config, hold bool, chunkTopic, controlTopic string,
	reads ...string) (*silverNet, func()) {
	sn := &silverNet{t: t, rec: &seacasttest.Record{}}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
	if err != nil {
		t.Fatal(err)
	}
	sn.h = h
	w := gw.NewWaggle(gw.WithOutboundSendStreams())
	w.Start()
	stop, err := wlibp2p.ConfigureHost(w, h)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Driver = driver.Config{Node: seacasttest.NodeConfig(),
		Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}}, Events: sn.rec.Events(0)}
	sn.b, err = waggle.New(h, w, cfg)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Go(func() { sn.b.Run(ctx) })
	t.Cleanup(func() {
		cancel()
		wg.Wait()
		stop()
		w.Close()
		h.Close()
	})
	sn.sp = newSilverPeer(t, ctx, sn.rec, chunkTopic, controlTopic, reads...)
	release := func() {}
	if hold {
		release = sn.sp.holdControl(ctx)
	}
	if err := sn.sp.h.Connect(t.Context(), peer.AddrInfo{ID: h.ID(), Addrs: h.Addrs()}); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && len(sn.b.Peers()) == 0; {
		time.Sleep(20 * time.Millisecond)
	}
	if len(sn.b.Peers()) != 1 {
		t.Fatalf("our node has %d linked peers, want 1", len(sn.b.Peers()))
	}
	time.Sleep(time.Second) // a heartbeat for the links' JOINs and GRAFTs
	return sn, release
}

// deliver publishes a group from each side, and each completes once at the other.
func (sn *silverNet) deliver() {
	sn.t.Helper()
	for i, d := range []*driver.Driver[peer.ID]{sn.b.Driver(), sn.sp.d} {
		shards := seacasttest.Payload(byte(i+1), chunks)
		if res, err := d.Publish(context.Background(), seacast.PublishInput{Shards: shards}); err != nil || res.Refused {
			sn.t.Fatalf("publish from node %d: %+v, %v", i, res, err)
		}
		g := shards[0].Group
		for end := time.Now().Add(10 * time.Second); time.Now().Before(end) && !sn.rec.AllCompleted(2, g); {
			time.Sleep(20 * time.Millisecond)
		}
		time.Sleep(500 * time.Millisecond) // a second completion would come in this
		for j := range 2 {
			if k := sn.rec.Completed(j, g); k != 1 {
				sn.t.Errorf("node %d completed node %d's group %d times, want 1", j, i, k)
			}
		}
	}
	if f := sn.rec.Faults(); len(f) > 0 {
		sn.t.Errorf("faults: %v", f)
	}
}

// TestSilverInterop runs our node against the stand-in with pq-silver's topic ids. Groups go both
// ways, our node writes chunks on the chunk topic and the rest on the control topic, JOIN first, and
// a stream for a topic our node doesn't run changes nothing.
func TestSilverInterop(t *testing.T) {
	names := func(c string) func(seacast.TypeID) string { return func(seacast.TypeID) string { return c } }
	sn := newSilverNet(t, waggle.Config{Split: waggle.SplitControl, TopicName: names(silverChunkTopic),
		ControlTopicName: names(silverControlTopic)},
		silverChunkTopic, silverControlTopic, silverChunkTopic, silverControlTopic)
	other, err := sn.sp.stream(t.Context(), sn.h.ID(), silverDigest+"execution_payload_aggregate")
	if err != nil {
		t.Fatal(err)
	}
	if err := writeFrame(other, &pb.ObjectPieces{ObjectID: []byte{0}}); err != nil {
		t.Fatal(err)
	}
	sn.deliver()

	frames := sn.sp.read()
	if len(frames) == 0 {
		t.Fatal("the stand-in read nothing")
	}
	if _, ok := frames[0].msg.(wire.Join); !ok || frames[0].topic != silverControlTopic {
		t.Errorf("first frame: %T on %q, want a JOIN on the control topic", frames[0].msg, frames[0].topic)
	}
	chunksSeen := 0
	for _, f := range frames {
		_, chunk := f.msg.(wire.Chunk)
		switch {
		case f.topic == silverChunkTopic && chunk:
			chunksSeen++
		case f.topic == silverControlTopic && !chunk:
		default:
			t.Errorf("%T on %q", f.msg, f.topic)
		}
	}
	if chunksSeen == 0 {
		t.Error("no chunk on the chunk topic")
	}
}

// TestSilverMixed has the stand-in write every message on the control topic; our node reads a
// type's two topics alike.
func TestSilverMixed(t *testing.T) {
	c, ctl := waggle.DefaultTopicName(seacast.TypePayload), waggle.DefaultControlTopicName(seacast.TypePayload)
	newSilverNet(t, waggle.Config{Split: waggle.SplitControl}, ctl, ctl, c, ctl).deliver()
}

// TestSilverSplitNone: by default (SplitNone) our node writes everything on the type's topic, as
// seacast-bindings.md §3 has it.
func TestSilverSplitNone(t *testing.T) {
	c := waggle.DefaultTopicName(seacast.TypePayload)
	sn := newSilverNet(t, waggle.Config{}, c, c, c, waggle.DefaultControlTopicName(seacast.TypePayload))
	sn.deliver()
	for _, f := range sn.sp.read() {
		if f.topic != c {
			t.Errorf("%T on %q, want everything on %q", f.msg, f.topic, c)
		}
	}
	sn.sp.mu.Lock()
	defer sn.sp.mu.Unlock()
	if len(sn.sp.in) != 1 || sn.sp.in[c] == nil {
		t.Errorf("our node opened streams for %v, want only %q", slices.Collect(maps.Keys(sn.sp.in)), c)
	}
}

// TestSilverSplitUrgent: with SplitUrgent our node writes its JOINs and holdings on the control
// topic, its JOIN first, and every other message on the type's topic.
func TestSilverSplitUrgent(t *testing.T) {
	c, ctl := waggle.DefaultTopicName(seacast.TypePayload), waggle.DefaultControlTopicName(seacast.TypePayload)
	sn := newSilverNet(t, waggle.Config{Split: waggle.SplitUrgent}, c, ctl, c, ctl)
	sn.deliver()
	first, holdings, rest := true, 0, 0
	for _, f := range sn.sp.read() {
		h, have := f.msg.(wire.Have)
		_, join := f.msg.(wire.Join)
		urgent := join || have && !h.Offer
		if f.topic == ctl && first {
			first = false
			if !join {
				t.Errorf("first frame on the control topic: %T, want a JOIN", f.msg)
			}
		}
		switch {
		case (f.topic == ctl) != urgent:
			t.Errorf("%T (offer %v) on %q", f.msg, have && h.Offer, f.topic)
		case have && !h.Offer:
			holdings++
		case !join:
			rest++
		}
	}
	if holdings == 0 || rest == 0 {
		t.Errorf("%d holdings on the control topic and %d other messages on the type's topic, want some of each",
			holdings, rest)
	}
}

// TestSilverLinkDown: the end of the stand-in's own stream leaves our node's link up; a reset of
// our node's stream takes it down.
func TestSilverLinkDown(t *testing.T) {
	c, ctl := waggle.DefaultTopicName(seacast.TypePayload), waggle.DefaultControlTopicName(seacast.TypePayload)
	sn := newSilverNet(t, waggle.Config{Split: waggle.SplitControl}, c, ctl, c, ctl)
	sn.sp.mu.Lock()
	own, ours := sn.sp.out[ctl], sn.sp.in[c]
	sn.sp.mu.Unlock()
	if own == nil || ours == nil {
		t.Fatalf("streams: the stand-in's control %v, our node's chunk %v", own != nil, ours != nil)
	}
	own.Reset()
	sn.sp.mu.Lock()
	delete(sn.sp.out, ctl) // pq-silver opens a new stream at its next send
	sn.sp.mu.Unlock()
	for end := time.Now().Add(2 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if len(sn.b.Peers()) != 1 {
			t.Fatal("our node's link went down when the stand-in's stream ended")
		}
	}
	ours.Reset()
	end := time.Now().Add(time.Second)
	for time.Now().Before(end) && len(sn.b.Peers()) != 0 {
		time.Sleep(5 * time.Millisecond)
	}
	if len(sn.b.Peers()) != 0 {
		t.Error("our node's link stayed up after the stand-in reset our node's stream")
	}
}

// heldGroup publishes a group from the stand-in, whose control topic is held. Our binding holds the
// group's chunks, and our node completes the group only after release, once, from those chunks: the
// stand-in begins to write none of them after release.
func (sn *silverNet) heldGroup(seed byte, release func()) {
	t := sn.t
	t.Helper()
	shards := seacasttest.Payload(seed, chunks)
	if res, err := sn.sp.d.Publish(context.Background(), seacast.PublishInput{Shards: shards}); err != nil || res.Refused {
		t.Fatalf("publish from the stand-in: %+v, %v", res, err)
	}
	g := shards[0].Group
	held := func() int { return waggle.HeldChunks(sn.b, sn.sp.h.ID(), string(g)) }
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && held() < chunks; {
		time.Sleep(20 * time.Millisecond)
	}
	if n, h := sn.sp.chunksOf(string(g)), held(); h < chunks {
		t.Fatalf("our binding holds %d of the group's %d chunks, of %d the stand-in wrote", h, chunks, n)
	}
	if k := sn.rec.Completed(0, g); k != 0 {
		t.Fatalf("our node completed the group %d times before the stand-in's JOIN", k)
	}
	late := sn.sp.cutoff(string(g))
	release()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end) && sn.rec.Completed(0, g) == 0; {
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(500 * time.Millisecond) // a second completion would come in this
	if k := sn.rec.Completed(0, g); k != 1 {
		t.Errorf("our node completed the group %d times after the JOIN, want 1", k)
	}
	if n := late(); n != 0 {
		t.Errorf("the stand-in began to write %d of the group's chunks after its JOIN, want none", n)
	}
	if f := sn.rec.Faults(); len(f) > 0 {
		t.Errorf("faults: %v", f)
	}
}

// TestSilverGate: the stand-in holds back what it writes on its control topic, its JOIN first, while
// its group's chunks go out on the chunk topic. Our node takes those chunks only after the JOIN: it
// completes the group once the JOIN is let through, and not before.
func TestSilverGate(t *testing.T) {
	c, ctl := waggle.DefaultTopicName(seacast.TypePayload), waggle.DefaultControlTopicName(seacast.TypePayload)
	sn, release := newHeldSilverNet(t, waggle.Config{Split: waggle.SplitControl}, c, ctl, c, ctl)
	sn.heldGroup(2, release)
}

// TestSilverGateReconnect: after groups went both ways, the stand-in's connection goes, and comes
// back at once with its control topic held. The stand-in's JOIN read on the old connection does not
// count: our node takes the new group's chunks only after the new JOIN.
func TestSilverGateReconnect(t *testing.T) {
	c, ctl := waggle.DefaultTopicName(seacast.TypePayload), waggle.DefaultControlTopicName(seacast.TypePayload)
	sn := newSilverNet(t, waggle.Config{Split: waggle.SplitControl}, c, ctl, c, ctl)
	sn.deliver()
	if err := sn.sp.h.Network().ClosePeer(sn.h.ID()); err != nil {
		t.Fatal(err)
	}
	gone := func() bool { r, c := sn.sp.state(); return len(sn.b.Peers()) == 0 && r == 0 && c == 1 }
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && !gone(); {
		time.Sleep(20 * time.Millisecond)
	}
	if r, c := sn.sp.state(); !gone() {
		t.Fatalf("after the connection closed: our node has %d links, the stand-in %d readers and %d cleanups",
			len(sn.b.Peers()), r, c)
	}
	release := sn.sp.holdControl(t.Context())
	n0 := len(sn.sp.read())
	if err := sn.sp.h.Connect(t.Context(), peer.AddrInfo{ID: sn.h.ID(), Addrs: sn.h.Addrs()}); err != nil {
		t.Fatal(err)
	}
	joined := func() bool {
		for _, f := range sn.sp.read()[n0:] {
			if _, ok := f.msg.(wire.Join); ok {
				return true
			}
		}
		return false
	}
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && !joined(); {
		time.Sleep(20 * time.Millisecond)
	}
	if !joined() {
		t.Fatal("the stand-in read no JOIN from our node on the new connection")
	}
	sn.heldGroup(3, release)
}
