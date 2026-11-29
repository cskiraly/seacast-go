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

	mu     sync.Mutex
	out    map[string]network.Stream // its streams to our node, by topic
	in     map[string]network.Stream // our node's streams to it, by topic
	frames []silverFrame
}

func newSilverPeer(t *testing.T, ctx context.Context, rec *seacasttest.Record, chunkTopic, controlTopic string,
	reads ...string) *silverPeer {
	h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	sp := &silverPeer{t: t, h: h, chunkTopic: chunkTopic, controlTopic: controlTopic, reads: map[string]bool{},
		out: map[string]network.Stream{}, in: map[string]network.Stream{}}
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
		go sp.d.LinkUp(p, silverSender{sp: sp, p: p})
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
		topic := s.sp.controlTopic
		if _, ok := m.(wire.Chunk); ok {
			topic = s.sp.chunkTopic
		}
		st, err := s.sp.stream(ctx, s.p, topic)
		if err != nil {
			return err
		}
		if err := writeFrame(st, op); err != nil {
			return err
		}
	}
	return nil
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

func (sp *silverPeer) handle(st network.Stream) {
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
			sp.d.LinkDown(p)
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
		sp.d.Receive(p, seacast.Frame{m})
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
	return sn
}

// deliver publishes a group from each side, and each completes once at the other.
func (sn *silverNet) deliver() {
	sn.t.Helper()
	for i, d := range []*driver.Driver[peer.ID]{sn.b.Driver(), sn.sp.d} {
		shards := seacasttest.Payload(byte(i+1), chunks)
		if res, err := d.Publish(seacast.PublishInput{Shards: shards}); err != nil || res.Refused {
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
	sn := newSilverNet(t, waggle.Config{TopicName: names(silverChunkTopic), ControlTopicName: names(silverControlTopic)},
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
	newSilverNet(t, waggle.Config{}, ctl, ctl, c, ctl).deliver()
}

// TestSilverSingleStream: with SingleStream our node writes everything on the type's topic, as
// seacast-bindings.md §3 has it.
func TestSilverSingleStream(t *testing.T) {
	c := waggle.DefaultTopicName(seacast.TypePayload)
	sn := newSilverNet(t, waggle.Config{SingleStream: true}, c, c, c, waggle.DefaultControlTopicName(seacast.TypePayload))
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

// TestSilverLinkDown: the end of the stand-in's own stream leaves our node's link up; a reset of
// our node's stream takes it down.
func TestSilverLinkDown(t *testing.T) {
	c, ctl := waggle.DefaultTopicName(seacast.TypePayload), waggle.DefaultControlTopicName(seacast.TypePayload)
	sn := newSilverNet(t, waggle.Config{}, c, ctl, c, ctl)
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
