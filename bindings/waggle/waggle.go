// Package waggle is SEACAST's Waggle binding (seacast-bindings.md §3): SEACAST's message encoding
// carried in Waggle's ObjectPieces, a topic per object type, with every rule of the libp2p stream
// binding.
//
// A [Binding] runs one node through package driver on a [gw.Waggle] that the application has set
// up on its libp2p host (go-waggle's libp2p.ConfigureHost). It makes a topic for each object type
// it runs and subscribes to it. A peer's link comes up once the peer has subscribed to all of them,
// which is when Waggle lets the node send to it, and goes down when the peer's subscription or its
// connection goes. Waggle sends to a peer only on the stream of that peer's subscription, so the
// node's JOIN, the first message on a new link, is the first the peer reads on the topic.
//
// Each message is one ObjectPieces (§3): objectID is the message's 35-byte group id, or the one
// byte 0x00 for JOIN, GRAFT and PRUNE, which name no group; piecesMetadata is the encoded message,
// or for a chunk its kind byte alone; pieces is a chunk's compressed body. A message that breaks
// these rules, or whose type is not its topic's, is dropped.
//
// The binding has no mesh of its own: the node keeps its own relations, so the Node settings in its
// driver.Config set Relations.
package waggle

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/sukunrt/go-waggle/pb"
	gw "github.com/sukunrt/go-waggle/waggle"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/wire"
)

// The defaults a zero Config field takes.
const (
	DefaultSendQueue    = 16
	DefaultWriteTimeout = 10 * time.Second
	DefaultPoll         = 100 * time.Millisecond
	DefaultRelinkDelay  = time.Second
)

// Config is a binding's settings.
type Config struct {
	// Driver is the node's settings.
	Driver driver.Config
	// Types is the object types the node runs, a topic each. Nil: the payload alone.
	Types []seacast.TypeID
	// TopicName is a type's topic. seacast-bindings.md §3 fixes a topic per type but not its name.
	// Nil: DefaultTopicName.
	TopicName func(seacast.TypeID) string
	// SendQueue is the messages in Waggle's queue to one peer on one topic. Zero: DefaultSendQueue.
	SendQueue int
	// WriteTimeout bounds the wait for a batch's messages to be written once queued: past it the
	// link goes down. Zero: DefaultWriteTimeout.
	WriteTimeout time.Duration
	// Poll is how often the binding looks for peers whose subscriptions came or went. Zero:
	// DefaultPoll.
	Poll time.Duration
	// RelinkDelay is the wait, after a link failed while its peer stayed subscribed, before the link
	// comes up again. Zero: DefaultRelinkDelay.
	RelinkDelay time.Duration
}

// DefaultTopicName is the topic of type t: "/seacast/2.0.0/type/" and t's number.
func DefaultTopicName(t seacast.TypeID) string { return fmt.Sprintf("/seacast/2.0.0/type/%d", t) }

// Binding is one node on one Waggle.
type Binding struct {
	cfg    Config
	h      host.Host
	w      *gw.Waggle
	d      *driver.Driver[peer.ID]
	topics []*gw.Topic // Run's; one per cfg.Types, in order

	mu      sync.Mutex
	senders map[peer.ID]*sender   // each linked peer's outgoing side
	resting map[peer.ID]time.Time // peers whose link failed, and when it may come up again
}

// New makes a binding of w, the Waggle on h. The node runs once Run is called.
func New(h host.Host, w *gw.Waggle, cfg Config) *Binding {
	if cfg.Types == nil {
		cfg.Types = []seacast.TypeID{seacast.TypePayload}
	}
	if cfg.TopicName == nil {
		cfg.TopicName = DefaultTopicName
	}
	if cfg.SendQueue == 0 {
		cfg.SendQueue = DefaultSendQueue
	}
	if cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = DefaultWriteTimeout
	}
	if cfg.Poll == 0 {
		cfg.Poll = DefaultPoll
	}
	if cfg.RelinkDelay == 0 {
		cfg.RelinkDelay = DefaultRelinkDelay
	}
	return &Binding{
		cfg:     cfg,
		h:       h,
		w:       w,
		d:       driver.New[peer.ID](cfg.Driver),
		senders: map[peer.ID]*sender{},
		resting: map[peer.ID]time.Time{},
	}
}

// Driver is the binding's driver, for what the application asks of the node: Publish, and Do for
// the rest.
func (b *Binding) Driver() *driver.Driver[peer.ID] { return b.d }

// Peers is the peers whose links are up, in no order.
func (b *Binding) Peers() []peer.ID {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Collect(maps.Keys(b.senders))
}

// Run makes the binding's topics and subscribes to them, runs the node until ctx ends, and then
// takes every link down, closes the topics and returns ctx's error. Run is called once.
func (b *Binding) Run(ctx context.Context) error {
	for i, t := range b.cfg.Types {
		topic, err := b.w.NewTopic(b.cfg.TopicName(t), b.cfg.SendQueue, func(_ context.Context, p peer.ID) {
			b.written(i, p)
		})
		if err != nil {
			for _, t := range b.topics {
				t.Close()
			}
			return fmt.Errorf("waggle: topic for type %d: %w", t, err)
		}
		b.topics = append(b.topics, topic)
	}
	var wg sync.WaitGroup
	for i, t := range b.topics {
		t.Subscribe()
		wg.Go(func() { b.read(i, t) })
	}
	wg.Go(func() { b.watch(ctx) })
	err := b.d.Run(ctx)
	for _, t := range b.topics {
		t.Close() // ends read: ReceiveMessage returns
	}
	wg.Wait()
	return err
}

// watch brings a peer's link up once the peer has subscribed to every topic, and takes it down
// when a subscription or the connection goes, looking every Poll.
func (b *Binding) watch(ctx context.Context) {
	tick := time.NewTicker(b.cfg.Poll)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		now := time.Now()
		peers := b.h.Network().Peers()
		for _, p := range peers {
			sub := b.subscribed(p)
			b.mu.Lock()
			s := b.senders[p]
			rest, resting := b.resting[p]
			b.mu.Unlock()
			switch {
			case s == nil && sub && (!resting || now.After(rest)):
				b.linkUp(p)
			case s != nil && !sub:
				b.linkDown(p, s)
			}
		}
		b.mu.Lock()
		var gone []peer.ID
		for p := range b.senders {
			if b.h.Network().Connectedness(p) != network.Connected {
				gone = append(gone, p)
			}
		}
		for p, t := range b.resting {
			if now.After(t) {
				delete(b.resting, p)
			}
		}
		b.mu.Unlock()
		for _, p := range gone {
			b.mu.Lock()
			s := b.senders[p]
			b.mu.Unlock()
			if s != nil {
				b.linkDown(p, s)
			}
		}
	}
}

// subscribed reports whether p has subscribed to every topic: Waggle can send to it on each.
func (b *Binding) subscribed(p peer.ID) bool {
	for _, t := range b.topics {
		if _, err := t.GetPeerCapacity(p); err != nil {
			return false
		}
	}
	return true
}

func (b *Binding) linkUp(p peer.ID) {
	s := &sender{b: b, p: p, sent: make([]int, len(b.topics)), done: make([]int, len(b.topics)),
		progress: make(chan struct{}, 1)}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.senders[p] != nil {
		return
	}
	if b.d.LinkUp(p, s) == nil {
		b.senders[p] = s
	}
}

func (b *Binding) linkDown(p peer.ID, s *sender) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.senders[p] == s {
		delete(b.senders, p)
		b.d.LinkDown(p)
	}
}

// failed drops s, p's outgoing side, after its batch wasn't written in time: the driver has taken
// the link down. The link comes up again after RelinkDelay if p is still subscribed.
func (b *Binding) failed(p peer.ID, s *sender) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.senders[p] == s {
		delete(b.senders, p)
		b.resting[p] = time.Now().Add(b.cfg.RelinkDelay)
	}
}

// written is topic i's report that a message to p was written (go-waggle's onSendComplete).
func (b *Binding) written(i int, p peer.ID) {
	b.mu.Lock()
	s := b.senders[p]
	b.mu.Unlock()
	if s != nil {
		s.written(i)
	}
}

// read hands the node each message read on topic i, a frame of its own (§3).
func (b *Binding) read(i int, t *gw.Topic) {
	for {
		p, op := t.ReceiveMessage()
		if op == nil {
			return // the topic closed
		}
		m, err := Decode(b.cfg.Types[i], op)
		if err != nil {
			continue
		}
		if b.d.Receive(p, seacast.Frame{m}) != nil {
			return
		}
	}
}

// sender is a link's outgoing side. It queues each message with Waggle on its type's topic, and
// counts per topic the messages queued and those written.
type sender struct {
	b        *Binding
	p        peer.ID
	mu       sync.Mutex
	sent     []int
	done     []int
	progress chan struct{} // a message was written
}

func (s *sender) written(i int) {
	s.mu.Lock()
	s.done[i]++
	s.mu.Unlock()
	select {
	case s.progress <- struct{}{}:
	default:
	}
}

// queued is topic i's messages queued and not yet written.
func (s *sender) queued(i int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sent[i] - s.done[i]
}

var errTimeout = errors.New("waggle: messages not written in time")

// Send queues msgs, each as one ObjectPieces on its type's topic, and returns once Waggle has
// written them all (driver.Sender). A topic's queue to the peer holds at most SendQueue messages.
func (s *sender) Send(ctx context.Context, msgs []wire.Message) error {
	for _, m := range msgs {
		op, t, err := Encode(m)
		if err != nil {
			return err
		}
		i := slices.Index(s.b.cfg.Types, t)
		if i < 0 {
			continue // a type the binding has no topic for
		}
		if err := s.await(ctx, func() bool { return s.queued(i) < s.b.cfg.SendQueue }); err != nil {
			return err
		}
		s.mu.Lock()
		s.sent[i]++
		s.mu.Unlock()
		s.b.topics[i].SendMessage(s.p, op)
	}
	return s.await(ctx, func() bool {
		for i := range s.sent {
			if s.queued(i) > 0 {
				return false
			}
		}
		return true
	})
}

// await waits until ok holds, ctx ends, or WriteTimeout passes with no message written.
func (s *sender) await(ctx context.Context, ok func() bool) error {
	t := time.NewTimer(s.b.cfg.WriteTimeout)
	defer t.Stop()
	for !ok() {
		select {
		case <-s.progress:
			t.Reset(s.b.cfg.WriteTimeout)
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			s.b.failed(s.p, s)
			return errTimeout
		}
	}
	return nil
}

// noGroup is the objectID of JOIN, GRAFT and PRUNE, which name no group.
var noGroup = []byte{0x00}

// Encode is m as one ObjectPieces (§3), and the object type whose topic carries it.
func Encode(m wire.Message) (*pb.ObjectPieces, seacast.TypeID, error) {
	enc, err := wire.Encode(m)
	if err != nil {
		return nil, 0, err
	}
	switch m := m.(type) {
	case wire.Join:
		return &pb.ObjectPieces{ObjectID: noGroup, PiecesMetadata: enc}, m.ObjectType, nil
	case wire.Graft:
		return &pb.ObjectPieces{ObjectID: noGroup, PiecesMetadata: enc}, m.ObjectType, nil
	case wire.Prune:
		return &pb.ObjectPieces{ObjectID: noGroup, PiecesMetadata: enc}, m.ObjectType, nil
	case wire.Have:
		return &pb.ObjectPieces{ObjectID: []byte(m.Group), PiecesMetadata: enc}, m.Group.Type(), nil
	case wire.Want:
		return &pb.ObjectPieces{ObjectID: []byte(m.Group), PiecesMetadata: enc}, m.Group.Type(), nil
	case wire.Chunk:
		return &pb.ObjectPieces{ObjectID: []byte(m.Group), PiecesMetadata: enc[:1], Pieces: enc[1:]},
			m.Group.Type(), nil
	}
	return nil, 0, fmt.Errorf("waggle: no ObjectPieces for %T", m)
}

// ErrMismatch is an ObjectPieces whose objectID, or whose type, is not its message's.
var ErrMismatch = errors.New("waggle: objectID or type not the message's")

// Decode is the message an ObjectPieces read on type t's topic carries (§3). It gives
// wire.ErrUnknownKind for a kind this version doesn't define, and ErrMismatch where the objectID or
// the type is not the message's.
func Decode(t seacast.TypeID, op *pb.ObjectPieces) (wire.Message, error) {
	md := op.GetPiecesMetadata()
	if len(md) == 0 {
		return nil, wire.ErrViolation
	}
	k := wire.Kind(md[0])
	var body []byte
	switch k {
	case wire.KindPayloadChunk, wire.KindCellChunk:
		if len(md) != 1 {
			return nil, wire.ErrViolation
		}
		body = op.GetPieces()
	default:
		if len(op.GetPieces()) != 0 {
			return nil, wire.ErrViolation
		}
		body = md[1:]
	}
	m, err := wire.DecodeBody(k, body)
	if err != nil {
		return nil, err
	}
	var id []byte
	var mt seacast.TypeID
	switch m := m.(type) {
	case wire.Join:
		id, mt = noGroup, m.ObjectType
	case wire.Graft:
		id, mt = noGroup, m.ObjectType
	case wire.Prune:
		id, mt = noGroup, m.ObjectType
	case wire.Have:
		id, mt = []byte(m.Group), m.Group.Type()
	case wire.Want:
		id, mt = []byte(m.Group), m.Group.Type()
	case wire.Chunk:
		id, mt = []byte(m.Group), m.Group.Type()
	default:
		return nil, ErrMismatch
	}
	if mt != t || !bytes.Equal(op.GetObjectID(), id) {
		return nil, ErrMismatch
	}
	return m, nil
}
