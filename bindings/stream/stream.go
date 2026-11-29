// Package stream is SEACAST's libp2p stream binding (seacast-bindings.md §2): the protocol on a
// libp2p stream of its own, /seacast/2.0.0, each frame a length and one encoded message.
//
// A [Binding] runs one node on a libp2p host through package driver. When a connection to a peer
// comes up, it opens one outbound stream to the peer, brings the peer's link up and writes the
// link's frames there. It reads the peer's frames on the stream the peer opened. When the last
// connection to the peer goes, the link goes down. A peer that doesn't speak the protocol gets no
// link. The binding has no mesh of its own: the node keeps its own relations, so the Node settings
// in its driver.Config set Relations.
package stream

import (
	"bufio"
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/wire"
)

// ProtocolID is the binding's protocol id (§2.1). An incompatible change of the bytes or the rules
// moves its major version.
const ProtocolID = protocol.ID("/seacast/2.0.0")

// The defaults a zero Config field takes.
const (
	DefaultWriteTimeout = 10 * time.Second
	DefaultOpenTimeout  = 10 * time.Second
	DefaultRelinkDelay  = time.Second
)

// Config is a binding's settings.
type Config struct {
	// Driver is the node's settings.
	Driver driver.Config
	// WriteTimeout bounds one batch's write to a peer's stream: a write past it fails, and the link
	// goes down. Zero: DefaultWriteTimeout.
	WriteTimeout time.Duration
	// OpenTimeout bounds the opening of the outbound stream. Zero: DefaultOpenTimeout.
	OpenTimeout time.Duration
	// RelinkDelay is the wait, after a link failed while its peer stayed connected, before a new
	// stream is opened to the peer. Zero: DefaultRelinkDelay.
	RelinkDelay time.Duration
}

// Binding is one node on one libp2p host.
type Binding struct {
	cfg Config
	h   host.Host
	d   *driver.Driver[peer.ID]
	ctx context.Context // Run's; set before any goroutine of the binding starts

	// mu guards outs and busy, and is held across the driver's LinkUp and LinkDown, so a peer's
	// link changes in the order the binding decides them.
	mu   sync.Mutex
	outs map[peer.ID]*sender // each linked peer's outbound stream
	busy map[peer.ID]bool    // peers a stream is being opened to
}

// New makes a binding of h. The node runs once Run is called.
func New(h host.Host, cfg Config) *Binding {
	if cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = DefaultWriteTimeout
	}
	if cfg.OpenTimeout == 0 {
		cfg.OpenTimeout = DefaultOpenTimeout
	}
	if cfg.RelinkDelay == 0 {
		cfg.RelinkDelay = DefaultRelinkDelay
	}
	return &Binding{
		cfg:  cfg,
		h:    h,
		d:    driver.New[peer.ID](cfg.Driver),
		outs: map[peer.ID]*sender{},
		busy: map[peer.ID]bool{},
	}
}

// Driver is the binding's driver, for what the application asks of the node: Publish, and Do for
// the rest.
func (b *Binding) Driver() *driver.Driver[peer.ID] { return b.d }

// Peers is the peers whose links are up, in no order.
func (b *Binding) Peers() []peer.ID {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Collect(maps.Keys(b.outs))
}

// Run runs the node until ctx ends. It takes the binding's protocol on the host, links every peer
// the host is connected to and each one that connects later, and once ctx ends takes every link
// down and returns ctx's error. Run is called once.
func (b *Binding) Run(ctx context.Context) error {
	b.ctx = ctx
	b.h.SetStreamHandler(ProtocolID, b.inbound)
	defer b.h.RemoveStreamHandler(ProtocolID)
	n := &network.NotifyBundle{
		ConnectedF:    func(_ network.Network, c network.Conn) { go b.connect(c.RemotePeer()) },
		DisconnectedF: func(_ network.Network, c network.Conn) { go b.disconnect(c.RemotePeer()) },
	}
	b.h.Network().Notify(n)
	defer b.h.Network().StopNotify(n)
	for _, p := range b.h.Network().Peers() {
		go b.connect(p)
	}
	err := b.d.Run(ctx)
	b.mu.Lock()
	for _, o := range b.outs {
		o.s.Reset()
	}
	clear(b.outs)
	b.mu.Unlock()
	return err
}

// connect opens the outbound stream to p and brings p's link up, unless p is linked or a stream to
// it is being opened.
func (b *Binding) connect(p peer.ID) {
	if p == b.h.ID() || b.ctx.Err() != nil {
		return
	}
	b.mu.Lock()
	if b.outs[p] != nil || b.busy[p] {
		b.mu.Unlock()
		return
	}
	b.busy[p] = true
	b.mu.Unlock()

	ctx, cancel := context.WithTimeout(b.ctx, b.cfg.OpenTimeout)
	s, err := b.h.NewStream(ctx, p, ProtocolID)
	cancel()

	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.busy, p)
	if err != nil {
		return
	}
	if b.h.Network().Connectedness(p) != network.Connected {
		s.Reset()
		return
	}
	o := &sender{b: b, p: p, s: s}
	if b.d.LinkUp(p, o) != nil {
		s.Reset()
		return
	}
	b.outs[p] = o
}

// disconnect takes p's link down once the host has no connection to p left.
func (b *Binding) disconnect(p peer.ID) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.h.Network().Connectedness(p) == network.Connected {
		return
	}
	if o := b.outs[p]; o != nil {
		delete(b.outs, p)
		b.d.LinkDown(p)
		o.s.Reset()
	}
}

// failed drops o, p's outbound stream, after a write on it failed: the driver has taken the link
// down. If p is still connected, a new stream is opened after RelinkDelay.
func (b *Binding) failed(p peer.ID, o *sender) {
	o.s.Reset()
	b.mu.Lock()
	if b.outs[p] != o {
		b.mu.Unlock()
		return
	}
	delete(b.outs, p)
	b.mu.Unlock()
	t := time.NewTimer(b.cfg.RelinkDelay)
	defer t.Stop()
	select {
	case <-t.C:
		if b.h.Network().Connectedness(p) == network.Connected {
			b.connect(p)
		}
	case <-b.ctx.Done():
	}
}

// inbound reads the frames a peer writes on a stream it opened and hands each message to the node
// as a frame of its own (§2.2). A message of a kind this version doesn't define is skipped (§1.1);
// any other error ends the stream.
func (b *Binding) inbound(s network.Stream) {
	p := s.Conn().RemotePeer()
	r := bufio.NewReader(s)
	for {
		k, body, err := wire.ReadFrame(r)
		if err != nil {
			s.Reset()
			return
		}
		m, err := wire.DecodeBody(k, body)
		if errors.Is(err, wire.ErrUnknownKind) {
			continue
		}
		if err != nil || b.d.Receive(p, seacast.Frame{m}) != nil {
			s.Reset()
			return
		}
	}
}

// sender is a link's outgoing side: it writes the link's frames on its outbound stream.
type sender struct {
	b   *Binding
	p   peer.ID
	s   network.Stream
	buf []byte
}

// Send writes msgs, each in its frame, in one write (driver.Sender). A write that fails while the
// link is still up drops the stream.
func (o *sender) Send(ctx context.Context, msgs []wire.Message) error {
	o.buf = o.buf[:0]
	for _, m := range msgs {
		var err error
		if o.buf, err = wire.AppendFrame(o.buf, m); err != nil {
			return err
		}
	}
	// A stream that takes no deadline writes until ctx ends, which the AfterFunc turns into a reset.
	_ = o.s.SetWriteDeadline(time.Now().Add(o.b.cfg.WriteTimeout))
	stop := context.AfterFunc(ctx, func() { o.s.Reset() })
	_, err := o.s.Write(o.buf)
	stop()
	if err != nil && ctx.Err() == nil {
		go o.b.failed(o.p, o)
	}
	return err
}
