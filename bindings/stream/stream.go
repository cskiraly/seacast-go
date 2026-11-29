// Package stream is SEACAST's libp2p stream binding (seacast-bindings.md §2): the protocol on a
// libp2p stream of its own, /seacast/2.0.0, each frame a length and one encoded message.
//
// A [Binding] runs one node on a libp2p host through package driver. When a connection to a peer
// comes up, or the peer opens its stream first, the binding opens one outbound stream to the peer,
// brings the peer's link up and writes the link's frames there. It reads the peer's frames on the
// stream the peer opened. A link and its two streams live and end together: when either stream
// ends or a write on it fails, the link goes down, and while the peer stays connected it comes back
// after RelinkDelay, with a new stream each way, so both ends start the link afresh and send their
// JOINs on it. When the last connection to the peer goes, the link goes down. A peer that doesn't
// speak the protocol gets no link.
//
// The binding has no mesh of its own: the node keeps its own relations, so the Node settings in its
// driver.Config set Relations.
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
	// RelinkDelay is the wait, after a link went down while its peer stayed connected, before the
	// link comes back. Zero: DefaultRelinkDelay.
	RelinkDelay time.Duration
	// Violation, when set, is told of each frame a peer sent that breaks §1 or §2.2 (an error that
	// is wire.ErrViolation), before the stream is reset: for the application's peer scoring. It must
	// not block or call the binding.
	Violation func(p peer.ID, err error)
}

// Binding is one node on one libp2p host.
type Binding struct {
	cfg Config
	h   host.Host
	d   *driver.Driver[peer.ID]
	ctx context.Context // Run's; set before any goroutine of the binding starts
	wg  sync.WaitGroup  // the readers and the relinks, which Run waits for

	// lmu orders a peer's link changes, the driver's LinkUp and LinkDown, as the binding decides
	// them; it is held across those calls. mu guards the maps and is never held across a driver
	// call, so Peers and the transport's callbacks never wait for the node.
	lmu  sync.Mutex
	mu   sync.Mutex
	outs map[peer.ID]*sender       // each linked peer's outbound stream
	busy map[peer.ID]bool          // peers a stream is being opened to
	gens map[peer.ID]uint64        // each peer's links so far: a link's generation
	ins  map[network.Stream]uint64 // the streams peers opened, each with its link's generation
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
		gens: map[peer.ID]uint64{},
		ins:  map[network.Stream]uint64{},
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
// down, resets the binding's streams, waits for their readers and returns ctx's error. Run is
// called once.
func (b *Binding) Run(ctx context.Context) error {
	b.ctx = ctx
	b.h.SetStreamHandler(ProtocolID, b.inbound)
	n := &network.NotifyBundle{
		ConnectedF:    func(_ network.Network, c network.Conn) { b.spawn(func() { b.connect(c.RemotePeer()) }) },
		DisconnectedF: func(_ network.Network, c network.Conn) { b.spawn(func() { b.disconnect(c.RemotePeer()) }) },
	}
	b.h.Network().Notify(n)
	for _, p := range b.h.Network().Peers() {
		b.spawn(func() { b.connect(p) })
	}
	err := b.d.Run(ctx)
	b.h.RemoveStreamHandler(ProtocolID)
	b.h.Network().StopNotify(n)
	b.mu.Lock()
	for _, o := range b.outs {
		o.s.Reset()
	}
	clear(b.outs)
	for s := range b.ins {
		s.Reset()
	}
	b.mu.Unlock()
	b.wg.Wait()
	return err
}

// spawn runs f on a goroutine Run waits for, unless Run is ending. Run's end takes mu once ctx has
// ended, so a goroutine spawned under mu is one Run waits for.
func (b *Binding) spawn(f func()) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ctx.Err() != nil {
		return
	}
	b.wg.Go(f)
}

// connect opens the outbound stream to p and brings p's link up, unless p is linked or a stream to
// it is being opened. It never dials: a peer the host is no longer connected to gets no link. An
// opening that timed out is tried again after RelinkDelay while p stays connected; one p refused
// is not: a peer that doesn't speak the protocol gets no link.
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

	ctx, cancel := context.WithTimeout(network.WithNoDial(b.ctx, "seacast: a link on a connection"), b.cfg.OpenTimeout)
	s, err := b.h.NewStream(ctx, p, ProtocolID)
	cancel()

	b.lmu.Lock()
	defer b.lmu.Unlock()
	b.mu.Lock()
	delete(b.busy, p)
	if err != nil {
		b.mu.Unlock()
		if errors.Is(err, context.DeadlineExceeded) {
			b.relinkLater(p)
		}
		return
	}
	if b.outs[p] != nil || b.h.Network().Connectedness(p) != network.Connected {
		b.mu.Unlock()
		s.Reset()
		return
	}
	b.gens[p]++
	o := &sender{b: b, p: p, s: s, gen: b.gens[p]}
	b.outs[p] = o
	b.mu.Unlock()
	if b.d.LinkUp(p, o) != nil {
		b.mu.Lock()
		delete(b.outs, p)
		b.mu.Unlock()
		s.Reset()
	}
}

// retire takes p's link of generation gen down, with its streams both ways; gen 0 is any link p
// has. It reports whether it took one down.
func (b *Binding) retire(p peer.ID, gen uint64) bool {
	b.lmu.Lock()
	defer b.lmu.Unlock()
	b.mu.Lock()
	o := b.outs[p]
	if o == nil || (gen != 0 && o.gen != gen) {
		b.mu.Unlock()
		return false
	}
	delete(b.outs, p)
	var ins []network.Stream
	for s, g := range b.ins {
		if g == o.gen && s.Conn().RemotePeer() == p {
			ins = append(ins, s)
		}
	}
	b.mu.Unlock()
	b.d.LinkDown(p)
	o.s.Reset()
	for _, s := range ins {
		s.Reset() // its reader ends; its link is gone already
	}
	return true
}

// relinkLater brings p's link back after RelinkDelay, if p is still connected.
func (b *Binding) relinkLater(p peer.ID) {
	b.spawn(func() {
		t := time.NewTimer(b.cfg.RelinkDelay)
		defer t.Stop()
		select {
		case <-t.C:
			if b.h.Network().Connectedness(p) == network.Connected {
				b.connect(p)
			}
		case <-b.ctx.Done():
		}
	})
}

// disconnect takes p's link down once the host has no connection to p left, and drops the frames
// the driver kept from p before a link.
func (b *Binding) disconnect(p peer.ID) {
	if b.h.Network().Connectedness(p) == network.Connected {
		return
	}
	if !b.retire(p, 0) {
		b.lmu.Lock()
		b.d.LinkDown(p) // no link: drops what the driver kept from p
		b.lmu.Unlock()
	}
}

// inbound reads the frames a peer writes on a stream it opened and hands each message to the node
// as a frame of its own (§2.2). A message of a kind this version doesn't define is skipped (§1.1).
// A stream that ends, or breaks a rule, ends its link too: the link it belongs to is the one up
// when it was opened, or else the next.
func (b *Binding) inbound(s network.Stream) {
	p := s.Conn().RemotePeer()
	b.mu.Lock()
	if b.ctx.Err() != nil {
		b.mu.Unlock()
		s.Reset()
		return
	}
	b.wg.Add(1)
	defer b.wg.Done()
	gen := b.gens[p] + 1
	if o := b.outs[p]; o != nil {
		gen = o.gen
	}
	b.ins[s] = gen
	linked := b.outs[p] != nil
	b.mu.Unlock()
	if !linked {
		b.spawn(func() { b.connect(p) }) // the peer linked first
	}
	defer func() {
		b.mu.Lock()
		delete(b.ins, s)
		b.mu.Unlock()
	}()

	r := bufio.NewReader(s)
	for {
		k, body, err := wire.ReadFrame(r)
		var m wire.Message
		if err == nil {
			m, err = wire.DecodeBody(k, body)
			if errors.Is(err, wire.ErrUnknownKind) {
				continue
			}
		}
		if err == nil {
			if b.d.Receive(p, seacast.Frame{m}) == nil {
				continue
			}
			err = driver.ErrStopped
		}
		if errors.Is(err, wire.ErrViolation) && b.cfg.Violation != nil {
			b.cfg.Violation(p, err)
		}
		s.Reset()
		if b.ctx.Err() == nil && b.retire(p, gen) {
			b.relinkLater(p)
		}
		return
	}
}

// sender is a link's outgoing side: it writes the link's frames on its outbound stream.
type sender struct {
	b   *Binding
	p   peer.ID
	s   network.Stream
	gen uint64
	buf []byte
}

// Send writes msgs, each in its frame, in one write (driver.Sender). A batch that fails while the
// link is up ends the link, which comes back after RelinkDelay.
func (o *sender) Send(ctx context.Context, msgs []wire.Message) error {
	err := o.send(ctx, msgs)
	if err != nil && ctx.Err() == nil {
		o.b.spawn(func() {
			if o.b.retire(o.p, o.gen) {
				o.b.relinkLater(o.p)
			}
		})
	}
	return err
}

func (o *sender) send(ctx context.Context, msgs []wire.Message) error {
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
	defer stop()
	_, err := o.s.Write(o.buf)
	return err
}
