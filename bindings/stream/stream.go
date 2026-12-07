// Package stream is SEACAST's libp2p stream binding (seacast-bindings.md §2): the protocol on a
// libp2p stream of its own, /seacast/2.0.0, each frame a length and one encoded message.
//
// A [Binding] runs one node on a libp2p host through package driver. When a connection to a peer
// comes up, or the peer opens its stream first, the binding opens one outbound stream to the peer,
// brings the peer's link up and writes the link's frames there. It reads the peer's frames on the
// stream the peer opened last (§2.1: one outbound stream per peer); a peer that opens a new one has
// started its side of the link afresh. A link and its two streams live and end together: when
// either stream ends, a write on the outbound one fails, or the peer opens a new stream, the link
// goes down, and while the peer stays connected it comes back with new streams both ways, so both
// ends start the link afresh and send their JOINs on it. When the last connection to the peer goes,
// the link goes down. A peer that doesn't speak the protocol gets no link.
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
	msmux "github.com/multiformats/go-multistream"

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
	// binding opens its stream again, unless the peer opens its own first. Zero:
	// DefaultRelinkDelay.
	RelinkDelay time.Duration
	// Violation, when set, is told of each frame a peer sent that breaks §1 or §2.2 (an error that
	// is wire.ErrViolation), before the stream is reset: for the application's peer scoring. It must
	// not block or call the binding.
	Violation func(p peer.ID, err error)
	// Trace, when set, is the node's trace (seacast.NodeOptions.Trace): told of each ask the node
	// makes and each chunk a peer's frame carries, on the node's goroutine. It must not block or call
	// the binding. Driver.Node.Trace must then be nil.
	Trace func(seacast.TraceEvent[peer.ID])
}

// errSuperseded ends the reader of a stream that is no longer its peer's current one.
var errSuperseded = errors.New("stream: the peer's stream was replaced or its link ended")

// Binding is one node on one libp2p host.
type Binding struct {
	cfg Config
	h   host.Host
	d   *driver.Driver[peer.ID]
	ctx context.Context // Run's; set before any goroutine of the binding starts
	wg  sync.WaitGroup  // the readers and the binding's own goroutines, which Run waits for

	// lmu orders what changes a peer's link and what reaches its node: the driver's LinkUp,
	// LinkDown and Receive are called under it, so no frame of an ended stream reaches a later
	// link. mu guards the maps and is never held across a driver call, so Peers and the
	// transport's callbacks never wait for the node.
	lmu  sync.Mutex
	mu   sync.Mutex
	outs map[peer.ID]*sender        // each linked peer's outbound stream
	ins  map[peer.ID]network.Stream // the stream each peer opened last, while it lasts
	busy map[peer.ID]bool           // peers a stream is being opened to
	// ends counts each peer's link endings: a link or a current stream that ended, a new stream
	// from the peer, a disconnection. An outbound stream opened across one belongs to no link.
	ends map[peer.ID]uint64
}

// New makes a binding of h. The node runs once Run is called. It panics on a Config the node can't
// run, or whose Driver.Writer seacast.NewWriter refuses, with the text of the first fault Validate
// returns, as seacast.NewNode does.
func New(h host.Host, cfg Config) *Binding {
	b, err := newBinding(h, cfg)
	if err != nil {
		panic(firstFault(err))
	}
	return b
}

// Validate returns every fault of c that New panics on, joined (errors.Join): Driver.Writer's
// (seacast.WriterConfig.Validate), then those the node finds in the node's settings and the trace
// (seacast.NewNodeWith), the trace given both as Trace and as Driver.Node.Trace among them. New
// takes a Config whose Validate returns nil.
func (c Config) Validate() error {
	_, err := newBinding(nil, c)
	return err
}

// firstFault is the text of err's first fault, err being joined (errors.Join) or a single one.
func firstFault(err error) string {
	if j, ok := err.(interface{ Unwrap() []error }); ok && len(j.Unwrap()) > 0 {
		return j.Unwrap()[0].Error()
	}
	return err.Error()
}

// newBinding makes New's binding of h, or returns the faults of cfg.
func newBinding(h host.Host, cfg Config) (*Binding, error) {
	if cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = DefaultWriteTimeout
	}
	if cfg.OpenTimeout == 0 {
		cfg.OpenTimeout = DefaultOpenTimeout
	}
	if cfg.RelinkDelay == 0 {
		cfg.RelinkDelay = DefaultRelinkDelay
	}
	d, err := driver.NewWith(cfg.Driver, seacast.NodeOptions[peer.ID]{Trace: cfg.Trace})
	if err != nil {
		return nil, err
	}
	return &Binding{
		cfg:  cfg,
		h:    h,
		d:    d,
		outs: map[peer.ID]*sender{},
		ins:  map[peer.ID]network.Stream{},
		busy: map[peer.ID]bool{},
		ends: map[peer.ID]uint64{},
	}, nil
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
	for _, s := range b.ins {
		s.Reset()
	}
	clear(b.outs)
	clear(b.ins)
	b.mu.Unlock()
	b.wg.Wait()
	return err
}

// spawn runs f on a goroutine Run waits for, unless Run is ending. Run's end takes mu once ctx has
// ended, so a goroutine added under mu is one Run waits for.
func (b *Binding) spawn(f func()) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ctx.Err() != nil {
		return
	}
	b.wg.Go(f)
}

// connect opens the outbound stream to p and brings p's link up, unless p is linked or a stream to
// it is being opened. It never dials: a peer the host is no longer connected to gets no link. A
// stream opened across one of p's link endings is dropped and opened again after RelinkDelay. An
// opening that failed is tried again after RelinkDelay while p stays connected, unless p refused
// the protocol, opened no new stream of it and had no link ending while the opening was pending.
func (b *Binding) connect(p peer.ID) {
	if p == b.h.ID() {
		return
	}
	b.mu.Lock()
	if b.ctx.Err() != nil || b.outs[p] != nil || b.busy[p] {
		b.mu.Unlock()
		return
	}
	b.busy[p] = true
	ends, in := b.ends[p], b.ins[p]
	b.mu.Unlock()

	ctx, cancel := context.WithTimeout(network.WithNoDial(b.ctx, "seacast: a link on a connection"), b.cfg.OpenTimeout)
	s, err := b.h.NewStream(ctx, p, ProtocolID)
	cancel()

	b.lmu.Lock()
	defer b.lmu.Unlock()
	b.mu.Lock()
	delete(b.busy, p)
	connected := b.h.Network().Connectedness(p) == network.Connected
	crossed := b.ends[p] != ends
	if !connected {
		delete(b.ends, p) // no opening to p is pending any more
	}
	switch {
	case err != nil:
		reopened := b.ins[p] != nil && b.ins[p] != in
		retry := connected && (reopened || crossed || !errors.Is(err, msmux.ErrNotSupported[protocol.ID]{}))
		b.mu.Unlock()
		if retry {
			b.relinkLater(p)
		}
		return
	case b.outs[p] != nil || !connected:
		b.mu.Unlock()
		s.Reset()
		return
	case crossed:
		b.mu.Unlock()
		s.Reset()
		b.relinkLater(p)
		return
	}
	o := &sender{b: b, p: p, s: s}
	b.outs[p] = o
	b.mu.Unlock()
	if b.d.LinkUp(b.ctx, p, o) != nil {
		b.mu.Lock()
		delete(b.outs, p)
		b.mu.Unlock()
		s.Reset()
	}
}

// endLink takes p's link down, if it has one, with its outbound stream and p's current stream,
// and counts the ending; it drops what the driver kept from p before a link. lmu is held.
func (b *Binding) endLink(p peer.ID) {
	b.mu.Lock()
	o, in := b.outs[p], b.ins[p]
	delete(b.outs, p)
	delete(b.ins, p)
	b.ends[p]++
	b.mu.Unlock()
	b.d.LinkDown(b.ctx, p)
	if o != nil {
		o.s.Reset()
	}
	if in != nil {
		in.Reset()
	}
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

// disconnect takes p's link down once the host has no connection to p left, and forgets p's
// endings unless an opening to p is still to compare against them.
func (b *Binding) disconnect(p peer.ID) {
	b.lmu.Lock()
	defer b.lmu.Unlock()
	if b.h.Network().Connectedness(p) == network.Connected {
		return
	}
	b.endLink(p)
	b.mu.Lock()
	if !b.busy[p] {
		delete(b.ends, p)
	}
	b.mu.Unlock()
}

// inbound reads the frames a peer writes on a stream it opened and hands each message to the node
// as a frame of its own (§2.2). A message of a kind this version doesn't define is skipped (§1.1).
// The stream becomes the peer's current one: an older one ends, and its link with it, which comes
// back after RelinkDelay as after any other ending. When the current stream ends, or breaks a rule,
// its link ends too.
func (b *Binding) inbound(s network.Stream) {
	p := s.Conn().RemotePeer()
	b.lmu.Lock()
	b.mu.Lock()
	if b.ctx.Err() != nil {
		b.mu.Unlock()
		b.lmu.Unlock()
		s.Reset()
		return
	}
	b.wg.Add(1)
	defer b.wg.Done()
	reopened := b.ins[p] != nil
	b.mu.Unlock()
	if reopened {
		b.endLink(p) // the peer started its side afresh
	}
	b.mu.Lock()
	if b.ctx.Err() != nil { // Run's end may have reset the streams since the check above
		b.mu.Unlock()
		b.lmu.Unlock()
		s.Reset()
		return
	}
	b.ins[p] = s
	b.mu.Unlock()
	b.lmu.Unlock()
	if reopened {
		b.relinkLater(p)
	} else {
		b.spawn(func() { b.connect(p) })
	}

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
			if err = b.deliver(p, s, m); err == nil {
				continue
			}
		}
		if errors.Is(err, wire.ErrViolation) && b.cfg.Violation != nil {
			b.cfg.Violation(p, err)
		}
		s.Reset()
		b.ended(p, s)
		return
	}
}

// deliver hands the node m from s, if s is still p's current stream.
func (b *Binding) deliver(p peer.ID, s network.Stream, m wire.Message) error {
	b.lmu.Lock()
	defer b.lmu.Unlock()
	b.mu.Lock()
	current := b.ins[p] == s
	b.mu.Unlock()
	if !current {
		return errSuperseded
	}
	return b.d.Receive(b.ctx, p, seacast.Frame{m})
}

// ended ends p's link after s, its current stream, ended, and brings it back after RelinkDelay.
// A stream that is no longer current ended with its link already.
func (b *Binding) ended(p peer.ID, s network.Stream) {
	b.lmu.Lock()
	b.mu.Lock()
	current := b.ctx.Err() == nil && b.ins[p] == s
	b.mu.Unlock()
	if current {
		b.endLink(p)
	}
	b.lmu.Unlock()
	if current {
		b.relinkLater(p)
	}
}

// sender is a link's outgoing side: it writes the link's frames on its outbound stream.
type sender struct {
	b   *Binding
	p   peer.ID
	s   network.Stream
	buf []byte
}

// Send writes msgs, each in its frame, in one write (driver.Sender). A batch that fails while the
// link is up ends the link, which comes back after RelinkDelay.
func (o *sender) Send(ctx context.Context, msgs []wire.Message) error {
	err := o.send(ctx, msgs)
	if err != nil && ctx.Err() == nil {
		o.b.spawn(func() { o.b.fail(o) })
	}
	return err
}

// fail ends o's link, if o is still its peer's sender, and brings it back after RelinkDelay.
func (b *Binding) fail(o *sender) {
	b.lmu.Lock()
	b.mu.Lock()
	current := b.outs[o.p] == o
	b.mu.Unlock()
	if current {
		b.endLink(o.p)
	}
	b.lmu.Unlock()
	if current {
		b.relinkLater(o.p)
	}
}

func (o *sender) send(ctx context.Context, msgs []wire.Message) error {
	o.buf = o.buf[:0]
	for _, m := range msgs {
		var err error
		if o.buf, err = wire.AppendFrame(o.buf, m); err != nil {
			return err
		}
	}
	// A stream that takes no deadline writes until ctx ends, which the AfterFunc turns into a
	// reset; Send returns only after a reset it started.
	_ = o.s.SetWriteDeadline(time.Now().Add(o.b.cfg.WriteTimeout))
	reset := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		o.s.Reset()
		close(reset)
	})
	_, err := o.s.Write(o.buf)
	if !stop() {
		<-reset
	}
	return err
}
