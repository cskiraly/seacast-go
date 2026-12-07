// Package driver runs a SEACAST node for a binding whose frames carry the protocol's messages
// (seacast-bindings.md §2 and §3: the libp2p stream binding and the Waggle binding).
//
// A [Driver] owns the node's goroutine. Every call into the [seacast.Node] runs there, one at a
// time, as the node requires. The driver keeps the node's timers and its writer's, starts one writer
// goroutine per link, which takes batches from the node's [seacast.Writer] and hands their messages
// to the binding's [Sender], and gives the writer's reports back to the node. A binding tells the
// driver when a link comes up or goes down, and hands it the messages it reads. The driver never
// touches the transport itself.
//
// A node speaks one binding, with its settings given once, when the driver is made.
package driver

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/wire"
)

// Sender is one link's outgoing side, as the binding gives it to the driver.
type Sender interface {
	// Send writes msgs to the peer, in order, each in the binding's frame. It returns once the
	// transport has taken them all, or with the first error; on an error the link is taken down.
	// The driver calls it from the link's writer goroutine only, one batch at a time, and cancels
	// ctx when the link goes down or the driver stops.
	Send(ctx context.Context, msgs []wire.Message) error
}

// SkippingSender is a Sender that may leave some of a batch's messages unwritten by a rule of its
// own, as a binding whose object type writes a chunk to a peer only when it may. SendSkipping is
// Send that also returns the positions in msgs of the messages it left unwritten. The driver acts
// on the chunks among them alone: it times their flights out at once (seacast.Writer.Unwritten),
// rather than at the room's timeout, so their room goes back to every link. Any other message left
// unwritten counts as written, so a sender writes every ask: the node holds the peer to answer an
// ask it takes as written.
type SkippingSender interface {
	Sender
	SendSkipping(ctx context.Context, msgs []wire.Message) (skipped []int, err error)
}

// SizingSender is a SkippingSender that also says how many bytes it carried as each message's data:
// SendSized is SendSkipping that also returns sizes, one per message of msgs (0 for one it left
// unwritten). OnWritten reports a chunk with its size from here, which is how it reports the chunks
// of a type that package wire does not encode (an attached type of the Waggle binding).
type SizingSender interface {
	SkippingSender
	SendSized(ctx context.Context, msgs []wire.Message) (skipped, sizes []int, err error)
}

// Config is a driver's settings.
type Config struct {
	// Node is the node's settings (seacast.NewNode).
	Node seacast.Config
	// Writer is the node's writer's settings (seacast.NewWriter).
	Writer seacast.WriterConfig
	// Registry is the object types the node runs.
	Registry seacast.Registry
	// QueueCap is each link's queue, in entries. Zero: DefaultQueueCap.
	QueueCap int
	// WireSize prices an entry for the room: the bytes it takes on the wire. Nil: EstimateSize.
	WireSize func(seacast.End, seacast.Entry) int
	// Room is what the writers share before they write data (seacast.md §4.11). Nil: a byte room
	// of RoomBytes, each copy's room back at the peer's holding or after RoomTimeout.
	Room seacast.Room
	// RoomBytes is W_BYTES, the chunks' bytes in flight to all peers together, which the binding
	// sets from its uplink (seacast.md §4.11). Zero: DefaultRoomBytes.
	RoomBytes int
	// RoomTimeout is WINDOW_TIMEOUT. Zero: DefaultRoomTimeout.
	RoomTimeout time.Duration
	// ChunkID is a chunk's id, the key of the node's seen cache. Nil: wire.ChunkID, the id on a
	// binding with no topics (seacast-bindings.md §1.2).
	ChunkID func(seacast.Chunk) (string, error)
	// Events, when set, is told of each of the node's events, on the node's goroutine. It must not
	// block or call the driver.
	Events func(seacast.NodeEvent)
	// Decode makes the driver the node's decode worker (seacast.DecodeWorker): the node decodes the
	// groups of each type that decodes (seacast.Decoder with seacast.DecodePolicy), each decode's
	// work runs on a goroutine of its own, and the chunks it rebuilt are the node's to serve and,
	// with Node.PushRebuilt, to push to its peers short of the threshold (seacast.md §4.6). Off, the
	// node decodes nothing: it completes a group at the threshold, with only the chunks it received.
	Decode bool
}

// WrittenChunk is one chunk a batch carried to a peer (Driver.OnWritten): its group and index, the
// marks of its entry item (seacast.MarkRepair on a push of a chunk the node rebuilt, say), and the
// bytes the binding carried as the chunk's data: a SizingSender's size for it, and otherwise the
// length of its encoded message less the kind byte (the Waggle binding's pieces, the gossipsub
// binding's message data).
type WrittenChunk struct {
	Group seacast.GroupID
	Index uint32
	Marks seacast.ChunkMarks
	Bytes int
}

// The defaults a zero Config field takes.
const (
	DefaultQueueCap    = 256
	DefaultRoomBytes   = 4 << 20
	DefaultRoomTimeout = 500 * time.Millisecond // WINDOW_TIMEOUT (seacast-lite.md §7.1)

	// EarlyFrames is the frames kept per peer that arrive before its link is up, and EarlyPeers the
	// peers they are kept for; past either, the newest frame is dropped.
	EarlyFrames = 64
	EarlyPeers  = 64
)

// ErrStopped is a call made after the driver stopped.
var ErrStopped = errors.New("driver: stopped")

// Driver runs one node. Do, LinkUp, LinkDown, Receive and Publish are safe for concurrent use: each
// runs its work on the node's goroutine, which Run keeps, and waits for it. Each takes a context,
// which bounds only that wait: called before Run starts, a call waits until it does or its context
// ends, and if the context has ended when the node's goroutine comes to the work, the work doesn't
// run and the call returns the context's error. Once Run has stopped, a call returns ErrStopped; if
// its context has ended too, it may return the context's error instead. Work the node's goroutine
// has started runs to its end, and the call waits for it. NodeIDs and OnWritten are called before
// Run.
type Driver[P cmp.Ordered] struct {
	cfg   Config
	node  *seacast.Node[P]
	w     *seacast.Writer
	calls chan *call[P]
	wake  chan struct{}
	done  chan struct{}
	// pool keeps the calls their callers are done with (getCall, putCall).
	pool sync.Pool

	mu      sync.Mutex
	reports []report
	failed  []*link[P] // links whose sender failed, posted by their writers

	// written is OnWritten's, set before Run and read by the writers.
	written func(to P, chunks []WrittenChunk)
	// nodeID is NodeIDs's, set before Run and read by the node.
	nodeID func(P) seacast.NodeID

	// The node's goroutine's own.
	links   map[P]*link[P]
	early   map[P][]seacast.Frame // frames read from a peer before its link came up
	run     context.Context
	writers sync.WaitGroup
}

type report struct {
	end seacast.End
	r   seacast.Report
}

// call is one hand-over to the node's goroutine: f, or, with recv, the frame p sent (Receive). The
// driver keeps calls in its pool, so that a hand-over makes no closure and no channel. A caller puts
// its call back only once the node's goroutine has acknowledged it on ran, and the node's goroutine
// touches the call no more after that: so no call is used by two hand-overs at once.
type call[P cmp.Ordered] struct {
	ctx   context.Context
	f     func(now time.Time)
	recv  bool
	p     P
	frame seacast.Frame
	late  error         // ctx's error when the node's goroutine came to the call, which then did nothing
	ran   chan struct{} // room for one: the node's goroutine's acknowledgement
}

// link is one peer's link at the node: its end, its queue and its writer.
type link[P cmp.Ordered] struct {
	p      P
	l      seacast.Link
	ref    seacast.QueueRef
	sender Sender
	cancel context.CancelFunc
}

// New makes a driver and its node. The node runs once Run is called. It panics on a Config.Writer
// that seacast.NewWriter refuses, and then on a Config the node can't run, as seacast.NewNode does.
func New[P cmp.Ordered](cfg Config) *Driver[P] {
	d := newDriver[P](cfg)
	d.newWriter()
	d.node = seacast.NewNode[P](d.cfg.Node, d.nodeHost(), d.w, d.cfg.Registry)
	return d
}

// NewWith makes a driver and its node as New does, the node with opts, or returns its faults,
// joined (errors.Join): those of Config.Writer (seacast.WriterConfig.Validate), then those of cfg's
// node and opts that seacast.NewNodeWith returns. They are every fault New would panic on, and a
// trace hook given both ways. With a fault in Config.Writer, the node's faults are found without a
// writer, and the Registry is not asked.
func NewWith[P cmp.Ordered](cfg Config, opts seacast.NodeOptions[P]) (*Driver[P], error) {
	d := newDriver[P](cfg)
	werr := d.cfg.Writer.Validate()
	reg := d.cfg.Registry
	if werr == nil {
		d.newWriter()
	} else {
		reg = nil // no node will run
	}
	n, err := seacast.NewNodeWith(d.cfg.Node, d.nodeHost(), d.w, reg, opts)
	if errs := append(faults(werr), faults(err)...); len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	d.node = n
	return d, nil
}

// faults is the faults err joins, err alone if it joins none, or none for nil.
func faults(err error) []error {
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		return j.Unwrap()
	}
	if err != nil {
		return []error{err}
	}
	return nil
}

// newDriver makes a driver of cfg, with its zero fields at their defaults, with no writer or node
// yet.
func newDriver[P cmp.Ordered](cfg Config) *Driver[P] {
	if cfg.QueueCap == 0 {
		cfg.QueueCap = DefaultQueueCap
	}
	if cfg.WireSize == nil {
		cfg.WireSize = EstimateSize
	}
	if cfg.RoomBytes == 0 {
		cfg.RoomBytes = DefaultRoomBytes
	}
	if cfg.RoomTimeout == 0 {
		cfg.RoomTimeout = DefaultRoomTimeout
	}
	if cfg.ChunkID == nil {
		cfg.ChunkID = wire.ChunkID
	}
	d := &Driver[P]{
		cfg:   cfg,
		calls: make(chan *call[P]),
		wake:  make(chan struct{}, 1),
		done:  make(chan struct{}),
		links: map[P]*link[P]{},
		early: map[P][]seacast.Frame{},
	}
	return d
}

// newWriter makes d's writer, with its room. It panics on a Config.Writer seacast.NewWriter
// refuses.
func (d *Driver[P]) newWriter() {
	room := d.cfg.Room
	if room == nil {
		room = seacast.NewByteRoom(d.cfg.RoomBytes, d.cfg.RoomTimeout, time.Now, d.signal)
	}
	d.w = seacast.NewWriter(room, time.Now, d.post, d.cfg.Writer)
}

// nodeHost is the node's host: the driver, with a decode worker with Config.Decode.
func (d *Driver[P]) nodeHost() seacast.Host {
	if d.cfg.Decode {
		return decodingHost[P]{host[P]{d}}
	}
	return host[P]{d}
}

// NodeIDs has f give each peer's node id, from which the node computes a DERIVED peer's interest
// (seacast.NodeIDs). Without it the driver knows no peer's id, and a DERIVED peer counts as covering
// every family. It is called before Run, or not at all.
func (d *Driver[P]) NodeIDs(f func(P) seacast.NodeID) { d.nodeID = f }

// OnWritten has f told of each batch that carried chunks once its sender returned it written, with
// the peer and those chunks, in their order. The chunks the sender skipped are not among them, and
// a batch that failed or was aborted is not told. f runs on the link's writer goroutine, and must
// not block or call the driver. A measurement reads it: the node hears of the write whether or not
// it is set. It is called before Run, or not at all.
func (d *Driver[P]) OnWritten(f func(to P, chunks []WrittenChunk)) { d.written = f }

// Run runs the node until ctx ends, then takes every link down and waits for their writers. It
// returns ctx's error. Run is called once.
func (d *Driver[P]) Run(ctx context.Context) error {
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	d.run = run
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		if ctx.Err() != nil { // before any call: a stopped driver serves none
			d.stop()
			return ctx.Err()
		}
		d.arm(timer)
		select {
		case c := <-d.calls:
			d.serve(c, time.Now())
		case <-d.wake:
		case <-timer.C:
			now := time.Now()
			d.node.Tick(now)
			d.w.Tick(now)
		case <-ctx.Done():
			d.stop()
			return ctx.Err()
		}
		d.drain()
	}
}

// stop takes every link down, refuses further calls, waits for the writers, and gives the node the
// reports they and the closed queues posted. The frames kept for peers with no link (Receive) stay
// with the Driver, unread: Run runs once. Node's goroutine.
func (d *Driver[P]) stop() {
	now := time.Now()
	for p, lk := range d.links {
		d.down(now, p, lk)
	}
	close(d.done)
	d.writers.Wait()
	d.drain()
}

// arm sets timer for the earlier of the node's and the writer's deadlines.
func (d *Driver[P]) arm(timer *time.Timer) {
	at, ok := d.node.Deadline()
	if wat, wok := d.w.Deadline(); wok && (!ok || wat.Before(at)) {
		at, ok = wat, true
	}
	timer.Stop()
	select {
	case <-timer.C:
	default:
	}
	if ok {
		timer.Reset(time.Until(at))
	}
}

// signal wakes the node's goroutine: a report was posted or a deadline moved. It never blocks.
func (d *Driver[P]) signal() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

// post is the writer's report sink. The writer posts under its locks, so it only queues.
func (d *Driver[P]) post(end seacast.End, r seacast.Report) {
	d.mu.Lock()
	d.reports = append(d.reports, report{end, r})
	d.mu.Unlock()
	d.signal()
}

// drain gives the node the reports posted so far, in order, then takes down each link whose
// sender failed, if it is still its peer's. Node's goroutine.
func (d *Driver[P]) drain() {
	d.mu.Lock()
	rs, fs := d.reports, d.failed
	d.reports, d.failed = nil, nil
	d.mu.Unlock()
	if len(rs) == 0 && len(fs) == 0 {
		return
	}
	now := time.Now()
	for _, r := range rs {
		d.node.Written(now, r.end, r.r)
	}
	for _, lk := range fs {
		if d.links[lk.p] == lk {
			d.down(now, lk.p, lk)
		}
	}
}

// call runs f on the node's goroutine and waits for it. If ctx has ended when the node's goroutine
// comes to f, f never runs and call returns ctx's error; once started, f runs to its end. The node's
// goroutine looks at ctx again before it starts f, since a select that finds both the hand-over and
// ctx's end ready may take either.
func (d *Driver[P]) call(ctx context.Context, f func(now time.Time)) error {
	c := d.getCall()
	c.ctx, c.f = ctx, f
	return d.hand(c)
}

// getCall takes a call from the pool, or makes one. Its fields are zero but ran.
func (d *Driver[P]) getCall() *call[P] {
	if c, ok := d.pool.Get().(*call[P]); ok {
		return c
	}
	return &call[P]{ran: make(chan struct{}, 1)}
}

// putCall gives c back to the pool, its fields zero but ran, which holds no acknowledgement: a call
// handed over is put back only after its caller took the acknowledgement, and one not handed over
// had none.
func (d *Driver[P]) putCall(c *call[P]) {
	var none P
	c.ctx, c.f, c.recv, c.p, c.frame, c.late = nil, nil, false, none, nil, nil
	d.pool.Put(c)
}

// hand is call's work on c: it hands c to the node's goroutine, waits for the acknowledgement, and
// puts c back.
func (d *Driver[P]) hand(c *call[P]) error {
	if err := c.ctx.Err(); err != nil {
		d.putCall(c)
		return err
	}
	select {
	case d.calls <- c:
	case <-d.done:
		d.putCall(c)
		return ErrStopped
	case <-c.ctx.Done():
		err := c.ctx.Err()
		d.putCall(c)
		return err
	}
	<-c.ran
	late := c.late
	d.putCall(c)
	return late
}

// serve runs c, unless its ctx has ended, and acknowledges it, whether it ran or not: the
// acknowledgement is its last touch of c. Node's goroutine.
func (d *Driver[P]) serve(c *call[P], now time.Time) {
	if c.late = c.ctx.Err(); c.late == nil {
		if c.recv {
			d.receive(now, c.p, c.frame)
		} else {
			c.f(now)
		}
	}
	c.ran <- struct{}{}
}

// Do runs f with the node on the node's goroutine and waits for it: for what the driver doesn't
// wrap, such as a block's gate opening (BlockInstalled) or the slot's advance (AdvanceSlot).
// f must not call the driver. If ctx has ended when the node's goroutine comes to f, f never runs
// and Do returns ctx's error; once started, f runs to its end and Do waits for it.
func (d *Driver[P]) Do(ctx context.Context, f func(n *seacast.Node[P], now time.Time)) error {
	return d.call(ctx, func(now time.Time) { f(d.node, now) })
}

// LinkUp brings p's link up, with s its outgoing side: the node opens the link and attaches its
// queue, and a writer starts for it. A link p already has is taken down first. If ctx has ended when
// the node's goroutine comes to it, none of this happens and LinkUp returns ctx's error.
func (d *Driver[P]) LinkUp(ctx context.Context, p P, s Sender) error {
	return d.call(ctx, func(now time.Time) {
		if old := d.links[p]; old != nil {
			d.down(now, p, old)
		}
		l := d.node.LinkUp(now, p, seacast.ConnUnknown, nil)
		ref := d.node.AttachQueue(now, l.End(), seacast.NewQueue(d.cfg.QueueCap, d.cfg.WireSize))
		wctx, cancel := context.WithCancel(d.run) // the writer's: Run's, not the call's
		lk := &link[P]{p: p, l: l, ref: ref, sender: s, cancel: cancel}
		d.links[p] = lk
		d.writers.Add(1)
		go d.write(wctx, lk)
		for _, f := range d.early[p] {
			d.node.Frame(now, l.End(), f)
		}
		delete(d.early, p)
	})
}

// LinkDown takes p's link down: its writer is told to stop, which LinkDown doesn't wait for, its
// queue goes, then the link, and the frames kept for p's link (Receive) are dropped. If ctx has ended
// when the node's goroutine comes to it, none of this happens and LinkDown returns ctx's error: the
// link stays up until a later LinkDown or LinkUp of p, its sender's failure, or Run's end, which
// takes every link down, and the frames kept for p stay kept. A binding that drops its own record of
// the link first gives it a context that lives as long as the binding.
func (d *Driver[P]) LinkDown(ctx context.Context, p P) error {
	return d.call(ctx, func(now time.Time) {
		if lk := d.links[p]; lk != nil {
			d.down(now, p, lk)
		}
		delete(d.early, p)
	})
}

// linkFailed posts lk, whose sender failed, for the node's goroutine to take down. Writer
// goroutine.
func (d *Driver[P]) linkFailed(lk *link[P]) {
	d.mu.Lock()
	d.failed = append(d.failed, lk)
	d.mu.Unlock()
	d.signal()
}

// down is LinkDown's work. Node's goroutine.
func (d *Driver[P]) down(now time.Time, p P, lk *link[P]) {
	lk.cancel()
	d.node.DetachQueue(now, lk.ref)
	d.node.LinkDown(now, lk.l)
	delete(d.links, p)
}

// Receive hands the node a frame p sent: its messages, in order (seacast.md §4's on_frame). A
// binding may read a peer's first frames before it brings the peer's link up, since the peer
// starts writing once its own side is up: such a frame is kept until LinkUp, within EarlyFrames
// and EarlyPeers, and LinkDown drops what is kept. If ctx has ended when the node's goroutine comes
// to the frame, the node never sees it and Receive returns ctx's error.
func (d *Driver[P]) Receive(ctx context.Context, p P, f seacast.Frame) error {
	c := d.getCall()
	c.ctx, c.recv, c.p, c.frame = ctx, true, p, f
	return d.hand(c)
}

// receive is Receive's work. Node's goroutine.
func (d *Driver[P]) receive(now time.Time, p P, f seacast.Frame) {
	if lk := d.links[p]; lk != nil {
		d.node.Frame(now, lk.l.End(), f)
		return
	}
	kept, ok := d.early[p]
	if (!ok && len(d.early) >= EarlyPeers) || len(kept) >= EarlyFrames {
		return
	}
	d.early[p] = append(kept, f)
}

// Publish publishes one group's chunks (seacast.md §4.7). If ctx has ended when the node's goroutine
// comes to the publish, nothing is published and Publish returns the zero result and ctx's error;
// once started, the publish runs to its end and Publish returns its result. With any error,
// ErrStopped among them, the result is zero.
func (d *Driver[P]) Publish(ctx context.Context, in seacast.PublishInput) (seacast.PublishResult, error) {
	var res seacast.PublishResult
	err := d.call(ctx, func(now time.Time) { res = d.node.Publish(now, in) })
	return res, err
}

// write is lk's writer: each batch the node's writer hands out, finalized just before it is
// encoded, goes to the sender, and its outcome back to the writer. Writer goroutine.
func (d *Driver[P]) write(ctx context.Context, lk *link[P]) {
	defer d.writers.Done()
	var msgs []wire.Message
	var unwritten []seacast.Projection
	var enc []byte // OnWritten's
	for {
		b, err := d.w.Dispatch(ctx, lk.ref)
		if err != nil {
			return // the link went down, or its queue was replaced
		}
		b, mode := d.w.Finalize(lk.ref, b)
		switch mode {
		case seacast.SkipWrite:
			continue // a probe settled while queued was all: nothing to write
		case seacast.LostOnly:
			d.w.Done(lk.ref, b, seacast.WriteOK, time.Now()) // its asks lost, as written
			continue
		}
		msgs = appendMessages(msgs[:0], b.Entry.Items)
		if len(msgs) == 0 {
			d.w.Done(lk.ref, b, seacast.WriteOK, time.Now())
			continue
		}
		var skipped, sizes []int
		switch s := lk.sender.(type) {
		case SizingSender:
			skipped, sizes, err = s.SendSized(ctx, msgs)
		case SkippingSender:
			skipped, err = s.SendSkipping(ctx, msgs)
		default:
			err = s.Send(ctx, msgs)
		}
		if err != nil {
			// Not reported as written: the batch's asks open no promise. A send that failed while
			// the link stayed up breaks it: the binding's stream or topic is gone.
			if ctx.Err() != nil {
				d.w.Done(lk.ref, b, seacast.WriteAborted, time.Now())
				return
			}
			d.w.Done(lk.ref, b, seacast.WriteFailed, time.Now())
			d.linkFailed(lk)
			return
		}
		if d.written != nil {
			var cs []WrittenChunk
			if cs, enc = writtenChunks(b.Entry.Items, msgs, skipped, sizes, enc); len(cs) > 0 {
				d.written(lk.p, cs)
			}
		}
		now := time.Now()
		d.w.Done(lk.ref, b, seacast.WriteOK, now)
		if unwritten = skippedChunks(unwritten[:0], msgs, skipped); len(unwritten) > 0 {
			d.w.Unwritten(lk.ref, b, unwritten, now)
		}
	}
}

// writtenChunks is the chunks a written batch carried (OnWritten): each item's chunk among msgs,
// which hold the items' messages first and in order (appendMessages), unless its position is
// skipped. A chunk's bytes are the sender's size for its position, from a SizingSender, and
// otherwise its encoding's length less the kind byte; a chunk with neither is left out. enc is a
// buffer for the encodings, returned for reuse.
func writtenChunks(items []seacast.EntryItem, msgs []wire.Message, skipped, sizes []int, enc []byte) ([]WrittenChunk, []byte) {
	var out []WrittenChunk
	k := -1
	for _, it := range items {
		if it.Ask != nil || it.Msg == nil {
			continue
		}
		k++
		c, ok := it.Msg.(wire.Chunk)
		if !ok || k >= len(msgs) || slices.Contains(skipped, k) {
			continue
		}
		n := 0
		if k < len(sizes) {
			n = sizes[k]
		} else {
			c.Ref = nil
			var err error
			if enc, err = wire.AppendEncoded(enc[:0], c); err != nil || len(enc) == 0 {
				continue
			}
			n = len(enc) - 1
		}
		if n <= 0 {
			continue
		}
		out = append(out, WrittenChunk{Group: c.Group, Index: c.Index, Marks: it.Marks, Bytes: n})
	}
	return out, enc
}

// skippedChunks appends to dst the chunks among msgs at the positions skipped.
func skippedChunks(dst []seacast.Projection, msgs []wire.Message, skipped []int) []seacast.Projection {
	for _, k := range skipped {
		if k < 0 || k >= len(msgs) {
			continue
		}
		if c, ok := msgs[k].(wire.Chunk); ok {
			dst = append(dst, seacast.Projection{Group: c.Group, Index: c.Index})
		}
	}
	return dst
}

// host is the node's host: its events go to Config.Events, and a chunk's id is Config.ChunkID's.
type host[P cmp.Ordered] struct{ d *Driver[P] }

func (h host[P]) Event(e seacast.NodeEvent) {
	if h.d.cfg.Events != nil {
		h.d.cfg.Events(e)
	}
}

// ChunkID is the chunk's id. A chunk the encoding can't carry has none: "" keeps it out of the seen
// cache, and the node's checks reject it.
func (h host[P]) ChunkID(c seacast.Chunk) string {
	id, err := h.d.cfg.ChunkID(c)
	if err != nil {
		return ""
	}
	return id
}

// NodeID is p's node id by the driver's NodeIDs, and whether it has one (seacast.NodeIDs).
func (h host[P]) NodeID(p P) (seacast.NodeID, bool) {
	if h.d.nodeID == nil {
		return seacast.NodeID{}, false
	}
	return h.d.nodeID(p), true
}

// decodingHost is the node's host with Config.Decode: also its decode worker.
type decodingHost[P cmp.Ordered] struct{ host[P] }

// Decode runs the job's work on a goroutine of its own and hands the result, as the work gave it, to
// the node on the node's goroutine. A result that comes after the driver stopped is dropped. Node's
// goroutine.
func (h decodingHost[P]) Decode(tok seacast.Token, job seacast.DecodeJob) {
	d, run := h.d, h.d.run
	go func() {
		res := job.Work()
		d.call(run, func(now time.Time) { d.node.Decoded(now, tok, res) })
	}()
}
