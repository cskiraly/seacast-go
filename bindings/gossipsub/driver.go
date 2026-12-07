package gossipsub

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golang/snappy"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/wire"
)

// Config is a driver's settings.
type Config struct {
	// Node is the node's settings (seacast.NewNode). Relations are off on this binding: the
	// relations are gossipsub's mesh. With HostHeartbeat, the application runs the node's heartbeat
	// a phase at a time through Do; without it, the node keeps its own. JoinedByLink and KeepAsked
	// are on (seacast-bindings.md §6): where the node subscribes to a type's topic, a
	// peer that doesn't counts as joined, its WANTs served; a node that doesn't subscribe takes a
	// chunk on the topic only as the answer to its ask. A WANT from a peer that doesn't subscribe
	// stands until its chunk comes (seacast.md §4.5); a WantGroupsPerPeer of zero is WantGroups. A
	// group's state stays until the group expires: give the node a LiveWindow and advance its slot
	// through Do (Node.AdvanceSlot), or expire groups (Node.Expire).
	Node seacast.Config
	// Writer is the node's writer's settings (seacast.NewWriter).
	Writer seacast.WriterConfig
	// Registry is the object types the node runs.
	Registry seacast.Registry
	// Topics is each object type's topic. The driver claims these topics in the router: their
	// messages and their control entries are the node's. New keeps a copy. The router's checks
	// before its seen cache apply to their messages, the signing policy among them: a node that runs
	// SEACAST runs the router with StrictNoSign and WithNoAuthor, as Ethereum's clients do, since a
	// chunk carries no signature.
	Topics map[seacast.TypeID]string
	// Attached is the types of Topics whose chunks the driver leaves to the type (Attached). A type
	// that is LinkAware is also told when a peer may lack what it wrote. New keeps a copy.
	Attached map[seacast.TypeID]Attached
	// KeyType is the type whose groups the strings' 32-byte keys name: the payload's. §4 leaves how
	// the strings name other types' groups open.
	KeyType seacast.TypeID
	// RouteHops is ROUTE_HOPS: a WANT whose hops is over it is ignored.
	RouteHops uint8
	// QueueCap is each link's queue, in entries. Zero: driver.DefaultQueueCap.
	QueueCap int
	// RoomBytes is W_BYTES (seacast.md §4.11). Zero: driver.DefaultRoomBytes.
	RoomBytes int
	// RoomTimeout is WINDOW_TIMEOUT. Zero: driver.DefaultRoomTimeout.
	RoomTimeout time.Duration
	// Events, when set, is told of each of the node's events, on the router's loop. It must not
	// block or call the driver.
	Events func(seacast.NodeEvent)
	// Written, when set, is told of each write that carried chunks once the router reports it
	// written to the stream, with the peer and those chunks, in their order. The chunks the driver
	// left out of the RPC are not among them, and a write that failed or was aborted is not told.
	// It runs on the router's loop, and must not block or call the driver. A measurement reads it:
	// the node hears of the write whether or not it is set.
	Written func(to peer.ID, chunks []WrittenChunk)
	// Validators is how many level 1 checks run at once off the router's loop, and ValidateQueue
	// how many more wait for one of them, as the router's own validation workers and queue do. A
	// check beyond both runs on the loop, at once, so that the router reads no more until it ends.
	// With Validators zero, every check runs on the loop. With Validators, the types' Verify runs
	// off the loop, alongside the node's own calls on it (seacast.Validator).
	Validators    int
	ValidateQueue int
	// Decode gives the node a decode worker (seacast.DecodeWorker), so that a type that decodes
	// (seacast.Decoder, with seacast.DecodePolicy) is decoded at the node (seacast.md §4.6's
	// decode_group): the work runs off the router's loop, and its result comes back to the node on
	// the loop. The node hands the object the work returns to the application in EventDecoded.
	// Without it the node decodes nothing, and the application rebuilds the object itself.
	Decode bool
	// Stripe makes the node a striping source (seacast.md §4.7's candidates_for_source, card 13):
	// it pushes each chunk it publishes to peers chosen among every peer subscribed to the chunk's
	// topic whose link is up and whose score is at least the publish threshold, as gossipsub's
	// flood publish reaches them, rather than among the topic's mesh. Its offers stay with the
	// mesh, so a peer outside it is never invited to pull from the source. The chunks the node
	// relays or rebuilt go to the mesh either way. The application sets it where the node's
	// configured uplink is at least STRIPE_UPLINK.
	Stripe bool
	// Trace, when set, is the node's trace (seacast.NodeOptions.Trace): told of each ask the node
	// makes and each chunk of a peer's message that reaches the node, on the router's loop. The
	// chunks the driver drops before the node don't, among them: one that fails to decode or is
	// not of its topic's type, one its attached type doesn't admit, one on a topic the node doesn't
	// subscribe to that it didn't ask the peer for, and one that came before the peer's link was up
	// and that the driver didn't keep until it was (EarlyMessages, EarlyPeers, EarlyTTL). It must
	// not block or call the driver. Node.Trace must then be nil.
	Trace func(seacast.TraceEvent[peer.ID])
}

// The driver's limits.
const (
	// EarlyMessages is the messages kept per peer that arrive before its link is up, EarlyPeers the
	// peers they are kept for, and EarlyTTL how long, from the first; an RPC that would pass either
	// count is dropped whole.
	EarlyMessages = 64
	EarlyPeers    = 64
	EarlyTTL      = 10 * time.Second
	// WantGroups is the node's WantGroupsPerPeer where the config leaves it zero: the groups not yet
	// open that one peer's WANTs may name at a time, each of which can hold its standing requests.
	WantGroups = 64
	// RetryFull is how long a link whose queue the router found full waits before its next batch.
	RetryFull = 10 * time.Millisecond
)

// Errors of the driver's calls.
var (
	// ErrNotAttached is a call made before the driver is attached to a router
	// (pubsub.WithRouterHooks).
	ErrNotAttached = errors.New("gossipsub: driver not attached to a router")
	// ErrStopped is a call made after the router stopped.
	ErrStopped = errors.New("gossipsub: router stopped")
)

// Driver runs a SEACAST node on gossipsub's router (seacast-bindings.md §4), as the router's hooks:
// give it to pubsub.WithRouterHooks, once. The node runs on the router's event loop, where every
// hook runs, and so do its writers, which take a link's next batch once the router has written the
// one before. The relations are the topics' meshes.
type Driver struct {
	cfg           Config
	types         map[string]seacast.TypeID // each claimed topic's type
	attachedTypes []seacast.TypeID          // the attached types, in their numbers' order
	node          *seacast.Node[peer.ID]
	w             *seacast.Writer

	attached chan struct{} // closed once h is set
	h        *pubsub.HookHandle
	// send is h's Send, which a test can stand in for.
	send func(p peer.ID, rpc *pubsub.RPC, urgent bool, done func(error)) error

	mu      sync.Mutex
	reports []report

	// The loop's.
	links   map[peer.ID]*link
	early   map[peer.ID]*earlyFrames // what a peer sent before its link came up
	timer   *time.Timer
	rpc     seacast.Frame // what the RPC the router is handling brought so far, from rpcFrom
	rpcFrom peer.ID
	held    bool // the writers wait for the RPC's end: its holdings come after its asks' answers
	// arrivals is the chunks the RPC brought, as they came, for the router's score at their
	// verdicts; verdicts is level 1's verdicts the node waits for (Validate).
	arrivals map[chunkRef]arrival
	verdicts []verdict

	// With Validators, vadmit holds a place for each check off the loop, running or waiting, and
	// vwork one for each running.
	vadmit, vwork chan struct{}

	// sent is the watches of the groups whose first write to the router a caller waits for
	// (WatchSent), each closed once some peer's queue takes a write that carries one of the group's
	// chunks. The loop's.
	sent map[seacast.GroupID][]chan struct{}

	// removed is set once a mux has removed the driver (Mux.Remove): a decode's result that comes
	// back after is dropped. A driver never attached may be added again, which clears it. The
	// loop's.
	removed bool
	// owner is the mux the driver was added to, from the add until a removal before the driver
	// was attached; an add to another mux meanwhile is refused (ErrDriverReused), and so is a
	// router's Attach. A driver a router attached directly is owned by standalone, for good.
	owner atomic.Pointer[Mux]
}

// verdict is level 1's verdict v on the job of tok, and the copy's arrival where the RPC that brought
// it is the one the router is handling.
type verdict struct {
	tok seacast.Token
	v   seacast.Verdict
	a   arrival
}

// earlyFrames is a peer's frames kept for its link, with their messages' count and when the first
// came.
type earlyFrames struct {
	at     time.Time
	n      int
	frames []seacast.Frame
}

type report struct {
	end seacast.End
	r   seacast.Report
}

// link is one peer's link at the node: its end and its queue, whether the router is writing one
// of its batches, until when it waits after the router found its queue full, and the batch the
// router refused then, which it is handed again first.
type link struct {
	p    peer.ID
	l    seacast.Link
	ref  seacast.QueueRef
	busy bool
	full time.Time
	held *heldWrite
}

// heldWrite is a batch the router refused for a full queue, with the RPC encoded for it, the
// watched groups its chunks carry, and its chunks the RPC leaves out. The RPC is sent again as it
// is: encoding wrote the chunks' forms for the peer (Attached's Write), which a second encoding
// wouldn't write the same.
type heldWrite struct {
	b       seacast.Batch
	rpc     *pubsub.RPC
	watched []seacast.GroupID
	skipped []seacast.Projection
	carried []WrittenChunk // with Config.Written only
}

// WrittenChunk is one chunk a write carried to a peer (Config.Written): its group and index, the
// marks of its entry item (seacast.MarkRepair on a push of a chunk the node rebuilt, say), and the
// length of its message's data.
type WrittenChunk struct {
	Group seacast.GroupID
	Index uint32
	Marks seacast.ChunkMarks
	Bytes int
}

// carried is the chunks rpc carries, from the batch's items it was encoded from: encode puts each
// chunk it doesn't skip into rpc.Publish, in the items' order.
func carried(items []seacast.EntryItem, skipped []seacast.Projection, rpc *pubsub.RPC) []WrittenChunk {
	var out []WrittenChunk
	k := 0
	for _, it := range items {
		c, ok := it.Msg.(wire.Chunk)
		if !ok || slices.Contains(skipped, seacast.Projection{Group: c.Group, Index: c.Index}) {
			continue
		}
		if k == len(rpc.Publish) {
			break
		}
		out = append(out, WrittenChunk{Group: c.Group, Index: c.Index, Marks: it.Marks, Bytes: len(rpc.Publish[k].GetData())})
		k++
	}
	return out
}

var (
	_ pubsub.RouterHooks = (*Driver)(nil)
	_ seacast.LinkJoins  = host{}
	_ seacast.Validator  = host{}
)

// New makes a driver and its node. The node runs once the driver is given to a router. It panics on
// a Config the node can't run, or whose Writer seacast.NewWriter refuses, with the text of the first
// fault Validate returns, as seacast.NewNode does.
func New(cfg Config) *Driver {
	d, err := newDriver(cfg)
	if err != nil {
		panic(firstFault(err))
	}
	return d
}

// Validate returns every fault of c that New panics on, joined (errors.Join): Writer's
// (seacast.WriterConfig.Validate), then those the node finds in its settings, with the binding's own
// applied, and on this binding's host (seacast.NewNodeWith), the trace given both as Trace and as
// Node.Trace among them. New takes a Config whose Validate returns nil.
func (c Config) Validate() error {
	_, err := newDriver(c)
	return err
}

// firstFault is the text of err's first fault, err being joined (errors.Join) or a single one.
func firstFault(err error) string {
	if j, ok := err.(interface{ Unwrap() []error }); ok && len(j.Unwrap()) > 0 {
		return j.Unwrap()[0].Error()
	}
	return err.Error()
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

// newDriver makes New's driver, or returns the faults of cfg.
func newDriver(cfg Config) (*Driver, error) {
	if cfg.QueueCap == 0 {
		cfg.QueueCap = driver.DefaultQueueCap
	}
	if cfg.RoomBytes == 0 {
		cfg.RoomBytes = driver.DefaultRoomBytes
	}
	if cfg.RoomTimeout == 0 {
		cfg.RoomTimeout = driver.DefaultRoomTimeout
	}
	cfg.Node.Relations = false
	cfg.Node.JoinedByLink = true
	cfg.Node.KeepAsked = true
	if cfg.Node.WantGroupsPerPeer == 0 {
		cfg.Node.WantGroupsPerPeer = WantGroups
	}
	cfg.Topics = maps.Clone(cfg.Topics)
	cfg.Attached = maps.Clone(cfg.Attached)
	d := &Driver{
		cfg:           cfg,
		types:         map[string]seacast.TypeID{},
		attachedTypes: sortedTypes(cfg.Attached),
		attached:      make(chan struct{}),
		links:         map[peer.ID]*link{},
		early:         map[peer.ID]*earlyFrames{},
		arrivals:      map[chunkRef]arrival{},
		sent:          map[seacast.GroupID][]chan struct{}{},
	}
	for t, topic := range cfg.Topics {
		d.types[topic] = t
	}
	if cfg.Validators > 0 {
		d.vwork = make(chan struct{}, cfg.Validators)
		d.vadmit = make(chan struct{}, cfg.Validators+max(cfg.ValidateQueue, 0))
	}
	// Every call into the writer runs on the loop and is followed by after, which arms the timer:
	// the room's deadline needs no signal of its own. With a fault in cfg.Writer, the node's faults
	// are found without a writer, and the Registry is not asked: no node will run.
	werr := cfg.Writer.Validate()
	reg := cfg.Registry
	if werr == nil {
		room := seacast.NewByteRoom(cfg.RoomBytes, cfg.RoomTimeout, time.Now, func() {})
		d.w = seacast.NewWriter(room, time.Now, d.post, cfg.Writer)
	} else {
		reg = nil
	}
	var nh seacast.Host = host{d}
	if cfg.Decode {
		nh = decodingHost{host{d}}
	}
	n, err := seacast.NewNodeWith(cfg.Node, nh, d.w, reg, seacast.NodeOptions[peer.ID]{Trace: cfg.Trace})
	if errs := append(faults(werr), faults(err)...); len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	d.node = n
	return d, nil
}

// decodingHost is the node's host with a decode worker (Config.Decode).
type decodingHost struct{ host }

var _ seacast.DecodeWorker = decodingHost{}

// Decode runs the job's work off the router's loop, and hands the node its result, as the work gave
// it, on the loop. A result that comes after the router stopped is dropped with the loop's work, and
// one that comes after a mux removed the driver is dropped on the loop: the removed driver's node
// stores, pushes and delivers nothing of it.
func (h decodingHost) Decode(tok seacast.Token, job seacast.DecodeJob) {
	d := h.d
	go func() {
		res := job.Work()
		d.h.Do(func() {
			if d.removed {
				return
			}
			d.node.Decoded(time.Now(), tok, res)
			d.after()
		})
	}()
}

// Do runs f with the node on the router's loop and waits for it. It must not be called from the
// loop (from Events, say). The loop reads ctx just before it would call f: if ctx has ended by
// then, f never runs and Do returns ctx's error, whether the caller or the loop sees the end
// first; once the loop has called f, Do waits for it to finish. If the router stops before its
// loop takes f, Do returns ErrStopped, or ctx's error if ctx has ended too: either may come first.
func (d *Driver) Do(ctx context.Context, f func(n *seacast.Node[peer.ID], now time.Time)) error {
	select {
	case <-d.attached:
	default:
		return ErrNotAttached
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var taken atomic.Bool
	var err error // the loop's until ran closes: ctx's error, if it ended before the loop took f
	ran := make(chan struct{})
	d.h.Do(func() {
		if !taken.CompareAndSwap(false, true) {
			return // the caller gave up first
		}
		if err = ctx.Err(); err == nil {
			f(d.node, time.Now())
			d.after()
		}
		close(ran)
	})
	select {
	case <-ran:
		return err
	case <-d.h.Done():
		if taken.CompareAndSwap(false, true) {
			return ErrStopped
		}
	case <-ctx.Done():
		if taken.CompareAndSwap(false, true) {
			return ctx.Err()
		}
	}
	<-ran // the loop took f before the caller gave up: it runs f to the end, or not if ctx ended
	return err
}

// WatchSent watches g's chunks on their way to the router: the channel it returns is closed once
// some peer's queue has taken a write that carries one of them. The node's publish reports the peers
// whose writer queue admitted the group (PublishResult.PeersAdmitted); the router may still refuse
// every write of it, an RPC over its size limits or to a peer whose queue stays full until its link
// goes, and then the channel stays open.
// WatchSent is called on the router's loop, within Do, before the group's publish. stop ends the
// watch, from any goroutine; a caller calls it once it waits no more.
func (d *Driver) WatchSent(g seacast.GroupID) (sent <-chan struct{}, stop func()) {
	ch := make(chan struct{})
	d.sent[g] = append(d.sent[g], ch)
	return ch, func() {
		d.h.Do(func() {
			if i := slices.Index(d.sent[g], ch); i >= 0 {
				d.sent[g] = slices.Delete(d.sent[g], i, i+1)
				if len(d.sent[g]) == 0 {
					delete(d.sent, g)
				}
			}
		})
	}
}

// noteSent closes the watches of groups, whose chunks a write the router took carries. The loop's.
func (d *Driver) noteSent(groups []seacast.GroupID) {
	for _, g := range groups {
		for _, ch := range d.sent[g] {
			close(ch)
		}
		delete(d.sent, g)
	}
}

// Publish publishes one group's chunks (seacast.md §4.7), as Do runs a call: on an error it
// returns the zero result, and nothing is published.
func (d *Driver) Publish(ctx context.Context, in seacast.PublishInput) (seacast.PublishResult, error) {
	var res seacast.PublishResult
	err := d.Do(ctx, func(n *seacast.Node[peer.ID], now time.Time) { res = n.Publish(now, in) })
	return res, err
}

// post is the writer's report sink. The writer posts under its locks, so it only queues; after
// hands the reports to the node.
func (d *Driver) post(end seacast.End, r seacast.Report) {
	d.mu.Lock()
	d.reports = append(d.reports, report{end, r})
	d.mu.Unlock()
}

// after follows every call into the node or the writer: it gives the node the writer's reports,
// starts each idle link's next write, and arms the timer for the next deadline. Between an RPC's
// EndAsks and its EndRPC it does nothing: EndRPC runs it. The loop's.
func (d *Driver) after() {
	d.settle()
	if d.held {
		return
	}
	for {
		d.mu.Lock()
		rs := d.reports
		d.reports = nil
		d.mu.Unlock()
		if len(rs) > 0 {
			now := time.Now()
			for _, r := range rs {
				d.node.Written(now, r.end, r.r)
			}
			d.settle()
		}
		for _, lk := range d.links {
			d.write(lk)
		}
		d.mu.Lock()
		more := len(d.reports) > 0
		d.mu.Unlock()
		if !more {
			break
		}
	}
	d.arm()
}

// settle hands the node level 1's verdicts, and the router's score each one of a copy whose
// arrival the driver knows: an accept is a first delivery, a reject an invalid message, and an
// ignore gossipsub's ignored message, with no charge. A verdict can start more level 1 checks,
// whose verdicts follow. The loop's.
func (d *Driver) settle() {
	for len(d.verdicts) > 0 {
		vs := d.verdicts
		d.verdicts = nil
		for _, v := range vs {
			d.node.Verified(time.Now(), v.tok, v.v)
			if v.a.msg == nil {
				continue
			}
			switch v.v {
			case seacast.VerdictAccept:
				d.h.Validated(v.a.from, v.a.msg, pubsub.ValidationAccept)
			case seacast.VerdictReject:
				d.h.Validated(v.a.from, v.a.msg, pubsub.ValidationReject)
			case seacast.VerdictIgnore:
				d.h.Validated(v.a.from, v.a.msg, pubsub.ValidationIgnore)
			}
		}
	}
}

// arm sets the timer for the earliest of the node's and the writer's deadlines, and of the end of
// a link's wait after a full queue. The loop's.
func (d *Driver) arm() {
	at, ok := d.node.Deadline()
	if wat, wok := d.w.Deadline(); wok && (!ok || wat.Before(at)) {
		at, ok = wat, true
	}
	// A wait stays set until the link's next poll, so a wait that ended before this arm still fires
	// (at once) and the link's queued batches don't strand.
	for _, lk := range d.links {
		if !lk.busy && !lk.full.IsZero() && (!ok || lk.full.Before(at)) {
			at, ok = lk.full, true
		}
	}
	if d.timer != nil {
		d.timer.Stop()
		d.timer = nil
	}
	if ok {
		d.timer = time.AfterFunc(time.Until(at), func() { d.h.Do(d.tick) })
	}
}

// tick runs the node's and the writer's timers. The loop's.
func (d *Driver) tick() {
	now := time.Now()
	d.node.Tick(now)
	d.w.Tick(now)
	d.after()
}

// write hands the router lk's next batch, unless the router is writing one or lk waits after a
// full queue. A batch the router refuses for a full queue is kept, and handed again before any
// other once lk's wait ends: it stays the writer's pending write, so nothing of lk's overtakes it,
// and only its time from Finalize to the write's end grows, as for any write. A batch refused for
// another reason, over the size limits or to a peer without a queue, would be refused again: it is
// a failed write, the writer's case of a batch nothing of which left. The loop's.
func (d *Driver) write(lk *link) {
	for !lk.busy && !time.Now().Before(lk.full) {
		lk.full = time.Time{}
		hw := lk.held
		lk.held = nil
		if hw == nil {
			b, ok, err := d.w.Poll(lk.ref)
			if err != nil || !ok {
				return
			}
			b, mode := d.w.Finalize(lk.ref, b)
			switch mode {
			case seacast.SkipWrite:
				continue
			case seacast.LostOnly:
				d.w.Done(lk.ref, b, seacast.WriteOK, time.Now())
				continue
			}
			rpc, watched, skipped := d.encode(lk.p, b.Entry.Items)
			if rpc == nil {
				now := time.Now()
				d.w.Done(lk.ref, b, seacast.WriteOK, now)
				if len(skipped) > 0 {
					d.w.Unwritten(lk.ref, b, skipped, now)
				}
				continue
			}
			hw = &heldWrite{b: b, rpc: rpc, watched: watched, skipped: skipped}
			if d.cfg.Written != nil {
				hw.carried = carried(b.Entry.Items, skipped, rpc)
			}
		}
		ref, b, skipped, cw := lk.ref, hw.b, hw.skipped, hw.carried
		err := d.send(lk.p, hw.rpc, false, func(err error) { d.h.Do(func() { d.written(lk, ref, b, skipped, cw, err) }) })
		if err == nil {
			lk.busy = true
			d.noteSent(hw.watched)
			continue
		}
		if errors.Is(err, pubsub.ErrQueueFull) {
			lk.full = time.Now().Add(RetryFull)
			lk.held = hw
			return
		}
		d.w.Done(ref, b, seacast.WriteFailed, time.Now())
		d.tellLinked(lk.p)
		return
	}
}

// written is the router's outcome of a batch's write, whose RPC left out the chunks skipped and
// carried cw (with Config.Written). The loop's.
func (d *Driver) written(lk *link, ref seacast.QueueRef, b seacast.Batch, skipped []seacast.Projection, cw []WrittenChunk, err error) {
	outcome := seacast.WriteOK
	switch {
	case errors.Is(err, pubsub.ErrQueueClosed):
		outcome = seacast.WriteAborted
	case err != nil:
		outcome = seacast.WriteFailed
	}
	if outcome == seacast.WriteOK && d.cfg.Written != nil && len(cw) > 0 {
		d.cfg.Written(lk.p, cw)
	}
	now := time.Now()
	d.w.Done(ref, b, outcome, now)
	if outcome == seacast.WriteOK && len(skipped) > 0 {
		d.w.Unwritten(ref, b, skipped, now)
	}
	if outcome != seacast.WriteOK {
		d.tellLinked(lk.p)
	}
	if d.links[lk.p] == lk {
		lk.busy = false
	}
	d.after()
}

// Attach is the router's handle, before any other hook, for a driver the router runs directly. A
// driver serves one router: Attach panics on a driver attached before, and on one a mux runs, which
// its mux attaches.
func (d *Driver) Attach(h *pubsub.HookHandle) {
	if !d.owner.CompareAndSwap(nil, standalone) {
		panic("gossipsub: driver attached to a second router, or one a mux runs")
	}
	d.attach(h)
}

// standalone is the owner of every driver a router attached directly, not through a mux.
var standalone = new(Mux)

// attach is Attach for a driver its owner attaches: a mux, or Attach.
func (d *Driver) attach(h *pubsub.HookHandle) {
	select {
	case <-d.attached:
		panic("gossipsub: driver attached to a second router")
	default:
	}
	d.h = h
	d.send = h.Send
	close(d.attached)
}

// Claims reports whether topic is one of the node's types'.
func (d *Driver) Claims(topic string) bool {
	_, ok := d.types[topic]
	return ok
}

// Message is a chunk on one of the node's topics: its data is the chunk's SSZ, compressed
// (seacast-lite.md §2), or for an attached type what the type reads. A message that is no chunk of
// the topic's type is an invalid message of from's, for the router's score.
func (d *Driver) Message(from peer.ID, msg *pb.Message) {
	t := d.types[msg.GetTopic()]
	var c seacast.Chunk
	if a := d.cfg.Attached[t]; a != nil {
		var admit bool
		var err error
		c, admit, err = a.Read(from, msg.GetData())
		if err == nil && c.Group.Valid() {
			a.Told(c.Group, from)
		}
		switch {
		case err != nil || (admit && c.Group.Type() != t):
			d.h.Validated(from, msg, pubsub.ValidationReject)
			return
		case !admit:
			return
		}
	} else {
		m, err := wire.DecodeBody(chunkKind(t), msg.GetData())
		wc, ok := m.(wire.Chunk)
		if err != nil || !ok || wc.Group.Type() != t {
			d.h.Validated(from, msg, pubsub.ValidationReject)
			return
		}
		c = wc
		c.Ref = msg
	}
	// On a topic the node doesn't subscribe to, a chunk is taken only as the answer to an ask of it
	// to from (seacast.md §6).
	if !d.h.Subscribed(msg.GetTopic()) && !d.node.Asked(from, c.Group, c.Index) {
		return
	}
	d.arrivals[refOf(c)] = arrival{from: from, msg: msg}
	d.add(from, c)
}

// chunkKind is the encoding's kind for a chunk of type t.
func chunkKind(t seacast.TypeID) wire.Kind {
	if t == seacast.TypePayload {
		return wire.KindPayloadChunk
	}
	return wire.KindCellChunk
}

// Offers takes the IHAVEs on the node's topics: a version 1 HaveBitmap is an offer, and any other
// entry is ignored without penalty (§4).
func (d *Driver) Offers(from peer.ID, ihave []*pb.ControlIHave) []*pb.ControlIHave {
	rest := ihave[:0]
	var f seacast.Frame
	for _, e := range ihave {
		t, ok := d.types[e.GetTopicID()]
		if !ok {
			rest = append(rest, e)
			continue
		}
		for _, id := range e.GetMessageIDs() {
			h, err := ParseHaveBitmap(id)
			if err != nil || h.Version != Version1 {
				continue
			}
			f = append(f, wire.Have{Group: wire.NewGroupID(t, h.Key, 0), Bits: h.Bits, Offer: true})
		}
	}
	d.add(from, f...)
	return rest
}

// Asks takes the IWANTs' WantIndex entries; the rest are gossipsub's.
func (d *Driver) Asks(from peer.ID, iwant []*pb.ControlIWant) []*pb.ControlIWant {
	var f seacast.Frame
	for _, e := range iwant {
		ids := e.MessageIDs[:0]
		for _, id := range e.GetMessageIDs() {
			w, ok := ParseWantIndex(id, d.cfg.RouteHops)
			if !ok {
				ids = append(ids, id)
				continue
			}
			var bits wire.Bits
			bits.Set(w.Index)
			f = append(f, wire.Want{Group: wire.NewGroupID(d.typeOf(w.Key), w.Key, 0), Bits: bits,
				Standing: w.Standing, Probe: w.Probe, Hops: w.Hops})
		}
		e.MessageIDs = ids
	}
	d.add(from, f...)
	return iwant
}

// Holdings takes the IDONTWANTs' HaveBitmap entries; any other entry stays an opaque id, with
// gossipsub's admission and lifetime (§4). One over MAX_HAVE_BYTES is dropped.
func (d *Driver) Holdings(from peer.ID, idontwant []*pb.ControlIDontWant) []*pb.ControlIDontWant {
	var f seacast.Frame
	for _, e := range idontwant {
		ids := e.MessageIDs[:0]
		for _, id := range e.GetMessageIDs() {
			h, err := ParseHaveBitmap(id)
			switch {
			case errors.Is(err, ErrNotHaveBitmap):
				ids = append(ids, id)
			case err == nil:
				g := wire.NewGroupID(d.typeOf(h.Key), h.Key, 0)
				if a := d.cfg.Attached[g.Type()]; a != nil {
					a.Told(g, from)
				}
				f = append(f, wire.Have{Group: g, Bits: h.Bits, ClaimAll: h.ClaimAll, Complete: h.Complete})
			}
		}
		e.MessageIDs = ids
	}
	d.add(from, f...)
	return idontwant
}

// add puts ms, read from from, into the frame the router's current RPC is building, which EndAsks
// or EndRPC hands the node.
func (d *Driver) add(from peer.ID, ms ...wire.Message) {
	if len(ms) == 0 {
		return
	}
	if len(d.rpc) > 0 && d.rpcFrom != from {
		// Not expected: the router ends each RPC before it reads the next.
		d.held = false
		if d.flush() {
			d.after()
		}
	}
	d.rpcFrom = from
	d.rpc = append(d.rpc, ms...)
}

// EndAsks hands the node an RPC's chunks, offers and asks as one frame. On gossipsub's wires a
// frame is gossipsub's RPC (seacast-bindings.md §0), and gossipsub's phases come in the order of
// seacast.md §4's on_frame, so the node handles them here, before the router commits the RPC's
// GRAFTs and PRUNEs and keeps its opaque IDONTWANT ids, which on_frame handles after the asks. The
// writers wait for EndRPC, so the frame's one reply leaves after its holdings. Before from's link
// is up, the RPC is kept whole, at EndRPC.
func (d *Driver) EndAsks(from peer.ID) {
	if d.links[from] == nil {
		return
	}
	d.held = d.flush()
	d.settle()
}

// EndRPC hands the node the RPC's holdings, the rest of its frame, and lets the writers go. The
// RPC's arrivals go: a copy the node keeps for later checks it without them.
func (d *Driver) EndRPC(peer.ID) {
	held := d.held
	d.held = false
	if d.flush() || held {
		d.after()
	}
	clear(d.arrivals)
}

// flush hands the node what the current RPC brought since the last flush, and says whether the
// node took a frame.
func (d *Driver) flush() bool {
	f, from := d.rpc, d.rpcFrom
	d.rpc = nil
	return d.frame(from, f)
}

// frame hands the node f, read from from, if it has anything, and says whether it did. Before
// from's link is up, f is kept for PeerUp instead (keep). The caller runs after.
func (d *Driver) frame(from peer.ID, f seacast.Frame) bool {
	if len(f) == 0 {
		return false
	}
	lk := d.links[from]
	if lk == nil {
		d.keep(from, f)
		return false
	}
	d.node.Frame(time.Now(), lk.l.End(), f)
	return true
}

// keep keeps f, read from from before its link is up, for PeerUp, within EarlyMessages and
// EarlyPeers; first it drops the frames kept longer than EarlyTTL, whose link never came.
func (d *Driver) keep(from peer.ID, f seacast.Frame) {
	now := time.Now()
	for p, e := range d.early {
		if now.Sub(e.at) >= EarlyTTL {
			delete(d.early, p)
		}
	}
	e := d.early[from]
	if e == nil {
		if len(d.early) >= EarlyPeers {
			return
		}
		e = &earlyFrames{at: now}
	}
	if e.n+len(f) > EarlyMessages {
		return
	}
	e.n += len(f)
	e.frames = append(e.frames, f)
	d.early[from] = e
}

// PeerUp brings p's link up, with p's subscriptions to the node's topics so far and what p sent
// before.
func (d *Driver) PeerUp(p peer.ID, _ protocol.ID) {
	now := time.Now()
	if old := d.links[p]; old != nil {
		d.down(now, old)
	}
	d.tellLinked(p) // before the link's first write
	l := d.node.LinkUp(now, p, seacast.ConnUnknown, nil)
	ref := d.node.AttachQueue(now, l.End(), seacast.NewQueue(d.cfg.QueueCap, driver.EstimateSize))
	d.links[p] = &link{p: p, l: l, ref: ref}
	for topic := range d.types {
		if slices.Contains(d.h.Peers(topic), p) {
			d.subscribed(now, l, topic, true)
		}
	}
	if e := d.early[p]; e != nil && now.Sub(e.at) < EarlyTTL {
		for _, f := range e.frames {
			d.node.Frame(now, l.End(), f)
		}
	}
	delete(d.early, p)
	// A GRAFT accepted while p's stream was opening found no link: open its relations now.
	for topic := range d.types {
		if slices.Contains(d.h.Mesh(topic), p) {
			d.Grafted(p, topic, pubsub.GraftAccepted)
		}
	}
	d.after()
}

// PeerDown takes p's link down.
func (d *Driver) PeerDown(p peer.ID) {
	delete(d.early, p)
	if lk := d.links[p]; lk != nil {
		d.down(time.Now(), lk)
		d.after()
	}
}

func (d *Driver) down(now time.Time, lk *link) {
	// A batch held for a full queue is an aborted write, as one the router was writing is when it
	// closes the peer's queue.
	if hw := lk.held; hw != nil {
		lk.held = nil
		d.w.Done(lk.ref, hw.b, seacast.WriteAborted, now)
	}
	d.node.DetachQueue(now, lk.ref)
	d.node.LinkDown(now, lk.l)
	delete(d.links, lk.p)
}

// Subscribed is a peer's subscription to one of the node's topics: its JOIN to the topic's type.
func (d *Driver) Subscribed(p peer.ID, topic string, on bool) {
	lk := d.links[p]
	if lk == nil {
		return // PeerUp reads it
	}
	if d.subscribed(time.Now(), lk.l, topic, on) {
		d.after()
	}
}

func (d *Driver) subscribed(now time.Time, l seacast.Link, topic string, on bool) bool {
	t, ok := d.types[topic]
	if !ok {
		return false
	}
	d.node.Subscribed(now, l, seacast.Subscription{Topic: seacast.Topic(topic), On: on,
		Join: wire.Join{ObjectType: t, Interest: wire.InterestAll}})
	return true
}

// Grafted is a relation the mesh opened: the node runs join_push on it (Config.Node.JoinPush). The
// node reads the relations themselves from the mesh. The node hears of it after the router's
// current event, so that the router's own GRAFT goes into p's queue before the node's offer.
func (d *Driver) Grafted(p peer.ID, topic string, cause pubsub.GraftCause) {
	t, ok := d.types[topic]
	lk := d.links[p]
	if !ok || lk == nil {
		return
	}
	open := seacast.OpenHeartbeat // the node reads no cause; an accepted GRAFT opens at once too
	if cause == pubsub.GraftJoined {
		open = seacast.OpenJoined
	}
	d.h.Do(func() {
		if d.links[p] != lk || !slices.Contains(d.h.Mesh(topic), p) {
			return // the link or the relation went meanwhile
		}
		d.node.RelationOpened(time.Now(), lk.l, seacast.RelationKey{Topic: seacast.Topic(topic), Type: t}, open)
		d.after()
	})
}

// Pruned does nothing: the node reads the relations from the mesh.
func (d *Driver) Pruned(peer.ID, string) {}

// Heartbeat does nothing: the node keeps its own heartbeat.
func (d *Driver) Heartbeat() {}

// encode is a batch's RPC to p: its chunks as messages on their types' topics, its holdings in an
// IDONTWANT, its offers in IHAVEs, its WANTs and asks in an IWANT (§4). It is nil when the batch
// has nothing this binding carries: a JOIN is the subscription, which the application makes. An
// attached type writes its chunks to p, and may hold back its offers. watched is the groups of the
// chunks it carries that a caller watches (WatchSent), and skipped the batch's chunks it leaves out:
// an attached type's that the type doesn't write to p, and any this binding can't carry. Their
// room goes back once the write is done (Writer.Unwritten), as with a driver.SkippingSender.
func (d *Driver) encode(p peer.ID, items []seacast.EntryItem) (rpc *pubsub.RPC, watched []seacast.GroupID, skipped []seacast.Projection) {
	var msgs []*pb.Message
	var dontwant, want []string
	ihave := map[string][]string{}
	var topics []string
	offer := func(topic, id string) {
		if _, ok := ihave[topic]; !ok {
			topics = append(topics, topic)
		}
		ihave[topic] = append(ihave[topic], id)
	}
	for _, it := range items {
		if a := it.Ask; a != nil {
			if a.Ask.Stock {
				continue
			}
			want = append(want, WantIndex{Key: a.Ask.Cell.Group.Key(), Index: a.Ask.Cell.Index,
				Probe: a.Ask.Flags.Probe}.Encode())
			continue
		}
		switch m := it.Msg.(type) {
		case wire.Chunk:
			pm := d.message(p, m)
			if pm == nil {
				skipped = append(skipped, seacast.Projection{Group: m.Group, Index: m.Index})
				continue
			}
			msgs = append(msgs, pm)
			if d.sent[m.Group] != nil {
				watched = append(watched, m.Group)
			}
		case wire.Have:
			topic, ok := d.cfg.Topics[m.Group.Type()]
			if !ok {
				continue
			}
			if a := d.cfg.Attached[m.Group.Type()]; a != nil && m.Offer && !a.Offerable(m.Group) {
				continue
			}
			h := HaveBitmap{Version: Version1, Key: m.Group.Key(), Bits: m.Bits}
			if !m.Offer && (m.ClaimAll || m.Complete) {
				h.Version, h.ClaimAll, h.Complete = Version4, m.ClaimAll, m.Complete
			}
			s, err := h.Encode()
			if err != nil {
				continue
			}
			if m.Offer {
				offer(topic, s)
			} else {
				dontwant = append(dontwant, s)
			}
		case wire.Want:
			for _, i := range m.Bits.Indices() {
				want = append(want, WantIndex{Key: m.Group.Key(), Index: i, Standing: m.Standing,
					Probe: m.Probe, Hops: m.Hops}.Encode())
			}
		}
	}
	if len(msgs) == 0 && len(dontwant) == 0 && len(want) == 0 && len(topics) == 0 {
		return nil, nil, skipped
	}
	rpc = &pubsub.RPC{}
	rpc.Publish = msgs
	if len(dontwant) > 0 || len(want) > 0 || len(topics) > 0 {
		ctl := &pb.ControlMessage{}
		if len(dontwant) > 0 {
			ctl.Idontwant = []*pb.ControlIDontWant{{MessageIDs: dontwant}}
		}
		if len(want) > 0 {
			ctl.Iwant = []*pb.ControlIWant{{MessageIDs: want}}
		}
		for _, topic := range topics {
			ctl.Ihave = append(ctl.Ihave, &pb.ControlIHave{TopicID: &topic, MessageIDs: ihave[topic]})
		}
		rpc.Control = ctl
	}
	return rpc, watched, skipped
}

// message is chunk c as a gossipsub message to p, on its type's topic with only its topic and data
// set: an attached type's as the type writes it to p; another type's with the data it arrived with,
// so that a forward sends the same bytes under the same id, or with its encoding.
func (d *Driver) message(p peer.ID, c wire.Chunk) *pb.Message {
	topic, ok := d.cfg.Topics[c.Group.Type()]
	if !ok {
		return nil
	}
	if a := d.cfg.Attached[c.Group.Type()]; a != nil {
		data, ok := a.Write(p, c)
		if !ok {
			return nil
		}
		return &pb.Message{Topic: &topic, Data: data}
	}
	if pm, ok := c.Ref.(*pb.Message); ok {
		return &pb.Message{Topic: &topic, Data: pm.GetData()}
	}
	data, err := chunkData(c)
	if err != nil {
		return nil
	}
	return &pb.Message{Topic: &topic, Data: data}
}

// chunkData is a gossipsub message's data for c: its SSZ, compressed (seacast-lite.md §2), which is
// the encoding's message less its kind byte.
func chunkData(c wire.Chunk) ([]byte, error) {
	c.Ref = nil
	enc, err := wire.Encode(c)
	if err != nil {
		return nil, err
	}
	return enc[1:], nil
}

// host is the node's host: the relations are the topics' meshes.
type host struct{ d *Driver }

func (h host) Event(e seacast.NodeEvent) {
	if h.d.cfg.Events != nil {
		h.d.cfg.Events(e)
	}
}

// ChunkID is a chunk's structured message id (seacast-lite.md §2): its group's key and its index,
// with the content id over the SSZ it travels in, decompressed.
func (h host) ChunkID(c seacast.Chunk) string {
	topic, ok := h.d.cfg.Topics[c.Group.Type()]
	if !ok {
		return ""
	}
	if a := h.d.cfg.Attached[c.Group.Type()]; a != nil {
		id, err := a.ChunkID(topic, c)
		if err != nil {
			return ""
		}
		return id
	}
	var data []byte
	if pm, ok := c.Ref.(*pb.Message); ok {
		data = pm.GetData()
	} else {
		var err error
		if data, err = chunkData(c); err != nil {
			return ""
		}
	}
	content := AltairID(topic, data, false)
	if ssz, err := snappy.Decode(nil, data); err == nil {
		content = AltairID(topic, ssz, true)
	}
	return MessageID{Key: c.Group.Key(), Index: c.Index, Content: content}.Encode()
}

// Validate runs level 1 of the job's chunk. With Validators, it runs off the router's loop when a
// place is free (Config.Validators), and the verdict comes back to the loop once the check ends;
// otherwise it runs at once, on the loop, where the type's Verify ran without a Validator, and the
// verdict comes back once the node's call returns. Either way settle hands it to the node, and the
// router's score hears of it with the copy's sender, taken here: the RPC's arrivals go at its end.
func (h host) Validate(tok seacast.Token, job seacast.ValidateJob) {
	d := h.d
	a := d.arrivals[refOf(job.Chunk)]
	if d.vadmit != nil {
		select {
		case d.vadmit <- struct{}{}:
			go d.validate(tok, job, a)
			return
		default: // every place taken: the check runs on the loop
		}
	}
	d.verdicts = append(d.verdicts, verdict{tok: tok, v: job.Work(), a: a})
}

// validate runs job off the loop once a worker's place is free, and hands its verdict to the loop,
// which settles it. A verdict that comes after the router stopped is dropped with the loop's work.
func (d *Driver) validate(tok seacast.Token, job seacast.ValidateJob, a arrival) {
	d.vwork <- struct{}{}
	v := job.Work()
	<-d.vwork
	<-d.vadmit
	d.h.Do(func() {
		d.verdicts = append(d.verdicts, verdict{tok: tok, v: v, a: a})
		d.after()
	})
}

// Unwanted reports whether end's peer sent id in an IDONTWANT as an opaque id, one that is not a
// holding, which gossipsub keeps with its own admission and lifetime (§4).
func (h host) Unwanted(end seacast.End, id string) bool {
	p, ok := h.d.node.Peer(end)
	return ok && h.d.h.Unwanted(p, id)
}

// JoinedByLink says whether a peer that subscribed to none of t's topics counts as joined: where
// the node subscribes to t's topic or relays it, as (DECLARED, NONE), whose WANTs it serves; not
// where it only samples t, whose links are the peers that subscribed (seacast-bindings.md §6).
func (h host) JoinedByLink(t seacast.TypeID) bool {
	topic, ok := h.d.cfg.Topics[t]
	return ok && h.d.h.Subscribed(topic)
}

// Scope is the mesh of g's topic.
func (h host) Scope(g seacast.GroupID) []peer.ID { return h.mesh(g.Type()) }

// Pool is the mesh of the group's topic. With Stripe, the pool of a push of the node's own chunk is
// the topic's stripe instead; its offers' pool stays the mesh.
func (h host) Pool(q seacast.PushQuery) []peer.ID {
	if h.d.cfg.Stripe && q.Source && !q.Offer && !q.Repair {
		return h.stripe(q.Group.Type())
	}
	return h.mesh(q.Group.Type())
}

// stripe is the peers a striping source pushes t's chunks to: those subscribed to t's topic whose
// link is up and whose score is at least the publish threshold.
func (h host) stripe(t seacast.TypeID) []peer.ID {
	topic, ok := h.d.cfg.Topics[t]
	if !ok {
		return nil
	}
	floor := h.d.h.Thresholds().PublishThreshold
	var out []peer.ID
	for _, p := range h.d.h.Peers(topic) {
		if h.d.links[p] != nil && h.d.h.Score(p) >= floor {
			out = append(out, p)
		}
	}
	return out
}

// Eligible is the peers subscribed to t's topic outside its mesh.
func (h host) Eligible(t seacast.TypeID) []peer.ID {
	topic, ok := h.d.cfg.Topics[t]
	if !ok {
		return nil
	}
	mesh := map[peer.ID]bool{}
	for _, p := range h.d.h.Mesh(topic) {
		mesh[p] = true
	}
	var out []peer.ID
	for _, p := range h.d.h.Peers(topic) {
		if !mesh[p] && h.d.links[p] != nil {
			out = append(out, p)
		}
	}
	return out
}

func (h host) mesh(t seacast.TypeID) []peer.ID {
	topic, ok := h.d.cfg.Topics[t]
	if !ok {
		return nil
	}
	return h.d.h.Mesh(topic)
}
