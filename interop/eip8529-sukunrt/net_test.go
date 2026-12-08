package interop

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	wlibp2p "github.com/sukunrt/go-waggle/libp2p"
	"github.com/sukunrt/go-waggle/pb"
	gw "github.com/sukunrt/go-waggle/waggle"
	"github.com/sukunrt/go-waggle/woof"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/bindings/waggle/eip8529"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
	"github.com/cskiraly/seacast-go/wire"
)

const (
	// topicName is the aggregates' topic on both kinds of node, as the woof package's tests name it.
	topicName = "/eth2/00000000/beacon_aggregate_and_proof/ssz_snappy"
	// typeAggregate is the aggregates' object type on our nodes.
	typeAggregate seacast.TypeID = 3
	slotLen                      = 12 * time.Second
	// nowSlot is the slot the clocks are in when a net is made, a second into it.
	nowSlot = 10
)

// profile is a timing profile of both kinds of node: EIP-8529's 0/0, where only an aggregate's
// source pushes and a node asks at once, and the 27 November draft's 250/100, where a relay
// pushes to two peers for 250 ms and a node asks once 100 ms have run. A push phase of 0 turns
// seacast-go's phase off rather than closing it, so our 0/0 gives the relays no push budget.
type profile struct {
	name   string
	ours   func(c *seacast.Config)
	theirs func(c *woof.Config)
}

var (
	eipTimes = profile{"0/0", func(c *seacast.Config) { c.RNode, c.SourceR = 0, 2 },
		func(c *woof.Config) { c.PushPhase, c.RequestDelay = 0, 0 }}
	draftTimes = profile{"250/100", func(c *seacast.Config) {
		c.RNode, c.SourceR, c.PushPhase, c.StartDelay = 2, 2, 250*time.Millisecond, 100*time.Millisecond
	}, func(*woof.Config) {}}
)

// pair is a directed pair of nodes and an aggregate: what a header count is kept by.
type pair struct {
	from, to peer.ID
	id       eip8529.AggregateID
}

// tnode is a node of either kind on a libp2p host with go-waggle: ours runs the binding in EIP-8529's
// format with package eip8529, theirs the woof package. Both check headers and proofs the same way
// (checkHeader).
type tnode struct {
	i    int
	ours bool
	h    host.Host
	w    *gw.Waggle

	b *waggle.Binding // ours
	t *eip8529.Type   // ours

	topic *gw.Topic  // theirs
	wf    *woof.Woof // theirs

	violations atomic.Int32 // ours: what the binding and the package reported
	mu         sync.Mutex
	got        map[eip8529.AggregateID][][]byte // the proofs the node reassembled
	checked    map[eip8529.AggregateID]int      // the headers the node's client checked
	faults     []string                         // ours: the node's faults
	drops      []string                         // theirs: what the validation dropped
	held       chan struct{}                    // while open, the node's header checks wait
	started    chan struct{}                    // with a hold, told when a header check starts

	// The requests check's record (requests_test.go).
	asks    []seacast.TraceEvent[peer.ID]           // ours: its asks of theirs and the chunks theirs sent it, in order
	wants   []want                                  // ours: the requests theirs sent it, as read
	written map[link][]uint32                       // ours: the chunks it wrote to theirs, in order
	ids     map[seacast.GroupID]eip8529.AggregateID // ours: the aggregate of each group it read a message of
	recv    map[recvKey][]time.Time                 // theirs: when each chunk from ours came, in order
	msgs    []theirMsg                              // theirs: every message it sent and received, in order
}

// theirMsg is a message one of theirs sent or received (woof.Config.OnMessage), with when.
type theirMsg struct {
	at   time.Time
	sent bool
	p    peer.ID
	id   eip8529.AggregateID
	kind woof.Kind
}

// exchanged is what kinds of message theirs and p sent each other about id since t, by direction.
func (n *tnode) exchanged(p peer.ID, id eip8529.AggregateID, since time.Time) (sent, received map[woof.Kind]int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	sent, received = map[woof.Kind]int{}, map[woof.Kind]int{}
	for _, m := range n.msgs {
		if m.p != p || m.id != id || m.at.Before(since) {
			continue
		}
		if m.sent {
			sent[m.kind]++
		} else {
			received[m.kind]++
		}
	}
	return sent, received
}

func (n *tnode) String() string {
	if n.ours {
		return fmt.Sprintf("ours %d", n.i)
	}
	return fmt.Sprintf("theirs %d", n.i)
}

func (n *tnode) reassembled(id eip8529.AggregateID, proof []byte) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.got[id] = append(n.got[id], bytes.Clone(proof))
}

func (n *tnode) proofs(id eip8529.AggregateID) [][]byte {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.got[id])
}

func (n *tnode) headerChecked(id eip8529.AggregateID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.checked[id]++
	select {
	case n.started <- struct{}{}:
	default:
	}
}

// tnet is the nodes of a test, on a clock a second into slot nowSlot, and the headers each node
// received, by sender, receiver and aggregate.
type tnet struct {
	t       *testing.T
	ctx     context.Context
	prof    profile
	genesis time.Time
	nodes   []*tnode

	mu      sync.Mutex
	headers map[pair]int
	relinks map[[2]peer.ID]bool // the pairs relinked, in both orders: the header and request checks pass them over
	start   time.Time
	trace   []string // the messages theirs sent and received and ours received, logged if the test fails
}

// newNet makes a node for each entry of kinds, ours where it is true, under profile p.
func newNet(t *testing.T, p profile, kinds ...bool) *tnet {
	ctx, cancel := context.WithCancel(t.Context())
	tn := &tnet{t: t, ctx: ctx, prof: p, genesis: time.Now().Add(-nowSlot*slotLen - time.Second), headers: map[pair]int{},
		relinks: map[[2]peer.ID]bool{}, start: time.Now()}
	var wg sync.WaitGroup
	var closers []func()
	t.Cleanup(func() {
		if t.Failed() {
			tn.mu.Lock()
			for _, l := range tn.trace {
				t.Log(l)
			}
			tn.mu.Unlock()
		}
		cancel()
		wg.Wait()
		for _, c := range slices.Backward(closers) {
			c()
		}
	})
	for i, ours := range kinds {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
		if err != nil {
			t.Fatal(err)
		}
		closers = append(closers, func() { h.Close() })
		w := gw.NewWaggle()
		w.Start()
		closers = append(closers, w.Close)
		stop, err := wlibp2p.ConfigureHost(w, h)
		if err != nil {
			t.Fatal(err)
		}
		closers = append(closers, stop)
		n := &tnode{i: i, ours: ours, h: h, w: w, got: map[eip8529.AggregateID][][]byte{},
			checked: map[eip8529.AggregateID]int{}, written: map[link][]uint32{},
			ids: map[seacast.GroupID]eip8529.AggregateID{}, recv: map[recvKey][]time.Time{}}
		tn.nodes = append(tn.nodes, n)
		if ours {
			b := tn.ourNode(n)
			wg.Go(func() { b.Run(ctx) })
		} else {
			tn.theirNode(n)
			closers = append(closers, n.wf.Close)
		}
	}
	return tn
}

// ourNode sets n up as ours: the binding in EIP-8529's format on the aggregates' topic, with
// package eip8529, the test's node config and the profile's timings.
func (tn *tnet) ourNode(n *tnode) *waggle.Binding {
	clock := eip8529.Clock{Genesis: tn.genesis, Slot: slotLen, Disparity: 500 * time.Millisecond, Now: time.Now}
	var b *waggle.Binding
	n.t = eip8529.New(eip8529.Config{Type: typeAggregate, Checks: ourChecks{n}, Clock: clock,
		Gate: func(key [32]byte) {
			go b.Driver().Do(tn.ctx, func(nd *seacast.Node[peer.ID], now time.Time) { nd.HeaderValidated(now, key) })
		},
		Violation: func(p peer.ID, err error) {
			n.violations.Add(1)
			tn.t.Logf("%v: a violation of %s: %v", n, p, err)
		}})
	cfg := waggle.Config{Types: []seacast.TypeID{typeAggregate},
		Attached: map[seacast.TypeID]waggle.Attached{typeAggregate: n.t}, Wire: waggle.WireEIP8529,
		TopicName: func(seacast.TypeID) string { return topicName },
		Driver: driver.Config{Node: seacasttest.NodeConfig(), Registry: registry{n.t}, Decode: true,
			Events: func(e seacast.NodeEvent) {
				switch {
				case e.Kind == seacast.EventDecoded:
					if a, ok := e.Payload.(eip8529.Aggregate); ok {
						n.reassembled(a.ID, a.Proof)
					}
				case e.Kind == seacast.EventFault:
					n.mu.Lock()
					n.faults = append(n.faults, fmt.Sprintf("%v", e.Fault))
					n.mu.Unlock()
				}
			}},
		Violation: func(p peer.ID, err error) {
			n.violations.Add(1)
			tn.t.Logf("%v: a violation of %s: %v", n, p, err)
		},
		Read: func(from peer.ID, m wire.Message, op *pb.ObjectPieces) {
			id, _ := eip8529.ParseID(op.GetObjectID())
			tn.mu.Lock()
			tn.trace = append(tn.trace, fmt.Sprintf("%v %v from %s (aggregator %d): %T %s", time.Since(tn.start).Round(time.Millisecond),
				n, tn.name(from), id.Aggregator, m, describe(m)))
			tn.mu.Unlock()
			if _, ok := m.(wire.Chunk); ok {
				tn.headerRead(from, n.h.ID(), op)
			}
			if !tn.theirs(from) {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			g := groupOf(m)
			n.ids[g] = id
			if w, ok := m.(wire.Want); ok {
				n.wants = append(n.wants, want{p: from, g: g, at: time.Now(), idx: w.Bits.Indices()})
			}
		},
		Written: func(to peer.ID, chunks []driver.WrittenChunk) {
			if !tn.theirs(to) {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			for _, c := range chunks {
				k := link{to, c.Group}
				n.written[k] = append(n.written[k], c.Index)
			}
		},
		Trace: func(e seacast.TraceEvent[peer.ID]) {
			if !tn.theirs(e.Peer) || e.Kind == seacast.TraceAsk && e.Why == seacast.AskWhyProbe {
				return
			}
			n.mu.Lock()
			n.asks = append(n.asks, e)
			n.mu.Unlock()
		}}
	woofOptions(&cfg.Driver.Node, &cfg.Driver.Writer)
	cfg.Driver.Node.PendingPerPeer = seacast.DefaultLimits.PendingPerPeer
	tn.prof.ours(&cfg.Driver.Node)
	var err error
	if b, err = waggle.New(n.h, n.w, cfg); err != nil {
		tn.t.Fatal(err)
	}
	n.b = b
	return b
}

// woofWindow is an ask's window and a peer's promise: EIP-8529's REQUEST_TIMEOUT and
// REQUEST_TIMEOUT_PER_BYTE for each byte of the largest chunk, as theirs set by default.
var woofWindow = 500*time.Millisecond + eip8529.MaxChunkSize*16*time.Microsecond

// woofOptions sets nc and wc to seacast-go 0.8.0's options for EIP-8529's rules (its WOOF
// options), but for the push budget and the timings, which the profile sets:
//   - no relations of its own, so every topic peer is told of each chunk a node takes;
//   - the source offers every other peer the chunks at publish (Paced, SourceOffersPublish), with
//     no striping;
//   - a node asks a peer for one index of a group at a time and the next when a chunk comes
//     (MAX_REQUESTS_PER_PEER 1: OneAskPerPeer, no AskCap), the rarest first; an ask's window and the
//     peer's promise are woofWindow, and a peer that misses it is not parked;
//   - choose_push's ties go by a hash of the chunk and the peer;
//   - one retransmission, no serve limit of the core's, no IHAVE limits;
//   - the writer writes a chunk to a peer once on a link (the binding's EIP-8529 format keeps the
//     record per peer).
func woofOptions(nc *seacast.Config, wc *seacast.WriterConfig) {
	wc.SendOnce = true
	nc.Relations = false
	nc.Paced, nc.SourceOffersPublish, nc.Stripe = true, true, false
	nc.OneAskPerPeer = true
	nc.AskCap, nc.AskCapH = false, 0
	nc.AskOrder = seacast.AskRarest
	nc.PushTieBreak = seacast.TieHash
	nc.Window, nc.Promise = woofWindow, woofWindow
	nc.ParkTTL = 0
	nc.Retransmissions = 1
	nc.ServeLimit = 0
	nc.IHaveLimits = false
}

// headerRead counts a header that op, a message from to to, carries.
func (tn *tnet) headerRead(from, to peer.ID, op *pb.ObjectPieces) {
	p, err := eip8529.DecodePieces(op.GetPieces())
	id, ierr := eip8529.ParseID(op.GetObjectID())
	if err != nil || ierr != nil || p.Header == nil {
		return
	}
	tn.mu.Lock()
	defer tn.mu.Unlock()
	tn.headers[pair{from, to, id}]++
}

// theirNode sets n up as theirs: the woof package on the aggregates' topic, with its recommended
// parameters and the profile's timings.
func (tn *tnet) theirNode(n *tnode) {
	cfg := woof.DefaultConfig()
	cfg.GenesisTime = tn.genesis
	tn.prof.theirs(&cfg)
	cfg.OnMessage = func(sent bool, p peer.ID, id woof.AggregateID, kind woof.Kind, size int) {
		tn.mu.Lock()
		defer tn.mu.Unlock()
		dir := "from"
		if sent {
			dir = "to"
		}
		tn.trace = append(tn.trace, fmt.Sprintf("%v %v %s %s (aggregator %d): %s, %d bytes", time.Since(tn.start).Round(time.Millisecond),
			n, dir, tn.name(p), id.AggregatorIndex, kind, size))
		if !sent && kind == woof.KindHeaderChunk {
			tn.headers[pair{p, n.h.ID(), ourID(id)}]++
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		now := time.Now()
		n.msgs = append(n.msgs, theirMsg{now, sent, p, ourID(id), kind})
		if !sent && (kind == woof.KindChunk || kind == woof.KindHeaderChunk) && !tn.theirs(p) {
			k := recvKey{p, ourID(id)}
			n.recv[k] = append(n.recv[k], now)
		}
	}
	cfg.OnDrop = func(p peer.ID, res woof.Result, reason woof.Reason) {
		n.mu.Lock()
		n.drops = append(n.drops, fmt.Sprintf("%s from %s: %d", reason, p, res))
		n.mu.Unlock()
	}
	var wf *woof.Woof
	topic, err := n.w.NewTopic(topicName, woof.SendQueueSize, func(ctx context.Context, p peer.ID) { wf.OnSendComplete(ctx, p) })
	if err != nil {
		tn.t.Fatal(err)
	}
	wf = woof.New(topic, cfg, theirApp{n})
	n.topic, n.wf = topic, wf
	if err := topic.Subscribe(); err != nil {
		tn.t.Fatal(err)
	}
	wf.Start()
}

// connect connects nodes a and b, and waits until each can write to the other on the topic. With
// one of theirs, it then waits two of their announce intervals, so that their woof has the peer too.
// That wait works around a stall of the woof package: it adds a peer only when it refreshes its
// peers (every AnnounceInterval), its schedule passes over a peer it hasn't added, and adding the
// peer marks no aggregate for requests. So an aggregate whose only announcer announced before the
// refresh is never asked for. Without the wait, a source of theirs that publishes at once can leave
// a peer of theirs stalled. Remove the wait once the woof package asks a peer it adds late.
func (tn *tnet) connect(a, b int) {
	tn.t.Helper()
	tn.link(a, b)
	if !tn.nodes[a].ours || !tn.nodes[b].ours {
		time.Sleep(2 * woof.DefaultConfig().AnnounceInterval)
	}
}

// link connects nodes a and b, and waits until each can write to the other on the topic, without
// connect's wait for their woof.
func (tn *tnet) link(a, b int) {
	tn.t.Helper()
	ha, hb := tn.nodes[a].h, tn.nodes[b].h
	if err := ha.Connect(tn.ctx, peer.AddrInfo{ID: hb.ID(), Addrs: hb.Addrs()}); err != nil {
		tn.t.Fatal(err)
	}
	for end := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if tn.writes(a, b) && tn.writes(b, a) {
			break
		}
		if time.Now().After(end) {
			tn.t.Fatalf("%v and %v: no link after 10 s", tn.nodes[a], tn.nodes[b])
		}
	}
}

// writes says whether node a can write to node b on the topic: ours has a link to b, theirs a send
// stream with room.
func (tn *tnet) writes(a, b int) bool {
	n, p := tn.nodes[a], tn.nodes[b].h.ID()
	if n.ours {
		return slices.Contains(n.b.Peers(), p)
	}
	return slices.Contains(n.topic.PeersWithCapacity(), p)
}

// published is an aggregate a node published: its id, its SignedAggregateHeader and its proof.
type published struct {
	src    int
	id     eip8529.AggregateID
	header []byte
	proof  []byte
}

// publish has node src publish an aggregate of slot and aggregator, with a proof of n bytes.
func (tn *tnet) publish(src int, slot, aggregator uint64, n int) published {
	tn.t.Helper()
	proof := make([]byte, n)
	for i := range proof {
		proof[i] = byte(i*31 + i/251 + int(aggregator))
	}
	header := signedAggregateHeader(slot, aggregator, eip8529.ProofChunksRoot(proof))
	h, err := eip8529.ParseHeader(header)
	if err != nil {
		tn.t.Fatal(err)
	}
	id := eip8529.AggregateID{Slot: slot, Aggregator: aggregator, HeaderRoot: sha256.Sum256(h.Message)}
	nd := tn.nodes[src]
	if nd.ours {
		got, res, err := nd.t.Publish(tn.ctx, nd.b.Driver(), header, proof)
		if err != nil || res.Refused || got != id {
			tn.t.Fatalf("%v publish: %+v, %v (id %v, want %v)", nd, res, err, got, id)
		}
	} else if err := nd.wf.Publish(theirID(id), header, proof); err != nil {
		tn.t.Fatalf("%v publish: %v", nd, err)
	}
	return published{src, id, header, proof}
}

// await waits up to d for every node but each aggregate's source to reassemble it, then a while for
// a second reassembly, and reports the nodes that didn't reassemble it once, with its bytes.
func (tn *tnet) await(d time.Duration, as ...published) {
	tn.t.Helper()
	done := func() bool {
		for _, a := range as {
			for _, n := range tn.nodes {
				if n.i != a.src && len(n.proofs(a.id)) == 0 {
					return false
				}
			}
		}
		return true
	}
	for end := time.Now().Add(d); time.Now().Before(end) && !done(); {
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(500 * time.Millisecond) // a second reassembly would come in this
	for _, a := range as {
		for _, n := range tn.nodes {
			got := n.proofs(a.id)
			want := 1
			if n.i == a.src {
				want = 0
			}
			if len(got) != want {
				tn.t.Errorf("%v reassembled %v's aggregate (slot %d, aggregator %d) %d times, want %d", n, tn.nodes[a.src],
					a.id.Slot, a.id.Aggregator, len(got), want)
			}
			for _, p := range got {
				if !bytes.Equal(p, a.proof) {
					tn.t.Errorf("%v reassembled a proof of %d bytes for %v's of %d", n, len(p), tn.nodes[a.src], len(a.proof))
				}
			}
		}
	}
}

// clean reports a REJECT on either side, and a header a node received twice from one peer. It logs
// the IGNOREs of theirs and the counts of ours.
func (tn *tnet) clean() {
	tn.t.Helper()
	for _, n := range tn.nodes {
		n.mu.Lock()
		faults, drops := slices.Clone(n.faults), slices.Clone(n.drops)
		n.mu.Unlock()
		if n.ours {
			if v := n.violations.Load(); v > 0 || len(faults) > 0 {
				tn.t.Errorf("%v: %d violations, faults %v", n, v, faults)
			}
			c := n.b.EIP8529Counts()
			if c.Shrunk+c.ShrunkAcross+c.Repeated+c.RepeatedAcross+c.Requested+c.RequestedAcross > 0 {
				tn.t.Errorf("%v counted %+v", n, c)
			}
			tn.t.Logf("%v counts %+v", n, c)
			continue
		}
		s := n.wf.Stats()
		tn.t.Logf("%v stats %+v", n, s)
		var rejects int64
		for _, r := range s.Rejects {
			rejects += r
		}
		if byPeer := n.wf.RejectsByPeer(); rejects > 0 || len(byPeer) > 0 {
			tn.t.Errorf("%v: REJECTs %v, by peer %v", n, s.Rejects, byPeer)
		}
		if len(drops) > 0 {
			tn.t.Logf("%v dropped %d: %v", n, len(drops), drops)
		}
	}
	tn.checkRequests()
	tn.mu.Lock()
	defer tn.mu.Unlock()
	for k, c := range tn.headers {
		if c > 1 && tn.relinks[[2]peer.ID{k.from, k.to}] {
			tn.t.Logf("%s sent %s the header of (slot %d, aggregator %d) %d times, across a relink", tn.name(k.from),
				tn.name(k.to), k.id.Slot, k.id.Aggregator, c)
		} else if c > 1 {
			tn.t.Errorf("%s sent %s the header of (slot %d, aggregator %d) %d times", tn.name(k.from), tn.name(k.to),
				k.id.Slot, k.id.Aggregator, c)
		}
	}
}

// theirs says whether p is one of theirs.
func (tn *tnet) theirs(p peer.ID) bool {
	for _, n := range tn.nodes {
		if n.h.ID() == p {
			return !n.ours
		}
	}
	return false
}

// relinked says whether a and b were relinked.
func (tn *tnet) relinked(a, b peer.ID) bool {
	tn.mu.Lock()
	defer tn.mu.Unlock()
	return tn.relinks[[2]peer.ID{a, b}]
}

// hold has node i's header checks wait from now until the function it returns is called, or the
// test ends. started is told when a header check starts.
func (tn *tnet) hold(i int) (release func(), started <-chan struct{}) {
	ch, s := make(chan struct{}), make(chan struct{}, 1)
	n := tn.nodes[i]
	n.mu.Lock()
	n.held, n.started = ch, s
	n.mu.Unlock()
	release = sync.OnceFunc(func() { close(ch) })
	tn.t.Cleanup(release)
	return release, s
}

// waitHeld waits while n's header checks are held.
func (n *tnode) waitHeld() {
	n.mu.Lock()
	ch := n.held
	n.mu.Unlock()
	if ch != nil {
		<-ch
	}
}

// cut closes the connection of nodes a and b and waits until neither can write to the other. From
// then on the header and request checks pass over the pair, which is to be linked again. It gives
// the time both ends saw the link down: what they send each other after it goes on the next link.
func (tn *tnet) cut(a, b int) (down time.Time) {
	tn.t.Helper()
	pa, pb := tn.nodes[a].h.ID(), tn.nodes[b].h.ID()
	tn.mu.Lock()
	tn.relinks[[2]peer.ID{pa, pb}], tn.relinks[[2]peer.ID{pb, pa}] = true, true
	tn.mu.Unlock()
	if err := tn.nodes[a].h.Network().ClosePeer(pb); err != nil {
		tn.t.Fatal(err)
	}
	tn.waitFor(10*time.Second, fmt.Sprintf("unlink of %v and %v", tn.nodes[a], tn.nodes[b]), func() bool {
		return !tn.writes(a, b) && !tn.writes(b, a)
	})
	return time.Now()
}

// within waits up to d for f to hold, and says whether it did.
func within(d time.Duration, f func() bool) bool {
	for end := time.Now().Add(d); !f(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			return false
		}
	}
	return true
}

// waitFor waits up to d for f to hold, and fails the test if it doesn't.
func (tn *tnet) waitFor(d time.Duration, what string, f func() bool) {
	tn.t.Helper()
	for end := time.Now().Add(d); !f(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			tn.t.Fatalf("no %s after %v", what, d)
		}
	}
}

func (tn *tnet) name(p peer.ID) string {
	for _, n := range tn.nodes {
		if n.h.ID() == p {
			return n.String()
		}
	}
	return p.String()
}

// checkHeader is both kinds' check of a header against its id: it is a SignedAggregateHeader whose
// AggregateHeader's SHA-256 is the id's root, of the id's slot and aggregator. It gives the
// header's proof_chunks_root.
func checkHeader(id eip8529.AggregateID, header []byte) (eip8529.Root, bool) {
	h, err := eip8529.ParseHeader(header)
	if err != nil || sha256.Sum256(h.Message) != [32]byte(id.HeaderRoot) || h.Slot != id.Slot || h.Aggregator != id.Aggregator {
		return eip8529.Root{}, false
	}
	return h.ProofChunksRoot, true
}

// ourChecks is our nodes' client: every id passes, the header's root is the SHA-256 of its
// AggregateHeader, and a header's check ends on a goroutine of its own, once a hold ends.
type ourChecks struct{ n *tnode }

func (ourChecks) CheckID(eip8529.AggregateID) error { return nil }

func (ourChecks) HeaderRoot(m []byte) (eip8529.Root, error) { return sha256.Sum256(m), nil }

func (c ourChecks) VerifyHeader(id eip8529.AggregateID, header []byte, done func(error)) {
	c.n.headerChecked(id)
	go func() {
		c.n.waitHeld()
		done(nil)
	}()
}

func (ourChecks) VerifyAggregate(_ eip8529.AggregateID, header, proof []byte) error {
	h, err := eip8529.ParseHeader(header)
	if err != nil || eip8529.ProofChunksRoot(proof) != h.ProofChunksRoot {
		return fmt.Errorf("a proof that isn't its header's")
	}
	return nil
}

// theirApp is their nodes' App: every id passes, and the checks are checkHeader and the proof's
// root, each answered on a goroutine of its own, a header's once a hold ends.
type theirApp struct{ n *tnode }

func (theirApp) CheckID(woof.AggregateID) woof.Result { return woof.Accept }

func (a theirApp) VerifyHeader(req woof.HeaderRequest) {
	a.n.headerChecked(ourID(req.ID))
	go func() {
		a.n.waitHeld()
		if root, ok := checkHeader(ourID(req.ID), req.Header); ok {
			a.n.wf.HeaderResult(req, woof.Accept, woof.Root(root))
		} else {
			a.n.wf.HeaderResult(req, woof.Reject, woof.Root{})
		}
	}()
}

func (a theirApp) VerifyAggregate(req woof.AggregateRequest) {
	root, ok := checkHeader(ourID(req.ID), req.Header)
	ok = ok && eip8529.ProofChunksRoot(req.Proof) == root
	if ok {
		a.n.reassembled(ourID(req.ID), req.Proof)
	}
	go a.n.wf.AggregateResult(req, ok)
}

func ourID(id woof.AggregateID) eip8529.AggregateID {
	return eip8529.AggregateID{Slot: id.Slot, Aggregator: id.AggregatorIndex, HeaderRoot: eip8529.Root(id.HeaderRoot)}
}

func theirID(id eip8529.AggregateID) woof.AggregateID {
	return woof.AggregateID{Slot: id.Slot, AggregatorIndex: id.Aggregator, HeaderRoot: woof.Root(id.HeaderRoot)}
}

// registry runs one eip8529 type as the aggregates.
type registry struct{ t *eip8529.Type }

func (r registry) Type(t seacast.TypeID) (seacast.ObjectType, bool) { return r.t, t == typeAggregate }

// signedAggregateHeader is a SignedAggregateHeader of slot and aggregator whose proof_chunks_root is
// root, with a zero signature and a committee of 8 validators.
func signedAggregateHeader(slot, aggregator uint64, root eip8529.Root) []byte {
	const sig, data, bits = eip8529.SignatureSize, 128, 2
	le := binary.LittleEndian
	b := le.AppendUint32(nil, 4+sig)
	b = append(b, make([]byte, sig)...)
	b = le.AppendUint64(b, aggregator)
	b = le.AppendUint32(b, 44)
	b = append(b, root[:]...)
	b = le.AppendUint32(b, 4+data+bits)
	b = le.AppendUint64(b, slot)
	b = append(b, make([]byte, data-8+bits)...)
	return append(b, 0xff, 0x01)
}

// describe is what a trace line says of m.
func describe(m wire.Message) string {
	switch m := m.(type) {
	case wire.Chunk:
		return fmt.Sprintf("chunk %d", m.Index)
	case wire.Have:
		return fmt.Sprintf("have %d chunks, offer %t", m.Bits.Count(), m.Offer)
	case wire.Want:
		return fmt.Sprintf("want %v", m.Bits.Indices())
	}
	return ""
}
