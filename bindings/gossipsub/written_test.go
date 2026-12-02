package gossipsub_test

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/gossipsub"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
)

// codedK is the coded type's threshold: K = 4 of N = chunks.
const codedK = 4

// codedType is the tests' payload with K = 4 of its N chunks, decoded as soon as it completes, by
// seacasttest.Decode: from the chunks the node holds, which must be the published ones, it rebuilds
// the others as published, and gives seacasttest.Object as the object.
type codedType struct{ seacasttest.PayloadType }

func (codedType) Threshold(seacast.GroupID) int                     { return codedK }
func (codedType) DecodeAtK(seacast.GroupID) bool                    { return true }
func (codedType) DecodeLater(seacast.GroupID) (time.Duration, bool) { return 0, false }

func (t codedType) Decode(g seacast.GroupID, held []seacast.IndexedChunk) func() seacast.DecodeResult {
	return func() seacast.DecodeResult { return seacasttest.Decode(g, t.N, codedK, held) }
}

type codedRegistry struct{}

func (codedRegistry) Type(t seacast.TypeID) (seacast.ObjectType, bool) {
	return codedType{seacasttest.PayloadType{N: chunks}}, t == seacast.TypePayload
}

// rxTracer counts the messages its router receives on the payload's topic and their data bytes, as
// a tracer of the router counts a node's received bytes (RecvRPC, len(Data)).
type rxTracer struct{ frames, bytes atomic.Int64 }

func (r *rxTracer) RecvRPC(rpc *pubsub.RPC) {
	for _, m := range rpc.GetPublish() {
		if m.GetTopic() == topic {
			r.frames.Add(1)
			r.bytes.Add(int64(len(m.GetData())))
		}
	}
}

func (r *rxTracer) OnNewOutboundStream(peer.ID, protocol.ID)             {}
func (r *rxTracer) OnClosedOutboundStream(peer.ID)                       {}
func (r *rxTracer) Join(string)                                          {}
func (r *rxTracer) Leave(string)                                         {}
func (r *rxTracer) Graft(peer.ID, string)                                {}
func (r *rxTracer) Prune(peer.ID, string)                                {}
func (r *rxTracer) ValidateMessage(*pubsub.Message)                      {}
func (r *rxTracer) DeliverMessage(*pubsub.Message)                       {}
func (r *rxTracer) RejectMessage(*pubsub.Message, string)                {}
func (r *rxTracer) DuplicateMessage(*pubsub.Message)                     {}
func (r *rxTracer) ThrottlePeer(peer.ID)                                 {}
func (r *rxTracer) SendRPC(*pubsub.RPC, peer.ID)                         {}
func (r *rxTracer) DropRPC(*pubsub.RPC, peer.ID)                         {}
func (r *rxTracer) UndeliverableMessage(*pubsub.Message)                 {}
func (r *rxTracer) SendRPCCompleted(*pubsub.RPC, peer.ID, time.Duration) {}

var _ pubsub.RawTracer = (*rxTracer)(nil)

// tally is one node's instruments: the chunks its Written observer reports written to each peer,
// those marked as repair, its node's and its writer's counters, and its decodes (EventDecoded) with
// the objects they gave.
type tally struct {
	mu      sync.Mutex
	to      map[peer.ID][2]int // frames, bytes
	repair  [2]int
	counts  map[string]int
	decoded int
	objects []any
}

func newTally() *tally { return &tally{to: map[peer.ID][2]int{}, counts: map[string]int{}} }

func (y *tally) written(to peer.ID, cs []gossipsub.WrittenChunk) {
	y.mu.Lock()
	defer y.mu.Unlock()
	for _, c := range cs {
		v := y.to[to]
		y.to[to] = [2]int{v[0] + 1, v[1] + c.Bytes}
		if c.Marks&seacast.MarkRepair != 0 {
			y.repair = [2]int{y.repair[0] + 1, y.repair[1] + c.Bytes}
		}
	}
}

func (y *tally) counted(c seacast.Counter) {
	y.mu.Lock()
	y.counts[seacast.CounterName(c)]++
	y.mu.Unlock()
}

func (y *tally) event(e seacast.NodeEvent) {
	if e.Kind == seacast.EventDecoded {
		y.mu.Lock()
		y.decoded++
		y.objects = append(y.objects, e.Payload)
		y.mu.Unlock()
	}
}

func (y *tally) count(name string) int {
	y.mu.Lock()
	defer y.mu.Unlock()
	return y.counts[name]
}

// writtenNet is n drivers of the coded type on loopback TCP, connected all to all, each with a Written
// observer, counters, a decode worker and a raw tracer.
type writtenNet struct {
	t       *testing.T
	hosts   []host.Host
	ds      []*gossipsub.Driver
	tallies []*tally
	rx      []*rxTracer
}

func newWrittenNet(t *testing.T, n int) *writtenNet {
	nt := &writtenNet{t: t}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() {
		cancel()
		for _, h := range nt.hosts {
			h.Close()
		}
	})
	for range n {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
		if err != nil {
			t.Fatal(err)
		}
		nt.hosts = append(nt.hosts, h)
		y, tr := newTally(), &rxTracer{}
		node := seacasttest.NodeConfig()
		node.PushRebuilt = true
		node.Counted = y.counted
		d := gossipsub.New(gossipsub.Config{
			Node:     node,
			Writer:   seacast.WriterConfig{Cancel: true, Counted: y.counted},
			Registry: codedRegistry{},
			Topics:   map[seacast.TypeID]string{seacast.TypePayload: topic},
			KeyType:  seacast.TypePayload,
			Events:   y.event,
			Written:  y.written,
			Decode:   true,
		})
		ps, err := pubsub.NewGossipSub(ctx, h, append(unsigned(), pubsub.WithRouterHooks(d), pubsub.WithRawTracer(tr))...)
		if err != nil {
			t.Fatal(err)
		}
		tp, err := ps.Join(topic)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tp.Subscribe(); err != nil {
			t.Fatal(err)
		}
		nt.ds, nt.tallies, nt.rx = append(nt.ds, d), append(nt.tallies, y), append(nt.rx, tr)
	}
	for a := range n {
		for b := a + 1; b < n; b++ {
			hb := nt.hosts[b]
			if err := nt.hosts[a].Connect(t.Context(), peer.AddrInfo{ID: hb.ID(), Addrs: hb.Addrs()}); err != nil {
				t.Fatal(err)
			}
		}
	}
	return nt
}

// writtenTo is what every other node's observer reports written to node j: frames and bytes.
func (nt *writtenNet) writtenTo(j int) [2]int {
	var s [2]int
	id := nt.hosts[j].ID()
	for i, y := range nt.tallies {
		if i == j {
			continue
		}
		y.mu.Lock()
		v := y.to[id]
		y.mu.Unlock()
		s = [2]int{s[0] + v[0], s[1] + v[1]}
	}
	return s
}

func (nt *writtenNet) received(j int) [2]int {
	return [2]int{int(nt.rx[j].frames.Load()), int(nt.rx[j].bytes.Load())}
}

// settle waits, up to d, until for every node the observers' writes to it equal its tracer's
// receipts and both stay so for a second. It reports whether they did.
func (nt *writtenNet) settle(d time.Duration) bool {
	var since time.Time
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		eq := true
		for j := range nt.hosts {
			if nt.writtenTo(j) != nt.received(j) {
				eq = false
				break
			}
		}
		switch {
		case !eq:
			since = time.Time{}
		case since.IsZero():
			since = time.Now()
		case time.Since(since) >= time.Second:
			return true
		}
	}
	return false
}

// runWritten publishes published chunks of one group at node 0 of an 8-node network, waits for the
// decodes it expects, and lets the writes settle. It then checks that the observers' writes to each
// node equal what its tracer received; with decodes, that repair was written, at most as much as
// was pushed, that each node but the source decoded once and was handed the group's object, and that cells were rebuilt, at most
// N - K a node; without, that nothing decoded, was rebuilt or was repaired.
func runWritten(t *testing.T, published int) {
	n := 8
	nt := newWrittenNet(t, n)
	time.Sleep(2 * time.Second)

	shards := seacasttest.Payload(1, chunks)[:published]
	res, err := nt.ds[0].Publish(t.Context(), seacast.PublishInput{Shards: shards})
	if err != nil || res.Refused {
		t.Fatalf("publish of %d chunks: %+v, %v", published, res, err)
	}
	decodes := published >= codedK
	if decodes {
		for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
			all := true
			for i := 1; i < n; i++ {
				nt.tallies[i].mu.Lock()
				all = all && nt.tallies[i].decoded > 0
				nt.tallies[i].mu.Unlock()
			}
			if all {
				break
			}
		}
	} else {
		time.Sleep(3 * time.Second)
	}
	settled := nt.settle(15 * time.Second)

	var repair [2]int
	var repairPush, rebuilt int
	for i, y := range nt.tallies {
		y.mu.Lock()
		rep, dec, objects := y.repair, y.decoded, slices.Clone(y.objects)
		y.mu.Unlock()
		repair = [2]int{repair[0] + rep[0], repair[1] + rep[1]}
		rp, cr := y.count("RepairPush"), y.count("CellRebuilt")
		repairPush += rp
		rebuilt += cr
		t.Logf("node %d: written to it %v, received %v; repair written %v, RepairPush %d, CellRebuilt %d, Decoded %d, "+
			"EventDecoded %d, Delivered %d (+ CellRebuilt = %d), Cancelled %d, DecodeFailed %d",
			i, nt.writtenTo(i), nt.received(i), rep, rp, cr, y.count("Decoded"), dec, y.count("Delivered"),
			y.count("Delivered")+cr, y.count("Cancelled"), y.count("DecodeFailed"))
		if cr > chunks-codedK {
			t.Errorf("node %d: CellRebuilt %d, want at most N - K = %d", i, cr, chunks-codedK)
		}
		for _, o := range objects {
			if want := seacasttest.Object(shards[0].Group); o != want {
				t.Errorf("node %d was handed the object %v, want %q", i, o, want)
			}
		}
		switch {
		case decodes && i > 0 && dec != 1:
			t.Errorf("node %d: EventDecoded %d times, want 1", i, dec)
		case !decodes && (dec != 0 || cr != 0 || rp != 0 || rep[0] != 0):
			t.Errorf("node %d decoded or repaired with %d chunks published: EventDecoded %d, CellRebuilt %d, RepairPush %d, repair written %v",
				i, published, dec, cr, rp, rep)
		}
	}
	if !settled {
		for j := range nt.hosts {
			if w, r := nt.writtenTo(j), nt.received(j); w != r {
				t.Errorf("conservation at node %d: written to it %v (frames, bytes), its tracer received %v", j, w, r)
			}
		}
	}
	t.Logf("all nodes: repair written %v, RepairPush %d, CellRebuilt %d", repair, repairPush, rebuilt)
	if decodes && (repair[0] == 0 || repair[0] > repairPush) {
		t.Errorf("repair frames written %d, want above 0 and at most RepairPush's %d", repair[0], repairPush)
	}
	if decodes && rebuilt == 0 {
		t.Errorf("no cell rebuilt over the nodes' decodes")
	}
}

// On 8 drivers of a K = 4 of N = 8 type, every chunk the Written observers report written to a node
// is one its router's tracer counts received, frame for frame and byte for byte; the decodes rebuild
// cells and push repair, which the observers see marked; each node but the source decodes once.
func TestWrittenAgainstTracer(t *testing.T) { runWritten(t, chunks) }

// With 3 of the 8 chunks published no node reaches K, so nothing decodes, nothing is rebuilt and no
// repair is pushed or written; the writes still match the receipts.
func TestWrittenNoDecode(t *testing.T) { runWritten(t, 3) }
