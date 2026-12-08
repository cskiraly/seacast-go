package waggle_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/bindings/waggle/eip8529"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
	"github.com/cskiraly/seacast-go/wire"
)

// eipLink is an in-memory link from one binding's node to another's in EIP-8529's format. Each
// message is written as the binding's sender writes it (its encode, then its hand-off), read as its
// reader decodes it, and handed to the other's driver, a frame of its own. It runs no go-waggle, and
// none of the reader's early buffer: the drivers run before their links come up.
type eipLink struct {
	from, to     *waggle.Binding
	fromID, toID peer.ID
	refused      *atomic.Int32 // the messages the reader's decode refused
	// arrived, if set, is told of each chunk read, after the decode and before the driver gets it.
	arrived func(from peer.ID, g seacast.GroupID)
}

func (l eipLink) Send(ctx context.Context, msgs []wire.Message) error {
	_, err := l.SendSkipping(ctx, msgs)
	return err
}

// SendSkipping writes msgs in order, and reports the positions of those the binding doesn't write
// to the peer. As in the binding's sender, a chunk whose group ended before its hand-off is
// released.
func (l eipLink) SendSkipping(ctx context.Context, msgs []wire.Message) ([]int, error) {
	var skipped []int
	for k, m := range msgs {
		if err := ctx.Err(); err != nil {
			return skipped, err
		}
		op, _, err := waggle.EncodeTo(l.from, l.toID, m)
		if err != nil {
			return skipped, err
		}
		if op == nil {
			skipped = append(skipped, k)
			continue
		}
		if !waggle.HandOff(l.from, l.toID, m, op) {
			if c, ok := m.(wire.Chunk); ok {
				waggle.Release(l.from, l.toID, c)
			}
			skipped = append(skipped, k)
			continue
		}
		read, err := waggle.DecodeEIP(l.to, l.fromID, op)
		if err != nil {
			l.refused.Add(1)
			continue
		}
		for _, r := range read {
			if c, ok := r.(wire.Chunk); ok && l.arrived != nil {
				l.arrived(l.fromID, c.Group)
			}
			if err := l.to.Driver().Receive(ctx, l.fromID, seacast.Frame{r}); err != nil {
				return skipped, err
			}
		}
	}
	return skipped, nil
}

// memWoofNet is n nodes that run package eip8529's aggregates in EIP-8529's format, as newWoofNet's
// do, without libp2p hosts: their bindings aren't run, their drivers are, and eipLinks join them.
type memWoofNet struct {
	t   *testing.T
	ids []peer.ID
	bs  []*waggle.Binding
	ws  []*woofNode
	rec *seacasttest.Record

	refused, violations atomic.Int32
}

// pendingTrack bounds from above, per node and sender, the copies the node's deferred store holds
// (seacast.Config.PendingPerPeer): a chunk counts from its arrival while the node's type checks its
// group's header (the type isn't Authenticable for the group) until that header's gate opens
// (HeaderValidated has run). It also counts the copies the core drops before its store, such as one
// whose gate opened before the node took it, so its peak is at least the store's.
type pendingTrack struct {
	mu   sync.Mutex
	held []map[peer.ID]map[[32]byte]int // per node, sender and group key
	of   []map[peer.ID]int              // per node and sender
	peak int
}

func newPendingTrack(n int) *pendingTrack {
	k := &pendingTrack{held: make([]map[peer.ID]map[[32]byte]int, n), of: make([]map[peer.ID]int, n)}
	for i := range n {
		k.held[i], k.of[i] = map[peer.ID]map[[32]byte]int{}, map[peer.ID]int{}
	}
	return k
}

// arrived counts a chunk of g from p at node i, whose type is ty, if ty checks g's header. The check
// and the count are one step under k.mu, so a count is never made after the gate it waits for opened.
func (k *pendingTrack) arrived(i int, ty *eip8529.Type, p peer.ID, g seacast.GroupID) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if ty.Authenticable(g) {
		return
	}
	if k.held[i][p] == nil {
		k.held[i][p] = map[[32]byte]int{}
	}
	k.held[i][p][g.Key()]++
	k.of[i][p]++
	k.peak = max(k.peak, k.of[i][p])
}

// opened is the opening of node i's gate for the header of key: its copies leave the store.
func (k *pendingTrack) opened(i int, key [32]byte) {
	k.mu.Lock()
	defer k.mu.Unlock()
	for p, keys := range k.held[i] {
		k.of[i][p] -= keys[key]
		delete(keys, key)
	}
}

// Peak is the most copies a node held of one sender at once.
func (k *pendingTrack) Peak() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.peak
}

// newMemWoofNet is n such nodes, on a clock at slot 10, linked both ways along links, with set
// changing node i's client checks and waggle.Config first, if set is not nil, and track, if not
// nil, told of what the nodes defer. It runs in t's bubble (synctest).
func newMemWoofNet(t *testing.T, n int, links [][2]int, track *pendingTrack, set func(i int, w *woofNode, c *waggle.Config)) *memWoofNet {
	m := &memWoofNet{t: t, rec: &seacasttest.Record{}, ids: make([]peer.ID, n), bs: make([]*waggle.Binding, n),
		ws: make([]*woofNode, n)}
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	t.Cleanup(func() { cancel(); wg.Wait() })
	clock := eip8529.Clock{Genesis: time.Now().Add(-10*12*time.Second - time.Second), Slot: 12 * time.Second,
		Disparity: 500 * time.Millisecond, Now: time.Now}
	for i := range n {
		m.ids[i] = peer.ID(fmt.Sprintf("node-%d", i))
		w := &woofNode{checks: &clientChecks{}}
		w.t = eip8529.New(eip8529.Config{Type: typeAggregate, Checks: w.checks, Clock: clock,
			Gate: func(key [32]byte) {
				go func() {
					m.bs[i].Driver().Do(ctx, func(n *seacast.Node[peer.ID], now time.Time) { n.HeaderValidated(now, key) })
					if track != nil {
						track.opened(i, key)
					}
				}()
			},
			Violation: func(peer.ID, error) { m.violations.Add(1) },
			Retained: func(_ eip8529.AggregateID, index int, _ time.Time) {
				w.mu.Lock()
				w.log = append(w.log, fmt.Sprintf("r%d", index))
				w.mu.Unlock()
			}})
		m.ws[i] = w
		rec := m.rec.Events(i)
		cfg := waggle.Config{Types: []seacast.TypeID{typeAggregate},
			Attached: map[seacast.TypeID]waggle.Attached{typeAggregate: w.t}, Wire: waggle.WireEIP8529,
			Driver: driver.Config{Node: seacasttest.NodeConfig(), Registry: aggregateRegistry{w.t}, Decode: true,
				Events: func(e seacast.NodeEvent) {
					rec(e)
					if a, ok := e.Payload.(eip8529.Aggregate); ok && e.Kind == seacast.EventDecoded {
						w.mu.Lock()
						w.decoded = append(w.decoded, a)
						w.log = append(w.log, "decoded")
						w.mu.Unlock()
					}
				}}}
		cfg.Driver.Node.Relations = false
		cfg.Driver.Node.PendingPerPeer = seacast.DefaultLimits.PendingPerPeer // as in newWoofNet
		cfg.Driver.Node.NodeID = waggle.DefaultNodeID(m.ids[i])
		if set != nil {
			set(i, w, &cfg)
		}
		b, err := waggle.New(nil, nil, cfg)
		if err != nil {
			t.Fatal(err)
		}
		m.bs[i] = b
		wg.Go(func() { b.Driver().Run(ctx) })
	}
	for _, l := range links {
		for _, d := range [][2]int{l, {l[1], l[0]}} {
			a, b := d[0], d[1]
			s := eipLink{from: m.bs[a], to: m.bs[b], fromID: m.ids[a], toID: m.ids[b], refused: &m.refused}
			if track != nil {
				s.arrived = func(p peer.ID, g seacast.GroupID) { track.arrived(b, m.ws[b].t, p, g) }
			}
			if err := m.bs[a].Driver().LinkUp(ctx, m.ids[b], s); err != nil {
				t.Fatal(err)
			}
		}
	}
	return m
}

// publish has node src publish an aggregate of slot and aggregator with proof, and is its group.
func (m *memWoofNet) publish(src int, slot, aggregator uint64, proof []byte) (eip8529.AggregateID, []byte, seacast.GroupID) {
	m.t.Helper()
	chunks := eip8529.Chunks(proof)
	signed := signedAggregateHeader(slot, aggregator, eip8529.NewTree(&chunks).Root())
	id, res, err := m.ws[src].t.Publish(context.Background(), m.bs[src].Driver(), signed, proof)
	if err != nil || res.Refused {
		m.t.Fatalf("publish: %+v, %v", res, err)
	}
	return id, signed, seacast.NewGroupID(typeAggregate, sha256.Sum256(id.Bytes()), 0)
}

// clean reports a fault, a violation, a message the decode refused, and a count of the format's
// that is a peer's fault.
func (m *memWoofNet) clean() {
	m.t.Helper()
	if f := m.rec.Faults(); len(f) > 0 {
		m.t.Errorf("faults: %v", f)
	}
	if v, r := m.violations.Load(), m.refused.Load(); v > 0 || r > 0 {
		m.t.Errorf("%d headers failed their checks, and the decode refused %d messages", v, r)
	}
	for i, b := range m.bs {
		c := b.EIP8529Counts()
		if c.Shrunk+c.ShrunkAcross+c.Repeated+c.RepeatedAcross+c.Requested+c.RequestedAcross > 0 {
			m.t.Errorf("node %d counted %+v", i, c)
		}
	}
}

// lineOf is the links of a line of n nodes, and completeOf those of a complete graph of n.
func lineOf(n int) [][2]int {
	var ls [][2]int
	for i := range n - 1 {
		ls = append(ls, [2]int{i, i + 1})
	}
	return ls
}

func completeOf(n int) [][2]int {
	var ls [][2]int
	for i := range n {
		for j := i + 1; j < n; j++ {
			ls = append(ls, [2]int{i, j})
		}
	}
	return ls
}

// TestEIP8529MemDelivers publishes an aggregate with package eip8529 at one end of a line of four
// and at one node of a complete graph of five, the nodes linked in memory in EIP-8529's format.
// Each other node checks the header once, though in the complete graph it comes from several peers,
// completes the aggregate, and decodes the proof once; there is no fault, no violation and no count
// of a peer's fault.
func TestEIP8529MemDelivers(t *testing.T) {
	for _, c := range []struct {
		name  string
		n     int
		links [][2]int
	}{
		{"line", 4, lineOf(4)},
		{"complete", 5, completeOf(5)},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newMemWoofNet(t, c.n, c.links, nil, nil)
				proof := make([]byte, 100_000)
				for i := range proof {
					proof[i] = byte(i*31 + i/251)
				}
				id, signed, g := m.publish(0, 10, 3, proof)
				time.Sleep(5 * time.Second) // within slot 10
				synctest.Wait()
				m.clean()
				for i, w := range m.ws {
					got := w.aggregates()
					wantDecodes, wantHeaders := int32(1), int32(1)
					if i == 0 {
						wantDecodes, wantHeaders = 0, 0
					}
					if done := m.rec.Completed(i, g); done != 1 {
						t.Errorf("node %d completed the group %d times", i, done)
					}
					if len(got) != int(wantDecodes) || w.checks.aggregates.Load() != wantDecodes || w.checks.headers.Load() != wantHeaders {
						t.Errorf("node %d: %d decoded, %d aggregates and %d headers checked; want %d, %d and %d", i, len(got),
							w.checks.aggregates.Load(), w.checks.headers.Load(), wantDecodes, wantDecodes, wantHeaders)
					}
					for _, a := range got {
						if a.ID != id || !bytes.Equal(a.Header, signed) || !bytes.Equal(a.Proof, proof) {
							t.Errorf("node %d decoded %v with a proof of %d bytes", i, a.ID, len(a.Proof))
						}
					}
				}
			})
		})
	}
}

// TestEIP8529MemRetained publishes an aggregate at one end of a line of three. Each node that
// receives it reports each of its 64 chunks once to eip8529.Config.Retained, and decodes it after
// the last report; the aggregator reports none.
func TestEIP8529MemRetained(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemWoofNet(t, 3, lineOf(3), nil, nil)
		m.publish(0, 10, 3, make([]byte, 50_000))
		time.Sleep(5 * time.Second)
		synctest.Wait()
		m.clean()
		for i, w := range m.ws {
			w.mu.Lock()
			log := append([]string(nil), w.log...)
			w.mu.Unlock()
			if i == 0 {
				if len(log) != 0 {
					t.Errorf("the aggregator reported %v", log)
				}
				continue
			}
			seen := map[string]int{}
			for _, e := range log {
				seen[e]++
			}
			if len(log) != eip8529.TotalChunks+1 || log[len(log)-1] != "decoded" || len(seen) != eip8529.TotalChunks+1 {
				t.Errorf("node %d: %d entries, %d distinct, want %d, the last \"decoded\": %v", i, len(log), len(seen),
					eip8529.TotalChunks+1, log)
			}
		}
	})
}

// TestEIP8529MemPublishTracked: Publish refuses an aggregate whose header the type holds
// (eip8529.ErrAlreadyTracked), at the aggregator once its driver took the chunks and at the nodes
// that received it, and the driver gets nothing. A Publish whose context ended before the driver
// took the chunks may be made again.
func TestEIP8529MemPublishTracked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMemWoofNet(t, 3, lineOf(3), nil, nil)
		proof := make([]byte, 50_000)
		chunks := eip8529.Chunks(proof)
		signed := signedAggregateHeader(10, 3, eip8529.NewTree(&chunks).Root())
		ended, cancel := context.WithCancel(context.Background())
		cancel()
		if _, _, err := m.ws[0].t.Publish(ended, m.bs[0].Driver(), signed, proof); !errors.Is(err, context.Canceled) {
			t.Fatalf("a publish whose context ended: %v", err)
		}
		_, _, g := m.publish(0, 10, 3, proof)
		time.Sleep(5 * time.Second)
		synctest.Wait()
		for i := range m.ws {
			_, res, err := m.ws[i].t.Publish(context.Background(), m.bs[i].Driver(), signed, proof)
			if !errors.Is(err, eip8529.ErrAlreadyTracked) || res != (seacast.PublishResult{}) {
				t.Errorf("node %d published the aggregate again: %+v, %v", i, res, err)
			}
		}
		time.Sleep(time.Second)
		synctest.Wait()
		m.clean()
		for i := range m.ws {
			if done := m.rec.Completed(i, g); done != 1 {
				t.Errorf("node %d completed the group %d times", i, done)
			}
		}
	})
}
