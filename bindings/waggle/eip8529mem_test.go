package waggle_test

import (
	"bytes"
	"context"
	"crypto/sha256"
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

// newMemWoofNet is n such nodes, on a clock at slot 10, linked both ways along links, with set
// changing node i's waggle.Config first, if set is not nil. It runs in t's bubble (synctest).
func newMemWoofNet(t *testing.T, n int, links [][2]int, set func(i int, c *waggle.Config)) *memWoofNet {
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
				go m.bs[i].Driver().Do(ctx, func(n *seacast.Node[peer.ID], now time.Time) { n.HeaderValidated(now, key) })
			},
			Violation: func(peer.ID, error) { m.violations.Add(1) }})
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
						w.mu.Unlock()
					}
				}}}
		cfg.Driver.Node.Relations = false
		cfg.Driver.Node.PendingPerPeer = seacast.DefaultLimits.PendingPerPeer // as in newWoofNet
		cfg.Driver.Node.NodeID = waggle.DefaultNodeID(m.ids[i])
		if set != nil {
			set(i, &cfg)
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
				m := newMemWoofNet(t, c.n, c.links, nil)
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
