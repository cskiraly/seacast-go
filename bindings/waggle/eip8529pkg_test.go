package waggle_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/bindings/waggle/eip8529"
	"github.com/cskiraly/seacast-go/driver"
)

// clientChecks is a client of package eip8529 whose checks pass: the header's root is the SHA-256
// of the AggregateHeader, and the header's check ends on a goroutine of its own, or, with per set,
// per after the end of the check before it: the client checks one header at a time.
type clientChecks struct {
	headers, aggregates atomic.Int32

	per  time.Duration
	mu   sync.Mutex
	busy time.Time // when the last check begun ends
}

func (*clientChecks) CheckID(eip8529.AggregateID) error { return nil }

func (*clientChecks) HeaderRoot(m []byte) (eip8529.Root, error) { return sha256.Sum256(m), nil }

func (c *clientChecks) VerifyHeader(_ eip8529.AggregateID, _ []byte, done func(error)) {
	c.headers.Add(1)
	if c.per == 0 {
		go done(nil)
		return
	}
	c.mu.Lock()
	now := time.Now()
	if c.busy.Before(now) {
		c.busy = now
	}
	c.busy = c.busy.Add(c.per)
	d := c.busy.Sub(now)
	c.mu.Unlock()
	time.AfterFunc(d, func() { done(nil) })
}

func (c *clientChecks) VerifyAggregate(eip8529.AggregateID, []byte, []byte) error {
	c.aggregates.Add(1)
	return nil
}

// aggregateRegistry runs one eip8529 type as the aggregates.
type aggregateRegistry struct{ t *eip8529.Type }

func (r aggregateRegistry) Type(t seacast.TypeID) (seacast.ObjectType, bool) {
	return r.t, t == typeAggregate
}

// woofNode is what a test reads of a node that runs package eip8529's aggregates.
type woofNode struct {
	t       *eip8529.Type
	checks  *clientChecks
	mu      sync.Mutex
	decoded []eip8529.Aggregate
	// log is, in order, the chunks the type reported to Config.Retained ("r<index>") and the
	// aggregates the node decoded ("decoded"), in the tests that set them.
	log []string
}

func (w *woofNode) aggregates() []eip8529.Aggregate {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]eip8529.Aggregate(nil), w.decoded...)
}

// newWoofNet is n hosts whose bindings run package eip8529's aggregates, in EIP-8529's format and
// with the decode, on a clock at slot 10. A header's check ends with HeaderValidated, on the node's
// goroutine.
func newWoofNet(t *testing.T, n int) (*net, []*woofNode) {
	clock := eip8529.Clock{Genesis: time.Now().Add(-10*12*time.Second - time.Second), Slot: 12 * time.Second,
		Disparity: 500 * time.Millisecond, Now: time.Now}
	ws := make([]*woofNode, n)
	ds := make([]atomic.Pointer[driver.Driver[peer.ID]], n)
	var violations atomic.Int32
	nt := newNetWith(t, n, func(i int, c *waggle.Config) {
		w := &woofNode{checks: &clientChecks{}}
		w.t = eip8529.New(eip8529.Config{Type: typeAggregate, Checks: w.checks, Clock: clock,
			Gate: func(key [32]byte) {
				go ds[i].Load().Do(t.Context(), func(n *seacast.Node[peer.ID], now time.Time) { n.HeaderValidated(now, key) })
			},
			Violation: func(peer.ID, error) { violations.Add(1) }})
		ws[i] = w
		c.Types = []seacast.TypeID{typeAggregate}
		c.Attached = map[seacast.TypeID]waggle.Attached{typeAggregate: w.t}
		c.Driver.Node.Relations = false
		// The chunks that come during a header's check wait for its end; one that isn't kept is lost
		// to the sender's send-once.
		c.Driver.Node.PendingPerPeer = seacast.DefaultLimits.PendingPerPeer
		c.Driver.Registry = aggregateRegistry{w.t}
		c.Driver.Decode = true
		c.Wire = waggle.WireEIP8529
		rec := c.Driver.Events
		c.Driver.Events = func(e seacast.NodeEvent) {
			rec(e)
			if a, ok := e.Payload.(eip8529.Aggregate); ok && e.Kind == seacast.EventDecoded {
				w.mu.Lock()
				w.decoded = append(w.decoded, a)
				w.mu.Unlock()
			}
		}
	})
	for i, b := range nt.bs {
		ds[i].Store(b.Driver())
	}
	t.Cleanup(func() {
		if v := violations.Load(); v > 0 {
			t.Errorf("%d headers failed their checks", v)
		}
	})
	return nt, ws
}

// TestEIP8529PackageDelivers publishes an aggregate with package eip8529 at one end of a line of
// four libp2p hosts over Waggle: each other node checks the header once, completes the aggregate,
// and decodes the proof once, with no fault or violation.
func TestEIP8529PackageDelivers(t *testing.T) {
	nt, ws := newWoofNet(t, 4)
	for i := range 3 {
		nt.connect(i, i+1)
	}
	nt.settle(1, 2, 2, 1)
	proof := make([]byte, 100_000)
	for i := range proof {
		proof[i] = byte(i*31 + i/251)
	}
	chunks := eip8529.Chunks(proof)
	signed := signedAggregateHeader(10, 3, eip8529.NewTree(&chunks).Root())
	id, res, err := ws[0].t.Publish(context.Background(), nt.bs[0].Driver(), signed, proof)
	if err != nil || res.Refused {
		t.Fatalf("publish: %+v, %v", res, err)
	}
	g := seacast.NewGroupID(typeAggregate, sha256.Sum256(id.Bytes()), 0)
	nt.await(g, 10*time.Second)
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if len(ws[1].aggregates())+len(ws[2].aggregates())+len(ws[3].aggregates()) >= 3 {
			break
		}
	}
	time.Sleep(200 * time.Millisecond) // a second decode would come in this
	nt.noFaults()
	for i, w := range ws {
		got := w.aggregates()
		wantDecodes, wantHeaders := int32(1), int32(1)
		if i == 0 {
			wantDecodes, wantHeaders = 0, 0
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
}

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
