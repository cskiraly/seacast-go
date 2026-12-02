package waggle_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
	"github.com/cskiraly/seacast-go/wire"
)

// codedK is the coded type's threshold: K of its N = chunks chunks.
const codedK = 4

// codedType is the tests' payload with K of its N chunks, decoded as soon as it completes, by
// seacasttest.Decode: from the chunks the node holds, which must be the published ones, it rebuilds
// the others as published, and gives seacasttest.Object as the object.
type codedType struct{ seacasttest.PayloadType }

func (codedType) Threshold(seacast.GroupID) int                     { return codedK }
func (codedType) DecodeAtK(seacast.GroupID) bool                    { return true }
func (codedType) DecodeLater(seacast.GroupID) (time.Duration, bool) { return 0, false }

func (t codedType) Decode(g seacast.GroupID, held []seacast.IndexedChunk) func() seacast.DecodeResult {
	return func() seacast.DecodeResult { return seacasttest.Decode(g, t.N, codedK, held) }
}

// codedRegistry runs the coded type as the payload.
type codedRegistry struct{}

func (codedRegistry) Type(t seacast.TypeID) (seacast.ObjectType, bool) {
	return codedType{seacasttest.PayloadType{N: chunks}}, t == seacast.TypePayload
}

// nodeCounts is one node's counters by name, and its decodes with the objects they gave.
type nodeCounts struct {
	mu      sync.Mutex
	by      map[string]int
	decoded int
	objects []any
}

func (c *nodeCounts) counted(r seacast.Counter) {
	c.mu.Lock()
	c.by[seacast.CounterName(r)]++
	c.mu.Unlock()
}

func (c *nodeCounts) event(e seacast.NodeEvent) {
	if e.Kind == seacast.EventDecoded {
		c.mu.Lock()
		c.decoded++
		c.objects = append(c.objects, e.Payload)
		c.mu.Unlock()
	}
}

func (c *nodeCounts) get(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.by[name]
}

// TestDecodeOverWaggle publishes only K of a coded group's N chunks on five libp2p hosts connected
// all to all over Waggle, so a chunk past the K published exists only where a node decoded. Every
// node completes once. With Decode, every node but the source decodes once, from the published
// chunks it holds, hands its host the group's object and rebuilds at most N - K chunks, and in some
// run a node reads a chunk past the K published, which a decoder pushed
// as repair or sent as the answer to an ask. Without it, no node decodes, rebuilds or pushes, and
// none reads such a chunk.
func TestDecodeOverWaggle(t *testing.T) {
	const n, runs = 5, 4
	for _, decode := range []bool{true, false} {
		t.Run(fmt.Sprintf("decode=%v", decode), func(t *testing.T) {
			var past atomic.Int64
			for run := range runs {
				if decode && past.Load() > 0 || !decode && run == 2 {
					break
				}
				t.Run(fmt.Sprint("run", run), func(t *testing.T) {
					counts := make([]*nodeCounts, n)
					nt := newNetWith(t, n, func(i int, c *waggle.Config) {
						nc := &nodeCounts{by: map[string]int{}}
						counts[i] = nc
						c.Driver.Registry = codedRegistry{}
						c.Driver.Node.PushRebuilt = true
						c.Driver.Node.Counted = nc.counted
						c.Driver.Decode = decode
						events := c.Driver.Events
						c.Driver.Events = func(e seacast.NodeEvent) { events(e); nc.event(e) }
					})
					for a := range n {
						for b := a + 1; b < n; b++ {
							nt.connect(a, b)
						}
					}
					deg := make([]int, n)
					for i := range deg {
						deg[i] = n - 1
					}
					nt.settle(deg...)
					for _, b := range nt.bs {
						waggle.OnRead(b, func(_ peer.ID, m wire.Message) {
							if c, ok := m.(wire.Chunk); ok && c.Index >= codedK {
								past.Add(1)
							}
						})
					}
					shards := seacasttest.Payload(1, chunks)[:codedK]
					res, err := nt.bs[0].Driver().Publish(context.Background(), seacast.PublishInput{Shards: shards})
					if err != nil || res.Refused {
						t.Fatalf("publish: %+v, %v", res, err)
					}
					nt.await(shards[0].Group, 10*time.Second)
					nt.noFaults()
					for i, c := range counts {
						c.mu.Lock()
						decoded, objects := c.decoded, slices.Clone(c.objects)
						c.mu.Unlock()
						rebuilt, push, failed := c.get("CellRebuilt"), c.get("RepairPush"), c.get("DecodeFailed")
						t.Logf("node %d: decoded %d, CellRebuilt %d, RepairPush %d", i, decoded, rebuilt, push)
						want := 0
						if decode && i != 0 {
							want = 1
						}
						if decoded != want || failed != 0 {
							t.Errorf("node %d decoded %d times, %d of them failed, want %d and none", i, decoded, failed, want)
						}
						if rebuilt > chunks-codedK || decoded == 0 && rebuilt+push != 0 {
							t.Errorf("node %d rebuilt %d and pushed %d after %d decodes", i, rebuilt, push, decoded)
						}
						for _, o := range objects {
							if want := seacasttest.Object(shards[0].Group); o != want {
								t.Errorf("node %d was handed the object %v, want %q", i, o, want)
							}
						}
					}
				})
			}
			t.Logf("chunks past the K published read: %d", past.Load())
			if decode != (past.Load() > 0) {
				t.Errorf("chunks past the K published read: %d, with Decode %v", past.Load(), decode)
			}
		})
	}
}
