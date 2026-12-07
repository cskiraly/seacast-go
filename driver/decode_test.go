package driver_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
	"github.com/cskiraly/seacast-go/wire"
)

// codedK and codedN are the coded type's threshold and chunk count.
const codedK, codedN = 4, 8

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
	return codedType{seacasttest.PayloadType{N: codedN}}, t == seacast.TypePayload
}

// slowSender is memSender that takes per to write each message, and counts the chunks it carries at
// an index of K or more.
type slowSender struct {
	memSender
	per  time.Duration
	past *atomic.Int64
}

func (s slowSender) Send(ctx context.Context, msgs []wire.Message) error {
	for _, m := range msgs {
		time.Sleep(s.per)
		if c, ok := m.(wire.Chunk); ok && c.Index >= codedK {
			s.past.Add(1)
		}
		if err := s.memSender.Send(ctx, []wire.Message{m}); err != nil {
			return err
		}
	}
	return nil
}

// counts is one node's counters by name, its decodes with the objects they gave, and its
// completions.
type counts struct {
	mu        sync.Mutex
	by        map[string]int
	decoded   int
	objects   []any
	completed int
}

func (c *counts) counted(r seacast.Counter) {
	c.mu.Lock()
	c.by[seacast.CounterName(r)]++
	c.mu.Unlock()
}

func (c *counts) event(e seacast.NodeEvent) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case e.Kind == seacast.EventDecoded:
		c.decoded++
		c.objects = append(c.objects, e.Payload)
	case e.Kind == seacast.EventGroup && e.Event == seacast.EvCompleted:
		c.completed++
	}
}

func (c *counts) get(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.by[name]
}

// mesh is every link among n nodes.
func mesh(n int) [][2]int {
	var ls [][2]int
	for a := range n {
		for b := a + 1; b < n; b++ {
			ls = append(ls, [2]int{a, b})
		}
	}
	return ls
}

// decodeRun is what one network did with group, published at node 0.
type decodeRun struct {
	group  seacast.GroupID
	nodes  []*counts
	past   int64 // chunks at an index of K or more sent on the links
	pushes int   // RepairPush, all nodes together
	faults []string
}

// runDecode links n nodes of the coded type along links, each writing a message in a millisecond,
// publishes the first published chunks of a group at node 0, and waits 10 s.
func runDecode(t *testing.T, n int, links [][2]int, published int, decode bool) decodeRun {
	rec := &seacasttest.Record{}
	var past atomic.Int64
	var cs []*counts
	var ds []*driver.Driver[int]
	for i := range n {
		c := &counts{by: map[string]int{}}
		cs = append(cs, c)
		node := seacasttest.NodeConfig()
		node.PushRebuilt = true
		node.Counted = c.counted
		events := rec.Events(i)
		ds = append(ds, driver.New[int](driver.Config{
			Node:     node,
			Registry: codedRegistry{},
			Events:   func(e seacast.NodeEvent) { events(e); c.event(e) },
			Decode:   decode,
		}))
	}
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	for _, d := range ds {
		wg.Go(func() { d.Run(ctx) })
	}
	defer func() { cancel(); wg.Wait() }()
	for _, l := range links {
		a, b := l[0], l[1]
		if err := ds[a].LinkUp(context.Background(), b, slowSender{memSender{from: a, to: ds[b]}, time.Millisecond, &past}); err != nil {
			t.Fatal(err)
		}
		if err := ds[b].LinkUp(context.Background(), a, slowSender{memSender{from: b, to: ds[a]}, time.Millisecond, &past}); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(time.Second) // the JOINs and the relations settle
	shards := seacasttest.Payload(0, codedN)[:published]
	res, err := ds[0].Publish(context.Background(), seacast.PublishInput{Shards: shards})
	if err != nil || res.Refused {
		t.Fatalf("publish: %+v, %v", res, err)
	}
	time.Sleep(10 * time.Second)
	synctest.Wait()
	r := decodeRun{group: shards[0].Group, nodes: cs, past: past.Load(), faults: rec.Faults()}
	for _, c := range cs {
		r.pushes += c.get("RepairPush")
	}
	return r
}

// checkDecodes checks each node's decodes and rebuilt cells: none anywhere without Decode; with it,
// none at the source, which completes at publish, and one at every other node that completed, which
// hands the host the group's object and rebuilds at most N - K chunks, and exactly N - K where
// rebuiltAll. No decode fails, so each was given the published chunks. checkDone also checks that
// each node completed once.
func checkDecodes(t *testing.T, r decodeRun, decode, checkDone, rebuiltAll bool) {
	t.Helper()
	for i, c := range r.nodes {
		c.mu.Lock()
		decoded, completed, objects := c.decoded, c.completed, slices.Clone(c.objects)
		c.mu.Unlock()
		rebuilt, failed := c.get("CellRebuilt"), c.get("DecodeFailed")
		if checkDone && completed != 1 {
			t.Errorf("node %d completed the group %d times, want 1; counters %v", i, completed, c.by)
		}
		want := 0
		if decode && i != 0 && completed > 0 {
			want = 1
		}
		if decoded != want {
			t.Errorf("node %d decoded %d times, want %d", i, decoded, want)
		}
		for _, o := range objects {
			if o != seacasttest.Object(r.group) {
				t.Errorf("node %d was handed the object %v, want %q", i, o, seacasttest.Object(r.group))
			}
		}
		if failed != 0 {
			t.Errorf("node %d: DecodeFailed %d, want 0", i, failed)
		}
		if decoded == 0 && rebuilt+c.get("RepairPush") != 0 {
			t.Errorf("node %d rebuilt %d and pushed %d with no decode", i, rebuilt, c.get("RepairPush"))
		}
		if rebuilt > codedN-codedK || rebuiltAll && decoded > 0 && rebuilt != codedN-codedK {
			t.Errorf("node %d: CellRebuilt %d, want at most N - K = %d (exactly, rebuilt all: %v)", i, rebuilt,
				codedN-codedK, rebuiltAll)
		}
	}
	if len(r.faults) > 0 {
		t.Errorf("faults: %v", r.faults)
	}
}

// TestDecodeLine publishes only K of a coded group's N chunks at one end of a line. Each relay gets
// the K chunks, forwards all of them, and so leaves no peer short of K: with Decode, every node but
// the source decodes once and rebuilds the other N - K chunks, and none is pushed or sent. Without
// it, no node decodes. Every node completes once either way.
func TestDecodeLine(t *testing.T) {
	for _, decode := range []bool{true, false} {
		t.Run(fmt.Sprintf("decode=%v", decode), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := runDecode(t, 4, [][2]int{{0, 1}, {1, 2}, {2, 3}}, codedK, decode)
				checkDecodes(t, r, decode, true, true)
				if r.pushes != 0 || r.past != 0 {
					t.Errorf("RepairPush %d and %d chunks past the K published sent, want none", r.pushes, r.past)
				}
			})
		})
	}
}

// meshRuns is the runs of a mesh case: a node forwards a chunk to only some of its peers, so whether
// a decoder finds a peer short of K depends on the order the chunks arrive in, and a case asks for
// repair in at least one of its runs.
const meshRuns = 8

// meshNodes is the mesh cases' nodes. The test configuration's relations are two or three per node
// and it has no gossip, so a group reaches only the nodes its source's relations connect: six nodes
// can split into two triangles, and the group never reaches one of them. Five can't split.
const meshNodes = 5

// TestDecodeMeshPushes publishes all N chunks of a coded group on a mesh. With Decode, every node
// but the source decodes once, and in some run a node pushes rebuilt chunks to a peer short of K.
// Without it, no node decodes, rebuilds or pushes. Every node completes once either way.
func TestDecodeMeshPushes(t *testing.T) {
	for _, decode := range []bool{true, false} {
		t.Run(fmt.Sprintf("decode=%v", decode), func(t *testing.T) {
			pushes := 0
			for range meshRuns {
				synctest.Test(t, func(t *testing.T) {
					r := runDecode(t, meshNodes, mesh(meshNodes), codedN, decode)
					checkDecodes(t, r, decode, true, false)
					pushes += r.pushes
				})
			}
			t.Logf("RepairPush over %d runs: %d", meshRuns, pushes)
			if decode && pushes == 0 {
				t.Errorf("no RepairPush in %d runs", meshRuns)
			}
		})
	}
}

// TestDecodeMeshRebuiltSent publishes only K of a coded group's N chunks on a mesh, so a chunk past
// the K published exists only where a node decoded: with Decode, in some run such a chunk crosses a
// link; without it, none ever does. Every node completes once either way.
func TestDecodeMeshRebuiltSent(t *testing.T) {
	for _, decode := range []bool{true, false} {
		t.Run(fmt.Sprintf("decode=%v", decode), func(t *testing.T) {
			var past int64
			for range meshRuns {
				synctest.Test(t, func(t *testing.T) {
					r := runDecode(t, meshNodes, mesh(meshNodes), codedK, decode)
					checkDecodes(t, r, decode, true, false)
					past += r.past
				})
			}
			t.Logf("chunks past the K published sent over %d runs: %d", meshRuns, past)
			if decode && past == 0 || !decode && past != 0 {
				t.Errorf("chunks past the K published sent over %d runs: %d, with Decode %v", meshRuns, past, decode)
			}
		})
	}
}
