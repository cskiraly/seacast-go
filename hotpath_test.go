package seacast

import (
	"bufio"
	"bytes"
	"flag"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/cskiraly/seacast-go/wire"
)

// The hot path: one frame handled at a node of the in-memory network, from the frame's bytes on
// the stream to every frame the node writes in answer. Each case's setup builds a fresh network and
// the node's state before the frame; only the frame's handling is measured.
//
// TestHotPathAllocs holds each case's allocations to testdata/allocs.txt; they don't depend on the
// machine. BenchmarkHotPath gives the times, which do, so they are compared on one machine only.

// hotCase is one hot-path case: setup returns the node, the sender and the frame's reader.
type hotCase struct {
	name  string
	setup func(tb testing.TB) (n *memNode, from int, r *bufio.Reader)
}

// hotNet is a forwarding node 1 linked to nodes 0, 2 and 3, with the group of 8 chunks that node 0
// publishes, none of them sent yet.
func hotNet(tb testing.TB) (*memNet, []Chunk) {
	net := newMemNet(tb, 4, []bool{true, true, true, true}, [][2]int{{0, 1}, {1, 2}, {1, 3}})
	net.noTimerBaseline = true
	return net, net.payload(8)
}

// hotFrame is m's frame, ready to read.
func hotFrame(tb testing.TB, m Message) *bufio.Reader {
	f, err := wire.AppendFrame(nil, m)
	if err != nil {
		tb.Fatal(err)
	}
	return bufio.NewReader(bytes.NewReader(f))
}

var hotCases = []hotCase{
	{"chunk", func(tb testing.TB) (*memNode, int, *bufio.Reader) {
		// A chunk new to node 1, which accepts it, stores it, forwards it to its other links and
		// sends its holding.
		net, chunks := hotNet(tb)
		return net.nodes[1], 0, hotFrame(tb, chunks[0])
	}},
	{"holding", func(tb testing.TB) (*memNode, int, *bufio.Reader) {
		// Node 2's holding of 4 of the 8 chunks, new to node 1.
		net, _ := hotNet(tb)
		var b Bits
		for i := range uint32(4) {
			b.Set(i)
		}
		return net.nodes[1], 2, hotFrame(tb, Have{Group: net.group, Bits: b})
	}},
	{"offer", func(tb testing.TB) (*memNode, int, *bufio.Reader) {
		// Node 2's offer of chunk 3, which node 1 asks for at once.
		net, _ := hotNet(tb)
		net.askOnOffer = true
		var b Bits
		b.Set(3)
		return net.nodes[1], 2, hotFrame(tb, Have{Group: net.group, Bits: b, Offer: true})
	}},
	{"want", func(tb testing.TB) (*memNode, int, *bufio.Reader) {
		// Node 2's ask for chunks 2 and 5, which node 1 holds and serves.
		net, chunks := hotNet(tb)
		n := net.nodes[1]
		for _, c := range chunks {
			n.hold(c)
		}
		net.drain()
		var b Bits
		b.Set(2)
		b.Set(5)
		return n, 2, hotFrame(tb, Want{Group: net.group, Bits: b})
	}},
}

// drain empties every stream, so that a case measures only what its frame causes.
func (net *memNet) drain() {
	for _, s := range net.streams {
		s.Reset()
	}
}

// hotHandle is the measured work: read the frame, decode it and hand it to the node.
func hotHandle(tb testing.TB, n *memNode, from int, r *bufio.Reader) {
	k, body, err := wire.ReadFrame(r)
	if err != nil {
		tb.Fatal(err)
	}
	m, err := wire.DecodeBody(k, body)
	if err != nil {
		tb.Fatal(err)
	}
	n.onMessage(from, m)
}

// updateAllocs rewrites testdata/allocs.txt from this run instead of checking it.
var updateAllocs = flag.Bool("update-allocs", false, "rewrite testdata/allocs.txt from this run")

// hotAllocs is the allocations of one case's handling: the fewest of five runs, each on a fresh
// setup. The count is the process's: the runs go at GOMAXPROCS 1, as testing.AllocsPerRun's do, so
// that no other goroutine runs beside them.
func hotAllocs(t *testing.T, c hotCase) uint64 {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	best := ^uint64(0)
	var ms runtime.MemStats
	for range 5 {
		n, from, r := c.setup(t)
		runtime.ReadMemStats(&ms)
		before := ms.Mallocs
		hotHandle(t, n, from, r)
		runtime.ReadMemStats(&ms)
		best = min(best, ms.Mallocs-before)
	}
	return best
}

func TestHotPathAllocs(t *testing.T) {
	if raceOn {
		t.Skip("the race detector's instrumentation allocates")
	}
	var b strings.Builder
	b.WriteString("# Allocations per frame handled on the hot path (hotpath_test.go): the case, then its allocations.\n")
	got := map[string]uint64{}
	for _, c := range hotCases {
		got[c.name] = hotAllocs(t, c)
		fmt.Fprintf(&b, "%s %d\n", c.name, got[c.name])
	}
	path := filepath.Join("testdata", "allocs.txt")
	if *updateAllocs {
		if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("allocation baseline: %v (go test -run TestHotPathAllocs -update-allocs writes it)", err)
	}
	want := map[string]uint64{}
	for _, line := range strings.Split(string(data), "\n") {
		f := strings.Fields(line)
		if len(f) != 2 || strings.HasPrefix(f[0], "#") {
			continue
		}
		v, err := strconv.ParseUint(f[1], 10, 64)
		if err != nil {
			t.Fatalf("%s: %q: %v", path, line, err)
		}
		want[f[0]] = v
	}
	for _, c := range hotCases {
		w, ok := want[c.name]
		switch {
		case !ok:
			t.Errorf("%s: no baseline in %s", c.name, path)
		case got[c.name] > w:
			t.Errorf("%s: %d allocations, more than the baseline's %d", c.name, got[c.name], w)
		case got[c.name] < w:
			t.Errorf("%s: %d allocations, fewer than the baseline's %d: rewrite it with -update-allocs", c.name, got[c.name], w)
		}
	}
}

func BenchmarkHotPath(b *testing.B) {
	for _, c := range hotCases {
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				b.StopTimer()
				n, from, r := c.setup(b)
				b.StartTimer()
				hotHandle(b, n, from, r)
			}
		})
	}
}

// TestHotPathCases checks that each case does the work it names: the frames node 1 writes in
// answer, by kind.
func TestHotPathCases(t *testing.T) {
	want := map[string]map[wire.Kind]int{
		"chunk":   {wire.KindPayloadChunk: 2, wire.KindHave: 3},
		"holding": {},
		"offer":   {wire.KindWant: 1},
		"want":    {wire.KindPayloadChunk: 2},
	}
	for _, c := range hotCases {
		n, from, r := c.setup(t)
		hotHandle(t, n, from, r)
		got := map[wire.Kind]int{}
		for d, s := range n.net.streams {
			br := bufio.NewReader(bytes.NewReader(s.Bytes()))
			for {
				k, _, err := wire.ReadFrame(br)
				if err != nil {
					break
				}
				if d[0] != n.id {
					t.Fatalf("%s: a frame on stream %v, not from node %d", c.name, d, n.id)
				}
				got[k]++
			}
		}
		if !maps.Equal(got, want[c.name]) {
			t.Errorf("%s: node %d wrote %v, want %v", c.name, n.id, got, want[c.name])
		}
	}
}
