package waggle_test

import (
	"bytes"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/sukunrt/go-waggle/pb"

	"github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/wire"
)

// TestAdopt links three hosts in a line, node 0 publishing, with nodes 1 and 2 keeping one copy of
// each chunk between them through Config.Adopt. Both get the message, node 2 from the copies node 1
// sends on; Read is told of the copy Adopt gave; and no copy has changed at the end.
func TestAdopt(t *testing.T) {
	type key struct {
		g seacast.GroupID
		i uint32
	}
	var mu sync.Mutex
	kept, was := map[key]seacast.Chunk{}, map[key][]byte{}
	again, reads, strange := 0, 0, 0
	nt := newNetWith(t, 3, func(i int, c *waggle.Config) {
		if i == 0 {
			return
		}
		c.Adopt = func(c seacast.Chunk) seacast.Chunk {
			mu.Lock()
			defer mu.Unlock()
			k := key{c.Group, c.Index}
			if o, ok := kept[k]; ok {
				again++
				return o
			}
			kept[k], was[k] = c, bytes.Clone(c.Data)
			return c
		}
		c.Read = func(_ peer.ID, m wire.Message, _ *pb.ObjectPieces) {
			if c, ok := m.(wire.Chunk); ok {
				mu.Lock()
				defer mu.Unlock()
				reads++
				if o := kept[key{c.Group, c.Index}]; len(o.Data) == 0 || &o.Data[0] != &c.Data[0] {
					strange++
				}
			}
		}
	})
	nt.connect(0, 1)
	nt.connect(1, 2)
	nt.settle(1, 2, 1)
	nt.await(nt.publish(0, 1), 10*time.Second)
	nt.noFaults()
	time.Sleep(200 * time.Millisecond) // the last reads
	mu.Lock()
	defer mu.Unlock()
	if again == 0 || reads == 0 {
		t.Fatalf("%d chunks read, %d of them already kept: the nodes shared nothing", reads, again)
	}
	if strange != 0 {
		t.Errorf("Read was told of %d chunks that are not Adopt's", strange)
	}
	for k, c := range kept {
		if !bytes.Equal(c.Data, was[k]) {
			t.Errorf("chunk %d was written after Adopt returned it", k.i)
		}
	}
}
