package waggle_test

import (
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/sukunrt/go-waggle/pb"

	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/wire"
)

// TestReadAndWritten links two hosts, and node 0 publishes. Every chunk node 0's Config.Written
// tells of, to node 1, is one node 1's Config.Read tells of, from node 0, as often and with as many
// bytes as its ObjectPieces' pieces; node 1's Read also tells of node 0's JOIN, a message with no
// pieces.
func TestReadAndWritten(t *testing.T) {
	type key struct {
		idx   uint32
		bytes int
	}
	var mu sync.Mutex
	written := map[key]int{}
	read := map[key]int{}
	joins := 0
	var p0, p1 peer.ID
	nt := newNetWith(t, 2, func(i int, c *waggle.Config) {
		switch i {
		case 0:
			c.Written = func(to peer.ID, cs []driver.WrittenChunk) {
				mu.Lock()
				defer mu.Unlock()
				if to != p1 {
					t.Errorf("node 0 wrote to %s, not node 1", to)
				}
				for _, c := range cs {
					written[key{c.Index, c.Bytes}]++
				}
			}
		case 1:
			c.Read = func(from peer.ID, m wire.Message, op *pb.ObjectPieces) {
				mu.Lock()
				defer mu.Unlock()
				if from != p0 {
					t.Errorf("node 1 read from %s, not node 0", from)
				}
				switch m := m.(type) {
				case wire.Chunk:
					read[key{m.Index, len(op.GetPieces())}]++
				case wire.Join:
					if len(op.GetPieces()) == 0 {
						joins++
					}
				}
			}
		}
	})
	mu.Lock()
	p0, p1 = nt.hosts[0].ID(), nt.hosts[1].ID()
	mu.Unlock()
	nt.connect(0, 1)
	nt.settle(1, 1)
	nt.await(nt.publish(0, 1), 10*time.Second)
	nt.noFaults()
	time.Sleep(200 * time.Millisecond) // the last reads
	mu.Lock()
	defer mu.Unlock()
	if len(written) == 0 {
		t.Fatal("node 0 told of no chunk written")
	}
	for k, n := range written {
		if read[k] != n {
			t.Errorf("chunk %d of %d bytes: written %d times, read %d", k.idx, k.bytes, n, read[k])
		}
	}
	for k, n := range read {
		if written[k] != n {
			t.Errorf("chunk %d of %d bytes: read %d times, written %d", k.idx, k.bytes, n, written[k])
		}
	}
	if joins == 0 {
		t.Error("node 1 read no JOIN from node 0")
	}
}
