package waggle_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/sukunrt/go-waggle/pb"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
	"github.com/cskiraly/seacast-go/wire"
)

// padded is a tagged type whose pieces carry pad bytes more than tagged's, which Read drops: a chunk
// whose frame is as long as a whole message's, with the test payload's data.
type padded struct {
	*tagged
	pad int
}

func (a padded) Write(p peer.ID, c seacast.Chunk) (attachment, pieces []byte, ok bool) {
	attachment, pieces, ok = a.tagged.Write(p, c)
	return attachment, append(pieces, make([]byte, a.pad)...), ok
}

func (a padded) Read(p peer.ID, g seacast.GroupID, attachment, pieces []byte) (seacast.Chunk, bool, error) {
	if len(pieces) < a.pad {
		return seacast.Chunk{}, false, wire.ErrViolation
	}
	return a.tagged.Read(p, g, attachment, pieces[:len(pieces)-a.pad])
}

// TestFrameBound: a binding reads an attached type's chunk and an unknown kind up to
// Config.MaxFrameLen, metadata and pieces together, and refuses a longer one as a violation. Zero,
// or a bound below wire.MaxFrameLen, reads exactly what it read before the field: up to
// wire.MaxFrameLen and no further.
func TestFrameBound(t *testing.T) {
	const big = 2 << 20
	g := seacast.NewGroupID(typeAggregate, [32]byte{0xa9, 7}, 0)
	// chunk is an attached chunk of n bytes in all: the kind byte, no attachment, and the pieces.
	chunk := func(n int) *pb.ObjectPieces { return silverChunk(g, nil, make([]byte, n-1)) }
	// unknown is a message of an unknown kind (0x09) of n bytes in all.
	unknown := func(n int) *pb.ObjectPieces {
		return &pb.ObjectPieces{ObjectID: []byte{0x00}, PiecesMetadata: append([]byte{0x09}, make([]byte, n-1)...)}
	}
	for _, c := range []struct {
		name  string
		bound int // Config.MaxFrameLen
		limit int // the longest message read
	}{
		{"zero", 0, wire.MaxFrameLen},
		{"below wire.MaxFrameLen", 1000, wire.MaxFrameLen},
		{"2 MiB", big, big},
	} {
		t.Run(c.name, func(t *testing.T) {
			a := newTagged()
			b, err := waggle.New(nil, nil, waggle.Config{Types: []seacast.TypeID{seacast.TypePayload, typeAggregate},
				Attached:    map[seacast.TypeID]waggle.Attached{typeAggregate: a},
				Driver:      driver.Config{Node: seacasttest.NodeConfig(), Registry: bothTypes{}},
				MaxFrameLen: c.bound})
			if err != nil {
				t.Fatal(err)
			}
			if m, skip, err := waggle.DecodeFrom(b, "from", typeAggregate, chunk(c.limit)); err != nil || skip || m == nil {
				t.Errorf("an attached chunk of %d bytes: %T, skip %v, %v, want it read", c.limit, m, skip, err)
			}
			if _, _, err := waggle.DecodeFrom(b, "from", typeAggregate, chunk(c.limit+1)); !errors.Is(err, wire.ErrViolation) {
				t.Errorf("an attached chunk of %d bytes: %v, want a violation", c.limit+1, err)
			}
			if _, _, err := waggle.DecodeFrom(b, "from", typeAggregate, unknown(c.limit)); !errors.Is(err, wire.ErrUnknownKind) {
				t.Errorf("an unknown kind of %d bytes: %v, want it skipped", c.limit, err)
			}
			if _, _, err := waggle.DecodeFrom(b, "from", typeAggregate, unknown(c.limit+1)); !errors.Is(err, wire.ErrViolation) {
				t.Errorf("an unknown kind of %d bytes: %v, want a violation", c.limit+1, err)
			}
			if n := a.read.Load(); n != 1 {
				t.Errorf("the type read %d chunks, want 1", n)
			}
		})
	}
	// Decode, which has no binding, keeps wire.MaxFrameLen.
	if _, err := waggle.Decode(typeAggregate, unknown(wire.MaxFrameLen+1)); !errors.Is(err, wire.ErrViolation) {
		t.Errorf("Decode of an unknown kind past wire.MaxFrameLen: %v, want a violation", err)
	}
}

// TestBindingWholeChunk runs an attached type whose chunks are 1 MiB longer than the test payload's,
// as a whole message's one chunk is, alone on a line of three libp2p hosts over Waggle. With a
// MaxFrameLen of 2 MiB the group published at one end completes at every node once, with no fault.
// With the default bound the first node's neighbour refuses the chunk as a violation.
func TestBindingWholeChunk(t *testing.T) {
	const pad = 1 << 20
	for _, c := range []struct {
		name  string
		bound int
	}{
		{"2 MiB", 2 << 20},
		{"default", 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			tags := []*tagged{newTagged(), newTagged(), newTagged()}
			nt := newNetWith(t, 3, func(i int, cfg *waggle.Config) {
				cfg.Types = []seacast.TypeID{typeAggregate}
				cfg.Attached = map[seacast.TypeID]waggle.Attached{typeAggregate: padded{tags[i], pad}}
				cfg.Driver.Node.Relations = false
				cfg.Driver.Registry = aggregatesOnly{}
				cfg.MaxFrameLen = c.bound
			})
			for i, a := range tags {
				a.setSelf(nt.hosts[i].ID())
			}
			nt.connect(0, 1)
			nt.connect(1, 2)
			nt.settle(1, 2, 1)
			shards := aggregate(0)
			if res, err := nt.bs[0].Driver().Publish(context.Background(), seacast.PublishInput{Shards: shards}); err != nil || res.Refused {
				t.Fatalf("publish the aggregate: %+v, %v", res, err)
			}
			if c.bound == 0 {
				for end := time.Now().Add(10 * time.Second); time.Now().Before(end) && nt.violations.Load() == 0; {
					time.Sleep(20 * time.Millisecond)
				}
				if nt.violations.Load() == 0 || tags[1].read.Load() != 0 {
					t.Errorf("%d violations, node 1 read %d chunks; want the chunks refused", nt.violations.Load(),
						tags[1].read.Load())
				}
				return
			}
			nt.await(shards[0].Group, 10*time.Second)
			nt.noFaults()
			for i, a := range tags {
				if i > 0 && a.read.Load() == 0 {
					t.Errorf("node %d read no chunk of the aggregates", i)
				}
			}
		})
	}
}
