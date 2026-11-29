package gossipsub

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
	"github.com/cskiraly/seacast-go/wire"
)

// newEarlyDriver is a driver given no router: every peer's frames take the early path.
func newEarlyDriver() *Driver {
	return New(Config{
		Node:     seacasttest.NodeConfig(),
		Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: 8}},
		Topics:   map[seacast.TypeID]string{seacast.TypePayload: "t"},
		KeyType:  seacast.TypePayload,
	})
}

// earlyRPC has d handle an RPC from p, as the router calls its hooks, with WANTs of the indices in
// wants and, if holding is set, a holding of index 0.
func earlyRPC(t *testing.T, d *Driver, p peer.ID, wants []uint32, holding bool) {
	t.Helper()
	key := seacasttest.Payload(1, 8)[0].Group.Key()
	var ids []string
	for _, i := range wants {
		ids = append(ids, WantIndex{Key: key, Index: i}.Encode())
	}
	d.Asks(p, []*pb.ControlIWant{{MessageIDs: ids}})
	d.EndAsks(p)
	if holding {
		var bits wire.Bits
		bits.Set(0)
		id, err := HaveBitmap{Version: Version1, Key: key, Bits: bits}.Encode()
		if err != nil {
			t.Fatal(err)
		}
		d.Holdings(p, []*pb.ControlIDontWant{{MessageIDs: []string{id}}})
	}
	d.EndRPC(p)
}

// earlySizes is the messages in each of p's early frames.
func earlySizes(d *Driver, p peer.ID) []int {
	e := d.early[p]
	if e == nil {
		return nil
	}
	var out []int
	for _, f := range e.frames {
		out = append(out, len(f))
	}
	return out
}

// Before a peer's link is up, an RPC is kept or dropped whole: one with a WANT and a holding that
// would pass EarlyMessages leaves none of its messages kept.
func TestEarlyRPCWhole(t *testing.T) {
	d := newEarlyDriver()
	const p = peer.ID("p")
	wants := make([]uint32, EarlyMessages-1)
	for i := range wants {
		wants[i] = uint32(i)
	}
	earlyRPC(t, d, p, wants, false)
	earlyRPC(t, d, p, []uint32{1}, true)
	if got := earlySizes(d, p); len(got) != 1 || got[0] != EarlyMessages-1 {
		t.Fatalf("p's early frames hold %v messages, want [%d]", got, EarlyMessages-1)
	}
}

// Early frames whose link never came age out: once EarlyTTL has passed, a further peer's frame is
// kept, and the old peers' are gone.
func TestEarlyTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newEarlyDriver()
		for i := range EarlyPeers {
			earlyRPC(t, d, peer.ID(fmt.Sprintf("p%d", i)), []uint32{0}, false)
		}
		earlyRPC(t, d, "late", []uint32{0}, false)
		if d.early["late"] != nil || len(d.early) != EarlyPeers {
			t.Fatalf("%d peers kept, the late one %v; want %d, not the late one", len(d.early), d.early["late"] != nil, EarlyPeers)
		}
		time.Sleep(EarlyTTL)
		earlyRPC(t, d, "later", []uint32{0}, false)
		if d.early["later"] == nil || len(d.early) != 1 {
			t.Fatalf("after EarlyTTL: %d peers kept, the later one %v; want only the later one", len(d.early), d.early["later"] != nil)
		}
	})
}

// TestWantGroupsDefault: New gives the node WantGroups as its WantGroupsPerPeer where the config
// leaves it zero, and keeps a value set.
func TestWantGroupsDefault(t *testing.T) {
	if got := newEarlyDriver().cfg.Node.WantGroupsPerPeer; got != WantGroups {
		t.Errorf("zero in the config: %d, want %d", got, WantGroups)
	}
	cfg := seacasttest.NodeConfig()
	cfg.WantGroupsPerPeer = 3
	d := New(Config{
		Node:     cfg,
		Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: 8}},
		Topics:   map[seacast.TypeID]string{seacast.TypePayload: "t"},
		KeyType:  seacast.TypePayload,
	})
	if got := d.cfg.Node.WantGroupsPerPeer; got != 3 {
		t.Errorf("3 in the config: %d, want 3", got)
	}
}
