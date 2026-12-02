package gossipsub_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/gossipsub"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
)

// The two digests' payload topics a mux test runs, and the form the muxes claim.
const (
	topicA = "/seacast/test/a/payload"
	topicB = "/seacast/test/b/payload"
)

func claimPayload(topic string) bool {
	return strings.HasPrefix(topic, "/seacast/test/") && strings.HasSuffix(topic, "/payload")
}

// muxNet is n hosts, each with a mux as its router's hooks and a driver per digest under it: a's
// added before the router starts, b's once the test adds them. Each host's application subscribes
// to both topics.
type muxNet struct {
	t     *testing.T
	hosts []host.Host
	muxes []*gossipsub.Mux
	a, b  []*gossipsub.Driver
	recA  *seacasttest.Record
	recB  *seacasttest.Record
}

func driverOn(topic string, rec *seacasttest.Record, i int) *gossipsub.Driver {
	return gossipsub.New(gossipsub.Config{
		Node:     seacasttest.NodeConfig(),
		Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}},
		Topics:   map[seacast.TypeID]string{seacast.TypePayload: topic},
		KeyType:  seacast.TypePayload,
		Events:   rec.Events(i),
	})
}

func newMuxNet(t *testing.T, n int) *muxNet {
	nt := &muxNet{t: t, recA: &seacasttest.Record{}, recB: &seacasttest.Record{}}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() {
		cancel()
		for _, h := range nt.hosts {
			h.Close()
		}
	})
	for i := range n {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
		if err != nil {
			t.Fatal(err)
		}
		nt.hosts = append(nt.hosts, h)
		m := gossipsub.NewMux(claimPayload)
		a := driverOn(topicA, nt.recA, i)
		if err := m.Add(ctx, a); err != nil {
			t.Fatal(err)
		}
		ps, err := pubsub.NewGossipSub(ctx, h, append(unsigned(), pubsub.WithRouterHooks(m))...)
		if err != nil {
			t.Fatal(err)
		}
		for _, topic := range []string{topicA, topicB} {
			tp, err := ps.Join(topic)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tp.Subscribe(); err != nil {
				t.Fatal(err)
			}
		}
		nt.muxes = append(nt.muxes, m)
		nt.a = append(nt.a, a)
		nt.b = append(nt.b, driverOn(topicB, nt.recB, i))
	}
	return nt
}

func (nt *muxNet) connect(a, b int) {
	nt.t.Helper()
	hb := nt.hosts[b]
	if err := nt.hosts[a].Connect(nt.t.Context(), peer.AddrInfo{ID: hb.ID(), Addrs: hb.Addrs()}); err != nil {
		nt.t.Fatal(err)
	}
}

func awaitRec(rec *seacasttest.Record, i int, g seacast.GroupID, d time.Duration) int {
	for end := time.Now().Add(d); time.Now().Before(end) && rec.Completed(i, g) == 0; {
		time.Sleep(20 * time.Millisecond)
	}
	return rec.Completed(i, g)
}

func publishOn(t *testing.T, d *gossipsub.Driver, seed byte) seacast.GroupID {
	t.Helper()
	shards := seacasttest.Payload(seed, chunks)
	res, err := d.Publish(t.Context(), seacast.PublishInput{Shards: shards})
	if err != nil || res.Refused {
		t.Fatalf("publish: %+v, %v", res, err)
	}
	return shards[0].Group
}

// Two digests' drivers run under one router's hooks on a line of three hosts: one added before the
// router starts, the other after the hosts connected, which then learns the peers, subscriptions
// and meshes the router already held. Each digest's group crosses the line on its own topic. A
// driver removed from the middle host carries nothing more, and the other digest's still does.
func TestMuxDigests(t *testing.T) {
	nt := newMuxNet(t, 3)
	nt.connect(0, 1)
	nt.connect(1, 2)
	time.Sleep(2 * time.Second)
	for i, m := range nt.muxes {
		if err := m.Add(t.Context(), nt.b[i]); err != nil {
			t.Fatal(err)
		}
	}

	ga := publishOn(t, nt.a[0], 11)
	gb := publishOn(t, nt.b[0], 12)
	if k := awaitRec(nt.recA, 2, ga, 10*time.Second); k != 1 {
		t.Errorf("digest a's group completed %d times at the far end, want 1", k)
	}
	if k := awaitRec(nt.recB, 2, gb, 10*time.Second); k != 1 {
		t.Errorf("digest b's group, under drivers added late, completed %d times at the far end, want 1", k)
	}
	if k := nt.recA.Completed(2, gb) + nt.recB.Completed(2, ga); k != 0 {
		t.Errorf("a group completed under the other digest's driver %d times", k)
	}

	if err := nt.muxes[1].Remove(t.Context(), nt.b[1]); err != nil {
		t.Fatal(err)
	}
	gb2 := publishOn(t, nt.b[0], 13)
	ga2 := publishOn(t, nt.a[0], 14)
	if k := awaitRec(nt.recA, 2, ga2, 10*time.Second); k != 1 {
		t.Errorf("digest a's second group completed %d times at the far end, want 1", k)
	}
	if k := awaitRec(nt.recB, 2, gb2, time.Second); k != 0 {
		t.Errorf("digest b's group crossed a host whose b driver was removed: completed %d times", k)
	}
	if f := append(nt.recA.Faults(), nt.recB.Faults()...); len(f) > 0 {
		t.Errorf("faults: %v", f)
	}
}

// A driver whose topic the mux doesn't claim, or another driver runs, is refused.
func TestMuxAddRefuses(t *testing.T) {
	m := gossipsub.NewMux(claimPayload)
	rec := &seacasttest.Record{}
	if err := m.Add(t.Context(), driverOn("/other/payload", rec, 0)); !errors.Is(err, gossipsub.ErrTopicNotClaimed) {
		t.Errorf("a driver on an unclaimed topic: %v, want ErrTopicNotClaimed", err)
	}
	if err := m.Add(t.Context(), driverOn(topicA, rec, 0)); err != nil {
		t.Fatal(err)
	}
	if err := m.Add(t.Context(), driverOn(topicA, rec, 1)); !errors.Is(err, gossipsub.ErrTopicTaken) {
		t.Errorf("a second driver on the same topic: %v, want ErrTopicTaken", err)
	}
}

// An Add whose context ends while the router's loop is busy leaves nothing behind once the loop
// takes it: the driver's topic is free for the next driver.
func TestMuxAddCanceled(t *testing.T) {
	nt := newMuxNet(t, 1)
	m, a := nt.muxes[0], nt.a[0]
	held, release := make(chan struct{}), make(chan struct{})
	go a.Do(context.Background(), func(*seacast.Node[peer.ID], time.Time) { close(held); <-release })
	<-held

	ctx, cancel := context.WithCancel(t.Context())
	errc := make(chan error, 1)
	go func() { errc <- m.Add(ctx, driverOn(topicB, nt.recB, 0)) }()
	time.Sleep(100 * time.Millisecond)
	cancel()
	if err := <-errc; !errors.Is(err, context.Canceled) {
		t.Fatalf("an Add canceled while the loop is busy: %v, want context.Canceled", err)
	}
	close(release)
	if err := m.Add(t.Context(), driverOn(topicB, nt.recB, 0)); err != nil {
		t.Fatalf("a driver on the canceled driver's topic: %v", err)
	}
}

// gatedType is the coded type whose decode work, once begun, says so on began and then waits for
// gate to close.
type gatedType struct {
	codedType
	began chan seacast.GroupID
	gate  chan struct{}
}

func (t gatedType) Decode(g seacast.GroupID, held []seacast.IndexedChunk) func() seacast.DecodeResult {
	work := t.codedType.Decode(g, held)
	return func() seacast.DecodeResult {
		t.began <- g
		<-t.gate
		return work()
	}
}

type gatedRegistry struct{ t gatedType }

func (r gatedRegistry) Type(id seacast.TypeID) (seacast.ObjectType, bool) {
	return r.t, id == seacast.TypePayload
}

// A node's decode comes back after the mux removed the node's driver: the result is dropped, so the
// removed driver's node stores, pushes and hands its host nothing of it. Kept, the same decode
// rebuilds the N - K chunks not published and hands the host the group's object. The source
// publishes K of the coded group's N chunks to the other host, whose decode waits until the test
// lets it end.
func TestMuxRemoveDropsDecode(t *testing.T) {
	for _, remove := range []bool{false, true} {
		t.Run(fmt.Sprintf("remove=%v", remove), func(t *testing.T) {
			ctx := t.Context()
			gated := gatedType{codedType{seacasttest.PayloadType{N: chunks}}, make(chan seacast.GroupID, 4), make(chan struct{})}
			var hosts []host.Host
			var muxes []*gossipsub.Mux
			var ds []*gossipsub.Driver
			ys := []*tally{newTally(), newTally()}
			for i, reg := range []seacast.Registry{codedRegistry{}, gatedRegistry{gated}} {
				h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { h.Close() })
				node := seacasttest.NodeConfig()
				node.Counted = ys[i].counted
				d := gossipsub.New(gossipsub.Config{
					Node:     node,
					Registry: reg,
					Topics:   map[seacast.TypeID]string{seacast.TypePayload: topicA},
					KeyType:  seacast.TypePayload,
					Events:   ys[i].event,
					Decode:   true,
				})
				m := gossipsub.NewMux(claimPayload)
				if err := m.Add(ctx, d); err != nil {
					t.Fatal(err)
				}
				ps, err := pubsub.NewGossipSub(ctx, h, append(unsigned(), pubsub.WithRouterHooks(m))...)
				if err != nil {
					t.Fatal(err)
				}
				tp, err := ps.Join(topicA)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := tp.Subscribe(); err != nil {
					t.Fatal(err)
				}
				hosts, muxes, ds = append(hosts, h), append(muxes, m), append(ds, d)
			}
			if err := hosts[0].Connect(ctx, peer.AddrInfo{ID: hosts[1].ID(), Addrs: hosts[1].Addrs()}); err != nil {
				t.Fatal(err)
			}
			time.Sleep(2 * time.Second)

			shards := seacasttest.Payload(15, chunks)[:codedK]
			g := shards[0].Group
			if res, err := ds[0].Publish(ctx, seacast.PublishInput{Shards: shards}); err != nil || res.Refused {
				t.Fatalf("publish: %+v, %v", res, err)
			}
			select {
			case got := <-gated.began:
				if got != g {
					t.Fatalf("the decode began on %v, want %v", got, g)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("no decode began at the far end")
			}
			if remove {
				if err := muxes[1].Remove(ctx, ds[1]); err != nil {
					t.Fatal(err)
				}
			}
			close(gated.gate)

			y := ys[1]
			if remove {
				time.Sleep(time.Second)
				// The decode's result went to the loop within the second; this runs after it.
				if err := ds[1].Do(ctx, func(*seacast.Node[peer.ID], time.Time) {}); err != nil {
					t.Fatal(err)
				}
			} else {
				for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
					y.mu.Lock()
					dec := y.decoded
					y.mu.Unlock()
					if dec > 0 {
						break
					}
				}
			}
			y.mu.Lock()
			objects := slices.Clone(y.objects)
			y.mu.Unlock()
			rebuilt, decoded := y.count("CellRebuilt"), y.count("Decoded")
			if remove {
				if len(objects) != 0 || rebuilt != 0 || decoded != 0 {
					t.Errorf("removed: EventDecoded with %v, CellRebuilt %d, Decoded %d, want none", objects, rebuilt, decoded)
				}
				return
			}
			if want := seacasttest.Object(g); !slices.Equal(objects, []any{want}) || rebuilt != chunks-codedK {
				t.Errorf("kept: EventDecoded with %v, CellRebuilt %d, want %q once and N - K = %d", objects, rebuilt, want,
					chunks-codedK)
			}
		})
	}
}
