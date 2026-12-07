package gossipsub_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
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

// topicless is a driver with no topics: the mux dispatches to it only what names no topic.
func topicless(rec *seacasttest.Record) *gossipsub.Driver {
	return gossipsub.New(gossipsub.Config{
		Node:     seacasttest.NodeConfig(),
		Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}},
		KeyType:  seacast.TypePayload,
		Events:   rec.Events(0),
	})
}

// recv waits for ch's next value, or its close, until shortly before the test's deadline, so that a
// regression fails the test by name rather than stopping the binary.
func recv[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	wait := time.Minute
	if d, ok := t.Deadline(); ok {
		wait = time.Until(d) - 5*time.Second
	}
	select {
	case v := <-ch:
		return v
	case <-time.After(wait):
		t.Fatalf("%s did not come before the test's deadline", what)
		panic("unreachable")
	}
}

// holdLoop holds d's router's loop until the returned release is called, or the test ends: the
// calls queued on it meanwhile wait, in order.
func holdLoop(t *testing.T, d *gossipsub.Driver) (release func()) {
	t.Helper()
	held, done := make(chan struct{}), make(chan struct{})
	go d.Do(context.Background(), func(*seacast.Node[peer.ID], time.Time) { close(held); <-done })
	release = sync.OnceFunc(func() { close(done) })
	t.Cleanup(release)
	recv(t, held, "the loop's hold")
	return release
}

// A driver a router has attached is refused, by its own mux, running or removed, and by another
// mux before its router starts, and the refusal leaves the mux as it was: the removed driver's
// topic takes a new driver. A driver never attached may come back after its removal, but not be
// added twice, with topics or without.
func TestMuxAddReused(t *testing.T) {
	ctx := t.Context()
	nt := newMuxNet(t, 1)
	m, a := nt.muxes[0], nt.a[0]
	if err := m.Add(ctx, a); !errors.Is(err, gossipsub.ErrDriverReused) {
		t.Errorf("a running driver added again: %v, want ErrDriverReused", err)
	}
	if err := gossipsub.NewMux(claimPayload).Add(ctx, a); !errors.Is(err, gossipsub.ErrDriverReused) {
		t.Errorf("a driver another router attached, added before its router starts: %v, want ErrDriverReused", err)
	}

	never := gossipsub.NewMux(claimPayload)
	b, none := driverOn(topicB, nt.recB, 0), topicless(nt.recB)
	for _, d := range []*gossipsub.Driver{b, none} {
		if err := never.Add(ctx, d); err != nil {
			t.Fatal(err)
		}
		if err := never.Remove(ctx, d); err != nil {
			t.Fatal(err)
		}
		if err := never.Add(ctx, d); err != nil {
			t.Errorf("a driver never attached, added after its removal: %v", err)
		}
		if err := never.Add(ctx, d); !errors.Is(err, gossipsub.ErrDriverReused) {
			t.Errorf("a driver the mux runs, added again before the router starts: %v, want ErrDriverReused", err)
		}
	}

	if err := m.Remove(ctx, a); err != nil {
		t.Fatal(err)
	}
	if err := m.Add(ctx, a); !errors.Is(err, gossipsub.ErrDriverReused) {
		t.Errorf("a driver attached and removed, added again: %v, want ErrDriverReused", err)
	}
	if gossipsub.Runs(m, a) {
		t.Error("the refused driver runs")
	}
	if err := m.Add(ctx, driverOn(topicA, nt.recA, 0)); err != nil {
		t.Errorf("a new driver on the removed driver's topic: %v", err)
	}
}

// A driver is one mux's from its add: another mux refuses it, before either router starts and
// after, until a removal before the driver was attached frees it. Two muxes that both took a driver
// would both attach it when their routers start, and the second attach panics.
func TestMuxAddOtherMuxsDriver(t *testing.T) {
	ctx := t.Context()
	one, two := gossipsub.NewMux(claimPayload), gossipsub.NewMux(claimPayload)
	d := driverOn(topicB, &seacasttest.Record{}, 0)
	if err := one.Add(ctx, d); err != nil {
		t.Fatal(err)
	}
	if err := two.Add(ctx, d); !errors.Is(err, gossipsub.ErrDriverReused) {
		t.Errorf("another mux's driver, added before either router starts: %v, want ErrDriverReused", err)
	}
	if gossipsub.Runs(two, d) {
		t.Error("the refused driver is the second mux's")
	}
	if err := one.Remove(ctx, d); err != nil {
		t.Fatal(err)
	}
	if err := two.Add(ctx, d); err != nil {
		t.Errorf("a driver removed before its router started, added to another mux: %v", err)
	}
	if err := one.Add(ctx, d); !errors.Is(err, gossipsub.ErrDriverReused) {
		t.Errorf("the second mux's driver, added back to the first: %v, want ErrDriverReused", err)
	}

	nt := newMuxNet(t, 2)
	e := driverOn(topicB, nt.recB, 0)
	if err := nt.muxes[0].Add(ctx, e); err != nil {
		t.Fatal(err)
	}
	if err := nt.muxes[1].Add(ctx, e); !errors.Is(err, gossipsub.ErrDriverReused) {
		t.Errorf("a running mux's driver, added to another running mux: %v, want ErrDriverReused", err)
	}
	if gossipsub.Runs(nt.muxes[1], e) || !gossipsub.Runs(nt.muxes[0], e) {
		t.Error("the driver moved to the second mux")
	}
}

// Adds may come from several goroutines while the router starts: each add before the start is
// attached with the mux, each after on the loop, and every driver runs, attached (the race detector
// checks the mux's state).
func TestMuxAddsWhileRouterStarts(t *testing.T) {
	ctx := t.Context()
	h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	m, rec := gossipsub.NewMux(claimPayload), &seacasttest.Record{}
	ds := make([]*gossipsub.Driver, 8)
	for i := range ds {
		ds[i] = driverOn(fmt.Sprintf("/seacast/test/%d/payload", i), rec, i)
	}
	var wg sync.WaitGroup
	for _, d := range ds {
		wg.Go(func() {
			if err := m.Add(ctx, d); err != nil {
				t.Error(err)
			}
		})
	}
	if _, err := pubsub.NewGossipSub(ctx, h, append(unsigned(), pubsub.WithRouterHooks(m))...); err != nil {
		t.Fatal(err)
	}
	added := make(chan struct{})
	go func() { wg.Wait(); close(added) }()
	recv(t, added, "the adds' returns")
	for i, d := range ds {
		if !gossipsub.Runs(m, d) {
			t.Errorf("driver %d doesn't run", i)
		}
		if err := d.Do(ctx, func(*seacast.Node[peer.ID], time.Time) {}); err != nil {
			t.Errorf("driver %d: %v", i, err)
		}
	}
}

// attachPanics calls d.Attach(h) and returns what it panicked with, or nil.
func attachPanics(d *gossipsub.Driver, h *pubsub.HookHandle) (r any) {
	defer func() { r = recover() }()
	d.Attach(h)
	return nil
}

// A router refuses to attach directly a driver a mux runs, before its router starts, and the refusal
// leaves the driver to the mux, whose router attaches it. A driver a router attached directly is one
// no mux adds and no router attaches again. (The refused Attaches pass a nil handle: Attach refuses
// before it keeps it.)
func TestDriverAttachOwnedByMux(t *testing.T) {
	ctx := t.Context()
	newHost := func() host.Host {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { h.Close() })
		return h
	}
	m, rec := gossipsub.NewMux(claimPayload), &seacasttest.Record{}
	d := driverOn("/seacast/test/0/payload", rec, 0)
	if err := m.Add(ctx, d); err != nil {
		t.Fatal(err)
	}
	if attachPanics(d, nil) == nil {
		t.Fatal("a router attached a driver the mux runs")
	}
	if gossipsub.RouterAttached(d) {
		t.Fatal("the refused Attach attached the driver")
	}
	if _, err := pubsub.NewGossipSub(ctx, newHost(), append(unsigned(), pubsub.WithRouterHooks(m))...); err != nil {
		t.Fatal(err)
	}
	if !gossipsub.Runs(m, d) || !gossipsub.RouterAttached(d) {
		t.Error("the mux's router doesn't run the driver")
	}
	if err := d.Do(ctx, func(*seacast.Node[peer.ID], time.Time) {}); err != nil {
		t.Error(err)
	}

	alone := driverOn("/seacast/test/1/payload", rec, 1)
	if _, err := pubsub.NewGossipSub(ctx, newHost(), append(unsigned(), pubsub.WithRouterHooks(alone))...); err != nil {
		t.Fatal(err)
	}
	if err := m.Add(ctx, alone); !errors.Is(err, gossipsub.ErrDriverReused) {
		t.Errorf("a driver a router attached directly, added to a mux: %v, want ErrDriverReused", err)
	}
	if attachPanics(alone, nil) == nil {
		t.Error("a router attached a driver attached before")
	}
	if err := alone.Do(ctx, func(*seacast.Node[peer.ID], time.Time) {}); err != nil {
		t.Errorf("the driver attached directly: %v", err)
	}
}

// An Add whose context has ended while the router's loop is busy returns ctx's error at once. If
// the loop then refuses the add, the removal Add queued removes nothing: the driver the mux ran
// still runs. If the loop takes it, the removal undoes it, and only it: the driver was attached, so
// it can't come back, and its topic takes a new driver.
func TestMuxAddCanceledUndoesOnlyItself(t *testing.T) {
	nt := newMuxNet(t, 1)
	m, a := nt.muxes[0], nt.a[0]
	ended, cancel := context.WithCancel(t.Context())
	cancel()

	release := holdLoop(t, a)
	if err := m.Add(ended, a); !errors.Is(err, context.Canceled) {
		t.Fatalf("a running driver added again, ctx ended: %v, want context.Canceled", err)
	}
	b := driverOn(topicB, nt.recB, 0)
	if err := m.Add(ended, b); !errors.Is(err, context.Canceled) {
		t.Fatalf("a new driver added, ctx ended: %v, want context.Canceled", err)
	}
	release()
	if !gossipsub.Runs(m, a) {
		t.Error("the refused add's removal removed the running driver")
	}
	if gossipsub.Runs(m, b) {
		t.Error("the canceled add's driver runs")
	}
	if !gossipsub.RouterAttached(b) {
		t.Error("the loop didn't attach the canceled add's driver")
	}
	if err := m.Add(t.Context(), b); !errors.Is(err, gossipsub.ErrDriverReused) {
		t.Errorf("the canceled add's driver, added again: %v, want ErrDriverReused (the loop attached it)", err)
	}
	if err := m.Add(t.Context(), driverOn(topicB, nt.recB, 0)); err != nil {
		t.Errorf("a new driver on the canceled add's topic: %v", err)
	}
}

// lateCtx is a context whose end its waiter sees late: Err reports the end at once, while Done
// closes only when the test lets it. It stands for a caller that hasn't seen ctx end yet when the
// loop takes its f. waiting closes at the first Done: the caller waits.
type lateCtx struct {
	context.Context
	done, waiting chan struct{}
	once          sync.Once
}

func (c *lateCtx) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.done
}

// A Do whose ctx has ended when the loop takes its f doesn't run f, and returns ctx's error, though
// the caller hasn't seen the end.
func TestDoCtxEndedAtLoop(t *testing.T) {
	nt := newMuxNet(t, 1)
	a := nt.a[0]
	inner, cancel := context.WithCancel(t.Context())
	ctx := &lateCtx{Context: inner, done: make(chan struct{}), waiting: make(chan struct{})}
	defer close(ctx.done)

	release := holdLoop(t, a)
	ran := false
	errc := make(chan error, 1)
	go func() { errc <- a.Do(ctx, func(*seacast.Node[peer.ID], time.Time) { ran = true }) }()
	recv(t, ctx.waiting, "Do's wait")
	cancel()
	release()
	if err := recv(t, errc, "Do's return"); !errors.Is(err, context.Canceled) || ran {
		t.Fatalf("Do with ctx ended when the loop took f: %v, f ran %v; want context.Canceled, not run", err, ran)
	}
}
