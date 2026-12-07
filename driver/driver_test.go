package driver_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"runtime"
	"strconv"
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

// memSender is one direction of an in-memory link: each message goes through SEACAST's message
// encoding and the stream's frame (seacast-bindings.md §1, §2.2), and is handed to the peer's
// driver as a frame of its own, as the libp2p stream binding does.
type memSender struct {
	from int
	to   *driver.Driver[int]
}

func (s memSender) Send(_ context.Context, msgs []wire.Message) error {
	var buf []byte
	for _, m := range msgs {
		var err error
		if buf, err = wire.AppendFrame(buf, m); err != nil {
			return err
		}
	}
	r := bufio.NewReader(bytes.NewReader(buf))
	for range msgs {
		k, body, err := wire.ReadFrame(r)
		if err != nil {
			return err
		}
		m, err := wire.DecodeBody(k, body)
		if err != nil {
			return err
		}
		if err := s.to.Receive(context.Background(), s.from, seacast.Frame{m}); err != nil {
			return err
		}
	}
	return nil
}

// newNet runs n drivers, links them in memory along links, and records what their nodes report.
func newNet(t *testing.T, n, chunks int, links [][2]int) ([]*driver.Driver[int], *seacasttest.Record) {
	return newNetWith(t, n, chunks, links, nil)
}

// newNetWith is newNet, with opts, if set, making driver i through NewWith with opts(i).
func newNetWith(t *testing.T, n, chunks int, links [][2]int,
	opts func(i int) seacast.NodeOptions[int]) ([]*driver.Driver[int], *seacasttest.Record) {
	rec := &seacasttest.Record{}
	var ds []*driver.Driver[int]
	for i := range n {
		cfg := driver.Config{Node: seacasttest.NodeConfig(),
			Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}}, Events: rec.Events(i)}
		if opts == nil {
			ds = append(ds, driver.New[int](cfg))
			continue
		}
		d, err := driver.NewWith(cfg, opts(i))
		if err != nil {
			t.Fatalf("driver %d: %v", i, err)
		}
		ds = append(ds, d)
	}
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	for _, d := range ds {
		wg.Go(func() { d.Run(ctx) })
	}
	t.Cleanup(func() { cancel(); wg.Wait() })
	for _, l := range links {
		a, b := l[0], l[1]
		if err := ds[a].LinkUp(context.Background(), b, memSender{from: a, to: ds[b]}); err != nil {
			t.Fatal(err)
		}
		if err := ds[b].LinkUp(context.Background(), a, memSender{from: b, to: ds[a]}); err != nil {
			t.Fatal(err)
		}
	}
	return ds, rec
}

// TestDriverDelivers publishes one group at one node of a line and of a star, and every node
// completes it once, with no fault.
func TestDriverDelivers(t *testing.T) {
	for _, c := range []struct {
		name   string
		n, src int
		links  [][2]int
	}{
		{"line", 4, 0, [][2]int{{0, 1}, {1, 2}, {2, 3}}},
		{"star from the centre", 5, 0, [][2]int{{0, 1}, {0, 2}, {0, 3}, {0, 4}}},
		{"star from a leaf", 5, 3, [][2]int{{0, 1}, {0, 2}, {0, 3}, {0, 4}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const chunks = 8
				ds, rec := newNet(t, c.n, chunks, c.links)
				time.Sleep(time.Second) // the JOINs and the relations settle
				shards := seacasttest.Payload(0, chunks)
				res, err := ds[c.src].Publish(context.Background(), seacast.PublishInput{Shards: shards})
				if err != nil || res.Refused {
					t.Fatalf("publish: %+v, %v", res, err)
				}
				time.Sleep(10 * time.Second)
				synctest.Wait()
				for i := range c.n {
					if k := rec.Completed(i, shards[0].Group); k != 1 {
						t.Errorf("node %d completed the group %d times, want 1", i, k)
					}
				}
				if f := rec.Faults(); len(f) > 0 {
					t.Errorf("faults: %v", f)
				}
			})
		})
	}
}

// TestRunStoppedRefuses starts Run with a context already cancelled while a Do waits on the call
// channel: the Do returns ErrStopped and its function never runs, every round.
func TestRunStoppedRefuses(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	ran := 0
	for range 200 {
		d := driver.New[int](driver.Config{Node: seacasttest.NodeConfig(),
			Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: 4}}})
		done := make(chan error, 1)
		go func() {
			done <- d.Do(context.Background(), func(*seacast.Node[int], time.Time) { ran++ })
		}()
		time.Sleep(time.Millisecond)
		d.Run(cancelled)
		if err := <-done; !errors.Is(err, driver.ErrStopped) && err != nil {
			t.Fatalf("Do: %v", err)
		}
	}
	if ran > 0 {
		t.Errorf("the Do's function ran in %d of 200 rounds on a stopped driver", ran)
	}
}

// TestCallsGiveUp holds node 0's goroutine: a Do and a Publish whose contexts end meanwhile return
// their contexts' errors, and neither runs once the goroutine is free, so the peer never completes
// the group, while it completes one published after. A Do the goroutine has taken runs to its end,
// though its context ends while it runs.
func TestCallsGiveUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const chunks = 4
		ds, rec := newNet(t, 2, chunks, [][2]int{{0, 1}})
		time.Sleep(time.Second) // the JOINs and the relations settle

		hold, held := make(chan struct{}), make(chan struct{})
		go d0Hold(ds[0], held, hold)
		<-held

		ran := false
		doCtx, stopDo := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer stopDo()
		if err := ds[0].Do(doCtx, func(*seacast.Node[int], time.Time) { ran = true }); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Do: %v, want the deadline", err)
		}
		shards := seacasttest.Payload(1, chunks)
		pubCtx, stopPub := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer stopPub()
		if _, err := ds[0].Publish(pubCtx, seacast.PublishInput{Shards: shards}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Publish: %v, want the deadline", err)
		}
		close(hold)
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if ran {
			t.Error("the given-up Do's function ran")
		}
		if k := rec.Completed(1, shards[0].Group); k != 0 {
			t.Errorf("the peer completed the given-up group %d times, want 0", k)
		}
		next := seacasttest.Payload(2, chunks)
		if _, err := ds[0].Publish(context.Background(), seacast.PublishInput{Shards: next}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if k := rec.Completed(1, next[0].Group); k != 1 {
			t.Errorf("the peer completed a group published after it %d times, want 1", k)
		}

		taken, cancel := context.WithCancel(context.Background())
		finished := false
		err := ds[0].Do(taken, func(*seacast.Node[int], time.Time) {
			cancel()
			finished = true
		})
		if err != nil || !finished {
			t.Fatalf("a taken Do: %v, finished %v", err, finished)
		}
	})
}

// TestCallEndedAtHandOver: a context that ends after the caller's look but before the node's
// goroutine comes to the call runs nothing. Here its Err says nil to the caller's goroutine and
// "ended" to the node's, and its Done never closes, so the hand-over is taken: Do's function doesn't
// run, the publish puts nothing out, and both return the context's error.
func TestCallEndedAtHandOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const chunks = 4
		ds, rec := newNet(t, 2, chunks, [][2]int{{0, 1}})
		time.Sleep(time.Second) // the JOINs and the relations settle

		ran := false
		err := ds[0].Do(newEndsAtHandOver(), func(*seacast.Node[int], time.Time) { ran = true })
		if !errors.Is(err, context.DeadlineExceeded) || ran {
			t.Fatalf("Do: %v, ran %v; want the deadline and no run", err, ran)
		}
		shards := seacasttest.Payload(1, chunks)
		if _, err := ds[0].Publish(newEndsAtHandOver(), seacast.PublishInput{Shards: shards}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Publish: %v, want the deadline", err)
		}
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if k := rec.Completed(1, shards[0].Group); k != 0 {
			t.Errorf("the peer completed the group whose publish ended at its hand-over %d times, want 0", k)
		}
	})
}

// endsAtHandOver is a context whose Err says nil to the goroutine that looks first, the caller's,
// at that look and every later one, and that its deadline passed to every other goroutine, the
// node's: it ends once the call is handed over, so the call holds only if the node's goroutine
// looks before it runs the work. Its Done never closes.
type endsAtHandOver struct {
	context.Context
	caller atomic.Uint64 // the id of the goroutine that looked first; 0 before any look
}

func newEndsAtHandOver() *endsAtHandOver {
	return &endsAtHandOver{Context: context.Background()}
}

func (c *endsAtHandOver) Err() error {
	g := goroutineID()
	if c.caller.CompareAndSwap(0, g) || c.caller.Load() == g {
		return nil
	}
	return context.DeadlineExceeded
}

// goroutineID is the calling goroutine's id, from the first line of its stack ("goroutine 18
// [running]:"). Ids start at 1.
func goroutineID() uint64 {
	var buf [64]byte
	line := buf[:runtime.Stack(buf[:], false)]
	line = bytes.TrimPrefix(line, []byte("goroutine "))
	id, err := strconv.ParseUint(string(line[:bytes.IndexByte(line, ' ')]), 10, 64)
	if err != nil {
		panic("driver_test: no goroutine id in the stack: " + err.Error())
	}
	return id
}

func (c *endsAtHandOver) Done() <-chan struct{} { return nil }

// d0Hold holds d's goroutine in a Do until hold closes, and closes held once it has it.
func d0Hold(d *driver.Driver[int], held, hold chan struct{}) {
	d.Do(context.Background(), func(*seacast.Node[int], time.Time) {
		close(held)
		<-hold
	})
}
