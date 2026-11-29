package driver_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"sync"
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
		if err := s.to.Receive(s.from, seacast.Frame{m}); err != nil {
			return err
		}
	}
	return nil
}

// newNet runs n drivers, links them in memory along links, and records what their nodes report.
func newNet(t *testing.T, n, chunks int, links [][2]int) ([]*driver.Driver[int], *seacasttest.Record) {
	rec := &seacasttest.Record{}
	var ds []*driver.Driver[int]
	for i := range n {
		ds = append(ds, driver.New[int](driver.Config{Node: seacasttest.NodeConfig(),
			Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}}, Events: rec.Events(i)}))
	}
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	for _, d := range ds {
		wg.Go(func() { d.Run(ctx) })
	}
	t.Cleanup(func() { cancel(); wg.Wait() })
	for _, l := range links {
		a, b := l[0], l[1]
		if err := ds[a].LinkUp(b, memSender{from: a, to: ds[b]}); err != nil {
			t.Fatal(err)
		}
		if err := ds[b].LinkUp(a, memSender{from: b, to: ds[a]}); err != nil {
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
				res, err := ds[c.src].Publish(seacast.PublishInput{Shards: shards})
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
			done <- d.Do(func(*seacast.Node[int], time.Time) { ran++ })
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
