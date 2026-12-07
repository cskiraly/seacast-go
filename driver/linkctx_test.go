package driver_test

import (
	"context"
	"errors"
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

// countSender is a memSender that counts the batches it is given.
type countSender struct {
	memSender
	sends *atomic.Int32
}

func (s countSender) Send(ctx context.Context, msgs []wire.Message) error {
	s.sends.Add(1)
	return s.memSender.Send(ctx, msgs)
}

// errStillWaiting is soon's: the call still waited a second after its context ended.
var errStillWaiting = errors.New("the call still waits a second after its context ended")

// soon runs call on a goroutine of its own and returns its error, or errStillWaiting if it hasn't
// returned within a second of the bubble's time, as a call that ignores its context wouldn't while
// the node's goroutine is held.
func soon(call func() error) error {
	done := make(chan error, 1)
	go func() { done <- call() }()
	select {
	case err := <-done:
		return err
	case <-time.After(time.Second):
		return errStillWaiting
	}
}

// TestLinkCallsGiveUp: a LinkUp, a LinkDown and a Receive whose contexts end before node 0's
// goroutine runs them return their contexts' errors and do nothing, whether the context ends while
// the call waits for the goroutine (held) or as the goroutine comes to it (at the hand-over, as in
// TestCallEndedAtHandOver). Nothing is ever written to the given-up LinkUp's sender. The link the
// LinkDown named stays up: the peer completes a group published after. The chunks the Receive
// carried never reach the node, which doesn't complete their group.
func TestLinkCallsGiveUp(t *testing.T) {
	for _, c := range []struct {
		name string
		ctx  func() (context.Context, context.CancelFunc)
		hold bool
	}{
		{"held", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 100*time.Millisecond)
		}, true},
		{"at the hand-over", func() (context.Context, context.CancelFunc) {
			return newEndsAtHandOver(), func() {}
		}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const chunks = 4
				ds, rec := newNet(t, 3, chunks, [][2]int{{0, 1}})
				time.Sleep(time.Second) // the JOINs and the relations settle

				hold, held := make(chan struct{}), make(chan struct{})
				var once sync.Once
				release := func() { once.Do(func() { close(hold) }) }
				defer release() // a failed check frees the node's goroutine
				if c.hold {
					go d0Hold(ds[0], held, hold)
					<-held
				}
				var sends atomic.Int32
				ctx, cancel := c.ctx()
				defer cancel()
				if err := soon(func() error {
					return ds[0].LinkUp(ctx, 2, countSender{memSender{from: 0, to: ds[2]}, &sends})
				}); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("LinkUp: %v, want the deadline", err)
				}
				ctx, cancel = c.ctx()
				defer cancel()
				if err := soon(func() error { return ds[0].LinkDown(ctx, 1) }); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("LinkDown: %v, want the deadline", err)
				}
				other := seacasttest.Payload(3, chunks)
				var frame seacast.Frame
				for _, ch := range other {
					frame = append(frame, ch)
				}
				ctx, cancel = c.ctx()
				defer cancel()
				if err := soon(func() error { return ds[0].Receive(ctx, 1, frame) }); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("Receive: %v, want the deadline", err)
				}
				release()
				time.Sleep(10 * time.Second)
				synctest.Wait()
				if n := sends.Load(); n != 0 {
					t.Errorf("the given-up LinkUp's sender was given %d batches, want none", n)
				}
				if k := rec.Completed(0, other[0].Group); k != 0 {
					t.Errorf("node 0 completed the group the given-up Receive carried %d times, want 0", k)
				}
				next := seacasttest.Payload(2, chunks)
				if _, err := ds[0].Publish(context.Background(), seacast.PublishInput{Shards: next}); err != nil {
					t.Fatal(err)
				}
				time.Sleep(10 * time.Second)
				synctest.Wait()
				if k := rec.Completed(1, next[0].Group); k != 1 {
					t.Errorf("the peer of the given-up LinkDown completed a group published after %d times, want 1", k)
				}
			})
		})
	}
}

// TestLinkCallsRun: the same calls with live contexts do their work: Receive's chunks complete
// their group at node 0, LinkDown takes the link down, so a group published after doesn't reach
// the peer, and LinkUp's link works after its context ended, since the context bounds the call, not
// the link: node 2, linked back, completes a group published after.
func TestLinkCallsRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const chunks = 4
		ds, rec := newNet(t, 3, chunks, [][2]int{{0, 1}})
		time.Sleep(time.Second)

		other := seacasttest.Payload(3, chunks)
		var frame seacast.Frame
		for _, ch := range other {
			frame = append(frame, ch)
		}
		if err := ds[0].Receive(context.Background(), 1, frame); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		if err := ds[0].LinkUp(ctx, 2, memSender{from: 0, to: ds[2]}); err != nil {
			t.Fatal(err)
		}
		cancel()
		if err := ds[2].LinkUp(context.Background(), 0, memSender{from: 2, to: ds[0]}); err != nil {
			t.Fatal(err)
		}
		if err := ds[0].LinkDown(context.Background(), 1); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second) // the JOINs and the relations settle
		next := seacasttest.Payload(2, chunks)
		if _, err := ds[0].Publish(context.Background(), seacast.PublishInput{Shards: next}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if k := rec.Completed(0, other[0].Group); k != 1 {
			t.Errorf("node 0 completed the group Receive carried %d times, want 1", k)
		}
		if k := rec.Completed(1, next[0].Group); k != 0 {
			t.Errorf("the peer whose link went down completed a group published after %d times, want 0", k)
		}
		if k := rec.Completed(2, next[0].Group); k != 1 {
			t.Errorf("node 2, linked by a LinkUp whose context ended after it returned, completed a group "+
				"published after %d times, want 1", k)
		}
	})
}

var _ driver.Sender = countSender{}
