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
)

// TestCallsReuseAfterAck: many callers at once hand node 0's goroutine Dos that run, Dos whose
// context ends at the hand-over (TestCallEndedAtHandOver's), Dos whose context ended before, and
// frames from its peer, so that the driver's pooled calls pass from one hand-over to the next. Each
// Do's function runs once when the Do returns nil and never otherwise: no call is reused while the
// node's goroutine still has it, and none keeps an earlier hand-over's work.
func TestCallsReuseAfterAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ds, rec := newNet(t, 2, 4, [][2]int{{0, 1}})
		time.Sleep(time.Second) // the JOINs and the relations settle

		const callers, each = 8, 300
		var runs [callers][each]atomic.Int32
		var errs [callers][each]error
		cancelled, cancel := context.WithCancel(context.Background())
		cancel()
		var wg sync.WaitGroup
		for i := range callers {
			wg.Go(func() {
				for j := range each {
					f := func(*seacast.Node[int], time.Time) { runs[i][j].Add(1) }
					switch (i + j) % 4 {
					case 0:
						errs[i][j] = ds[0].Do(context.Background(), f)
					case 1:
						errs[i][j] = ds[0].Do(newEndsAtHandOver(), f)
					case 2:
						errs[i][j] = ds[0].Do(cancelled, f)
					default:
						errs[i][j] = ds[0].Receive(context.Background(), 1, seacast.Frame{})
					}
				}
			})
		}
		wg.Wait()
		ran, skipped := 0, 0
		for i := range callers {
			for j := range each {
				var want error
				switch (i + j) % 4 {
				case 1:
					want = context.DeadlineExceeded
				case 2:
					want = context.Canceled
				}
				err, n := errs[i][j], runs[i][j].Load()
				if !errors.Is(err, want) || (want != nil) != (err != nil) {
					t.Fatalf("caller %d call %d (kind %d): %v, want %v", i, j, (i+j)%4, err, want)
				}
				switch {
				case (i+j)%4 == 0 && n != 1:
					t.Fatalf("caller %d call %d: the Do returned nil, and its function ran %d times", i, j, n)
				case (i+j)%4 != 0 && n != 0:
					t.Fatalf("caller %d call %d (kind %d): the Do returned %v, and its function ran %d times", i, j, (i+j)%4, err, n)
				}
				if (i+j)%4 == 0 {
					ran++
				} else if (i+j)%4 == 1 {
					skipped++
				}
			}
		}
		if f := rec.Faults(); len(f) != 0 {
			t.Errorf("the nodes reported faults: %q", f)
		}
		t.Logf("%d Dos ran once, %d were skipped at their hand-over, and every other call did nothing it shouldn't", ran, skipped)
	})
}
