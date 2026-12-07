package driver

import (
	"context"
	"testing"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
)

// TestPutCallClears: a call goes back to the pool with every field zero but ran, which is empty and
// has room for one acknowledgement. So a later hand-over sees nothing of an earlier one's work, the
// pool keeps no frame or context alive, and the node's goroutine never waits for a caller to take
// its acknowledgement.
func TestPutCallClears(t *testing.T) {
	d := New[int](Config{Node: seacasttest.NodeConfig(),
		Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: 4}}})
	c := d.getCall()
	if c.ran == nil || cap(c.ran) != 1 || len(c.ran) != 0 {
		t.Fatalf("a new call's ran: cap %d, len %d, want room for one and empty", cap(c.ran), len(c.ran))
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.ctx, c.f, c.recv, c.p, c.frame, c.late = ctx, func(time.Time) {}, true, 7, seacast.Frame{nil}, context.Canceled
	d.putCall(c)
	if c.ctx != nil || c.f != nil || c.recv || c.p != 0 || c.frame != nil || c.late != nil {
		t.Fatalf("a call put back keeps ctx %v, f set %v, recv %v, p %d, frame %v, late %v",
			c.ctx, c.f != nil, c.recv, c.p, c.frame, c.late)
	}
	if cap(c.ran) != 1 || len(c.ran) != 0 {
		t.Fatalf("a call put back: ran's cap %d, len %d, want room for one and empty", cap(c.ran), len(c.ran))
	}
}
