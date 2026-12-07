package driver_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
)

// TestNewWithErrors: NewWith returns every fault of the writer's and the node's configs, the first of
// them the one New panics on, and a trace hook given both ways.
func TestNewWithErrors(t *testing.T) {
	typed := seacast.NodeOptions[int]{Trace: func(seacast.TraceEvent[int]) {}}
	badPick := seacast.WriterConfig{Pick: 255}
	for _, c := range []struct {
		name   string
		node   seacast.Config
		writer seacast.WriterConfig
		opts   seacast.NodeOptions[int]
		lines  int
	}{
		{"M = 2 with relations and a negative start delay", seacast.Config{Relations: true,
			RelationParams: seacast.RelationParams{M: 2}, StartDelay: -1}, seacast.WriterConfig{}, seacast.NodeOptions[int]{}, 2},
		//lint:ignore SA1019 the test gives the deprecated hook, beside the typed one
		{"a Config.Trace for string peers", seacast.Config{Trace: func(seacast.TraceEvent[string]) {}},
			seacast.WriterConfig{}, seacast.NodeOptions[int]{}, 1},
		//lint:ignore SA1019 the test gives the deprecated hook, beside the typed one
		{"the trace both ways", seacast.Config{Trace: func(seacast.TraceEvent[int]) {}}, seacast.WriterConfig{}, typed, 1},
		{"a Pick outside its set", seacast.Config{}, badPick, seacast.NodeOptions[int]{}, 1},
		{"a Pick outside its set, then a negative start delay", seacast.Config{StartDelay: -1}, badPick,
			seacast.NodeOptions[int]{}, 2},
	} {
		d, err := driver.NewWith(driver.Config{Node: c.node, Writer: c.writer}, c.opts)
		if d != nil || err == nil {
			t.Errorf("%s: NewWith = %v, %v, want an error", c.name, d != nil, err)
			continue
		}
		lines := strings.Split(err.Error(), "\n")
		if len(lines) != c.lines {
			t.Errorf("%s: NewWith's error %q, want %d faults", c.name, err, c.lines)
		}
		if c.writer.Pick != 0 && lines[0] != c.writer.Validate().Error() {
			t.Errorf("%s: NewWith's first fault is %q, want the writer's, %q", c.name, lines[0], c.writer.Validate())
		}
		if c.opts.Trace != nil {
			continue
		}
		panicked := func() (r any) {
			defer func() { r = recover() }()
			driver.New[int](driver.Config{Node: c.node, Writer: c.writer})
			return nil
		}()
		if panicked != lines[0] {
			t.Errorf("%s: New panicked with %#v, NewWith's first fault is %q", c.name, panicked, lines[0])
		}
	}
}

// countingRegistry counts the calls of its Type, and runs no type.
type countingRegistry struct{ calls *int }

func (r countingRegistry) Type(seacast.TypeID) (seacast.ObjectType, bool) {
	*r.calls++
	return nil, false
}

// TestNewWithWriterFaultReadsNoRegistry: with a Pick outside its set and a node config without a
// fault, NewWith returns the writer's fault and asks the Registry nothing, as with a fault of the
// node's; with neither, the node asks it of each type.
func TestNewWithWriterFaultReadsNoRegistry(t *testing.T) {
	calls := 0
	reg := countingRegistry{&calls}
	d, err := driver.NewWith(driver.Config{Registry: reg, Writer: seacast.WriterConfig{Pick: 255}}, seacast.NodeOptions[int]{})
	if d != nil || err == nil || calls != 0 {
		t.Fatalf("NewWith = %v, %v with %d registry calls, want the Pick's fault and none", d != nil, err, calls)
	}
	if _, err := driver.NewWith(driver.Config{Registry: reg}, seacast.NodeOptions[int]{}); err != nil || calls != 256 {
		t.Fatalf("NewWith = %v with %d registry calls, want no fault and 256", err, calls)
	}
}

// TestNewWithTrace: the trace hook given to NewWith is told of each chunk of driver 0's publication
// that reaches driver 1, from driver 0.
func TestNewWithTrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const chunks = 4
		var mu sync.Mutex
		var arrivals []string
		ds, rec := newNetWith(t, 2, chunks, [][2]int{{0, 1}}, func(i int) seacast.NodeOptions[int] {
			if i != 1 {
				return seacast.NodeOptions[int]{}
			}
			return seacast.NodeOptions[int]{Trace: func(e seacast.TraceEvent[int]) {
				if e.Kind == seacast.TraceArrival {
					mu.Lock()
					arrivals = append(arrivals, fmt.Sprintf("chunk %d from %d", e.Index, e.Peer))
					mu.Unlock()
				}
			}}
		})
		time.Sleep(time.Second) // the JOINs and the relations settle
		shards := seacasttest.Payload(0, chunks)
		if res, err := ds[0].Publish(context.Background(), seacast.PublishInput{Shards: shards}); err != nil || res.Refused {
			t.Fatalf("publish: %+v, %v", res, err)
		}
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if k := rec.Completed(1, shards[0].Group); k != 1 {
			t.Errorf("driver 1 completed the group %d times, want 1", k)
		}
		mu.Lock()
		defer mu.Unlock()
		want := []string{"chunk 0 from 0", "chunk 1 from 0", "chunk 2 from 0", "chunk 3 from 0"}
		if !slices.Equal(arrivals, want) {
			t.Errorf("driver 1's trace: %q, want %q", arrivals, want)
		}
	})
}
