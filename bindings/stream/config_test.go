package stream_test

import (
	"strings"
	"testing"

	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/stream"
)

// TestConfigValidate: Validate returns every fault New panics on, the first of them New's panic
// value, and nil for a Config New takes. A trace given both as Trace and as Driver.Node.Trace is a
// fault, which shows that the binding hands its Trace to the node.
func TestConfigValidate(t *testing.T) {
	typed := func(seacast.TraceEvent[peer.ID]) {}
	var bad, wrong, both, pick stream.Config
	bad.Driver.Node = seacast.Config{Relations: true, RelationParams: seacast.RelationParams{M: 2}, StartDelay: -1}
	pick.Driver.Node, pick.Driver.Writer = bad.Driver.Node, seacast.WriterConfig{Pick: 255}
	//lint:ignore SA1019 the test gives the deprecated hook, beside the typed one
	wrong.Driver.Node.Trace = func(seacast.TraceEvent[string]) {}
	//lint:ignore SA1019 the test gives the deprecated hook, beside the typed one
	both.Trace, both.Driver.Node.Trace = typed, typed
	for _, c := range []struct {
		name   string
		cfg    stream.Config
		faults int
	}{
		{"zero", stream.Config{}, 0},
		{"a typed trace", stream.Config{Trace: typed}, 0},
		{"M = 2 with relations and a negative start delay", bad, 2},
		{"a Driver.Node.Trace for string peers", wrong, 1},
		{"the trace both ways", both, 1},
		{"a Pick outside its set, then the node's two faults", pick, 3},
	} {
		err := c.cfg.Validate()
		var faults []string
		if err != nil {
			faults = strings.Split(err.Error(), "\n")
		}
		if len(faults) != c.faults {
			t.Errorf("%s: Validate = %v, want %d faults", c.name, err, c.faults)
		}
		if w := c.cfg.Driver.Writer.Validate(); w != nil && (len(faults) == 0 || faults[0] != w.Error()) {
			t.Errorf("%s: Validate's faults are %q, want the writer's, %q, first", c.name, faults, w)
		}
		panicked := func() (r any) {
			defer func() { r = recover() }()
			stream.New(nil, c.cfg)
			return nil
		}()
		switch {
		case err == nil && panicked != nil:
			t.Errorf("%s: New panicked with %v on a Config Validate takes", c.name, panicked)
		case err != nil && panicked != faults[0]:
			t.Errorf("%s: New panicked with %#v, Validate's first fault is %q", c.name, panicked, faults[0])
		}
	}
}
