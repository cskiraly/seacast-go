package gossipsub_test

import (
	"strings"
	"testing"

	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/gossipsub"
)

// TestConfigValidate: Validate returns every fault New panics on, the first of them New's panic
// value, and nil for a Config New takes. It checks the node's settings with the binding's own
// applied (Relations off), and against the binding's host, which has a mesh and no node ids. A trace
// given both as Trace and as Node.Trace is a fault, which shows that the binding hands its Trace to
// the node.
func TestConfigValidate(t *testing.T) {
	typed := func(seacast.TraceEvent[peer.ID]) {}
	cfg := func(n seacast.Config) gossipsub.Config { return gossipsub.Config{Node: n} }
	//lint:ignore SA1019 the test gives the deprecated hook, beside the typed one
	both := cfg(seacast.Config{Trace: typed})
	both.Trace = typed
	for _, c := range []struct {
		name   string
		cfg    gossipsub.Config
		faults int
	}{
		{"zero", gossipsub.Config{}, 0},
		{"a typed trace", gossipsub.Config{Trace: typed}, 0},
		{"M = 2 with relations, which the binding turns off", cfg(seacast.Config{Relations: true,
			RelationParams: seacast.RelationParams{M: 2}}), 0},
		{"a negative push phase", cfg(seacast.Config{PushPhase: -1}), 1},
		{"a LoneType on the binding's mesh, and TieHash without node ids", cfg(seacast.Config{LoneType: 3,
			PushTieBreak: seacast.TieHash}), 2},
		//lint:ignore SA1019 the test gives the deprecated hook, beside the typed one
		{"a Node.Trace for string peers", cfg(seacast.Config{Trace: func(seacast.TraceEvent[string]) {}}), 1},
		{"the trace both ways", both, 1},
		{"a Pick outside its set, and a negative push phase", gossipsub.Config{Writer: seacast.WriterConfig{Pick: 255},
			Node: seacast.Config{PushPhase: -1}}, 2},
	} {
		err := c.cfg.Validate()
		var faults []string
		if err != nil {
			faults = strings.Split(err.Error(), "\n")
		}
		if len(faults) != c.faults {
			t.Errorf("%s: Validate = %v, want %d faults", c.name, err, c.faults)
		}
		if w := c.cfg.Writer.Validate(); w != nil && (len(faults) == 0 || faults[0] != w.Error()) {
			t.Errorf("%s: Validate's faults are %q, want the writer's, %q, first", c.name, faults, w)
		}
		panicked := func() (r any) {
			defer func() { r = recover() }()
			gossipsub.New(c.cfg)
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
