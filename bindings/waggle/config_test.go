package waggle_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
)

// TestConfigValidate: Validate returns what New returns: the binding's own fault, or every fault
// the node finds in its settings, and nil for a Config New takes. A trace given both as Trace and as
// Driver.Node.Trace is a fault, which shows that the binding hands its Trace to the node.
func TestConfigValidate(t *testing.T) {
	typed := func(seacast.TraceEvent[peer.ID]) {}
	var bad, wrong, both, pick waggle.Config
	bad.Driver.Node = seacast.Config{Relations: true, RelationParams: seacast.RelationParams{M: 2}, StartDelay: -1}
	pick.Driver.Node, pick.Driver.Writer = bad.Driver.Node, seacast.WriterConfig{Pick: 255}
	//lint:ignore SA1019 the test gives the deprecated hook, beside the typed one
	wrong.Driver.Node.Trace = func(seacast.TraceEvent[string]) {}
	//lint:ignore SA1019 the test gives the deprecated hook, beside the typed one
	both.Trace, both.Driver.Node.Trace = typed, typed
	for _, c := range []struct {
		name   string
		cfg    waggle.Config
		faults int
		is     error
	}{
		{"zero", waggle.Config{}, 0, nil},
		{"a typed trace", waggle.Config{Trace: typed}, 0, nil},
		{"M = 2 with relations and a negative start delay", bad, 2, nil},
		{"a Driver.Node.Trace for string peers", wrong, 1, nil},
		{"the trace both ways", both, 1, nil},
		{"a Pick outside its set, then the node's two faults", pick, 3, nil},
		{"an unknown Split", waggle.Config{Split: waggle.SplitUrgent + 1}, 1, waggle.ErrSplit},
	} {
		err := c.cfg.Validate()
		var faults []string
		if err != nil {
			faults = strings.Split(err.Error(), "\n")
		}
		if len(faults) != c.faults || c.is != nil && !errors.Is(err, c.is) {
			t.Errorf("%s: Validate = %v, want %d faults", c.name, err, c.faults)
		}
		if w := c.cfg.Driver.Writer.Validate(); w != nil && (len(faults) == 0 || faults[0] != w.Error()) {
			t.Errorf("%s: Validate's faults are %q, want the writer's, %q, first", c.name, faults, w)
		}
		_, nerr := waggle.New(nil, nil, c.cfg)
		if (nerr == nil) != (err == nil) || nerr != nil && nerr.Error() != err.Error() {
			t.Errorf("%s: New = %v, Validate = %v", c.name, nerr, err)
		}
	}
}
