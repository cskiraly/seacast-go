package seacast

import "testing"

// TestCounterNames: every counter has a name, unique, and none past the last.
func TestCounterNames(t *testing.T) {
	seen := map[string]Counter{}
	for c := range Counter(Counters) {
		name := CounterName(c)
		if name == "" {
			t.Errorf("counter %d has no name", c)
		}
		if d, dup := seen[name]; dup {
			t.Errorf("counters %d and %d are both %q", d, c, name)
		}
		seen[name] = c
	}
	if CounterName(Counter(Counters)) != "" {
		t.Error("a name past the last counter")
	}
}

// TestCounted: Config.Counted is told of the rules the node applies.
func TestCounted(t *testing.T) {
	counts := map[string]int{}
	cfg := Config{Duty: DutyForward, RNode: 1, Counted: func(c Counter) { counts[CounterName(c)]++ }}
	r := newNodeRig(t, cfg, func() Queue { return NewQueue(64, nil) }, "p", "q")
	r.frame("p", rigChunk(rigGroup(1), 0))
	if counts["Forward"] != 1 || counts["Delivered"]+counts["Accept"] == 0 {
		t.Errorf("counted %v, want one Forward and the chunk's acceptance", counts)
	}
}
