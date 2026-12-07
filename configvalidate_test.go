package seacast

import (
	"slices"
	"testing"
	"time"
)

// namedTrace is a trace function of a named type, which NewNode's type assertion refuses.
type namedTrace func(TraceEvent[string])

// peerName is a named peer type whose underlying type is ordered, as NewNode takes.
type peerName string

// TestConfigValidate: Validate reports each fault NewNode refuses that the config shows by itself,
// all of them where there are several and no other, and nothing for a config NewNode takes.
func TestConfigValidate(t *testing.T) {
	const aggregates TypeID = 3
	params := RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2, DOutMax: 3}
	for _, c := range []struct {
		name string
		cfg  Config
		want []error
	}{
		{"zero", Config{}, nil},
		{"relations at M = 1", Config{Relations: true, RelationParams: params}, nil},
		{"M = 2 without relations", Config{RelationParams: RelationParams{M: 2}}, nil},
		{"a LoneType without relations", Config{LoneType: aggregates}, nil},
		{"M = 2 with relations", Config{Relations: true, RelationParams: RelationParams{M: 2}}, []error{errColours}},
		{"a negative push phase", Config{PushPhase: -1}, []error{errNegativeDelay}},
		{"a negative start delay", Config{StartDelay: -1}, []error{errNegativeDelay}},
		{"a LoneType with relations", Config{LoneType: aggregates, Relations: true, RelationParams: params}, []error{errLoneType}},
		{"a trace for string peers", Config{Trace: func(TraceEvent[string]) {}}, nil},
		{"a trace for int peers", Config{Trace: func(TraceEvent[int]) {}}, nil},
		{"a trace that is a number", Config{Trace: 42}, []error{errTrace}},
		{"a trace that takes nothing", Config{Trace: func() {}}, []error{errTrace}},
		{"a trace of a named func type", Config{Trace: namedTrace(func(TraceEvent[string]) {})}, []error{errTrace}},
		{"a trace with a result", Config{Trace: func(TraceEvent[string]) bool { return true }}, []error{errTrace}},
		{"a trace for unordered peers", Config{Trace: func(TraceEvent[struct{}]) {}}, []error{errTrace}},
		{"a trace for a named ordered peer type", Config{Trace: func(TraceEvent[peerName]) {}}, nil},
		{"TieHash, whose fault needs the host", Config{PushTieBreak: TieHash}, nil},
		{"an ask order outside its set", Config{AskOrder: 255}, []error{errAskOrder}},
		{"a retry peer outside its set", Config{RetryPeer: 255}, []error{errRetryPeer}},
		{"a push order outside its set", Config{PushOrder: 255}, []error{errPushOrder}},
		{"a push tie-break outside its set", Config{PushTieBreak: 255}, []error{errPushTieBreak}},
		{"AskRarest, the last ask order", Config{AskOrder: AskRarest}, nil},
		{"the first ask order outside its set", Config{AskOrder: AskRarest + 1}, []error{errAskOrder}},
		{"the first retry peer outside its set", Config{RetryPeer: RetryUntried + 1}, []error{errRetryPeer}},
		{"the first push order outside its set", Config{PushOrder: PushFewestHeld + 1}, []error{errPushOrder}},
		{"the first push tie-break outside its set", Config{PushTieBreak: TieHash + 1}, []error{errPushTieBreak}},
		{"every fault", Config{LoneType: aggregates, Relations: true, RelationParams: RelationParams{M: 2}, StartDelay: -1,
			AskOrder: 255, RetryPeer: 255, PushOrder: 255, PushTieBreak: 255, Trace: 42},
			[]error{errColours, errNegativeDelay, errAskOrder, errRetryPeer, errPushOrder, errPushTieBreak, errTrace,
				errLoneType}},
	} {
		var got []error
		if err := c.cfg.Validate(); err != nil {
			j, ok := err.(interface{ Unwrap() []error })
			if !ok {
				t.Fatalf("%s: Validate = %v, not a joined error", c.name, err)
			}
			got = j.Unwrap()
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("%s: Validate = %v, want %v", c.name, got, c.want)
		}
	}
}

// TestNewNodePanics pins NewNode's panic values and their order: the first fault in NewNode's
// order of checks is the one it names, as a string, whatever else the config gets wrong.
func TestNewNodePanics(t *testing.T) {
	const aggregates TypeID = 3
	params := RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2, DOutMax: 3}
	const (
		colours = "seacast: Config.RelationParams.M is above 1 with Relations; the node's relation pools run one colour"
		delay   = "seacast: Config.PushPhase or Config.StartDelay is negative"
		trace   = "seacast: Config.Trace is not a func(TraceEvent[P]) for the node's peer type"
		lone    = "seacast: Config.LoneType is set with Relations or on a host mesh; it is for a node without either"
		hash    = "seacast: Config.PushTieBreak is TieHash on a host without NodeIDs"
		tie     = "seacast: Config.PushTieBreak is not TieDraws or TieHash"
		order   = "seacast: Config.PushOrder is not PushFewestHeld"
		ask     = "seacast: Config.AskOrder is not AskAsListed or AskRarest"
		retry   = "seacast: Config.RetryPeer is not RetryUntried"
	)
	wrongTrace := func(TraceEvent[int]) {}
	for _, c := range []struct {
		name string
		cfg  Config
		host Host
		want string
	}{
		{"M = 2 before a negative push phase", Config{Relations: true, RelationParams: RelationParams{M: 2}, PushPhase: -1}, nil, colours},
		{"a negative start delay before the trace", Config{StartDelay: -1, Trace: wrongTrace}, nil, delay},
		{"a negative start delay before a tie-break outside its set", Config{StartDelay: -1, PushTieBreak: 255}, nil, delay},
		{"a tie-break outside its set before the trace", Config{PushTieBreak: 255, Trace: wrongTrace}, nil, tie},
		{"a push order outside its set before the tie-break", Config{PushOrder: 255, PushTieBreak: 255}, nil, order},
		{"an ask order outside its set before the retry peer", Config{AskOrder: 255, RetryPeer: 255}, nil, ask},
		{"a retry peer outside its set before the push order", Config{RetryPeer: 255, PushOrder: 255}, nil, retry},
		{"the trace before a LoneType with relations", Config{Trace: wrongTrace, LoneType: aggregates, Relations: true, RelationParams: params}, nil, trace},
		{"a LoneType on a mesh", Config{LoneType: aggregates}, &meshHost{}, lone},
		{"a LoneType with relations before TieHash", Config{LoneType: aggregates, Relations: true, RelationParams: params, PushTieBreak: TieHash}, nil, lone},
		{"TieHash without NodeIDs", Config{PushTieBreak: TieHash}, nil, hash},
		{"a number as the trace", Config{Trace: 42}, nil, trace},
		{"a trace of a named func type", Config{Trace: namedTrace(func(TraceEvent[string]) {})}, nil, trace},
	} {
		got := func() (r any) {
			defer func() { r = recover() }()
			NewNode[string](c.cfg, c.host, nil, nil)
			return nil
		}()
		if got != c.want {
			t.Errorf("%s: NewNode panicked with %#v, want %q", c.name, got, c.want)
		}
	}
}

// TestNewNodeWithErrors: NewNodeWith returns every fault NewNode would panic on, joined in NewNode's
// order, whose first is NewNode's panic value; a trace hook given both ways; and for a config it
// takes, a node whose trace is the options' hook.
func TestNewNodeWithErrors(t *testing.T) {
	const aggregates TypeID = 3
	params := RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2, DOutMax: 3}
	typed := NodeOptions[string]{Trace: func(TraceEvent[string]) {}}
	for _, c := range []struct {
		name string
		cfg  Config
		host Host
		opts NodeOptions[string]
		want []error
	}{
		{"zero", Config{}, nil, NodeOptions[string]{}, nil},
		{"a typed trace", Config{}, nil, typed, nil},
		{"the trace as Config.Trace", Config{Trace: func(TraceEvent[string]) {}}, nil, NodeOptions[string]{}, nil},
		{"the trace both ways", Config{Trace: func(TraceEvent[string]) {}}, nil, typed, []error{errTraceTwice}},
		{"a wrong Config.Trace beside a typed one", Config{Trace: func(TraceEvent[int]) {}}, nil, typed, []error{errTraceType, errTraceTwice}},
		{"a LoneType on a mesh", Config{LoneType: aggregates}, &meshHost{}, NodeOptions[string]{}, []error{errLoneType}},
		{"TieHash with NodeIDs", Config{PushTieBreak: TieHash}, hashHost{}, NodeOptions[string]{}, nil},
		{"all five", Config{Relations: true, RelationParams: RelationParams{M: 2}, StartDelay: -1,
			Trace: func(TraceEvent[int]) {}, LoneType: aggregates, PushTieBreak: TieHash}, nil, NodeOptions[string]{},
			[]error{errColours, errNegativeDelay, errTraceType, errLoneType, errTieHash}},
		{"the strategies outside their sets, between the delay and the trace", Config{StartDelay: -1, AskOrder: 255,
			RetryPeer: 255, PushOrder: 255, PushTieBreak: 255, Trace: func(TraceEvent[int]) {}}, nil, NodeOptions[string]{},
			[]error{errNegativeDelay, errAskOrder, errRetryPeer, errPushOrder, errPushTieBreak, errTraceType}},
		{"a LoneType with relations, and TieHash", Config{LoneType: aggregates, Relations: true,
			RelationParams: params, PushTieBreak: TieHash}, nil, typed, []error{errLoneType, errTieHash}},
	} {
		n, err := NewNodeWith[string](c.cfg, c.host, nil, nil, c.opts)
		var got []error
		if err != nil {
			j, ok := err.(interface{ Unwrap() []error })
			if !ok {
				t.Fatalf("%s: NewNodeWith = %v, not a joined error", c.name, err)
			}
			got = j.Unwrap()
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("%s: NewNodeWith = %v, want %v", c.name, got, c.want)
		}
		if (n == nil) != (err != nil) {
			t.Errorf("%s: NewNodeWith gave node %v with error %v", c.name, n != nil, err)
		}
		if err == nil && c.opts.Trace != nil && n.trace == nil {
			t.Errorf("%s: the node has no trace", c.name)
		}
		if c.opts.Trace != nil || err == nil {
			continue
		}
		panicked := func() (r any) {
			defer func() { r = recover() }()
			NewNode[string](c.cfg, c.host, nil, nil)
			return nil
		}()
		if panicked != got[0].Error() {
			t.Errorf("%s: NewNode panicked with %#v, NewNodeWith's first fault is %q", c.name, panicked, got[0])
		}
	}
}

// countingRegistry counts the calls of its Type, and runs no type.
type countingRegistry struct{ calls *int }

func (r countingRegistry) Type(TypeID) (ObjectType, bool) {
	*r.calls++
	return nil, false
}

// TestNewNodeFaultReadsNoRegistry: for a config with a fault, NewNode panics and NewNodeWith returns
// the fault before either asks the Registry which types it runs, as NewNode did before NewNodeWith;
// for a config without one, the node asks it of each type.
func TestNewNodeFaultReadsNoRegistry(t *testing.T) {
	calls := 0
	reg := countingRegistry{&calls}
	bad := Config{StartDelay: -1}
	func() {
		defer func() {
			if r := recover(); r != errNegativeDelay.Error() {
				t.Errorf("NewNode panicked with %#v, want %q", r, errNegativeDelay)
			}
		}()
		NewNode[string](bad, nil, nil, reg)
	}()
	if _, err := NewNodeWith[string](bad, nil, nil, reg, NodeOptions[string]{}); err == nil {
		t.Error("NewNodeWith took a negative StartDelay")
	}
	if calls != 0 {
		t.Errorf("a config with a fault: the Registry was asked %d times, want 0", calls)
	}
	NewNode[string](Config{}, nil, nil, reg)
	if calls != 256 {
		t.Errorf("a config without a fault: the Registry was asked %d times, want 256", calls)
	}
}

// TestWriterConfigValidate: Validate reports a Pick outside its set, and NewWriter panics with it,
// as its text; every Pick in the set, and the deprecated Rarest, it takes.
func TestWriterConfigValidate(t *testing.T) {
	clock := func() time.Time { return time.Unix(100, 0) }
	for _, c := range []struct {
		name string
		cfg  WriterConfig
		want []error
	}{
		{"zero", WriterConfig{}, nil},
		{"PickRarest", WriterConfig{Pick: PickRarest}, nil},
		{"the deprecated Rarest", WriterConfig{Rarest: true}, nil},
		{"a Pick outside its set", WriterConfig{Pick: 255}, []error{errPick}},
		{"the first Pick outside its set", WriterConfig{Pick: PickRarest + 1}, []error{errPick}},
		{"a Pick outside its set beside Rarest", WriterConfig{Rarest: true, Pick: 255}, []error{errPick}},
	} {
		var got []error
		if err := c.cfg.Validate(); err != nil {
			j, ok := err.(interface{ Unwrap() []error })
			if !ok {
				t.Fatalf("%s: Validate = %v, not a joined error", c.name, err)
			}
			got = j.Unwrap()
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("%s: Validate = %v, want %v", c.name, got, c.want)
		}
		panicked := func() (r any) {
			defer func() { r = recover() }()
			NewWriter(wideRoom(clock), clock, func(End, Report) {}, c.cfg)
			return nil
		}()
		var want any
		if len(c.want) > 0 {
			want = c.want[0].Error()
		}
		if panicked != want {
			t.Errorf("%s: NewWriter panicked with %#v, want %#v", c.name, panicked, want)
		}
	}
}
