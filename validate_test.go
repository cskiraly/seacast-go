package seacast

import (
	"slices"
	"testing"
	"time"
)

// namedTrace is a trace function of a named type, which NewNode's type assertion refuses.
type namedTrace func(TraceEvent[string])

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
