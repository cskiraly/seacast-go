package eip8529

import (
	"crypto/sha256"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/wire"
)

// fakeChecks is a client whose header root is the SHA-256 of the AggregateHeader, and whose checks
// pass unless a test sets them to fail.
type fakeChecks struct {
	mu     sync.Mutex
	idErr  error                                   // CheckID's answer
	checks []func(error)                           // the done of each VerifyHeader not answered yet
	ids    []AggregateID                           // the ids VerifyHeader was called with
	final  func(AggregateID, []byte, []byte) error // VerifyAggregate, nil to pass
}

func (f *fakeChecks) CheckID(AggregateID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.idErr
}

func (f *fakeChecks) HeaderRoot(message []byte) (Root, error) { return sha256.Sum256(message), nil }

func (f *fakeChecks) VerifyHeader(id AggregateID, _ []byte, done func(error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.checks = append(f.checks, done)
	f.ids = append(f.ids, id)
}

func (f *fakeChecks) VerifyAggregate(id AggregateID, signed, proof []byte) error {
	if f.final != nil {
		return f.final(id, signed, proof)
	}
	return nil
}

// testType is a type on a clock the test moves, at the start of slot 10, with fake checks.
func testType() (*Type, *fakeChecks, *time.Time) {
	genesis := time.Unix(1_700_000_000, 0)
	now := genesis.Add(10 * 12 * time.Second)
	f := &fakeChecks{}
	t := New(Config{Type: 7, Checks: f, Clock: Clock{Genesis: genesis, Slot: 12 * time.Second,
		Disparity: 500 * time.Millisecond, Now: func() time.Time { return now }}})
	return t, f, &now
}

// TestGroup: an AggregateID's checks in EIP-8529's order, each with its pass case.
func TestGroup(t *testing.T) {
	ty, f, now := testType()
	p, q := peer.ID("p"), peer.ID("q")
	id := AggregateID{Slot: 10, Aggregator: 3, HeaderRoot: Root{1}}
	g, err := ty.Group(p, id.Bytes())
	if err != nil || g != ty.groupOf(id) || !ty.Live(g) {
		t.Fatalf("an aggregate in its window: %q, %v, live %v", g, err, ty.Live(g))
	}
	if b, ok := ty.ObjectID(g); !ok || string(b) != string(id.Bytes()) {
		t.Errorf("ObjectID %x, %v", b, ok)
	}
	if s, ok := ty.SlotOf(g); !ok || s != 10 {
		t.Errorf("SlotOf %d, %v", s, ok)
	}

	// The window: a slot ahead past the disparity, and one whose window ended.
	for _, slot := range []uint64{11, 6} { // slot 6's window ended with slot 9, plus the disparity
		other := AggregateID{Slot: slot, Aggregator: 3, HeaderRoot: Root{2}}
		if _, err := ty.Group(q, other.Bytes()); !errors.Is(err, waggle.ErrIgnore) {
			t.Errorf("slot %d at the start of slot 10: %v, want IGNORE", slot, err)
		}
	}
	for _, slot := range []uint64{8, 11} { // slot 8's window ends with slot 10; slot 11 is within the disparity
		*now = ty.cfg.Clock.Genesis.Add(11*12*time.Second - 500*time.Millisecond)
		if _, err := ty.Group(q, AggregateID{Slot: slot, Aggregator: 4, HeaderRoot: Root{byte(slot)}}.Bytes()); err != nil {
			t.Errorf("slot %d at the start of slot 11 less the disparity: %v", slot, err)
		}
	}
	*now = ty.cfg.Clock.Genesis.Add(10 * 12 * time.Second)

	// The client's checks: neither records the id as the sender's.
	for _, e := range []error{waggle.ErrIgnore, wire.ErrViolation} {
		f.idErr = e
		if _, err := ty.Group(q, AggregateID{Slot: 10, Aggregator: 5, HeaderRoot: Root{3}}.Bytes()); !errors.Is(err, e) {
			t.Errorf("CheckID's %v: %v", e, err)
		}
	}
	f.idErr = nil

	// A second id of a slot and aggregator from one sender; not from another.
	if _, err := ty.Group(q, AggregateID{Slot: 10, Aggregator: 5, HeaderRoot: Root{4}}.Bytes()); err != nil {
		t.Errorf("q's first id of slot 10 and aggregator 5, after two that failed the client's checks: %v", err)
	}
	second := AggregateID{Slot: 10, Aggregator: 3, HeaderRoot: Root{5}}
	if _, err := ty.Group(p, second.Bytes()); !errors.Is(err, wire.ErrViolation) {
		t.Errorf("p's second id of slot 10 and aggregator 3: %v, want REJECT", err)
	}
	if _, err := ty.Group(p, id.Bytes()); err != nil {
		t.Errorf("p's first id again: %v", err)
	}
	g2, err := ty.Group(q, second.Bytes())
	if err != nil {
		t.Errorf("q's first id of slot 10 and aggregator 3, p's second: %v", err)
	}

	// Another aggregate's header holds the seat.
	ty.mu.Lock()
	ty.held[seat{10, 3}] = g
	ty.groups[g2].gone = true
	ty.mu.Unlock()
	if _, err := ty.Group(q, second.Bytes()); !errors.Is(err, waggle.ErrIgnore) {
		t.Errorf("an id whose seat another header holds: %v, want IGNORE", err)
	}
	if ty.Live(g2) || !ty.Live(g) {
		t.Errorf("live: the header's aggregate %v, the other %v", ty.Live(g), ty.Live(g2))
	}

	// The window's end: nothing is live, and the sweep drops the records, a sender's first ids too.
	*now = ty.cfg.Clock.Genesis.Add(13*12*time.Second + 500*time.Millisecond + time.Nanosecond)
	if ty.Live(g) {
		t.Error("an aggregate of slot 10 live after its window")
	}
	if _, err := ty.Group(p, AggregateID{Slot: 13, Aggregator: 3, HeaderRoot: Root{13}}.Bytes()); err != nil {
		t.Errorf("slot 13: %v", err)
	}
	ty.mu.Lock()
	defer ty.mu.Unlock()
	// Left: slot 11's aggregate and q's id of it, whose window ends with slot 13 plus the disparity,
	// and slot 13's and p's id of it.
	if len(ty.groups) != 2 || len(ty.held) != 0 || len(ty.first) != 2 || len(ty.first[p]) != 1 || len(ty.first[q]) != 1 {
		t.Errorf("after the sweep: %d groups, %d held, first %v", len(ty.groups), len(ty.held), ty.first)
	}
}

// TestParse: a message is well-formed with no pieces, or with a piece whose header, if any, has a
// SignedAggregateHeader's layout; anything else is malformed.
func TestParse(t *testing.T) {
	ty, _, _ := testType()
	id := AggregateID{Slot: 10}.Bytes()
	chunk := ProofChunk{Index: 3, Chunk: []byte("chunk")}
	for _, tc := range []struct {
		name   string
		id     []byte
		pieces []byte
		ok     bool
	}{
		{"an id alone", id, nil, true},
		{"a piece with no header", id, EncodePieces(Piece{Chunk: chunk}), true},
		{"a piece with a header", id, EncodePieces(Piece{Header: signedHeader(10, 0, Root{}, 8), Chunk: chunk}), true},
		{"an id of 47 bytes", id[:47], nil, false},
		{"pieces that aren't Snappy", id, []byte{0xff, 0xff, 0xff, 0xff, 0xff}, false},
		{"a piece whose header isn't one", id, EncodePieces(Piece{Header: []byte("header"), Chunk: chunk}), false},
	} {
		err := ty.Parse(tc.id, tc.pieces)
		if tc.ok && err != nil || !tc.ok && !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
}

// TestGroupRoot: two ids with one root and another slot or aggregator, of which one is made up,
// are two groups: the one that arrives first doesn't take the other's place.
func TestGroupRoot(t *testing.T) {
	ty, _, _ := testType()
	id := AggregateID{Slot: 10, Aggregator: 3, HeaderRoot: Root{1}}
	made := AggregateID{Slot: 9, Aggregator: 3, HeaderRoot: id.HeaderRoot}
	gm, err := ty.Group("q", made.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	g, err := ty.Group("p", id.Bytes())
	if err != nil || g == gm {
		t.Fatalf("the id after a made-up one with its root: %q, %v; the made-up one's group %q", g, err, gm)
	}
	for _, c := range []struct {
		g  seacast.GroupID
		id AggregateID
	}{{g, id}, {gm, made}} {
		if b, _ := ty.ObjectID(c.g); string(b) != string(c.id.Bytes()) {
			t.Errorf("group %x's id %x, want %x", c.g, b, c.id.Bytes())
		}
	}
}
