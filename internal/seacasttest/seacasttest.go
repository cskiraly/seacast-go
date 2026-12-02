// Package seacasttest has what the tests of the driver and of the bindings share: a payload type
// that takes every chunk, a coded payload's decode, a node config for small networks, a group's
// chunks, and a record of what the nodes reported.
package seacasttest

import (
	"bytes"
	"fmt"
	"sync"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/wire"
)

// PayloadType is the payload with N chunks a group, complete at all of them, every chunk valid and
// every gate open.
type PayloadType struct{ N int }

func (t PayloadType) IndexCount(seacast.GroupID) int       { return t.N }
func (t PayloadType) Threshold(seacast.GroupID) int        { return t.N }
func (t PayloadType) Verify(seacast.Chunk) seacast.Verdict { return seacast.VerdictAccept }
func (t PayloadType) Authenticable(seacast.GroupID) bool   { return true }

// Decode is the decode of a payload Payload made, with n chunks and threshold k, from the chunks
// held. Each held chunk must be the one Payload made at its index, and at least k must be held:
// then the decode is done, and gives every chunk not held, as Payload made it, so that a rebuilt
// chunk is the published one, and Object(g) as the object. Otherwise it fails.
func Decode(g seacast.GroupID, n, k int, held []seacast.IndexedChunk) seacast.DecodeResult {
	key := g.Key()
	whole := Payload(key[1], n)
	have := map[uint32]bool{}
	for _, x := range held {
		if int(x.Index) >= n || x.Chunk.Index != x.Index || !bytes.Equal(x.Chunk.Data, whole[x.Index].Data) {
			return seacast.DecodeResult{Status: seacast.DecodeFailed}
		}
		have[x.Index] = true
	}
	if len(have) < k {
		return seacast.DecodeResult{Status: seacast.DecodeFailed}
	}
	res := seacast.DecodeResult{Status: seacast.DecodeDone, Payload: Object(g)}
	for _, c := range whole {
		if !have[c.Index] {
			res.Cells = append(res.Cells, seacast.IndexedChunk{Index: c.Index, Chunk: c})
		}
	}
	return res
}

// Object is the object Decode gives for group g.
func Object(g seacast.GroupID) string {
	key := g.Key()
	return fmt.Sprintf("payload %d", key[1])
}

// Registry runs one object type, the payload.
type Registry struct{ Payload PayloadType }

func (r Registry) Type(t seacast.TypeID) (seacast.ObjectType, bool) {
	return r.Payload, t == seacast.TypePayload
}

// NodeConfig is SEACAST with its own relations on a small network: seacast-lite.md §8.3's timers,
// and relation sizes that a line and a star of a few nodes can meet.
func NodeConfig() seacast.Config {
	return seacast.Config{
		Duty: seacast.DutyForward, RNode: 2, SourceR: 2, Relations: true,
		RelationParams: seacast.RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2, DOutMax: 3, Symmetric: true},
		ForkDigest:     [4]byte{1, 2, 3, 4}, AskOnOffer: true, Retry: true, HaveTTL: 1,
		Window: 200 * time.Millisecond, RetrySlack: 5 * time.Millisecond, Promise: 400 * time.Millisecond,
		ParkTTL: 30 * time.Second, Heartbeat: 700 * time.Millisecond,
	}
}

// Payload is group k's n chunks: a payload of key {0x5e, k}.
func Payload(k byte, n int) []seacast.Chunk {
	g := seacast.NewGroupID(seacast.TypePayload, [32]byte{0x5e, k}, 0)
	var cs []seacast.Chunk
	for i := range uint32(n) {
		cs = append(cs, seacast.Chunk{Group: g, Index: i, Context: make([]byte, wire.PayloadContextLen),
			Header: make([]byte, wire.DescriptorLen), Data: fmt.Appendf(nil, "group %d chunk %d", k, i)})
	}
	return cs
}

// Record is what a network's nodes reported: each node's completed groups and every fault. Its
// methods are safe for concurrent use.
type Record struct {
	mu     sync.Mutex
	done   map[int]map[seacast.GroupID]int
	faults []string
}

// Events is node i's driver.Config.Events.
func (r *Record) Events(i int) func(seacast.NodeEvent) {
	return func(e seacast.NodeEvent) {
		r.mu.Lock()
		defer r.mu.Unlock()
		switch {
		case e.Kind == seacast.EventGroup && e.Event == seacast.EvCompleted:
			if r.done == nil {
				r.done = map[int]map[seacast.GroupID]int{}
			}
			if r.done[i] == nil {
				r.done[i] = map[seacast.GroupID]int{}
			}
			r.done[i][e.Group]++
		case e.Kind == seacast.EventFault:
			r.faults = append(r.faults, fmt.Sprintf("node %d: %v", i, e.Fault))
		}
	}
}

// Completed is the times node i completed group g.
func (r *Record) Completed(i int, g seacast.GroupID) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.done[i][g]
}

// AllCompleted reports whether each of nodes 0 to n-1 completed g at least once.
func (r *Record) AllCompleted(n int, g seacast.GroupID) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range n {
		if r.done[i][g] == 0 {
			return false
		}
	}
	return true
}

// Faults is the faults reported so far.
func (r *Record) Faults() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.faults...)
}
