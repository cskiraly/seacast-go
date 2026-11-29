package driver_test

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/wire"
)

// payloadType is the payload with n chunks a group, complete at all of them, every chunk valid and
// every gate open.
type payloadType struct{ n int }

func (t payloadType) IndexCount(seacast.GroupID) int       { return t.n }
func (t payloadType) Threshold(seacast.GroupID) int        { return t.n }
func (t payloadType) Verify(seacast.Chunk) seacast.Verdict { return seacast.VerdictAccept }
func (t payloadType) Authenticable(seacast.GroupID) bool   { return true }

type registry struct{ t payloadType }

func (r registry) Type(t seacast.TypeID) (seacast.ObjectType, bool) {
	return r.t, t == seacast.TypePayload
}

// nodeConfig is SEACAST with its own relations on a small network: seacast-lite.md §8.3's timers,
// and relation sizes a line and a star of a few nodes can meet.
func nodeConfig() seacast.Config {
	return seacast.Config{
		Duty: seacast.DutyForward, RNode: 2, SourceR: 2, Relations: true,
		RelationParams: seacast.RelationParams{M: 1, FLo: 2, FHi: 3, DOut: 2, DOutFast: 2, DOutMax: 3, Symmetric: true},
		ForkDigest:     [4]byte{1, 2, 3, 4}, AskOnOffer: true, Retry: true, HaveTTL: 1,
		Window: 200 * time.Millisecond, RetrySlack: 5 * time.Millisecond, Promise: 400 * time.Millisecond,
		ParkTTL: 30 * time.Second, Heartbeat: 700 * time.Millisecond,
	}
}

// memSender is one direction of an in-memory link: each message goes through SEACAST's message
// encoding and the stream's frame (seacast-bindings.md §1, §2.2), and is handed to the peer's
// driver as a frame of its own, as the libp2p stream binding does.
type memSender struct {
	t    *testing.T
	from int
	to   *driver.Driver[int]
}

func (s memSender) Send(_ context.Context, msgs []wire.Message) error {
	var buf []byte
	for _, m := range msgs {
		var err error
		if buf, err = wire.AppendFrame(buf, m); err != nil {
			return err
		}
	}
	r := bufio.NewReader(bytes.NewReader(buf))
	for range msgs {
		k, body, err := wire.ReadFrame(r)
		if err != nil {
			return err
		}
		m, err := wire.DecodeBody(k, body)
		if err != nil {
			return err
		}
		if err := s.to.Receive(s.from, seacast.Frame{m}); err != nil {
			return err
		}
	}
	return nil
}

// net is n drivers and what their nodes reported: the groups each completed and its faults.
type net struct {
	t       *testing.T
	drivers []*driver.Driver[int]
	mu      sync.Mutex
	done    map[int]int // node -> groups completed
	faults  []string
}

func newNet(t *testing.T, n, chunks int, links [][2]int) *net {
	nt := &net{t: t, done: map[int]int{}}
	for i := range n {
		cfg := driver.Config{Node: nodeConfig(), Registry: registry{payloadType{chunks}},
			Events: func(e seacast.NodeEvent) {
				nt.mu.Lock()
				defer nt.mu.Unlock()
				switch {
				case e.Kind == seacast.EventGroup && e.Event == seacast.EvCompleted:
					nt.done[i]++
				case e.Kind == seacast.EventFault:
					nt.faults = append(nt.faults, fmt.Sprintf("node %d: %v", i, e.Fault))
				}
			}}
		nt.drivers = append(nt.drivers, driver.New[int](cfg))
	}
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	for _, d := range nt.drivers {
		wg.Go(func() { d.Run(ctx) })
	}
	t.Cleanup(func() { cancel(); wg.Wait() })
	for _, l := range links {
		a, b := l[0], l[1]
		if err := nt.drivers[a].LinkUp(b, memSender{t: t, from: a, to: nt.drivers[b]}); err != nil {
			t.Fatal(err)
		}
		if err := nt.drivers[b].LinkUp(a, memSender{t: t, from: b, to: nt.drivers[a]}); err != nil {
			t.Fatal(err)
		}
	}
	return nt
}

func payload(n int) []seacast.Chunk {
	g := seacast.NewGroupID(seacast.TypePayload, [32]byte{0x5e}, 0)
	var cs []seacast.Chunk
	for i := range uint32(n) {
		cs = append(cs, seacast.Chunk{Group: g, Index: i, Context: make([]byte, wire.PayloadContextLen),
			Header: make([]byte, wire.DescriptorLen), Data: []byte(fmt.Sprintf("chunk %d", i))})
	}
	return cs
}

// TestDriverDelivers publishes one group at one node of a line and of a star, and every node
// completes it once, with no fault.
func TestDriverDelivers(t *testing.T) {
	for _, c := range []struct {
		name   string
		n, src int
		links  [][2]int
	}{
		{"line", 4, 0, [][2]int{{0, 1}, {1, 2}, {2, 3}}},
		{"star from the centre", 5, 0, [][2]int{{0, 1}, {0, 2}, {0, 3}, {0, 4}}},
		{"star from a leaf", 5, 3, [][2]int{{0, 1}, {0, 2}, {0, 3}, {0, 4}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const chunks = 8
				nt := newNet(t, c.n, chunks, c.links)
				time.Sleep(time.Second) // the JOINs and the relations settle
				res, err := nt.drivers[c.src].Publish(seacast.PublishInput{Shards: payload(chunks)})
				if err != nil || res.Refused {
					t.Fatalf("publish: %+v, %v", res, err)
				}
				time.Sleep(10 * time.Second)
				synctest.Wait()
				nt.mu.Lock()
				defer nt.mu.Unlock()
				for i := range c.n {
					if nt.done[i] != 1 {
						t.Errorf("node %d completed %d groups, want 1", i, nt.done[i])
					}
				}
				if len(nt.faults) > 0 {
					t.Errorf("faults: %v", nt.faults)
				}
			})
		})
	}
}
