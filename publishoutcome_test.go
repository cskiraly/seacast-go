package seacast

import "testing"

// TestPublishRefusedRegistersNothing: with a live window, a publication the node refuses leaves no
// trace of its first chunk's group in the window's registry, while one it takes registers its group
// as before. The group's type can't place it, so only the registry keeps its slot.
func TestPublishRefusedRegistersNothing(t *testing.T) {
	g := rigGroup(1)
	r := newNodeRig(t, Config{Duty: DutyForward, RNode: 2, LiveWindow: 2}, func() Queue { return NewQueue(64, nil) }, "B")
	r.n.AdvanceSlot(r.now, 10)
	if res := r.n.Publish(r.now, PublishInput{Shards: []Chunk{rigChunk(g, 1)}}); !res.Refused {
		t.Fatalf("an input of index 1 alone was not refused: %+v", res)
	}
	if s, ok := r.n.regSlot[g]; ok {
		t.Fatalf("a refused publication registered its group at slot %d", s)
	}
	if res := r.n.Publish(r.now, PublishInput{Shards: []Chunk{rigChunk(g, 0)}}); res.Refused {
		t.Fatalf("the publication of chunk 0 was refused: %+v", res)
	}
	if s, ok := r.n.regSlot[g]; !ok || s != 10 {
		t.Fatalf("a publication taken up: registry slot %d, %v; want 10, true", s, ok)
	}
}

// pushCounted is a queue that counts the pushes offered to it, taken or refused.
type pushCounted struct {
	Queue
	pushes *int
}

func (q pushCounted) Push(e Entry) PushResult {
	*q.pushes++
	return q.Queue.Push(e)
}

// TestPublishOutcomes: each way a publish ends gives its outcome, beside the counts it gave before,
// with and without a scheduler, and where a connected peer's queue refuses every push. A publish
// to a peer offers its queue pushes, refused or not, and a scheduled one goes through its
// scheduler.
func TestPublishOutcomes(t *testing.T) {
	g := rigGroup(1)
	for _, c := range []struct {
		name      string
		peers     []string
		expire    bool
		shards    []Chunk
		want      PublishOutcome
		admitted  int
		refused   bool
		scheduler bool
		full      bool // the peers' queues have no place
	}{
		{"empty", []string{"B"}, false, nil, PublishEmpty, 0, false, false, false},
		{"out of order", []string{"B"}, false, []Chunk{rigChunk(g, 1), rigChunk(g, 0)}, PublishRefused, 0, true, false, false},
		{"expired", []string{"B"}, true, []Chunk{rigChunk(g, 0)}, PublishExpired, 0, false, false, false},
		{"to a peer", []string{"B"}, false, []Chunk{rigChunk(g, 0), rigChunk(g, 1)}, PublishDone, 1, false, false, false},
		{"to no peer", nil, false, []Chunk{rigChunk(g, 0), rigChunk(g, 1)}, PublishNoPeer, 0, false, false, false},
		{"to a peer, scheduled", []string{"B"}, false, []Chunk{rigChunk(g, 0), rigChunk(g, 1)}, PublishDone, 1, false, true, false},
		{"to a peer whose queue refuses", []string{"B"}, false, []Chunk{rigChunk(g, 0), rigChunk(g, 1)}, PublishNoPeer, 0, false, false, true},
		{"to a peer whose queue refuses, scheduled", []string{"B"}, false, []Chunk{rigChunk(g, 0), rigChunk(g, 1)}, PublishNoPeer, 0, false, true, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			places := 64
			if c.full {
				places = 0
			}
			pushes := 0
			r := newNodeRig(t, Config{Duty: DutyForward, RNode: 2}, func() Queue {
				return pushCounted{Queue: NewQueue(places, nil), pushes: &pushes}
			}, c.peers...)
			if c.expire {
				r.n.Expire(r.now, g)
			}
			in := PublishInput{Shards: c.shards}
			sched := &listScheduler{}
			if c.scheduler {
				in.Scheduler = sched
			}
			res := r.n.Publish(r.now, in)
			if res.Outcome != c.want || res.PeersAdmitted != c.admitted || res.Refused != c.refused {
				t.Fatalf("got %+v, want outcome %d, %d admitted, refused %v", res, c.want, c.admitted, c.refused)
			}
			toPeer := len(c.peers) > 0 && (c.want == PublishDone || c.want == PublishNoPeer)
			if (pushes > 0) != toPeer {
				t.Errorf("%d pushes offered to the peers' queues, want some: %v", pushes, toPeer)
			}
			if (len(sched.entries) > 0) != (c.scheduler && toPeer) {
				t.Errorf("%d entries through the scheduler, want some: %v", len(sched.entries), c.scheduler && toPeer)
			}
			if held := r.n.mine.Held(g, 0); held != (c.want == PublishDone || c.want == PublishNoPeer) {
				t.Errorf("chunk 0 held %v after outcome %d", held, res.Outcome)
			}
		})
	}
}
