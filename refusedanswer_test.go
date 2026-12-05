package seacast

import (
	"maps"
	"regexp"
	"slices"
	"strconv"
	"testing"
	"time"
)

// The ask and answer paths at a full queue,
// on the custody rig of the striping source's refused pushes (striperefused_test.go).
// A full queue refuses an answer, which the writer owes and queues again once there is room; and an
// asker's own full queue refuses its ask, which opens no promise, while the ask's retry stays armed.

// pickyQueue refuses an entry when refuse says so, as a full queue does, and adds count's items of
// each entry it refused to refused.
type pickyQueue struct {
	Queue
	refuse  func(Entry) bool
	count   func(EntryItem) bool
	refused *int
}

func (q pickyQueue) Push(e Entry) PushResult {
	if q.refuse(e) {
		for _, it := range e.Items {
			if q.count(it) {
				*q.refused++
			}
		}
		return PushResult{}
	}
	return q.Queue.Push(e)
}

// isAnswer is an answer at its first queueing: a solicited chunk, not the writer's replay of one
// owed (queueOwed marks those MarkReplay).
func isAnswer(it EntryItem) bool {
	_, ok := it.Msg.(Chunk)
	return ok && it.Marks&MarkSolicited != 0 && it.Marks&MarkReplay == 0
}

func isAsk(it EntryItem) bool { return it.Ask != nil && !it.Ask.Ask.Stock }

func hasSolicited(e Entry) bool {
	return slices.ContainsFunc(e.Items, func(it EntryItem) bool {
		_, ok := it.Msg.(Chunk)
		return ok && it.Marks&MarkSolicited != 0
	})
}

func hasAsk(e Entry) bool { return slices.ContainsFunc(e.Items, isAsk) }

var (
	drainedAnswer = regexp.MustCompile(`(?:^|\s)g/(\d+):answer(?:\s|$)`)
	drainedAsk    = regexp.MustCompile(`(?:^|\s)ask:g/(\d+)(?:\s|$)`)
)

// drainedIndices is the indices re finds in lines, in order, with repeats.
func drainedIndices(re *regexp.Regexp, lines []string) []uint32 {
	var out []uint32
	for _, l := range lines {
		for _, m := range re.FindAllStringSubmatch(l, -1) {
			i, _ := strconv.Atoi(m[1])
			out = append(out, uint32(i)) // lint:ignore uintcast -- a chunk index below custCells.
		}
	}
	return out
}

// TestRefusedAnswersOwed: A publishes family 2's group at SOURCE_OFFERS = PUBLISH
// while every queue refuses, so once the queues take entries again B is offered all four chunks.
// B asks for the four while A's queue to B refuses every answer: each refused answer is owed
// (AnswerOwed counts each once, however often its replay is refused) and none is written. Once B's queue takes answers again, B is
// answered all four, each refused answer once.
func TestRefusedAnswersOwed(t *testing.T) {
	refuseAll, refuseAnswers := false, false
	refused := map[string]*int{}
	counts := map[Counter]int{}
	names, k := []string{"B", "C", "D", "E"}, 0
	r := custSiteRigWith(t, custRigOpts{
		cfg:    func(c *Config) { c.Stripe, c.SourceR, c.SourceOffersPublish = true, 1, true },
		writer: WriterConfig{Counted: func(c Counter) { counts[c]++ }},
		queue: func() Queue {
			p := names[k]
			k++
			refused[p] = new(int)
			return pickyQueue{NewQueue(64, nil), func(e Entry) bool {
				return refuseAll || p == "B" && refuseAnswers && hasSolicited(e)
			}, isAnswer, refused[p]}
		},
	})
	g := custGroup(2)
	var shards []Chunk
	for i := range uint32(custCells) {
		shards = append(shards, custCell(g, i))
	}
	refuseAll = true
	if res := r.n.Publish(r.now, PublishInput{Shards: shards}); res.PeersAdmitted != 0 || res.Refused {
		t.Fatalf("the publish: %+v, want no peer admitted and not refused", res)
	}
	refuseAll = false
	names2 := map[GroupID]string{g: "g"}
	var offered []uint32
	for _, l := range r.drain("B", names2) {
		offered = append(offered, namedIndices(l)...)
	}
	slices.Sort(offered)
	if !slices.Equal(slices.Compact(offered), []uint32{0, 1, 2, 3}) {
		t.Fatalf("B was offered %v after the publish, want all four", offered)
	}
	for _, p := range []string{"C", "D", "E"} {
		r.drain(p, names2)
	}

	refuseAnswers = true
	before, refusedBefore := maps.Clone(counts), *refused["B"]
	r.frame("B", Want{Group: g, Bits: bitsOf(0, 1, 2, 3)})
	onLines := r.drain("B", names2)
	r.advance(time.Second)
	onLines = append(onLines, r.drain("B", names2)...)
	refusedAnswers := *refused["B"] - refusedBefore
	owed := counts[nrAnswerOwed] - before[nrAnswerOwed]
	if got := drainedIndices(drainedAnswer, onLines); len(got) != 0 {
		t.Errorf("answers written while B's queue refused them: %v (%q)", got, onLines)
	}
	if owed < 1 || owed != refusedAnswers {
		t.Errorf("AnswerOwed %d for %d answers refused, want them equal and at least 1", owed, refusedAnswers)
	}

	refuseAnswers = false
	offLines := r.drain("B", names2)
	got := drainedIndices(drainedAnswer, offLines)
	slices.Sort(got)
	if !slices.Equal(got, []uint32{0, 1, 2, 3}) {
		t.Errorf("once B's queue took answers again, B was answered %v (%q), want each of the four once", got, offLines)
	}
	t.Logf("answers refused %d, AnswerOwed %d; written after %q", refusedAnswers, owed, offLines)
}

// TestRefusedAsksRetried: the rig's node asks. Its link B, joined ALL, offers family
// 2's group of four cells while the node's queue to B refuses every ask: the asks open no promise.
// The queue takes entries again at once. Within two Window + RetrySlack the node has asked B again
// for each chunk (retry_offer), and once B answers what it was asked, the node holds all four.
func TestRefusedAsksRetried(t *testing.T) {
	refuseAsks := false
	refused := map[string]*int{}
	names, k := []string{"B", "C", "D", "E"}, 0
	r := custSiteRigWith(t, custRigOpts{
		cfg: func(c *Config) {
			c.AskOnOffer, c.Retry, c.Window, c.RetrySlack, c.Promise = true, true, 200*time.Millisecond,
				50*time.Millisecond, time.Second
		},
		queue: func() Queue {
			p := names[k]
			k++
			refused[p] = new(int)
			return pickyQueue{NewQueue(64, nil), func(e Entry) bool { return p == "B" && refuseAsks && hasAsk(e) },
				isAsk, refused[p]}
		},
	})
	g := custGroup(2)
	names2 := map[GroupID]string{g: "g"}
	r.n.Known(r.now, g)
	refuseAsks = true
	r.frame("B", Have{Group: g, Bits: bitsOf(0, 1, 2, 3), Offer: true})
	onLines := r.drain("B", names2)
	refuseAsks = false
	if *refused["B"] == 0 {
		t.Fatalf("no ask refused at the offer (B sent %q)", onLines)
	}
	if got := drainedIndices(drainedAsk, onLines); len(got) != 0 {
		t.Fatalf("asks written while the queue refused them: %v", got)
	}
	for i := range uint32(custCells) {
		if r.n.outstanding("B", g, i) {
			t.Errorf("the refused ask of chunk %d is outstanding", i)
		}
	}
	retry := r.n.cfg.Window + r.n.cfg.RetrySlack
	var asked []uint32
	for range 2 {
		r.advance(retry)
		lines := r.drain("B", names2)
		idx := drainedIndices(drainedAsk, lines)
		asked = append(asked, idx...)
		for _, i := range idx {
			r.frame("B", custCell(g, i))
		}
	}
	slices.Sort(asked)
	if !slices.Equal(slices.Compact(asked), []uint32{0, 1, 2, 3}) {
		t.Errorf("within two Window + RetrySlack the node asked B again for %v, want all four", asked)
	}
	for i := range uint32(custCells) {
		if !r.n.mine.Held(g, i) {
			t.Errorf("the node does not hold chunk %d", i)
		}
	}
	t.Logf("asks refused %d at the offer; asked again %v", *refused["B"], asked)
}
