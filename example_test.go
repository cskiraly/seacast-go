package seacast_test

import (
	"crypto/sha256"
	"fmt"
	"time"

	seacast "github.com/cskiraly/seacast-go"
)

// text is an object type: a text cut into textChunks chunks, all of which its decode needs. A real
// type checks each chunk in Verify, against a commitment its header carries; this one takes every
// chunk.
type text struct{}

const textChunks = 4

func (text) IndexCount(seacast.GroupID) int       { return textChunks }
func (text) Threshold(seacast.GroupID) int        { return textChunks }
func (text) Verify(seacast.Chunk) seacast.Verdict { return seacast.VerdictAccept }
func (text) Authenticable(seacast.GroupID) bool   { return true }

// Decode joins the chunks' data, in index order (seacast.Decoder). The node calls it on its own
// goroutine, and the work it returns runs on the host's DecodeWorker.
func (text) Decode(_ seacast.GroupID, held []seacast.IndexedChunk) func() seacast.DecodeResult {
	return func() seacast.DecodeResult {
		var s []byte
		for _, x := range held {
			s = append(s, x.Chunk.Data...)
		}
		return seacast.DecodeResult{Status: seacast.DecodeDone, Payload: string(s)}
	}
}

// DecodeAtK and DecodeLater have the node decode a group as soon as it completes
// (seacast.DecodePolicy).
func (text) DecodeAtK(seacast.GroupID) bool                    { return true }
func (text) DecodeLater(seacast.GroupID) (time.Duration, bool) { return 0, false }

// registry is the node's object types: text, as the payload.
type registry struct{}

func (registry) Type(t seacast.TypeID) (seacast.ObjectType, bool) {
	return text{}, t == seacast.TypePayload
}

// cut is s's chunks, in index order: textChunks pieces of s, of group key.
func cut(key byte, s string) []seacast.Chunk {
	g := seacast.NewGroupID(seacast.TypePayload, [32]byte{key}, 0)
	var cs []seacast.Chunk
	for i := range textChunks {
		lo, hi := i*len(s)/textChunks, (i+1)*len(s)/textChunks
		cs = append(cs, seacast.Chunk{Group: g, Index: uint32(i), Data: []byte(s[lo:hi])})
	}
	return cs
}

// peer is one node and its binding's state: the writer's reports and the decodes not yet given
// back to the node, and the node's end of its one link, with that end's queue.
type peer struct {
	name    string
	node    *seacast.Node[string]
	w       *seacast.Writer
	reports []report
	decodes []decode
	end     seacast.End
	queue   seacast.QueueRef
	other   *peer // the node at the link's other end
}

type report struct {
	end seacast.End
	r   seacast.Report
}

type decode struct {
	tok seacast.Token
	job seacast.DecodeJob
}

// host is a node's seacast.Host and its seacast.DecodeWorker. Its methods run on the node's
// goroutine and must not call the node, so a decode is kept for the loop to run.
type host struct{ p *peer }

// Event is a notification from the node. This host prints each object decoded.
func (h host) Event(e seacast.NodeEvent) {
	if e.Kind == seacast.EventDecoded {
		fmt.Printf("%s decoded %q\n", h.p.name, e.Payload)
	}
}

// ChunkID is c's id, the key of the node's seen cache.
func (host) ChunkID(c seacast.Chunk) string {
	sum := sha256.Sum256(c.Data)
	return fmt.Sprintf("%x/%d/%x", c.Group, c.Index, sum[:8])
}

// Decode keeps the node's decode job for the loop, which runs its work and hands the result back
// with the job's token. A binding would run the work on a goroutine of its own.
func (h host) Decode(tok seacast.Token, job seacast.DecodeJob) {
	h.p.decodes = append(h.p.decodes, decode{tok, job})
}

// size is the bytes an entry takes on the wire, which the writer's room counts: a binding gives its
// encoding's size. Here it is each chunk's data and 16 bytes for each item.
func size(_ seacast.End, e seacast.Entry) int {
	n := 0
	for _, it := range e.Items {
		if c, ok := it.Msg.(seacast.Chunk); ok {
			n += len(c.Data)
		}
		n += 16
	}
	return n
}

// step is one turn of p's binding. Each batch its writer has ready goes to the other node as one
// frame, and is reported written; the writer's reports go to the node, and so do the results of
// the decodes it asked for. It says whether it did anything.
func (p *peer) step(now time.Time) bool {
	did := false
	for {
		b, ok, err := p.w.Poll(p.queue)
		if err != nil {
			panic(err)
		}
		if !ok {
			break
		}
		did = true
		b, mode := p.w.Finalize(p.queue, b)
		if mode == seacast.SkipWrite {
			continue
		}
		if mode == seacast.WriteBytes {
			// A binding encodes the batch (package wire) and writes it to the peer. This node
			// never asks (Config.AskOnOffer, Config.Retry), so each item carries its message.
			var f seacast.Frame
			for _, it := range b.Entry.Items {
				f = append(f, it.Msg)
			}
			p.other.node.Frame(now, p.other.end, f)
		}
		p.w.Done(p.queue, b, seacast.WriteOK, now)
	}
	for len(p.reports) > 0 {
		r := p.reports[0]
		p.reports = p.reports[1:]
		p.node.Written(now, r.end, r.r)
		did = true
	}
	for len(p.decodes) > 0 {
		d := p.decodes[0]
		p.decodes = p.decodes[1:]
		p.node.Decoded(now, d.tok, d.job.Work())
		did = true
	}
	return did
}

// Example runs two nodes joined by one link, as a binding runs them, on one goroutine and on a
// clock of the example's own: node a publishes a text, and node b decodes it.
func Example() {
	now := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	cfg := seacast.Config{Duty: seacast.DutyForward, RNode: 2}

	a, b := &peer{name: "a"}, &peer{name: "b"}
	a.other, b.other = b, a
	for _, p := range []*peer{a, b} {
		post := func(end seacast.End, r seacast.Report) { p.reports = append(p.reports, report{end, r}) }
		p.w = seacast.NewWriter(seacast.NewByteRoom(1<<20, time.Second, clock, nil), clock, post,
			seacast.WriterConfig{})
		var err error
		if p.node, err = seacast.NewNodeWith(cfg, host{p}, p.w, registry{}, seacast.NodeOptions[string]{}); err != nil {
			panic(err)
		}
	}
	// The link comes up at each end, with a queue for what the node sends on it.
	for _, p := range []*peer{a, b} {
		p.end = p.node.LinkUp(now, p.other.name, seacast.ConnUnknown, nil).End()
		p.queue = p.node.AttachQueue(now, p.end, seacast.NewQueue(64, size))
	}

	res := a.node.Publish(now, seacast.PublishInput{Shards: cut(1, "hello from node a")})
	fmt.Println("published to", res.PeersAdmitted, "peer:", res.Outcome == seacast.PublishDone)

	// The binding's loop: it steps each node until neither has anything to do, then moves the clock
	// to the earliest timer of the nodes and their writers, and fires it.
	for end := now.Add(5 * time.Second); now.Before(end); {
		if a.step(now) || b.step(now) {
			continue
		}
		next := end
		for _, p := range []*peer{a, b} {
			if at, ok := p.node.Deadline(); ok && at.Before(next) {
				next = at
			}
			if at, ok := p.w.Deadline(); ok && at.Before(next) {
				next = at
			}
		}
		if next.After(now) {
			now = next
		}
		for _, p := range []*peer{a, b} {
			p.node.Tick(now)
			p.w.Tick(now)
		}
	}
	// Output:
	// published to 1 peer: true
	// b decoded "hello from node a"
}
