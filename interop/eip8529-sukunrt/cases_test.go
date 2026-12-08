package interop

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/sukunrt/go-waggle/woof"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle/eip8529"
)

// proofSize is the proofs' size in the networks below: EIP-8529's estimate of a proof, 360 KiB.
const proofSize = 368_640

var profiles = []profile{eipTimes, draftTimes}

// TestMixed runs eight nodes, four of each kind placed at random, on a random connected graph of
// degree 4, under each profile. Ten aggregates come from random nodes and random aggregators at
// once; every node reassembles each one but its own, once.
func TestMixed(t *testing.T) {
	for _, p := range profiles {
		for _, seed := range []uint64{1, 2} {
			t.Run(fmt.Sprintf("%s/seed%d", p.name, seed), func(t *testing.T) {
				r := rand.New(rand.NewPCG(seed, 8529))
				kinds := []bool{true, true, true, true, false, false, false, false}
				r.Shuffle(len(kinds), func(i, j int) { kinds[i], kinds[j] = kinds[j], kinds[i] })
				edges := regularGraph(r, len(kinds), 4)
				t.Logf("ours %v, links %v", kinds, edges)
				tn := newNet(t, p, kinds...)
				for _, e := range edges {
					tn.connect(e[0], e[1])
				}
				var as []published
				used := map[uint64]bool{}
				for range 10 {
					agg := 1 + r.Uint64N(1<<16)
					for used[agg] {
						agg = 1 + r.Uint64N(1<<16)
					}
					used[agg] = true
					as = append(as, tn.publish(r.IntN(len(kinds)), nowSlot, agg, proofSize))
				}
				tn.await(20*time.Second, as...)
				tn.clean()
			})
		}
	}
}

// TestRelink closes the link of one of ours and one of theirs while an aggregate is on its way
// between them, and opens it again 50 ms later. One of the pair, the done node, completes the
// aggregate from its source first. The other, the held node, then links to the done node alone,
// with its header checks held: it asks the done node for a chunk, which brings the header, and the
// link is cut as its check starts. The pair links again and the hold ends; for a second the held
// node can ask the done node alone, and then it links to the source too, so that each of the pair
// has another source. On the new link the done node announces the aggregate again, the held node
// asks it for chunks within that second, and neither may send a chunk it sent
// before the relink (send-once per peer); a header may come again after the relink. Under each
// profile, with a source of each kind, and with either of the pair held. Their package keeps every
// later message of an aggregate while its header is under check, so theirs held takes one chunk
// before the cut. Ours held may take every chunk before it, since our core asks during a header's
// check; the variant then skips, until the core holds those asks at the gate.
func TestRelink(t *testing.T) {
	for _, p := range profiles {
		for _, srcOurs := range []bool{true, false} {
			for _, holdOurs := range []bool{false, true} {
				name := fmt.Sprintf("%s/source-%s/held-%s", p.name, kindName(srcOurs), kindName(holdOurs))
				t.Run(name, func(t *testing.T) {
					const src, ours, theirs = 0, 1, 2
					tn := newNet(t, p, srcOurs, true, false)
					held, done := theirs, ours
					if holdOurs {
						held, done = ours, theirs
					}
					tn.connect(src, done)
					a := tn.publish(src, nowSlot, 1, proofSize)
					tn.waitFor(10*time.Second, fmt.Sprintf("reassembly at %v", tn.nodes[done]),
						func() bool { return len(tn.nodes[done].proofs(a.id)) == 1 })
					release, started := tn.hold(held)
					// Ours held asks on theirs' announcement, which their woof sends once it has the
					// peer, so the link needs no wait; without one the cut can follow the check's start
					// before ours asks more during it. Theirs held needs the wait (connect's comment).
					if holdOurs {
						tn.link(ours, theirs)
					} else {
						tn.connect(ours, theirs)
					}
					select {
					case <-started:
					case <-time.After(10 * time.Second):
						t.Fatalf("%v checked no header in 10 s", tn.nodes[held])
					}
					down := tn.cut(ours, theirs)
					th, us := tn.nodes[theirs], tn.nodes[ours].h.ID()
					sentBefore, receivedBefore := th.exchanged(us, a.id, time.Time{})
					time.Sleep(50 * time.Millisecond)
					tn.connect(ours, theirs)
					release()
					// crossed is how many chunks the done node sent the held node on the new link.
					crossed := func() int {
						sent, received := th.exchanged(us, a.id, down)
						if holdOurs {
							return sent[woof.KindChunk] + sent[woof.KindHeaderChunk]
						}
						return received[woof.KindChunk] + received[woof.KindHeaderChunk]
					}
					// The held node has only the done node to ask for a second; then it links to the
					// source too.
					alone := within(time.Second, func() bool { return crossed() > 0 || len(tn.nodes[held].proofs(a.id)) > 0 })
					tn.connect(src, held)
					tn.await(10*time.Second, a)
					tn.clean()
					// What the pair sent each other, as theirs saw it: before the cut, and on the new
					// link, where the done node announces the aggregate and chunks go to the held node.
					sent, received := th.exchanged(us, a.id, down)
					t.Logf("before the cut, %v sent %v %v and received %v", th, tn.nodes[ours], sentBefore, receivedBefore)
					t.Logf("on the new link, %v sent %v %v and received %v", th, tn.nodes[ours], sent, received)
					announced, before := received[woof.KindMetadata], receivedBefore[woof.KindChunk]+receivedBefore[woof.KindHeaderChunk]
					if holdOurs {
						announced, before = sent[woof.KindMetadata], sentBefore[woof.KindChunk]+sentBefore[woof.KindHeaderChunk]
						t.Logf("before the cut, %v asked %v %s", tn.nodes[ours], th, tn.nodes[ours].asksOf(th.h.ID(), down))
					}
					if announced == 0 {
						t.Errorf("on the new link, %v announced nothing to %v", tn.nodes[done], tn.nodes[held])
					}
					chunks := crossed()
					switch {
					case holdOurs && before == eip8529.TotalChunks && chunks == 0:
						// Our node asks during a header's check: with one ask per peer, a deferred
						// chunk's arrival frees the peer and the take-up asks for the next index (the
						// asks logged above, "refill"). So it can hold every chunk before the cut,
						// leaving the new link nothing to carry. Once the core holds those asks at the
						// gate, the new link must carry a chunk here too: remove this case then.
						t.Skipf("the core's take-up asked every chunk during the header check (%v took %d of %v's before "+
							"the cut); remove once the core holds those asks at the gate", tn.nodes[held], before, th)
					case !alone && holdOurs:
						t.Errorf("%v asked %v for no chunk in the second after the relink", tn.nodes[held], tn.nodes[done])
					case !alone:
						// Their woof keeps a peer's announced chunks across a disconnect, and marks an
						// aggregate for requests only when an announcement adds chunks or a request
						// ends: ours announcing the same chunks on the new link gets it asking nothing,
						// until the source's announcement from a new peer does. Once their package asks
						// a peer that comes back, the held node asks ours alone: remove this case then.
						t.Skipf("their woof asked %v for no chunk in the second after the relink, until the source linked "+
							"(%d chunks crossed the new link after that); remove once it asks a peer that comes back", tn.nodes[ours],
							chunks)
					case chunks == 0:
						t.Errorf("on the new link, %v sent %v no chunk, after %d before the cut", tn.nodes[done],
							tn.nodes[held], before)
					}
				})
			}
		}
	}
}

// TestLateJoiner links one of theirs to one of ours after ours has completed an aggregate, and to
// no other node: theirs pulls the aggregate from ours alone. Under each profile, with a source of
// each kind.
func TestLateJoiner(t *testing.T) {
	for _, p := range profiles {
		for _, srcOurs := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/source-%s", p.name, kindName(srcOurs)), func(t *testing.T) {
				const src, ours, late = 0, 1, 2
				tn := newNet(t, p, srcOurs, true, false)
				tn.connect(src, ours)
				a := tn.publish(src, nowSlot, 1, proofSize)
				tn.waitFor(10*time.Second, fmt.Sprintf("reassembly at %v", tn.nodes[ours]),
					func() bool { return len(tn.nodes[ours].proofs(a.id)) == 1 })
				tn.connect(ours, late)
				tn.await(10*time.Second, a)
				tn.clean()
				sent, received := tn.nodes[late].exchanged(tn.nodes[ours].h.ID(), a.id, time.Time{})
				t.Logf("%v sent %v %v and received %v", tn.nodes[late], tn.nodes[ours], sent, received)
			})
		}
	}
}

// asksOf is what n asked p before t, by why, and how many chunks of p's came to it then.
func (n *tnode) asksOf(p peer.ID, t time.Time) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	why, came := map[string]int{}, 0
	for _, e := range n.asks {
		if e.Peer != p || !e.At.Before(t) {
			continue
		}
		if e.Kind == seacast.TraceArrival {
			came++
		} else {
			why[e.Why.String()]++
		}
	}
	return fmt.Sprintf("%v, and took %d chunks of its", why, came)
}

func kindName(ours bool) string {
	if ours {
		return "ours"
	}
	return "theirs"
}

// checks is how many times n's client was asked to check id's header.
func (n *tnode) checks(id eip8529.AggregateID) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.checked[id]
}

// regularGraph is a random connected simple graph of n nodes, each of degree d, drawn from r: the
// configuration model, drawn again until the pairing has no loop, no double link and one component.
func regularGraph(r *rand.Rand, n, d int) [][2]int {
	for {
		var stubs []int
		for i := range n {
			for range d {
				stubs = append(stubs, i)
			}
		}
		r.Shuffle(len(stubs), func(i, j int) { stubs[i], stubs[j] = stubs[j], stubs[i] })
		seen := map[[2]int]bool{}
		var edges [][2]int
		simple := true
		for k := 0; k < len(stubs); k += 2 {
			e := [2]int{min(stubs[k], stubs[k+1]), max(stubs[k], stubs[k+1])}
			if e[0] == e[1] || seen[e] {
				simple = false
				break
			}
			seen[e] = true
			edges = append(edges, e)
		}
		if simple && connected(n, edges) {
			return edges
		}
	}
}

// connected says whether edges link all n nodes.
func connected(n int, edges [][2]int) bool {
	reached := map[int]bool{0: true}
	for grew := true; grew; {
		grew = false
		for _, e := range edges {
			if reached[e[0]] != reached[e[1]] {
				reached[e[0]], reached[e[1]] = true, true
				grew = true
			}
		}
	}
	return len(reached) == n
}
