package waggle_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/sukunrt/go-waggle/pb"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/bindings/waggle"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
	"github.com/cskiraly/seacast-go/wire"
)

// The custody tests over Waggle:
// nodes that run the payload and a column type whose custody a table gives, each by its
// node id, the binding's default (SHA-256 of the peer id's bytes).

// custCells is a column group's cells, each a spec cell chunk.
const custCells = 4

// custody is the column type's custody table, by node id, filled once the hosts are made and read by
// every node's goroutine.
type custody struct {
	mu   sync.Mutex
	fams map[seacast.NodeID][]seacast.FamilyID
}

func (c *custody) set(id seacast.NodeID, fams []seacast.FamilyID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fams == nil {
		c.fams = map[seacast.NodeID][]seacast.FamilyID{}
	}
	c.fams[id] = fams
}

// colType is the column type of n families: custCells cells a group, complete at all of them, every
// chunk valid, every gate open; a group's family is its index, and a node's custody is the table's,
// whatever the count.
type colType struct {
	c *custody
	n int
}

func (colType) IndexCount(seacast.GroupID) int            { return custCells }
func (colType) Threshold(seacast.GroupID) int             { return custCells }
func (colType) Verify(seacast.Chunk) seacast.Verdict      { return seacast.VerdictAccept }
func (colType) Authenticable(seacast.GroupID) bool        { return true }
func (colType) Family(g seacast.GroupID) seacast.FamilyID { return seacast.FamilyID(g.Index()) }
func (t colType) FamilyCount() int                        { return t.n }
func (t colType) Custody(id seacast.NodeID, _ uint64) []seacast.FamilyID {
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	return slices.Clone(t.c.fams[id])
}

// colReg runs the payload and the column type.
type colReg struct{ col colType }

func (r colReg) Type(t seacast.TypeID) (seacast.ObjectType, bool) {
	switch t {
	case seacast.TypePayload:
		return seacasttest.PayloadType{N: chunks}, true
	case seacast.TypeColumn:
		return r.col, true
	}
	return nil, false
}

// colGroup is the column group of family fam, its custCells cells.
func colGroup(fam uint16) []seacast.Chunk {
	g := seacast.NewGroupID(seacast.TypeColumn, [32]byte{0xc0}, fam)
	var cs []seacast.Chunk
	for i := range uint32(custCells) {
		data := make([]byte, wire.BytesPerCell)
		data[0], data[1] = byte(fam), byte(i)
		cs = append(cs, seacast.Chunk{Group: g, Index: i, Data: data, Proof: make([]byte, wire.KZGProofLen)})
	}
	return cs
}

// TestDefaultNodeID: a peer's default node id is SHA-256 of its peer id's bytes.
func TestDefaultNodeID(t *testing.T) {
	p := peer.ID("a peer id")
	if got, want := waggle.DefaultNodeID(p), seacast.NodeID(sha256.Sum256([]byte(p))); got != want {
		t.Fatalf("DefaultNodeID %x, want %x", got, want)
	}
}

// TestCustodyJoinCrosses: node 1 custodies 8 of 128 families; node 0 reads its column JOIN as
// DERIVED with count 8, and its payload JOIN as ALL.
func TestCustodyJoinCrosses(t *testing.T) {
	c := &custody{}
	var mu sync.Mutex
	var joins []wire.Join
	nt := newNetWith(t, 2, func(i int, cfg *waggle.Config) {
		cfg.Types = []seacast.TypeID{seacast.TypePayload, seacast.TypeColumn}
		cfg.Driver.Registry = colReg{colType{c, 128}}
		if i == 1 {
			cfg.Driver.Node.CustodyCounts = map[seacast.TypeID]uint64{seacast.TypeColumn: 8}
		} else {
			cfg.Read = func(_ peer.ID, m wire.Message, _ *pb.ObjectPieces) {
				if j, ok := m.(wire.Join); ok {
					mu.Lock()
					joins = append(joins, j)
					mu.Unlock()
				}
			}
		}
	})
	c.set(waggle.DefaultNodeID(nt.hosts[1].ID()), []seacast.FamilyID{0, 1, 2, 3, 4, 5, 6, 7})
	nt.connect(0, 1)
	nt.settle(1, 1)
	mu.Lock()
	defer mu.Unlock()
	var col, pay bool
	for _, j := range joins {
		switch j.ObjectType {
		case seacast.TypeColumn:
			col = true
			if j.Interest != seacast.InterestDerived || j.CustodyCount != 8 {
				t.Errorf("column JOIN read %+v, want DERIVED with count 8", j)
			}
		case seacast.TypePayload:
			pay = true
			if j.Interest != seacast.InterestAll {
				t.Errorf("payload JOIN read %+v, want ALL", j)
			}
		}
	}
	if !col || !pay {
		t.Errorf("JOINs read %+v: want one of each type", joins)
	}
	// The node keeps the JOIN it read (JoinOf), and node 1's families with duty are its custody.
	err := nt.bs[0].Driver().Do(context.Background(), func(nd *seacast.Node[peer.ID], _ time.Time) {
		if j, ok := nd.JoinOf(nt.hosts[1].ID(), seacast.TypeColumn); !ok || j.Interest != seacast.InterestDerived || j.CustodyCount != 8 {
			t.Errorf("node 0 keeps node 1's column JOIN as %+v (%v), want DERIVED with count 8", j, ok)
		}
		if _, ok := nd.JoinOf(nt.hosts[0].ID(), seacast.TypeColumn); ok {
			t.Error("node 0 keeps a JOIN of its own")
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	err = nt.bs[1].Driver().Do(context.Background(), func(nd *seacast.Node[peer.ID], _ time.Time) {
		if got, want := nd.FamiliesWithDuty(seacast.TypeColumn), []seacast.FamilyID{0, 1, 2, 3, 4, 5, 6, 7}; !slices.Equal(got, want) {
			t.Errorf("node 1's column families with duty %v, want %v", got, want)
		}
		if got := nd.FamiliesWithDuty(seacast.TypePayload); !slices.Equal(got, []seacast.FamilyID{0}) {
			t.Errorf("node 1's payload families with duty %v, want [0]", got)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

// custTable is TestCustodyOverWaggle's custody, by node: node 0 joins ALL and publishes; every other
// custodies one or two of 4 families, so that family 0 has 3 custodians besides node 0, family 1 4,
// family 2 5 and family 3 4.
var custTable = [][]seacast.FamilyID{nil, {0, 2}, {0, 3}, {0}, {1, 3}, {1}, {1, 3}, {1}, {2, 3}, {2}, {2}, {2}}

func custodian(i int, fam seacast.FamilyID) bool { return i == 0 || slices.Contains(custTable[i], fam) }

// TestCustodyOverWaggle: 12 nodes, each linked to every other, run the payload and a column type of
// 4 families, with the heartbeat's gossip to every eligible link. Node 0 joins ALL; every other joins
// DERIVED and custodies custTable's families. Once
// the relations settle, each node keeps relations only in the families it custodies, and only with
// custodians of the family. Node 0 publishes one group per family: every custodian completes each
// group of its families once, no other node completes any, no node reads a chunk or an offer of a
// family outside its custody, and no fault or violation is told.
func TestCustodyOverWaggle(t *testing.T) {
	const n = 12
	c := &custody{}
	var mu sync.Mutex
	outside := map[int][]string{}
	inside := 0
	nt := newNetWith(t, n, func(i int, cfg *waggle.Config) {
		cfg.Types = []seacast.TypeID{seacast.TypePayload, seacast.TypeColumn}
		cfg.Driver.Registry = colReg{colType{c, 4}}
		// The heartbeat's gossip offers every eligible link (outside the relations) the chunks of the last
		// 3 heartbeats, so that the offers outside a node's custody would be read if interest let them go.
		nc := &cfg.Driver.Node
		nc.Gossip, nc.DLazy, nc.GossipFactor, nc.GossipWindows = true, n-1, 1, 3
		if i > 0 {
			cfg.Driver.Node.CustodyCounts = map[seacast.TypeID]uint64{seacast.TypeColumn: uint64(len(custTable[i]))}
		}
		cfg.Read = func(from peer.ID, m wire.Message, _ *pb.ObjectPieces) {
			var g seacast.GroupID
			switch m := m.(type) {
			case wire.Chunk:
				g = m.Group
			case wire.Have:
				if !m.Offer {
					return
				}
				g = m.Group
			default:
				return
			}
			if g.Type() != seacast.TypeColumn {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if fam := seacast.FamilyID(g.Index()); !custodian(i, fam) {
				outside[i] = append(outside[i], fmt.Sprintf("%T of family %d", m, fam))
			} else {
				inside++
			}
		}
	})
	for i := 1; i < n; i++ {
		c.set(waggle.DefaultNodeID(nt.hosts[i].ID()), custTable[i])
	}
	for a := range n {
		for b := a + 1; b < n; b++ {
			nt.connect(a, b)
		}
	}
	all := make([]int, n)
	for i := range all {
		all[i] = n - 1
	}
	nt.settle(all...)
	// The relations settle within a few heartbeats (700 ms): a family's custodians may first fill each
	// other's FHi, and a prune at FHi makes room for the one left out. The check runs until every
	// custodian has a relation in each family it custodies, for up to 15 s; every other rule is checked
	// each time.
	var miss []string
	for end := time.Now().Add(15 * time.Second); ; time.Sleep(700 * time.Millisecond) {
		miss = nil
		for i := range n {
			err := nt.bs[i].Driver().Do(context.Background(), func(nd *seacast.Node[peer.ID], _ time.Time) {
				for fam := range seacast.FamilyID(4) {
					out, in := nd.Relation(seacast.TypeColumn, fam, 0)
					peers := append(slices.Clone(out), in...)
					if !custodian(i, fam) {
						if len(peers) > 0 {
							t.Errorf("node %d: a relation in family %d, outside its custody: out %d, in %d", i, fam, len(out), len(in))
						}
						continue
					}
					if len(peers) == 0 {
						miss = append(miss, fmt.Sprintf("node %d family %d", i, fam))
					}
					for _, p := range peers {
						j := -1
						for k, h := range nt.hosts {
							if h.ID() == p {
								j = k
							}
						}
						if j < 0 || !custodian(j, fam) {
							t.Errorf("node %d: family %d's relation holds node %d, not a custodian", i, fam, j)
						}
					}
				}
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		if len(miss) == 0 || t.Failed() || time.Now().After(end) {
			break
		}
	}
	if len(miss) > 0 {
		t.Errorf("after 15 s, custodians with no relation in a family they custody: %v", miss)
	}
	var groups []seacast.GroupID
	for fam := range uint16(4) {
		shards := colGroup(fam)
		res, err := nt.bs[0].Driver().Publish(context.Background(), seacast.PublishInput{Shards: shards})
		if err != nil || res.Refused {
			t.Fatalf("publish family %d: %+v, %v", fam, res, err)
		}
		groups = append(groups, shards[0].Group)
	}
	done := func() bool {
		for i := 1; i < n; i++ {
			for fam, g := range groups {
				if custodian(i, seacast.FamilyID(fam)) && nt.rec.Completed(i, g) == 0 {
					return false
				}
			}
		}
		return true
	}
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end) && !done(); {
		time.Sleep(20 * time.Millisecond)
	}
	// A late copy, a second completion or a stray read would come in this: past 3 heartbeats (700 ms), the
	// gossip's windows, every chunk held was in a heartbeat's gossip.
	time.Sleep(2500 * time.Millisecond)
	for i := 1; i < n; i++ {
		for fam, g := range groups {
			want := 0
			if custodian(i, seacast.FamilyID(fam)) {
				want = 1
			}
			if k := nt.rec.Completed(i, g); k != want {
				t.Errorf("node %d completed family %d's group %d times, want %d", i, fam, k, want)
			}
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for i, ks := range outside {
		t.Errorf("node %d read %d column messages of families outside its custody: %v", i, len(ks), ks)
	}
	if inside == 0 {
		t.Error("no column chunk or offer read at all: the reads were not seen")
	}
	nt.noFaults()
}
