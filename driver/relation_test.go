package driver_test

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	seacast "github.com/cskiraly/seacast-go"
)

// TestRelationReadsBothSides links five nodes in full and lets the relations settle. Each node's
// Node.Relation names peers it is linked to, sorted, at most DOutMax of them on each side, and the
// two sides agree: q is among p's push_out exactly when p is among q's push_in. Every node pushes
// someone.
func TestRelationReadsBothSides(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const n = 5
		ds, _ := newNet(t, n, 8, mesh(n))
		time.Sleep(5 * time.Second) // the JOINs and a few heartbeats' upkeep
		synctest.Wait()
		out := make([][]int, n)
		in := make([][]int, n)
		for i, d := range ds {
			err := d.Do(context.Background(), func(nd *seacast.Node[int], _ time.Time) {
				out[i], in[i] = nd.Relation(seacast.TypePayload, 0, 0)
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		for p := range n {
			if len(out[p]) == 0 {
				t.Errorf("node %d pushes no one", p)
			}
			for _, side := range [][]int{out[p], in[p]} {
				if !slices.IsSorted(side) || len(side) > 3 || slices.Contains(side, p) {
					t.Errorf("node %d: relation side %v not sorted, over DOutMax 3, or naming itself", p, side)
				}
			}
			for q := range n {
				if slices.Contains(out[p], q) != slices.Contains(in[q], p) {
					t.Errorf("node %d's push_out %v and node %d's push_in %v disagree", p, out[p], q, in[q])
				}
			}
		}
	})
}
