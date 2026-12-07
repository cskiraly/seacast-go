package driver_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/internal/seacasttest"
	"github.com/cskiraly/seacast-go/wire"
)

// skippingSender is a memSender whose peer's object type refuses every chunk: it writes the other
// messages and says which chunks it left unwritten (driver.SkippingSender).
type skippingSender struct{ memSender }

func (s skippingSender) SendSkipping(ctx context.Context, msgs []wire.Message) ([]int, error) {
	var kept []wire.Message
	var skipped []int
	for k, m := range msgs {
		if _, ok := m.(wire.Chunk); ok {
			skipped = append(skipped, k)
			continue
		}
		kept = append(kept, m)
	}
	return skipped, s.memSender.Send(ctx, kept)
}

func (s skippingSender) Send(ctx context.Context, msgs []wire.Message) error {
	_, err := s.SendSkipping(ctx, msgs)
	return err
}

// TestSkippedChunksFreeRoom: a source whose room holds two chunks, with a room timeout of an hour,
// publishes to two peers, and its sender to peer 1 leaves every chunk unwritten. Those chunks'
// room goes back at once, so peer 2 completes the group within seconds; peer 1 never gets a chunk,
// and no node reports a fault.
func TestSkippedChunksFreeRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const chunks = 8
		shards := seacasttest.Payload(0, chunks)
		one := driver.EstimateSize(seacast.End{}, seacast.Entry{Items: []seacast.EntryItem{{Msg: shards[0]}}})
		rec := &seacasttest.Record{}
		var ds []*driver.Driver[int]
		for i := range 3 {
			ds = append(ds, driver.New[int](driver.Config{Node: seacasttest.NodeConfig(),
				Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}}, Events: rec.Events(i),
				RoomBytes: 2 * one, RoomTimeout: time.Hour}))
		}
		ctx, cancel := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		for _, d := range ds {
			wg.Go(func() { d.Run(ctx) })
		}
		defer func() { cancel(); wg.Wait() }()
		up := func(a, b int, s driver.Sender) {
			if err := ds[a].LinkUp(context.Background(), b, s); err != nil {
				t.Fatal(err)
			}
		}
		up(0, 1, skippingSender{memSender{from: 0, to: ds[1]}})
		up(1, 0, memSender{from: 1, to: ds[0]})
		up(0, 2, memSender{from: 0, to: ds[2]})
		up(2, 0, memSender{from: 2, to: ds[0]})
		time.Sleep(time.Second) // the JOINs and the relations settle
		res, err := ds[0].Publish(context.Background(), seacast.PublishInput{Shards: shards})
		if err != nil || res.Refused {
			t.Fatalf("publish: %+v, %v", res, err)
		}
		time.Sleep(10 * time.Second)
		synctest.Wait()
		g := shards[0].Group
		if k := rec.Completed(2, g); k != 1 {
			t.Errorf("peer 2 completed the group %d times, want 1", k)
		}
		if k := rec.Completed(1, g); k != 0 {
			t.Errorf("peer 1 completed the group %d times with every chunk to it skipped", k)
		}
		if f := rec.Faults(); len(f) > 0 {
			t.Errorf("faults: %v", f)
		}
	})
}
