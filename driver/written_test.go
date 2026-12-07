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

// countingSender is a memSender that counts, per index, the chunks it was handed to send.
type countingSender struct {
	memSender
	mu   *sync.Mutex
	sent map[uint32]int
}

func (s countingSender) Send(ctx context.Context, msgs []wire.Message) error {
	s.mu.Lock()
	for _, m := range msgs {
		if c, ok := m.(wire.Chunk); ok {
			s.sent[c.Index]++
		}
	}
	s.mu.Unlock()
	return s.memSender.Send(ctx, msgs)
}

// TestOnWritten: a source publishes to two peers, its sender to peer 1 leaving every chunk
// unwritten (skippingSender) and its sender to peer 2 counting the chunks it sends. OnWritten tells
// of the chunks to peer 2 alone, each as often as the sender sent it, with the length of its
// encoding less the kind byte and its item's marks (a publish's push: MarkPush, not MarkRepair); a
// batch whose chunks were all skipped is not told.
func TestOnWritten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const chunks = 8
		shards := seacasttest.Payload(0, chunks)
		bytes := map[uint32]int{}
		for _, c := range shards {
			enc, err := wire.Encode(c)
			if err != nil {
				t.Fatal(err)
			}
			bytes[c.Index] = len(enc) - 1
		}
		rec := &seacasttest.Record{}
		var ds []*driver.Driver[int]
		for i := range 3 {
			ds = append(ds, driver.New[int](driver.Config{Node: seacasttest.NodeConfig(),
				Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}}, Events: rec.Events(i)}))
		}
		var mu sync.Mutex
		told := map[int]map[uint32]int{}
		var bad []string
		ds[0].OnWritten(func(to int, cs []driver.WrittenChunk) {
			mu.Lock()
			defer mu.Unlock()
			if len(cs) == 0 {
				bad = append(bad, "an empty report")
			}
			if told[to] == nil {
				told[to] = map[uint32]int{}
			}
			for _, c := range cs {
				told[to][c.Index]++
				if c.Group != shards[0].Group || c.Bytes != bytes[c.Index] || c.Marks&seacast.MarkPush == 0 ||
					c.Marks&seacast.MarkRepair != 0 {
					t.Errorf("chunk %d reported with group %v, %d bytes, marks %d; want %v, %d, a push not of a rebuilt chunk",
						c.Index, c.Group, c.Bytes, c.Marks, shards[0].Group, bytes[c.Index])
				}
			}
		})
		sent := countingSender{memSender{from: 0, to: ds[2]}, &mu, map[uint32]int{}}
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
		up(0, 2, sent)
		up(2, 0, memSender{from: 2, to: ds[0]})
		time.Sleep(time.Second) // the JOINs and the relations settle
		res, err := ds[0].Publish(context.Background(), seacast.PublishInput{Shards: shards})
		if err != nil || res.Refused {
			t.Fatalf("publish: %+v, %v", res, err)
		}
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if k := rec.Completed(2, shards[0].Group); k != 1 {
			t.Fatalf("peer 2 completed the group %d times, want 1", k)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(bad) > 0 {
			t.Errorf("bad reports: %v", bad)
		}
		if got := told[1]; len(got) != 0 {
			t.Errorf("chunks told to peer 1, whose sender skipped every chunk: %v", got)
		}
		if len(sent.sent) == 0 {
			t.Fatal("the sender to peer 2 sent no chunk")
		}
		for i, n := range sent.sent {
			if told[2][i] != n {
				t.Errorf("chunk %d: sent to peer 2 %d times, told %d", i, n, told[2][i])
			}
		}
		for i, n := range told[2] {
			if sent.sent[i] != n {
				t.Errorf("chunk %d: told %d times, sent to peer 2 %d", i, n, sent.sent[i])
			}
		}
	})
}

// sizingSender is a memSender that gives each chunk it sends the size 1000 plus its index, and every
// other message no size (driver.SizingSender).
type sizingSender struct{ memSender }

func (s sizingSender) SendSized(ctx context.Context, msgs []wire.Message) ([]int, []int, error) {
	sizes := make([]int, len(msgs))
	for k, m := range msgs {
		if c, ok := m.(wire.Chunk); ok {
			sizes[k] = 1000 + int(c.Index)
		}
	}
	return nil, sizes, s.memSender.Send(ctx, msgs)
}

func (s sizingSender) SendSkipping(ctx context.Context, msgs []wire.Message) ([]int, error) {
	skipped, _, err := s.SendSized(ctx, msgs)
	return skipped, err
}

// TestOnWrittenSizes: a source publishes to a peer through a SizingSender. OnWritten tells of the
// chunks it sent, each with the sender's size for it rather than its encoding's.
func TestOnWrittenSizes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const chunks = 8
		shards := seacasttest.Payload(0, chunks)
		rec := &seacasttest.Record{}
		var ds []*driver.Driver[int]
		for i := range 2 {
			ds = append(ds, driver.New[int](driver.Config{Node: seacasttest.NodeConfig(),
				Registry: seacasttest.Registry{Payload: seacasttest.PayloadType{N: chunks}}, Events: rec.Events(i)}))
		}
		var mu sync.Mutex
		told := 0
		ds[0].OnWritten(func(_ int, cs []driver.WrittenChunk) {
			mu.Lock()
			defer mu.Unlock()
			for _, c := range cs {
				told++
				if c.Bytes != 1000+int(c.Index) {
					t.Errorf("chunk %d reported with %d bytes, want the sender's %d", c.Index, c.Bytes, 1000+int(c.Index))
				}
			}
		})
		ctx, cancel := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		for _, d := range ds {
			wg.Go(func() { d.Run(ctx) })
		}
		defer func() { cancel(); wg.Wait() }()
		if err := ds[0].LinkUp(context.Background(), 1, sizingSender{memSender{from: 0, to: ds[1]}}); err != nil {
			t.Fatal(err)
		}
		if err := ds[1].LinkUp(context.Background(), 0, memSender{from: 1, to: ds[0]}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second) // the JOINs and the relations settle
		res, err := ds[0].Publish(context.Background(), seacast.PublishInput{Shards: shards})
		if err != nil || res.Refused {
			t.Fatalf("publish: %+v, %v", res, err)
		}
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if k := rec.Completed(1, shards[0].Group); k != 1 {
			t.Fatalf("the peer completed the group %d times, want 1", k)
		}
		mu.Lock()
		defer mu.Unlock()
		if told == 0 {
			t.Error("no chunk told")
		}
	})
}
