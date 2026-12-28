package orc

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"ella.to/sqlite"
)

type benchPayload struct {
	ID    int64             `json:"id"`
	Name  string            `json:"name"`
	Tags  []string          `json:"tags"`
	Attrs map[string]string `json:"attrs"`
}

func newBenchPayload() benchPayload {
	return benchPayload{
		ID:    42,
		Name:  "order-42",
		Tags:  []string{"a", "b", "c"},
		Attrs: map[string]string{"region": "us-east", "tier": "gold"},
	}
}

func benchEcho(_ *Context, in benchPayload) (benchPayload, error) { return in, nil }

func benchSteps(c *Context, n int) (int, error) {
	sum := 0
	for i := range n {
		v, err := RunAsStep(c, func(context.Context) (int, error) { return i, nil }, WithStepName("add"))
		if err != nil {
			return 0, err
		}
		sum += v
	}
	return sum, nil
}

// newBenchContext returns a launched, file-backed Context using the default
// poll intervals.
func newBenchContext(b *testing.B, setup func(*Context)) *Context {
	b.Helper()
	c, err := NewContext(context.Background(), Config{
		AppName:      "orcbench",
		DatabasePath: filepath.Join(b.TempDir(), "bench.db"),
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { Shutdown(c, 5*time.Second) })
	RegisterWorkflow[benchPayload, benchPayload](c, benchEcho)
	RegisterWorkflow[int, int](c, benchSteps)
	if setup != nil {
		setup(c)
	}
	if err := Launch(c); err != nil {
		b.Fatal(err)
	}
	return c
}

func BenchmarkWorkflow(b *testing.B) {
	c := newBenchContext(b, nil)
	in := newBenchPayload()
	b.ReportAllocs()
	for b.Loop() {
		h, err := RunWorkflow[benchPayload, benchPayload](c, benchEcho, in)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := h.GetResult(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkWorkflowParallel(b *testing.B) {
	c := newBenchContext(b, nil)
	in := newBenchPayload()
	b.ReportAllocs()
	b.SetParallelism(8)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			h, err := RunWorkflow[benchPayload, benchPayload](c, benchEcho, in)
			if err != nil {
				b.Error(err)
				return
			}
			if _, err := h.GetResult(); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkWorkflow100Steps(b *testing.B) {
	c := newBenchContext(b, nil)
	b.ReportAllocs()
	for b.Loop() {
		h, err := RunWorkflow[int, int](c, benchSteps, 100)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := h.GetResult(); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkReplay100Steps re-runs a workflow whose steps are all recorded.
func BenchmarkReplay100Steps(b *testing.B) {
	c := newBenchContext(b, nil)
	h, err := RunWorkflow[int, int](c, benchSteps, 100)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := h.GetResult(); err != nil {
		b.Fatal(err)
	}
	st, err := h.GetStatus()
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		rh, err := runRegisteredWorkflowFromDB(c, st)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := rh.GetResult(); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkQueueRoundTrip measures enqueue -> dispatch -> result for one item.
func BenchmarkQueueRoundTrip(b *testing.B) {
	c := newBenchContext(b, func(c *Context) { NewWorkflowQueue(c, "q") })
	in := newBenchPayload()
	b.ReportAllocs()
	for b.Loop() {
		h, err := RunWorkflow[benchPayload, benchPayload](c, benchEcho, in, WithQueue("q"))
		if err != nil {
			b.Fatal(err)
		}
		if _, err := h.GetResult(); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkQueueDrain measures the time to enqueue and finish a 500-item burst.
func BenchmarkQueueDrain(b *testing.B) {
	for _, bc := range []struct {
		name string
		opts []QueueOption
	}{
		{"unbounded", nil},
		{"workers=4", []QueueOption{WithWorkerConcurrency(4)}},
	} {
		b.Run(bc.name, func(b *testing.B) {
			const n = 500
			c := newBenchContext(b, func(c *Context) { NewWorkflowQueue(c, "q", bc.opts...) })
			in := newBenchPayload()
			for b.Loop() {
				hs := make([]WorkflowHandle[benchPayload], n)
				for i := range hs {
					h, err := RunWorkflow[benchPayload, benchPayload](c, benchEcho, in, WithQueue("q"))
					if err != nil {
						b.Fatal(err)
					}
					hs[i] = h
				}
				for _, h := range hs {
					if _, err := h.GetResult(); err != nil {
						b.Fatal(err)
					}
				}
			}
			b.ReportMetric(float64(n*b.N)/b.Elapsed().Seconds(), "wf/s")
		})
	}
}

// seedQueue bulk-inserts n rows with the given status onto queue "seeded".
func seedQueue(b *testing.B, c *Context, n int, status WorkflowStatusType) {
	b.Helper()
	db := c.systemDB.(*sqliteSystemDB).db
	conn, err := db.Conn(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer conn.Done()
	if err := conn.ExecScript(fmt.Sprintf(`
		WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM s WHERE i < %d)
		INSERT INTO workflow_status (workflow_uuid, status, name, queue_name, created_at, updated_at, input)
		SELECT 'seed-' || i, '%s', 'x', 'seeded', i, i, '{"v":1}' FROM s;`, n, status)); err != nil {
		b.Fatal(err)
	}
}

// BenchmarkDequeueIdle is one poll of an empty queue with 50k finished rows.
func BenchmarkDequeueIdle(b *testing.B) {
	c := newBenchContext(b, nil)
	seedQueue(b, c, 50_000, WorkflowStatusSuccess)
	for b.Loop() {
		if _, err := c.systemDB.dequeueWorkflows(c.ctx, dequeueInput{QueueName: "seeded", Limit: 10, ExecutorID: "e"}); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkDequeueBacklog claims 10 rows from a 50k-row backlog.
func BenchmarkDequeueBacklog(b *testing.B) {
	c := newBenchContext(b, nil)
	seedQueue(b, c, 50_000, WorkflowStatusEnqueued)
	for i := 1; b.Loop(); i++ {
		if _, err := c.systemDB.dequeueWorkflows(c.ctx, dequeueInput{QueueName: "seeded", Limit: 10, ExecutorID: "e"}); err != nil {
			b.Fatal(err)
		}
		if i%1000 == 0 { // refill so the backlog stays between 40k and 50k
			b.StopTimer()
			if err := sqlite.RunScript(c.ctx, c.systemDB.(*sqliteSystemDB).db,
				`UPDATE workflow_status SET status = 'ENQUEUED' WHERE status = 'PENDING';`); err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
		}
	}
}

func BenchmarkSerializerEncode(b *testing.B) {
	in := newBenchPayload()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := (jsonSerializer{}).Encode(in); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSerializerDecode(b *testing.B) {
	s := MustEncode(jsonSerializer{}, newBenchPayload())
	b.ReportAllocs()
	for b.Loop() {
		var out benchPayload
		if _, err := (jsonSerializer{}).Decode(s, &out); err != nil {
			b.Fatal(err)
		}
	}
}
