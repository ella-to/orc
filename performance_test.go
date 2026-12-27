package orc

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"ella.to/sqlite"
)

func ptr[T any](v T) *T { return &v }

// Freed worker slots and leftover backlog must be dispatched right away, not
// one batch per QueuePollInterval.
func TestQueue_DrainsWithoutPolling(t *testing.T) {
	for _, opts := range [][]QueueOption{
		nil,
		{WithWorkerConcurrency(2)},
		{WithGlobalConcurrency(2)},
	} {
		c := newTestContext(t, func(cfg *Config) { cfg.QueuePollInterval = time.Hour })
		var running, peak atomic.Int32
		wf := func(_ *Context, in int) (int, error) {
			n := running.Add(1)
			defer running.Add(-1)
			for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
			}
			return in, nil
		}
		RegisterWorkflow[int, int](c, wf)
		NewWorkflowQueue(c, "q", opts...)
		if err := Launch(c); err != nil {
			t.Fatal(err)
		}
		var hs []WorkflowHandle[int]
		for i := range 35 {
			h, err := RunWorkflow[int, int](c, wf, i, WithQueue("q"))
			if err != nil {
				t.Fatal(err)
			}
			hs = append(hs, h)
		}
		for i, h := range hs {
			got, err := h.GetResult(WithHandleTimeout(5 * time.Second))
			if err != nil || got != i {
				t.Fatalf("opts=%d item %d: got %d, %v", len(opts), i, got, err)
			}
		}
		if len(opts) > 0 && peak.Load() > 2 {
			t.Fatalf("concurrency limit exceeded: %d", peak.Load())
		}
	}
}

func TestDequeue_OrderAndDispatchLog(t *testing.T) {
	c := newTestContext(t)
	ctx := context.Background()
	now := time.Now()
	for i := range 6 {
		// Same created_at everywhere: ties must resolve to insertion order.
		if _, err := c.systemDB.insertWorkflow(ctx, insertWorkflowInput{Status: WorkflowStatus{
			ID: fmt.Sprintf("w%d", 9-i), Status: WorkflowStatusEnqueued, Name: "x", QueueName: "q",
			Priority: i % 2, CreatedAt: now, UpdatedAt: now, Input: i,
		}}); err != nil {
			t.Fatal(err)
		}
	}
	claim := func(limit int, prio bool) string {
		rows, err := c.systemDB.dequeueWorkflows(ctx, dequeueInput{QueueName: "q", Limit: limit, ExecutorID: "e", WithPriority: prio})
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, r := range rows {
			ids = append(ids, r.ID)
		}
		return strings.Join(ids, ",")
	}
	if got := claim(2, false); got != "w9,w8" {
		t.Fatalf("fifo: %s", got)
	}
	if got := claim(10, true); got != "w7,w5,w6,w4" {
		t.Fatalf("priority: %s", got)
	}
	n, err := c.systemDB.countQueueDispatches(ctx, "q", now.Add(-time.Minute))
	if err != nil || n != 6 {
		t.Fatalf("dispatch log: %d, %v", n, err)
	}
	st, err := c.systemDB.getWorkflowStatus(ctx, "w9", true)
	if err != nil {
		t.Fatal(err)
	}
	if st.Status != WorkflowStatusPending || st.Attempts != 1 || st.ExecutorID != "e" || st.StartedAt.IsZero() {
		t.Fatalf("claimed row: %+v", st)
	}
}

// If another execution records a step while ours is running it, both must
// converge on the recorded outcome instead of failing the workflow.
func TestStep_ConcurrentExecutionConverges(t *testing.T) {
	c := newTestContext(t)
	wf := func(c *Context, _ int) (string, error) {
		return RunAsStep(c, func(context.Context) (string, error) {
			id := wfStateFromContext(c.ctx).workflowID
			err := c.systemDB.recordStepOutput(context.Background(), recordStepInput{
				WorkflowID: id, FunctionID: 0, FunctionName: "s", Output: ptr(`{"v":"first"}`),
			})
			return "second", err
		})
	}
	RegisterWorkflow[int, string](c, wf)
	if err := Launch(c); err != nil {
		t.Fatal(err)
	}
	h, err := RunWorkflow[int, string](c, wf, 1)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := h.GetResult(); err != nil || got != "first" {
		t.Fatalf("got %q, %v", got, err)
	}
}

// Same for spawning a child: no orphan row, and the recorded child wins.
func TestChildSpawn_ConcurrentExecutionConverges(t *testing.T) {
	c := newTestContext(t)
	child := func(_ *Context, in int) (int, error) { return in * 2, nil }
	parent := func(c *Context, _ int) (int, error) {
		id := wfStateFromContext(c.ctx).workflowID
		if err := c.systemDB.recordStepOutput(c.ctx, recordStepInput{
			WorkflowID: id, FunctionID: 0, FunctionName: "s", ChildWorkflowID: "winner",
		}); err != nil {
			return 0, err
		}
		h, err := RunWorkflow[int, int](c, child, 5, WithWorkflowID("loser"))
		if err != nil {
			return 0, err
		}
		if h.GetWorkflowID() != "winner" {
			return 0, fmt.Errorf("attached to %s", h.GetWorkflowID())
		}
		return h.GetResult()
	}
	RegisterWorkflow[int, int](c, child)
	RegisterWorkflow[int, int](c, parent)
	if err := Launch(c); err != nil {
		t.Fatal(err)
	}
	if _, err := RunWorkflow[int, int](c, child, 21, WithWorkflowID("winner")); err != nil {
		t.Fatal(err)
	}
	h, err := RunWorkflow[int, int](c, parent, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := h.GetResult(WithHandleTimeout(5 * time.Second)); err != nil || got != 42 {
		t.Fatalf("got %d, %v", got, err)
	}
	if st, err := c.systemDB.getWorkflowStatus(context.Background(), "loser", false); err != nil || st != nil {
		t.Fatalf("orphan child row: %+v, %v", st, err)
	}
}

// Resumed and forked runs reset attempts but keep recorded steps, so they must
// still replay them.
func TestResumeAndFork_ReplayRecordedSteps(t *testing.T) {
	c := newTestContext(t)
	var first, fail atomic.Int32
	fail.Store(1)
	wf := func(c *Context, _ int) (int, error) {
		v, err := RunAsStep(c, func(context.Context) (int, error) { return int(first.Add(1)), nil })
		if err != nil {
			return 0, err
		}
		if fail.Load() == 1 {
			return 0, fmt.Errorf("boom")
		}
		return v, nil
	}
	RegisterWorkflow[int, int](c, wf)
	if err := Launch(c); err != nil {
		t.Fatal(err)
	}
	h, err := RunWorkflow[int, int](c, wf, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.GetResult(); err == nil {
		t.Fatal("expected failure")
	}
	fail.Store(0)
	rh, err := ResumeWorkflow[int](c, h.GetWorkflowID())
	if err != nil {
		t.Fatal(err)
	}
	fh, err := ForkWorkflow[int](c, ForkWorkflowInput{OriginalWorkflowID: h.GetWorkflowID(), StartFromStep: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range []WorkflowHandle[int]{rh, fh} {
		if got, err := h.GetResult(WithHandleTimeout(5 * time.Second)); err != nil || got != 1 {
			t.Fatalf("got %d, %v", got, err)
		}
	}
	if first.Load() != 1 {
		t.Fatalf("step ran %d times", first.Load())
	}
}

// Integers above 2^53 used to be rounded on the way through `any`.
func TestLargeIntegersSurvive(t *testing.T) {
	const big = int64(1)<<53 + 1
	c := newTestContext(t)
	wf := func(_ *Context, in int64) (int64, error) {
		if in != big {
			return 0, fmt.Errorf("input %d", in)
		}
		return in, nil
	}
	RegisterWorkflow[int64, int64](c, wf)
	NewWorkflowQueue(c, "q")
	if err := Launch(c); err != nil {
		t.Fatal(err)
	}
	for _, opts := range [][]WorkflowOption{nil, {WithQueue("q")}} {
		h, err := RunWorkflow[int64, int64](c, wf, big, opts...)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := h.GetResult(WithHandleTimeout(5 * time.Second)); err != nil || got != big {
			t.Fatalf("got %d, %v", got, err)
		}
	}
}

// Send and Recv from many goroutines share the writer without deadlocking.
func TestConcurrentSendRecv(t *testing.T) {
	c := newTestContextFile(t, "sr.db")
	wf := func(c *Context, n int) (int, error) {
		sum := 0
		for range n {
			v, err := Recv[int](c, "t", 5*time.Second)
			if err != nil {
				return 0, err
			}
			sum += v
		}
		return sum, nil
	}
	RegisterWorkflow[int, int](c, wf)
	if err := Launch(c); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for w := range 8 {
		h, err := RunWorkflow[int, int](c, wf, 10, WithWorkflowID(fmt.Sprint("r", w)))
		if err != nil {
			t.Fatal(err)
		}
		wg.Go(func() {
			for range 10 {
				if err := Send(c, h.GetWorkflowID(), 1, "t"); err != nil {
					t.Error(err)
				}
			}
		})
		wg.Go(func() {
			if got, err := h.GetResult(WithHandleTimeout(20 * time.Second)); err != nil || got != 10 {
				t.Errorf("got %d, %v", got, err)
			}
		})
	}
	wg.Wait()
}

// Queue lookups must seek, never scan or sort, whatever the table size.
func TestQueueQueryPlans(t *testing.T) {
	c := newTestContext(t)
	err := c.systemDB.(*sqliteSystemDB).db.Exec(context.Background(), func(ctx context.Context, conn *sqlite.Conn) error {
		for sql, index := range map[string]string{
			claimFIFOSQL:     "idx_workflow_status_queue_fifo",
			claimPrioritySQL: "idx_workflow_status_queue_priority",
		} {
			stmt, err := conn.Prepare(ctx, "EXPLAIN QUERY PLAN "+strings.TrimSpace(sql))
			if err != nil {
				return err
			}
			var plan strings.Builder
			for {
				ok, err := stmt.Step()
				if err != nil {
					return err
				}
				if !ok {
					break
				}
				plan.WriteString(stmt.GetText("detail") + "\n")
			}
			if p := plan.String(); !strings.Contains(p, index) || strings.Contains(p, "TEMP B-TREE FOR ORDER BY") {
				t.Errorf("want %s without a sort, got:\n%s", index, p)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestJSONSerializer_FastPathMatchesEnvelope(t *testing.T) {
	s := jsonSerializer{}
	for in, want := range map[string]string{
		`{"v":1}`:           "1",
		`{"v":null}`:        "<nil>",
		` { "v" : [1, 2] }`: "[1 2]",
		`{"v":1,"w":2}`:     "1",
		`{"w":2,"v":"}"}`:   "}",
		`{"v":{"v":"}"}}`:   "map[v:}]",
		`7`:                 "7",
	} {
		got, err := s.Decode(in, nil)
		if err != nil || fmt.Sprint(got) != want {
			t.Errorf("Decode(%s) = %v, %v; want %s", in, got, err, want)
		}
	}
	if _, err := s.Decode(`{"v":"x"}`, new(int)); err == nil {
		t.Error("type mismatch must fail")
	}
	if got := MustEncode(s, "<a&b>"); got != `{"v":"\u003ca\u0026b\u003e"}` {
		t.Errorf("Encode = %s", got)
	}
}
