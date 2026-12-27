package orc

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"strings"
	"time"
)

// WorkflowOption configures a single workflow run.
type WorkflowOption func(*runWorkflowOptions)

type runWorkflowOptions struct {
	workflowID      string
	queueName       string
	deduplicationID string
	priority        int
	timeout         time.Duration
	deadline        time.Time
	parentID        string
	delay           time.Duration
	callerCtx       context.Context
}

// WithWorkflowID assigns an explicit, deterministic workflow ID. If a row
// with this ID already exists (with a matching name and input) the existing
// run is returned, providing exactly-once semantics.
func WithWorkflowID(id string) WorkflowOption {
	return func(o *runWorkflowOptions) { o.workflowID = id }
}

// WithQueue enqueues the workflow on the named queue rather than running it
// immediately in this process.
func WithQueue(name string) WorkflowOption {
	return func(o *runWorkflowOptions) { o.queueName = name }
}

// WithDeduplicationID guarantees only one workflow with this ID can be
// enqueued onto a given queue at a time.
func WithDeduplicationID(id string) WorkflowOption {
	return func(o *runWorkflowOptions) { o.deduplicationID = id }
}

// WithPriority sets the queue priority (lower = higher priority).
func WithPriority(p int) WorkflowOption {
	return func(o *runWorkflowOptions) { o.priority = p }
}

// WithWorkflowTimeout sets a durable timeout: if the workflow has not
// completed by then, it will be cancelled.
func WithWorkflowTimeout(d time.Duration) WorkflowOption {
	return func(o *runWorkflowOptions) { o.timeout = d }
}

// WithWorkflowDelay delays the workflow's first dispatch by d. The delay is
// durable: it is recorded as DELAYED in the database and survives restarts.
// Without WithQueue the workflow is routed onto the internal queue so the
// queue runner can promote it once the delay elapses; the returned handle is
// a polling handle in that case.
func WithWorkflowDelay(d time.Duration) WorkflowOption {
	return func(o *runWorkflowOptions) { o.delay = d }
}

// WithCallerContext binds the workflow run to an external context.Context
// (typically an HTTP request's r.Context()). When that context is cancelled,
// the workflow's per-run context is cancelled with the same cause —
// usually context.Canceled (client disconnect) or context.DeadlineExceeded
// (caller-side timeout). Steps that honor ctx.Done() (Sleep, Recv with
// timeout, and any RunAsStep closure that takes ctx) return promptly.
//
// The workflow row is recorded as CANCELLED with the original error
// message preserved, and the in-process WorkflowHandle.GetResult call
// returns the original context error so callers can write
// errors.Is(err, context.Canceled).
//
// This option is OPT-IN. By default ORC workflows are decoupled from any
// caller's context — they keep running even after RunWorkflow returns.
// Use WithCallerContext when the workflow is logically scoped to the
// caller's lifetime (e.g. request-scoped work in an HTTP handler) and
// should stop work if the caller goes away.
//
// WithCallerContext only takes effect for workflows that execute in this
// process (i.e. without WithQueue). For queued workflows, use
// CancelWorkflow from the same parent goroutine when the caller cancels.
func WithCallerContext(ctx context.Context) WorkflowOption {
	return func(o *runWorkflowOptions) { o.callerCtx = ctx }
}

// runOptions resolves to a runWorkflowOptions value.
func resolveOptions(opts ...WorkflowOption) *runWorkflowOptions {
	o := &runWorkflowOptions{}
	for _, opt := range opts {
		opt(o)
	}
	return o
}

// RunWorkflow starts (or attaches to) a durable workflow execution.
//
// If WithQueue is supplied the workflow is enqueued for background
// processing; otherwise it is started immediately in a new goroutine.
//
// The returned WorkflowHandle is typed by R, the workflow's output type.
func RunWorkflow[I any, O any](c *Context, fn any, input I, opts ...WorkflowOption) (WorkflowHandle[O], error) {
	if c == nil {
		return nil, errors.New("orc: nil context")
	}
	if !c.core.launched.Load() {
		return nil, newError(ErrInitialization, "Launch() not called")
	}

	opt := resolveOptions(opts...)
	name := fqn(fn)
	entry, ok := c.registry.get(name)
	if !ok {
		return nil, wrapError(ErrWorkflowNotRegistered, nil, "workflow %s not registered", name)
	}

	// Spawning a workflow from inside another workflow is itself checkpointed
	// as a step: the child's ID is recorded in operation_outputs so that a
	// replayed parent re-attaches to the same child instead of spawning a
	// duplicate. Without an explicit WithWorkflowID the child ID is derived
	// deterministically from (parent ID, step ID).
	parentState := wfStateFromContext(c.ctx)
	childStepID := -1
	if parentState != nil {
		opt.parentID = parentState.workflowID
		childStepID = parentState.takeStepID()
		if err := c.ctx.Err(); err != nil {
			return nil, err
		}
		if childStepID <= parentState.lastRecorded {
			h, err := attachRecordedChild[O](c, parentState.workflowID, childStepID)
			if h != nil || err != nil {
				return h, err
			}
		}
	}

	wfID := opt.workflowID
	if wfID == "" {
		if parentState != nil {
			wfID = fmt.Sprintf("%s-%d", parentState.workflowID, childStepID)
		} else {
			wfID = newUUID()
		}
	}

	// A delayed workflow relies on the queue runner to promote it once the
	// delay elapses. Direct runs have no dispatcher, so route them onto the
	// internal queue rather than silently ignoring the delay.
	if opt.delay > 0 && opt.queueName == "" {
		opt.queueName = internalQueueName
	}

	// Encode input and persist initial row.
	inputStr, err := c.cfg.Serializer.Encode(input)
	if err != nil {
		return nil, err
	}

	status := WorkflowStatusEnqueued
	if opt.delay > 0 {
		status = WorkflowStatusDelayed
	}

	now := time.Now().UTC()
	st := WorkflowStatus{
		ID:                 wfID,
		Status:             status,
		Name:               entry.Name,
		Input:              input,
		ExecutorID:         c.cfg.ExecutorID,
		ApplicationVersion: c.cfg.ApplicationVersion,
		QueueName:          opt.queueName,
		DeduplicationID:    opt.deduplicationID,
		Priority:           opt.priority,
		Timeout:            opt.timeout,
		ParentWorkflowID:   opt.parentID,
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	if !opt.deadline.IsZero() {
		st.Deadline = opt.deadline
	} else if opt.timeout > 0 {
		st.Deadline = now.Add(opt.timeout)
	}
	if opt.delay > 0 {
		st.DelayUntil = now.Add(opt.delay)
	}
	if opt.queueName == "" {
		// Direct runs start right below, so record them as already started
		// instead of paying a second write for ENQUEUED -> PENDING. A crash in
		// between is covered: recovery re-runs PENDING rows.
		st.Status = WorkflowStatusPending
		st.StartedAt = now
		st.Attempts = 1
	}

	// Checkpoint the spawn in the parent, atomically with the child row, so a
	// replay re-attaches to this child.
	var parentStep *recordStepInput
	if parentState != nil {
		parentStep = &recordStepInput{
			WorkflowID:      parentState.workflowID,
			FunctionID:      childStepID,
			FunctionName:    "orc.runWorkflow:" + entry.Name,
			ChildWorkflowID: wfID,
		}
	}

	res, err := c.systemDB.insertWorkflow(c.ctx, insertWorkflowInput{Status: st, EncodedInput: inputStr, ParentStep: parentStep})
	if errors.Is(err, errStepRecorded) {
		if h, aerr := attachRecordedChild[O](c, parentState.workflowID, childStepID); h != nil || aerr != nil {
			return h, aerr
		}
	}
	if err != nil {
		return nil, err
	}

	// If the workflow already existed for this ID, the dbos rule is:
	// - if same name + input -> return existing handle (idempotent)
	// - if different -> error.
	if res.AlreadyExisted {
		// Compare names. We can't easily compare deeply-typed inputs, but the
		// serialized form gives a strong-enough check.
		if res.Status.Name != entry.Name {
			return nil, wrapError(ErrConflictingInput, nil, "workflow %s already exists with different name (%s vs %s)", wfID, res.Status.Name, entry.Name)
		}
		if res.RawInput != inputStr {
			return nil, wrapError(ErrConflictingInput, nil, "workflow %s already exists with different input", wfID)
		}
		if parentStep != nil {
			err := c.systemDB.recordStepOutput(c.ctx, *parentStep)
			if errors.Is(err, errStepRecorded) {
				if h, aerr := attachRecordedChild[O](c, parentState.workflowID, childStepID); h != nil || aerr != nil {
					return h, aerr
				}
			}
			if err != nil {
				return nil, err
			}
		}
		// Return a polling handle since we're attaching to an existing run.
		return &pollingHandle[O]{id: wfID, ctx: c}, nil
	}

	// If queued, hand back a polling handle and let the queue runner pick it up.
	if opt.queueName != "" {
		c.core.wakeQueue()
		return &pollingHandle[O]{id: wfID, ctx: c}, nil
	}

	// Otherwise execute right now in a new goroutine.
	resultCh := make(chan workflowOutcome, 1)
	wfCtx, cancel := context.WithCancelCause(c.ctx)

	// If the caller bound an external context (WithCallerContext), propagate
	// its cancellation into wfCtx. The watcher exits as soon as either
	// context is done, so it's reaped whether the caller cancels or the
	// workflow finishes first.
	if opt.callerCtx != nil {
		if opt.callerCtx.Err() != nil {
			// Already cancelled: don't race the watcher against the first step.
			cancel(context.Cause(opt.callerCtx))
		} else {
			go watchCallerContext(opt.callerCtx, wfCtx, cancel)
		}
	}

	c.core.active.Store(wfID, &activeWorkflow{resultCh: resultCh, cancel: cancel})
	c.core.workflowsWg.Add(1)
	go func() {
		defer c.core.workflowsWg.Done()
		defer c.core.active.Delete(wfID)
		defer cancel(nil)
		runWorkflowExecution(c, entry, resultCh, wfCtx, execution{
			workflowID: wfID,
			input:      inputStr,
			timeout:    st.Timeout,
			deadline:   st.Deadline,
			started:    true,
			fresh:      true,
		})
	}()

	return &directHandle[O]{id: wfID, ctx: c, result: resultCh}, nil
}

// attachRecordedChild returns a handle to the child workflow the parent
// recorded at stepID, or nil if nothing was recorded there.
func attachRecordedChild[O any](c *Context, parentID string, stepID int) (WorkflowHandle[O], error) {
	rec, err := c.systemDB.checkStepOutput(c.ctx, parentID, stepID)
	if err != nil || rec == nil {
		return nil, err
	}
	if rec.ChildWorkflowID == "" {
		return nil, newError(ErrUnknown,
			"workflow %s step %d replayed as a child workflow but was recorded as %q — workflow code must be deterministic",
			parentID, stepID, rec.FunctionName)
	}
	return &pollingHandle[O]{id: rec.ChildWorkflowID, ctx: c}, nil
}

// watchCallerContext propagates cancellation from an external caller-supplied
// context.Context into a workflow's per-run context. It exits as soon as
// either side is done, so there's no leaked goroutine when the workflow
// completes normally before the caller cancels.
func watchCallerContext(callerCtx, wfCtx context.Context, cancel context.CancelCauseFunc) {
	select {
	case <-callerCtx.Done():
		cause := context.Cause(callerCtx)
		if cause == nil {
			cause = callerCtx.Err()
		}
		cancel(cause)
	case <-wfCtx.Done():
	}
}

// execution describes one run of a workflow row.
type execution struct {
	workflowID string
	input      string // serialized
	timeout    time.Duration
	deadline   time.Time
	started    bool // the row is already PENDING with this attempt counted
	fresh      bool // the row was just created, so no steps are recorded
}

// runWorkflowExecution drives the workflow function with full durability:
// transitions PENDING, runs the wrapper, captures output/error, and posts
// the result.
//
// wfCtx is the per-workflow context.Context derived from the executor context.
// It can be cancelled via the activeWorkflow.cancel func to interrupt blocking
// operations inside steps.
//
// timeout/deadline come from the caller's already-loaded workflow row so we
// don't re-query the database on every execution. A non-zero deadline wins;
// otherwise a non-zero timeout counts from when execution starts.
func runWorkflowExecution(c *Context, entry *registryEntry, resultCh chan workflowOutcome, wfCtx context.Context, ex execution) {
	wfID, timeout, deadline := ex.workflowID, ex.timeout, ex.deadline
	defer func() {
		if r := recover(); r != nil {
			err := fmt.Errorf("orc: workflow panic: %v", r)
			c.logger.Error("workflow panicked", "workflow_id", wfID, "name", entry.Name, "panic", r)
			finalizeWorkflow(c, entry, wfID, "", err)
			select {
			case resultCh <- workflowOutcome{err: err}:
			default:
			}
			close(resultCh)
		}
	}()

	// Mark PENDING, unless the insert or the queue claim already did.
	now := time.Now().UTC()
	if !ex.started {
		_ = c.systemDB.updateWorkflowStatus(c.ctx, updateWorkflowStatusInput{
			WorkflowID:   wfID,
			Status:       WorkflowStatusPending,
			BumpAttempts: true,
			StartedAtMs:  now.UnixMilli(),
			Now:          now,
		})
	}

	// Per-workflow state tracker.
	st := &withinWorkflowState{workflowID: wfID, lastRecorded: -1}
	if !ex.fresh {
		last, err := c.systemDB.lastRecordedStep(c.ctx, wfID)
		if err != nil {
			last = math.MaxInt // unknown: look every step up
		}
		st.lastRecorded = last
	}

	subCtx := wfCtx
	var cancel context.CancelFunc
	if !deadline.IsZero() || timeout > 0 {
		dl := deadline
		if dl.IsZero() {
			dl = now.Add(timeout)
		}
		subCtx, cancel = context.WithDeadline(wfCtx, dl)
		defer cancel()
	}

	wc := withWFState(c, subCtx, st)

	// If the per-run context is already cancelled (e.g. caller passed an
	// already-cancelled context via WithCallerContext, or CancelWorkflow
	// raced ahead of the goroutine), skip the wrapper entirely. Otherwise
	// the first step's DB query would race against the cancelled context
	// and surface as a SQLite "interrupted" error instead of the intended
	// cancellation cause.
	var encOut string
	var runErr error
	if err := subCtx.Err(); err != nil {
		runErr = err
		if cause := context.Cause(subCtx); cause != nil {
			runErr = cause
		}
	} else {
		encOut, runErr = entry.Wrapper(wc, ex.input)
	}

	// Translate context cancellation into the appropriate ORC error. When the
	// per-workflow context is cancelled with a cause (e.g. by CancelWorkflow),
	// surface that cause so callers see ErrWorkflowCancelled instead of a raw
	// context.Canceled.
	if runErr != nil && errors.Is(runErr, context.Canceled) {
		if cause := context.Cause(subCtx); cause != nil && cause != context.Canceled {
			runErr = cause
		} else if subCtx.Err() == context.DeadlineExceeded {
			runErr = ErrWorkflowTimedOutErr
		}
	}

	// If the workflow was explicitly cancelled (CancelWorkflow or remote
	// cancel poller cancelled wfCtx with ErrWorkflowCancelledErr, or the
	// caller-supplied context cancelled with context.Canceled /
	// context.DeadlineExceeded) but the wrapper swallowed the error and
	// returned normally, honor the cancel. Otherwise a workflow that does
	// `_, _ = Sleep(c, ...)` could finish "successfully" after a cancel.
	if runErr == nil {
		if cause := context.Cause(wfCtx); cause != nil {
			switch {
			case errors.Is(cause, ErrWorkflowCancelledErr):
				runErr = ErrWorkflowCancelledErr
				encOut = ""
			case errors.Is(cause, context.Canceled), errors.Is(cause, context.DeadlineExceeded):
				runErr = cause
				encOut = ""
			}
		}
	}

	finalizeWorkflow(c, entry, wfID, encOut, runErr)

	select {
	case resultCh <- workflowOutcome{output: encOut, err: runErr}:
	default:
	}
	close(resultCh)
}

func finalizeWorkflow(c *Context, _ *registryEntry, wfID string, encOut string, runErr error) {
	in := updateWorkflowStatusInput{WorkflowID: wfID, Now: time.Now().UTC()}
	if runErr == nil {
		in.Status = WorkflowStatusSuccess
		o := encOut
		in.Output = &o
	} else {
		switch {
		case errors.Is(runErr, ErrWorkflowCancelledErr):
			in.Status = WorkflowStatusCancelled
		case errors.Is(runErr, ErrWorkflowTimedOutErr):
			in.Status = WorkflowStatusCancelled
			es := runErr.Error()
			in.ErrorString = &es
		case errors.Is(runErr, context.Canceled), errors.Is(runErr, context.DeadlineExceeded):
			// Caller-supplied context (WithCallerContext) cancelled. Record
			// the row as CANCELLED so admin views distinguish it from real
			// failures, but preserve the original std-library error message.
			in.Status = WorkflowStatusCancelled
			es := runErr.Error()
			in.ErrorString = &es
		default:
			in.Status = WorkflowStatusError
			es := runErr.Error()
			in.ErrorString = &es
		}
	}
	if err := c.systemDB.updateWorkflowStatus(c.ctx, in); err != nil {
		c.logger.Error("failed to finalize workflow", "workflow_id", wfID, "err", err)
	}
	// Wake any in-process GetResult waiters immediately.
	c.core.hub.signal(workflowDoneKey(wfID))
}

// ---------- Steps ----------

// StepOption configures a single RunAsStep call.
type StepOption func(*stepOptions)

type stepOptions struct {
	name       string
	maxRetries int
	baseDelay  time.Duration
	maxDelay   time.Duration
	backoffMul float64
}

// WithStepName overrides the step name (defaults to the function's FQN).
func WithStepName(name string) StepOption {
	return func(o *stepOptions) { o.name = name }
}

// WithStepMaxRetries enables retry-with-backoff for the step.
func WithStepMaxRetries(n int) StepOption {
	return func(o *stepOptions) { o.maxRetries = n }
}

// WithStepRetryBackoff configures the exponential-backoff parameters used
// when WithStepMaxRetries is set.
func WithStepRetryBackoff(base, max time.Duration, multiplier float64) StepOption {
	return func(o *stepOptions) {
		o.baseDelay = base
		o.maxDelay = max
		o.backoffMul = multiplier
	}
}

// StepFunc is the canonical step signature: a function that takes a Go
// context.Context and returns (T, error). Generic helpers in this file let
// you write strongly typed steps.
type StepFunc[T any] func(ctx context.Context) (T, error)

// RunAsStep executes a function as a durable step inside the current
// workflow. Subsequent re-executions of the workflow will skip steps whose
// outputs are already recorded in the database.
func RunAsStep[T any](c *Context, fn StepFunc[T], opts ...StepOption) (T, error) {
	st := wfStateFromContext(c.ctx)
	if st == nil {
		// allow steps to be invoked outside workflows for ergonomics
		return fn(c.ctx)
	}

	o := &stepOptions{}
	for _, opt := range opts {
		opt(o)
	}
	if o.name == "" {
		o.name = stepFnName(fn)
	}

	stepID := st.takeStepID()

	// Never start a step on a cancelled workflow.
	if err := c.ctx.Err(); err != nil {
		return zero[T](), err
	}

	// Idempotency: have we already recorded an output for (wfID, stepID)?
	if stepID <= st.lastRecorded {
		if out, found, err := replayStep[T](c, st.workflowID, stepID); found || err != nil {
			return out, err
		}
	}

	// Execute, with retries if configured.
	var lastErr error
	var result T
	attempts := o.maxRetries
	if attempts <= 0 {
		attempts = 1
	}
	delay := o.baseDelay
	if delay <= 0 {
		delay = 100 * time.Millisecond
	}
	maxDelay := o.maxDelay
	if maxDelay <= 0 {
		maxDelay = 30 * time.Second
	}
	mult := o.backoffMul
	if mult <= 0 {
		mult = 2
	}
	for attempt := 0; attempt < attempts; attempt++ {
		result, lastErr = fn(c.ctx)
		if lastErr == nil {
			break
		}
		if attempt < attempts-1 {
			select {
			case <-c.ctx.Done():
				return zero[T](), c.ctx.Err()
			case <-time.After(delay):
			}
			delay = time.Duration(float64(delay) * mult)
			if delay > maxDelay {
				delay = maxDelay
			}
		}
	}

	// Record outcome in DB so future replays skip it.
	in := recordStepInput{
		WorkflowID:   st.workflowID,
		FunctionID:   stepID,
		FunctionName: o.name,
	}
	if lastErr == nil {
		enc, err := c.cfg.Serializer.Encode(result)
		if err != nil {
			return zero[T](), err
		}
		in.Output = &enc
	} else {
		es := lastErr.Error()
		in.ErrorString = &es
	}
	if err := c.systemDB.recordStepOutput(c.ctx, in); err != nil {
		if errors.Is(err, errStepRecorded) {
			// Another execution of this workflow (e.g. a second process sharing
			// our ExecutorID) recorded the step first: its outcome wins.
			if out, found, rerr := replayStep[T](c, st.workflowID, stepID); found || rerr != nil {
				return out, rerr
			}
		}
		c.logger.Error("record step output failed", "workflow_id", st.workflowID, "step", stepID, "err", err)
		if lastErr != nil {
			// The step failed anyway; surface the step's own error. The replay
			// will re-run the step, which is acceptable for a failed attempt.
			return result, lastErr
		}
		// The step succeeded but its checkpoint was not persisted. Letting the
		// workflow continue would re-execute this step on replay — fail loudly
		// instead so the run is retried from a consistent state.
		return zero[T](), wrapError(ErrUnknown, err, "failed to checkpoint step %d (%s)", stepID, o.name)
	}

	return result, lastErr
}

// replayStep returns the recorded outcome of a step, if there is one.
func replayStep[T any](c *Context, workflowID string, stepID int) (out T, found bool, err error) {
	rec, err := c.systemDB.checkStepOutput(c.ctx, workflowID, stepID)
	if err != nil || rec == nil {
		return out, false, err
	}
	if rec.ErrorString != "" {
		return out, true, wrapError(ErrUnknown, errors.New(rec.ErrorString), "previously failed step %s", rec.FunctionName)
	}
	if rec.HasOutput && rec.Output != "" {
		if _, err := c.cfg.Serializer.Decode(rec.Output, &out); err != nil {
			return zero[T](), true, err
		}
	}
	return out, true, nil
}

func stepFnName(fn any) string {
	pc := reflect.ValueOf(fn).Pointer()
	rfn := runtime.FuncForPC(pc)
	if rfn == nil {
		return "step"
	}
	name := rfn.Name()
	name = strings.TrimSuffix(name, "-fm")
	return name
}

// runRegisteredWorkflowFromDB executes a workflow row that already exists in
// the database. Used by the recovery pass.
func runRegisteredWorkflowFromDB(c *Context, status WorkflowStatus) (WorkflowHandle[any], error) {
	return startWorkflowFromRow(c, status, false)
}

// startWorkflowFromRow executes an existing row. claimed means the queue
// runner's dequeue already moved it to PENDING and counted the attempt.
func startWorkflowFromRow(c *Context, status WorkflowStatus, claimed bool) (WorkflowHandle[any], error) {
	entry, ok := c.registry.get(status.Name)
	if !ok {
		return nil, wrapError(ErrWorkflowNotRegistered, nil, "workflow %s not registered", status.Name)
	}

	encInput := status.rawInput
	if encInput == "" {
		var err error
		if encInput, err = c.cfg.Serializer.Encode(status.Input); err != nil {
			return nil, err
		}
	}

	resultCh := make(chan workflowOutcome, 1)
	wfCtx, cancel := context.WithCancelCause(c.ctx)
	c.core.active.Store(status.ID, &activeWorkflow{resultCh: resultCh, cancel: cancel})
	c.core.workflowsWg.Add(1)
	go func() {
		defer c.core.workflowsWg.Done()
		defer c.core.active.Delete(status.ID)
		defer cancel(nil)
		runWorkflowExecution(c, entry, resultCh, wfCtx, execution{
			workflowID: status.ID,
			input:      encInput,
			timeout:    status.Timeout,
			deadline:   status.Deadline,
			started:    claimed,
		})
		// A worker slot just freed up: refill it now, not at the next poll.
		if q, ok := c.core.queues.Load(status.QueueName); ok && q.(*WorkflowQueue).limitsConcurrency() {
			c.core.wakeQueue()
		}
	}()

	return &directHandle[any]{id: status.ID, ctx: c, result: resultCh}, nil
}
