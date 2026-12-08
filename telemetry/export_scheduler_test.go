package telemetry

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-durable-execution-sdk-go/durable"
)

type probeCtxKey struct{}

// probeExport is one Export call that a schedulerProbe received.
type probeExport struct {
	record Record
	// ctx is the context that Export received.
	ctx context.Context
	// ctxErr is ctx.Err() at the time of the call.
	ctxErr error
}

// schedulerProbe is an exporter that records every Export and Flush call
// and counts the calls that started while another call was in progress.
type schedulerProbe struct {
	// onExport and onFlush run inside the call, outside mu. They can
	// block or panic. Both are optional and are set before the first
	// call.
	onExport func(record Record)
	onFlush  func()
	// exported receives one value after each Export call, if non-nil.
	exported chan struct{}

	mu       sync.Mutex
	active   int
	overlaps int
	exports  []probeExport
	// events lists the calls in the order they finished: the execution
	// ARN for an Export call and "flush" for a Flush call.
	events []string
}

func (e *schedulerProbe) enter() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.active > 0 {
		e.overlaps++
	}
	e.active++
}

func (e *schedulerProbe) leave(event string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.active--
	e.events = append(e.events, event)
}

func (e *schedulerProbe) Export(ctx context.Context, record Record) error {
	e.enter()
	defer func() {
		e.leave(record.ExecutionArn)
		if e.exported != nil {
			e.exported <- struct{}{}
		}
	}()
	e.mu.Lock()
	e.exports = append(e.exports, probeExport{record: record, ctx: ctx, ctxErr: ctx.Err()})
	e.mu.Unlock()
	if e.onExport != nil {
		e.onExport(record)
	}
	return nil
}

func (e *schedulerProbe) Flush() error {
	e.enter()
	defer e.leave("flush")
	if e.onFlush != nil {
		e.onFlush()
	}
	return nil
}

func (e *schedulerProbe) exportsOf(arn string) []probeExport {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []probeExport
	for _, exp := range e.exports {
		if exp.record.ExecutionArn == arn {
			out = append(out, exp)
		}
	}
	return out
}

func (e *schedulerProbe) eventLog() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.events)
}

func (e *schedulerProbe) flushCount() int {
	n := 0
	for _, event := range e.eventLog() {
		if event == "flush" {
			n++
		}
	}
	return n
}

// blockFirstExport makes the first Export call of probe block until the
// returned release function is called. entered is closed when that call
// has started. The test's cleanup releases the call if the test did not.
func blockFirstExport(t *testing.T, probe *schedulerProbe) (entered <-chan struct{}, release func()) {
	t.Helper()
	enteredCh, releaseCh := make(chan struct{}), make(chan struct{})
	var first, released sync.Once
	probe.onExport = func(Record) {
		first.Do(func() {
			close(enteredCh)
			<-releaseCh
		})
	}
	release = func() { released.Do(func() { close(releaseCh) }) }
	t.Cleanup(release)
	return enteredCh, release
}

// awaitCondition polls cond until it returns true.
func awaitCondition(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// awaitEndingSlots waits until n slots of the scheduler have a finish
// call that waits for their record.
func awaitEndingSlots(t *testing.T, s *exportScheduler, n int) {
	t.Helper()
	awaitCondition(t, fmt.Sprintf("%d ending invocations", n), func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		ending := 0
		for _, slot := range s.queue {
			if len(slot.waiters) > 0 {
				ending++
			}
		}
		return ending == n
	})
}

func testArn(name string) string {
	return "arn:aws:lambda:us-east-1:123456789012:function:fn:1/durable-execution/" + name + "/id-" + name
}

// TestScheduler_ConcurrentInvocations_CallsDoNotOverlap runs several
// invocations through one plugin at the same time. The exporter must
// receive one call at a time. Each end hook must return only after the
// invocation's last record was exported and a flush after it returned.
func TestScheduler_ConcurrentInvocations_CallsDoNotOverlap(t *testing.T) {
	ctx := t.Context()
	// The pause makes each call long enough for another invocation's
	// hook to run during it.
	probe := &schedulerProbe{
		onExport: func(Record) { time.Sleep(100 * time.Microsecond) },
		onFlush:  func() { time.Sleep(100 * time.Microsecond) },
	}
	factory := New(Config{EmitMode: EmitOnChange, Exporters: []Exporter{probe}})

	const invocations = 8
	var wg sync.WaitGroup
	for i := range invocations {
		arn := testArn(fmt.Sprintf("exec-%d", i))
		info := durable.InvocationHookInfo{ExecutionArn: arn}
		// createTestPlugin can call t.Fatalf. Fatalf must run on the
		// test goroutine. So the plugin is created before the goroutine
		// starts.
		plugin := createTestPlugin(t, ctx, factory, info)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if plugin.OnInvocationStart != nil {
				plugin.OnInvocationStart(ctx, info)
			}
			step := durable.OperationHookInfo{ID: "step", Type: "STEP", Status: durable.PluginOperationStarted}
			for range 5 {
				reportChange(ctx, plugin, step)
			}
			step.Status = durable.PluginOperationSucceeded
			plugin.OnInvocationEnd(ctx, durable.InvocationEndHookInfo{ExecutionArn: arn, Status: durable.PluginInvocationSucceeded, Operations: opsByID(step)})

			// The hook has returned. So the terminal record and a
			// flush after it must be in the log already.
			events := probe.eventLog()
			exports := probe.exportsOf(arn)
			if len(exports) == 0 || exports[len(exports)-1].record.Status != StatusSucceeded {
				t.Errorf("%s: end hook returned before the terminal record was exported: %d exports", arn, len(exports))
				return
			}
			last := -1
			for j, event := range events {
				if event == arn {
					last = j
				}
			}
			if last < 0 || !slices.Contains(events[last+1:], "flush") {
				t.Errorf("%s: end hook returned before a flush followed its last export", arn)
			}
		}()
	}
	wg.Wait()

	probe.mu.Lock()
	defer probe.mu.Unlock()
	if probe.overlaps != 0 {
		t.Errorf("%d exporter calls started while another call was in progress, want 0", probe.overlaps)
	}
}

// TestScheduler_EndHookReturnsAtDeadline blocks the export of invocation
// A. The end hook of invocation B must return when B's context ends. The
// record of B must still be exported after A's export returns, with a
// context that has not ended, and must be flushed.
func TestScheduler_EndHookReturnsAtDeadline(t *testing.T) {
	ctx := t.Context()
	probe := &schedulerProbe{}
	entered, release := blockFirstExport(t, probe)
	factory := New(Config{EmitMode: EmitOnChange, Exporters: []Exporter{probe}})
	arnA, arnB := testArn("a"), testArn("b")

	pluginA := startTestPlugin(t, ctx, factory, durable.InvocationHookInfo{ExecutionArn: arnA})
	awaitSignal(t, entered)

	ctxB, cancelB := context.WithCancel(context.WithValue(ctx, probeCtxKey{}, "b"))
	defer cancelB()
	pluginB := createTestPlugin(t, ctxB, factory, durable.InvocationHookInfo{ExecutionArn: arnB})
	doneB := make(chan struct{})
	go func() {
		defer close(doneB)
		pluginB.OnInvocationEnd(ctxB, durable.InvocationEndHookInfo{ExecutionArn: arnB, Status: durable.PluginInvocationSucceeded})
	}()
	awaitEndingSlots(t, factory.scheduler, 1)
	select {
	case <-doneB:
		t.Fatal("B's end hook returned before its record was exported and before its context ended")
	default:
	}

	cancelB()
	awaitSignal(t, doneB)
	if got := probe.exportsOf(arnB); len(got) != 0 {
		t.Fatalf("B's record was exported during A's blocked export: %d exports", len(got))
	}

	release()
	// A's last record is queued behind B's record. So B's record was
	// exported when A's end hook returns.
	pluginA.OnInvocationEnd(ctx, durable.InvocationEndHookInfo{ExecutionArn: arnA, Status: durable.PluginInvocationSucceeded})

	exportsB := probe.exportsOf(arnB)
	if len(exportsB) != 1 {
		t.Fatalf("B: got %d exports after A's export returned, want 1", len(exportsB))
	}
	late := exportsB[0]
	if late.record.Status != StatusSucceeded {
		t.Errorf("B's record status = %s, want %s", late.record.Status, StatusSucceeded)
	}
	if late.ctxErr != nil {
		t.Errorf("B's late Export received an ended context: %v", late.ctxErr)
	}
	if got, _ := late.ctx.Value(probeCtxKey{}).(string); got != "b" {
		t.Errorf("B's late Export context value = %q, want the value of B's hook context", got)
	}
	events := probe.eventLog()
	if i := slices.Index(events, arnB); i < 0 || !slices.Contains(events[i+1:], "flush") {
		t.Errorf("no flush followed B's late export: %v", events)
	}
	if probe.overlaps != 0 {
		t.Errorf("%d exporter calls overlapped, want 0", probe.overlaps)
	}
}

// TestScheduler_NewerRecordReplacesQueuedRecord schedules three records
// of invocation A during a blocked export. Only the newest of them must be
// exported. The queued record of invocation B must be unaffected.
func TestScheduler_NewerRecordReplacesQueuedRecord(t *testing.T) {
	ctx := t.Context()
	probe := &schedulerProbe{exported: make(chan struct{}, 16)}
	entered, release := blockFirstExport(t, probe)
	factory := New(Config{EmitMode: EmitOnChange, Exporters: []Exporter{probe}})
	arnA, arnB := testArn("a"), testArn("b")

	pluginA := startTestPlugin(t, ctx, factory, durable.InvocationHookInfo{ExecutionArn: arnA})
	awaitSignal(t, entered)
	step := durable.OperationHookInfo{ID: "step", Type: "STEP", Status: durable.PluginOperationStarted}
	reportChange(ctx, pluginA, step)
	step.Name = "second"
	reportChange(ctx, pluginA, step)
	step.Name = "third"
	step.Status = durable.PluginOperationSucceeded
	reportChange(ctx, pluginA, step)
	pluginB := startTestPlugin(t, ctx, factory, durable.InvocationHookInfo{ExecutionArn: arnB})

	release()
	// The three exports are A's start record, A's newest record and
	// B's start record.
	for range 3 {
		awaitSignal(t, probe.exported)
	}
	end := durable.InvocationEndHookInfo{Status: durable.PluginInvocationSucceeded, Operations: opsByID(step)}
	pluginA.OnInvocationEnd(ctx, end)
	pluginB.OnInvocationEnd(ctx, durable.InvocationEndHookInfo{Status: durable.PluginInvocationSucceeded})

	exportsA := probe.exportsOf(arnA)
	if len(exportsA) != 3 {
		t.Fatalf("A: got %d exports, want the start record, the newest change and the last record", len(exportsA))
	}
	if ops := exportsA[0].record.Operations; len(ops) != 0 {
		t.Errorf("A's start record has %d operations, want 0", len(ops))
	}
	newest := exportsA[1].record
	if newest.Status != StatusRunning || len(newest.Operations) != 1 || newest.Operations[0].Name != "third" {
		t.Errorf("A's second export = %+v, want the running record of the third change", newest)
	}
	if exportsA[2].record.Status != StatusSucceeded {
		t.Errorf("A's last export status = %s, want %s", exportsA[2].record.Status, StatusSucceeded)
	}
	exportsB := probe.exportsOf(arnB)
	if len(exportsB) != 2 || exportsB[0].record.Status != StatusRunning || exportsB[1].record.Status != StatusSucceeded {
		t.Errorf("B: got %d exports, want its start record and its last record", len(exportsB))
	}
	if events := probe.eventLog(); !slices.Equal(events[:3], []string{arnA, arnA, arnB}) {
		t.Errorf("first three exports = %v, want oldest slot first", events[:3])
	}
}

// TestScheduler_EndingInvocationsShareOneFlush ends three invocations
// during a blocked export. One Flush call must serve the three end hooks.
func TestScheduler_EndingInvocationsShareOneFlush(t *testing.T) {
	ctx := t.Context()
	probe := &schedulerProbe{}
	entered, release := blockFirstExport(t, probe)
	factory := New(Config{EmitMode: EmitOnChange, Exporters: []Exporter{probe}})

	startTestPlugin(t, ctx, factory, durable.InvocationHookInfo{ExecutionArn: testArn("blocked")})
	awaitSignal(t, entered)

	const ending = 3
	var wg sync.WaitGroup
	for i := range ending {
		arn := testArn(fmt.Sprintf("ending-%d", i))
		plugin := createTestPlugin(t, ctx, factory, durable.InvocationHookInfo{ExecutionArn: arn})
		wg.Add(1)
		go func() {
			defer wg.Done()
			plugin.OnInvocationEnd(ctx, durable.InvocationEndHookInfo{ExecutionArn: arn, Status: durable.PluginInvocationSucceeded})
		}()
	}
	awaitEndingSlots(t, factory.scheduler, ending)
	release()
	wg.Wait()

	events := probe.eventLog()
	if n := probe.flushCount(); n != 1 {
		t.Fatalf("got %d Flush calls for %d invocations that ended together, want 1: %v", n, ending, events)
	}
	if events[len(events)-1] != "flush" {
		t.Errorf("the flush did not follow the last export: %v", events)
	}
}

// TestScheduler_EndWithoutRecordStillFlushes ends a continuing invocation
// in EmitOnComplete, which emits no record for it. The end hook must still
// flush the exporters.
func TestScheduler_EndWithoutRecordStillFlushes(t *testing.T) {
	ctx := t.Context()
	probe := &schedulerProbe{}
	factory := New(Config{EmitMode: EmitOnComplete, Exporters: []Exporter{probe}})
	arn := testArn("pending")
	plugin := startTestPlugin(t, ctx, factory, durable.InvocationHookInfo{ExecutionArn: arn})
	plugin.OnInvocationEnd(ctx, durable.InvocationEndHookInfo{ExecutionArn: arn, Status: durable.PluginInvocationPending})

	if got := probe.eventLog(); !slices.Equal(got, []string{"flush"}) {
		t.Errorf("exporter calls = %v, want one Flush call and no Export call", got)
	}
}

// TestScheduler_ExporterPanicDoesNotStopWorker uses an exporter whose
// first Export call and every Flush call panic. The end hooks must return
// and the record of the next invocation must still be exported.
func TestScheduler_ExporterPanicDoesNotStopWorker(t *testing.T) {
	ctx := t.Context()
	probe := &schedulerProbe{onFlush: func() { panic("flush failed") }}
	var first sync.Once
	probe.onExport = func(Record) { first.Do(func() { panic("export failed") }) }
	healthy := &capturingExporter{}
	factory := New(Config{EmitMode: EmitAlways, Exporters: []Exporter{probe, healthy}})

	for _, name := range []string{"first", "second"} {
		arn := testArn(name)
		plugin := startTestPlugin(t, ctx, factory, durable.InvocationHookInfo{ExecutionArn: arn})
		plugin.OnInvocationEnd(ctx, durable.InvocationEndHookInfo{ExecutionArn: arn, Status: durable.PluginInvocationSucceeded})
	}

	if got := len(healthy.snapshot()); got != 2 {
		t.Errorf("the other exporter received %d records, want 2", got)
	}
	if got := len(probe.exportsOf(testArn("second"))); got != 1 {
		t.Errorf("the exporter that panicked received %d records of the next invocation, want 1", got)
	}
	if got := probe.flushCount(); got != 2 {
		t.Errorf("got %d Flush calls, want 2", got)
	}
}

// TestScheduler_WorkerRestartsAfterExit ends an invocation after the
// worker goroutine of an earlier invocation has exited. A new worker must
// export its record.
func TestScheduler_WorkerRestartsAfterExit(t *testing.T) {
	ctx := t.Context()
	probe := &schedulerProbe{}
	factory := New(Config{EmitMode: EmitAlways, Exporters: []Exporter{probe}})

	for _, name := range []string{"first", "second"} {
		arn := testArn(name)
		plugin := startTestPlugin(t, ctx, factory, durable.InvocationHookInfo{ExecutionArn: arn})
		plugin.OnInvocationEnd(ctx, durable.InvocationEndHookInfo{ExecutionArn: arn, Status: durable.PluginInvocationSucceeded})
		awaitCondition(t, "the worker to exit", func() bool {
			factory.scheduler.mu.Lock()
			defer factory.scheduler.mu.Unlock()
			return !factory.scheduler.running
		})
	}

	want := []string{testArn("first"), "flush", testArn("second"), "flush"}
	if got := probe.eventLog(); !slices.Equal(got, want) {
		t.Errorf("exporter calls = %v, want %v", got, want)
	}
}

// TestScheduler_ExportContextOutlivesHookContext asserts that Export
// receives the values of the context of the hook that scheduled the
// record, without the deadline of that context.
func TestScheduler_ExportContextOutlivesHookContext(t *testing.T) {
	ctx, cancel := context.WithDeadline(context.WithValue(t.Context(), probeCtxKey{}, "end"), time.Now().Add(time.Hour))
	defer cancel()
	probe := &schedulerProbe{}
	factory := New(Config{EmitMode: EmitAlways, Exporters: []Exporter{probe}})
	arn := testArn("ctx")
	plugin := startTestPlugin(t, ctx, factory, durable.InvocationHookInfo{ExecutionArn: arn})
	plugin.OnInvocationEnd(ctx, durable.InvocationEndHookInfo{ExecutionArn: arn, Status: durable.PluginInvocationSucceeded})

	exports := probe.exportsOf(arn)
	if len(exports) != 1 {
		t.Fatalf("got %d exports, want 1", len(exports))
	}
	got := exports[0].ctx
	if value, _ := got.Value(probeCtxKey{}).(string); value != "end" {
		t.Errorf("Export context value = %q, want the value of the hook context", value)
	}
	if gotDeadline, ok := got.Deadline(); ok {
		t.Errorf("Export context has the deadline %v, want no deadline", gotDeadline)
	}
}

// TestScheduler_HookContextEndDoesNotCancelExport ends the context of an
// invocation while the Export call of its end record is in progress. The
// context that Export received must not end.
func TestScheduler_HookContextEndDoesNotCancelExport(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	probe := &schedulerProbe{}
	entered, release := blockFirstExport(t, probe)
	factory := New(Config{EmitMode: EmitOnComplete, Exporters: []Exporter{probe}})
	arn := testArn("cancel")
	plugin := createTestPlugin(t, ctx, factory, durable.InvocationHookInfo{ExecutionArn: arn})
	done := make(chan struct{})
	go func() {
		defer close(done)
		plugin.OnInvocationEnd(ctx, durable.InvocationEndHookInfo{ExecutionArn: arn, Status: durable.PluginInvocationSucceeded})
	}()
	awaitSignal(t, entered)

	cancel()
	awaitSignal(t, done)
	exports := probe.exportsOf(arn)
	if len(exports) != 1 {
		t.Fatalf("got %d exports, want 1", len(exports))
	}
	if err := exports[0].ctx.Err(); err != nil {
		t.Errorf("the context of the Export call in progress ended with the hook context: %v", err)
	}
	release()
}

// exportOnlyExporter implements Exporter and not Flusher.
type exportOnlyExporter struct{ capturingExporter }

func (e *exportOnlyExporter) Export(ctx context.Context, record Record) error {
	return e.capturingExporter.Export(ctx, record)
}

// Flush hides the promoted method, so the type does not satisfy Flusher.
func (e *exportOnlyExporter) Flush(struct{}) {}

// TestScheduler_EndWithoutRecordOrFlusherStartsNoWorker ends a continuing
// invocation in EmitOnComplete with an exporter that does not implement
// Flusher. The end hook has nothing to wait for. So it must return without
// starting the worker.
func TestScheduler_EndWithoutRecordOrFlusherStartsNoWorker(t *testing.T) {
	ctx := t.Context()
	exp := &exportOnlyExporter{}
	factory := New(Config{EmitMode: EmitOnComplete, Exporters: []Exporter{exp}})
	if n := len(factory.scheduler.flushers); n != 0 {
		t.Fatalf("got %d flushers, want 0", n)
	}
	arn := testArn("pending")
	plugin := startTestPlugin(t, ctx, factory, durable.InvocationHookInfo{ExecutionArn: arn})
	plugin.OnInvocationEnd(ctx, durable.InvocationEndHookInfo{ExecutionArn: arn, Status: durable.PluginInvocationPending})

	factory.scheduler.mu.Lock()
	defer factory.scheduler.mu.Unlock()
	if factory.scheduler.running || len(factory.scheduler.flushWaiters) != 0 {
		t.Errorf("worker running = %v with %d flush requests, want no worker and no request", factory.scheduler.running, len(factory.scheduler.flushWaiters))
	}
	if n := len(exp.records); n != 0 {
		t.Errorf("got %d exports, want 0", n)
	}
}
