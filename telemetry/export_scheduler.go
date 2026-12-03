package telemetry

import (
	"context"
	"sync"
)

// exportSlot is the queue state of one invocation. Every field is
// protected by the mu of the exportScheduler that the slot is used with.
//
// A record is a complete snapshot of the execution. So a newer record of
// the invocation replaces a pending older one, and the older one is never
// exported. A record of another invocation has its own slot and is never
// replaced.
type exportSlot struct {
	// pending is the latest record that the worker has not taken yet.
	// It is nil when there is none. The slot is in the scheduler's queue
	// exactly while pending is non-nil. So the queue holds a slot at most
	// once.
	pending *Record

	// ctx is the context of the hook that scheduled pending.
	ctx context.Context

	// exporting is true while the worker exports a record of the slot.
	exporting bool

	// waiters are the finish calls that wait for the slot's latest
	// record. A slot with a waiter belongs to an invocation that is
	// ending.
	waiters []chan struct{}
}

// exportScheduler calls the exporters of one TelemetryPlugin. Every
// invocation that the plugin serves shares it.
//
// One worker goroutine makes every Export and Flush call. It exports one
// record at a time and runs every flush. So no exporter call of the
// plugin overlaps another, except the calls that send one record to the
// several exporters, which run at the same time.
//
// The worker serves the slots oldest first. A slot that is scheduled
// again after its record was taken goes to the back of the queue.
//
// The worker runs only while there is work. schedule and finish start it
// when none runs, and it exits when nothing waits. It runs on a goroutine
// of its own, because a hook can return at its deadline before its record
// is exported, and the record is still exported after that.
type exportScheduler struct {
	exporters []Exporter
	// flushers are the exporters that implement Flusher.
	flushers []Flusher

	mu sync.Mutex
	// queue holds the slots that have a pending record, oldest first.
	queue []*exportSlot
	// flushWaiters are the finish calls whose record was exported and
	// that wait for the next flush.
	flushWaiters []chan struct{}
	// running is true while a worker goroutine exists.
	running bool
}

func newExportScheduler(exporters []Exporter) *exportScheduler {
	s := &exportScheduler{exporters: exporters}
	for _, exp := range exporters {
		if f, ok := exp.(Flusher); ok {
			s.flushers = append(s.flushers, f)
		}
	}
	return s
}

// schedule makes record the pending record of slot and returns without
// waiting for the export. Export receives a context that has the values
// of ctx, is never canceled and has no deadline; see the exportSlot
// method.
func (s *exportScheduler) schedule(ctx context.Context, slot *exportSlot, record Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if slot.pending == nil {
		s.queue = append(s.queue, slot)
	}
	slot.pending = &record
	slot.ctx = ctx
	s.ensureWorkerLocked()
}

// finish waits until the latest record of slot was handed to every
// exporter and a flush that started after that has returned. A slot
// whose records were all exported waits for the flush only. Such a slot
// has nothing to wait for when no exporter implements Flusher, so finish
// returns at once.
//
// finish also returns when ctx ends. The request stays with the
// scheduler then. A record that the worker has not taken yet is still
// exported. An Export call that is in progress is not canceled; see the
// exportSlot method. The worker flushes after either.
func (s *exportScheduler) finish(ctx context.Context, slot *exportSlot) {
	done := make(chan struct{})
	s.mu.Lock()
	switch {
	case slot.pending != nil || slot.exporting:
		slot.waiters = append(slot.waiters, done)
	case len(s.flushers) > 0:
		s.flushWaiters = append(s.flushWaiters, done)
	default:
		s.mu.Unlock()
		return
	}
	s.ensureWorkerLocked()
	s.mu.Unlock()

	select {
	case <-done:
	case <-ctx.Done():
	}
}

// ensureWorkerLocked starts the worker unless one runs. Called with s.mu
// held.
func (s *exportScheduler) ensureWorkerLocked() {
	if s.running {
		return
	}
	s.running = true
	go s.run()
}

// run is the worker. Each turn exports the oldest queued record, if any,
// and then serves the flush requests, if any.
//
// A finish call whose record is queued waits for the records queued
// ahead of it, one per other invocation at most. After its record was
// exported it is a flush request. A flush request waits for at most one
// more export that no finish call waits for, however many records are
// queued.
func (s *exportScheduler) run() {
	for {
		s.mu.Lock()
		if len(s.queue) == 0 && len(s.flushWaiters) == 0 {
			// The check and the reset hold one lock. So work that
			// arrives later finds no worker and starts one.
			s.running = false
			s.mu.Unlock()
			return
		}
		var slot *exportSlot
		if len(s.queue) > 0 {
			slot = s.queue[0]
			s.queue = s.queue[1:]
		}
		s.mu.Unlock()

		if slot != nil {
			s.exportSlot(slot)
		}

		s.mu.Lock()
		waiting := len(s.flushWaiters) > 0
		s.mu.Unlock()
		if !waiting {
			continue
		}
		if len(s.flushers) > 0 {
			// The invocations that are ending share one flush. So
			// their records are exported before it.
			s.exportAwaited()
		}
		// The requests are taken before the flush starts. A request
		// that arrives during the flush waits for the next one: its
		// record may reach an exporter after the flush read that
		// exporter's buffer.
		s.mu.Lock()
		flushed := s.flushWaiters
		s.flushWaiters = nil
		s.mu.Unlock()
		s.flushAll()
		for _, done := range flushed {
			close(done)
		}
	}
}

// exportAwaited exports the queued records that a finish call waits for.
// The number of such slots is counted once, before the first export. So
// a slot that is scheduled again during the pass cannot delay the flush
// without bound.
func (s *exportScheduler) exportAwaited() {
	s.mu.Lock()
	n := 0
	for _, slot := range s.queue {
		if len(slot.waiters) > 0 {
			n++
		}
	}
	s.mu.Unlock()

	for range n {
		s.mu.Lock()
		var slot *exportSlot
		for i, queued := range s.queue {
			if len(queued.waiters) > 0 {
				slot = queued
				s.queue = append(s.queue[:i:i], s.queue[i+1:]...)
				break
			}
		}
		s.mu.Unlock()
		if slot == nil {
			return
		}
		s.exportSlot(slot)
	}
}

// exportSlot exports the pending record of slot. The caller has removed
// slot from the queue.
//
// The context of the hook that scheduled the record ends when its
// invocation returns. The worker can reach the record before or after
// that time. An exporter that honors the context would fail on a context
// that has ended, and the record would be lost. So Export receives a
// context with the values of the hook context that is never canceled and
// has no deadline.
func (s *exportScheduler) exportSlot(slot *exportSlot) {
	s.mu.Lock()
	record, ctx := slot.pending, slot.ctx
	slot.pending, slot.ctx = nil, nil
	slot.exporting = true
	s.mu.Unlock()

	s.exportRecord(context.WithoutCancel(ctx), *record)

	s.mu.Lock()
	defer s.mu.Unlock()
	slot.exporting = false
	if slot.pending != nil {
		// A newer record arrived during the export. The finish calls
		// wait for that one.
		return
	}
	if len(slot.waiters) > 0 {
		s.flushWaiters = append(s.flushWaiters, slot.waiters...)
		slot.waiters = nil
	}
}

// exportRecord sends record to every exporter at the same time and waits
// for all of them. An error or a panic of one exporter affects neither
// the other exporters nor the worker.
func (s *exportScheduler) exportRecord(ctx context.Context, record Record) {
	var wg sync.WaitGroup
	wg.Add(len(s.exporters))
	for _, exp := range s.exporters {
		go func() {
			defer wg.Done()
			defer func() { _ = recover() }()
			toSend := record
			if ml, ok := exp.(MeasuringSizeLimiter); ok {
				toSend = truncate(toSend, ml.MaxRecordSizeBytes(), ml.MeasureRecordSize)
			} else if rl, ok := exp.(RenderingSizeLimiter); ok {
				toSend = Truncate(toSend, rl.MaxRecordSizeBytes(), rl.Render)
			} else if limiter, ok := exp.(SizeLimiter); ok {
				toSend = Truncate(toSend, limiter.MaxRecordSizeBytes(), nil)
			}
			_ = exp.Export(ctx, toSend)
		}()
	}
	wg.Wait()
}

// flushAll calls Flush on every exporter that implements Flusher, one
// after another. An error or a panic of one does not stop the others.
func (s *exportScheduler) flushAll() {
	for _, f := range s.flushers {
		func() {
			defer func() { _ = recover() }()
			_ = f.Flush()
		}()
	}
}
