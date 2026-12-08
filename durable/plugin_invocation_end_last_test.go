package durable

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"
)

// hookLog records hook calls in the order they start.
type hookLog struct {
	mu     sync.Mutex
	events []string
}

func (l *hookLog) add(event string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, event)
}

func (l *hookLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.events)
}

// TestOperationAfterInvocationEndRunsWithoutHooks asserts that an
// operation a branch reaches after OnInvocationEnd calls no hook, and that
// its body still runs. The handler returns without awaiting a Go branch.
// OnInvocationEnd releases the branch, which then runs a virtual child
// context. A virtual child sends no START checkpoint, so nothing but the
// plugin gate keeps its hooks from being called.
func TestOperationAfterInvocationEndRunsWithoutHooks(t *testing.T) {
	for _, exit := range terminalExits {
		t.Run(exit.name, func(t *testing.T) {
			fake := &fakeLambda{}
			log := &hookLog{}
			entered := make(chan struct{})
			release := make(chan struct{})
			lateBodyRan := make(chan struct{})
			branchDone := make(chan struct{})

			plugin := Plugin{
				OnOperationStart: func(_ context.Context, info OperationHookInfo) {
					log.add("start:" + info.Name)
				},
				OnOperationEnd: func(_ context.Context, info OperationHookInfo) {
					log.add("end:" + info.Name)
				},
				WrapChildContextFn: func(ctx context.Context, info OperationHookInfo, fn func(context.Context) (any, error)) (any, error) {
					log.add("wrap:" + info.Name)
					return fn(ctx)
				},
				OnInvocationEnd: func(context.Context, InvocationEndHookInfo) {
					log.add("invocation-end")
					close(release)
				},
			}

			h := Wrap[string, string](func(ctx Context, _ string) (string, error) {
				_ = Go(ctx, "orphan", func(c Context) (string, error) {
					defer close(branchDone)
					close(entered)
					<-release
					return RunInChildContext(c, "late", func(Context) (string, error) {
						close(lateBodyRan)
						return "late", nil
					}, WithChildVirtual())
				})
				// The branch's own wrap hook has returned to its body
				// by now. So it cannot start while OnInvocationEnd
				// runs, and OnInvocationEnd is the last hook call.
				<-entered
				return exit.finish()
			}, withLambdaAPI(fake), withTestPlugins(plugin))

			raw, err := h(context.Background(), stepPayload(`""`))
			if err != nil {
				t.Fatalf("Invoke error: %v", err)
			}
			if resp := parseResponse(t, raw); resp.Status != exit.wantStatus {
				t.Fatalf("status = %q, want %q", resp.Status, exit.wantStatus)
			}

			select {
			case <-lateBodyRan:
			case <-time.After(orphanExitTiming):
				t.Fatal("the late child context's body did not run")
			}
			select {
			case <-branchDone:
			case <-time.After(orphanExitTiming):
				t.Fatal("the unawaited branch did not return")
			}

			events := log.snapshot()
			if last := events[len(events)-1]; last != "invocation-end" {
				t.Errorf("hook calls = %v, want invocation-end last", events)
			}
			for _, e := range []string{"start:late", "wrap:late", "end:late"} {
				if slices.Contains(events, e) {
					t.Errorf("hook calls = %v, want no %q", events, e)
				}
			}
		})
	}
}

// TestInvocationEndWaitsForRunningNotificationHook asserts that
// OnInvocationEnd starts only after a notification hook that an unawaited
// branch is running has returned.
func TestInvocationEndWaitsForRunningNotificationHook(t *testing.T) {
	fake := &fakeLambda{}
	log := &hookLog{}
	hookRunning := make(chan struct{})
	releaseHook := make(chan struct{})
	invocationEnded := make(chan struct{})

	plugin := Plugin{
		OnOperationStart: func(_ context.Context, info OperationHookInfo) {
			if info.Name != "slow" {
				return
			}
			close(hookRunning)
			<-releaseHook
			log.add("slow-start-returned")
		},
		OnInvocationEnd: func(context.Context, InvocationEndHookInfo) {
			log.add("invocation-end")
			close(invocationEnded)
		},
	}

	h := Wrap[string, string](func(ctx Context, _ string) (string, error) {
		_ = Go(ctx, "orphan", func(c Context) (string, error) {
			return RunInChildContext(c, "slow", func(Context) (string, error) {
				return "slow", nil
			}, WithChildVirtual())
		})
		<-hookRunning
		return "handler-done", nil
	}, withLambdaAPI(fake), withTestPlugins(plugin))

	type outcome struct {
		raw []byte
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		raw, err := h(context.Background(), stepPayload(`""`))
		done <- outcome{raw, err}
	}()

	select {
	case <-invocationEnded:
		t.Fatal("OnInvocationEnd started while OnOperationStart was still running")
	case <-time.After(200 * time.Millisecond):
	}
	close(releaseHook)

	select {
	case out := <-done:
		if out.err != nil {
			t.Fatalf("Invoke error: %v", out.err)
		}
		if resp := parseResponse(t, out.raw); resp.Status != invocationSucceeded {
			t.Fatalf("status = %q, want %q", resp.Status, invocationSucceeded)
		}
	case <-time.After(orphanExitTiming):
		t.Fatal("the invocation did not return after the hook was released")
	}

	want := []string{"slow-start-returned", "invocation-end"}
	if got := log.snapshot(); !slices.Equal(got, want) {
		t.Errorf("hook calls = %v, want %v", got, want)
	}
}

// TestInvocationEndWaitIsBoundedByContext asserts that the wait for a
// running notification hook stops when the invocation's context ends.
// OnInvocationEnd then starts while the hook is still running, and the
// invocation returns.
func TestInvocationEndWaitIsBoundedByContext(t *testing.T) {
	fake := &fakeLambda{}
	hookRunning := make(chan struct{})
	releaseHook := make(chan struct{})
	hookReturned := make(chan struct{})
	// The hook closes hookReturned only when it ran. So the cleanup waits
	// for it only then, and a test that failed before the hook ran ends.
	defer func() {
		close(releaseHook)
		select {
		case <-hookRunning:
			<-hookReturned
		default:
		}
	}()
	invocationEnded := make(chan struct{})

	plugin := Plugin{
		OnOperationStart: func(_ context.Context, info OperationHookInfo) {
			if info.Name != "slow" {
				return
			}
			defer close(hookReturned)
			close(hookRunning)
			<-releaseHook
		},
		OnInvocationEnd: func(context.Context, InvocationEndHookInfo) {
			close(invocationEnded)
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := Wrap[string, string](func(ctx Context, _ string) (string, error) {
		_ = Go(ctx, "orphan", func(c Context) (string, error) {
			return RunInChildContext(c, "slow", func(Context) (string, error) {
				return "slow", nil
			}, WithChildVirtual())
		})
		<-hookRunning
		return "handler-done", nil
	}, withLambdaAPI(fake), withTestPlugins(plugin))

	done := make(chan error, 1)
	go func() {
		_, err := h(ctx, stepPayload(`""`))
		done <- err
	}()

	select {
	case <-invocationEnded:
		t.Fatal("OnInvocationEnd started before the context ended")
	case <-time.After(200 * time.Millisecond):
	}
	cancel()

	select {
	case <-invocationEnded:
	case <-time.After(orphanExitTiming):
		t.Fatal("OnInvocationEnd did not start after the context ended")
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Invoke error: %v", err)
		}
	case <-time.After(orphanExitTiming):
		t.Fatal("the invocation did not return after the context ended")
	}
}

// TestInvocationEndWaitStopsBeforeDeadline asserts that the wait for a
// running notification hook stops pluginDrainReserve before the deadline of
// the invocation's context. OnInvocationEnd then starts with most of the
// reserve left before the deadline.
func TestInvocationEndWaitStopsBeforeDeadline(t *testing.T) {
	fake := &fakeLambda{}
	hookRunning := make(chan struct{})
	releaseHook := make(chan struct{})
	hookReturned := make(chan struct{})
	// The hook closes hookReturned only when it ran. So the cleanup waits
	// for it only then, and a test that failed before the hook ran ends.
	defer func() {
		close(releaseHook)
		select {
		case <-hookRunning:
			<-hookReturned
		default:
		}
	}()

	// The wait is expected to last waitFor: the deadline is that long
	// after the reserve.
	const waitFor = 400 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), pluginDrainReserve+waitFor)
	defer cancel()

	deadline, _ := ctx.Deadline()

	// endRemaining receives the time left before the deadline as
	// OnInvocationEnd starts.
	endRemaining := make(chan time.Duration, 1)
	plugin := Plugin{
		OnOperationStart: func(_ context.Context, info OperationHookInfo) {
			if info.Name != "slow" {
				return
			}
			defer close(hookReturned)
			close(hookRunning)
			<-releaseHook
		},
		OnInvocationEnd: func(context.Context, InvocationEndHookInfo) {
			endRemaining <- time.Until(deadline)
		},
	}

	h := Wrap[string, string](func(ctx Context, _ string) (string, error) {
		_ = Go(ctx, "orphan", func(c Context) (string, error) {
			return RunInChildContext(c, "slow", func(Context) (string, error) {
				return "slow", nil
			}, WithChildVirtual())
		})
		<-hookRunning
		return "handler-done", nil
	}, withLambdaAPI(fake), withTestPlugins(plugin))

	done := make(chan error, 1)
	go func() {
		_, err := h(ctx, stepPayload(`""`))
		done <- err
	}()

	select {
	case <-endRemaining:
		t.Fatal("OnInvocationEnd started without waiting for the running hook")
	case <-time.After(waitFor / 4):
	}
	select {
	case remaining := <-endRemaining:
		if remaining > pluginDrainReserve {
			t.Errorf("time before the deadline at OnInvocationEnd = %v, want at most %v: the invocation did not wait for the running hook", remaining, pluginDrainReserve)
		}
		// Half the reserve allows for scheduling delay on a loaded host.
		if remaining < pluginDrainReserve/2 {
			t.Errorf("time before the deadline at OnInvocationEnd = %v, want at least %v", remaining, pluginDrainReserve/2)
		}
	case <-time.After(orphanExitTiming):
		t.Fatal("OnInvocationEnd did not start")
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Invoke error: %v", err)
		}
	case <-time.After(orphanExitTiming):
		t.Fatal("the invocation did not return")
	}
}

// TestOperationChangeWaitStopsBeforeDeadline asserts that the wait for a
// running OnOperationChange hook stops pluginDrainReserve before the
// deadline of the invocation's context. OnInvocationEnd then starts with
// most of the reserve left.
func TestOperationChangeWaitStopsBeforeDeadline(t *testing.T) {
	releaseHook := make(chan struct{})
	hookReturned := make(chan struct{})
	hookRunning := make(chan struct{})
	var hookOnce sync.Once
	defer func() {
		close(releaseHook)
		select {
		case <-hookRunning:
			<-hookReturned
		default:
		}
	}()

	const waitFor = 400 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), pluginDrainReserve+waitFor)
	defer cancel()
	deadline, _ := ctx.Deadline()

	endRemaining := make(chan time.Duration, 1)
	plugin := Plugin{
		OnOperationChange: func(context.Context, OperationChangeHookInfo) {
			hookOnce.Do(func() {
				defer close(hookReturned)
				close(hookRunning)
				<-releaseHook
			})
		},
		OnInvocationEnd: func(context.Context, InvocationEndHookInfo) {
			endRemaining <- time.Until(deadline)
		},
	}

	h := Wrap[string, string](func(ctx Context, _ string) (string, error) {
		return Step(ctx, "work", func(StepContext) (string, error) { return "done", nil })
	}, withLambdaAPI(stepEchoClient{}), withTestPlugins(plugin))

	done := make(chan error, 1)
	go func() {
		_, err := h(ctx, stepPayload(`""`))
		done <- err
	}()

	select {
	case <-hookRunning:
	case <-time.After(orphanExitTiming):
		t.Fatal("OnOperationChange was not called")
	}
	select {
	case remaining := <-endRemaining:
		if remaining > pluginDrainReserve {
			t.Errorf("time before the deadline at OnInvocationEnd = %v, want at most %v: the invocation did not wait for OnOperationChange", remaining, pluginDrainReserve)
		}
		// Half the reserve allows for scheduling delay on a loaded host.
		if remaining < pluginDrainReserve/2 {
			t.Errorf("time before the deadline at OnInvocationEnd = %v, want at least %v", remaining, pluginDrainReserve/2)
		}
	case <-time.After(orphanExitTiming):
		t.Fatal("OnInvocationEnd did not start")
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Invoke error: %v", err)
		}
	case <-time.After(orphanExitTiming):
		t.Fatal("the invocation did not return")
	}
}

// TestInvocationReturnsBeforeDeadlineWhenInvocationEndBlocks asserts that
// the invocation stops waiting for OnInvocationEnd pluginEndReserve before
// the deadline of its context, and returns its response.
func TestInvocationReturnsBeforeDeadlineWhenInvocationEndBlocks(t *testing.T) {
	fake := &fakeLambda{}
	hookRunning := make(chan struct{})
	releaseHook := make(chan struct{})
	hookReturned := make(chan struct{})
	// The hook closes hookReturned only when it ran. So the cleanup waits
	// for it only then, and a test that failed before the hook ran ends.
	defer func() {
		close(releaseHook)
		select {
		case <-hookRunning:
			<-hookReturned
		default:
		}
	}()

	plugin := Plugin{
		OnInvocationEnd: func(context.Context, InvocationEndHookInfo) {
			defer close(hookReturned)
			close(hookRunning)
			<-releaseHook
		},
	}
	h := Wrap[string, string](func(Context, string) (string, error) {
		return "handler-done", nil
	}, withLambdaAPI(fake), withTestPlugins(plugin))

	// The deadline is far enough away that a response at the deadline is
	// distinguishable from one at the reserve.
	const timeout = 10 * pluginEndReserve
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	deadline, _ := ctx.Deadline()

	raw, err := h(ctx, stepPayload(`""`))
	remaining := time.Until(deadline)
	if err != nil {
		t.Fatalf("Invoke error: %v", err)
	}
	if resp := parseResponse(t, raw); resp.Status != invocationSucceeded {
		t.Fatalf("status = %q, want %q", resp.Status, invocationSucceeded)
	}
	if remaining > pluginEndReserve {
		t.Errorf("time before the deadline at the response = %v, want at most %v: the invocation did not wait for OnInvocationEnd", remaining, pluginEndReserve)
	}
	// Without the reserve the wait lasts until the deadline, so the
	// response then arrives at or after it.
	if remaining <= 0 {
		t.Errorf("time before the deadline at the response = %v, want a response before the deadline", remaining)
	}
}

// TestDispatcherAfterInvocationEnd covers the dispatcher's gate directly.
func TestDispatcherAfterInvocationEnd(t *testing.T) {
	t.Run("notification is not called", func(t *testing.T) {
		for _, plugins := range []int{1, 3} {
			registered := make([]Plugin, plugins)
			for i := range registered {
				registered[i].OnInvocationEnd = func(context.Context, InvocationEndHookInfo) {}
			}
			d := newPluginDispatcher(registered)
			var mu sync.Mutex
			var before, ends, after int
			count := func(n *int) func(*Plugin) {
				return func(*Plugin) {
					mu.Lock()
					defer mu.Unlock()
					*n++
				}
			}
			dispatchNotification(d, count(&before))
			d.end(context.Background())
			dispatchInvocationEnd(d, context.Background(), count(&ends))
			dispatchNotification(d, count(&after))
			if before != plugins || ends != plugins || after != 0 {
				t.Errorf("%d plugins: calls before, at, after end = %d, %d, %d; want %d, %d, 0",
					plugins, before, ends, after, plugins, plugins)
			}
		}
	})

	t.Run("wrap hook is not called and the body runs", func(t *testing.T) {
		wrapped := 0
		d := newPluginDispatcher([]Plugin{{
			WrapChildContextFn: func(ctx context.Context, _ OperationHookInfo, fn func(context.Context) (any, error)) (any, error) {
				wrapped++
				return fn(ctx)
			},
		}})
		run := func() (any, error) {
			return wrapChain(d, context.Background(), func(p *Plugin) wrapHook {
				return func(ctx context.Context, next wrapBody) (any, error) {
					return p.WrapChildContextFn(ctx, OperationHookInfo{}, next)
				}
			}, func(context.Context) (any, error) { return "body", nil })
		}

		if got, err := run(); got != "body" || err != nil || wrapped != 1 {
			t.Fatalf("before end: result = %v, %v with %d wrap calls; want body, nil with 1", got, err, wrapped)
		}
		d.end(context.Background())
		dispatchInvocationEnd(d, context.Background(), func(*Plugin) {})
		if got, err := run(); got != "body" || err != nil || wrapped != 1 {
			t.Errorf("after end: result = %v, %v with %d wrap calls; want body, nil with 1", got, err, wrapped)
		}
	})

	// The first plugin's wrap hook is running when the invocation ends,
	// and it calls fn afterwards. The second plugin's wrap hook would
	// start then, so it must be skipped.
	t.Run("an inner wrap hook is not called when the outer hook calls fn after the end", func(t *testing.T) {
		outerRunning := make(chan struct{})
		releaseOuter := make(chan struct{})
		innerCalls := 0
		wrapWith := func(before func()) func(context.Context, OperationHookInfo, func(context.Context) (any, error)) (any, error) {
			return func(ctx context.Context, _ OperationHookInfo, fn func(context.Context) (any, error)) (any, error) {
				before()
				return fn(ctx)
			}
		}
		d := newPluginDispatcher([]Plugin{
			{WrapChildContextFn: wrapWith(func() {
				close(outerRunning)
				<-releaseOuter
			})},
			{WrapChildContextFn: wrapWith(func() { innerCalls++ })},
		})

		type outcome struct {
			result any
			err    error
		}
		done := make(chan outcome, 1)
		go func() {
			result, err := wrapChain(d, context.Background(), func(p *Plugin) wrapHook {
				return func(ctx context.Context, next wrapBody) (any, error) {
					return p.WrapChildContextFn(ctx, OperationHookInfo{}, next)
				}
			}, func(context.Context) (any, error) { return "body", nil })
			done <- outcome{result, err}
		}()

		<-outerRunning
		d.end(context.Background())
		dispatchInvocationEnd(d, context.Background(), func(*Plugin) {})
		close(releaseOuter)

		select {
		case out := <-done:
			if out.result != "body" || out.err != nil {
				t.Errorf("result = %v, %v; want body, nil", out.result, out.err)
			}
		case <-time.After(orphanExitTiming):
			t.Fatal("the wrap chain did not return")
		}
		if innerCalls != 0 {
			t.Errorf("inner wrap hook calls = %d, want 0", innerCalls)
		}
	})

	// The context has ended before the dispatch, so no time is left to
	// wait. OnInvocationEnd still starts, and the dispatch returns without
	// waiting for it.
	t.Run("the end dispatch does not wait when the context has ended", func(t *testing.T) {
		hookRunning := make(chan struct{})
		releaseHook := make(chan struct{})
		hookReturned := make(chan struct{})
		d := newPluginDispatcher([]Plugin{{OnInvocationEnd: func(context.Context, InvocationEndHookInfo) {
			defer close(hookReturned)
			close(hookRunning)
			<-releaseHook
		}}})
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		returned := make(chan struct{})
		go func() {
			defer close(returned)
			d.end(ctx)
			dispatchInvocationEnd(d, ctx, func(p *Plugin) {
				p.OnInvocationEnd(ctx, InvocationEndHookInfo{})
			})
		}()
		select {
		case <-returned:
		case <-time.After(orphanExitTiming):
			t.Error("the dispatch waited for OnInvocationEnd after the context ended")
		}
		select {
		case <-hookRunning:
		case <-time.After(orphanExitTiming):
			t.Error("OnInvocationEnd did not start")
		}
		close(releaseHook)
		select {
		case <-hookRunning:
			<-hookReturned
		default:
		}
	})

	// A hook can reach a second dispatch on its own goroutine, for example
	// by starting an operation on the context it received. The invocation
	// end waits for the hook, so the second dispatch must return without
	// waiting for the invocation end.
	t.Run("a dispatch inside a hook returns while the end waits", func(t *testing.T) {
		d := newPluginDispatcher(make([]Plugin, 1))
		hookRunning := make(chan struct{})
		endStarted := make(chan struct{})
		nestedCalled := false
		hookDone := make(chan struct{})
		go func() {
			defer close(hookDone)
			dispatchNotification(d, func(*Plugin) {
				close(hookRunning)
				<-endStarted
				// Wait until the end has marked the dispatcher.
				for !d.hasEnded() {
					time.Sleep(time.Millisecond)
				}
				dispatchNotification(d, func(*Plugin) { nestedCalled = true })
			})
		}()

		<-hookRunning
		endDone := make(chan struct{})
		go func() {
			defer close(endDone)
			close(endStarted)
			d.end(context.Background())
			dispatchInvocationEnd(d, context.Background(), func(*Plugin) {})
		}()

		for _, ch := range []chan struct{}{hookDone, endDone} {
			select {
			case <-ch:
			case <-time.After(orphanExitTiming):
				t.Fatal("the hook and the invocation end waited for each other")
			}
		}
		if nestedCalled {
			t.Error("the dispatch inside the hook called a hook after the end began")
		}
	})
}
