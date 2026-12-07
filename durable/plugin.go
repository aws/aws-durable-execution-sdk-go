package durable

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"
)

// Plugin is an EXPERIMENTAL instrumentation plugin that observes the
// lifecycle events of one durable execution invocation. Plugins implement
// only the hooks they need by setting non-nil function fields; nil fields
// are skipped with zero overhead. A Plugin is not registered directly: a
// [PluginFactory] registered with [WithPlugins] returns one Plugin per
// invocation, and that Plugin serves that invocation alone. Construct a
// Plugin with keyed fields: a minor release may add hook fields.
//
// # Experimental
//
// The plugin API is experimental. It comprises this type, [PluginFactory],
// [PluginFactoryFunc], [PluginRegistration], [RegisteredPluginFactory],
// [WithPlugins],
// [WithPluginChildOperationsDepth], the hook info types
// ([InvocationHookInfo], [InvocationEndHookInfo], [OperationHookInfo],
// [AttemptHookInfo], [AttemptEndHookInfo], [OperationChangeHookInfo]), and
// the [PluginInvocationStatus], [PluginOperationStatus], and
// [PluginAttemptOutcome] constants. Any of it may change or be removed in a
// minor release. It is the one exception to the compatibility promise of
// the module's v1 releases. Construct Plugin and the hook info types
// with keyed fields, because fields may be added, and tolerate status and
// outcome values you do not know. The release notes record each change to
// the plugin API.
//
// # Dispatch
//
// The notification hooks (the On* fields) are dispatched synchronously at
// the lifecycle point they report. The dispatching goroutine is the one
// that reached the point: the goroutine that received the invocation for
// the invocation-level hooks, and the goroutine that runs the operation for
// the operation-level hooks. It calls every registered plugin's hook and
// waits for all of them to return before it proceeds. With one registered
// plugin the hook runs on the dispatching goroutine itself. With several,
// each plugin's hook runs on a goroutine started for that dispatch, and
// the dispatching goroutine joins them all before it proceeds; the hooks of
// different plugins for one notification may therefore run in parallel,
// and no order is defined among them. In this documentation, a hook that
// is "dispatched from" a goroutine runs on that goroutine when one plugin
// is registered and on a goroutine that the dispatch joins when several
// are. Either way the dispatching goroutine waits, so a slow hook delays
// execution for as long as it runs. OnInvocationEnd is the one exception:
// it always runs on a goroutine started for its dispatch, and the wait for
// it is bounded, as the Concurrency section states. A hook receives a copy of its info, so
// it cannot alter the operation it observes. A notification hook that
// panics is recovered and the panic discarded; the hook never affects
// execution.
//
// OnOperationChange is the one exception to "the goroutine that reached the
// point". A checkpoint response that changes an operation's status queues
// one report and does not wait for the hook. One goroutine per invocation
// dispatches the queued reports, one at a time, in the order the responses
// arrived. So a slow OnOperationChange hook delays the later reports and
// the end of the invocation, and never a checkpoint.
//
// The wrap hooks (the Wrap* fields) run on the dispatching goroutine
// however many plugins are registered. They compose in registration order:
// the plugin at index 0 is outermost, and each hook receives the next as
// fn. See the wrap-hook contract below.
//
// Hooks fire in this order within one invocation: OnInvocationStart, then
// WrapInvocation around the handler. The operation-level hooks fire inside
// the handler as the operations run. OnOperationChange fires while the
// handler runs, once for each checkpoint response that changes the status
// of at least one operation. OnInvocationEnd fires last, once the
// invocation's outcome is decided and recorded and every queued
// OnOperationChange report is dispatched. Exactly one OnInvocationStart and
// exactly one OnInvocationEnd fire per invocation. No hook of this
// paragraph starts after OnInvocationEnd is dispatched; the Concurrency
// section states what that means for a branch the handler did not await.
// Every operation-level hook receives an
// [OperationHookInfo] whose IsReplay reports whether the operation is
// replayed from a checkpoint; each hook's documentation states when it
// fires on replay. An operation beyond the depth set by
// [WithPluginChildOperationsDepth] fires no operation-level hook.
//
// # Concurrency
//
// Hook dispatches from concurrent branches of one execution run in
// parallel. The items of a [Map] or [Parallel] with a concurrency above
// one, the bodies started by [Go], [StepAsync], [RunInChildContextAsync],
// and the other Async variants, and the operations nested inside them each
// dispatch their operation-level hooks from their own goroutine, and the
// SDK does not serialize those dispatches. EnrichLogContext runs on the
// goroutine that logs, which may be any goroutine holding a [Context] or
// [StepContext]. Every field of a Plugin must therefore be safe for
// concurrent use from multiple goroutines: a hook that mutates state shared
// with other hooks or with user code must guard it with its own
// synchronization. Under this contract the SDK is free of data races; the
// package tests exercise every hook from concurrent branches under the race
// detector.
//
// The invocation-level hooks (OnInvocationStart, WrapInvocation,
// OnInvocationEnd) are dispatched in sequence from the goroutine that
// received the invocation: each dispatch completes before the next begins.
// So within one invocation, one plugin's invocation-level hooks never
// overlap one another. OnOperationChange is dispatched from its own
// goroutine, one report at a time. So one plugin's OnOperationChange calls
// never overlap one another, and every one of them starts after
// OnInvocationStart completes. Every one of them completes before
// OnInvocationEnd is dispatched, with one exception. The invocation stops
// waiting for them 500 ms before the deadline of its context, so
// OnInvocationEnd keeps time to run, and when the context ends. Then the
// reports not yet dispatched are dropped, and a call
// already in progress may still be running while OnInvocationEnd runs. So
// a plugin that shares state between OnOperationChange and OnInvocationEnd
// must synchronize it. An OnOperationChange call may run concurrently with
// WrapInvocation, with any operation-level hook, and with
// EnrichLogContext. The hooks of one operation are
// dispatched in sequence from the goroutine that runs the operation, in
// the order start, attempt hooks, wrap hook, end, each completing before
// the next is dispatched. So one plugin's hooks for one operation never
// overlap one another either. These guarantees hold per plugin: with
// several plugins registered, the hooks of different plugins for the same
// notification run in parallel, as the Dispatch section states. No
// guarantee extends across operations or across invocations: a hook for
// one operation may run concurrently with a hook for another operation on
// a concurrent branch, and EnrichLogContext may run concurrently with any
// hook.
//
// OnInvocationEnd is the last hook the SDK starts. A handler can return
// without awaiting a branch it started with [Go] or an Async variant. That
// branch keeps running, and it can reach an operation after the invocation
// has ended. The SDK then applies three rules:
//
//   - A notification hook (an On* field other than OnOperationChange) that
//     is already running when the invocation ends is waited for. The
//     OnInvocationEnd dispatch begins after it returns. The wait stops
//     500 ms before the deadline of the invocation's context, so
//     OnInvocationEnd keeps time to run. It also stops when the context
//     ends. When the wait stops first, that hook may still be running
//     while OnInvocationEnd runs. So a plugin that shares
//     state between a notification hook and OnInvocationEnd must
//     synchronize it.
//   - A notification hook or a wrap hook that would start after the
//     OnInvocationEnd dispatch has begun is not called. The body that the
//     wrap hook would have received runs without it. The SDK decides this
//     just before it calls the hook, and it holds no lock during a wrap
//     hook call. So a wrap hook that the SDK decided to call just before
//     the dispatch began can start while OnInvocationEnd runs. The next
//     rule covers it.
//   - A wrap hook that is already running is not waited for, because it
//     contains user code. So the part of a wrap hook that follows its call
//     to fn can run during or after OnInvocationEnd, or not at all when
//     the process stops first. A plugin that shares state between a wrap
//     hook and OnInvocationEnd must synchronize it.
//
// OnOperationChange follows its own rule, stated above. EnrichLogContext
// is not a lifecycle hook and can run after OnInvocationEnd.
//
// The invocation waits for OnInvocationEnd to return, until 50 ms before
// the deadline of its context or until the context ends. It then returns
// its response. So an OnInvocationEnd call that takes longer is still
// running when the invocation returns, and it may never complete. A
// context without a deadline applies neither this bound nor the 500 ms
// bound above: each wait then lasts until the hooks return or the context
// ends.
//
// The two bounds apply to the waits named here and to no earlier work.
// Before these waits, the invocation waits for the handler and for the
// checkpoint calls already sent, until its context ends. It also calls the
// OnOperationEnd hooks of the operations the handler did not reach. When
// that work lasts beyond the 500 ms point, the queued OnOperationChange
// reports are dropped and a running notification hook is not waited for.
// When it lasts beyond the 50 ms point, OnInvocationEnd still starts, and
// the invocation returns its response without waiting for it.
//
// # Wrap hooks
//
// WrapInvocation, WrapOperationAttemptFn, and WrapChildContextFn receive
// the wrapped work as fn and must call fn exactly once, returning its
// result. fn takes a [context.Context]. The context a hook passes to fn
// becomes the parent of the context the wrapped user code observes: the
// handler's [Context] for WrapInvocation, the [StepContext] of a step body
// or condition check for WrapOperationAttemptFn, and the child [Context]
// for WrapChildContextFn. A hook that attaches a value to the ctx it
// received and passes the derived context to fn makes that value readable
// inside the user code, and inside every hook nested further in. A hook
// that passes the ctx it received unchanged causes no behavior change. A
// nil context is treated as the ctx the hook received.
//
// The SDK preserves the cancellation, the deadline, and the values of the
// context it gave the outermost hook. When a hook passes fn any context
// other than the one it received, the user code observes a context that is
// cancelled when either context is cancelled, reports the earlier of the
// two deadlines, and falls back to the SDK's context for values the hook's
// context lacks. This holds whether or not the hook's context descends from
// the SDK's. A hook therefore cannot detach the wrapped work from the
// invocation's cancellation or deadline. That merged context is cancelled
// once fn returns; user code must not keep using it after the step body,
// condition check, child context function, or handler it was given to has
// returned.
//
// The SDK runs the wrapped work at most once regardless of what the hook
// does. A hook that calls fn again receives the first call's result; the
// context passed to the later call is ignored. A hook that panics is
// contained: if it panics before calling fn, the SDK runs fn once with the
// ctx the hook received and uses that result; if it panics after calling
// fn, the SDK uses the result fn already produced. If fn itself panics,
// that panic reaches the SDK as it would without the hook, even if the hook
// recovers it and returns normally or calls fn again. A hook that panics
// while fn is still running on another goroutine fails the wrapped work
// with an error; fn is still not run again.
//
// The error fn returns may be the SDK's internal signal that the invocation
// is suspending. A wrap hook must return fn's result and error unchanged;
// a hook that replaces the error breaks suspension and replay.
//
// # Work that depends on the registered hooks
//
// The SDK does the following work only when at least one plugin of the
// invocation sets the hook that reads the result of that work:
//
//   - OnOperationChange or OnInvocationEnd is set: the SDK tracks which
//     operations changed status during the invocation. Before it
//     dispatches OnInvocationEnd, it waits for the checkpoint calls still
//     in flight.
//   - OnOperationChange is set: the SDK builds the Operations and
//     UpdatedOperations maps of each [OperationChangeHookInfo].
//   - OnInvocationEnd is set: the SDK builds the Operations map of
//     [InvocationEndHookInfo].
//
// So when no plugin of the invocation sets either hook, the SDK does none
// of this work. The Operations map of [InvocationHookInfo] is different.
// The SDK builds it whenever a [PluginFactory] is registered, because the
// factory receives the map before any plugin exists.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// future releases.
type Plugin struct {
	// OnInvocationStart is called once at the start of each Lambda
	// invocation of the execution, before the user handler runs. It is
	// the first hook of the invocation: it fires before WrapInvocation
	// and before every OnOperationChange. It fires on the first invocation and on
	// every later one; IsFirstInvocation on the info tells them apart.
	// The info's Operations map is a snapshot of every checkpointed
	// operation as the invocation begins. It is dispatched from the
	// goroutine that received the invocation, in the sense the Dispatch
	// section of [Plugin] defines: on that goroutine with one plugin
	// registered, on a goroutine the dispatch joins with several. It
	// never overlaps another invocation-level hook of the same plugin.
	OnInvocationStart func(ctx context.Context, info InvocationHookInfo)

	// OnInvocationEnd is called once when the invocation ends, with the
	// invocation's status: Succeeded or Failed when the execution has
	// finished, Pending when the invocation suspended on an operation that
	// completes later, and Retrying when the invocation returned an error
	// to Lambda and the service will invoke the execution again. See the
	// [PluginInvocationStatus] constants. It is the last hook of the
	// invocation: WrapInvocation and the hooks of every operation the
	// handler awaited have returned before it fires. It is also the last
	// hook the SDK starts: no hook is called for an operation that a
	// branch the handler did not await reaches afterwards. The
	// Concurrency section of [Plugin] states the rules. On Succeeded it
	// fires only after the result has been recorded, so a plugin never
	// reports a success the execution has not committed. It fires on
	// every invocation, whether the handler completed, suspended, or
	// failed. It runs on a goroutine started for its dispatch. The
	// goroutine that received the invocation waits for it until 50 ms
	// before the deadline of the invocation's context, and then returns
	// the response. So the hook must finish its work before that point.
	OnInvocationEnd func(ctx context.Context, info InvocationEndHookInfo)

	// OnOperationStart is called when a durable operation begins in this
	// invocation, before the operation's body, attempt hooks, and wrap
	// hooks, and before any hook of an operation nested inside it. Each
	// operation dispatches at most one start per invocation. An
	// operation that runs live reports [PluginOperationStarted] with
	// IsReplay false. An operation that is re-entered before it settled
	// reports its checkpointed status with IsReplay true. An operation
	// replayed from a terminal checkpoint dispatches no start, because
	// the invocation that started it dispatched the start. A Step whose
	// retry is scheduled and not yet due dispatches no hook until the
	// attempt runs. A child context under [WithChildVirtual] has no
	// checkpoint, so it dispatches a start, with IsReplay true, on every
	// invocation that replays it. Each operation's own documentation
	// states any further detail of its replayed events. It is dispatched
	// from the goroutine that runs the operation: on that goroutine with
	// one plugin registered, on a goroutine the dispatch joins with
	// several. Starts of concurrent operations may run in parallel.
	OnOperationStart func(ctx context.Context, info OperationHookInfo)

	// OnOperationEnd is called when a durable operation reaches a
	// terminal status: Succeeded, Failed, TimedOut, Stopped, or
	// Cancelled. Each operation dispatches at most one end per
	// invocation, after OnOperationAttemptEnd of its final attempt and,
	// for a context operation, after its body has returned.
	//
	// One rule decides which invocation dispatches the end. It applies
	// to every operation type. An invocation dispatches the end of an
	// operation when the outcome is new to that invocation. An outcome
	// is new in two cases:
	//
	//   - The outcome was recorded or delivered while the invocation
	//     ran. A live operation records its outcome with its terminal
	//     checkpoint. A checkpoint response or a poll can deliver the
	//     outcome of a [Wait], a callback, or an [Invoke].
	//   - The invocation lists the operation in
	//     [InvocationHookInfo].UpdatedOperations. The outcome was
	//     recorded while no invocation ran: a [Wait] elapsed, a
	//     callback was resolved, or an [Invoke] finished.
	//
	// Such an end reports IsReplay false, with the checkpointed
	// timestamps, result, and error. An invocation that replays an
	// operation whose outcome is not new dispatches no end for it.
	//
	// The end is dispatched when the handler reaches the operation. The
	// handler can also end the invocation without reaching an operation
	// whose outcome is new. Then the end of a [Wait], a callback, or an
	// [Invoke] is dispatched after the handler returns and before
	// OnInvocationEnd. These ends are ordered by EndTimestamp, and they
	// obey [WithPluginChildOperationsDepth]. They are not dispatched
	// when the invocation ends with [PluginInvocationRetrying], because
	// the retry observes the same outcomes again. An operation of any
	// other type that the handler does not reach dispatches no end. A
	// plugin reads its outcome from [InvocationHookInfo].Operations.
	//
	// An end can repeat. When an invocation fails and is retried, the
	// retry can list in UpdatedOperations an operation whose end the
	// failed invocation dispatched. The retry then dispatches that end
	// again, with IsReplay false and the same timestamps, result, and
	// error. So a plugin that must act once per operation deduplicates
	// on [OperationHookInfo].ID.
	//
	// A child context under [WithChildVirtual] has no checkpoint, so it
	// dispatches an end, with IsReplay true, on every invocation that
	// replays it. It is the only operation whose end reports IsReplay
	// true.
	//
	// It is dispatched from the goroutine that runs the operation: on
	// that goroutine with one plugin registered, on a goroutine the
	// dispatch joins with several. The end of an operation that the
	// handler did not reach is dispatched from the goroutine that ends
	// the invocation, and its ctx is the invocation's context.
	OnOperationEnd func(ctx context.Context, info OperationHookInfo)

	// OnOperationAttemptStart is called before each attempt of a
	// retryable operation runs its body: a [Step] body or a
	// [WaitForCondition] check. It fires after OnOperationStart of the
	// operation and before WrapOperationAttemptFn. Attempts are numbered
	// from 1 and the numbering continues across invocations. Only a live
	// attempt fires it: an attempt whose outcome is checkpointed is not
	// run again, so a replayed operation dispatches no attempt hooks. It
	// is dispatched from the goroutine that runs the operation: on that
	// goroutine with one plugin registered, on a goroutine the dispatch
	// joins with several.
	OnOperationAttemptStart func(ctx context.Context, info AttemptHookInfo)

	// OnOperationAttemptEnd is called after each attempt of a retryable
	// operation has an outcome. The info carries the attempt's
	// StartTimestamp and EndTimestamp. With [PluginAttemptSucceeded] it fires
	// after the attempt's result is checkpointed and before
	// OnOperationEnd. With [PluginAttemptFailed] it fires when the body
	// returns an error, or when the result cannot be serialized or is
	// too large, before the retry decision. When a retry follows, the
	// next attempt fires OnOperationAttemptStart once it is due: in the
	// same invocation when it becomes due while other work of the handler
	// can still make progress, or in a later invocation when the
	// invocation suspends first. A final failure fires OnOperationEnd. Like
	// OnOperationAttemptStart it fires only for live attempts. It is
	// dispatched from the goroutine that runs the operation: on that
	// goroutine with one plugin registered, on a goroutine the dispatch
	// joins with several.
	OnOperationAttemptEnd func(ctx context.Context, info AttemptEndHookInfo)

	// OnOperationChange is called once for each checkpoint response that
	// changes the status of at least one operation: an operation the SDK
	// did not hold before, or one whose status differs from the status
	// the SDK held. A step that starts and succeeds within one invocation
	// is therefore reported during that invocation. A response that
	// changes no status dispatches no call, and the calls for separate
	// responses are never merged into one. The hook does not report the
	// operations that changed between the previous invocation and this
	// one; UpdatedOperations of [InvocationHookInfo] reports those.
	//
	// The info's UpdatedOperations holds the operations that response
	// changed, and Operations holds every operation known once the
	// response was applied. Both omit the operations beyond the depth set
	// by [WithPluginChildOperationsDepth], and a response that changes
	// only such operations dispatches no call.
	//
	// The checkpoint that received the response does not wait for the
	// hook. One goroutine per invocation dispatches the calls one at a
	// time, in the order the responses arrived, so the calls of one
	// plugin never overlap one another. Every call follows
	// OnInvocationStart and completes before OnInvocationEnd is
	// dispatched. No order is defined between a call and the
	// operation-level hooks, including the OnOperationEnd of an operation
	// the call reports. The one exception to completing before
	// OnInvocationEnd is an invocation that reaches 500 ms before the
	// deadline of its context, or whose context ends, first. The
	// reports not yet dispatched are then dropped, and a call already in
	// progress may still be running while OnInvocationEnd runs. Before it
	// dispatches OnInvocationEnd, the invocation waits for the checkpoint
	// calls already sent, so their responses are reported; the context's
	// end bounds that wait too. The ctx argument is the invocation's
	// context.
	OnOperationChange func(ctx context.Context, info OperationChangeHookInfo)

	// WrapInvocation wraps the user handler invocation. It fires once per
	// invocation, after OnInvocationStart and before every
	// operation-level hook and every OnOperationChange; OnInvocationEnd fires after it
	// returns. The outer plugin (index 0) wraps first. fn must be called
	// exactly once; the context passed to fn is the parent of the
	// handler's [Context]. fn returns the handler's result and error,
	// which the hook must return unchanged; see the wrap-hook contract in
	// the [Plugin] documentation. It runs on the goroutine that received
	// the invocation however many plugins are registered.
	WrapInvocation func(ctx context.Context, info InvocationHookInfo, fn func(ctx context.Context) (any, error)) (any, error)

	// WrapOperationAttemptFn wraps the execution of an operation attempt
	// body: a [Step] body or a [WaitForCondition] check. It fires for
	// each live attempt, after OnOperationAttemptStart and before
	// OnOperationAttemptEnd, and never for a replayed operation. fn must
	// be called exactly once; the context passed to fn is the parent of
	// the body's [StepContext]. See the wrap-hook contract in the
	// [Plugin] documentation. It runs on the goroutine that runs the
	// operation however many plugins are registered; hooks of concurrent
	// operations may run in parallel.
	WrapOperationAttemptFn func(ctx context.Context, info AttemptHookInfo, fn func(ctx context.Context) (any, error)) (any, error)

	// WrapChildContextFn wraps the execution of a child-context function:
	// the body passed to [RunInChildContext], [RunInChildContextAsync],
	// or [Go], including a child under [WithChildVirtual]. It fires after
	// OnOperationStart of the child and before its OnOperationEnd, with
	// IsReplay false for a live child and IsReplay true for a child
	// re-entered before it settled or a virtual child replaying the
	// operations inside it. A child replayed from a terminal checkpoint
	// dispatches no start and, in general, does not run its body, so the
	// hook does not fire. One such child does run its body: a succeeded
	// child whose result was too large to checkpoint runs its body again
	// to rebuild the result. That run is not wrapped, so the hook does not
	// fire for it either. [Map]
	// and [Parallel] items and [WaitForCallback] are context operations
	// too but do not fire it. fn must be called exactly once; the
	// context passed to fn is the parent of the child [Context]. See the
	// wrap-hook contract in the [Plugin] documentation. It runs on the
	// goroutine that runs the child body however many plugins are
	// registered.
	WrapChildContextFn func(ctx context.Context, info OperationHookInfo, fn func(ctx context.Context) (any, error)) (any, error)

	// EnrichLogContext returns additional key-value pairs to merge into
	// every log record emitted through [Context.Logger] and
	// [StepContext.Logger]. It is called once per record that the
	// logger emits, after replay suppression has been decided. Under
	// [ReplayLogModeSuppress], the default, a record written while the
	// context replays is dropped and the hook is not called for it. Under
	// [ReplayLogModeEmit] such a record is emitted with the attribute
	// replay=true, and the hook is called for it as for a live record.
	// ctx is the record's context: the one passed to a *Context logging
	// method such as [slog.Logger.InfoContext], else context.Background().
	// It runs on the goroutine that logs however many plugins are
	// registered, so it may run concurrently with itself and with every
	// other hook.
	//
	// Each returned entry becomes an attribute of the record unless its
	// key is already taken. Precedence, highest first: the SDK's own
	// fields (timestamp, level, message, requestId, executionArn,
	// tenantId, operationId, operationName, attempt, replay), then attributes the
	// user supplied with the record or through [slog.Logger.With], then
	// plugin fields. A plugin field under a taken key is dropped, so a
	// plugin cannot overwrite the SDK's identifiers. Keys are compared by
	// qualified path: a plugin field lands under the groups the logger has
	// opened with [slog.Logger.WithGroup], and collides only with an
	// attribute at that same path, with the children of an empty-key group
	// counting at the enclosing path. The SDK's own fields are top-level,
	// so under an open group a plugin field may use their names. A group
	// the logger opens after an attribute was attached at that same path
	// is also taken: the plugin fields would form a second object under
	// that key beside the attached one, so none are added to records
	// logged through that logger. When several plugins implement the
	// hook, their maps are merged in registration order and a later
	// plugin's value replaces an earlier one's under the same key. Fields
	// are added in key order. A hook that panics contributes no fields
	// and does not fail the log call or the invocation. When no plugin
	// implements the hook, no per-record work is done.
	EnrichLogContext func(ctx context.Context) map[string]any
}

// InvocationHookInfo carries context for invocation-level hooks. A minor
// release may add fields; construct it with keyed fields.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// future releases.
type InvocationHookInfo struct {
	ExecutionArn      string
	IsFirstInvocation bool

	// RequestID is the Lambda request ID of this invocation, as the
	// runtime reports it. It identifies one invocation, where
	// ExecutionArn identifies the execution that spans many. Empty
	// outside a Lambda invocation, such as in local tests.
	RequestID string

	// ExecutionInput is the deserialized customer event for the execution.
	// It is the raw unmarshaled value (typically a map or struct).
	ExecutionInput any

	// ExecutionStartTimestamp is the time the execution was first created,
	// sourced from the execution operation's StartTimestamp in the wire
	// payload. Zero when unavailable (e.g. payload lacks timestamp data).
	ExecutionStartTimestamp time.Time

	// UpdatedOperations contains operations whose status changed
	// externally between invocations, keyed by operation ID.
	// OnOperationChange does not report these changes: it reports the
	// changes that checkpoint responses deliver during the invocation.
	// It is a subset of Operations.
	UpdatedOperations map[string]OperationHookInfo

	// Operations contains every operation known at the start of the
	// invocation, keyed by operation ID, including the root execution
	// operation and operations that did not change since the previous
	// invocation. UpdatedOperations is a subset of it. On the first
	// invocation it holds the execution operation alone. Each entry
	// carries the checkpointed status, timestamps, result, and error, with
	// IsReplay set. The entry of a step or a wait-for-condition also
	// carries the checkpointed attempt count. An operation replayed from a
	// terminal checkpoint dispatches no OnOperationEnd when its outcome is
	// not new to the invocation, so this map is where a plugin reads that
	// operation's outcome. See [Plugin].OnOperationEnd for the rule.
	//
	// The map is built before the plugin factories are called and is not
	// modified afterwards, so a factory or a plugin may read it at any
	// time. It is built whenever at least one factory is registered, so
	// its cost is proportional to the number of checkpointed operations
	// and is paid once per invocation.
	Operations map[string]OperationHookInfo
}

// InvocationEndHookInfo carries context for the OnInvocationEnd hook. A
// minor release may add fields; construct it with keyed fields.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// future releases.
type InvocationEndHookInfo struct {
	ExecutionArn string
	Status       PluginInvocationStatus

	// ExecutionResult is the handler's return value when the invocation
	// succeeded. Nil on failure or suspension.
	ExecutionResult any

	// ExecutionError is the error that caused invocation failure. Nil on
	// success or suspension.
	ExecutionError error

	// Operations contains every operation known when OnInvocationEnd is
	// dispatched, keyed by operation ID, including the root execution
	// operation. Each entry carries the checkpointed status, timestamps,
	// result, and error. The entry of a step or a wait-for-condition also
	// carries the checkpointed attempt count. An entry has IsReplay false
	// when the operation's status changed during this invocation and true
	// when its status is unchanged since the invocation started. Like the
	// maps of [InvocationHookInfo], it omits the operations beyond the
	// depth set by [WithPluginChildOperationsDepth].
	//
	// Every OnInvocationEnd dispatch carries the map, whatever the
	// invocation status. A plugin that builds its final view from this map
	// does not depend on the delivery of the last OnOperationChange report,
	// which is dropped when the invocation's context ends first.
	//
	// The invocation waits for the checkpoint calls still in flight before
	// it builds the map. The context's end bounds the wait. So the map can
	// lack the response of a call that was still in flight when the context
	// ended.
	//
	// The map holds the operation state that the invocation payload and
	// the checkpoint responses delivered. A checkpoint response without a
	// checkpoint token ends the invocation, and the SDK does not apply the
	// operation state of that response. So the operations that call
	// updated keep their earlier entries in this map. The next invocation
	// receives their checkpointed state.
	//
	// The map is built for this dispatch and is shared by the plugins that
	// receive it; treat it as read-only.
	Operations map[string]OperationHookInfo
}

// PluginInvocationStatus is the invocation outcome visible to plugins.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// future releases.
type PluginInvocationStatus string

// Invocation status constants for plugin hooks.
//
// Succeeded and Failed are terminal: the execution has finished and no
// further invocation follows. Pending and Retrying both mean the execution
// continues in a later invocation; they differ in why this one ended.
//
// EXPERIMENTAL: these constants are experimental and may be changed or
// removed in future releases.
const (
	// PluginInvocationSucceeded reports that the handler returned a result
	// and the execution has succeeded. ExecutionResult carries the result.
	PluginInvocationSucceeded PluginInvocationStatus = "SUCCEEDED"

	// PluginInvocationFailed reports that the execution has failed: the
	// handler returned an error that is not scoped to the invocation, or
	// the SDK could not record the result and the failure is scoped to the
	// execution. ExecutionError carries the error. The execution is not
	// invoked again.
	PluginInvocationFailed PluginInvocationStatus = "FAILED"

	// PluginInvocationPending reports that the invocation suspended
	// normally: the handler is blocked on an operation that completes
	// later, such as a wait, a callback, or a chained invoke, or the
	// service stopped accepting this invocation's checkpoints. The
	// execution resumes in a later invocation once that operation
	// completes. ExecutionResult and ExecutionError are nil.
	PluginInvocationPending PluginInvocationStatus = "PENDING"

	// PluginInvocationRetrying reports that the invocation ended by
	// returning an error to Lambda instead of reporting an outcome for the
	// execution: the handler returned an error scoped to the invocation, or
	// the SDK could not serialize or record the handler's result and that
	// failure is not scoped to the execution. The service invokes the
	// execution again from its last checkpoint. ExecutionError carries the
	// error. A plugin that opens a span per execution should leave it open,
	// as for Pending.
	PluginInvocationRetrying PluginInvocationStatus = "RETRYING"
)

// OperationHookInfo carries context for operation-level hooks. A minor
// release may add fields; construct it with keyed fields.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// future releases.
type OperationHookInfo struct {
	ExecutionArn string

	// ID is the operation's wire ID: the ID the checkpoint carries, the key
	// of [InvocationHookInfo.Operations] and UpdatedOperations, and the
	// ParentID that the operations nested inside this one report. Every
	// hook for one operation reports the same ID, so a consumer can key its
	// own state on it.
	ID string

	Name     string
	Type     string
	SubType  string
	Status   PluginOperationStatus
	Attempt  int
	IsReplay bool

	// ParentID is the ID of the parent context operation, if any. Empty
	// for top-level (root context) operations. A consumer that builds the
	// operation tree follows it.
	//
	// Every reported operation's parent is itself reported, so a consumer
	// can follow ParentID from any reported operation up to the root. Under
	// [WithPluginChildOperationsDepth] the operations nested inside an
	// operation at the configured depth are not reported; that operation
	// carries ChildrenOmitted so the consumer can tell the subtree was
	// truncated rather than absent.
	ParentID string

	// ChildrenOmitted reports that the operations nested inside this one
	// are omitted from plugin notifications: the operation lies at the
	// depth set by [WithPluginChildOperationsDepth], so no hook fires for
	// anything it contains, and no reported operation names it as
	// ParentID. False when no depth is set or the operation lies above it.
	// A consumer that finds no children for an operation with this field
	// set must treat the subtree as unreported, not as empty.
	ChildrenOmitted bool

	// StartTimestamp is when this operation began. Set on OnOperationStart
	// and OnOperationEnd; zero on hooks where not yet known. On the attempt
	// hooks it is when the attempt began, before WrapOperationAttemptFn.
	StartTimestamp time.Time

	// EndTimestamp is when this operation reached a terminal state. Set on
	// OnOperationEnd; zero on OnOperationStart. On OnOperationAttemptEnd it
	// is when the attempt body and the WrapOperationAttemptFn hooks around
	// it returned, for every outcome, read from the SDK's clock. Zero on
	// OnOperationAttemptStart.
	EndTimestamp time.Time

	// Result is the operation's serialized result (raw wire form), if any.
	// Set on OnOperationEnd for succeeded operations; empty otherwise.
	Result string

	// Error is the error the operation failed with, if any. Set on
	// OnOperationEnd for failed operations; nil otherwise.
	//
	// A snapshot entry is an entry of an Operations or UpdatedOperations
	// map. Its Error is built from the checkpoint. When the checkpoint
	// holds an error type, message, data, or stack trace, Error is an
	// [*OperationError] with the operation's Name and the checkpointed
	// ErrorType, Message, ErrorData, and StackTrace. Its text is
	// `durable: operation "<name>" failed: <ErrorType>: <Message>`. A
	// checkpoint can hold a message and no error type. The text then ends
	// with the message alone, and ErrorType is empty. When the checkpoint
	// holds none of the four, Error is nil, even when the operation's
	// status is FAILED: for example a callback whose caller sent no error.
	// Read the fields with [errors.As]:
	//
	//	var opErr *durable.OperationError
	//	if errors.As(info.Error, &opErr) {
	//	    // opErr.ErrorType, opErr.Message
	//	}
	Error error
}

// PluginOperationStatus is an operation's lifecycle status visible to
// plugins.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// future releases.
type PluginOperationStatus string

// Operation status constants for plugin hooks. A later release may add
// constants; a plugin that switches on the status should tolerate values
// it does not know.
//
// EXPERIMENTAL: these constants are experimental and may be changed or
// removed in future releases.
const (
	PluginOperationStarted   PluginOperationStatus = "STARTED"
	PluginOperationReady     PluginOperationStatus = "READY"
	PluginOperationPending   PluginOperationStatus = "PENDING"
	PluginOperationSucceeded PluginOperationStatus = "SUCCEEDED"
	PluginOperationFailed    PluginOperationStatus = "FAILED"
	PluginOperationTimedOut  PluginOperationStatus = "TIMED_OUT"
	PluginOperationStopped   PluginOperationStatus = "STOPPED"
	PluginOperationCancelled PluginOperationStatus = "CANCELLED"
)

// AttemptHookInfo carries context for attempt-level hooks. A minor release
// may add fields; construct it with keyed fields.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// future releases.
type AttemptHookInfo struct {
	OperationHookInfo
	Attempt int
}

// AttemptEndHookInfo carries context for the OnOperationAttemptEnd hook. A
// minor release may add fields; construct it with keyed fields.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// future releases.
type AttemptEndHookInfo struct {
	OperationHookInfo
	Attempt int
	Outcome PluginAttemptOutcome
	Error   error
}

// PluginAttemptOutcome is the result of an operation attempt.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// future releases.
type PluginAttemptOutcome string

// Attempt outcome constants for plugin hooks.
//
// EXPERIMENTAL: these constants are experimental and may be changed or
// removed in future releases.
const (
	PluginAttemptSucceeded PluginAttemptOutcome = "SUCCEEDED"
	PluginAttemptFailed    PluginAttemptOutcome = "FAILED"
)

// OperationChangeHookInfo carries context for OnOperationChange: the
// operations whose status one checkpoint response changed, and every
// operation known once that response was applied. A minor release may add
// fields; construct it with keyed fields.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// future releases.
type OperationChangeHookInfo struct {
	ExecutionArn string

	// UpdatedOperations contains the operations whose status the
	// checkpoint response changed, keyed by operation ID, each with the
	// status, timestamps, result, and error the response carried. It is
	// never empty, and it is a subset of Operations. Every entry has
	// IsReplay false.
	UpdatedOperations map[string]OperationHookInfo

	// Operations contains every operation known once the checkpoint
	// response was applied, keyed by operation ID, including the root
	// execution operation. An entry has IsReplay false when the
	// operation's status changed during this invocation and true when its
	// record is unchanged since the invocation started. Like the maps of
	// [InvocationHookInfo], it omits the operations beyond the depth set
	// by [WithPluginChildOperationsDepth]. The map is built for this call
	// and is shared by the plugins that receive it; treat it as read-only.
	Operations map[string]OperationHookInfo
}

// WithPlugins registers instrumentation plugin factories with the handler.
// Factories are appended in call order. On every invocation the handler
// calls each factory in that order, and the order decides how the wrap
// hooks of the returned plugins compose: the first registered factory's
// Plugin is outermost. See [PluginFactory] for the lifetime contract and
// [Plugin] for the dispatch and concurrency contract.
//
// A nil factory panics in [Wrap] and [Start], because handler options are
// read once at program start. Factories may implement
// [RegisteredPluginFactory] to declare diagnostic names and exclusive groups.
// Invalid registration metadata also panics at construction.
//
// EXPERIMENTAL: this function is experimental and may be changed or removed
// in future releases.
func WithPlugins(factories ...PluginFactory) HandlerOption {
	return handlerOptionFunc(func(o *handlerOptions) {
		o.pluginFactories = append(o.pluginFactories, factories...)
	})
}

// PluginFactory creates the [Plugin] that serves one invocation.
//
// # Lifetime
//
// The handler calls CreatePlugin once per invocation, before any hook
// fires, with the same [InvocationHookInfo] it then passes to the returned
// Plugin's OnInvocationStart and WrapInvocation hooks. So a factory can
// read the invocation's identity and its checkpointed operations when it
// constructs the Plugin. The returned Plugin serves that invocation and no
// other; the handler drops it when the invocation returns. So a Plugin may
// hold the state of its invocation in the variables its hook closures
// capture, without keying that state by execution ARN.
//
// ctx is the invocation context, the one the Lambda runtime passed to the
// handler and the one OnInvocationStart then receives. Its deadline is the
// invocation deadline, and it carries the values the runtime sets, such as
// the lambdacontext value. A factory may use it to bound its own setup or
// to parent a span. The factory must not retain ctx after returning: every
// hook receives its own ctx, and the Lambda runtime cancels the invocation
// context when the invocation returns.
//
// State that outlives an invocation (an exporter, a tracer provider, a
// connection pool) belongs on the factory. State that belongs to one
// invocation (spans, operation buffers, counters) belongs to the Plugin
// the factory returns. Do not return a prepared Plugin value from more
// than one CreatePlugin call: a Plugin that looks stateless may hold
// closures over mutable state, and two invocations would then share it.
//
// # Concurrency
//
// Within one invocation the factories are called in registration order,
// one after another, on the goroutine that received the invocation.
// Across invocations the calls may overlap: when the Lambda runtime
// delivers several invocations to one process at once, each invocation
// calls every factory. So a factory's own state and the resources it
// shares with the Plugins it returns must be safe for concurrent use.
//
// # Results
//
// CreatePlugin is expected to be infallible. Its results are handled as
// follows, and none of them affects the outcome of the execution:
//
//   - A non-nil Plugin with at least one hook set is registered for the
//     invocation.
//   - A nil Plugin and a nil error skip instrumentation for the invocation.
//     Nothing is logged: this is the intended way to opt one invocation
//     out, for example for sampling.
//   - A non-nil error skips instrumentation for the invocation and is
//     logged through the handler's log handler.
//   - A non-nil Plugin with no hook set is a programming mistake. It is
//     logged and skipped.
//   - A panic is a programming defect. It is recovered, logged, and
//     skipped. Recovery contains the defect; it is not a way to signal
//     failure.
//
// # Example
//
//	type auditFactory struct{ exporter *Exporter } // environment lifetime
//
//	func (f auditFactory) CreatePlugin(_ context.Context, info durable.InvocationHookInfo) (*durable.Plugin, error) {
//		a := &audit{exporter: f.exporter, executionArn: info.ExecutionArn} // invocation lifetime
//		return &durable.Plugin{
//			OnOperationEnd:  a.onOperationEnd,
//			OnInvocationEnd: a.onInvocationEnd,
//		}, nil
//	}
//
//	func main() { durable.Start(handler, durable.WithPlugins(auditFactory{exporter: newExporter()})) }
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// future releases.
type PluginFactory interface {
	CreatePlugin(ctx context.Context, info InvocationHookInfo) (*Plugin, error)
}

// PluginRegistration is optional metadata a factory declares through
// [RegisteredPluginFactory]. Construct it with keyed fields: a minor release
// may add fields.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// future releases.
type PluginRegistration struct {
	_ [0]func()

	// Name identifies the factory in diagnostics. When empty, diagnostics
	// use the factory's fmt.Stringer output, or its dynamic type. A panic
	// in String falls back to the dynamic type. The SDK resolves and caches
	// the name at handler construction.
	Name string

	// ExclusiveGroups names groups of which at most one registration entry
	// may be a member. Wrap and Start panic when two entries share a group.
	// Repeated groups within one entry count once. A nil or empty slice
	// declares no constraint. An element that is empty after strings.TrimSpace
	// is a configuration error; Wrap and Start panic on it. Other identifiers
	// are compared exactly and case-sensitively, without trimming or normalization.
	ExclusiveGroups []string
}

// RegisteredPluginFactory is implemented by a factory that declares
// registration metadata. The SDK discovers it by type assertion, so a
// factory that does not implement it needs no metadata.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// future releases.
type RegisteredPluginFactory interface {
	PluginFactory

	// Registration returns the metadata for this registration entry. Wrap
	// calls it once per entry, after rejecting all nil factories. Start goes
	// through Wrap. A panic fails handler construction as a configuration
	// error. The SDK never calls Registration during an invocation.
	Registration() PluginRegistration
}

// PluginFactoryFunc adapts a function to [PluginFactory], as
// http.HandlerFunc adapts a function to http.Handler. It suits a factory
// that holds no environment-lifetime state:
//
//	durable.WithPlugins(durable.PluginFactoryFunc(func(_ context.Context, info durable.InvocationHookInfo) (*durable.Plugin, error) {
//		return &durable.Plugin{OnInvocationEnd: logOutcome}, nil
//	}))
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// future releases.
type PluginFactoryFunc func(ctx context.Context, info InvocationHookInfo) (*Plugin, error)

// CreatePlugin calls f(ctx, info).
func (f PluginFactoryFunc) CreatePlugin(ctx context.Context, info InvocationHookInfo) (*Plugin, error) {
	return f(ctx, info)
}

// WithPluginChildOperationsDepth bounds the depth in the operation tree of
// the operations reported to plugins. Operations deeper than depth are
// omitted from every operation-level notification: OnOperationStart,
// OnOperationEnd, OnOperationAttemptStart, OnOperationAttemptEnd, the
// WrapOperationAttemptFn and WrapChildContextFn wrap hooks, which then run
// the wrapped work directly, and the Operations and UpdatedOperations maps
// of the invocation hooks. Omission affects notifications only: an omitted
// operation runs, retries, and checkpoints exactly as a reported one.
//
// Depth counts the operations between an operation and the root of the
// tree. An operation claimed on the handler's [Context] has depth 0. An
// operation claimed inside a child context has the depth of that
// context's operation plus one. A [Map] or [Parallel] item has the depth
// of its batch plus one, and the operations inside the item one more. An
// item under [NestingFlat] has no operation of its own, so the operations
// inside it have the depth of the batch plus one; likewise a child context
// under [WithChildVirtual] adds no level, so the operations inside it have
// the depth of the operations claimed on its parent. depth is the deepest
// depth reported: 0 reports only the operations claimed on the handler's
// Context, 1 also reports their direct children, and so on.
//
// An operation at depth is reported with ChildrenOmitted set on its
// [OperationHookInfo], so a consumer can tell that the operations inside
// it were withheld rather than absent. Every reported operation's parent
// is also reported, so ParentID chains stay complete; see
// [OperationHookInfo.ParentID].
//
// The default reports every depth. depth must not be negative; [Wrap] and
// [Start] panic on a negative value.
//
// EXPERIMENTAL: this function is experimental and may be changed or removed
// in future releases.
func WithPluginChildOperationsDepth(depth int) HandlerOption {
	return handlerOptionFunc(func(o *handlerOptions) {
		o.pluginChildDepth = depth
		o.pluginChildDepthSet = true
	})
}

// pluginDispatcher dispatches lifecycle hooks to the plugins of one
// invocation concurrently. It implements the 7-point dispatch contract
// from the spec.
//
// When no plugins are registered, all methods are no-ops with zero
// allocation.
//
// The dispatcher also makes OnInvocationEnd the last hook it starts. A
// branch that the handler did not await can reach an operation after the
// invocation has ended. So every gated dispatch asks the dispatcher first,
// and the dispatcher refuses once the OnInvocationEnd dispatch has begun.
// See begin, end, and hasEnded.
type pluginDispatcher struct {
	plugins []Plugin

	// mu guards the fields below.
	mu sync.Mutex
	// ended is set when the OnInvocationEnd dispatch begins. No gated
	// notification hook and no wrap hook starts after that.
	ended bool
	// running counts the gated notification dispatches in progress.
	running int
	// idle is non-nil while end waits for running to reach zero. The
	// dispatch that brings running to zero closes it.
	idle chan struct{}
}

// pluginDrainReserve is the time before the invocation's deadline at which
// the invocation stops waiting for the hooks that precede OnInvocationEnd:
// the queued OnOperationChange reports and the notification hooks already
// running. OnInvocationEnd then has this much time to run before the
// deadline, however long those hooks take. The reserve bounds these two
// waits only.
const pluginDrainReserve = 500 * time.Millisecond

// pluginEndReserve is the time before the invocation's deadline at which
// the invocation stops waiting for OnInvocationEnd to return. The
// invocation then has this much time to return its response.
const pluginEndReserve = 50 * time.Millisecond

// withReserve returns a context that ends reserve before the deadline of
// ctx, or when ctx ends. When ctx has no deadline it returns ctx. The
// caller runs the second result once it no longer needs the context.
func withReserve(ctx context.Context, reserve time.Duration) (context.Context, context.CancelFunc) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return ctx, func() {}
	}
	return context.WithDeadline(ctx, deadline.Add(-reserve))
}

// begin registers one gated notification dispatch. It returns false when
// the OnInvocationEnd dispatch has begun, and the caller then calls no
// hook. When it returns true, the caller calls finish after its hooks
// return.
func (d *pluginDispatcher) begin() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ended {
		return false
	}
	d.running++
	return true
}

// finish ends the dispatch that a successful begin registered.
func (d *pluginDispatcher) finish() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.running--
	if d.running == 0 && d.idle != nil {
		close(d.idle)
		d.idle = nil
	}
}

// end marks the invocation as ended and waits for the gated notification
// dispatches in progress to return. After it returns, no gated notification
// hook starts.
//
// ctx bounds the wait. A hook call cannot be interrupted. So when ctx ends
// first, a hook may still be running when end returns, and therefore while
// OnInvocationEnd runs. The Plugin documentation states this exception.
//
// A counter is used instead of a sync.RWMutex for this reason. A hook can
// reach a second dispatch on its own goroutine, for example by starting an
// operation on the context it received. With a read-write mutex that second
// read lock would wait behind end, and end would wait for the hook, so
// neither would return. Here the second begin returns false at once.
func (d *pluginDispatcher) end(ctx context.Context) {
	d.mu.Lock()
	d.ended = true
	var idle chan struct{}
	if d.running > 0 {
		idle = make(chan struct{})
		d.idle = idle
	}
	d.mu.Unlock()
	if idle == nil {
		return
	}
	select {
	case <-idle:
	case <-ctx.Done():
	}
}

// hasEnded reports whether the OnInvocationEnd dispatch has begun.
func (d *pluginDispatcher) hasEnded() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.ended
}

// newPluginDispatcher creates a dispatcher from the plugins created for
// one invocation. Returns nil when the slice is empty; callers should use
// the package-level dispatch functions which handle nil.
func newPluginDispatcher(plugins []Plugin) *pluginDispatcher {
	if len(plugins) == 0 {
		return nil
	}
	return &pluginDispatcher{plugins: plugins}
}

// newInvocationPlugins calls every registered factory for one invocation,
// in registration order, and returns the plugins that will serve it. This
// call is what bounds a plugin's lifetime: the slice lives in a local of
// the invocation, so the plugins become garbage when the invocation
// returns. Each factory receives the same info the plugins'
// OnInvocationStart hooks then receive.
//
// A factory result is handled per the [PluginFactory] contract. A nil
// Plugin with a nil error skips silently. An error, a Plugin with no
// hooks, and a recovered panic each skip and log one error record
// through logger. The remaining factories keep their relative order, so a
// skipped factory does not change how the other plugins' wrap hooks
// compose. Returns nil when no factory is registered, so the handler pays
// nothing for the plugin path. names holds the diagnostic strings resolved
// for factories at handler construction, in the same order.
func newInvocationPlugins(ctx context.Context, logger *slog.Logger, factories []PluginFactory, names []string, info InvocationHookInfo) []Plugin {
	if len(factories) == 0 {
		return nil
	}
	plugins := make([]Plugin, 0, len(factories))
	for i, f := range factories {
		p, err := createPluginSafely(ctx, f, info)
		switch {
		case err != nil:
			logger.ErrorContext(ctx, "Plugin factory failed; plugin ignored for this invocation",
				slog.Int("factoryIndex", i), slog.String("factory", names[i]),
				slog.String(logKeyErrorType, errorTypeName(err)),
				slog.String(logKeyErrorMessage, factoryErrorMessage(err)))
		case p == nil:
			// Intentional skip.
		case !pluginHasHooks(*p):
			logger.ErrorContext(ctx, "Plugin factory returned a Plugin with no hook functions set; plugin ignored for this invocation",
				slog.Int("factoryIndex", i), slog.String("factory", names[i]))
		default:
			plugins = append(plugins, *p)
		}
	}
	return plugins
}

// createPluginSafely calls f.CreatePlugin(ctx, info) and converts a panic
// into an error, so a factory defect is contained the way a hook panic is.
func createPluginSafely(ctx context.Context, f PluginFactory, info InvocationHookInfo) (p *Plugin, err error) {
	defer func() {
		if r := recover(); r != nil {
			p = nil
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return f.CreatePlugin(ctx, info)
}

// pluginFactoryName resolves the fallback diagnostic name at handler
// construction. String is plugin-author code, so a panic falls back to the
// dynamic type. Invocation diagnostics use the cached name instead.
func pluginFactoryName(f PluginFactory) (name string) {
	defer func() {
		if recover() != nil {
			name = fmt.Sprintf("%T", f)
		}
	}()
	if s, ok := f.(fmt.Stringer); ok {
		return s.String()
	}
	return fmt.Sprintf("%T", f)
}

// factoryErrorMessage renders err.Error() for the errorMessage attribute.
// Passed as an error value, the default handler would call err.Error()
// itself inside its ReplaceAttr expansion, outside any recover. Error() is
// plugin-author code: a typed nil pointer returned as an error is the
// common way it panics. So the text is produced here under recover. The
// errorType attribute beside it comes from errorTypeName, which reads
// only the dynamic type and so cannot run author code.
func factoryErrorMessage(err error) (text string) {
	defer func() {
		if r := recover(); r != nil {
			text = fmt.Sprintf("Error() panicked: %v", r)
		}
	}()
	return err.Error()
}

// dispatchNotification calls call for every registered plugin and returns
// once all calls have returned. With one plugin, call runs on the caller's
// goroutine. With several, each call runs on a goroutine started here and
// the caller waits for all of them, so the plugins' hooks for one
// notification run in parallel. Panics inside hook functions are recovered
// and never affect execution. This is the dispatch behavior the Plugin
// documentation describes as "dispatched from" the caller's goroutine.
//
// The dispatch is gated: it calls no hook once the OnInvocationEnd dispatch
// has begun, and that dispatch waits for it. See pluginDispatcher.
//
// No-op when d is nil (zero overhead fast path).
func dispatchNotification(d *pluginDispatcher, call func(*Plugin)) {
	if d == nil || !d.begin() {
		return
	}
	defer d.finish()
	callPlugins(d, call)
}

// dispatchInvocationEnd dispatches OnInvocationEnd through call. It first
// ends the gated dispatches: it prevents later notification hooks from
// starting and waits for the ones already running, until drainCtx ends. So
// OnInvocationEnd is the last hook the dispatcher starts.
//
// The hooks run on a goroutine started here. The caller waits for them
// until pluginEndReserve before the deadline of ctx, or until ctx ends. A
// hook call cannot be interrupted. So when the wait stops first, the
// function returns while OnInvocationEnd is still running, and the
// invocation can still return its response.
//
// No-op when d is nil.
func dispatchInvocationEnd(d *pluginDispatcher, drainCtx, ctx context.Context, call func(*Plugin)) {
	if d == nil {
		return
	}
	d.end(drainCtx)

	endCtx, cancel := withReserve(ctx, pluginEndReserve)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		callPlugins(d, call)
	}()
	select {
	case <-done:
	case <-endCtx.Done():
	}
}

// callPlugins calls call for every plugin of d and returns once all calls
// have returned. It applies no gate. dispatchNotification describes how the
// calls are distributed over goroutines.
func callPlugins(d *pluginDispatcher, call func(*Plugin)) {
	if len(d.plugins) == 1 {
		invokePluginSafely(&d.plugins[0], call)
		return
	}
	var wg sync.WaitGroup
	wg.Add(len(d.plugins))
	for i := range d.plugins {
		p := &d.plugins[i]
		go func() {
			defer wg.Done()
			invokePluginSafely(p, call)
		}()
	}
	wg.Wait()
}

// invokePluginSafely calls call(p), recovering any panic so a misbehaving
// plugin never affects execution.
func invokePluginSafely(p *Plugin, call func(*Plugin)) {
	defer func() { _ = recover() }()
	call(p)
}

// operationHookInfo returns the OperationHookInfo shared by every
// operation lifecycle hook dispatched for one operation on c: the
// execution ARN, the parent context's wire ID, the operation's identity,
// whether the operation is replayed from a checkpoint, and whether the
// operations inside it are omitted by the plugin depth bound. The caller
// sets the timestamps and, where they apply, Attempt, Result, and Error
// before passing the info to dispatchOperationStart or
// dispatchOperationEnd.
//
// id is the positional ID the operation was claimed under. The info
// reports its wire ID, as the checkpoint, ParentID, and the Operations
// map of the invocation hooks do, so a plugin can key every report of one
// operation on a single ID. Internal code that needs the positional ID
// back keeps it alongside the info; see dispatchContextEnd.
func (c *execContext) operationHookInfo(id, name, opType, subType string, isReplay bool) OperationHookInfo {
	return OperationHookInfo{
		ExecutionArn:    c.executionArn,
		ID:              hashID(id),
		Name:            name,
		Type:            opType,
		SubType:         subType,
		IsReplay:        isReplay,
		ParentID:        c.parentWireID(),
		ChildrenOmitted: c.childrenOmittedAt(c.hookDepth),
	}
}

// dispatchOperationStart notifies every plugin's OnOperationStart hook that
// the operation info describes, claimed on ec, has begun, reporting status.
// Dispatch goes through dispatchNotification, so a panicking hook is
// recovered and never affects execution, and a nil dispatcher is a no-op.
// An operation beyond the plugin depth bound has a nil dispatcher; see
// hooksAt.
//
// Each operation dispatches at most one start per invocation. A live
// operation reports PluginOperationStarted. An operation replayed before it
// has settled reports its checkpointed status, so a plugin can tell a
// replayed start from a live one by info.IsReplay and by the status. Each
// operation decides whether a terminal replay also dispatches a start; see
// the operation's own documentation.
func dispatchOperationStart(ec *execContext, info OperationHookInfo, status PluginOperationStatus) {
	dispatchOperationStartTo(ec.operationHooks(), ec, info, status)
}

// dispatchOperationStartTo is dispatchOperationStart with the dispatcher
// chosen by the caller, for an operation whose depth differs from that of
// the operations claimed on ctx: a batch item dispatched from the batch's
// context. ctx is the context the hooks receive.
func dispatchOperationStartTo(d *pluginDispatcher, ctx context.Context, info OperationHookInfo, status PluginOperationStatus) {
	info.Status = status
	dispatchNotification(d, func(p *Plugin) {
		if p.OnOperationStart != nil {
			p.OnOperationStart(ctx, info)
		}
	})
}

// dispatchOperationEnd notifies every plugin's OnOperationEnd hook that the
// operation info describes, claimed on ec, has reached the terminal status.
// Dispatch goes through dispatchNotification, so a panicking hook is
// recovered and never affects execution, and a nil dispatcher is a no-op.
// An operation beyond the plugin depth bound has a nil dispatcher; see
// hooksAt.
//
// Each operation dispatches at most one end per invocation, and only once
// it has a terminal outcome. An operation that suspends the invocation has
// no outcome yet, so it dispatches no end. The invocation to which the
// outcome is new dispatches the end; see dispatchReplayedEnd.
func dispatchOperationEnd(ec *execContext, info OperationHookInfo, status PluginOperationStatus) {
	dispatchOperationEndTo(ec.operationHooks(), ec, info, status)
}

// dispatchOperationEndTo is dispatchOperationEnd with the dispatcher chosen
// by the caller; see dispatchOperationStartTo.
//
// It also writes the operation completed Debug record when status is
// terminal and ctx is the context the operation was claimed on. The record
// is replayed when info.IsReplay is set, and it does not depend on the
// plugin depth bound.
//
// The hooks are notified only when executionState.claimEnd reports that
// this invocation has not dispatched the operation's end yet. The
// invocation can dispatch the end of an operation the handler did not
// reach while a branch goroutine replays the same operation; see
// dispatchUnreachedEnds. The claim lets exactly one of the two notify.
func dispatchOperationEndTo(d *pluginDispatcher, ctx context.Context, info OperationHookInfo, status PluginOperationStatus) {
	if ec, ok := ctx.(*execContext); ok {
		replayed := info.IsReplay
		ec.logOperationCompleted(func() bool { return replayed }, info, status)
		if !ec.state.claimEnd(info.ID) {
			return
		}
	}
	notifyOperationEnd(d, ctx, info, status)
}

// notifyOperationEnd notifies every plugin's OnOperationEnd hook, without
// writing the operation completed Debug record.
func notifyOperationEnd(d *pluginDispatcher, ctx context.Context, info OperationHookInfo, status PluginOperationStatus) {
	info.Status = status
	dispatchNotification(d, func(p *Plugin) {
		if p.OnOperationEnd != nil {
			p.OnOperationEnd(ctx, info)
		}
	})
}

// dispatchReplayedEnd handles the end of the operation id, claimed on ec,
// which ec replays from a terminal checkpoint. info describes the
// operation with its checkpointed timestamps, result, and error.
//
// One rule covers every operation type: an invocation dispatches the end
// of an operation when the outcome is new to that invocation.
// executionState.newOutcome reports whether it is:
//
//   - The invocation payload lists the operation among the operations
//     updated since the previous invocation. So the outcome was recorded
//     while no invocation observed it, for example while the previous
//     invocation was suspended.
//   - The operation was not terminal when this invocation started. So a
//     checkpoint response or a poll of this invocation delivered the
//     outcome before the handler reached the operation.
//
// In either case the end is dispatched with IsReplay false. Otherwise an
// earlier invocation observed the outcome and dispatched the end. So no end
// is dispatched. The operation completed Debug record is still written, as
// a replayed record.
//
// The SDK keeps no record across invocations of the ends it dispatched.
// So when the retry of a failed invocation lists an operation as updated
// again, the retry dispatches its end again. OnOperationEnd documents
// this repeat.
//
// The handler can end the invocation before it reaches an operation whose
// outcome is new. dispatchUnreachedEnds dispatches the end of such a
// wait, callback, or invoke.
func dispatchReplayedEnd(ec *execContext, id string, info OperationHookInfo, status PluginOperationStatus) {
	dispatchReplayedEndTo(ec.operationHooks(), ec, id, info, status)
}

// dispatchReplayedEndTo is dispatchReplayedEnd with the dispatcher chosen by
// the caller; see dispatchOperationStartTo.
func dispatchReplayedEndTo(d *pluginDispatcher, ec *execContext, id string, info OperationHookInfo, status PluginOperationStatus) {
	if ec.state.newOutcome(id) {
		info.IsReplay = false
		dispatchOperationEndTo(d, ec, info, status)
		return
	}
	logReplayedOperationCompleted(ec, info, status)
}

// logReplayedOperationCompleted writes the replayed operation completed
// Debug record of an operation whose end an earlier invocation dispatched.
func logReplayedOperationCompleted(ec *execContext, info OperationHookInfo, status PluginOperationStatus) {
	ec.logOperationCompleted(func() bool { return true }, info, status)
}

// dispatchUnreachedEnds dispatches the ends that the handler did not reach
// in this invocation. The handler calls it after the user handler has
// returned and before OnInvocationEnd. d is the invocation's dispatcher
// and ctx is the context the hooks receive.
//
// A wait, a callback, and an invoke settle outside the invocation that
// started them. dispatchReplayedEnd dispatches the end of such an
// operation only when the handler reaches it. A handler can end the
// invocation first: it branches on an input, returns early, or suspends on
// another operation. The next invocation does not see the outcome as new.
// So without this function no invocation would dispatch that end.
//
// It dispatches an end for each operation that meets every condition:
//
//   - The type is WAIT, CALLBACK, or CHAINED_INVOKE. A step, a
//     wait-for-condition, and a context settle through code the handler
//     runs, so the invocation that settles them reaches them.
//   - The status is terminal.
//   - The outcome is new to this invocation; see
//     executionState.newOutcomeByWireID.
//   - The plugin depth bound reports the operation. The depth is found
//     from the checkpointed parent chain, as for
//     InvocationHookInfo.Operations.
//   - No end was dispatched for the operation in this invocation; see
//     executionState.claimEnd.
//
// The info is built from the checkpoint, with IsReplay false. The ends are
// dispatched in order of end time, then of ID, so the order does not
// depend on map iteration. No operation completed Debug record is written:
// that record belongs to the context that claims the operation, and no
// context claimed these.
//
// The caller skips this function when the invocation ends as Retrying. The
// retry starts from the same state or lists the operations as updated
// again, so the retry dispatches these ends.
func dispatchUnreachedEnds(d *pluginDispatcher, ctx context.Context, executionArn string, state *executionState, bound int) {
	if d == nil {
		return
	}
	// The operations are collected first. checkpointedOperationDepth reads
	// the state, and rangeOperations holds the state's read lock.
	var ops []*operation
	state.rangeOperations(func(op *operation) bool {
		if op.status.terminal() && settlesOutsideInvocation(op.opType) && state.newOutcomeByWireID(op.id) {
			ops = append(ops, op)
		}
		return true
	})
	ends := make([]OperationHookInfo, 0, len(ops))
	for _, op := range ops {
		info := checkpointedOperationInfo(executionArn, op)
		info.IsReplay = false
		info.Error = unreachedEndError(op)
		if bound != 0 {
			depth := checkpointedOperationDepth(state, op, bound)
			if depth >= bound {
				continue
			}
			info.ChildrenOmitted = depth == bound-1
		}
		ends = append(ends, info)
	}
	slices.SortFunc(ends, func(a, b OperationHookInfo) int {
		return cmp.Or(a.EndTimestamp.Compare(b.EndTimestamp), strings.Compare(a.ID, b.ID))
	})
	for _, info := range ends {
		if state.claimEnd(info.ID) {
			notifyOperationEnd(d, ctx, info, info.Status)
		}
	}
}

// unreachedEndError returns the Error of the end dispatched for the
// terminal operation op that the handler did not reach. An end the handler
// reaches carries the error its operation builds: a callback error for a
// failed or timed-out callback, and the cause of the [*InvokeError] for an
// invoke that did not succeed. A plugin must receive the same Error for one
// outcome on both paths, so this builds the error with the same
// constructors.
//
// Any other record reports the stand-in built from the checkpointed error
// type and message, or nil when the checkpoint holds neither. The
// operation's snapshot entry wraps the same stand-in in an
// [*OperationError]. An end does not: the Error of an end is the error the
// operation's caller receives.
func unreachedEndError(op *operation) error {
	switch OperationType(op.opType) {
	case OperationTypeCallback:
		if op.status == statusFailed || op.status == statusTimedOut {
			_, err := callbackFailureError(op, op.name)
			return err
		}
	case OperationTypeChainedInvoke:
		if op.status != statusSucceeded {
			// The cause does not depend on the function ID, which the
			// checkpoint does not record.
			return invokeErrorFromCheckpoint(op.name, "", op).Err
		}
	}
	if rec, ok := op.checkpointedErrorRecord(); ok && rec.hasCause() {
		return rec.standIn(nil)
	}
	return nil
}

// settlesOutsideInvocation reports whether an operation of the wire type
// opType settles without the handler running: a wait, a callback, or an
// invoke.
func settlesOutsideInvocation(opType string) bool {
	switch OperationType(opType) {
	case OperationTypeWait, OperationTypeCallback, OperationTypeChainedInvoke:
		return true
	default:
		return false
	}
}

// wrapBody is the wrapped work a wrap hook receives: it runs the body with
// the context the hook supplies.
type wrapBody = func(context.Context) (any, error)

// wrapHook is one plugin's wrap hook with its info argument bound: it
// receives the context to pass on and the next body in the chain.
type wrapHook = func(context.Context, wrapBody) (any, error)

// wrapChain composes plugins' wrap hooks around fn. plugins[0] is outermost
// and receives ctx. Each hook passes a context to the next body; the
// innermost body runs fn with that context, re-attached to ctx by
// bodyContext so the body keeps ctx's cancellation, deadline, and values. A
// panicking wrapper is skipped without running fn a second time; see
// invokeWrapSafely. Returns fn(ctx) unchanged when d is nil.
//
// Once the OnInvocationEnd dispatch has begun, wrapChain calls no wrap hook
// and returns fn(ctx), so OnInvocationEnd stays the last hook that starts.
// A link reads the gate and then calls its hook without a lock, so a hook
// whose link read the gate just before the dispatch began can start during
// OnInvocationEnd. It counts as a wrap hook that is already running.
// Each link of the chain reads the gate again before it calls its hook. An
// outer hook can still be running when the invocation ends, and it calls
// its fn later. The hooks inside it are then skipped, and its fn runs the
// next body.
// A wrap hook that started earlier is not waited for: it contains user
// code, and the invocation does not wait for user code in a branch the
// handler did not await.
//
// getWrap extracts the wrap function from a plugin; return nil if the
// plugin does not implement this particular wrap hook.
func wrapChain(d *pluginDispatcher, ctx context.Context, getWrap func(*Plugin) wrapHook, fn wrapBody) (any, error) {
	if d == nil || d.hasEnded() {
		return fn(ctx)
	}

	// Build chain: plugins[0] outermost via reduceRight
	next := func(supplied context.Context) (any, error) {
		bodyCtx, release := bodyContext(ctx, supplied)
		defer release()
		return fn(bodyCtx)
	}
	for i := len(d.plugins) - 1; i >= 0; i-- {
		wrap := getWrap(&d.plugins[i])
		if wrap == nil {
			continue
		}
		innerNext := next
		wrapFn := wrap
		next = func(c context.Context) (any, error) {
			if d.hasEnded() {
				return innerNext(c)
			}
			return invokeWrapSafely(c, wrapFn, innerNext)
		}
	}
	return next(ctx)
}

// bodyContext returns the context the wrapped body runs with, given the
// context the SDK gave the outermost hook (orig) and the one the innermost
// hook passed to fn (supplied). The second result releases what bodyContext
// allocated; the caller runs it once the body has returned.
//
// A nil supplied context, or orig itself, leaves the body with orig and
// returns a no-op release. Any other supplied context is merged with orig,
// whether or not it descends from orig: a context.Context is an interface,
// so nothing observable proves that a supplied context forwards orig's
// cancellation, deadline, and values. In particular, equal Done channels
// prove nothing. Two unrelated contexts that are never cancelled both
// report a nil Done channel, and a context may forward orig's Done while
// reporting a different Deadline or hiding orig's values. The body
// therefore gets a context that is cancelled when either orig or supplied
// is, that reports the earlier of the two deadlines, and that reads values
// from supplied first and from orig when supplied lacks them.
//
// The merged context is bound to the body. While the body runs, orig's
// cancellation reaches it through a callback registered on orig. When orig
// ends first, the merged context is cancelled with orig's cause. When the
// body returns first, release removes that callback from orig and cancels
// the merged context. One invocation may run many wrapped bodies, so
// without release each body would leave a callback and a context object
// attached to orig until the invocation itself ended.
func bodyContext(orig, supplied context.Context) (context.Context, func()) {
	if supplied == nil || sameContext(orig, supplied) {
		return orig, func() {}
	}

	merged := supplied
	releaseDeadline := func() {}
	if d, ok := orig.Deadline(); ok {
		if sd, sok := supplied.Deadline(); !sok || d.Before(sd) {
			merged, releaseDeadline = context.WithDeadline(merged, d)
		}
	}
	merged, cancel := context.WithCancelCause(merged)
	// Cancel the body's context when orig ends, with orig's cause, and
	// release the deadline context after it so the cause is not replaced
	// by a plain cancellation. A supplied context that ends first cancels
	// merged on its own, through the parent chain.
	stop := context.AfterFunc(orig, func() {
		cancel(context.Cause(orig))
		releaseDeadline()
	})
	release := func() {
		stop()
		cancel(nil)
		releaseDeadline()
	}
	return &fallbackValueContext{Context: merged, fallback: orig}, release
}

// sameContext reports whether a and b are the same context value.
//
// Comparing two interface values panics when both hold the same dynamic
// type and that type is not comparable, for example a struct with a slice
// field. A context.Context implementation may be such a type, and a hook
// that passes its context through unchanged then hands bodyContext two
// copies of it. So the comparison is guarded: two values of the same
// non-comparable type are reported as different, and bodyContext merges
// them, which keeps the body's values, deadline, and cancellation intact.
func sameContext(a, b context.Context) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	if va.Type() != vb.Type() {
		return false
	}
	if !va.Comparable() {
		return false
	}
	return a == b
}

// fallbackValueContext is a context that reads a value from Context first
// and from fallback when Context lacks it. Done, Err, and Deadline come from
// Context alone. Because Done and the cancellation lookup the standard
// library performs through Value both resolve to Context, contexts derived
// from a fallbackValueContext propagate cancellation the same way as ones
// derived from Context directly.
type fallbackValueContext struct {
	context.Context
	fallback context.Context
}

func (c *fallbackValueContext) Value(key any) any {
	if v := c.Context.Value(key); v != nil {
		return v
	}
	return c.fallback.Value(key)
}

// errWrapBodyUnfinished is the error returned when a wrap hook panics while
// the wrapped body it started on another goroutine has not yet returned.
// The body is not run again, and its result is not available.
var errWrapBodyUnfinished = errors.New("durable: plugin wrap hook panicked before the wrapped function returned; result unavailable")

// guardedFn runs a wrapped body at most once, whatever the wrap hooks
// around it do. The first call runs fn with the context that call supplies
// and records its outcome. Every later call returns the recorded outcome
// without running fn again, whatever context it supplies. A panic in fn is
// recorded and re-raised on the first call and on every later call, so a
// hook that recovers the body's panic cannot turn it into a normal result
// by calling fn again.
type guardedFn struct {
	fn wrapBody

	// hookCtx is the context the hook around this body received. It
	// stands in for a nil context supplied to call, and it is the context
	// fn runs with when the hook panics before calling fn.
	hookCtx context.Context

	mu       sync.Mutex
	entered  bool // fn has been called
	done     bool // fn returned or panicked
	result   any
	err      error
	panicked bool
	panicVal any
}

// call runs fn(ctx) on the first call and returns the recorded outcome on
// every later call. A nil ctx stands for the hook's own context. A later
// call after fn panicked re-raises that panic. A later call while fn is
// still running on another goroutine returns errWrapBodyUnfinished.
func (g *guardedFn) call(ctx context.Context) (any, error) {
	if ctx == nil {
		ctx = g.hookCtx
	}
	g.mu.Lock()
	if g.entered {
		result, err, done, panicked, panicVal := g.result, g.err, g.done, g.panicked, g.panicVal
		g.mu.Unlock()
		if !done {
			return nil, errWrapBodyUnfinished
		}
		if panicked {
			panic(panicVal)
		}
		return result, err
	}
	g.entered = true
	g.mu.Unlock()

	defer func() {
		if r := recover(); r != nil {
			g.mu.Lock()
			g.done = true
			g.panicked = true
			g.panicVal = r
			g.mu.Unlock()
			panic(r)
		}
	}()
	result, err := g.fn(ctx)
	g.mu.Lock()
	g.result, g.err, g.done = result, err, true
	g.mu.Unlock()
	return result, err
}

// rethrowBodyPanic re-raises the recorded panic when fn panicked. It is a
// no-op otherwise. Called after a wrap hook returns normally, so a hook
// that recovered the body's panic cannot report the body as successful.
func (g *guardedFn) rethrowBodyPanic() {
	g.mu.Lock()
	panicked, panicVal := g.panicked, g.panicVal
	g.mu.Unlock()
	if panicked {
		panic(panicVal)
	}
}

// invokeWrapSafely calls wrapFn(ctx, innerFn), recovering panics raised by
// the hook. innerFn is guarded so it runs at most once, with the context
// the hook passes it. If the hook panics before calling innerFn, innerFn
// runs once with ctx. If the hook panics after calling innerFn, the
// recorded result of that call is returned. If innerFn itself panicked,
// that panic reaches the caller even when the hook recovers it, calls
// innerFn again, or returns normally. A hook that calls innerFn more than
// once receives the first call's outcome on every call after it.
func invokeWrapSafely(ctx context.Context, wrapFn wrapHook, innerFn wrapBody) (result any, err error) {
	g := &guardedFn{fn: innerFn, hookCtx: ctx}
	defer func() {
		if r := recover(); r != nil {
			// Either the hook panicked or the body's panic propagated
			// through the hook. call runs the body when it never ran,
			// returns its recorded outcome when it did, and re-raises
			// the body's own panic when it panicked.
			result, err = g.call(ctx)
		}
	}()
	result, err = wrapFn(ctx, g.call)
	g.rethrowBodyPanic()
	return result, err
}

// enrichLogContext merges all plugins' log context enrichments in
// registration order, a later plugin's value replacing an earlier one's
// under the same key. Returns nil when d is nil or no plugin provides
// context.
func enrichLogContext(ctx context.Context, d *pluginDispatcher) map[string]any {
	if d == nil {
		return nil
	}
	var merged map[string]any
	for i := range d.plugins {
		fn := d.plugins[i].EnrichLogContext
		if fn == nil {
			continue
		}
		m := safeEnrichLogContext(ctx, fn)
		if m == nil {
			continue
		}
		if merged == nil {
			merged = make(map[string]any, len(m))
		}
		for k, v := range m {
			merged[k] = v
		}
	}
	return merged
}

// safeEnrichLogContext calls fn with panic recovery. A panicking hook
// contributes no fields and does not fail the log call or the invocation.
func safeEnrichLogContext(ctx context.Context, fn func(context.Context) map[string]any) (result map[string]any) {
	defer func() { _ = recover() }()
	return fn(ctx)
}

// hasLogEnricher reports whether at least one registered plugin implements
// EnrichLogContext. False for a nil dispatcher.
func (d *pluginDispatcher) hasLogEnricher() bool {
	if d == nil {
		return false
	}
	for i := range d.plugins {
		if d.plugins[i].EnrichLogContext != nil {
			return true
		}
	}
	return false
}

// checkpointedOperationInfo returns the OperationHookInfo that describes the
// checkpointed operation op of the execution executionArn, as the invocation
// hooks report it: the wire ID, the checkpointed status, timestamps, result,
// and error, with IsReplay set because the operation was recorded before
// this invocation. ChildrenOmitted is left false; the caller sets it from
// the operation's depth when a plugin depth bound is in effect.
//
// Attempt is the checkpointed attempt count of a step or a
// wait-for-condition, in any status. An operation replayed from a terminal
// checkpoint can dispatch no hook in an invocation. So this info is then
// the only place a plugin reads the attempt count from.
func checkpointedOperationInfo(executionArn string, op *operation) OperationHookInfo {
	info := OperationHookInfo{
		ExecutionArn:   executionArn,
		ID:             op.id,
		Name:           op.name,
		Type:           op.opType,
		SubType:        op.subType,
		Status:         toPluginOperationStatus(op.status),
		IsReplay:       true,
		ParentID:       op.parentID,
		StartTimestamp: op.startTimestamp,
		EndTimestamp:   op.endTimestamp,
		Result:         op.operationResult(),
		Error:          op.operationError(),
	}
	if op.step != nil {
		info.Attempt = op.step.attempt
	}
	return info
}

// checkpointedOperationDepth returns the depth in the operation tree of the
// checkpointed operation op, capped at limit: the number of operations
// between op and the root, found by following the wire parent IDs through
// state, or limit when the chain is at least that long. An operation with
// no parent, including the execution operation itself and every top-level
// operation, has depth 0. A parent ID the state does not hold still counts
// as one level; the walk stops there.
//
// The caller only needs to know whether the depth reaches limit, and the
// exact depth below it. Stopping at limit keeps the walk at most limit
// steps per operation, so a chain of n nested operations costs O(n*limit)
// rather than O(n^2), and a cyclic parent chain from malformed execution
// state terminates. limit must be positive.
func checkpointedOperationDepth(state *executionState, op *operation, limit int) int {
	depth := 0
	for parentID := op.parentID; parentID != "" && depth < limit; {
		depth++
		parent := state.getByWireID(parentID)
		if parent == nil {
			break
		}
		parentID = parent.parentID
	}
	return depth
}

// addCheckpointedOperationInfo adds the OperationHookInfo of the
// checkpointed operation op to m, keyed by wire ID, when the plugin depth
// bound reports it, with ChildrenOmitted set when op lies at the bound.
// bound is the root context's hookDepthBound; 0 reports every operation
// and skips the depth walk. Otherwise the walk stops at bound, the first
// depth the bound omits.
func addCheckpointedOperationInfo(m map[string]OperationHookInfo, executionArn string, state *executionState, bound int, op *operation) {
	info := checkpointedOperationInfo(executionArn, op)
	if bound != 0 {
		depth := checkpointedOperationDepth(state, op, bound)
		if depth >= bound {
			return
		}
		info.ChildrenOmitted = depth == bound-1
	}
	m[op.id] = info
}

// toPluginOperationStatus converts an internal operation status to the
// plugin-visible status type.
func toPluginOperationStatus(s operationStatus) PluginOperationStatus {
	switch s {
	case statusStarted:
		return PluginOperationStarted
	case statusReady:
		return PluginOperationReady
	case statusPending:
		return PluginOperationPending
	case statusSucceeded:
		return PluginOperationSucceeded
	case statusFailed:
		return PluginOperationFailed
	case statusTimedOut:
		return PluginOperationTimedOut
	case statusStopped:
		return PluginOperationStopped
	case statusCancelled:
		return PluginOperationCancelled
	default:
		return PluginOperationStatus(s)
	}
}
