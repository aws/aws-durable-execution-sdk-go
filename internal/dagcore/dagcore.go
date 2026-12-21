// Package dagcore holds the generic-independent state of a DAG registration.
//
// The package lives under the module's internal directory. The public
// durable package aliases the handle, builder, and dependency types it
// needs, and the internal dag package supplies the typed task methods.
// Nothing in this package is public API.
package dagcore

import (
	"errors"
	"reflect"
	"regexp"
)

// ErrorKind identifies a registration failure. The durable package maps it
// to the corresponding DAG error type.
type ErrorKind string

const (
	ErrorInvalidTaskName        ErrorKind = "invalid_task_name"
	ErrorDuplicateTask          ErrorKind = "duplicate_task"
	ErrorForeignDependency      ErrorKind = "foreign_dependency"
	ErrorCycle                  ErrorKind = "cycle"
	ErrorUnsupportedTriggerRule ErrorKind = "unsupported_trigger_rule"
	ErrorLateRegistration       ErrorKind = "late_registration"
)

// ErrorInfo describes one registration failure. TaskName is empty when the
// failure applies to the whole DAG.
type ErrorInfo struct {
	Kind     ErrorKind
	Name     string
	TaskName string
	Detail   string
	Rule     string
}

// TriggerRule decides when the scheduler starts a task.
type TriggerRule string

const (
	AllSuccess TriggerRule = "ALL_SUCCESS"
	AllDone    TriggerRule = "ALL_DONE"
	AllFailed  TriggerRule = "ALL_FAILED"
	AnyFailed  TriggerRule = "ANY_FAILED"
	AnySuccess TriggerRule = "ANY_SUCCESS"
	NoneFailed TriggerRule = "NONE_FAILED"
)

// DepStatus is the terminal state of a data dependency.
type DepStatus int

const (
	DepStatusMissing DepStatus = iota
	DepStatusSucceeded
	DepStatusFailed
	DepStatusSkipped
)

// DepOutcome is one dependency's value or failure.
type DepOutcome struct {
	Status     DepStatus
	Value      any
	Err        error
	SkipReason string
}

// Deps holds the resolved values of a task's data dependencies.
type Deps struct {
	outcomes map[*TaskState]DepOutcome
}

// NewDeps returns an empty dependency set for a task callback.
func NewDeps() Deps {
	return Deps{outcomes: map[*TaskState]DepOutcome{}}
}

// SetDep records h's outcome in d. The durable package calls it while it
// resolves task dependencies. It stays a package function so the exported
// method set of the aliased Deps does not gain a DAG-internal setter.
func SetDep(d *Deps, h AnyHandle, outcome DepOutcome) {
	state := handleState(h)
	if d == nil || state == nil {
		return
	}
	if d.outcomes == nil {
		d.outcomes = map[*TaskState]DepOutcome{}
	}
	d.outcomes[state] = outcome
}

// LookupDep returns h's outcome. It returns false when h has no entry.
func LookupDep[T any](d Deps, h Handle[T]) (DepOutcome, bool) {
	if d.outcomes == nil || h.state == nil {
		return DepOutcome{}, false
	}
	outcome, ok := d.outcomes[h.state]
	return outcome, ok
}

// TaskName returns h's task name, or an empty string for a zero handle.
func TaskName[T any](h Handle[T]) string {
	if h.state == nil {
		return ""
	}
	return h.state.name
}

// TaskState is one registered task. Its fields are private because only
// this package mutates registration state.
type TaskState struct {
	name         string
	id           string
	registration *Registration
	registered   bool
	deps         []*TaskState
	after        []*TaskState
	triggerRule  TriggerRule
	runIf        func(Deps) bool
	native       any
	rawOptions   any
	start        StartFunc
}

// StartFunc runs one task operation. taskID is the logical task ID and
// deps holds the resolved data dependencies.
type StartFunc func(ctx any, taskID string, deps Deps, native any) (any, error)

// StartStepFunc runs the native step operation under an explicit ID. The
// durable package supplies the implementation, so this package needs no
// dependency on the SDK.
type StartStepFunc func(ctx any, taskID, name string, fn func(stepCtx any) (any, error), native any) (any, error)

// Registration is one DAG's set of tasks.
type Registration struct {
	builder *Builder
	tasks   map[string]*TaskState
	order   []*TaskState
	err     *ErrorInfo
	closed  bool
}

// Builder is the DAG context passed to a registration function.
type Builder struct {
	name         string
	id           string
	context      any
	registration *Registration
	startStep    StartStepFunc
	lateError    func() error
}

// NewBuilder creates an open registration for the DAG container with
// logical ID id.
func NewBuilder(ctx any, name, id string, startStep StartStepFunc, lateError func() error) *Builder {
	b := &Builder{
		name:      name,
		id:        id,
		context:   ctx,
		startStep: startStep,
		lateError: lateError,
	}
	b.registration = &Registration{
		builder: b,
		tasks:   map[string]*TaskState{},
	}
	return b
}

// Context returns the DAG child context.
func Context(b *Builder) any {
	if b == nil {
		return nil
	}
	return b.context
}

// AnyHandle is the non-generic view of a TaskHandle.
type AnyHandle interface {
	dagTaskHandle() *TaskState
}

// Handle is a typed task handle.
type Handle[T any] struct {
	state *TaskState
}

// NewHandle wraps a registered task state.
func NewHandle[T any](state *TaskState) Handle[T] {
	return Handle[T]{state: state}
}

func (h Handle[T]) dagTaskHandle() *TaskState { return h.state }

// After adds ordering-only dependencies.
//
// EXPERIMENTAL: this method is experimental and may be changed or removed in
// a future release.
func (h Handle[T]) After(deps ...AnyHandle) Handle[T] {
	if h.state == nil || h.state.registration == nil {
		return h
	}
	b := h.state.registration.builder
	if h.state.registration.closed {
		b.late()
		return h
	}
	for _, dep := range deps {
		state, ok := b.registeredState(dep)
		if !ok {
			b.setError(ErrorForeignDependency, h.state.name, "", "")
			continue
		}
		h.state.after = append(h.state.after, state)
	}
	return h
}

// TriggerRule sets the task's trigger rule. Only ALL_SUCCESS is accepted
// in this release.
//
// EXPERIMENTAL: this method is experimental and may be changed or removed in
// a future release.
func (h Handle[T]) TriggerRule(rule TriggerRule) Handle[T] {
	if h.state == nil || h.state.registration == nil {
		return h
	}
	b := h.state.registration.builder
	if h.state.registration.closed {
		b.late()
		return h
	}
	if rule != AllSuccess {
		b.setError(ErrorUnsupportedTriggerRule, h.state.name, "", string(rule))
	}
	// AllSuccess is the only accepted rule and every task starts with it,
	// so an accepted call changes no state.
	return h
}

// handleState returns h's task state, or nil when h is a nil interface or a
// typed nil handle. Calling a value-receiver method on a typed nil pointer
// panics, so the nil pointer is rejected before the method call.
func handleState(h AnyHandle) *TaskState {
	if h == nil {
		return nil
	}
	value := reflect.ValueOf(h)
	if value.Kind() == reflect.Pointer && value.IsNil() {
		return nil
	}
	return h.dagTaskHandle()
}

func (b *Builder) registeredState(h AnyHandle) (*TaskState, bool) {
	if b == nil {
		return nil, false
	}
	state := handleState(h)
	if state == nil || state.registration != b.registration || !state.registered {
		return nil, false
	}
	return state, true
}

func (b *Builder) setError(kind ErrorKind, taskName, detail, rule string) {
	if b == nil || b.registration == nil || b.registration.err != nil {
		return
	}
	b.registration.err = &ErrorInfo{
		Kind:     kind,
		Name:     b.name,
		TaskName: taskName,
		Detail:   detail,
		Rule:     rule,
	}
}

var errRegistrationClosed = errors.New("durable: DAG registration is closed")

// late records the late-registration failure and panics with the DAG error
// value the durable package supplied.
func (b *Builder) late() {
	if b == nil {
		panic(errRegistrationClosed)
	}
	b.setError(ErrorLateRegistration, "", "", "")
	if b.lateError != nil {
		panic(b.lateError())
	}
	panic(errRegistrationClosed)
}

var taskNamePattern = regexp.MustCompile(`^[a-zA-Z0-9_]+$`)

func validTaskName(name string) bool {
	return len(name) >= 1 && len(name) <= 100 && taskNamePattern.MatchString(name) &&
		!containsDAGNodeMarker(name)
}

func containsDAGNodeMarker(name string) bool {
	const marker = "DAG_NODE_T_"
	for i := 0; i+len(marker) <= len(name); i++ {
		if name[i:i+len(marker)] == marker {
			return true
		}
	}
	return false
}

// TaskSpec is one task registration request.
type TaskSpec struct {
	Name       string
	Deps       []AnyHandle
	RawOptions any
	Start      StartFunc
}

// RegisterTask validates and records one task. It returns nil when the
// registration failed. The caller wraps the state in a typed handle.
func RegisterTask(b *Builder, spec TaskSpec) *TaskState {
	if b == nil || b.registration == nil {
		return nil
	}
	if b.registration.closed {
		b.late()
		return nil
	}
	if !validTaskName(spec.Name) {
		b.setError(ErrorInvalidTaskName, spec.Name, "", "")
		return nil
	}
	if _, exists := b.registration.tasks[spec.Name]; exists {
		b.setError(ErrorDuplicateTask, spec.Name, "", "")
		return nil
	}
	deps := make([]*TaskState, 0, len(spec.Deps))
	for _, dep := range spec.Deps {
		state, ok := b.registeredState(dep)
		if !ok {
			b.setError(ErrorForeignDependency, spec.Name, "", "")
			return nil
		}
		deps = append(deps, state)
	}
	state := &TaskState{
		name:         spec.Name,
		id:           b.id + "-DAG_NODE_T_" + spec.Name,
		registration: b.registration,
		registered:   true,
		deps:         deps,
		triggerRule:  AllSuccess,
		rawOptions:   spec.RawOptions,
		start:        spec.Start,
	}
	b.registration.tasks[spec.Name] = state
	b.registration.order = append(b.registration.order, state)
	return state
}

// CloseAndValidate closes registration and checks the complete dependency
// graph, including edges added with After.
func CloseAndValidate(b *Builder) {
	if b == nil || b.registration == nil {
		return
	}
	b.registration.closed = true
	if b.registration.err != nil {
		return
	}
	const (
		visiting = 1
		visited  = 2
	)
	color := map[*TaskState]int{}
	// visit returns the task that closes a cycle, or nil when the graph
	// below task is acyclic.
	var visit func(*TaskState) *TaskState
	visit = func(task *TaskState) *TaskState {
		switch color[task] {
		case visiting:
			return task
		case visited:
			return nil
		}
		color[task] = visiting
		for _, next := range task.deps {
			if cycle := visit(next); cycle != nil {
				return cycle
			}
		}
		for _, next := range task.after {
			if cycle := visit(next); cycle != nil {
				return cycle
			}
		}
		color[task] = visited
		return nil
	}
	for _, task := range b.registration.order {
		if cycle := visit(task); cycle != nil {
			b.setError(ErrorCycle, cycle.name, "", "")
			return
		}
	}
}

// RegistrationError returns the first registration failure.
func RegistrationError(b *Builder) *ErrorInfo {
	if b == nil || b.registration == nil {
		return nil
	}
	return b.registration.err
}

// TaskNames returns registered task names in registration order.
func TaskNames(b *Builder) []string {
	if b == nil || b.registration == nil {
		return nil
	}
	names := make([]string, 0, len(b.registration.order))
	for _, task := range b.registration.order {
		names = append(names, task.name)
	}
	return names
}

// TaskRawOptions returns the options a task was registered with.
func TaskRawOptions(b *Builder, name string) any {
	if b == nil || b.registration == nil {
		return nil
	}
	if task := b.registration.tasks[name]; task != nil {
		return task.rawOptions
	}
	return nil
}

// SetTaskConfig stores the normalized options for the scheduler.
func SetTaskConfig(b *Builder, name string, runIf func(Deps) bool, native any) {
	if b == nil || b.registration == nil {
		return
	}
	if task := b.registration.tasks[name]; task != nil {
		task.runIf = runIf
		task.native = native
	}
}

// TaskRunIf returns the normalized runIf predicate for a task.
func TaskRunIf(b *Builder, name string) func(Deps) bool {
	if b == nil || b.registration == nil {
		return nil
	}
	if task := b.registration.tasks[name]; task != nil {
		return task.runIf
	}
	return nil
}

// TaskNative returns the normalized native operation options for a task.
func TaskNative(b *Builder, name string) any {
	if b == nil || b.registration == nil {
		return nil
	}
	if task := b.registration.tasks[name]; task != nil {
		return task.native
	}
	return nil
}

// TaskID returns the logical ID of a registered task.
func TaskID(b *Builder, name string) string {
	if b == nil || b.registration == nil {
		return ""
	}
	if task := b.registration.tasks[name]; task != nil {
		return task.id
	}
	return ""
}

// StartStep runs the task's native step operation through the explicit-ID
// starter supplied by the durable package.
func StartStep(b *Builder, ctx any, taskID, name string, fn func(stepCtx any) (any, error), native any) (any, error) {
	if b == nil || b.startStep == nil {
		return nil, errRegistrationClosed
	}
	return b.startStep(ctx, taskID, name, fn, native)
}
