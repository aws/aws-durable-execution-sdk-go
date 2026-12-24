package durable

import (
	"errors"
	"fmt"

	"github.com/aws/aws-durable-execution-sdk-go/internal/dagcore"
)

const (
	dagInvalidTaskNameWire    = "DagInvalidTaskNameError"
	dagDuplicateTaskWire      = "DagDuplicateTaskError"
	dagForeignDependencyWire  = "DagForeignDependencyError"
	dagCycleWire              = "DagCycleError"
	dagRegistrationClosedWire = "DagRegistrationClosedError"
)

// DagInvalidTaskNameError reports a task name that violates the DAG naming
// rules. A name must contain 1 to 100 ASCII letters, digits, or underscores,
// and must not contain the substring "DAG_NODE_T_".
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type DagInvalidTaskNameError struct {
	// Name is the DAG operation name.
	Name string

	recordedMessage string
	errorData       string
	stackTrace      []string
}

func (e *DagInvalidTaskNameError) Error() string {
	if e.recordedMessage != "" {
		return e.recordedMessage
	}
	return fmt.Sprintf("durable: dag %q: invalid task name", e.Name)
}

func (e *DagInvalidTaskNameError) operationError() *OperationError {
	return newDagOperationError(dagInvalidTaskNameWire, e.Name, e.Error(), e.errorData, e.stackTrace)
}

// As supports [errors.As] matching against [*OperationError].
func (e *DagInvalidTaskNameError) As(target any) bool {
	return asOperationError(target, e.operationError())
}

// DagDuplicateTaskError reports a task name that another task in the same
// DAG already uses.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type DagDuplicateTaskError struct {
	// Name is the DAG operation name.
	Name string

	recordedMessage string
	errorData       string
	stackTrace      []string
}

func (e *DagDuplicateTaskError) Error() string {
	if e.recordedMessage != "" {
		return e.recordedMessage
	}
	return fmt.Sprintf("durable: dag %q: duplicate task name", e.Name)
}

func (e *DagDuplicateTaskError) operationError() *OperationError {
	return newDagOperationError(dagDuplicateTaskWire, e.Name, e.Error(), e.errorData, e.stackTrace)
}

// As supports [errors.As] matching against [*OperationError].
func (e *DagDuplicateTaskError) As(target any) bool {
	return asOperationError(target, e.operationError())
}

// DagForeignDependencyError reports a dependency handle that belongs to
// another DAG or that the current registration did not create.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type DagForeignDependencyError struct {
	// Name is the DAG operation name.
	Name string

	recordedMessage string
	errorData       string
	stackTrace      []string
}

func (e *DagForeignDependencyError) Error() string {
	if e.recordedMessage != "" {
		return e.recordedMessage
	}
	return fmt.Sprintf("durable: dag %q: foreign or unregistered task handle", e.Name)
}

func (e *DagForeignDependencyError) operationError() *OperationError {
	return newDagOperationError(dagForeignDependencyWire, e.Name, e.Error(), e.errorData, e.stackTrace)
}

// As supports [errors.As] matching against [*OperationError].
func (e *DagForeignDependencyError) As(target any) bool {
	return asOperationError(target, e.operationError())
}

// DagCycleError reports a dependency cycle in the registered graph.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type DagCycleError struct {
	// Name is the DAG operation name.
	Name string

	recordedMessage string
	errorData       string
	stackTrace      []string
}

func (e *DagCycleError) Error() string {
	if e.recordedMessage != "" {
		return e.recordedMessage
	}
	return fmt.Sprintf("durable: dag %q: dependency cycle", e.Name)
}

func (e *DagCycleError) operationError() *OperationError {
	return newDagOperationError(dagCycleWire, e.Name, e.Error(), e.errorData, e.stackTrace)
}

// As supports [errors.As] matching against [*OperationError].
func (e *DagCycleError) As(target any) bool {
	return asOperationError(target, e.operationError())
}

// DagRegistrationClosedError reports a task method call after the DAG
// registration function returned.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type DagRegistrationClosedError struct {
	// Name is the DAG operation name.
	Name string

	recordedMessage string
	errorData       string
	stackTrace      []string
}

func (e *DagRegistrationClosedError) Error() string {
	if e.recordedMessage != "" {
		return e.recordedMessage
	}
	return fmt.Sprintf("durable: dag %q: task registration is closed", e.Name)
}

func (e *DagRegistrationClosedError) operationError() *OperationError {
	return newDagOperationError(dagRegistrationClosedWire, e.Name, e.Error(), e.errorData, e.stackTrace)
}

// As supports [errors.As] matching against [*OperationError].
func (e *DagRegistrationClosedError) As(target any) bool {
	return asOperationError(target, e.operationError())
}

func newDagOperationError(wireType, name, message, data string, stackTrace []string) *OperationError {
	return &OperationError{
		Name:       name,
		ErrorType:  wireType,
		Message:    message,
		ErrorData:  data,
		StackTrace: stackTrace,
		Err:        errorRecord{errType: wireType, message: message}.standIn(nil),
	}
}

func isDagError(err error) bool {
	switch err.(type) {
	case *DagInvalidTaskNameError,
		*DagDuplicateTaskError,
		*DagForeignDependencyError,
		*DagCycleError,
		*DagRegistrationClosedError:
		return true
	}
	return false
}

// dagErrorFromRecord rebuilds the concrete DAG error from the failure
// record of the DAG's own child context. It returns nil when the record
// does not name a DAG error type. The DAG operation is the only caller, so
// a native operation that fails with a handler type of the same name keeps
// its own error.
//
// The record holds only the error type, message, data, and stack trace. The
// SDK writes no marker that tells its own DAG error from a handler error
// with the same type name, and replay sees only the record. So DAG error
// type names are reserved: a register error whose type is named like a DAG
// error is rebuilt as that DAG error, on the first run and on replay.
func dagErrorFromRecord(childErr *ChildContextError) error {
	name, message, data, trace := childErr.Name, childErr.Message, childErr.ErrorData, childErr.StackTrace
	switch childErr.ErrorType {
	case dagInvalidTaskNameWire:
		return &DagInvalidTaskNameError{Name: name, recordedMessage: message, errorData: data, stackTrace: trace}
	case dagDuplicateTaskWire:
		return &DagDuplicateTaskError{Name: name, recordedMessage: message, errorData: data, stackTrace: trace}
	case dagForeignDependencyWire:
		return &DagForeignDependencyError{Name: name, recordedMessage: message, errorData: data, stackTrace: trace}
	case dagCycleWire:
		return &DagCycleError{Name: name, recordedMessage: message, errorData: data, stackTrace: trace}
	case dagRegistrationClosedWire:
		return &DagRegistrationClosedError{Name: name, recordedMessage: message, errorData: data, stackTrace: trace}
	}
	return nil
}

func dagErrorFromInfo(info *dagcore.ErrorInfo) error {
	if info == nil {
		return nil
	}
	switch info.Kind {
	case dagcore.ErrorInvalidTaskName:
		err := &DagInvalidTaskNameError{Name: info.Name}
		if info.Detail != "" {
			err.recordedMessage = fmt.Sprintf("durable: dag %q: invalid task name %q: %s", info.Name, info.TaskName, info.Detail)
		} else {
			err.recordedMessage = fmt.Sprintf("durable: dag %q: invalid task name %q", info.Name, info.TaskName)
		}
		return err
	case dagcore.ErrorDuplicateTask:
		return &DagDuplicateTaskError{
			Name:            info.Name,
			recordedMessage: fmt.Sprintf("durable: dag %q: duplicate task name %q", info.Name, info.TaskName),
		}
	case dagcore.ErrorForeignDependency:
		return &DagForeignDependencyError{
			Name:            info.Name,
			recordedMessage: fmt.Sprintf("durable: dag %q: task %q depends on a foreign or unregistered task handle", info.Name, info.TaskName),
		}
	case dagcore.ErrorCycle:
		err := &DagCycleError{Name: info.Name}
		if info.TaskName != "" {
			err.recordedMessage = fmt.Sprintf("durable: dag %q: dependency cycle includes task %q", info.Name, info.TaskName)
		}
		return err
	}
	return fmt.Errorf("durable: dag %q: registration failed", info.Name)
}

// ErrTaskSkipped is the sentinel a skipped dependency's error matches.
//
// EXPERIMENTAL: this variable is experimental and may be changed or removed
// in a future release.
var ErrTaskSkipped = errors.New("durable: task skipped")
