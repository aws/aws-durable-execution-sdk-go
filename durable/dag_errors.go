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
	dagInvalidTriggerRuleWire = "DagInvalidTriggerRuleError"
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

// DagInvalidTriggerRuleError reports a trigger rule that this release does
// not support. Only ALL_SUCCESS is accepted for now.
//
// EXPERIMENTAL: this type is experimental and may be changed or removed in
// a future release.
type DagInvalidTriggerRuleError struct {
	// Name is the DAG operation name.
	Name string

	recordedMessage string
	errorData       string
	stackTrace      []string
}

func (e *DagInvalidTriggerRuleError) Error() string {
	if e.recordedMessage != "" {
		return e.recordedMessage
	}
	return fmt.Sprintf("durable: dag %q: trigger rule is not supported; only ALL_SUCCESS is accepted", e.Name)
}

func (e *DagInvalidTriggerRuleError) operationError() *OperationError {
	return newDagOperationError(dagInvalidTriggerRuleWire, e.Name, e.Error(), e.errorData, e.stackTrace)
}

// As supports [errors.As] matching against [*OperationError].
func (e *DagInvalidTriggerRuleError) As(target any) bool {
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
		*DagInvalidTriggerRuleError,
		*DagRegistrationClosedError:
		return true
	}
	return false
}

func isDagWireType(wireType string) bool {
	switch wireType {
	case dagInvalidTaskNameWire,
		dagDuplicateTaskWire,
		dagForeignDependencyWire,
		dagCycleWire,
		dagInvalidTriggerRuleWire,
		dagRegistrationClosedWire:
		return true
	}
	return false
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
	case dagcore.ErrorUnsupportedTriggerRule:
		return &DagInvalidTriggerRuleError{
			Name: info.Name,
			recordedMessage: fmt.Sprintf("durable: dag %q: task %q: trigger rule %q is not supported; only ALL_SUCCESS is accepted",
				info.Name, info.TaskName, TriggerRule(info.Rule)),
		}
	case dagcore.ErrorLateRegistration:
		return &DagRegistrationClosedError{Name: info.Name}
	}
	return fmt.Errorf("durable: dag %q: registration failed", info.Name)
}

// ErrTaskSkipped is the sentinel a skipped dependency's error matches.
//
// EXPERIMENTAL: this variable is experimental and may be changed or removed
// in a future release.
var ErrTaskSkipped = errors.New("durable: task skipped")
