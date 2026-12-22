package durable

import (
	"crypto/md5" //nolint:gosec // identifier encoding, not cryptography
	"encoding/hex"
	"sync"
	"time"
)

// operationStatus mirrors the OperationStatus values of the Lambda durable
// execution API.
type operationStatus string

// Operation statuses, as returned by the Lambda durable execution API.
const (
	statusStarted   operationStatus = "STARTED"
	statusPending   operationStatus = "PENDING"
	statusReady     operationStatus = "READY"
	statusSucceeded operationStatus = "SUCCEEDED"
	statusFailed    operationStatus = "FAILED"
	statusCancelled operationStatus = "CANCELLED"
	statusTimedOut  operationStatus = "TIMED_OUT"
	statusStopped   operationStatus = "STOPPED"
)

// terminal reports whether the status is a settled outcome that replay can
// return without re-executing the operation.
func (s operationStatus) terminal() bool {
	switch s {
	case statusSucceeded, statusFailed, statusCancelled, statusTimedOut, statusStopped:
		return true
	default:
		return false
	}
}

// operation is the checkpointed record of one durable operation, as
// returned by the Lambda durable execution API. Fields are added as the
// engine consumes them.
type operation struct {
	id       string
	parentID string
	status   operationStatus
	opType   string // wire Type (e.g. "STEP", "BATCH", "CONTEXT")
	subType  string // wire SubType (e.g. "Step", "WaitForCondition")
	name     string // caller-supplied operation name

	// startTimestamp and endTimestamp are parsed from the wire payload's
	// ISO 8601 strings. Zero when absent from the payload.
	startTimestamp time.Time
	endTimestamp   time.Time

	// scheduledEnd is when a wait completes, from its wait details. Zero
	// when absent.
	scheduledEnd time.Time

	step     *stepDetails
	invoke   *invokeDetails
	childCtx *contextDetails
	callback *callbackDetails
}

// setTimestamps records the operation's start and end times from a wire
// record's optional timestamps. A nil pointer means the field was absent
// and leaves the corresponding timestamp zero.
//
// Every path that builds an operation from wire data (the invocation
// payload and checkpoint API responses) calls this, so an operation
// carries the same timestamps whichever way it arrived.
func (op *operation) setTimestamps(start, end *time.Time) {
	if start != nil {
		op.startTimestamp = *start
	}
	if end != nil {
		op.endTimestamp = *end
	}
}

// callbackDetails is the callback-specific portion of a checkpointed
// operation.
type callbackDetails struct {
	// callbackID is the identifier the external system uses to submit
	// a result via SendDurableExecutionCallback{Success,Failure,Heartbeat}.
	callbackID string

	// result is the serialized result payload. Set when the callback
	// succeeded.
	result string

	// errType, errMessage, errData, and stackTrace describe the callback
	// failure. Set when the callback failed or timed out.
	errType    string
	errMessage string
	errData    string
	stackTrace []string
}

// record returns the recorded failure.
func (d *callbackDetails) record() errorRecord {
	return errorRecord{errType: d.errType, message: d.errMessage, data: d.errData, stackTrace: d.stackTrace}
}

// invokeDetails is the chained-invoke portion of a checkpointed operation.
type invokeDetails struct {
	// result is the serialized result of the invoked function. Set when
	// the invoke succeeded.
	result string

	// errType, errMessage, errData, and stackTrace describe the invoked
	// function's failure. Set when the invoke failed.
	errType    string
	errMessage string
	errData    string
	stackTrace []string
}

// record returns the recorded failure.
func (d *invokeDetails) record() errorRecord {
	return errorRecord{errType: d.errType, message: d.errMessage, data: d.errData, stackTrace: d.stackTrace}
}

// contextDetails is the child-context portion of a checkpointed operation.
type contextDetails struct {
	// result is the serialized result of the child-context function.
	// Set when the context succeeded.
	result string

	// replayChildren indicates that the child context's result exceeded
	// the checkpoint payload limit. On replay the child body must be
	// re-executed to reconstruct the result rather than deserializing
	// from the checkpoint.
	replayChildren bool

	// errType, errMessage, errData, and stackTrace describe the
	// child-context failure. Set when the context failed.
	errType    string
	errMessage string
	errData    string
	stackTrace []string
}

// record returns the recorded failure.
func (d *contextDetails) record() errorRecord {
	return errorRecord{errType: d.errType, message: d.errMessage, data: d.errData, stackTrace: d.stackTrace}
}

// stepDetails is the step-specific portion of a checkpointed operation.
type stepDetails struct {
	// attempt is the number of attempts already made.
	attempt int

	// nextAttempt is when the next attempt of a pending retry or
	// condition check is due. Zero when absent.
	nextAttempt time.Time

	// result is the serialized step result. Set when the step succeeded.
	result string

	// errType, errMessage, errData, and stackTrace describe the failure
	// recorded by the last attempt. Set when the step failed.
	errType    string
	errMessage string
	errData    string
	stackTrace []string
}

// record returns the recorded failure.
func (d *stepDetails) record() errorRecord {
	return errorRecord{errType: d.errType, message: d.errMessage, data: d.errData, stackTrace: d.stackTrace}
}

// executionState holds the checkpointed operations for the current
// execution, keyed by wire operation ID. Wire IDs are 16-hex-char truncated
// MD5 hashes of the positional operation ID; get hashes internally so
// callers use positional IDs throughout.
type executionState struct {
	// mu protects the operations map from concurrent read/write access.
	// Readers (get, getByWireID, len, range) take RLock; writers (merge)
	// take Lock.
	mu         sync.RWMutex
	operations map[string]*operation

	// childCount counts, per parent wire ID, the operations that record
	// that parent as their ParentId. It answers hasChildOf without a scan
	// and is maintained by newExecutionState and merge under mu.
	childCount map[string]int

	// updated holds the wire IDs of the operations whose status changed
	// between the previous invocation and this one, as the invocation
	// payload reports them. It is written once, before the handler runs,
	// and only read afterwards, so it needs no lock. An operation in this
	// set settled outside the SDK's own invocations, so the invocation
	// that observes its terminal checkpoint reports the end as live, not
	// replayed.
	updated map[string]struct{}

	// settledAtStart holds the wire IDs of the operations that were
	// already terminal in the state the invocation started from. It is
	// written once, by newExecutionState, and only read afterwards, so it
	// needs no lock. An operation that is absent from it settled during
	// this invocation, or has not settled.
	settledAtStart map[string]struct{}

	// trackChanges makes merge report and record status changes. The
	// handler sets it before the handler function runs, and only when a
	// plugin implements OnOperationChange or OnInvocationEnd, so an
	// invocation without such a plugin pays nothing for the comparison.
	trackChanges bool

	// changed maps the wire ID of each operation whose status a merge
	// changed during this invocation to the sequence number of the first
	// merge that changed it. Guarded by mu. An operation in this map is
	// reported with IsReplay false in the Operations map of
	// OnOperationChange and of OnInvocationEnd, because its current record
	// was produced during this invocation.
	changed map[string]uint64

	// mergeSeq counts the merges that changed a status while trackChanges
	// is set. Guarded by mu. See changed.
	mergeSeq uint64

	// endMu guards endDispatched.
	endMu sync.Mutex

	// endDispatched holds the wire IDs of the operations whose end this
	// invocation dispatched to the plugins. A branch goroutine can still
	// replay an operation while the invocation dispatches the ends of the
	// operations the handler did not reach. Both read and write this set,
	// so each operation dispatches at most one end per invocation.
	endDispatched map[string]struct{}

	// fatalMu guards fatal.
	fatalMu sync.Mutex

	// fatal is the first error recorded with recordFatal. The invocation
	// fails the execution with it after the handler returns, even when the
	// handler recovered the panic that reported it or returned normally.
	fatal error
}

// recordFatal records err as the error the execution fails with. The first
// recorded error wins.
func (s *executionState) recordFatal(err error) {
	s.fatalMu.Lock()
	defer s.fatalMu.Unlock()
	if s.fatal == nil {
		s.fatal = err
	}
}

// fatalError returns the error recorded with recordFatal, or nil.
func (s *executionState) fatalError() error {
	s.fatalMu.Lock()
	defer s.fatalMu.Unlock()
	return s.fatal
}

func newExecutionState(ops []*operation) *executionState {
	s := &executionState{
		operations:     make(map[string]*operation, len(ops)),
		childCount:     make(map[string]int),
		settledAtStart: make(map[string]struct{}),
	}
	for _, op := range ops {
		s.insert(op)
		if op.status.terminal() {
			s.settledAtStart[op.id] = struct{}{}
		}
	}
	return s
}

// insert stores op and, when op is new, counts it for its parent. The
// caller holds mu, or constructs the state before it is shared.
func (s *executionState) insert(op *operation) {
	if _, present := s.operations[op.id]; !present && op.parentID != "" {
		s.childCount[op.parentID]++
	}
	s.operations[op.id] = op
}

// setUpdatedOperationIDs records the wire IDs of the operations the
// invocation payload reports as changed since the previous invocation.
// Called once, before any operation runs.
func (s *executionState) setUpdatedOperationIDs(wireIDs []string) {
	if len(wireIDs) == 0 {
		s.updated = nil
		return
	}
	s.updated = make(map[string]struct{}, len(wireIDs))
	for _, id := range wireIDs {
		s.updated[id] = struct{}{}
	}
}

// newOutcome reports whether the outcome of the operation with the
// positional ID is one the previous invocation did not have. That holds
// in two cases:
//
//  1. The invocation payload lists the operation as updated since the
//     previous invocation.
//  2. The operation was not terminal when this invocation started, so its
//     outcome was produced during this invocation.
//
// Code that receives a new outcome runs for the first time; see
// execContext.observeOutcome.
func (s *executionState) newOutcome(positionalID string) bool {
	return s.newOutcomeByWireID(hashID(positionalID))
}

// newOutcomeByWireID is newOutcome for an operation already identified by
// its wire ID.
func (s *executionState) newOutcomeByWireID(wireID string) bool {
	if _, ok := s.updated[wireID]; ok {
		return true
	}
	_, settled := s.settledAtStart[wireID]
	return !settled
}

// claimEnd records that this invocation dispatches the end of the
// operation with the wire ID. It reports true to the first caller for an
// ID and false to every later caller, so the caller dispatches the end
// only when it reports true.
func (s *executionState) claimEnd(wireID string) bool {
	s.endMu.Lock()
	defer s.endMu.Unlock()
	if _, ok := s.endDispatched[wireID]; ok {
		return false
	}
	if s.endDispatched == nil {
		s.endDispatched = make(map[string]struct{})
	}
	s.endDispatched[wireID] = struct{}{}
	return true
}

// get returns the checkpointed operation for the positional ID, or nil if
// the operation has not been checkpointed.
func (s *executionState) get(positionalID string) *operation {
	s.mu.RLock()
	op := s.operations[hashID(positionalID)]
	s.mu.RUnlock()
	return op
}

// getByWireID returns the checkpointed operation for an already-hashed wire
// operation ID, or nil if unknown. Used for IDs the service supplies in wire
// form (e.g. UpdatedOperationIds), which must not be hashed again.
func (s *executionState) getByWireID(wireID string) *operation {
	s.mu.RLock()
	op := s.operations[wireID]
	s.mu.RUnlock()
	return op
}

// hasChildOf reports whether any checkpointed operation records the
// operation with the positional ID as its ParentId. A checkpointed child
// context replays when this holds for it, whatever the position of its
// first checkpointed operation.
func (s *executionState) hasChildOf(positionalID string) bool {
	s.mu.RLock()
	n := s.childCount[hashID(positionalID)]
	s.mu.RUnlock()
	return n > 0
}

// merge inserts or replaces operations in the map. Callers that hold
// checkpointer.mu must call merge (not assign to the map directly) so that
// the lock order checkpointer.mu → executionState.mu is respected.
//
// When trackChanges is set, merge returns the operations of ops whose
// status differs from the status the map held for the same ID, in the
// order of ops. An operation the map did not hold counts as changed. merge
// returns nil when trackChanges is unset or no status changed.
func (s *executionState) merge(ops []*operation) []*operation {
	var changed []*operation
	s.mu.Lock()
	if s.childCount == nil {
		s.childCount = make(map[string]int)
	}
	for _, op := range ops {
		if s.trackChanges {
			if prev, present := s.operations[op.id]; !present || prev.status != op.status {
				if s.changed == nil {
					s.changed = make(map[string]uint64)
				}
				if len(changed) == 0 {
					s.mergeSeq++
				}
				if _, seen := s.changed[op.id]; !seen {
					s.changed[op.id] = s.mergeSeq
				}
				changed = append(changed, op)
			}
		}
		s.insert(op)
	}
	s.mu.Unlock()
	return changed
}

// snapshot returns every operation in the map, in no defined order, and
// the sequence number of the latest merge that changed a status. Both are
// read under one lock, so they describe the same moment. The operation
// records are shared, not copied: a record is never modified after it
// enters the map.
func (s *executionState) snapshot() (ops []*operation, seq uint64) {
	s.mu.RLock()
	ops = make([]*operation, 0, len(s.operations))
	for _, op := range s.operations {
		ops = append(ops, op)
	}
	seq = s.mergeSeq
	s.mu.RUnlock()
	return ops, seq
}

// rangeChangedThrough calls fn with the wire ID of each operation whose
// status a merge changed during this invocation, counting only the merges
// up to and including the one numbered seq.
func (s *executionState) rangeChangedThrough(seq uint64, fn func(id string)) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for id, first := range s.changed {
		if first <= seq {
			fn(id)
		}
	}
}

// numOperations returns the number of checkpointed operations.
func (s *executionState) numOperations() int {
	s.mu.RLock()
	n := len(s.operations)
	s.mu.RUnlock()
	return n
}

// rangeOperations calls fn for each operation in the map. If fn returns
// false, iteration stops.
func (s *executionState) rangeOperations(fn func(*operation) bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, op := range s.operations {
		if !fn(op) {
			return
		}
	}
}

// executionOperation returns the root EXECUTION operation, or nil when the
// state holds none. The operation is found by its type, not by its
// position: the order of operations in the invocation payload is not
// part of the contract, so the first entry is not assumed to be the
// execution operation.
func (s *executionState) executionOperation() *operation {
	var found *operation
	s.rangeOperations(func(op *operation) bool {
		if op.opType == string(OperationTypeExecution) {
			found = op
			return false
		}
		return true
	})
	return found
}

// hashID converts a positional operation ID to its wire form: the first 16
// hex characters of its MD5 digest. MD5 is an identifier encoding here, not
// a security mechanism; 16 hex characters carry 64 bits, so collisions are
// negligible at realistic operation counts per execution.
func hashID(positionalID string) string {
	sum := md5.Sum([]byte(positionalID))
	return hex.EncodeToString(sum[:])[:16]
}

// operationResult returns the serialized result string for a terminal
// operation, or empty if unavailable. Used to populate OperationHookInfo.Result.
func (op *operation) operationResult() string {
	if op == nil {
		return ""
	}
	switch {
	case op.step != nil:
		return op.step.result
	case op.invoke != nil:
		return op.invoke.result
	case op.childCtx != nil:
		return op.childCtx.result
	case op.callback != nil:
		return op.callback.result
	default:
		return ""
	}
}

// checkpointedErrorRecord returns the error that the operation's checkpoint
// holds. ok is false when op is nil or the checkpoint holds none of the four
// error fields: type, message, data, and stack trace. A record with a
// message and no type counts as an error: a callback can fail with only a
// message.
func (op *operation) checkpointedErrorRecord() (rec errorRecord, ok bool) {
	if op == nil {
		return errorRecord{}, false
	}
	var recs [4]errorRecord
	if op.step != nil {
		recs[0] = op.step.record()
	}
	if op.invoke != nil {
		recs[1] = op.invoke.record()
	}
	if op.childCtx != nil {
		recs[2] = op.childCtx.record()
	}
	if op.callback != nil {
		recs[3] = op.callback.record()
	}
	for _, rec := range recs {
		if !rec.empty() {
			return rec, true
		}
	}
	return errorRecord{}, false
}

// operationError returns the checkpointed error of the operation as an
// [*OperationError], or nil when the checkpoint holds none of the four
// error fields. Used to populate OperationHookInfo.Error in a snapshot
// entry.
//
// The OperationError carries the operation's name and the four checkpointed
// error fields. A plugin reads them with [errors.As]. Err is the stand-in
// built from the error type and message. Err is nil when the checkpoint
// holds neither, as in the result of [ErrorFromObject]. The stand-in's type
// is unexported and gains no method here. So the errors that handler code
// receives do not change.
func (op *operation) operationError() error {
	rec, ok := op.checkpointedErrorRecord()
	if !ok {
		return nil
	}
	opErr := &OperationError{
		Name:       op.name,
		ErrorType:  rec.errType,
		Message:    rec.message,
		ErrorData:  rec.data,
		StackTrace: rec.stackTrace,
	}
	if rec.hasCause() {
		opErr.Err = rec.standIn(nil)
	}
	return opErr
}
