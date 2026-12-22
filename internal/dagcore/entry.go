package dagcore

// DagEntry is the internal DAG entry point. The durable package installs it
// during initialization because the implementation needs unexported durable
// state. The internal dag package is the only caller.
//
// ctx is a durable.Context. opts holds durable.DagOption values. The result
// is a *durable.DagResult.
type DagEntryFunc func(ctx any, name string, register func(*Builder) error, opts []any) (any, error)

// DagEntry runs the DAG implementation registered by the durable package.
// It is nil only before the durable package initializes.
var DagEntry DagEntryFunc
