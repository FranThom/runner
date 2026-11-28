// Package engine is what starts a job's container: Docker or Podman through their socket,
// Kubernetes through its API. Each one fills the same small interface, the rest of the Runner
// knows nothing more of it.
package engine

import (
	"context"
	"io"
)

// Spec is a job's container: its job, and its image.
type Spec struct {
	// JobID is its job: it labels the container, so a Runner that restarts finds it.
	JobID int64
	// Image is the RTE image it runs (RTE_IMAGE).
	Image string
}

// State is how a container is.
type State struct {
	// Running tells it runs.
	Running bool
	// ExitCode is its exit code, once it ended.
	ExitCode int
}

// Found is a job's container an engine holds.
type Found struct {
	// ID is the container.
	ID string
	// JobID is its job.
	JobID int64
}

// Engine starts and follows the jobs' containers.
type Engine interface {
	// Start starts a job's container, the job written on its stdin (closed after it), and the
	// Runner's binary its entrypoint (ansibleforms-rte-runner job).
	Start(ctx context.Context, spec Spec, stdin io.Reader) (string, error)
	// Logs reads its stdout from its start, followed to its end.
	Logs(ctx context.Context, id string) (io.ReadCloser, error)
	// State says how it is.
	State(ctx context.Context, id string) (State, error)
	// Stop stops it: a SIGTERM, which aborts its job.
	Stop(ctx context.Context, id string) error
	// Remove removes it.
	Remove(ctx context.Context, id string) error
	// List finds the Runner's jobs' containers, running or ended: a Runner that restarts follows
	// them again.
	List(ctx context.Context) ([]Found, error)
}
