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
	// Image is the image it runs: the one its job names, else RTE_IMAGE.
	Image string
	// Auth is the login of the registry its image is pulled from ; nil for none. Docker and Podman
	// pull with it ; on Kubernetes the pods' image pull secrets (RTE_IMAGE_PULL_SECRETS) do.
	Auth *Auth
}

// Auth is a registry's login, never kept: used for one pull.
type Auth struct {
	// ServerAddress is the registry (registry.example.com).
	ServerAddress string `json:"serveraddress"`
	// Username is the user.
	Username string `json:"username"`
	// Password is its password or token.
	Password string `json:"password"`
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
	// Start starts a job's container, the job written on its stdin, and the Runner's binary its
	// entrypoint (ansibleforms-rte-runner job). ctx ending stops a start that waits, its
	// container removed ; it is cancelled once Start returned, so nothing may keep it.
	Start(ctx context.Context, spec Spec, stdin io.Reader) (string, error)
	// Send hands a running container's job a control line (jobstream.ControlLine: a pause, a
	// resume): on its stdin after the job (Kubernetes), or by an exec of the Runner's control
	// command (Docker, Podman). A Runner that restarted sends to a container an earlier start made.
	Send(ctx context.Context, id string, data []byte) error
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
