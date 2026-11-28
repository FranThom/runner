// Package agent is the Runner's binary inside a job's container (ansibleforms-rte-runner job):
// it reads the job from its stdin (internal/jobstream), runs its playbook there as the Runner
// would run it (internal/ansible), and writes its items, their secrets masked, as numbered lines
// on its stdout, which the Runner reads as the container's logs. A SIGTERM (the container
// stopped: the job aborted) stops the playbook's process group, the job then ended as aborted.
package agent

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"

	"github.com/ansibleforms/runner/internal/ansible"
	"github.com/ansibleforms/runner/internal/jobstream"
	"github.com/ansibleforms/runner/internal/logger"
	"github.com/ansibleforms/runner/internal/mask"
	"github.com/ansibleforms/runner/internal/output"
	"github.com/ansibleforms/runner/internal/plugins"
)

// What the tests replace: how the playbook runs, where the job's folder is made, and how its
// process group is signalled.
var (
	runPlaybook  = ansible.Run
	tempDir      = os.TempDir
	kill         = syscall.Kill
	pluginsWrite = plugins.Write
)

// lines is a job's IO: each item a numbered line, its secrets masked ; an abort its flag.
type lines struct {
	w     *jobstream.Writer
	mask  *mask.Job
	mu    sync.Mutex
	pid   int
	abort bool
}

// Output sends an output record.
func (l *lines) Output(r output.Record) {
	l.w.Write(map[string]any{"kind": "output", "record": map[string]any{"output": l.mask.Text(r.Output), "output_type": r.Stream, "order": r.Order}})
}

// Events sends a batch of events.
func (l *lines) Events(batch []map[string]any) {
	masked := make([]any, len(batch))
	for i, e := range batch {
		masked[i] = l.mask.Deep(e)
	}
	l.w.Write(map[string]any{"kind": "events", "events": masked})
}

// Log sends the job's log file.
func (l *lines) Log(content string) {
	l.w.Write(map[string]any{"kind": "log", "content": l.mask.Text(content)})
}

// Started says the playbook started ; an abort that came before stops it at once.
func (l *lines) Started(pid int) {
	l.mu.Lock()
	l.pid = pid
	abort := l.abort
	l.mu.Unlock()
	l.w.Write(map[string]any{"kind": "started", "pid": pid})
	if abort {
		_ = kill(-pid, syscall.SIGTERM)
	}
}

// Exited says the playbook ended.
func (l *lines) Exited() {
	l.mu.Lock()
	l.pid = 0
	l.mu.Unlock()
	l.w.Write(map[string]any{"kind": "exited"})
}

// End ends the job.
func (l *lines) End(order int64, stream, status, message string, artifacts map[string]any) {
	l.w.Write(map[string]any{"kind": "end", "order": order, "stream": stream, "status": status, "message": l.mask.Text(message), "artifacts": artifacts})
}

// AbortRequested tells whether the job was aborted.
func (l *lines) AbortRequested() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.abort
}

// ResetAbort clears the abort.
func (l *lines) ResetAbort() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.abort = false
}

// stop aborts the job: its flag set, its playbook's process group signalled when it runs.
func (l *lines) stop() {
	l.mu.Lock()
	l.abort = true
	pid := l.pid
	l.mu.Unlock()
	if pid > 0 {
		_ = kill(-pid, syscall.SIGTERM)
	}
}

// Run runs the job its stdin carries, its items on its stdout.
//
// Args:
//
//	stdin: the job (jobstream).
//	stdout: where its lines go.
//	signals: the signals that abort it (SIGTERM, SIGINT) ; the tests send their own.
//
// Returns:
//
//	The exit code: 0 once the job ended (whatever its status), 1 when it could not be read.
func Run(stdin io.Reader, stdout io.Writer, signals <-chan os.Signal) int {
	w := jobstream.NewWriter(stdout)
	io := &lines{w: w, mask: &mask.Job{}}
	fail := func(order int64, err error) int {
		io.End(order, "stderr", "failed", "[ERROR]: "+err.Error(), map[string]any{})
		return 1
	}

	// step 1 : the job and its folders, in a private folder ; its secrets
	work, err := os.MkdirTemp(tempDir(), "af_job_")
	if err != nil {
		return fail(1, err)
	}
	defer os.RemoveAll(work)
	h, err := jobstream.ReadJob(stdin, work)
	if err != nil {
		return fail(h.LastOrder+1, err)
	}
	var sec ansible.Secrets
	if len(h.Secrets) > 0 {
		if err := json.Unmarshal(h.Secrets, &sec); err != nil {
			return fail(h.LastOrder+1, fmt.Errorf("the job's secrets cannot be read: %v", err))
		}
	}

	// step 2 : the callback plugins every run loads
	pluginsDir := filepath.Join(work, ".callback_plugins")
	if err := pluginsWrite(pluginsDir); err != nil {
		return fail(h.LastOrder+1, err)
	}
	ansible.PluginsDir = pluginsDir

	// step 3 : an abort while it runs
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-signals:
			io.stop()
		case <-done:
		}
	}()

	// step 4 : the playbook, in the job's folders
	var roots []ansible.Root
	for _, inv := range h.Inventories {
		roots = append(roots, ansible.Root{Repository: inv.Repository, Dir: filepath.Join(work, inv.Folder)})
	}
	job := ansible.Job{ID: h.ID, Extravars: h.Extravars, LastOrder: h.LastOrder, Mask: io.mask, InventoryRoots: roots,
		PlaybookDir: func(sub string) (string, error) {
			if h.Playbook == "" {
				return "", fmt.Errorf("the job came without its playbooks")
			}
			return filepath.Join(work, h.Playbook, sub), nil
		}}
	if job.Extravars == nil {
		job.Extravars = map[string]any{}
	}
	runPlaybook(job, sec, io)
	return 0
}

// Main is the job command: Run on the process's stdin and stdout, SIGTERM and SIGINT aborting.
// Its log goes to stderr, its stdout kept for the job's lines ; nowhere with AF_JOB_LOGS=off (an
// engine whose logs mix stdout and stderr: Kubernetes).
//
// Returns:
//
//	Run's exit code.
func Main() int {
	if os.Getenv("AF_JOB_LOGS") == "off" {
		logger.Redirect(io.Discard)
	} else {
		logger.Redirect(os.Stderr)
	}
	defer logger.Redirect(nil)
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(signals)
	return Run(os.Stdin, os.Stdout, signals)
}
