// Package agent is the Runner's binary inside a job's container (ansibleforms-rte-runner job):
// it reads the job from its stdin (internal/jobstream), runs its playbook there as the Runner
// would run it (internal/ansible), and writes its items, their secrets masked, as numbered lines
// on its stdout, which the Runner reads as the container's logs. A SIGTERM (the container
// stopped: the job aborted) stops the playbook's process group, the job then ended as aborted.
// Its pauses and resumes come after the job on its stdin (Kubernetes), or through its control
// pipe, which the control command writes (Docker and Podman run it in the container): a pause
// makes the playbook's pause file, which holds it before its next task, a resume removes it. Its
// checkpoints go out sealed with the job's own key, as the controller's own Runner seals them.
package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/ansibleforms/runner/internal/ansible"
	"github.com/ansibleforms/runner/internal/jobstream"
	"github.com/ansibleforms/runner/internal/logger"
	"github.com/ansibleforms/runner/internal/mask"
	"github.com/ansibleforms/runner/internal/output"
	"github.com/ansibleforms/runner/internal/plugins"
	"github.com/ansibleforms/runner/internal/socket"
)

// What the tests replace: how the playbook runs, where the job's folder is made, and how its
// process group is signalled.
var (
	runPlaybook  = ansible.Run
	tempDir      = os.TempDir
	kill         = syscall.Kill
	pluginsWrite = plugins.Write
	cacheWrite   = plugins.WriteCache
	// controlWait is how long the control command waits for the job to read its control pipe.
	controlWait = 30 * time.Second
)

// controlPipe is the job's control pipe: a named pipe the job reads its pauses and resumes from,
// one JSON line each, at a path the control command knows.
//
// Returns:
//
//	The path.
func controlPipe() string { return filepath.Join(tempDir(), "ansibleforms-control") }

// openControls makes the job's control pipe and reads it in the background: each pause or resume
// handed to the job. Opened for reading and writing, it never ends when a writer goes.
//
// Args:
//
//	l: the job's IO.
//
// Returns:
//
//	What closes it ; nothing when it cannot be made (a pause then reaches the job on its stdin
//	only).
func openControls(l *lines) func() {
	pipe := controlPipe()
	if err := syscall.Mkfifo(pipe, 0o600); err != nil && !errors.Is(err, os.ErrExist) {
		logger.Warning("The job's control pipe cannot be made: %v", err)
		return func() {}
	}
	f, err := os.OpenFile(pipe, os.O_RDWR, 0)
	if err != nil {
		logger.Warning("The job's control pipe cannot be read: %v", err)
		return func() {}
	}
	go jobstream.ReadControls(f, func(c jobstream.Control) { l.setPaused(c.Paused, c.By) })
	return func() {
		_ = f.Close()
		_ = os.Remove(pipe)
	}
}

// Control is the control command (ansibleforms-rte-runner control <line>), which the Runner runs
// in a job's container: it writes a pause or a resume on the job's control pipe, made when the job
// did not make it yet, waiting up to controlWait for the job to read it.
//
// Args:
//
//	args: the control's line (jobstream.ControlLine), without its end.
//	out: where it says why it failed.
//
// Returns:
//
//	The exit code: 0 once written, 1 when it could not be.
func Control(args []string, out io.Writer) int {
	if len(args) != 1 {
		fmt.Fprintln(out, "the control command takes one control line")
		return 1
	}
	pipe := controlPipe()
	if err := syscall.Mkfifo(pipe, 0o600); err != nil && !errors.Is(err, os.ErrExist) {
		fmt.Fprintf(out, "the job's control pipe cannot be made: %v\n", err)
		return 1
	}
	// without a reader a write-only open fails at once (ENXIO): tried again until the job reads it
	deadline := time.Now().Add(controlWait)
	for {
		f, err := os.OpenFile(pipe, os.O_WRONLY|syscall.O_NONBLOCK, 0)
		if err == nil {
			// a line shorter than a pipe's atomic write: written whole or not at all
			_, err = f.Write([]byte(args[0] + "\n"))
			f.Close()
		}
		if err == nil {
			return 0
		}
		if time.Now().After(deadline) {
			fmt.Fprintf(out, "the job does not read its control pipe: %v\n", err)
			return 1
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// lines is a job's IO: each item a numbered line, its secrets masked ; an abort its flag ; a
// pause its file.
type lines struct {
	w     *jobstream.Writer
	mask  *mask.Job
	mu    sync.Mutex
	pid   int
	abort bool
	// id is the job, key its own key that seals its checkpoints (none: it records none)
	id  int64
	key []byte
	// paused tells a pause is wanted, by who asked it ; pauseFile is the playbook's pause file
	// while it runs
	paused    bool
	by        string
	pauseFile string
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

// PauseFile follows the playbook's pause file: a pause wanted before it started made at once ;
// none once it ended, its pause forgotten.
func (l *lines) PauseFile(file string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pauseFile = file
	if file == "" {
		l.paused = false
		return
	}
	if l.paused {
		writeWho(file, l.by)
	}
}

// Paused says the playbook holds before its next task.
func (l *lines) Paused(after, next string) {
	l.w.Write(map[string]any{"kind": "paused", "after": l.mask.Text(after), "next": l.mask.Text(next)})
}

// Resumed says the playbook goes on.
func (l *lines) Resumed() {
	l.w.Write(map[string]any{"kind": "resumed"})
}

// Checkpoints sends a batch of checkpoints, sealed with the job's key: the controller opens them,
// nothing of them is read on the way.
func (l *lines) Checkpoints(batch []map[string]any) {
	sealed, err := socket.SealWithKey(batch, l.key, l.id)
	if err != nil {
		logger.Error("[Job %d] Its checkpoints cannot be sealed: %v", l.id, err)
		return
	}
	l.w.Write(map[string]any{"kind": "checkpoints", "sealed": sealed})
}

// setPaused holds the playbook before its next task, or lets it go on, as the controller's own
// Runner does: its pause file made (who asked it in it) or removed (who resumed it written beside
// it, for the line the plugin prints) ; kept until the playbook starts when it has not yet.
//
// Args:
//
//	paused: true to hold it, false to let it go on.
//	by: who asked the pause, or resumes it.
func (l *lines) setPaused(paused bool, by string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	was := l.paused
	if paused {
		if by != "" {
			l.by = by
		}
		l.paused = true
		if l.pauseFile != "" && !was {
			logger.Notice("[Job %d] Pauses before its next task", l.id)
			writeWho(l.pauseFile, l.by)
		}
		return
	}
	l.paused = false
	if l.pauseFile != "" && was {
		logger.Notice("[Job %d] Goes on", l.id)
		writeWho(l.pauseFile+".resumed", by)
		if err := os.Remove(l.pauseFile); err != nil {
			logger.Error("[Job %d] The resume could not be set: %v", l.id, err)
		}
	}
}

// writeWho writes a pause file, or the file of who resumed: who, as JSON, readable by its owner
// only.
//
// Args:
//
//	file: the file.
//	by: who ; none for null.
func writeWho(file, by string) {
	var who any
	if by != "" {
		who = by
	}
	data, _ := json.Marshal(map[string]any{"by": who})
	if err := os.WriteFile(file, data, 0o600); err != nil {
		logger.Error("The pause could not be set: %v", err)
	}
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
	// its pauses and resumes, as they come, from its start (Docker and Podman)
	defer openControls(io)()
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
	br := jobstream.NewReader(stdin)
	h, err := jobstream.ReadJobFrom(br, work)
	if err != nil {
		return fail(h.LastOrder+1, err)
	}
	io.id, io.key = h.ID, h.Key
	var resume *ansible.Resume
	if len(h.Resume) > 0 {
		resume = &ansible.Resume{}
		if err := json.Unmarshal(h.Resume, resume); err != nil {
			return fail(h.LastOrder+1, fmt.Errorf("the job's checkpoints cannot be read: %v", err))
		}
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
	// and the fact cache of a playbook that records checkpoints
	if len(h.Key) > 0 {
		cacheDir := filepath.Join(work, ".cache_plugins")
		if err := cacheWrite(cacheDir); err != nil {
			return fail(h.LastOrder+1, err)
		}
		ansible.CachePluginsDir = cacheDir
	}

	// step 3 : an abort while it runs ; a pause or a resume, as they come after the job on its stdin
	// (Kubernetes)
	go jobstream.ReadControls(br, func(c jobstream.Control) { io.setPaused(c.Paused, c.By) })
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
		Checkpoints: len(h.Key) > 0, Resume: resume,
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
