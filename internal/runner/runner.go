// Package runner is the Runner's side of the controller's socket: its hello and its health, the
// controller's welcome and settings, the jobs it is handed, and their items, kept in a spool
// until the controller acks them and sent again after a reconnect.
//
// It follows the controller's own Runner (server/src/rte/socket/rte-socket.js in the
// application) message for message, so the controller cannot tell them apart.
package runner

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"math"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ansibleforms/runner/internal/logger"
	"github.com/ansibleforms/runner/internal/settings"
	"github.com/ansibleforms/runner/internal/shutdown"
	"github.com/ansibleforms/runner/internal/socket"
	"github.com/ansibleforms/runner/internal/version"
)

// ─── what the tests replace ───────────────────────────────────────────────────

var (
	// isStopping tells whether the process stops.
	isStopping = shutdown.IsStopping
	// meminfo and loadavg are where the host says its memory and its load.
	meminfo = "/proc/meminfo"
	loadavg = "/proc/loadavg"
	// ansibleCommand is the command that says ansible-core's version.
	ansibleCommand = []string{"ansible-playbook", "--version"}
)

// ─── its state ────────────────────────────────────────────────────────────────

// job is a job the Runner holds: running, or ended with items the controller has not acked yet.
type job struct {
	spool   *socket.Spool
	running bool
}

// Runner is the Runner's state: its socket to the controller, the jobs it holds, and the settings
// the controller sent.
type Runner struct {
	mu       sync.Mutex
	session  *socket.Session
	welcomed bool
	jobs     map[int64]*job
	// fromController are the settings the controller's Runner page sets ; env, the environment's.
	fromController map[string]any
	env            map[string]any
	// ansible is ansible-core's version, read once at the start ; empty when it is not there.
	ansible string
}

// New makes a Runner holding no job: its environment's settings read, ansible-core's version too.
//
// Returns:
//
//	The Runner.
func New() *Runner {
	env, _ := settings.FromEnv()
	return &Runner{jobs: map[int64]*job{}, fromController: map[string]any{}, env: env, ansible: ansibleVersion()}
}

// ansibleVersion reads ansible-core's version as the controller's own Runner does: the version in
// [core x.y.z], else the first line ansible-playbook --version prints.
//
// Returns:
//
//	The version, empty when ansible-playbook does not answer within 10 seconds.
func ansibleVersion() string {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, ansibleCommand[0], ansibleCommand[1:]...).Output()
	if err != nil {
		return ""
	}
	first := strings.TrimSpace(strings.SplitN(string(out), "\n", 2)[0])
	if m := regexp.MustCompile(`\[core\s+([^\]]+)\]`).FindStringSubmatch(first); m != nil {
		return m[1]
	}
	return first
}

// ─── its settings ─────────────────────────────────────────────────────────────

// effective are the settings in force: the controller's, else the environment's, else the
// default. The caller holds the lock.
//
// Returns:
//
//	Each tunable setting by its key.
func (r *Runner) effective() map[string]any {
	out := map[string]any{}
	for _, s := range settings.Tunables {
		switch {
		case r.fromController[s.Key] != nil:
			out[s.Key] = r.fromController[s.Key]
		case r.env[s.Key] != nil:
			out[s.Key] = r.env[s.Key]
		default:
			out[s.Key] = s.Def
		}
	}
	return out
}

// maxJobs is how many jobs it runs at once, 0 for no limit. The caller holds the lock.
//
// Returns:
//
//	The number.
func (r *Runner) maxJobs() int { return r.effective()["maxJobs"].(int) }

// onSettings takes the settings the controller's Runner page sets: the valid ones replace the
// ones it sent before, the changes are said, and the health goes so the page shows them. The
// caller holds the lock.
//
// Args:
//
//	msg: { settings: { maxJobs, cacheMb, files, drainSeconds } }, an empty one the default.
func (r *Runner) onSettings(msg socket.Message) {
	before := r.effective()
	given, _ := msg["settings"].(map[string]any)
	next := map[string]any{}
	for _, s := range settings.Tunables {
		if v, ok := s.Parse(given[s.Key]); ok {
			next[s.Key] = v
		}
	}
	r.fromController = next
	now := r.effective()
	var changed []string
	for _, s := range settings.Tunables {
		if before[s.Key] != now[s.Key] {
			changed = append(changed, s.Key+" "+toText(now[s.Key]))
		}
	}
	if len(changed) > 0 {
		logger.Notice("Runner '%s': settings from its runner: %s", settings.Name(), strings.Join(changed, ", "))
	}
	r.sendHealth()
}

// toText says a setting's value.
//
// Args:
//
//	v: a string or an int.
//
// Returns:
//
//	The text.
func toText(v any) string {
	if n, ok := v.(int); ok {
		return strconv.Itoa(n)
	}
	return v.(string)
}

// ─── its capacity ─────────────────────────────────────────────────────────────

// memory reads the host's memory in MB: its total, and what is available (MemAvailable, else
// MemFree).
//
// Returns:
//
//	The total and the free memory, 0 each when they cannot be read.
func memory() (int, int) {
	f, err := os.Open(meminfo)
	if err != nil {
		return 0, 0
	}
	defer f.Close()
	values := map[string]int{}
	scan := bufio.NewScanner(f)
	for scan.Scan() {
		fields := strings.Fields(scan.Text())
		if len(fields) >= 2 {
			kb, _ := strconv.Atoi(fields[1])
			values[strings.TrimSuffix(fields[0], ":")] = kb
		}
	}
	free, ok := values["MemAvailable"]
	if !ok {
		free = values["MemFree"]
	}
	return int(math.Round(float64(values["MemTotal"]) / 1024)), int(math.Round(float64(free) / 1024))
}

// load reads the host's load over the last minute, to two decimals.
//
// Returns:
//
//	The load, 0 when it cannot be read.
func load() float64 {
	text, err := os.ReadFile(loadavg)
	if err != nil {
		return 0
	}
	fields := strings.Fields(string(text))
	if len(fields) == 0 {
		return 0
	}
	v, _ := strconv.ParseFloat(fields[0], 64)
	return math.Round(v*100) / 100
}

// capacity says what it can take, as its hello and its health say it: the controller sends no job
// to a full Runner. The caller holds the lock.
//
// Returns:
//
//	{ maxJobs, running, free (nil without a limit), cpus, memoryMb, freeMemoryMb, load }.
func (r *Runner) capacity() map[string]any {
	running := len(r.running())
	max := r.maxJobs()
	var free any
	if max > 0 {
		free = maxInt(0, max-running)
	}
	total, avail := memory()
	return map[string]any{"maxJobs": max, "running": running, "free": free, "cpus": runtime.NumCPU(), "memoryMb": total, "freeMemoryMb": avail, "load": load()}
}

// maxInt is the larger of two numbers.
//
// Args:
//
//	a, b: the numbers.
//
// Returns:
//
//	The larger one.
func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// running lists the jobs it runs, in order. The caller holds the lock.
//
// Returns:
//
//	Their ids.
func (r *Runner) running() []int64 {
	ids := []int64{}
	for id, j := range r.jobs {
		if j.running {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(a, b int) bool { return ids[a] < ids[b] })
	return ids
}

// spooled lists every job it holds items for, in order. The caller holds the lock.
//
// Returns:
//
//	Their ids.
func (r *Runner) spooled() []int64 {
	ids := []int64{}
	for id := range r.jobs {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(a, b int) bool { return ids[a] < ids[b] })
	return ids
}

// ─── items to the controller ──────────────────────────────────────────────────

// pump sends a job's items not sent yet, within the window of items not acked. The caller holds
// the lock.
//
// Args:
//
//	jobID: the job.
func (r *Runner) pump(jobID int64) {
	j := r.jobs[jobID]
	if j == nil || r.session == nil || !r.welcomed {
		return
	}
	sp := j.spool
	for sp.Next <= sp.Seq && sp.Next-sp.Acked <= socket.Window {
		item := sp.Get(sp.Next)
		sp.Next++
		if item != nil && !r.session.Send(socket.Message{"t": "item", "jobId": jobID, "item": item}) {
			sp.Rewind()
			return
		}
	}
}

// onAck takes the controller's word that it stored a job's items up to a number: a job ended
// and stored whole is let go, its spool removed ; else the next items go.
//
// Args:
//
//	msg: { jobId, seq }.
func (r *Runner) onAck(msg socket.Message) {
	id, seq := asInt(msg["jobId"]), asInt(msg["seq"])
	j := r.jobs[id]
	if j == nil {
		return
	}
	if j.spool.Ack(seq) && !j.running {
		j.spool.Remove()
		delete(r.jobs, id)
		return
	}
	r.pump(id)
}

// asInt reads a JSON number as a whole number.
//
// Args:
//
//	v: the value.
//
// Returns:
//
//	The number, 0 when it is none.
func asInt(v any) int64 {
	if f, ok := v.(float64); ok && f == math.Trunc(f) {
		return int64(f)
	}
	return 0
}

// ─── the socket ───────────────────────────────────────────────────────────────

// fingerprint is a token's fingerprint, as the controller shows it to the admin who approves the
// Runner: the first 8 hexadecimal digits of its SHA-256, as abcd-ef12.
//
// Args:
//
//	token: the token.
//
// Returns:
//
//	The fingerprint.
func fingerprint(token string) string {
	sum := sha256.Sum256([]byte(token))
	h := hex.EncodeToString(sum[:4])
	return h[:4] + "-" + h[4:]
}

// orNil is a text, or nil when it is empty (null in JSON).
//
// Args:
//
//	s: the text.
//
// Returns:
//
//	The text or nil.
func orNil(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// Attach takes a socket to the controller: a newer one replaces an older one, and it says hello.
//
// Args:
//
//	s: the socket.
func (r *Runner) Attach(s *socket.Session) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.session != nil && r.session != s {
		r.session.Close(socket.CloseReplaced, "a newer socket took over")
	}
	r.session = s
	r.welcomed = false
	now := r.effective()
	s.Send(socket.Message{
		"t":        "hello",
		"id":       settings.NodeID(),
		"name":     settings.Name(),
		"version":  version.App,
		"contract": socket.SocketContract,
		"mode":     settings.Mode(),
		"ansible":  orNil(r.ansible),
		"files":    now["files"],
		"url":      orNil(settings.URL()),
		"capacity": r.capacity(),
		"running":  r.running(),
		"spooled":  r.spooled(),
		"settings": now,
		"env":      r.env,
	})
}

// Handle takes a message of the controller.
//
// Args:
//
//	s: the socket it came on.
//	msg: the message.
func (r *Runner) Handle(s *socket.Session, msg socket.Message) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch msg.Type() {
	case "welcome":
		r.onWelcome(msg)
	case "settings":
		r.onSettings(msg)
	case "run":
		r.onRun(s, msg)
	case "ack":
		r.onAck(msg)
	}
}

// onWelcome takes the controller's welcome: its node said, a wait for an admin's approval said
// with its token's fingerprint, and every job's items not acked yet sent again. The caller holds
// the lock.
//
// Args:
//
//	msg: { node, contract, version, pending }.
func (r *Runner) onWelcome(msg socket.Message) {
	r.welcomed = true
	node, _ := msg["node"].(string)
	if node == "" {
		node = "?"
	}
	logger.Notice("Runner '%s': connected to the controller (node %s)", settings.Name(), node)
	if pending, _ := msg["pending"].(bool); pending {
		logger.Warning("Runner '%s': waiting for an admin to approve it in Connections > Runners (token %s)", settings.Name(), fingerprint(settings.Token()))
	}
	for _, id := range r.spooled() {
		r.jobs[id].spool.Rewind()
		r.pump(id)
	}
}

// onRun takes a job the controller hands over, checked as the controller's own Runner checks it:
// its id, its contract, a job it runs already (claimed again), a Runner that stops or is full.
// It runs no playbook yet: it refuses the job and says so. The caller holds the lock.
//
// Args:
//
//	s: the socket it came on.
//	msg: { jobId, contract, sealed, job, paths, files }.
func (r *Runner) onRun(s *socket.Session, msg socket.Message) {
	id := asInt(msg["jobId"])
	refuse := func(why string, busy bool) {
		s.Send(socket.Message{"t": "refused", "jobId": id, "error": why, "busy": busy})
	}
	switch {
	case id <= 0:
		refuse("jobId is required", false)
	case asInt(msg["contract"]) != socket.SocketContract:
		refuse("this runner speaks contract "+strconv.Itoa(socket.SocketContract)+", the controller sent contract "+toNumberText(msg["contract"]), false)
	case r.jobs[id] != nil && r.jobs[id].running:
		s.Send(socket.Message{"t": "claimed", "jobId": id})
	case isStopping():
		refuse("this runner is stopping", true)
	case r.maxJobs() > 0 && len(r.running()) >= r.maxJobs():
		refuse("this runner runs "+strconv.Itoa(len(r.running()))+" jobs already (RTE_MAX_JOBS)", true)
	default:
		refuse("this runner does not run playbooks yet", false)
	}
}

// toNumberText says a JSON value that should be a number.
//
// Args:
//
//	v: the value.
//
// Returns:
//
//	Its text, "none" when it is not there.
func toNumberText(v any) string {
	if v == nil {
		return "none"
	}
	if f, ok := v.(float64); ok {
		return strconv.FormatFloat(f, 'f', -1, 64)
	}
	return "?"
}

// Detach lets go of a socket that is gone.
//
// Args:
//
//	s: the socket.
func (r *Runner) Detach(s *socket.Session) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.session == s {
		r.session = nil
		r.welcomed = false
	}
}

// SendHealth sends its health: what it runs, its free slots and its settings.
func (r *Runner) SendHealth() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sendHealth()
}

// sendHealth sends the health, while welcomed. The caller holds the lock.
func (r *Runner) sendHealth() {
	if r.welcomed && r.session != nil {
		r.session.Send(socket.Message{"t": "health", "capacity": r.capacity(), "running": r.running(), "stopping": isStopping(), "settings": r.effective(), "env": r.env})
	}
}

// IsWelcomed tells whether the controller welcomed it (its /ready in outbound mode).
//
// Returns:
//
//	True while welcomed.
func (r *Runner) IsWelcomed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.welcomed
}

// ResumeSpools takes the jobs an earlier start left: their spools kept to be sent again, those
// not ended said abandoned (the Runner restarted while the playbook ran).
//
// Errors:
//
//	When the spool folder cannot be read.
func (r *Runner) ResumeSpools() error {
	dir := settings.SpoolDir()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range entries {
		id := socket.SpoolJobID(e.Name())
		if id == 0 {
			continue
		}
		sp := socket.OpenSpool(dir, id)
		r.jobs[id] = &job{spool: sp}
		if !sp.Ended {
			sp.Append(socket.Item{"kind": "abandon", "message": "the runner restarted while the playbook ran"})
		}
	}
	return nil
}
