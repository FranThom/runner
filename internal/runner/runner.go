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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ansibleforms/runner/internal/ansible"
	"github.com/ansibleforms/runner/internal/engine"
	"github.com/ansibleforms/runner/internal/files"
	"github.com/ansibleforms/runner/internal/jobstream"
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
	// retryLogs is how long the Runner waits before it reads a container's logs again, once
	// their stream dropped.
	retryLogs = time.Second
)

// A cancel that comes before its job is kept a minute, a thousand at most.
const (
	earlyCancelFor = time.Minute
	earlyCancelMax = 1000
)

// ─── its state ────────────────────────────────────────────────────────────────

// job is a job the Runner holds: running, or ended with items the controller has not acked yet.
type job struct {
	spool   *socket.Spool
	running bool
	// abort tells it was cancelled ; container is its container once started ; stopStart ends
	// its container's start while it runs.
	abort     bool
	container string
	stopStart context.CancelFunc
	// paused tells its pause is wanted: its playbook held before its next task ; by is who asked
	// the pause or, once it is let go on, who resumed it. ctl orders what goes to its container.
	paused bool
	by     string
	ctl    sync.Mutex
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
	// cancels are the cancels of jobs not handed over yet, until when they hold.
	cancels map[int64]time.Time
	// cache keeps the files the controller sends for the jobs.
	cache *files.Cache
	// engine starts the jobs' containers.
	engine engine.Engine
}

// SetEngine gives the Runner the engine of its jobs' containers.
//
// Args:
//
//	e: the engine.
func (r *Runner) SetEngine(e engine.Engine) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.engine = e
}

// SetCache gives the Runner the cache of its jobs' files.
//
// Args:
//
//	c: the cache.
func (r *Runner) SetCache(c *files.Cache) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cache = c
}

// CacheBytes is the size the cache of the jobs' files may take, as the settings say it now.
//
// Returns:
//
//	The bytes.
func (r *Runner) CacheBytes() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return int64(r.effective()["cacheMb"].(int)) * 1048576
}

// New makes a Runner holding no job: its environment's settings read, ansible-core's version too.
//
// Returns:
//
//	The Runner.
func New() *Runner {
	env, _ := settings.FromEnv()
	return &Runner{jobs: map[int64]*job{}, fromController: map[string]any{}, env: env, ansible: ansibleVersion(), cancels: map[int64]time.Time{}}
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
	if r.cache != nil {
		r.cache.SetMaxBytes(int64(now["cacheMb"].(int)) * 1048576)
	}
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
		// the jobs it holds paused: the controller resumes the ones it no longer wants paused
		"paused":   r.pausedJobs(),
		"settings": now,
		"env":      r.env,
		// a job may name the image it runs in, and the one it runs in when it names none
		"capabilities": []string{JobImageCapability},
		"image":        settings.Image(),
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
	case "cancel":
		r.onCancel(msg)
	case "pause":
		r.onPause(msg)
	case "file":
		if r.cache != nil {
			r.cache.Deliver(msg)
		}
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
// its id, its contract, a job it runs already (claimed again), a Runner that stops or is full,
// secrets that do not open ; then claims it and runs it. The caller holds the lock.
//
// Args:
//
//	s: the socket it came on.
//	msg: { jobId, contract, sealed, job, paths, files, image, resume }.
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
		var sec json.RawMessage
		if err := socket.OpenJobSecrets(msg["sealed"], settings.Token(), id, &sec); err != nil {
			refuse(err.Error(), false)
			return
		}
		// a playbook that starts again from its checkpoints: what it restores, sealed as its secrets
		var resume json.RawMessage
		if msg["resume"] != nil {
			if err := socket.OpenJobSecrets(msg["resume"], settings.Token(), id, &resume); err != nil {
				refuse(err.Error(), false)
				return
			}
		}
		if image, _ := msg["image"].(string); image != "" && !settings.ImageAllowed(image) {
			refuse("the image "+image+" is not one this runner runs its jobs in (RTE_IMAGES_ALLOWED)", false)
			return
		}
		r.start(s, id, msg, sec, resume)
	}
}

// start takes a job: its entry (its spool kept when it has one), a cancel that came first, its
// claim, and its run in a container of its own in the background. The caller holds the lock.
//
// Args:
//
//	s: the socket it came on.
//	id: the job.
//	msg: the run message.
//	sec: its secrets.
//	resume: what it restores when it starts again from its checkpoints ; none for a first run.
func (r *Runner) start(s *socket.Session, id int64, msg socket.Message, sec json.RawMessage, resume json.RawMessage) {
	j := r.jobs[id]
	if j == nil {
		j = &job{spool: socket.OpenSpool(settings.SpoolDir(), id)}
		r.jobs[id] = j
	}
	j.running, j.abort, j.container, j.paused, j.by = true, false, "", false, ""
	if until, ok := r.cancels[id]; ok {
		delete(r.cancels, id)
		if time.Now().Before(until) {
			j.abort = true
			logger.Notice("Runner: job %d was cancelled before it arrived: stopping it at once", id)
		}
	}
	s.Send(socket.Message{"t": "claimed", "jobId": id})
	logger.Notice("Runner: running job %d", id)
	spec, _ := msg["job"].(map[string]any)
	paths, _ := msg["paths"].(map[string]any)
	given, _ := msg["files"].(map[string]any)
	// the image it runs in : the one it names, else RTE_IMAGE ; the login of its registry taken out
	// of the secrets the job gets, used for the pull only
	sec, auth := registryLogin(sec)
	image, _ := msg["image"].(string)
	if image == "" {
		image = settings.Image()
	}
	if auth != nil && auth.ServerAddress == "" {
		auth.ServerAddress = registryOf(image)
	}
	// its own key, which seals its checkpoints in its container (never the Runner's token)
	key, _ := socket.JobKey(settings.Token(), id)
	h := jobstream.Header{ID: id, Extravars: extravarsOf(spec["extravars"]), LastOrder: asInt(spec["lastOrder"]), Secrets: sec, Key: key, Resume: resume}
	transfer := r.effective()["files"] == "transfer" && (given["playbooks"] != nil || len(asList(given["inventories"])) > 0)
	cache, eng := r.cache, r.engine
	box := engine.Spec{JobID: id, Image: image, Auth: auth}
	go func() {
		r.run(j, h, paths, given, transfer, cache, eng, box)
		r.finish(j, id)
	}()
}

// JobImageCapability is what the hello says so the controller may send a job the image it runs in.
const JobImageCapability = "jobImage"

// registryLogin takes the login of the registry of a job's image out of its secrets: it is the
// runner's, for the pull, never the job's.
//
// Args:
//
//	sec: the job's secrets, as the controller sealed them.
//
// Returns:
//
//	The secrets without it, and the login (nil for none).
func registryLogin(sec json.RawMessage) (json.RawMessage, *engine.Auth) {
	var all map[string]json.RawMessage
	if json.Unmarshal(sec, &all) != nil || all["registry"] == nil {
		return sec, nil
	}
	var login struct {
		URL      string `json:"url"`
		User     string `json:"user"`
		Password string `json:"password"`
	}
	_ = json.Unmarshal(all["registry"], &login)
	delete(all, "registry")
	rest, _ := json.Marshal(all)
	if login.User == "" && login.Password == "" {
		return rest, nil
	}
	host := strings.TrimSuffix(strings.TrimPrefix(strings.TrimPrefix(login.URL, "https://"), "http://"), "/")
	return rest, &engine.Auth{ServerAddress: host, Username: login.User, Password: login.Password}
}

// registryOf is the registry an image is pulled from: its first part when it names a host (a dot,
// a port or localhost), else Docker Hub.
//
// Args:
//
//	image: the image.
//
// Returns:
//
//	The registry.
func registryOf(image string) string {
	if first, _, found := strings.Cut(image, "/"); found && (strings.ContainsAny(first, ".:") || first == "localhost") {
		return first
	}
	return "docker.io"
}

// finish marks a job's run ended: let go once its items are all acked.
//
// Args:
//
//	j: the job.
//	id: its id.
func (r *Runner) finish(j *job, id int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	j.running = false
	if j.paused {
		// its pause goes with it
		j.paused = false
		r.savePauses()
	}
	if j.spool.Done() {
		j.spool.Remove()
		delete(r.jobs, id)
	}
}

// emit adds an item to a job's spool and sends it.
//
// Args:
//
//	j: the job.
//	id: its id.
//	item: { kind, ... }.
func (r *Runner) emit(j *job, id int64, item socket.Item) {
	r.mu.Lock()
	defer r.mu.Unlock()
	j.spool.Append(item)
	r.pump(id)
}

// run runs a job in a container: its folders gathered (fetched from the controller, or the local
// ones), the job streamed in, its lines read as the container's logs and relayed as its items,
// read again after a drop ; the container removed once it ended. A job that cannot run ends with
// its error.
//
// Args:
//
//	j: the job.
//	h: its header, its folders filled here.
//	paths: the run message's paths.
//	given: the run message's files.
//	transfer: tells its files are fetched from the controller.
//	cache: the cache of the jobs' files.
//	eng: the engine.
//	box: its container: its image, the login of its registry.
func (r *Runner) run(j *job, h jobstream.Header, paths, given map[string]any, transfer bool, cache *files.Cache, eng engine.Engine, box engine.Spec) {
	fail := func(message string) {
		r.emit(j, h.ID, socket.Item{"kind": "end", "order": h.LastOrder + 1, "stream": "stderr", "status": "failed", "message": message, "artifacts": map[string]any{}})
	}
	aborted := func() {
		r.emit(j, h.ID, socket.Item{"kind": "end", "order": h.LastOrder + 1, "stream": "stderr", "status": "aborted",
			"message": "Playbook was aborted by the operator", "artifacts": map[string]any{}})
	}
	if eng == nil {
		fail("[ERROR]: this runner has no container engine to run the job in: set RTE_ENGINE")
		return
	}

	// step 1 : its folders, by their name in the stream
	folders := map[string]string{}
	if transfer {
		folder, playbooks, inventories, err := r.fetchFiles(cache, h.ID, given)
		defer cache.Release(folder)
		if err != nil {
			fail("[ERROR]: " + err.Error())
			return
		}
		if playbooks != "" {
			folders["playbook"] = playbooks
			h.Playbook = "playbook"
		} else if b, _ := paths["playbookRoot"].(bool); b {
			repo, _ := paths["playbookRepo"].(string)
			fail(fmt.Sprintf("[ERROR]: playbookRepository '%s' is not a repository used for playbooks", repo))
			return
		}
		for i, inv := range inventories {
			name := fmt.Sprintf("inventory-%d", i)
			folders[name] = inv.Dir
			h.Inventories = append(h.Inventories, jobstream.Inventory{Repository: inv.Repository, Folder: name})
		}
	}
	if h.Playbook == "" {
		root, err := playbookDir(paths, "", false)("")
		if err != nil {
			fail("[ERROR]: " + err.Error())
			return
		}
		folders["playbook"] = root
		h.Playbook = "playbook"
	}
	if len(h.Inventories) == 0 {
		roots, err := inventoryRoots(paths)
		if err != nil {
			fail("[ERROR]: " + err.Error())
			return
		}
		for i, inv := range roots {
			name := fmt.Sprintf("inventory-%d", i)
			folders[name] = inv.Dir
			h.Inventories = append(h.Inventories, jobstream.Inventory{Repository: inv.Repository, Folder: name})
		}
	}

	// step 2 : the container, the job on its stdin
	ctx := context.Background()
	// a cancel ends a start that waits (a pod pending, an attach tried again), not after it
	startCtx, stopStart := context.WithCancel(ctx)
	r.mu.Lock()
	abort := j.abort
	if !abort {
		j.stopStart = stopStart
	}
	r.mu.Unlock()
	if abort {
		// cancelled while its folders were gathered: no container at all
		stopStart()
		aborted()
		return
	}
	in, out := io.Pipe()
	go func() { out.CloseWithError(jobstream.WriteJob(out, h, folders)) }()
	id, err := eng.Start(startCtx, box, in)
	in.Close()
	r.mu.Lock()
	j.stopStart = nil
	abort = j.abort
	r.mu.Unlock()
	stopStart()
	if err != nil {
		if abort {
			aborted()
			return
		}
		fail("[ERROR]: the job's container could not start: " + err.Error())
		return
	}
	r.mu.Lock()
	j.container = id
	abort = j.abort
	// a pause that came while its container started
	if j.paused {
		r.sendPause(j, h.ID)
	}
	r.mu.Unlock()
	if abort {
		go func() { _ = eng.Stop(ctx, id) }()
	}
	r.follow(j, h.ID, eng, id, 0, h.LastOrder)
}

// follow reads a job's container to its end: its lines relayed as the job's items, read again
// after a drop ; a container that ended without the job's end ends it as failed ; the container
// removed once it ended.
//
// Args:
//
//	j: the job.
//	jobID: its id.
//	eng: the engine.
//	id: the container.
//	last: the last of its lines relayed already (0 for none).
//	order: the last output number of the job so far.
func (r *Runner) follow(j *job, jobID int64, eng engine.Engine, id string, last, order int64) {
	ctx := context.Background()
	defer func() { _ = eng.Remove(ctx, id) }()
	rd := &jobstream.Reader{Last: last}
	ended := false
	relay := func(item map[string]any) {
		switch item["kind"] {
		case "started":
			item["host"] = settings.NodeID()
		case "output":
			rec, _ := item["record"].(map[string]any)
			order = max(order, asInt(rec["order"]))
		case "end":
			ended = true
		}
		r.emit(j, jobID, socket.Item(item))
	}
	for {
		if logs, err := eng.Logs(ctx, id); err == nil {
			_ = rd.Read(logs, relay)
			logs.Close()
		}
		if ended {
			return
		}
		st, err := eng.State(ctx, id)
		if err != nil || !st.Running {
			// its last lines, said after its logs were last read
			if logs, err := eng.Logs(ctx, id); err == nil {
				_ = rd.Read(logs, relay)
				logs.Close()
			}
			if !ended {
				r.emit(j, jobID, socket.Item{"kind": "end", "order": order + 1, "stream": "stderr", "status": "failed",
					"message": fmt.Sprintf("[ERROR]: the job's container ended without the job's end (status %d)", st.ExitCode), "artifacts": map[string]any{}})
			}
			return
		}
		time.Sleep(retryLogs)
	}
}

// fetchFiles fetches a job's files from the controller and unpacks them into a folder of its own.
//
// Args:
//
//	cache: the cache of the jobs' files.
//	id: the job.
//	given: the run message's files ({ playbooks: { hash }, inventories: [{ repository, hash }] }).
//
// Returns:
//
//	The job's folder (to release once it ran, empty when none was made), its playbooks' folder
//	(empty when none was sent), and its inventories' folders.
//
// Errors:
//
//	When the files cannot be fetched or unpacked.
func (r *Runner) fetchFiles(cache *files.Cache, id int64, given map[string]any) (string, string, []ansible.Root, error) {
	if cache == nil {
		return "", "", nil, errors.New("this runner has no cache for the job's files")
	}
	folder, err := cache.JobFolder(id)
	if err != nil {
		return "", "", nil, err
	}
	ask := func(h string) bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.session != nil && r.session.Send(socket.Message{"t": "fetch", "hash": h})
	}
	playbooks := ""
	if pb, _ := given["playbooks"].(map[string]any); pb != nil {
		h, _ := pb["hash"].(string)
		if playbooks, err = cache.Checkout(h, ask, filepath.Join(folder, "playbooks")); err != nil {
			return folder, "", nil, err
		}
	}
	var roots []ansible.Root
	for i, v := range asList(given["inventories"]) {
		inv, _ := v.(map[string]any)
		h, _ := inv["hash"].(string)
		repo, _ := inv["repository"].(string)
		dir, err := cache.Checkout(h, ask, filepath.Join(folder, fmt.Sprintf("inventory-%d", i)))
		if err != nil {
			return folder, "", nil, err
		}
		roots = append(roots, ansible.Root{Repository: repo, Dir: dir})
	}
	return folder, playbooks, roots, nil
}

// extravarsOf reads a job's extra vars: an object, or its JSON text.
//
// Args:
//
//	v: the value.
//
// Returns:
//
//	The extra vars, empty when there are none.
func extravarsOf(v any) map[string]any {
	if m, ok := v.(map[string]any); ok {
		return m
	}
	out := map[string]any{}
	if s, ok := v.(string); ok {
		_ = json.Unmarshal([]byte(s), &out)
		if out == nil {
			out = map[string]any{}
		}
	}
	return out
}

// asList reads a JSON array.
//
// Args:
//
//	v: the value.
//
// Returns:
//
//	Its items, none when it is no array.
func asList(v any) []any {
	l, _ := v.([]any)
	return l
}

// repoRoot is a repository's root on this Runner (its own checkout under REPO_PATH): the folder
// of it the controller reads as its root (the run message's paths.folders), its whole checkout
// without one.
//
// Args:
//
//	paths: the run message's paths.
//	name: the repository.
//
// Returns:
//
//	The folder.
//
// Errors:
//
//	When the name or its folder is not valid, or the folder is not in its checkout.
func repoRoot(paths map[string]any, name string) (string, error) {
	folders, _ := paths["folders"].(map[string]any)
	sub, _ := folders[name].(string)
	return ansible.ContentFolder(settings.RepoPath(), name, sub)
}

// playbookDir resolves a job's playbook folder, as the controller's own Runner does: the
// playbooks the controller sent when it sent them ; else, with local files, its repository's root
// (playbookRoot), its repository's playbooks folder when it has one, the repository, or
// ANSIBLE_PATH ; the sub folder under it. A repository's root is the folder of it the controller
// reads as its root, when it names one.
//
// Args:
//
//	paths: the run message's paths ({ playbookRepo, inventoryRepos, folders, playbookRoot }).
//	sent: the folder of the playbooks the controller sent, empty when it sent none.
//	transferred: tells the job's files were sent (its repository is then not on this Runner).
//
// Returns:
//
//	The resolver.
func playbookDir(paths map[string]any, sent string, transferred bool) func(string) (string, error) {
	return func(sub string) (string, error) {
		repo, _ := paths["playbookRepo"].(string)
		root := sent
		if b, _ := paths["playbookRoot"].(bool); b && root == "" {
			checkout, err := ansible.RepoFolder(settings.RepoPath(), repo)
			if transferred || err != nil || !exists(checkout) {
				return "", fmt.Errorf("playbookRepository '%s' is not a repository used for playbooks", repo)
			}
			if root, err = repoRoot(paths, repo); err != nil {
				return "", err
			}
		} else if root == "" && repo != "" {
			folder, err := repoRoot(paths, repo)
			if err != nil {
				return "", err
			}
			root = folder
			if exists(filepath.Join(folder, "playbooks")) {
				root = filepath.Join(folder, "playbooks")
			}
		} else if root == "" {
			root = settings.AnsiblePath()
		}
		if sub != "" {
			root = filepath.Join(root, sub)
		}
		return root, nil
	}
}

// exists tells whether a path exists.
//
// Args:
//
//	p: the path.
//
// Returns:
//
//	True when it does.
func exists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

// inventoryRoots are the folders a job's inventories are in: the local inventories folder, then
// each repository its paths name for inventories, from the folder of it the controller reads as
// its root.
//
// Args:
//
//	paths: the run message's paths.
//
// Returns:
//
//	The folders.
//
// Errors:
//
//	When a repository's folder is not valid, or not in its checkout.
func inventoryRoots(paths map[string]any) ([]ansible.Root, error) {
	roots := []ansible.Root{{Dir: settings.InventoryPath()}}
	for _, v := range asList(paths["inventoryRepos"]) {
		if name, ok := v.(string); ok && ansible.ValidRepoName(name) {
			dir, err := repoRoot(paths, name)
			if err != nil {
				return nil, err
			}
			roots = append(roots, ansible.Root{Repository: name, Dir: dir})
		}
	}
	return roots, nil
}

// onCancel stops a job: its playbook's process group signalled at once, or its container's start
// ended while it waits ; a job not handed over yet remembered a minute, a job ended left as it
// is. The caller holds the lock.
//
// Args:
//
//	msg: { jobId }.
func (r *Runner) onCancel(msg socket.Message) {
	id := asInt(msg["jobId"])
	if id <= 0 {
		return
	}
	j := r.jobs[id]
	if j == nil {
		if len(r.cancels) >= earlyCancelMax {
			var oldest int64
			for k, until := range r.cancels {
				if oldest == 0 || until.Before(r.cancels[oldest]) {
					oldest = k
				}
			}
			delete(r.cancels, oldest)
		}
		r.cancels[id] = time.Now().Add(earlyCancelFor)
		return
	}
	if !j.running {
		return
	}
	j.abort = true
	if j.stopStart != nil {
		j.stopStart()
	}
	if cid, eng := j.container, r.engine; cid != "" && eng != nil {
		go func() {
			if err := eng.Stop(context.Background(), cid); err != nil {
				logger.Debug("Runner: could not stop the container of job %d: %v", id, err)
			}
		}()
	}
}

// ─── a pause ──────────────────────────────────────────────────────────────────

// onPause holds a job's playbook before its next task, or lets it go on, as the controller's own
// Runner does: the job's pause wanted or no longer, kept on disk for a Runner that restarts, and
// written on its container's stdin (its agent makes or removes the playbook's pause file). A job
// it does not run is left. The caller holds the lock.
//
// Args:
//
//	msg: { jobId, paused, by }.
func (r *Runner) onPause(msg socket.Message) {
	id := asInt(msg["jobId"])
	j := r.jobs[id]
	if j == nil || !j.running {
		return
	}
	paused, _ := msg["paused"].(bool)
	by, _ := msg["by"].(string)
	if len(by) > 250 {
		by = by[:250]
	}
	if paused == j.paused {
		return
	}
	j.paused = paused
	if by != "" || !paused {
		j.by = by
	}
	r.savePauses()
	if paused {
		logger.Notice("Runner: job %d pauses before its next task", id)
	} else {
		logger.Notice("Runner: job %d goes on", id)
	}
	r.sendPause(j, id)
}

// sendPause writes a job's pause as it is wanted now on its container's stdin, in the
// background: one write at a time per job, each the latest wanted, so the last one is right
// whatever order they ran in. Nothing goes before its container started (run sends it then). The
// caller holds the lock.
//
// Args:
//
//	j: the job.
//	id: its id.
func (r *Runner) sendPause(j *job, id int64) {
	eng := r.engine
	if j.container == "" || eng == nil {
		return
	}
	go func() {
		j.ctl.Lock()
		defer j.ctl.Unlock()
		r.mu.Lock()
		cid, line := j.container, jobstream.ControlLine(j.paused, j.by)
		r.mu.Unlock()
		if err := eng.Send(context.Background(), cid, line); err != nil {
			logger.Warning("Runner: the pause of job %d did not reach its container: %v", id, err)
		}
	}()
}

// pausedJobs lists the jobs it holds paused, in order. The caller holds the lock.
//
// Returns:
//
//	Their ids.
func (r *Runner) pausedJobs() []int64 {
	ids := []int64{}
	for _, id := range r.running() {
		if r.jobs[id].paused {
			ids = append(ids, id)
		}
	}
	return ids
}

// pausesFile is where the jobs' pauses are kept, beside their spools.
//
// Returns:
//
//	The file.
func pausesFile() string { return filepath.Join(settings.SpoolDir(), "pauses.json") }

// savePauses keeps the jobs' pauses on disk: who paused each job held paused, by its id. A Runner
// that restarts holds them again, says them in its hello, and the controller resumes the ones it
// no longer wants paused. The caller holds the lock.
func (r *Runner) savePauses() {
	kept := map[string]string{}
	for _, id := range r.pausedJobs() {
		kept[strconv.FormatInt(id, 10)] = r.jobs[id].by
	}
	data, _ := json.Marshal(kept)
	tmp := pausesFile() + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		logger.Warning("Runner: the jobs' pauses cannot be kept: %v", err)
		return
	}
	_ = os.Rename(tmp, pausesFile())
}

// loadPauses reads the jobs' pauses an earlier start kept.
//
// Returns:
//
//	Who paused each job, by its id ; none when none were kept.
func loadPauses() map[int64]string {
	out := map[int64]string{}
	data, err := os.ReadFile(pausesFile())
	if err != nil {
		return out
	}
	var kept map[string]string
	_ = json.Unmarshal(data, &kept)
	for k, by := range kept {
		if id, err := strconv.ParseInt(k, 10, 64); err == nil && id > 0 {
			out[id] = by
		}
	}
	return out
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
		if r.cache != nil {
			r.cache.FailAll(errors.New("the socket to the controller closed while the job's files came"))
		}
	}
}

// SendHealth sends its health: what it runs, its free slots and its settings ; and says its
// cache is in use.
func (r *Runner) SendHealth() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sendHealth()
	if r.cache != nil {
		r.cache.Heartbeat(time.Now())
	}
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
	found := r.containers()
	pauses := loadPauses()
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range entries {
		id := socket.SpoolJobID(e.Name())
		if id == 0 {
			continue
		}
		sp := socket.OpenSpool(dir, id)
		j := &job{spool: sp}
		r.jobs[id] = j
		if sp.Ended {
			continue
		}
		if cid, ok := found[id]; ok {
			// its container runs on, or ended meanwhile: read on from the lines relayed already
			delete(found, id)
			j.running, j.container = true, cid
			logger.Notice("Runner: job %d's container is still there: following it again", id)
			// its pause held again, and written again on its container (one that did not reach it)
			if by, ok := pauses[id]; ok {
				j.paused, j.by = true, by
				r.sendPause(j, id)
			}
			last, order, eng := sp.Seq, sp.LastOrder(), r.engine
			go func() {
				r.follow(j, id, eng, cid, last, order)
				r.finish(j, id)
			}()
			continue
		}
		sp.Append(socket.Item{"kind": "abandon", "message": "the runner restarted while the playbook ran"})
	}
	// the pauses of the jobs it no longer runs: forgotten
	r.savePauses()
	// the containers of jobs it holds no more: removed
	for id, cid := range found {
		logger.Notice("Runner: removing the container of job %d, a job it no longer holds", id)
		go func() { _ = r.engine.Remove(context.Background(), cid) }()
	}
	return nil
}

// containers finds the jobs' containers an earlier start left on the engine.
//
// Returns:
//
//	The containers by their job ; none without an engine, or when the engine cannot say.
func (r *Runner) containers() map[int64]string {
	found := map[int64]string{}
	if r.engine == nil {
		return found
	}
	list, err := r.engine.List(context.Background())
	if err != nil {
		logger.Error("Runner: the containers of an earlier start cannot be listed: %v", err)
		return found
	}
	for _, c := range list {
		found[c.JobID] = c.ID
	}
	return found
}
