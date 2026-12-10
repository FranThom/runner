package runner

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/ansibleforms/runner/internal/engine"
	"github.com/ansibleforms/runner/internal/files"
	"github.com/ansibleforms/runner/internal/jobstream"
	"github.com/ansibleforms/runner/internal/settings"
	"github.com/ansibleforms/runner/internal/socket"
)

// ─── a fake controller ────────────────────────────────────────────────────────

// controller is a fake controller: it takes the Runner's socket and hands what the Runner sends
// to the test.
type controller struct {
	server  *httptest.Server
	conn    chan *websocket.Conn
	got     chan socket.Message
	headers chan http.Header
}

// newController starts a fake controller at /api/v2/rte/socket ; CONTROLLER_URL is set to it.
//
// Args:
//
//	t: the test.
//
// Returns:
//
//	The controller.
func newController(t *testing.T) *controller {
	t.Helper()
	c := &controller{conn: make(chan *websocket.Conn, 4), got: make(chan socket.Message, 1000), headers: make(chan http.Header, 4)}
	c.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.headers <- r.Header
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		c.conn <- conn
		for {
			_, data, err := conn.Read(context.Background())
			if err != nil {
				return
			}
			if m := socket.Decode(data); m != nil {
				c.got <- m
			}
		}
	}))
	t.Cleanup(c.server.Close)
	t.Setenv("CONTROLLER_URL", c.server.URL)
	return c
}

// send sends a message to the Runner.
//
// Args:
//
//	t: the test.
//	conn: the Runner's socket.
//	msg: the message.
func send(t *testing.T, conn *websocket.Conn, msg socket.Message) {
	t.Helper()
	data, _ := json.Marshal(msg)
	if err := conn.Write(context.Background(), websocket.MessageText, data); err != nil {
		t.Fatal(err)
	}
}

// next waits for the Runner's next message of a type, the others skipped.
//
// Args:
//
//	t: the test.
//	want: the type.
//
// Returns:
//
//	The message.
func (c *controller) next(t *testing.T, want string) socket.Message {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case m := <-c.got:
			if m.Type() == want {
				return m
			}
		case <-deadline:
			t.Fatalf("no %s message in 5 seconds", want)
		}
	}
}

// env sets what a Runner needs: its mode, token, name, a spool folder, a fake ansible-core and a
// fake host ; the process not stopping.
//
// Args:
//
//	t: the test.
func env(t *testing.T) {
	t.Helper()
	t.Setenv("RTE_MODE", "outbound")
	t.Setenv("RTE_TOKEN", "token-0123456789abcdef")
	t.Setenv("RTE_NAME", "runner-1")
	t.Setenv("RTE_URL", "")
	t.Setenv("RTE_JOIN_TOKEN", "")
	t.Setenv("HTTPS_PROXY", "")
	t.Setenv("https_proxy", "")
	t.Setenv("LOG_LEVEL", "debug")
	for _, k := range []string{"RTE_MAX_JOBS", "RTE_CACHE_MB", "RTE_FILES", "RTE_DRAIN_SECONDS"} {
		t.Setenv(k, "")
	}
	dir := t.TempDir()
	t.Setenv("RTE_SPOOL_PATH", filepath.Join(dir, "spool"))
	_ = os.MkdirAll(filepath.Join(dir, "spool"), 0o700)
	_ = os.WriteFile(filepath.Join(dir, "meminfo"), []byte("MemTotal:       2048000 kB\nMemFree:         512000 kB\nMemAvailable:   1024000 kB\nshort\n"), 0o600)
	_ = os.WriteFile(filepath.Join(dir, "loadavg"), []byte("0.456 0.3 0.2 1/100 42\n"), 0o600)
	wasMem, wasLoad, wasCmd, wasStop := meminfo, loadavg, ansibleCommand, isStopping
	meminfo, loadavg = filepath.Join(dir, "meminfo"), filepath.Join(dir, "loadavg")
	ansibleCommand = []string{"sh", "-c", "echo 'ansible-playbook [core 2.18.1]'; echo more"}
	isStopping = func() bool { return false }
	t.Cleanup(func() { meminfo, loadavg, ansibleCommand, isStopping = wasMem, wasLoad, wasCmd, wasStop })
}

// connected starts a Runner on a fake controller and waits for its hello.
//
// Args:
//
//	t: the test.
//
// Returns:
//
//	The Runner, the controller, the Runner's socket on the controller's side, and its hello.
func connected(t *testing.T) (*Runner, *controller, *websocket.Conn, socket.Message) {
	t.Helper()
	c := newController(t)
	r := New()
	d, err := socket.DialOut("token-0123456789abcdef", r)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Stop(); <-d.Done() })
	conn := <-c.conn
	return r, c, conn, c.next(t, "hello")
}

// ─── the tests ────────────────────────────────────────────────────────────────

// TestHello checks what the Runner says of itself: who it is, ansible-core's version, its
// capacity and settings, as the controller's own Runner says them ; no peer kind in its headers.
func TestHello(t *testing.T) {
	env(t)
	t.Setenv("RTE_MAX_JOBS", "3")
	t.Setenv("RTE_URL", "https://runner-1:8000")
	_, c, _, hello := connected(t)
	h := <-c.headers
	if h.Get("X-AF-Peer-Kind") != "" || h.Get("X-AF-RTE-Url") != "https://runner-1:8000" {
		t.Errorf("headers %v", h)
	}
	if hello["name"] != "runner-1" || hello["mode"] != "outbound" || hello["ansible"] != "2.18.1" || hello["contract"] != float64(socket.SocketContract) || hello["url"] != "https://runner-1:8000" || hello["files"] != "transfer" {
		t.Errorf("hello %v", hello)
	}
	capa := hello["capacity"].(map[string]any)
	if capa["maxJobs"] != 3.0 || capa["free"] != 3.0 || capa["memoryMb"] != 2000.0 || capa["freeMemoryMb"] != 1000.0 || capa["load"] != 0.46 {
		t.Errorf("capacity %v", capa)
	}
	if hello["env"].(map[string]any)["maxJobs"] != 3.0 || hello["settings"].(map[string]any)["cacheMb"] != 1024.0 {
		t.Errorf("settings %v env %v", hello["settings"], hello["env"])
	}
	if c := hello["capabilities"].([]any); len(c) != 1 || c[0] != JobImageCapability || hello["image"] != settings.Image() {
		t.Errorf("capabilities %v image %v", hello["capabilities"], hello["image"])
	}
}

// TestWelcomeResends checks that the welcome sends again what an earlier start left: a job not
// ended said abandoned, its items from the first not acked ; and that an ack lets a stored job go.
func TestWelcomeResends(t *testing.T) {
	env(t)
	dir := os.Getenv("RTE_SPOOL_PATH")
	sp := socket.OpenSpool(dir, 7)
	sp.Append(socket.Item{"kind": "output", "record": map[string]any{"output": "a"}})
	sp.Append(socket.Item{"kind": "output", "record": map[string]any{"output": "b"}})
	sp.Ack(1)
	ended := socket.OpenSpool(dir, 8)
	ended.Append(socket.Item{"kind": "end", "status": "success"})
	_ = os.WriteFile(filepath.Join(dir, "not-a-spool.txt"), nil, 0o600)
	c := newController(t)
	r := New()
	if err := r.ResumeSpools(); err != nil {
		t.Fatal(err)
	}
	d, _ := socket.DialOut("token-0123456789abcdef", r)
	defer func() { _ = d.Stop(); <-d.Done() }()
	conn := <-c.conn
	hello := c.next(t, "hello")
	if spooled := hello["spooled"].([]any); len(spooled) != 2 {
		t.Errorf("spooled %v", spooled)
	}
	send(t, conn, socket.Message{"t": "welcome", "node": "app-1", "pending": true})
	got := map[float64][]string{}
	for i := 0; i < 3; i++ {
		m := c.next(t, "item")
		item := m["item"].(map[string]any)
		got[m["jobId"].(float64)] = append(got[m["jobId"].(float64)], item["kind"].(string))
	}
	if strings.Join(got[7], ",") != "output,abandon" || strings.Join(got[8], ",") != "end" {
		t.Errorf("resent %v", got)
	}
	if !r.IsWelcomed() {
		t.Error("welcomed")
	}
	send(t, conn, socket.Message{"t": "ack", "jobId": 8, "seq": 1})
	send(t, conn, socket.Message{"t": "ack", "jobId": 7, "seq": 2})
	send(t, conn, socket.Message{"t": "ack", "jobId": 99, "seq": 1})
	send(t, conn, socket.Message{"t": "ack", "jobId": 7, "seq": 3})
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.mu.Lock()
		n := len(r.jobs)
		r.mu.Unlock()
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d jobs still held", n)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(socket.SpoolFile(dir, 7)); !os.IsNotExist(err) {
		t.Error("the spool of a stored job is removed")
	}
}

// TestSettings checks the controller's settings: valid ones over the environment's, the changes
// said, the health sent ; invalid ones the environment's again.
func TestSettings(t *testing.T) {
	env(t)
	t.Setenv("RTE_MAX_JOBS", "3")
	_, c, conn, _ := connected(t)
	send(t, conn, socket.Message{"t": "welcome"})
	send(t, conn, socket.Message{"t": "settings", "settings": map[string]any{"maxJobs": 5, "files": "LOCAL", "cacheMb": "x"}})
	h := c.next(t, "health")
	s := h["settings"].(map[string]any)
	if s["maxJobs"] != 5.0 || s["files"] != "local" || s["cacheMb"] != 1024.0 || h["capacity"].(map[string]any)["maxJobs"] != 5.0 {
		t.Errorf("health %v", h)
	}
	send(t, conn, socket.Message{"t": "settings", "settings": map[string]any{"maxJobs": 0, "files": "local"}})
	if h := c.next(t, "health"); h["capacity"].(map[string]any)["free"] != nil {
		t.Errorf("no limit, no free count: %v", h["capacity"])
	}
	send(t, conn, socket.Message{"t": "settings", "settings": map[string]any{"maxJobs": 0, "files": "local"}})
	c.next(t, "health")
	send(t, conn, socket.Message{"t": "settings"})
	if h := c.next(t, "health"); h["settings"].(map[string]any)["maxJobs"] != 3.0 {
		t.Errorf("back to the environment's: %v", h["settings"])
	}
}

// TestRun checks a job handed over, checked in the controller's own Runner's order ; this Runner
// runs no playbook yet.
func TestRun(t *testing.T) {
	env(t)
	t.Setenv("RTE_MAX_JOBS", "1")
	r, c, conn, _ := connected(t)
	send(t, conn, socket.Message{"t": "welcome"})
	for msg, want := range map[string]socket.Message{
		"jobId is required":                 {"t": "run"},
		"the controller sent contract 2":    {"t": "run", "jobId": 5, "contract": 2},
		"the controller sent contract none": {"t": "run", "jobId": 5},
		"the controller sent contract ?":    {"t": "run", "jobId": 5, "contract": "3"},
		"without its sealed secrets":        {"t": "run", "jobId": 5, "contract": socket.SocketContract},
	} {
		send(t, conn, want)
		if got := c.next(t, "refused"); !strings.Contains(got["error"].(string), msg) || got["busy"] != false {
			t.Errorf("%s: %v", msg, got)
		}
	}
	r.mu.Lock()
	r.jobs[6] = &job{spool: socket.OpenSpool(os.Getenv("RTE_SPOOL_PATH"), 6), running: true}
	r.jobs[4] = &job{spool: socket.OpenSpool(os.Getenv("RTE_SPOOL_PATH"), 4), running: true}
	if ids := r.running(); len(ids) != 2 || ids[0] != 4 {
		t.Errorf("running %v, in order", ids)
	}
	delete(r.jobs, 4)
	r.mu.Unlock()
	send(t, conn, socket.Message{"t": "run", "jobId": 6, "contract": socket.SocketContract})
	if got := c.next(t, "claimed"); got["jobId"] != 6.0 {
		t.Errorf("a job it runs is claimed again: %v", got)
	}
	send(t, conn, socket.Message{"t": "run", "jobId": 7, "contract": socket.SocketContract})
	if got := c.next(t, "refused"); !strings.Contains(got["error"].(string), "runs 1 jobs already") || got["busy"] != true {
		t.Errorf("full: %v", got)
	}
	isStopping = func() bool { return true }
	send(t, conn, socket.Message{"t": "run", "jobId": 7, "contract": socket.SocketContract})
	if got := c.next(t, "refused"); got["error"] != "this runner is stopping" || got["busy"] != true {
		t.Errorf("stopping: %v", got)
	}
}

// TestHealth checks its health goes only while welcomed, and says it stops.
func TestHealth(t *testing.T) {
	env(t)
	r, c, conn, _ := connected(t)
	r.SendHealth()
	send(t, conn, socket.Message{"t": "welcome"})
	for !r.IsWelcomed() {
		time.Sleep(5 * time.Millisecond)
	}
	isStopping = func() bool { return true }
	r.SendHealth()
	if h := c.next(t, "health"); h["stopping"] != true || len(h["running"].([]any)) != 0 {
		t.Errorf("health %v", h)
	}
}

// TestSockets checks a newer socket replaces an older one, and a socket gone is let go.
func TestSockets(t *testing.T) {
	env(t)
	c := newController(t)
	r := New()
	d1, _ := socket.DialOut("token-0123456789abcdef", r)
	<-c.conn
	c.next(t, "hello")
	d2, _ := socket.DialOut("token-0123456789abcdef", r)
	<-c.conn
	c.next(t, "hello")
	_ = d2.Stop()
	<-d2.Done()
	_ = d1.Stop()
	<-d1.Done()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.session != nil {
		t.Error("no socket held once both are gone")
	}
}

// TestPumpWindowAndDrop checks the window of items in flight, and items sent again once a send
// fails.
func TestPumpWindowAndDrop(t *testing.T) {
	env(t)
	r, c, conn, _ := connected(t)
	sp := socket.OpenSpool(os.Getenv("RTE_SPOOL_PATH"), 9)
	for i := 0; i < socket.Window+5; i++ {
		sp.Append(socket.Item{"kind": "output", "record": map[string]any{"output": "x"}})
	}
	r.mu.Lock()
	r.jobs[9] = &job{spool: sp}
	r.mu.Unlock()
	send(t, conn, socket.Message{"t": "welcome"})
	for i := 0; i < int(socket.Window); i++ {
		c.next(t, "item")
	}
	r.mu.Lock()
	next := sp.Next
	r.session.Close(socket.CloseGoingAway, "test")
	for !(func() bool { return !r.session.Open() })() {
		time.Sleep(5 * time.Millisecond)
	}
	sp.Ack(10)
	r.pump(12345)
	r.pump(9)
	r.mu.Unlock()
	if next != socket.Window+1 || sp.Next != 11 {
		t.Errorf("next %d, then %d after a failed send", next, sp.Next)
	}
}

// TestHelpers checks the small readers: ansible-core's version, the host's memory and load, a
// token's fingerprint, the JSON readers.
func TestHelpers(t *testing.T) {
	env(t)
	ansibleCommand = []string{"sh", "-c", "echo ansible 2.9.6"}
	if v := ansibleVersion(); v != "ansible 2.9.6" {
		t.Errorf("an old ansible: %q", v)
	}
	ansibleCommand = []string{"false"}
	if v := ansibleVersion(); v != "" {
		t.Errorf("no ansible: %q", v)
	}
	dir := t.TempDir()
	meminfo = filepath.Join(dir, "meminfo")
	_ = os.WriteFile(meminfo, []byte("MemTotal: 1024 kB\nMemFree: 512 kB\n"), 0o600)
	if total, free := memory(); total != 1 || free != 1 {
		t.Errorf("MemFree without MemAvailable: %d %d", total, free)
	}
	meminfo, loadavg = filepath.Join(dir, "none"), filepath.Join(dir, "none")
	if total, free := memory(); total != 0 || free != 0 || load() != 0 {
		t.Error("unreadable: 0")
	}
	loadavg = filepath.Join(dir, "empty")
	_ = os.WriteFile(loadavg, nil, 0o600)
	if load() != 0 {
		t.Error("empty loadavg: 0")
	}
	if fingerprint("token-0123456789abcdef") != "6f2e-6d7c" && len(fingerprint("x")) != 9 {
		t.Errorf("fingerprint %s", fingerprint("token-0123456789abcdef"))
	}
	if f := fingerprint("x"); len(f) != 9 || f[4] != '-' {
		t.Errorf("fingerprint %s", f)
	}
	if asInt(1.5) != 0 || asInt("3") != 0 || asInt(4.0) != 4 || orNil("") != nil || orNil("a") != "a" || toText(3) != "3" || toText("x") != "x" {
		t.Error("readers")
	}
	if maxInt(1, 2) != 2 || maxInt(3, 2) != 3 {
		t.Error("maxInt")
	}
}

// TestResumeSpoolsUnreadable checks a spool folder that cannot be read is said, not ignored.
func TestResumeSpoolsUnreadable(t *testing.T) {
	env(t)
	t.Setenv("RTE_SPOOL_PATH", filepath.Join(t.TempDir(), "missing"))
	if err := New().ResumeSpools(); err == nil {
		t.Error("a missing spool folder")
	}
}

// ─── a fake engine ────────────────────────────────────────────────────────────

// lockedBuffer is a buffer written and read from several goroutines.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}
func (l *lockedBuffer) bytes() []byte {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]byte(nil), l.b.Bytes()...)
}

// container is a fake job's container.
type container struct {
	logs    *lockedBuffer
	state   engine.State
	stopped chan struct{}
	header  jobstream.Header
	folder  string
	// exit is the exit code its script gives it.
	exit int
}

// fakeEngine runs its containers as goroutines: the job read from their stdin, the agent played
// by script, its lines their logs.
type fakeEngine struct {
	mu         sync.Mutex
	n          int
	containers map[string]*container
	removed    []string
	stops      []string
	startErr   error
	// startWaits makes a start wait for its context to end, as a pod pending does ; gate holds a
	// start until it is closed, deaf to its context, as one past its waits is
	startWaits bool
	gate       chan struct{}
	stopErr    error
	logsErrs   int
	listed     []engine.Found
	listErr    error
	script     func(c *container, w *jobstream.Writer)
	// specs are the containers asked for, in order
	specs []engine.Spec
	// sent is what was written on each container's stdin after its job ; sendErr fails it
	sent    map[string][]string
	sendErr error
}

// newEngine makes a fake engine.
func newEngine(script func(c *container, w *jobstream.Writer)) *fakeEngine {
	return &fakeEngine{containers: map[string]*container{}, script: script}
}

// set changes the engine's knobs under its lock.
func (e *fakeEngine) set(change func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	change()
}

func (e *fakeEngine) Start(ctx context.Context, spec engine.Spec, stdin io.Reader) (string, error) {
	e.mu.Lock()
	startErr, startWaits, gate := e.startErr, e.startWaits, e.gate
	e.mu.Unlock()
	if startErr != nil {
		return "", startErr
	}
	if startWaits {
		<-ctx.Done()
		return "", ctx.Err()
	}
	if gate != nil {
		<-gate
	}
	dir, _ := os.MkdirTemp("", "fake_container_")
	h, err := jobstream.ReadJob(stdin, dir)
	if err != nil {
		return "", err
	}
	e.mu.Lock()
	e.specs = append(e.specs, spec)
	e.n++
	id := fmt.Sprintf("c%d", e.n)
	c := &container{logs: &lockedBuffer{}, state: engine.State{Running: true}, stopped: make(chan struct{}), header: h, folder: dir}
	e.containers[id] = c
	e.mu.Unlock()
	go func() {
		e.script(c, jobstream.NewWriter(c.logs))
		e.mu.Lock()
		c.state = engine.State{ExitCode: c.exit}
		e.mu.Unlock()
	}()
	return id, nil
}

func (e *fakeEngine) Send(_ context.Context, id string, data []byte) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.sent == nil {
		e.sent = map[string][]string{}
	}
	e.sent[id] = append(e.sent[id], string(data))
	return e.sendErr
}

// sentTo waits until a container got a number of controls, and gives them.
func (e *fakeEngine) sentTo(t *testing.T, id string, n int) []string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		e.mu.Lock()
		got := append([]string(nil), e.sent[id]...)
		e.mu.Unlock()
		if len(got) >= n || time.Now().After(deadline) {
			return got
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func (e *fakeEngine) Logs(_ context.Context, id string) (io.ReadCloser, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.logsErrs > 0 {
		e.logsErrs--
		return nil, errors.New("the stream dropped")
	}
	return io.NopCloser(bytes.NewReader(e.containers[id].logs.bytes())), nil
}

func (e *fakeEngine) State(_ context.Context, id string) (engine.State, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.containers[id].state, nil
}

func (e *fakeEngine) Stop(_ context.Context, id string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.stops = append(e.stops, id)
	select {
	case <-e.containers[id].stopped:
	default:
		close(e.containers[id].stopped)
	}
	return e.stopErr
}

func (e *fakeEngine) Remove(_ context.Context, id string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.removed = append(e.removed, id)
	os.RemoveAll(e.containers[id].folder)
	return nil
}

func (e *fakeEngine) List(context.Context) ([]engine.Found, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.listed, e.listErr
}

// counts says what the engine did.
func (e *fakeEngine) counts() (int, int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.stops), len(e.removed)
}

// ─── jobs run ─────────────────────────────────────────────────────────────────

// sealed seals a job's secrets for the Runner, as the controller does.
//
// Args:
//
//	t: the test.
//	id: the job.
//	secrets: the secrets.
//
// Returns:
//
//	The sealed bundle, as the run message carries it.
func sealed(t *testing.T, id int64, secrets any) map[string]any {
	t.Helper()
	b, err := socket.SealJobSecrets(secrets, "token-0123456789abcdef", id)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(b)
	var m map[string]any
	_ = json.Unmarshal(data, &m)
	return m
}

// waitGone waits until the Runner lets a job go.
func waitGone(r *Runner, id int64) {
	for func() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.jobs[id] != nil }() {
		time.Sleep(5 * time.Millisecond)
	}
}

// TestRunJob checks a job run in a container: its local folders and its secrets streamed in, its
// lines relayed as its items (its host added to started), a cancel while it starts stopping the
// container once started, the container removed ; the job let go once ended and acked ; a
// cancel that came first ending a job before any container.
func TestRunJob(t *testing.T) {
	env(t)
	t.Setenv("RTE_FILES", "local")
	pbs, inv := t.TempDir(), t.TempDir()
	_ = os.WriteFile(filepath.Join(pbs, "site.yml"), []byte("- hosts: all"), 0o644)
	t.Setenv("ANSIBLE_PATH", pbs)
	t.Setenv("INVENTORY_PATH", inv)
	t.Setenv("RTE_IMAGE", "my/rte:1")
	wasRetry := retryLogs
	retryLogs = 5 * time.Millisecond
	defer func() { retryLogs = wasRetry }()
	eng := newEngine(func(c *container, w *jobstream.Writer) {
		data, _ := os.ReadFile(filepath.Join(c.folder, c.header.Playbook, "site.yml"))
		w.Write(map[string]any{"kind": "started", "pid": 9})
		<-c.stopped
		w.Write(map[string]any{"kind": "output", "record": map[string]any{"output": string(data) + " " + string(c.header.Secrets), "order": 8}})
		w.Write(map[string]any{"kind": "end", "order": 9, "stream": "stderr", "status": "aborted"})
	})
	gate := make(chan struct{})
	eng.gate = gate
	r, c, conn, _ := connected(t)
	r.SetEngine(eng)
	send(t, conn, socket.Message{"t": "welcome"})
	send(t, conn, socket.Message{"t": "run", "jobId": 31, "contract": socket.SocketContract,
		"sealed": sealed(t, 31, map[string]any{"ansible": map[string]any{"user": "u"}}),
		"job":    map[string]any{"extravars": `{"__playbook__":"site.yml"}`, "lastOrder": 7},
		"paths":  map[string]any{"playbookRepo": nil, "inventoryRepos": []any{"inv", "../bad"}}})
	if m := c.next(t, "claimed"); m["jobId"] != 31.0 {
		t.Errorf("claimed %v", m)
	}
	for func() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.jobs[31].stopStart == nil }() {
		time.Sleep(5 * time.Millisecond)
	}
	send(t, conn, socket.Message{"t": "cancel", "jobId": 31})
	for func() bool { r.mu.Lock(); defer r.mu.Unlock(); return !r.jobs[31].abort }() {
		time.Sleep(5 * time.Millisecond)
	}
	close(gate)
	started := c.next(t, "item")["item"].(map[string]any)
	out := c.next(t, "item")["item"].(map[string]any)
	end := c.next(t, "item")["item"].(map[string]any)
	if started["kind"] != "started" || started["host"] == nil || !strings.Contains(out["record"].(map[string]any)["output"].(string), `- hosts: all {"ansible":{"user":"u"}}`) || end["status"] != "aborted" {
		t.Errorf("items %v %v %v", started, out, end)
	}
	for stops, removed := eng.counts(); removed == 0; stops, removed = eng.counts() {
		_ = stops
		time.Sleep(5 * time.Millisecond)
	}
	if stops, _ := eng.counts(); stops != 1 {
		t.Errorf("%d stops", stops)
	}
	for func() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.jobs[31].running }() {
		time.Sleep(5 * time.Millisecond)
	}
	send(t, conn, socket.Message{"t": "ack", "jobId": 31, "seq": 3})
	waitGone(r, 31)
	// a cancel that came first: aborted, no container started
	send(t, conn, socket.Message{"t": "cancel", "jobId": 32})
	send(t, conn, socket.Message{"t": "run", "jobId": 32, "contract": socket.SocketContract, "sealed": sealed(t, 32, map[string]any{}),
		"job": map[string]any{"lastOrder": 7}})
	c.next(t, "claimed")
	if end := c.next(t, "item")["item"].(map[string]any); end["status"] != "aborted" || end["order"] != 8.0 || end["message"] != "Playbook was aborted by the operator" {
		t.Errorf("cancelled first: %v", end)
	}
	eng.mu.Lock()
	if eng.n != 1 {
		t.Errorf("cancelled first: %d containers started, want 1", eng.n)
	}
	eng.mu.Unlock()
}

// TestRunJobContainer checks a container's ends and drops: logs read again after a drop and while
// it runs, a container that ends without the job's end, one that cannot start, no engine at all,
// a cancel while it runs stopping it, a cancel while it starts ending its start.
func TestRunJobContainer(t *testing.T) {
	env(t)
	t.Setenv("RTE_FILES", "local")
	t.Setenv("ANSIBLE_PATH", t.TempDir())
	wasRetry := retryLogs
	retryLogs = 5 * time.Millisecond
	defer func() { retryLogs = wasRetry }()
	r, c, conn, _ := connected(t)
	send(t, conn, socket.Message{"t": "welcome"})
	run := func(id int64) {
		send(t, conn, socket.Message{"t": "run", "jobId": id, "contract": socket.SocketContract, "sealed": sealed(t, id, map[string]any{}), "job": map[string]any{"lastOrder": 2}})
	}
	end := func(id float64) map[string]any {
		for {
			m := c.next(t, "item")
			if item := m["item"].(map[string]any); m["jobId"] == id && item["kind"] == "end" {
				return item
			}
		}
	}
	run(50)
	if m := end(50)["message"].(string); !strings.Contains(m, "no container engine") {
		t.Errorf("no engine: %s", m)
	}
	eng := newEngine(func(c *container, w *jobstream.Writer) {
		switch c.header.ID {
		case 51:
			time.Sleep(30 * time.Millisecond)
			w.Write(map[string]any{"kind": "end", "status": "success"})
		case 52:
			c.exit = 2
		case 53:
			<-c.stopped
			w.Write(map[string]any{"kind": "end", "status": "aborted"})
		}
	})
	eng.set(func() { eng.logsErrs = 1 })
	r.SetEngine(eng)
	run(51)
	if item := end(51); item["status"] != "success" {
		t.Errorf("read again: %v", item)
	}
	run(52)
	if m := end(52)["message"].(string); !strings.Contains(m, "ended without the job's end (status 2)") {
		t.Errorf("no end: %s", m)
	}
	run(53)
	for func() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.jobs[53] == nil || r.jobs[53].container == "" }() {
		time.Sleep(5 * time.Millisecond)
	}
	eng.set(func() { eng.stopErr = errors.New("gone already") })
	send(t, conn, socket.Message{"t": "cancel", "jobId": 53})
	if item := end(53); item["status"] != "aborted" {
		t.Errorf("cancelled: %v", item)
	}
	eng.set(func() { eng.startErr = errors.New("no such image") })
	run(54)
	if m := end(54)["message"].(string); !strings.Contains(m, "could not start: no such image") {
		t.Errorf("cannot start: %s", m)
	}
	// a cancel while its start waits: the start ended, the job aborted
	eng.set(func() { eng.startErr, eng.startWaits = nil, true })
	run(58)
	for func() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.jobs[58] == nil || r.jobs[58].stopStart == nil }() {
		time.Sleep(5 * time.Millisecond)
	}
	send(t, conn, socket.Message{"t": "cancel", "jobId": 58})
	if item := end(58); item["status"] != "aborted" || item["message"] != "Playbook was aborted by the operator" {
		t.Errorf("cancelled while it starts: %v", item)
	}
	eng.set(func() { eng.startErr, eng.startWaits = errors.New("no such image"), false })
	t.Setenv("RTE_FILES", "transfer")
	run(55)
	send(t, conn, socket.Message{"t": "run", "jobId": 56, "contract": socket.SocketContract, "sealed": sealed(t, 56, map[string]any{}), "paths": map[string]any{"playbookRepo": "../x"}})
	if m := end(56)["message"].(string); !strings.Contains(m, "Invalid repository name") {
		t.Errorf("a playbook folder that is not one: %s", m)
	}
	repos := t.TempDir()
	t.Setenv("REPO_PATH", repos)
	_ = os.MkdirAll(filepath.Join(repos, "inv"), 0o700)
	send(t, conn, socket.Message{"t": "run", "jobId": 57, "contract": socket.SocketContract, "sealed": sealed(t, 57, map[string]any{}),
		"paths": map[string]any{"inventoryRepos": []any{"inv"}, "folders": map[string]any{"inv": "prod"}}})
	if m := end(57)["message"].(string); !strings.Contains(m, "Repository 'inv' reads its folder 'prod', which is not in its checkout") {
		t.Errorf("an inventory repository's folder not in its checkout: %s", m)
	}
}

// TestRunJobAckedFirst checks a job whose items were all acked before its run let go: removed
// once its run ends.
func TestRunJobAckedFirst(t *testing.T) {
	env(t)
	t.Setenv("RTE_FILES", "local")
	t.Setenv("ANSIBLE_PATH", t.TempDir())
	release := make(chan struct{})
	eng := newEngine(func(c *container, w *jobstream.Writer) {
		w.Write(map[string]any{"kind": "end", "status": "success"})
	})
	r, c, conn, _ := connected(t)
	r.SetEngine(&slowRemove{fakeEngine: eng, release: release})
	send(t, conn, socket.Message{"t": "welcome"})
	send(t, conn, socket.Message{"t": "run", "jobId": 32, "contract": socket.SocketContract, "sealed": sealed(t, 32, map[string]any{})})
	c.next(t, "item")
	send(t, conn, socket.Message{"t": "ack", "jobId": 32, "seq": 1})
	time.Sleep(50 * time.Millisecond)
	close(release)
	waitGone(r, 32)
}

// slowRemove holds the container's removal until released: the job runs still when its end is
// acked.
type slowRemove struct {
	*fakeEngine
	release chan struct{}
}

func (s *slowRemove) Remove(ctx context.Context, id string) error {
	<-s.release
	return s.fakeEngine.Remove(ctx, id)
}

// bundle makes a tar.gz of one file.
//
// Args:
//
//	name: the file's name.
//	body: its content.
//
// Returns:
//
//	The bundle, base64.
func bundle(name, body string) string {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	_ = tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(body)), Typeflag: tar.TypeReg})
	_, _ = tw.Write([]byte(body))
	_ = tw.Close()
	_ = gz.Close()
	return base64.StdEncoding.EncodeToString(buf.Bytes())
}

// TestRunJobFiles checks a job whose files the controller sends: fetched by their hash, unpacked
// into its folder, streamed into its container as its playbook's folder and inventories ; its
// folder released once it ran.
func TestRunJobFiles(t *testing.T) {
	env(t)
	t.Setenv("RTE_CACHE_PATH", filepath.Join(t.TempDir(), "files"))
	got := make(chan string, 3)
	eng := newEngine(func(c *container, w *jobstream.Writer) {
		pb, _ := os.ReadFile(filepath.Join(c.folder, c.header.Playbook, "site.yml"))
		inv, _ := os.ReadFile(filepath.Join(c.folder, c.header.Inventories[0].Folder, "hosts"))
		got <- string(pb) + "|" + string(inv) + "|" + c.header.Inventories[0].Repository
		w.Write(map[string]any{"kind": "end", "status": "success"})
	})
	r, c, conn, _ := connected(t)
	r.SetEngine(eng)
	cache, err := files.New(os.Getenv("RTE_CACHE_PATH"), r.CacheBytes(), "rte-test")
	if err != nil {
		t.Fatal(err)
	}
	r.SetCache(cache)
	send(t, conn, socket.Message{"t": "welcome"})
	pbHash, invHash := strings.Repeat("a", 64), strings.Repeat("b", 64)
	send(t, conn, socket.Message{"t": "run", "jobId": 40, "contract": socket.SocketContract, "sealed": sealed(t, 40, map[string]any{}),
		"files": map[string]any{"playbooks": map[string]any{"hash": pbHash}, "inventories": []any{map[string]any{"repository": "inv", "hash": invHash}}}})
	for i := 0; i < 2; i++ {
		f := c.next(t, "fetch")
		h := f["hash"].(string)
		data := bundle("site.yml", "- hosts: all")
		if h == invHash {
			data = bundle("hosts", "web1")
		}
		send(t, conn, socket.Message{"t": "file", "hash": h, "data": data, "last": true})
	}
	if v := <-got; v != "- hosts: all|web1|inv" {
		t.Errorf("the container saw %q", v)
	}
	c.next(t, "item")
	jobs, _ := os.ReadDir(filepath.Join(os.Getenv("RTE_CACHE_PATH"), "jobs", "rte-test"))
	for i := 0; i < 100 && len(jobs) > 1; i++ {
		time.Sleep(10 * time.Millisecond)
		jobs, _ = os.ReadDir(filepath.Join(os.Getenv("RTE_CACHE_PATH"), "jobs", "rte-test"))
	}
	if len(jobs) != 1 || jobs[0].Name() != ".alive" {
		t.Errorf("job folders left %v", jobs)
	}
	send(t, conn, socket.Message{"t": "settings", "settings": map[string]any{"cacheMb": 0}})
	c.next(t, "health")
	r.SendHealth()
	if cache.UsedBytes() != 0 {
		t.Errorf("a cache of no size keeps nothing: %d", cache.UsedBytes())
	}
	send(t, conn, socket.Message{"t": "run", "jobId": 46, "contract": socket.SocketContract, "sealed": sealed(t, 46, map[string]any{}),
		"paths": map[string]any{"playbookRepo": "r", "playbookRoot": true}, "files": map[string]any{"inventories": []any{map[string]any{"hash": invHash}}}})
	c.next(t, "fetch")
	send(t, conn, socket.Message{"t": "file", "hash": invHash, "data": bundle("hosts", "web1"), "last": true})
	for {
		m := c.next(t, "item")
		if m["jobId"] == 46.0 {
			if msg := m["item"].(map[string]any)["message"].(string); !strings.Contains(msg, "playbookRepository 'r' is not a repository used for playbooks") {
				t.Errorf("a repository's root without its playbooks: %s", msg)
			}
			break
		}
	}
}

// TestRunJobFilesFail checks the jobs whose files cannot be had: no cache, a folder that cannot be
// made, playbooks or an inventory that do not arrive ; each ended with its error ; and a transfer
// failed when the socket goes.
func TestRunJobFilesFail(t *testing.T) {
	env(t)
	r, c, conn, _ := connected(t)
	r.SetEngine(newEngine(func(c *container, w *jobstream.Writer) {}))
	send(t, conn, socket.Message{"t": "welcome"})
	run := func(id int64, files map[string]any) socket.Message {
		send(t, conn, socket.Message{"t": "run", "jobId": id, "contract": socket.SocketContract, "sealed": sealed(t, id, map[string]any{}), "job": map[string]any{"lastOrder": 2}, "files": files})
		return nil
	}
	end := func() string {
		item := c.next(t, "item")["item"].(map[string]any)
		if item["kind"] != "end" || item["order"] != 3.0 {
			t.Errorf("end %v", item)
		}
		return item["message"].(string)
	}
	run(41, map[string]any{"playbooks": map[string]any{"hash": "x"}})
	if m := end(); !strings.Contains(m, "no cache") {
		t.Errorf("no cache: %s", m)
	}
	dir := t.TempDir()
	cache, _ := files.New(filepath.Join(dir, "files"), 1<<20, "rte-test")
	r.SetCache(cache)
	run(42, map[string]any{"playbooks": map[string]any{"hash": "x"}})
	if m := end(); !strings.Contains(m, "not a bundle hash") {
		t.Errorf("bad hash: %s", m)
	}
	run(43, map[string]any{"inventories": []any{map[string]any{"hash": "y"}}})
	if m := end(); !strings.Contains(m, "not a bundle hash") {
		t.Errorf("bad inventory hash: %s", m)
	}
	_ = os.RemoveAll(filepath.Join(dir, "files", "jobs"))
	_ = os.WriteFile(filepath.Join(dir, "files", "jobs"), nil, 0o600)
	run(44, map[string]any{"playbooks": map[string]any{"hash": strings.Repeat("c", 64)}})
	if m := end(); m == "" {
		t.Error("no job folder")
	}
	_ = os.Remove(filepath.Join(dir, "files", "jobs"))
	run(45, map[string]any{"playbooks": map[string]any{"hash": strings.Repeat("d", 64)}})
	c.next(t, "fetch")
	_ = conn.Close(websocket.StatusNormalClosure, "bye")
	// the Runner dials again ; welcomed, it sends the job's end
	again := <-c.conn
	c.next(t, "hello")
	send(t, again, socket.Message{"t": "welcome"})
	// every job's items not acked come again: job 45's end among them
	for {
		m := c.next(t, "item")
		if m["jobId"] != 45.0 {
			continue
		}
		if msg := m["item"].(map[string]any)["message"].(string); !strings.Contains(msg, "closed while the job's files came") {
			t.Errorf("socket gone: %s", msg)
		}
		break
	}
}

// TestCancel checks the cancels: a job running marked, one ended left ; one not handed over
// remembered, the oldest forgotten past a thousand ; a bad one ignored.
func TestCancel(t *testing.T) {
	env(t)
	r := New()
	r.jobs[2] = &job{spool: socket.OpenSpool(os.Getenv("RTE_SPOOL_PATH"), 2), running: true}
	r.jobs[3] = &job{spool: socket.OpenSpool(os.Getenv("RTE_SPOOL_PATH"), 3)}
	for _, id := range []float64{2, 3, 0} {
		r.onCancel(socket.Message{"jobId": id})
	}
	if !r.jobs[2].abort || r.jobs[3].abort {
		t.Error("marked")
	}
	for i := 0; i < earlyCancelMax+1; i++ {
		r.onCancel(socket.Message{"jobId": float64(100 + i)})
	}
	if len(r.cancels) != earlyCancelMax {
		t.Errorf("%d cancels kept", len(r.cancels))
	}
	r.cancels[5000] = time.Now().Add(-time.Second)
	r.mu.Lock()
	r.start(&socket.Session{}, 5000, socket.Message{}, nil, nil)
	stale := r.jobs[5000].abort
	r.mu.Unlock()
	if stale {
		t.Error("a cancel past its minute does not hold")
	}
	// its run ends at once (no engine): its end in its spool before the test's folders go
	for func() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.jobs[5000].running }() {
		time.Sleep(time.Millisecond)
	}
}

// TestPaths checks a job's playbook folder and inventories, from its paths and local folders.
func TestPaths(t *testing.T) {
	env(t)
	repos, local := t.TempDir(), t.TempDir()
	t.Setenv("REPO_PATH", repos)
	t.Setenv("ANSIBLE_PATH", local)
	t.Setenv("INVENTORY_PATH", "/inv")
	_ = os.MkdirAll(filepath.Join(repos, "withpb", "playbooks"), 0o700)
	_ = os.MkdirAll(filepath.Join(repos, "plain"), 0o700)
	for _, c := range []struct {
		paths map[string]any
		sub   string
		want  string
	}{
		{map[string]any{}, "", local},
		{map[string]any{}, "sub", filepath.Join(local, "sub")},
		{map[string]any{"playbookRepo": "withpb"}, "", filepath.Join(repos, "withpb", "playbooks")},
		{map[string]any{"playbookRepo": "plain"}, "", filepath.Join(repos, "plain")},
		{map[string]any{"playbookRepo": "plain", "playbookRoot": true}, "x", filepath.Join(repos, "plain", "x")},
	} {
		if got, err := playbookDir(c.paths, "", false)(c.sub); err != nil || got != c.want {
			t.Errorf("%v %s: %s %v", c.paths, c.sub, got, err)
		}
	}
	for _, paths := range []map[string]any{{"playbookRepo": "gone", "playbookRoot": true}, {"playbookRepo": "../x", "playbookRoot": true}, {"playbookRepo": "../x"}} {
		if _, err := playbookDir(paths, "", false)(""); err == nil {
			t.Errorf("%v: no error", paths)
		}
	}
	if got, _ := playbookDir(map[string]any{"playbookRepo": "plain", "playbookRoot": true}, "/sent", true)("s"); got != "/sent/s" {
		t.Errorf("the playbooks sent: %s", got)
	}
	if _, err := playbookDir(map[string]any{"playbookRepo": "plain", "playbookRoot": true}, "", true)(""); err == nil {
		t.Error("a repository's root, its files sent without playbooks")
	}
	roots, err := inventoryRoots(map[string]any{"inventoryRepos": []any{"a", 1.0, "../b"}})
	if err != nil || len(roots) != 2 || roots[0].Dir != "/inv" || roots[1].Repository != "a" || roots[1].Dir != filepath.Join(repos, "a") {
		t.Errorf("roots %v %v", roots, err)
	}
	// a repository's folder read as its root (paths.folders): its playbooks and inventories there
	_ = os.MkdirAll(filepath.Join(repos, "sub", "envs", "prod", "playbooks"), 0o700)
	_ = os.MkdirAll(filepath.Join(repos, "sub", "dev"), 0o700)
	folders := map[string]any{"sub": "envs/prod/", "plain": "", "other": 1.0}
	for _, c := range []struct {
		paths map[string]any
		want  string
	}{
		{map[string]any{"playbookRepo": "sub", "folders": folders}, filepath.Join(repos, "sub", "envs", "prod", "playbooks")},
		{map[string]any{"playbookRepo": "sub", "playbookRoot": true, "folders": folders}, filepath.Join(repos, "sub", "envs", "prod")},
		{map[string]any{"playbookRepo": "sub", "folders": map[string]any{"sub": "dev"}}, filepath.Join(repos, "sub", "dev")},
		{map[string]any{"playbookRepo": "plain", "folders": folders}, filepath.Join(repos, "plain")},
		{map[string]any{"playbookRepo": "plain", "folders": "bad"}, filepath.Join(repos, "plain")},
	} {
		if got, err := playbookDir(c.paths, "", false)(""); err != nil || got != c.want {
			t.Errorf("%v: %s %v", c.paths, got, err)
		}
	}
	for _, paths := range []map[string]any{
		{"playbookRepo": "sub", "folders": map[string]any{"sub": "gone"}},
		{"playbookRepo": "sub", "playbookRoot": true, "folders": map[string]any{"sub": "gone"}},
		{"playbookRepo": "sub", "folders": map[string]any{"sub": "../x"}},
	} {
		if _, err := playbookDir(paths, "", false)(""); err == nil {
			t.Errorf("%v: no error", paths)
		}
	}
	roots, err = inventoryRoots(map[string]any{"inventoryRepos": []any{"sub", "plain"}, "folders": map[string]any{"sub": "dev"}})
	if err != nil || len(roots) != 3 || roots[1].Dir != filepath.Join(repos, "sub", "dev") || roots[2].Dir != filepath.Join(repos, "plain") {
		t.Errorf("roots in a folder %v %v", roots, err)
	}
	if _, err := inventoryRoots(map[string]any{"inventoryRepos": []any{"sub"}, "folders": map[string]any{"sub": "/abs"}}); err == nil {
		t.Error("an inventory repository's folder that is not one")
	}
	if len(extravarsOf(map[string]any{"b": 2.0})) != 1 || len(extravarsOf(`{"a":1}`)) != 1 || len(extravarsOf("null")) != 0 || len(extravarsOf("bad")) != 0 || len(extravarsOf(nil)) != 0 || asList("x") != nil {
		t.Error("readers")
	}
}

// TestResumeContainers checks a restart with jobs' containers left: a job that ran on followed
// again from the lines it relayed already (its earlier ones not sent twice), a job whose container
// is gone abandoned, a container of no job it holds removed ; a container that ended without its
// job's end ends it after the last output ; an engine that cannot list says it.
func TestResumeContainers(t *testing.T) {
	env(t)
	dir := os.Getenv("RTE_SPOOL_PATH")
	_ = os.MkdirAll(dir, 0o700)
	wasRetry := retryLogs
	retryLogs = 5 * time.Millisecond
	defer func() { retryLogs = wasRetry }()
	// job 61 relayed two lines before the restart ; job 62 had no container ; job 63 ended
	sp := socket.OpenSpool(dir, 61)
	sp.Append(socket.Item{"kind": "started"})
	sp.Append(socket.Item{"kind": "output", "record": map[string]any{"order": 5}})
	socket.OpenSpool(dir, 62).Append(socket.Item{"kind": "started"})
	socket.OpenSpool(dir, 63).Append(socket.Item{"kind": "end"})
	sp = socket.OpenSpool(dir, 64)
	sp.Append(socket.Item{"kind": "output", "record": map[string]any{"order": 7}})
	eng := newEngine(nil)
	logs := &lockedBuffer{}
	w := jobstream.NewWriter(logs)
	w.Write(map[string]any{"kind": "started"})
	w.Write(map[string]any{"kind": "output", "record": map[string]any{"order": 5}})
	w.Write(map[string]any{"kind": "output", "record": map[string]any{"order": 6}})
	w.Write(map[string]any{"kind": "end", "order": 7, "status": "success"})
	eng.containers["k61"] = &container{logs: logs, state: engine.State{Running: true}, stopped: make(chan struct{})}
	eng.containers["k64"] = &container{logs: &lockedBuffer{}, state: engine.State{ExitCode: 137}, stopped: make(chan struct{})}
	eng.containers["k99"] = &container{logs: &lockedBuffer{}, stopped: make(chan struct{})}
	eng.listed = []engine.Found{{ID: "k61", JobID: 61}, {ID: "k64", JobID: 64}, {ID: "k99", JobID: 99}}
	r, c, conn, _ := connected(t)
	r.SetEngine(eng)
	if err := r.ResumeSpools(); err != nil {
		t.Fatal(err)
	}
	send(t, conn, socket.Message{"t": "welcome"})
	got := map[float64][]map[string]any{}
	for len(got[61]) < 4 || len(got[62]) < 2 || len(got[64]) < 2 {
		m := c.next(t, "item")
		got[m["jobId"].(float64)] = append(got[m["jobId"].(float64)], m["item"].(map[string]any))
	}
	if k := got[61]; k[2]["record"].(map[string]any)["order"] != 6.0 || k[3]["status"] != "success" {
		t.Errorf("job 61: %v", k)
	}
	if k := got[62]; k[1]["kind"] != "abandon" {
		t.Errorf("job 62: %v", k)
	}
	if k := got[64]; k[1]["order"] != 8.0 || !strings.Contains(k[1]["message"].(string), "status 137") {
		t.Errorf("job 64: %v", k)
	}
	for _, removed := eng.counts(); removed < 3; _, removed = eng.counts() {
		time.Sleep(5 * time.Millisecond)
	}
	for _, id := range []int64{61, 64} {
		for func() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.jobs[id].running }() {
			time.Sleep(5 * time.Millisecond)
		}
	}
	eng.set(func() { eng.listErr = errors.New("socket refused") })
	if err := New().ResumeSpools(); err != nil {
		t.Error(err)
	}
	r2 := New()
	r2.SetEngine(eng)
	if err := r2.ResumeSpools(); err != nil {
		t.Error(err)
	}
}

// TestRunJobImage checks the image a job runs in: the one it names, else RTE_IMAGE ; the login of
// its registry taken out of the secrets the job gets and pulled with ; an image RTE_IMAGES_ALLOWED
// does not allow refused.
func TestRunJobImage(t *testing.T) {
	env(t)
	t.Setenv("RTE_FILES", "local")
	pbs := t.TempDir()
	t.Setenv("ANSIBLE_PATH", pbs)
	t.Setenv("INVENTORY_PATH", t.TempDir())
	t.Setenv("RTE_IMAGE", "my/rte:1")
	t.Setenv("RTE_IMAGES_ALLOWED", "registry.example.com/*, my/*")
	eng := newEngine(func(c *container, w *jobstream.Writer) {
		w.Write(map[string]any{"kind": "output", "record": map[string]any{"output": string(c.header.Secrets), "order": 1}})
		w.Write(map[string]any{"kind": "end", "order": 2, "status": "success"})
	})
	r, c, conn, _ := connected(t)
	r.SetEngine(eng)
	send(t, conn, socket.Message{"t": "welcome"})
	// an image not allowed : refused, never started
	send(t, conn, socket.Message{"t": "run", "jobId": 60, "contract": socket.SocketContract, "sealed": sealed(t, 60, map[string]any{}), "image": "docker.io/evil/miner:1"})
	if got := c.next(t, "refused"); !strings.Contains(got["error"].(string), "RTE_IMAGES_ALLOWED") || got["busy"] != false {
		t.Errorf("not allowed: %v", got)
	}
	// its own image, the registry login for the pull only
	login := map[string]any{"url": "https://registry.example.com/", "user": "puller", "password": "s3cret"}
	send(t, conn, socket.Message{"t": "run", "jobId": 61, "contract": socket.SocketContract, "image": "registry.example.com/team/rte-netapp:7",
		"sealed": sealed(t, 61, map[string]any{"ansible": map[string]any{"user": "u"}, "registry": login})})
	c.next(t, "claimed")
	if out := c.next(t, "item")["item"].(map[string]any)["record"].(map[string]any)["output"]; out != `{"ansible":{"user":"u"}}` {
		t.Errorf("the job's secrets keep the registry login: %v", out)
	}
	c.next(t, "item")
	// none named : RTE_IMAGE ; a login without its registry's address : the image's own
	send(t, conn, socket.Message{"t": "run", "jobId": 62, "contract": socket.SocketContract, "sealed": sealed(t, 62, map[string]any{"registry": map[string]any{"user": "u", "password": "p"}})})
	c.next(t, "claimed")
	c.next(t, "item")
	c.next(t, "item")
	eng.mu.Lock()
	specs := append([]engine.Spec(nil), eng.specs...)
	eng.mu.Unlock()
	if len(specs) != 2 || specs[0].Image != "registry.example.com/team/rte-netapp:7" || *specs[0].Auth != (engine.Auth{ServerAddress: "registry.example.com", Username: "puller", Password: "s3cret"}) ||
		specs[1].Image != "my/rte:1" || specs[1].Auth.ServerAddress != "docker.io" {
		t.Errorf("specs %+v", specs)
	}
}

// TestRegistryLogin checks the login taken out of a job's secrets, and the registry of an image.
func TestRegistryLogin(t *testing.T) {
	for in, want := range map[string]string{
		`{"ansible":{}}`: `{"ansible":{}}`,
		`not json`:       `not json`,
		`{"registry":{"url":"","user":"","password":""},"vault":{}}`: `{"vault":{}}`,
	} {
		rest, auth := registryLogin(json.RawMessage(in))
		if string(rest) != want || auth != nil {
			t.Errorf("%s: %s %v", in, rest, auth)
		}
	}
	for image, want := range map[string]string{
		"registry.example.com/team/rte:7": "registry.example.com",
		"localhost/rte:7":                 "localhost",
		"10.0.0.5:5000/rte:7":             "10.0.0.5:5000",
		"team/rte:7":                      "docker.io",
		"rte":                             "docker.io",
	} {
		if got := registryOf(image); got != want {
			t.Errorf("%s: %s", image, got)
		}
	}
}

// ─── pause and resume ─────────────────────────────────────────────────────────

// slowStart holds a container's start until it is released.
type slowStart struct {
	*fakeEngine
	release chan struct{}
}

func (s *slowStart) Start(ctx context.Context, spec engine.Spec, stdin io.Reader) (string, error) {
	<-s.release
	return s.fakeEngine.Start(ctx, spec, stdin)
}

// TestPause checks a job's pause and resume as the controller sends them: a pause that came while
// its container started written on it once it runs, a resume written after it, who asked each said
// ; the job held paused said in the hello, kept on disk, and forgotten once it ended ; its key and
// what a resume restores in its header.
func TestPause(t *testing.T) {
	env(t)
	t.Setenv("RTE_FILES", "local")
	t.Setenv("ANSIBLE_PATH", t.TempDir())
	done := make(chan struct{})
	eng := newEngine(func(c *container, w *jobstream.Writer) {
		w.Write(map[string]any{"kind": "started", "pid": 9})
		<-done
		w.Write(map[string]any{"kind": "end", "status": "success"})
	})
	slow := &slowStart{fakeEngine: eng, release: make(chan struct{})}
	r, c, conn, _ := connected(t)
	r.SetEngine(slow)
	send(t, conn, socket.Message{"t": "welcome"})
	send(t, conn, socket.Message{"t": "run", "jobId": 71, "contract": socket.SocketContract, "sealed": sealed(t, 71, map[string]any{}),
		"resume": sealed(t, 71, map[string]any{"startAt": "t2"})})
	c.next(t, "claimed")
	send(t, conn, socket.Message{"t": "pause", "jobId": 71, "paused": true, "by": "admin"})
	for func() bool { r.mu.Lock(); defer r.mu.Unlock(); return !r.jobs[71].paused }() {
		time.Sleep(2 * time.Millisecond)
	}
	close(slow.release)
	if got := eng.sentTo(t, "c1", 1); len(got) != 1 || got[0] != string(jobstream.ControlLine(true, "admin")) {
		t.Errorf("pause %q", got)
	}
	eng.mu.Lock()
	h := eng.containers["c1"].header
	eng.mu.Unlock()
	key, _ := socket.JobKey("token-0123456789abcdef", 71)
	if !bytes.Equal(h.Key, key) || string(h.Resume) != `{"startAt":"t2"}` {
		t.Errorf("header key %x resume %s", h.Key, h.Resume)
	}
	if data, _ := os.ReadFile(pausesFile()); string(data) != `{"71":"admin"}` {
		t.Errorf("kept %s", data)
	}
	r.mu.Lock()
	sess := r.session
	r.mu.Unlock()
	r.Attach(sess)
	if p := c.next(t, "hello")["paused"].([]any); len(p) != 1 || p[0] != 71.0 {
		t.Errorf("hello paused %v", p)
	}
	send(t, conn, socket.Message{"t": "welcome"})
	send(t, conn, socket.Message{"t": "pause", "jobId": 71, "paused": true, "by": "again"})
	send(t, conn, socket.Message{"t": "pause", "jobId": 71, "paused": false, "by": "bob"})
	if got := eng.sentTo(t, "c1", 2); len(got) != 2 || got[1] != string(jobstream.ControlLine(false, "bob")) {
		t.Errorf("resume %q", got)
	}
	send(t, conn, socket.Message{"t": "pause", "jobId": 71, "paused": true, "by": strings.Repeat("x", 300)})
	for func() bool { r.mu.Lock(); defer r.mu.Unlock(); return !r.jobs[71].paused }() {
		time.Sleep(2 * time.Millisecond)
	}
	if r.jobs[71].by != strings.Repeat("x", 250) {
		t.Errorf("by %d long", len(r.jobs[71].by))
	}
	close(done)
	for func() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.jobs[71].running }() {
		time.Sleep(2 * time.Millisecond)
	}
	if data, _ := os.ReadFile(pausesFile()); string(data) != `{}` {
		t.Errorf("kept once ended %s", data)
	}
}

// TestPauseEdges checks the pauses left: a job it does not hold or no longer runs ; a pause that does not reach its container, pauses that
// cannot be kept on disk, and what an earlier start kept that is no job's.
func TestPauseEdges(t *testing.T) {
	env(t)
	r := New()
	eng := newEngine(nil)
	eng.sendErr = errors.New("its stdin is closed")
	r.SetEngine(eng)
	r.jobs[2] = &job{spool: socket.OpenSpool(os.Getenv("RTE_SPOOL_PATH"), 2), running: true, container: "k2", paused: true, by: "admin"}
	r.jobs[3] = &job{spool: socket.OpenSpool(os.Getenv("RTE_SPOOL_PATH"), 3)}
	r.mu.Lock()
	r.onPause(socket.Message{"jobId": 3.0, "paused": true})
	r.onPause(socket.Message{"jobId": 4.0, "paused": true})
	r.onPause(socket.Message{"jobId": 2.0, "paused": false})
	r.onPause(socket.Message{"jobId": 2.0, "paused": true})
	paused, by := r.jobs[2].paused, r.jobs[2].by
	r.mu.Unlock()
	if r.jobs[3].paused || !paused || by != "" {
		t.Errorf("paused %v by %q", paused, by)
	}
	if got := eng.sentTo(t, "k2", 2); len(got) != 2 {
		t.Errorf("sent %q", got)
	}
	t.Setenv("RTE_SPOOL_PATH", filepath.Join(t.TempDir(), "missing"))
	r.mu.Lock()
	r.savePauses()
	r.mu.Unlock()
	if len(loadPauses()) != 0 {
		t.Error("pauses where none were kept")
	}
	dir := t.TempDir()
	t.Setenv("RTE_SPOOL_PATH", dir)
	_ = os.WriteFile(pausesFile(), []byte(`{"x":"a","0":"b","5":"c"}`), 0o600)
	if got := loadPauses(); len(got) != 1 || got[5] != "c" {
		t.Errorf("loaded %v", got)
	}
}

// TestResumeContainersPaused checks a restart with a job held paused: held again, said in its
// hello, its pause written again on its container ; a pause kept for a job no longer there
// forgotten.
func TestResumeContainersPaused(t *testing.T) {
	env(t)
	dir := os.Getenv("RTE_SPOOL_PATH")
	wasRetry := retryLogs
	retryLogs = 5 * time.Millisecond
	defer func() { retryLogs = wasRetry }()
	socket.OpenSpool(dir, 81).Append(socket.Item{"kind": "started"})
	_ = os.WriteFile(filepath.Join(dir, "pauses.json"), []byte(`{"81":"admin","82":"gone"}`), 0o600)
	eng := newEngine(nil)
	logs := &lockedBuffer{}
	jobstream.NewWriter(logs).Write(map[string]any{"kind": "started"})
	eng.containers["k81"] = &container{logs: logs, state: engine.State{Running: true}, stopped: make(chan struct{})}
	eng.listed = []engine.Found{{ID: "k81", JobID: 81}}
	r := New()
	r.SetEngine(eng)
	if err := r.ResumeSpools(); err != nil {
		t.Fatal(err)
	}
	if got := eng.sentTo(t, "k81", 1); len(got) != 1 || got[0] != string(jobstream.ControlLine(true, "admin")) {
		t.Errorf("sent %q", got)
	}
	r.mu.Lock()
	ids := r.pausedJobs()
	r.mu.Unlock()
	if len(ids) != 1 || ids[0] != 81 {
		t.Errorf("paused %v", ids)
	}
	if data, _ := os.ReadFile(pausesFile()); string(data) != `{"81":"admin"}` {
		t.Errorf("kept %s", data)
	}
	eng.set(func() { eng.containers["k81"].state = engine.State{} })
	for func() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.jobs[81].running }() {
		time.Sleep(2 * time.Millisecond)
	}
}

// TestRunResumeRefused checks a resume that does not open for this Runner: the job refused.
func TestRunResumeRefused(t *testing.T) {
	env(t)
	_, c, conn, _ := connected(t)
	send(t, conn, socket.Message{"t": "welcome"})
	send(t, conn, socket.Message{"t": "run", "jobId": 72, "contract": socket.SocketContract, "sealed": sealed(t, 72, map[string]any{}),
		"resume": sealed(t, 73, map[string]any{"startAt": "t2"})})
	if m := c.next(t, "refused"); !strings.Contains(m["error"].(string), "do not open") {
		t.Errorf("refused %v", m)
	}
}
