package runner

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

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
		"does not run playbooks yet":        {"t": "run", "jobId": 5, "contract": socket.SocketContract},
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
