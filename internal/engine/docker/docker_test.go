package docker

import (
	"archive/tar"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/ansibleforms/runner/internal/engine"
)

// ─── a fake host ──────────────────────────────────────────────────────────────

// box is a container of the fake host.
type box struct {
	create  map[string]any
	agent   []byte
	stdin   []byte
	running bool
	exit    int
	stopped bool
	// mounts are what its inspection lists (the Runner's own container)
	mounts []map[string]string
	// controls are the control lines its execs were given
	controls []string
}

// host is a fake Docker host on a unix socket: images, containers, and what each call did.
type host struct {
	mu     sync.Mutex
	socket string
	images map[string]bool
	boxes  map[string]*box
	n      int
	// fail makes a call fail: its "METHOD /path" prefix, and what it answers
	fail map[string]func(w http.ResponseWriter)
	// logs is what a container's logs answer
	logs []byte
	// vanish removes the socket once a container's binary is copied in
	vanish bool
	// auths are the registry logins the pulls came with, by image
	auths map[string]string
	// execs are the commands of the execs made, by their id
	execs map[string][]any
	// onCreate is called as a container is created
	onCreate func()
}

// newHost starts a fake host.
func newHost(t *testing.T) *host {
	t.Helper()
	h := &host{socket: filepath.Join(t.TempDir(), "docker.sock"), images: map[string]bool{}, boxes: map[string]*box{}, fail: map[string]func(http.ResponseWriter){}}
	l, err := net.Listen("unix", h.socket)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: h}
	go srv.Serve(l)
	t.Cleanup(func() { srv.Close() })
	return h
}

// frame frames a stream's bytes as the host does.
func frame(stream byte, data string) []byte {
	head := make([]byte, 8)
	head[0] = stream
	binary.BigEndian.PutUint32(head[4:], uint32(len(data)))
	return append(head, data...)
}

// answer answers a refusal as the host does.
func answer(status int, message string) func(w http.ResponseWriter) {
	return func(w http.ResponseWriter) {
		w.WriteHeader(status)
		fmt.Fprintf(w, `{"message":%q}`, message)
	}
}

func (h *host) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	defer h.mu.Unlock()
	path := strings.TrimPrefix(r.URL.Path, "/v1.41")
	call := r.Method + " " + path
	for prefix, f := range h.fail {
		if strings.HasPrefix(call, prefix) {
			f(w)
			return
		}
	}
	parts := strings.Split(strings.TrimPrefix(path, "/containers/"), "/")
	b := h.boxes[parts[0]]
	switch {
	case r.Method == "GET" && strings.HasPrefix(path, "/images/"):
		if !h.images[strings.TrimSuffix(strings.TrimPrefix(path, "/images/"), "/json")] {
			answer(404, "No such image")(w)
			return
		}
		fmt.Fprint(w, `{}`)
	case call == "POST /images/create":
		image := r.URL.Query().Get("fromImage")
		if a := r.Header.Get("X-Registry-Auth"); a != "" {
			if h.auths == nil {
				h.auths = map[string]string{}
			}
			h.auths[image] = a
		}
		fmt.Fprintln(w, `{"status":"Pulling"}`)
		if strings.Contains(image, "denied") {
			fmt.Fprintln(w, `{"error":"denied"}`)
			return
		}
		if strings.Contains(image, "garbled") {
			fmt.Fprint(w, `{"status":`)
			return
		}
		h.images[image] = true
	case call == "GET /containers/json":
		var filters map[string][]string
		_ = json.Unmarshal([]byte(r.URL.Query().Get("filters")), &filters)
		if r.URL.Query().Get("all") != "1" || len(filters["label"]) != 1 {
			answer(400, "listed wrong")(w)
			return
		}
		var list []map[string]any
		for id, bx := range h.boxes {
			labels := bx.create["Labels"].(map[string]any)
			if filters["label"][0] == LabelRunner+"="+labels[LabelRunner].(string) {
				list = append(list, map[string]any{"Id": id, "Labels": labels})
			}
		}
		json.NewEncoder(w).Encode(list)
	case call == "POST /containers/create":
		h.n++
		id := fmt.Sprintf("c%d", h.n)
		bx := &box{}
		_ = json.NewDecoder(r.Body).Decode(&bx.create)
		h.boxes[id] = bx
		if h.onCreate != nil {
			h.onCreate()
		}
		fmt.Fprintf(w, `{"Id":%q}`, id)
	case strings.HasPrefix(path, "/exec/"):
		id, what, _ := strings.Cut(strings.TrimPrefix(path, "/exec/"), "/")
		cmd := h.execs[id]
		failed := strings.Contains(cmd[2].(string), "fail")
		switch {
		case what == "start" && r.Method == "POST":
			if failed {
				w.Write(frame(1, "the job does not read its control pipe\n"))
			}
		case what == "json":
			fmt.Fprintf(w, `{"ExitCode":%d}`, map[bool]int{true: 1}[failed])
		}
	case b == nil:
		answer(404, "No such container")(w)
	case len(parts) == 2 && parts[1] == "archive":
		tr := tar.NewReader(r.Body)
		for {
			hdr, err := tr.Next()
			if err != nil {
				break
			}
			if hdr.Name == ".ansibleforms/ansibleforms-rte-runner" && hdr.Mode == 0o755 {
				b.agent, _ = io.ReadAll(tr)
			}
		}
		if h.vanish {
			os.Remove(h.socket)
		}
	case len(parts) == 2 && parts[1] == "attach":
		conn, buf, _ := w.(http.Hijacker).Hijack()
		go func() {
			defer conn.Close()
			if b.create["Labels"].(map[string]any)[LabelJob] == "13" {
				return
			}
			fmt.Fprint(buf, "HTTP/1.1 101 UPGRADED\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n")
			buf.Flush()
			data, _ := io.ReadAll(buf)
			h.mu.Lock()
			b.stdin = data
			h.mu.Unlock()
		}()
	case len(parts) == 2 && parts[1] == "exec":
		var exec map[string]any
		_ = json.NewDecoder(r.Body).Decode(&exec)
		h.n++
		id := fmt.Sprintf("e%d", h.n)
		if h.execs == nil {
			h.execs = map[string][]any{}
		}
		h.execs[id] = exec["Cmd"].([]any)
		b.controls = append(b.controls, exec["Cmd"].([]any)[2].(string))
		fmt.Fprintf(w, `{"Id":%q}`, id)
	case len(parts) == 2 && parts[1] == "start":
		b.running = true
		w.WriteHeader(204)
	case len(parts) == 2 && parts[1] == "logs":
		if r.URL.Query().Get("follow") != "1" || r.URL.Query().Get("stdout") != "1" {
			answer(400, "logs asked wrong")(w)
			return
		}
		w.Write(h.logs)
	case len(parts) == 2 && parts[1] == "json":
		mounts, _ := json.Marshal(b.mounts)
		fmt.Fprintf(w, `{"State":{"Running":%t,"ExitCode":%d},"Mounts":%s}`, b.running, b.exit, mounts)
	case len(parts) == 2 && parts[1] == "stop":
		if !b.running {
			w.WriteHeader(304)
			return
		}
		b.running, b.stopped, b.exit = false, true, 143
		w.WriteHeader(204)
	case r.Method == "DELETE" && len(parts) == 1:
		delete(h.boxes, parts[0])
		w.WriteHeader(204)
	default:
		answer(500, "not faked: "+call)(w)
	}
}

// engineOn makes an engine on a fake host, its binary a small file.
func engineOn(t *testing.T, h *host) *Engine {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "runner")
	_ = os.WriteFile(bin, []byte("ELF the runner"), 0o755)
	return New(h.socket, "rte-test-8000", bin, []string{"LOG_LEVEL=debug"})
}

// ─── the tests ────────────────────────────────────────────────────────────────

// TestStart checks a job's container: its image pulled once, created with the Runner's binary as
// its entrypoint, its labels and environment, the binary copied in, the job written whole on its
// stdin, and started.
func TestStart(t *testing.T) {
	h := newHost(t)
	e := engineOn(t, h)
	e.Binds = []string{"/srv/roles:/etc/ansible/roles:ro"}
	ctx := context.Background()
	id, err := e.Start(ctx, engine.Spec{JobID: 7, Image: "ghcr.io/x/rte:7"}, strings.NewReader("the job"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Start(ctx, engine.Spec{JobID: 8, Image: "ghcr.io/x/rte:7"}, strings.NewReader("")); err != nil {
		t.Fatal(err)
	}
	h.mu.Lock()
	b := h.boxes[id]
	h.mu.Unlock()
	for i := 0; i < 200 && func() bool { h.mu.Lock(); defer h.mu.Unlock(); return b.stdin == nil }(); i++ {
		time.Sleep(5 * time.Millisecond)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	c := b.create
	if c["Image"] != "ghcr.io/x/rte:7" || c["Entrypoint"].([]any)[0] != AgentPath || c["Cmd"].([]any)[0] != "job" || c["Env"].([]any)[0] != "LOG_LEVEL=debug" ||
		c["Labels"].(map[string]any)[LabelJob] != "7" || c["Labels"].(map[string]any)[LabelRunner] != "rte-test-8000" || c["OpenStdin"] != true || c["StdinOnce"] != true ||
		c["HostConfig"].(map[string]any)["Binds"].([]any)[0] != "/srv/roles:/etc/ansible/roles:ro" {
		t.Errorf("created %v", c)
	}
	if string(b.agent) != "ELF the runner" || string(b.stdin) != "the job" || !b.running {
		t.Errorf("agent %q stdin %q running %t", b.agent, b.stdin, b.running)
	}
	if !h.images["ghcr.io/x/rte:7"] {
		t.Error("the image is pulled")
	}
	if len(h.auths) != 0 {
		t.Errorf("a public image is pulled without a login: %v", h.auths)
	}
}

// TestSend checks a control handed to a running container's job: the Runner's control command
// run by an exec, its line as its argument ; a command that fails said with what it said, an
// exec that cannot be made or started, or inspected, said.
func TestSend(t *testing.T) {
	h := newHost(t)
	e := engineOn(t, h)
	ctx := context.Background()
	h.images["rte:7"] = true
	id, err := e.Start(ctx, engine.Spec{JobID: 7, Image: "rte:7"}, strings.NewReader("the job"))
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Send(ctx, id, []byte(`{"t":"pause"}`+"\n")); err != nil {
		t.Fatal(err)
	}
	h.mu.Lock()
	cmd := h.execs["e2"]
	h.mu.Unlock()
	if len(cmd) != 3 || cmd[0] != AgentPath || cmd[1] != "control" || cmd[2] != `{"t":"pause"}` {
		t.Errorf("exec %v", cmd)
	}
	if err := e.Send(ctx, id, []byte("fail")); err == nil || err.Error() != "its control command ended with status 1: the job does not read its control pipe" {
		t.Errorf("a control that failed: %v", err)
	}
	for _, call := range []string{"POST /containers/" + id + "/exec", "POST /exec/", "GET /exec/"} {
		h.mu.Lock()
		h.fail = map[string]func(http.ResponseWriter){call: answer(500, "engine down")}
		h.mu.Unlock()
		if err := e.Send(ctx, id, []byte("x")); err == nil || !strings.Contains(err.Error(), "engine down") {
			t.Errorf("%s refused: %v", call, err)
		}
	}
}

// TestStartPrivate checks an image of a private registry: pulled with the job's registry login,
// sent as the engine's X-Registry-Auth (JSON, base64url).
func TestStartPrivate(t *testing.T) {
	h := newHost(t)
	e := engineOn(t, h)
	auth := &engine.Auth{ServerAddress: "registry.example.com", Username: "puller", Password: "s3cret"}
	if _, err := e.Start(context.Background(), engine.Spec{JobID: 9, Image: "registry.example.com/team/rte:7", Auth: auth}, strings.NewReader("")); err != nil {
		t.Fatal(err)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	raw, err := base64.URLEncoding.DecodeString(h.auths["registry.example.com/team/rte:7"])
	if err != nil || string(raw) != `{"serveraddress":"registry.example.com","username":"puller","password":"s3cret"}` {
		t.Errorf("auth %q %v", raw, err)
	}
}

// TestStartFails checks what keeps a container from starting, each said ; a container created
// and not started removed.
func TestStartFails(t *testing.T) {
	ctx := context.Background()
	for name, c := range map[string]struct {
		image string
		fail  string
		job   int64
		stdin io.Reader
		want  string
	}{
		"an image that is no name":  {image: "x\n", want: "invalid control character"},
		"a pull refused":            {image: "denied:1", want: "cannot be pulled: denied"},
		"a pull garbled":            {image: "garbled:1", want: "unexpected EOF"},
		"pulls refused":             {image: "missing:1", fail: "POST /images/create", want: "registry down (500)"},
		"a create refused":          {fail: "POST /containers/create", want: "registry down (500)"},
		"a copy refused":            {fail: "PUT /containers/c1/archive", want: "registry down (500)"},
		"an attach refused":         {fail: "POST /containers/c1/attach", want: "registry down (500)"},
		"an attach with no answer":  {job: 13, want: "EOF"},
		"a start refused":           {fail: "POST /containers/c1/start", want: "registry down (500)"},
		"a job that cannot be read": {stdin: iotest.ErrReader(errors.New("broken pipe")), want: "cannot be written to its container: broken pipe"},
		"a refusal that is no JSON": {fail: "POST /containers/create", want: "plain words (502)"},
	} {
		h := newHost(t)
		e := engineOn(t, h)
		if c.image == "" {
			c.image = "rte:1"
			h.images["rte:1"] = true
		}
		if c.fail != "" {
			h.fail[c.fail] = answer(500, "registry down")
			if strings.HasSuffix(name, "no JSON") {
				h.fail[c.fail] = func(w http.ResponseWriter) { w.WriteHeader(502); fmt.Fprint(w, " plain words ") }
			}
		}
		if c.stdin == nil {
			c.stdin = strings.NewReader("job")
		}
		_, err := e.Start(ctx, engine.Spec{JobID: c.job, Image: c.image}, c.stdin)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v", name, err)
		}
		h.mu.Lock()
		if len(h.boxes) != 0 {
			t.Errorf("%s: containers left %v", name, h.boxes)
		}
		h.mu.Unlock()
	}
	h := newHost(t)
	e := engineOn(t, h)
	h.images["rte:1"] = true
	e.binary = filepath.Join(t.TempDir(), "none")
	if _, err := e.Start(ctx, engine.Spec{Image: "rte:1"}, strings.NewReader("")); err == nil || !strings.Contains(err.Error(), "binary cannot be read") {
		t.Errorf("no binary: %v", err)
	}
	e = New(filepath.Join(t.TempDir(), "none.sock"), "r", "", nil)
	if _, err := e.Start(ctx, engine.Spec{Image: "rte:1"}, strings.NewReader("")); err == nil || !strings.Contains(err.Error(), "no such file") {
		t.Errorf("no host: %v", err)
	}
	h = newHost(t)
	e = engineOn(t, h)
	h.images["rte:1"] = true
	h.vanish = true
	if _, err := e.Start(ctx, engine.Spec{Image: "rte:1"}, strings.NewReader("")); err == nil || !strings.Contains(err.Error(), "no such file") {
		t.Errorf("a host gone before the attach: %v", err)
	}
	// cancelled while it is created: the container still known, and removed
	h = newHost(t)
	e = engineOn(t, h)
	h.images["rte:1"] = true
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	h.onCreate = cancel
	if _, err := e.Start(cctx, engine.Spec{Image: "rte:1"}, strings.NewReader("")); err == nil || !strings.Contains(err.Error(), "context canceled") {
		t.Errorf("cancelled while created: %v", err)
	}
	h.mu.Lock()
	if len(h.boxes) != 0 || h.n != 1 {
		t.Errorf("cancelled while created: containers left %v, %d created", h.boxes, h.n)
	}
	h.mu.Unlock()
}

// TestLogs checks a container's stdout read out of the host's frames: its stderr skipped, a frame
// read in small parts, a stream that ends inside a frame or its head.
func TestLogs(t *testing.T) {
	h := newHost(t)
	e := engineOn(t, h)
	ctx := context.Background()
	h.images["rte:1"] = true
	id, _ := e.Start(ctx, engine.Spec{Image: "rte:1"}, strings.NewReader(""))
	read := func(logs []byte) (string, error) {
		h.mu.Lock()
		h.logs = logs
		h.mu.Unlock()
		rc, err := e.Logs(ctx, id)
		if err != nil {
			return "", err
		}
		defer rc.Close()
		data, err := io.ReadAll(iotest.OneByteReader(rc))
		return string(data), err
	}
	stream := append(append(frame(2, "noise\n"), frame(1, "line 1\n")...), frame(1, "line 2\n")...)
	if out, err := read(stream); out != "line 1\nline 2\n" || err != nil {
		t.Errorf("logs %q %v", out, err)
	}
	h.mu.Lock()
	h.logs = stream
	h.mu.Unlock()
	rc, _ := e.Logs(ctx, id)
	if data, err := io.ReadAll(rc); string(data) != "line 1\nline 2\n" || err != nil {
		t.Errorf("read whole: %q %v", data, err)
	}
	rc.Close()
	if out, err := read(append(frame(1, "a"), 1, 0, 0)); out != "a" || err != nil {
		t.Errorf("a head cut: %q %v", out, err)
	}
	if out, err := read(frame(1, "abc")[:10]); out != "ab" || err != io.ErrUnexpectedEOF {
		t.Errorf("a frame cut: %q %v", out, err)
	}
	if out, err := read(frame(2, "abc")[:10]); out != "" || err != nil {
		t.Errorf("a stderr frame cut: %q %v", out, err)
	}
	if _, err := e.Logs(ctx, "gone"); err == nil || !strings.Contains(err.Error(), "No such container (404)") {
		t.Errorf("no container: %v", err)
	}
}

// TestStateStopRemove checks a container's state, its stop (once, then a stop of one stopped
// already), and its removal (once, then of one gone).
func TestStateStopRemove(t *testing.T) {
	h := newHost(t)
	e := engineOn(t, h)
	ctx := context.Background()
	h.images["rte:1"] = true
	id, _ := e.Start(ctx, engine.Spec{Image: "rte:1"}, strings.NewReader(""))
	if st, err := e.State(ctx, id); err != nil || !st.Running {
		t.Errorf("running: %v %v", st, err)
	}
	if err := e.Stop(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := e.Stop(ctx, id); err != nil {
		t.Errorf("stopped already: %v", err)
	}
	if st, _ := e.State(ctx, id); st.Running || st.ExitCode != 143 {
		t.Errorf("stopped: %v", st)
	}
	if err := e.Remove(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := e.Remove(ctx, id); err != nil {
		t.Errorf("gone already: %v", err)
	}
	if _, err := e.State(ctx, id); err == nil {
		t.Error("the state of one gone")
	}
	h.fail["DELETE"] = answer(409, "removal in progress")
	if err := e.Remove(ctx, "c9"); err == nil || !strings.Contains(err.Error(), "removal in progress (409)") {
		t.Errorf("a removal refused: %v", err)
	}
}

// TestList checks the Runner's jobs' containers found by their labels: another Runner's left out,
// one without a job's number left out ; a list refused.
func TestList(t *testing.T) {
	h := newHost(t)
	e := engineOn(t, h)
	ctx := context.Background()
	h.images["rte:1"] = true
	id, _ := e.Start(ctx, engine.Spec{JobID: 21, Image: "rte:1"}, strings.NewReader(""))
	h.mu.Lock()
	h.boxes["other"] = &box{create: map[string]any{"Labels": map[string]any{LabelRunner: "rte-other-8000", LabelJob: "22"}}}
	h.boxes["odd"] = &box{create: map[string]any{"Labels": map[string]any{LabelRunner: "rte-test-8000", LabelJob: "x"}}}
	h.mu.Unlock()
	found, err := e.List(ctx)
	if err != nil || len(found) != 1 || found[0].ID != id || found[0].JobID != 21 {
		t.Errorf("found %v %v", found, err)
	}
	h.fail["GET /containers/json"] = answer(500, "busy")
	if _, err := e.List(ctx); err == nil {
		t.Error("a list refused")
	}
}

// TestResolve checks the binds' sources are the Runner's own paths: translated through its own
// container's mounts (the longest one that holds them) when it runs in one, kept as they are
// when it does not, or cannot tell.
func TestResolve(t *testing.T) {
	h := newHost(t)
	e := engineOn(t, h)
	ctx := context.Background()
	binds := []string{"/app/dist/persistent/python:/py:ro", "/app/dist/persistent/ssh:/home/node/.ssh:ro", "/etc/x:/y:rw", "/app/dist/persistentX:/z:ro"}
	was, wasInfo := hostname, mountinfo
	defer func() { hostname, mountinfo = was, wasInfo }()
	mountinfo = filepath.Join(t.TempDir(), "mountinfo")
	hostname = func() (string, error) { return "", errors.New("no name") }
	if got := e.resolve(ctx, binds); strings.Join(got, ",") != strings.Join(binds, ",") {
		t.Errorf("no host name: %v", got)
	}
	hostname = func() (string, error) { return "self", nil }
	if got := e.resolve(ctx, binds); strings.Join(got, ",") != strings.Join(binds, ",") {
		t.Errorf("not in a container: %v", got)
	}
	if got := e.resolve(ctx, nil); got != nil {
		t.Errorf("none: %v", got)
	}
	h.mu.Lock()
	h.boxes["self"] = &box{mounts: []map[string]string{
		{"Source": "/srv/af/data", "Destination": "/app/dist/persistent"},
		{"Source": "/srv/af/ssh", "Destination": "/app/dist/persistent/ssh"},
	}}
	h.mu.Unlock()
	want := "/srv/af/data/python:/py:ro,/srv/af/ssh:/home/node/.ssh:ro,/etc/x:/y:rw,/app/dist/persistentX:/z:ro"
	if got := e.resolve(ctx, binds); strings.Join(got, ",") != want {
		t.Errorf("in a container: %v", got)
	}
	// the host's own name (network_mode: host): the id in its mounts finds it
	id := strings.Repeat("ab", 32)
	h.mu.Lock()
	h.boxes[id] = h.boxes["self"]
	delete(h.boxes, "self")
	h.mu.Unlock()
	hostname = func() (string, error) { return "the-host", nil }
	_ = os.WriteFile(mountinfo, []byte("1 2 8:48 /var/lib/docker/containers/"+id+"/hostname /etc/hostname rw - ext4 /dev/sdd rw\n"), 0o644)
	if got := e.resolve(ctx, binds); strings.Join(got, ",") != want {
		t.Errorf("by its mounts: %v", got)
	}
	// a first start cancelled: the binds resolved still, for the next ones
	e = engineOn(t, h)
	e.Binds = binds
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := e.Start(cancelled, engine.Spec{Image: "rte:1"}, strings.NewReader("")); err == nil {
		t.Error("a start cancelled: started")
	}
	h.mu.Lock()
	h.images["rte:1"] = true
	h.mu.Unlock()
	id, err := e.Start(ctx, engine.Spec{Image: "rte:1"}, strings.NewReader(""))
	if err != nil {
		t.Fatal(err)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	got := []string{}
	for _, b := range h.boxes[id].create["HostConfig"].(map[string]any)["Binds"].([]any) {
		got = append(got, b.(string))
	}
	if strings.Join(got, ",") != want {
		t.Errorf("after a start cancelled: %v", got)
	}
}
