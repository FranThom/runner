package kubernetes

import (
	"context"
	"encoding/json"
	"encoding/pem"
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
	"testing/iotest"
	"time"

	"github.com/coder/websocket"

	"github.com/ansibleforms/runner/internal/engine"
)

// ─── a fake API server ────────────────────────────────────────────────────────

// fakePod is a pod of the fake API.
type fakePod struct {
	spec     map[string]any
	labels   map[string]any
	statuses []string
	seen     int
	stdin    []byte
	deadline any
}

// api is a fake Kubernetes API: the pods of one namespace, what each call did.
type api struct {
	mu       sync.Mutex
	srv      *httptest.Server
	pods     map[string]*fakePod
	n        int
	token    string
	protocol string
	// statuses are what a new pod's reads answer, one after the other, the last kept
	statuses []string
	// fail makes a call fail: its "METHOD /path" prefix, and its status and body
	fail map[string][2]string
	logs string
	// closeAttach closes the attach socket at once, and tells it closed
	closeAttach chan struct{}
	// dropToken removes the token file once a pod runs
	dropToken string
}

const running = `{"phase":"Running","initContainerStatuses":[{"name":"agent","state":{"terminated":{"exitCode":0}}}],"containerStatuses":[{"name":"job","state":{"running":{}}}]}`

// newAPI starts a fake API.
func newAPI(t *testing.T) *api {
	t.Helper()
	a := &api{pods: map[string]*fakePod{}, token: "tok", protocol: "v5.channel.k8s.io", statuses: []string{`{"phase":"Pending"}`, running}, fail: map[string][2]string{}}
	a.srv = httptest.NewTLSServer(a)
	t.Cleanup(a.srv.Close)
	return a
}

// engineOn makes an engine on a fake API.
func engineOn(t *testing.T, a *api) *Engine {
	t.Helper()
	token := filepath.Join(t.TempDir(), "token")
	_ = os.WriteFile(token, []byte(" tok\n"), 0o600)
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.srv.Certificate().Raw})
	e, err := New(Config{API: a.srv.URL + "/", TokenFile: token, CA: ca, Namespace: "jobs", Runner: "rte-test-8000", RunnerImage: "my/runner:1",
		PullSecrets: []string{"regcred"}, Env: []string{"LOG_LEVEL=debug", "ODD"}})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func (a *api) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+a.token {
		w.WriteHeader(401)
		fmt.Fprint(w, "Unauthorized")
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/namespaces/jobs/pods")
	call := r.Method + " " + path
	a.mu.Lock()
	for prefix, f := range a.fail {
		if strings.HasPrefix(call, prefix) {
			a.mu.Unlock()
			w.WriteHeader(map[string]int{"403": 403, "404": 404, "409": 409, "500": 500}[f[0]])
			fmt.Fprint(w, f[1])
			return
		}
	}
	parts := strings.Split(strings.TrimPrefix(path, "/"), "/")
	p := a.pods[parts[0]]
	if strings.HasSuffix(path, "/attach") && p != nil {
		a.mu.Unlock()
		a.attach(w, r, p)
		return
	}
	defer a.mu.Unlock()
	switch {
	case call == "POST ":
		var pod map[string]any
		_ = json.NewDecoder(r.Body).Decode(&pod)
		meta := pod["metadata"].(map[string]any)
		a.n++
		name := fmt.Sprintf("%sx%d", meta["generateName"], a.n)
		a.pods[name] = &fakePod{spec: pod["spec"].(map[string]any), labels: meta["labels"].(map[string]any), statuses: a.statuses}
		fmt.Fprintf(w, `{"metadata":{"name":%q}}`, name)
	case call == "GET ":
		var items []string
		for name, fp := range a.pods {
			if r.URL.Query().Get("labelSelector") == LabelRunner+"="+fp.labels[LabelRunner].(string) {
				labels, _ := json.Marshal(fp.labels)
				items = append(items, fmt.Sprintf(`{"metadata":{"name":%q,"labels":%s}}`, name, labels))
			}
		}
		fmt.Fprintf(w, `{"items":[%s]}`, strings.Join(items, ","))
	case p == nil:
		w.WriteHeader(404)
		fmt.Fprint(w, `{"kind":"Status","message":"pods not found","code":404}`)
	case r.Method == "GET" && len(parts) == 1:
		st := p.statuses[min(p.seen, len(p.statuses)-1)]
		p.seen++
		if st == running && a.dropToken != "" {
			os.Remove(a.dropToken)
		}
		fmt.Fprintf(w, `{"metadata":{"name":%q},"status":%s}`, parts[0], st)
	case r.Method == "GET" && parts[1] == "log":
		if r.URL.Query().Get("container") != "job" || r.URL.Query().Get("follow") != "true" {
			w.WriteHeader(400)
			return
		}
		fmt.Fprint(w, a.logs)
	case r.Method == "PATCH":
		var patch map[string]map[string]any
		_ = json.NewDecoder(r.Body).Decode(&patch)
		if r.Header.Get("Content-Type") != "application/strategic-merge-patch+json" {
			w.WriteHeader(415)
			return
		}
		p.deadline = patch["spec"]["activeDeadlineSeconds"]
		p.statuses = []string{`{"phase":"Failed","reason":"DeadlineExceeded","containerStatuses":[{"name":"job","state":{"terminated":{"exitCode":143}}}]}`}
		p.seen = 0
		fmt.Fprint(w, `{}`)
	case r.Method == "DELETE":
		if r.URL.Query().Get("gracePeriodSeconds") != "0" {
			w.WriteHeader(400)
			return
		}
		delete(a.pods, parts[0])
		fmt.Fprint(w, `{}`)
	default:
		w.WriteHeader(500)
	}
}

// attach takes a pod's attach socket: its stdin read from channel 0 until a v5 close or the
// socket's end.
func (a *api) attach(w http.ResponseWriter, r *http.Request, p *fakePod) {
	if r.URL.Query().Get("container") != "job" || r.URL.Query().Get("stdin") != "true" {
		w.WriteHeader(400)
		return
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{a.protocol}})
	if err != nil {
		return
	}
	if a.closeAttach != nil {
		conn.CloseNow()
		close(a.closeAttach)
		return
	}
	defer conn.CloseNow()
	conn.SetReadLimit(-1)
	// a status message on its error channel, as the API sends
	_ = conn.Write(r.Context(), websocket.MessageBinary, []byte{3})
	for {
		_, msg, err := conn.Read(r.Context())
		if err != nil {
			return
		}
		a.mu.Lock()
		if msg[0] == 0 {
			p.stdin = append(p.stdin, msg[1:]...)
		}
		a.mu.Unlock()
		if msg[0] == 255 {
			_ = conn.Close(websocket.StatusNormalClosure, "")
			return
		}
	}
}

// pod finds the only pod.
func (a *api) pod() (string, *fakePod) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for name, p := range a.pods {
		return name, p
	}
	return "", nil
}

// ─── the tests ────────────────────────────────────────────────────────────────

// TestInCluster checks the config of a Runner in a pod: the API, the token and the certificate
// authority of its service account ; outside a pod, or without its certificate authority.
func TestInCluster(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	if _, err := InCluster(t.TempDir()); err == nil || !strings.Contains(err.Error(), "not in a pod") {
		t.Errorf("outside a pod: %v", err)
	}
	t.Setenv("KUBERNETES_SERVICE_HOST", "fd00::1")
	t.Setenv("KUBERNETES_SERVICE_PORT", "443")
	sa := t.TempDir()
	if _, err := InCluster(sa); err == nil || !strings.Contains(err.Error(), "certificate authority cannot be read") {
		t.Errorf("no ca: %v", err)
	}
	_ = os.WriteFile(filepath.Join(sa, "ca.crt"), []byte("pem"), 0o600)
	cfg, err := InCluster(sa)
	if err != nil || cfg.API != "https://[fd00::1]:443" || cfg.TokenFile != filepath.Join(sa, "token") || string(cfg.CA) != "pem" {
		t.Errorf("config %+v %v", cfg, err)
	}
	if _, err := New(cfg); err == nil {
		t.Error("a certificate authority with no certificate")
	}
	if _, err := New(Config{API: "https://x"}); err != nil {
		t.Errorf("the host's authorities: %v", err)
	}
}

// TestStart checks a job's pod: made as its spec says (the init container copying the binary,
// the job container running it with its stdin, labels, environment, pull secrets), waited for
// until it runs, the job written whole on its stdin and closed ; on a v4 socket too.
func TestStart(t *testing.T) {
	was := pollEvery
	pollEvery = time.Millisecond
	defer func() { pollEvery = was }()
	for _, protocol := range []string{"v5.channel.k8s.io", "v4.channel.k8s.io"} {
		a := newAPI(t)
		a.protocol = protocol
		e := engineOn(t, a)
		job := strings.Repeat("the job ", 10000)
		name, err := e.Start(context.Background(), engine.Spec{JobID: 7, Image: "rte:1"}, strings.NewReader(job))
		if err != nil {
			t.Fatal(err)
		}
		if protocol == "v4.channel.k8s.io" {
			// the v4 stdin ends with the socket: the server reads it to its end
			time.Sleep(50 * time.Millisecond)
		}
		_, p := a.pod()
		a.mu.Lock()
		if !strings.HasPrefix(name, "af-job-7-") || string(p.stdin) != job {
			t.Errorf("%s: name %s, stdin %d bytes", protocol, name, len(p.stdin))
		}
		raw, _ := json.Marshal(p.spec)
		for _, want := range []string{`"restartPolicy":"Never"`, `"terminationGracePeriodSeconds":60`, `"automountServiceAccountToken":false`,
			`"imagePullSecrets":[{"name":"regcred"}]`, `"command":["cp","/usr/local/bin/ansibleforms-rte-runner","/.ansibleforms/ansibleforms-rte-runner"]`,
			`"image":"my/runner:1"`, `"image":"rte:1"`, `"command":["/.ansibleforms/ansibleforms-rte-runner","job"]`, `"stdin":true`, `"stdinOnce":true`,
			`{"name":"AF_JOB_LOGS","value":"off"}`, `"runAsNonRoot":true`, `"runAsUser":1000`, `"seccompProfile":{"type":"RuntimeDefault"}`,
			`"allowPrivilegeEscalation":false`, `"capabilities":{"drop":["ALL"]}`, `{"name":"LOG_LEVEL","value":"debug"}`, `{"name":"ODD","value":""}`, `"readOnly":true`} {
			if !strings.Contains(string(raw), want) {
				t.Errorf("%s: the pod has no %s: %s", protocol, want, raw)
			}
		}
		if p.labels[LabelJob] != "7" || p.labels[LabelRunner] != "rte-test-8000" {
			t.Errorf("labels %v", p.labels)
		}
		a.mu.Unlock()
	}
}

// TestStartFails checks what keeps a pod from starting, each said, the pod removed: a create
// refused, a pod stuck on its image, an init container failed, a pod ended, one that never runs,
// one gone, an attach refused, a token gone, a job that cannot be read or written.
func TestStartFails(t *testing.T) {
	wasPoll, wasTimeout := pollEvery, startTimeout
	pollEvery = time.Millisecond
	defer func() { pollEvery, startTimeout = wasPoll, wasTimeout }()
	waitingPull := `{"phase":"Pending","containerStatuses":[{"name":"job","state":{"waiting":{"reason":"ImagePullBackOff","message":"no such image"}}}]}`
	initFailed := `{"phase":"Pending","initContainerStatuses":[{"name":"agent","state":{"terminated":{"exitCode":127,"reason":"Error"}}}]}`
	for name, c := range map[string]struct {
		statuses []string
		fail     [2]string
		failOn   string
		timeout  time.Duration
		stdin    io.Reader
		want     string
	}{
		"a create refused":          {failOn: "POST ", fail: [2]string{"403", `{"message":"pods is forbidden"}`}, want: "pods is forbidden (403)"},
		"an image that cannot be":   {statuses: []string{waitingPull}, want: "its job container cannot start: ImagePullBackOff: no such image"},
		"an init container failed":  {statuses: []string{initFailed}, want: "its agent container ended at once (status 127, Error)"},
		"a pod that ended":          {statuses: []string{`{"phase":"Failed","reason":"Evicted"}`}, want: "ended before its job came (Failed Evicted)"},
		"a pod that never runs":     {statuses: []string{`{"phase":"Pending"}`}, timeout: 20 * time.Millisecond, want: "did not start in"},
		"a pod gone":                {failOn: "GET /af-job", fail: [2]string{"404", "plain gone"}, want: "plain gone (404)"},
		"an attach refused":         {failOn: "GET /af-job-0-x1/attach", fail: [2]string{"403", "no"}, want: "stdin cannot be attached"},
		"a job that cannot be read": {stdin: iotest.ErrReader(errors.New("broken")), want: "the job cannot be read: broken"},
	} {
		a := newAPI(t)
		e := engineOn(t, a)
		if c.statuses != nil {
			a.statuses = c.statuses
		}
		if c.failOn != "" {
			a.fail[c.failOn] = c.fail
		}
		startTimeout = time.Minute
		if c.timeout > 0 {
			startTimeout = c.timeout
		}
		if c.stdin == nil {
			c.stdin = strings.NewReader("job")
		}
		_, err := e.Start(context.Background(), engine.Spec{Image: "rte:1"}, c.stdin)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v", name, err)
		}
		delete(a.fail, c.failOn)
		if n, _ := a.pod(); n != "" {
			t.Errorf("%s: pod %s left", name, n)
		}
	}
	// the token gone once the pod runs: the attach cannot be made, nor the pod removed
	a := newAPI(t)
	e := engineOn(t, a)
	a.dropToken = e.cfg.TokenFile
	if _, err := e.Start(context.Background(), engine.Spec{Image: "rte:1"}, strings.NewReader("")); err == nil || !strings.Contains(err.Error(), "token cannot be read") {
		t.Errorf("a token gone: %v", err)
	}
	// the socket closed by the API before the job went: it cannot be written
	a = newAPI(t)
	e = engineOn(t, a)
	a.closeAttach = make(chan struct{})
	closed := a.closeAttach
	stdin := readerFunc(func(p []byte) (int, error) {
		<-closed
		time.Sleep(50 * time.Millisecond)
		return copy(p, "job"), nil
	})
	if _, err := e.Start(context.Background(), engine.Spec{Image: "rte:1"}, stdin); err == nil || !strings.Contains(err.Error(), "cannot be written to its pod") {
		t.Errorf("a socket closed: %v", err)
	}
}

// readerFunc is a reader from a function.
type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// TestCalls checks the calls that do not reach or are refused: an address that is none, an API
// gone, no token, and a refusal that is no Status.
func TestCalls(t *testing.T) {
	a := newAPI(t)
	e := engineOn(t, a)
	ctx := context.Background()
	bad := *e
	bad.cfg.API = "https://[::1"
	if _, err := bad.State(ctx, "p"); err == nil {
		t.Error("an address that is none")
	}
	none := *e
	none.cfg.TokenFile = ""
	if _, err := none.List(ctx); err == nil || !strings.Contains(err.Error(), "Unauthorized (401)") {
		t.Errorf("no token: %v", err)
	}
	gone := *e
	gone.cfg.TokenFile = filepath.Join(t.TempDir(), "none")
	if _, err := gone.Logs(ctx, "p"); err == nil || !strings.Contains(err.Error(), "token cannot be read") {
		t.Errorf("a token that cannot be read: %v", err)
	}
	a.srv.Close()
	if err := e.Stop(ctx, "p"); err == nil {
		t.Error("an API gone")
	}
}

// TestFollow checks a pod's logs, its state while it runs and once stopped (its active deadline
// lowered, its exit code read), its removal (once, then of one gone, then refused), and the
// Runner's pods listed by their labels.
func TestFollow(t *testing.T) {
	wasPoll := pollEvery
	pollEvery = time.Millisecond
	defer func() { pollEvery = wasPoll }()
	a := newAPI(t)
	e := engineOn(t, a)
	ctx := context.Background()
	name, err := e.Start(ctx, engine.Spec{JobID: 31, Image: "rte:1"}, strings.NewReader(""))
	if err != nil {
		t.Fatal(err)
	}
	a.logs = "line 1\nline 2\n"
	rc, err := e.Logs(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if data, _ := io.ReadAll(rc); string(data) != a.logs {
		t.Errorf("logs %q", data)
	}
	rc.Close()
	if st, err := e.State(ctx, name); err != nil || !st.Running {
		t.Errorf("running: %v %v", st, err)
	}
	a.mu.Lock()
	a.pods["odd"] = &fakePod{labels: map[string]any{LabelRunner: "rte-test-8000", LabelJob: "x"}, statuses: []string{running}}
	a.pods["other"] = &fakePod{labels: map[string]any{LabelRunner: "rte-other-8000", LabelJob: "32"}, statuses: []string{running}}
	a.mu.Unlock()
	if found, err := e.List(ctx); err != nil || len(found) != 1 || found[0].ID != name || found[0].JobID != 31 {
		t.Errorf("listed %v %v", found, err)
	}
	if err := e.Stop(ctx, name); err != nil {
		t.Fatal(err)
	}
	if st, _ := e.State(ctx, name); st.Running || st.ExitCode != 143 {
		t.Errorf("stopped: %v", st)
	}
	a.mu.Lock()
	if d := a.pods[name].deadline; d != 1.0 {
		t.Errorf("deadline %v", d)
	}
	a.mu.Unlock()
	if err := e.Remove(ctx, name); err != nil {
		t.Fatal(err)
	}
	if err := e.Remove(ctx, name); err != nil {
		t.Errorf("gone already: %v", err)
	}
	if _, err := e.State(ctx, name); err == nil {
		t.Error("the state of one gone")
	}
	if _, err := e.Logs(ctx, name); err == nil {
		t.Error("the logs of one gone")
	}
	a.fail["DELETE"] = [2]string{"409", `{"message":"conflict"}`}
	if err := e.Remove(ctx, "odd"); err == nil || !strings.Contains(err.Error(), "conflict (409)") {
		t.Errorf("a removal refused: %v", err)
	}
	a.fail["GET "] = [2]string{"500", "busy"}
	if _, err := e.List(ctx); err == nil {
		t.Error("a list refused")
	}
}

// TestLabelValue checks a label's value: letters, digits, dashes, dots and underscores, a letter
// or a digit at each end, at most 63, a long one cut with a hash.
func TestLabelValue(t *testing.T) {
	if v := labelValue("rte-my host_1.x-8000"); v != "rte-my-host_1.x-8000" {
		t.Errorf("%s", v)
	}
	long := labelValue("rte-" + strings.Repeat("a", 80) + "-8000")
	if len(long) != 63 || long != labelValue("rte-"+strings.Repeat("a", 80)+"-8000") || long == labelValue("rte-"+strings.Repeat("a", 80)+"-8001") {
		t.Errorf("long %s", long)
	}
	if v := labelValue("-x-"); v != "x" {
		t.Errorf("%s", v)
	}
}
