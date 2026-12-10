package kubernetes

import (
	"bytes"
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
	"github.com/ansibleforms/runner/internal/logger"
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
	// failTimes makes a fail of the same prefix last that many calls only, then lets them through
	failTimes map[string]int
	logs      string
	// closeAttach closes the attach socket at once, and tells it closed
	closeAttach chan struct{}
	// dropToken removes the token file once a pod runs
	dropToken string
	// raw are answers given as they are, by their "METHOD /path": the Runner's own pod
	// (GET /<name>), a claim (GET /persistentvolumeclaims/<name>)
	raw map[string]string
	// calls counts the calls, by their "METHOD /path"
	calls map[string]int
	// onCreate is called as a pod is created
	onCreate func()
}

const running = `{"phase":"Running","initContainerStatuses":[{"name":"agent","state":{"terminated":{"exitCode":0}}}],"containerStatuses":[{"name":"job","state":{"running":{}}}]}`

// newAPI starts a fake API.
func newAPI(t *testing.T) *api {
	t.Helper()
	a := &api{pods: map[string]*fakePod{}, token: "tok", protocol: "v5.channel.k8s.io", statuses: []string{`{"phase":"Pending"}`, running}, fail: map[string][2]string{},
		failTimes: map[string]int{}, raw: map[string]string{}, calls: map[string]int{}}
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
	// a pod's path without its /pods, any other resource's with its own
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/namespaces/jobs")
	path = strings.TrimPrefix(path, "/pods")
	call := r.Method + " " + path
	a.mu.Lock()
	a.calls[call]++
	if raw, ok := a.raw[call]; ok {
		a.mu.Unlock()
		fmt.Fprint(w, raw)
		return
	}
	for prefix, f := range a.fail {
		if strings.HasPrefix(call, prefix) {
			if left, ok := a.failTimes[prefix]; ok {
				a.failTimes[prefix] = left - 1
				if left <= 1 {
					delete(a.fail, prefix)
					delete(a.failTimes, prefix)
				}
			}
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
		if a.onCreate != nil {
			a.onCreate()
		}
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
			`"image":"my/runner:1"`, `"image":"rte:1"`, `"command":["/.ansibleforms/ansibleforms-rte-runner","job"]`, `"stdin":true`, `"stdinOnce":false`,
			`{"name":"AF_JOB_LOGS","value":"off"}`, `"runAsNonRoot":true`, `"runAsUser":1000`, `"seccompProfile":{"type":"RuntimeDefault"}`,
			`"allowPrivilegeEscalation":false`, `"capabilities":{"drop":["ALL"]}`, `{"name":"LOG_LEVEL","value":"debug"}`, `{"name":"ODD","value":""}`, `"readOnly":true`,
			`"volumes":[{"emptyDir":{},"name":"agent"}]`} {
			if !strings.Contains(string(raw), want) {
				t.Errorf("%s: the pod has no %s: %s", protocol, want, raw)
			}
		}
		// without RTE_JOB_MOUNTS nor the jobs' placing: no volume of the Runner's, no node, no fsGroup
		for _, unwanted := range []string{`"affinity"`, `"fsGroup"`, `"shared-`, `"nodeSelector"`, `"tolerations"`, `"priorityClassName"`, `"resources"`} {
			if strings.Contains(string(raw), unwanted) {
				t.Errorf("%s: the pod has %s: %s", protocol, unwanted, raw)
			}
		}
		if p.labels[LabelJob] != "7" || p.labels[LabelRunner] != "rte-test-8000" {
			t.Errorf("labels %v", p.labels)
		}
		a.mu.Unlock()
		// a control after the job, through an attach of its own
		if err := e.Send(context.Background(), name, []byte("pause\n")); err != nil {
			t.Fatal(err)
		}
		if protocol == "v4.channel.k8s.io" {
			time.Sleep(50 * time.Millisecond)
		}
		a.mu.Lock()
		if !strings.HasSuffix(string(p.stdin), job+"pause\n") {
			t.Errorf("%s: no control after the job: %q", protocol, string(p.stdin)[len(p.stdin)-20:])
		}
		a.mu.Unlock()
	}
}

// TestStartFails checks what keeps a pod from starting, each said, the pod removed: a create
// refused, a pod stuck on its image, an init container failed, a pod ended, one that never runs,
// one the scheduler places nowhere, one gone, an attach refused, a token gone, a job that cannot
// be read or written.
func TestStartFails(t *testing.T) {
	wasPoll, wasTimeout := pollEvery, startTimeout
	pollEvery = time.Millisecond
	defer func() { pollEvery, startTimeout = wasPoll, wasTimeout }()
	waitingPull := `{"phase":"Pending","containerStatuses":[{"name":"job","state":{"waiting":{"reason":"ImagePullBackOff","message":"no such image"}}}]}`
	initFailed := `{"phase":"Pending","initContainerStatuses":[{"name":"agent","state":{"terminated":{"exitCode":127,"reason":"Error"}}}]}`
	noNode := "0/3 nodes are available: 3 node(s) didn't match Pod's node affinity/selector."
	unschedulable := `{"phase":"Pending","conditions":[{"type":"PodScheduled","status":"False","reason":"Unschedulable","message":"` + noNode + `"}]}`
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
		"a pod placed nowhere":      {statuses: []string{unschedulable}, timeout: 20 * time.Millisecond, want: "did not start in 20ms: Unschedulable: " + noNode},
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

// attachCalls counts the attaches of the first pod a fake API made.
func attachCalls(a *api) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.calls["GET /af-job-0-x1/attach"]
}

// retrying makes an engine on a new fake API whose attach is tried again for retry, at most
// backoff apart.
func retrying(t *testing.T, retry, backoff time.Duration) (*api, *Engine) {
	t.Helper()
	a := newAPI(t)
	e := engineOn(t, a)
	e.cfg.AttachRetry, e.cfg.AttachBackoffMax = retry, backoff
	return a, e
}

// TestAttachRetried checks an attach the API answers 5xx, as it does while a new node's kubelet
// has no serving certificate yet: tried again until it opens, the job sent whole ; given up after
// AttachRetry, a last try at its end, or once the job container ended, the pod removed ; a
// refusal (4xx) not tried again ; 0 a single try ; a control tried again too.
func TestAttachRetried(t *testing.T) {
	wasPoll, wasFirst := pollEvery, attachFirstWait
	pollEvery, attachFirstWait = time.Millisecond, time.Millisecond
	defer func() { pollEvery, attachFirstWait = wasPoll, wasFirst }()
	attach := "GET /af-job-0-x1/attach"
	job := strings.Repeat("the job ", 10000)

	// answered 500 twice, then opened: the whole job written on the third, the first try again
	// and the attach logged
	a, e := retrying(t, time.Minute, 4*time.Millisecond)
	a.fail[attach], a.failTimes[attach] = [2]string{"500", "tls: internal error"}, 2
	var logged bytes.Buffer
	logger.Redirect(&logged)
	name, err := e.Start(context.Background(), engine.Spec{Image: "rte:1"}, strings.NewReader(job))
	logger.Redirect(nil)
	if err != nil {
		t.Fatal(err)
	}
	if l := logged.String(); strings.Count(l, "\n") != 2 ||
		!strings.Contains(l, "the attach of pod af-job-0-x1 failed (failed to WebSocket dial: expected handshake response status code 101 but got 500: tls: internal error): tried again for up to 1m0s") ||
		!strings.Contains(l, "pod af-job-0-x1 attached after 3 tries in ") {
		t.Errorf("after 500s, logged: %s", l)
	}
	_, p := a.pod()
	a.mu.Lock()
	if string(p.stdin) != job {
		t.Errorf("after 500s: stdin %d bytes, want %d", len(p.stdin), len(job))
	}
	a.mu.Unlock()
	if n := attachCalls(a); n != 3 {
		t.Errorf("after 500s: %d attaches, want 3", n)
	}

	// a control (pause, resume) answered 500 once, then written
	a.fail["GET /"+name+"/attach"], a.failTimes["GET /"+name+"/attach"] = [2]string{"500", "tls: internal error"}, 1
	if err := e.Send(context.Background(), name, []byte("pause\n")); err != nil {
		t.Fatal(err)
	}
	a.mu.Lock()
	if !strings.HasSuffix(string(p.stdin), job+"pause\n") {
		t.Errorf("a control after a 500: no control after the job")
	}
	a.mu.Unlock()
	if n := attachCalls(a); n != 5 {
		t.Errorf("a control after a 500: %d attaches, want 5", n)
	}

	// still 500 after AttachRetry: given up, the pod removed
	a, e = retrying(t, 500*time.Millisecond, 4*time.Millisecond)
	a.fail[attach] = [2]string{"500", "tls: internal error"}
	if _, err := e.Start(context.Background(), engine.Spec{Image: "rte:1"}, strings.NewReader(job)); err == nil || !strings.Contains(err.Error(), "stdin cannot be attached") ||
		!strings.Contains(err.Error(), "got 500: tls: internal error (tried ") {
		t.Errorf("always 500: %v", err)
	}
	if n := attachCalls(a); n < 2 {
		t.Errorf("always 500: %d attaches, want it tried again", n)
	}
	if n, _ := a.pod(); n != "" {
		t.Errorf("always 500: pod %s left", n)
	}

	// a backoff longer than what is left: the last wait shortened, a last try at the deadline
	attachFirstWait = 100 * time.Millisecond
	a, e = retrying(t, 500*time.Millisecond, time.Second)
	a.fail[attach] = [2]string{"500", "tls: internal error"}
	start := time.Now()
	if _, err := e.Start(context.Background(), engine.Spec{Image: "rte:1"}, strings.NewReader(job)); err == nil || !strings.Contains(err.Error(), "(tried ") {
		t.Errorf("a long backoff: %v", err)
	}
	if took := time.Since(start); took < 500*time.Millisecond || took > 5*time.Second {
		t.Errorf("a long backoff: took %s, want its 500ms", took)
	}
	attachFirstWait = time.Millisecond

	// the job container ended while its attach is tried again: given up at once, the pod removed
	a, e = retrying(t, time.Minute, 4*time.Millisecond)
	a.statuses = []string{`{"phase":"Pending"}`, running,
		`{"phase":"Running","containerStatuses":[{"name":"job","state":{"terminated":{"exitCode":1,"reason":"Error"}}}]}`}
	a.fail[attach] = [2]string{"500", "tls: internal error"}
	start = time.Now()
	if _, err := e.Start(context.Background(), engine.Spec{Image: "rte:1"}, strings.NewReader(job)); err == nil || !strings.Contains(err.Error(), "its job container ended (status 1, Error)") {
		t.Errorf("a job ended: %v", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("a job ended: took %s", took)
	}
	if n := attachCalls(a); n != 1 {
		t.Errorf("a job ended: %d attaches, want 1", n)
	}
	if n, _ := a.pod(); n != "" {
		t.Errorf("a job ended: pod %s left", n)
	}

	// the pod ended (evicted) with no retry left: its end said, not the API's 500
	a, e = retrying(t, 0, 4*time.Millisecond)
	a.statuses = []string{`{"phase":"Pending"}`, running, `{"phase":"Failed","reason":"Evicted"}`}
	a.fail[attach] = [2]string{"500", "tls: internal error"}
	if _, err := e.Start(context.Background(), engine.Spec{Image: "rte:1"}, strings.NewReader(job)); err == nil || !strings.Contains(err.Error(), "it ended (Failed Evicted)") {
		t.Errorf("a pod ended: %v", err)
	}
	if n := attachCalls(a); n != 1 {
		t.Errorf("a pod ended: %d attaches, want 1", n)
	}

	// the pod unreadable between two tries: tried again until AttachRetry, the attach's error said
	a, e = retrying(t, 500*time.Millisecond, 4*time.Millisecond)
	a.statuses = []string{`{"phase":"Pending"}`, running, `"unreadable"`}
	a.fail[attach] = [2]string{"500", "tls: internal error"}
	if _, err := e.Start(context.Background(), engine.Spec{Image: "rte:1"}, strings.NewReader(job)); err == nil || !strings.Contains(err.Error(), "stdin cannot be attached") || !strings.Contains(err.Error(), "500") {
		t.Errorf("a pod unreadable: %v", err)
	}
	if n := attachCalls(a); n < 2 {
		t.Errorf("a pod unreadable: %d attaches, want it tried again", n)
	}

	// refused (403): not tried again
	a, e = retrying(t, time.Minute, 4*time.Millisecond)
	a.fail[attach] = [2]string{"403", `{"kind":"Status","message":"pods \"af-job-0-x1\" is forbidden"}`}
	if _, err := e.Start(context.Background(), engine.Spec{Image: "rte:1"}, strings.NewReader(job)); err == nil || !strings.HasSuffix(err.Error(), `got 403: pods "af-job-0-x1" is forbidden`) {
		t.Errorf("a 403: %v", err)
	}
	if n := attachCalls(a); n != 1 {
		t.Errorf("a 403: %d attaches, want 1", n)
	}

	// 0 (RTE_JOB_ATTACH_RETRY_SECONDS=0): a single try, nothing logged
	a, e = retrying(t, 0, 4*time.Millisecond)
	a.fail[attach] = [2]string{"500", "tls: internal error"}
	logged.Reset()
	logger.Redirect(&logged)
	_, err = e.Start(context.Background(), engine.Spec{Image: "rte:1"}, strings.NewReader(job))
	logger.Redirect(nil)
	if err == nil || !strings.HasSuffix(err.Error(), "got 500: tls: internal error") {
		t.Errorf("no retry: %v", err)
	}
	if n := attachCalls(a); n != 1 || logged.Len() != 0 {
		t.Errorf("no retry: %d attaches, want 1 ; logged %s", n, logged.String())
	}
}

// cancelWhen cancels once cond holds ; stop ends its watch first when the test is over.
func cancelWhen(cond func() bool, cancel context.CancelFunc) (stop func()) {
	done := make(chan struct{})
	go func() {
		for !cond() {
			select {
			case <-done:
				return
			case <-time.After(time.Millisecond):
			}
		}
		cancel()
	}()
	return func() { close(done) }
}

// TestAttachCancelled checks a job's start cancelled while its attach waits to be tried again,
// while its pod is pending, or while it is created: it ends at once, the pod removed.
func TestAttachCancelled(t *testing.T) {
	wasPoll, wasFirst := pollEvery, attachFirstWait
	pollEvery, attachFirstWait = time.Millisecond, time.Millisecond
	defer func() { pollEvery, attachFirstWait = wasPoll, wasFirst }()
	a, e := retrying(t, time.Minute, time.Minute)
	a.fail["GET /af-job-0-x1/attach"] = [2]string{"500", "tls: internal error"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// cancelled once the attach was tried a few times, in a wait between two tries
	stop := cancelWhen(func() bool { return attachCalls(a) >= 3 }, cancel)
	start := time.Now()
	_, err := e.Start(ctx, engine.Spec{Image: "rte:1"}, strings.NewReader("job"))
	stop()
	if err == nil || !strings.Contains(err.Error(), "stdin cannot be attached") || !strings.Contains(err.Error(), "context canceled") {
		t.Errorf("cancelled: %v", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("cancelled: took %s", took)
	}
	if n, _ := a.pod(); n != "" {
		t.Errorf("cancelled: pod %s left", n)
	}

	// cancelled while its pod is pending: it ends at once, not at the next look, the pod removed
	pollEvery = time.Minute
	a, e = retrying(t, time.Minute, time.Minute)
	a.statuses = []string{`{"phase":"Pending"}`}
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	stop = cancelWhen(func() bool { a.mu.Lock(); defer a.mu.Unlock(); return a.calls["GET /af-job-0-x1"] >= 1 }, cancel)
	start = time.Now()
	_, err = e.Start(ctx, engine.Spec{Image: "rte:1"}, strings.NewReader("job"))
	stop()
	if err == nil || !strings.Contains(err.Error(), "context canceled") {
		t.Errorf("cancelled pending: %v", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("cancelled pending: took %s", took)
	}
	if n, _ := a.pod(); n != "" {
		t.Errorf("cancelled pending: pod %s left", n)
	}

	// cancelled while its pod is created: the pod still known, and removed
	a, e = retrying(t, time.Minute, time.Minute)
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	a.onCreate = cancel
	if _, err := e.Start(ctx, engine.Spec{Image: "rte:1"}, strings.NewReader("job")); err == nil || !strings.HasPrefix(err.Error(), "the job's pod af-job-0-x1: ") ||
		!strings.Contains(err.Error(), "context canceled") {
		t.Errorf("cancelled while created: %v", err)
	}
	a.mu.Lock()
	if len(a.pods) != 0 || a.calls["POST "] != 1 {
		t.Errorf("cancelled while created: pods %v left, %d created", a.pods, a.calls["POST "])
	}
	a.mu.Unlock()
}

// TestCalls checks the calls that do not reach or are refused: an address that is none, an API
// gone, no token, and a refusal that is no Status.
func TestCalls(t *testing.T) {
	a := newAPI(t)
	e := engineOn(t, a)
	ctx := context.Background()
	bad := engineOn(t, a)
	bad.cfg.API = "https://[::1"
	if _, err := bad.State(ctx, "p"); err == nil {
		t.Error("an address that is none")
	}
	none := engineOn(t, a)
	none.cfg.TokenFile = ""
	if _, err := none.List(ctx); err == nil || !strings.Contains(err.Error(), "Unauthorized (401)") {
		t.Errorf("no token: %v", err)
	}
	gone := engineOn(t, a)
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

// runnerPod is the Runner's own pod as the API answers it: its node, its fsGroup, a claim at
// /app/dist/persistent under an emptyDir at /app, a secret and a config map (with a subPath), a
// volume of a kind a job's pod does not get, one mounted with a subPathExpr, and a mount whose
// volume is missing.
const runnerPod = `{"spec":{"nodeName":"node-1","securityContext":{"fsGroup":1000},
	"volumes":[{"name":"scratch","emptyDir":{}},{"name":"data","persistentVolumeClaim":{"claimName":"af-data"}},
		{"name":"keys","secret":{"secretName":"af-keys","defaultMode":288}},{"name":"cfg","configMap":{"name":"af-cfg"}},
		{"name":"logs","persistentVolumeClaim":{"claimName":"af-logs","readOnly":true}},
		{"name":"host","hostPath":{"path":"/srv"}},{"name":"expr","emptyDir":{}}],
	"containers":[{"name":"runner","volumeMounts":[{"name":"scratch","mountPath":"/app"},{"name":"data","mountPath":"/app/dist/persistent"},
		{"name":"keys","mountPath":"/etc/af/keys/","readOnly":true},{"name":"cfg","mountPath":"/etc/af/cfg","subPath":"conf"},
		{"name":"logs","mountPath":"/logs"}]},
	{"name":"sidecar","volumeMounts":[{"name":"host","mountPath":"/srv"},{"name":"expr","mountPath":"/expr","subPathExpr":"$(POD_NAME)"},
		{"name":"lost","mountPath":"/lost"}]}]}}`

// mountsOn makes an engine on a fake API whose Runner's pod is runnerPod, its claim af-data of
// the access modes given.
func mountsOn(t *testing.T, modes string, mounts ...Mount) (*api, *Engine) {
	t.Helper()
	a := newAPI(t)
	a.raw["GET /af-runner-0"] = runnerPod
	a.raw["GET /persistentvolumeclaims/af-data"] = `{"spec":{"accessModes":` + modes + `}}`
	a.raw["GET /persistentvolumeclaims/af-logs"] = `{"spec":{"accessModes":["ReadOnlyMany"]}}`
	e := engineOn(t, a)
	e.cfg.Self, e.cfg.Mounts = "af-runner-0", mounts
	return a, e
}

// TestJobMounts checks the Runner's pod's volumes in a job's pod (RTE_JOB_MOUNTS): each path on
// the volume of the longest mount that holds it, a volume given once with a subPath for each
// path below its mount, read-only unless rw (and always when the Runner's mount is), a secret
// and a config map as the Runner's pod has them, the Runner's fsGroup kept ; a claim only
// ReadWriteOnce pins the pod to the Runner's node, ReadWriteMany and ReadOnlyMany do not. The
// Runner's pod is read once.
func TestJobMounts(t *testing.T) {
	was := pollEvery
	pollEvery = time.Millisecond
	defer func() { pollEvery = was }()
	mounts := []Mount{
		{Source: "/app/dist/persistent/ssh", Target: "/home/node/.ssh"},
		{Source: "/app/dist/persistent/vars", Target: "/vars", Write: true},
		{Source: "/etc/af/keys", Target: "/etc/af/keys", Write: true},
		{Source: "/etc/af/cfg/ansible.cfg", Target: "/etc/ansible/ansible.cfg"},
		{Source: "/logs", Target: "/logs", Write: true},
	}
	pin := `"affinity":{"nodeAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[{"matchFields":[{"key":"metadata.name","operator":"In","values":["node-1"]}]}]}}}`
	for modes, pinned := range map[string]bool{`["ReadWriteOnce"]`: true, `["ReadWriteOnce","ReadWriteMany"]`: false, `["ReadOnlyMany"]`: false} {
		a, e := mountsOn(t, modes, mounts...)
		for i := range 2 {
			if _, err := e.Start(context.Background(), engine.Spec{JobID: int64(i), Image: "rte:1"}, strings.NewReader("")); err != nil {
				t.Fatalf("%s: %v", modes, err)
			}
		}
		a.mu.Lock()
		if a.calls["GET /af-runner-0"] != 1 || a.calls["GET /persistentvolumeclaims/af-data"] != 1 {
			t.Errorf("%s: the runner's pod read %d times, its claim %d", modes, a.calls["GET /af-runner-0"], a.calls["GET /persistentvolumeclaims/af-data"])
		}
		for name, p := range a.pods {
			raw, _ := json.Marshal(p.spec)
			for _, want := range []string{
				`"volumes":[{"emptyDir":{},"name":"agent"},{"name":"shared-0","persistentVolumeClaim":{"claimName":"af-data","readOnly":false}},` +
					`{"name":"shared-1","secret":{"defaultMode":288,"secretName":"af-keys"}},{"configMap":{"name":"af-cfg"},"name":"shared-2"},` +
					`{"name":"shared-3","persistentVolumeClaim":{"claimName":"af-logs","readOnly":true}}]`,
				`"volumeMounts":[{"mountPath":"/.ansibleforms","name":"agent","readOnly":true},` +
					`{"mountPath":"/home/node/.ssh","name":"shared-0","readOnly":true,"subPath":"ssh"},` +
					`{"mountPath":"/vars","name":"shared-0","readOnly":false,"subPath":"vars"},` +
					`{"mountPath":"/etc/af/keys","name":"shared-1","readOnly":true},` +
					`{"mountPath":"/etc/ansible/ansible.cfg","name":"shared-2","readOnly":true,"subPath":"conf/ansible.cfg"},` +
					`{"mountPath":"/logs","name":"shared-3","readOnly":false}]`,
				`"fsGroup":1000`, `"runAsNonRoot":true`,
			} {
				if !strings.Contains(string(raw), want) {
					t.Errorf("%s: the pod %s has no %s: %s", modes, name, want, raw)
				}
			}
			if strings.Contains(string(raw), pin) != pinned {
				t.Errorf("%s: pinned to the runner's node %v: %s", modes, !pinned, raw)
			}
		}
		a.mu.Unlock()
	}
}

// TestJobMountsRefused checks the mounts a job's pod cannot get, each said and no pod made: the
// Runner's pod that cannot be read, a path on none of its volumes, on a volume mounted with a
// subPathExpr, on a volume of another kind, on a volume missing from the pod, on a claim that
// cannot be read or that is ReadWriteOncePod. Once the cause is gone, the next job gets them.
func TestJobMountsRefused(t *testing.T) {
	was := pollEvery
	pollEvery = time.Millisecond
	defer func() { pollEvery = was }()
	for source, want := range map[string]string{
		"/nowhere":    "/nowhere is on none of the volumes of the runner's pod af-runner-0",
		"/expr/x":     "/expr/x is on the volume expr, mounted with a subPathExpr",
		"/srv/roles":  "/srv/roles: the volume host is no persistentVolumeClaim, secret or configMap",
		"/lost":       "/lost: the volume lost is not in the runner's pod",
		"/app/x":      "/app/x: the volume scratch is no persistentVolumeClaim, secret or configMap",
		"/app/dist/p": "/app/dist/p: the volume scratch is no persistentVolumeClaim, secret or configMap",
	} {
		a, e := mountsOn(t, `["ReadWriteOnce"]`, Mount{Source: source, Target: "/x"})
		if _, err := e.Start(context.Background(), engine.Spec{Image: "rte:1"}, strings.NewReader("")); err == nil || err.Error() != "RTE_JOB_MOUNTS: "+want {
			t.Errorf("%s: %v", source, err)
		}
		if n, _ := a.pod(); n != "" {
			t.Errorf("%s: a pod %s made", source, n)
		}
	}
	a, e := mountsOn(t, `["ReadWriteOncePod"]`, Mount{Source: "/app/dist/persistent", Target: "/data"})
	if _, err := e.Start(context.Background(), engine.Spec{Image: "rte:1"}, strings.NewReader("")); err == nil || !strings.Contains(err.Error(), "the claim af-data is ReadWriteOncePod") {
		t.Errorf("a ReadWriteOncePod claim: %v", err)
	}
	delete(a.raw, "GET /persistentvolumeclaims/af-data")
	if _, err := e.Start(context.Background(), engine.Spec{Image: "rte:1"}, strings.NewReader("")); err == nil || !strings.Contains(err.Error(), "the claim af-data cannot be read") {
		t.Errorf("a claim that cannot be read: %v", err)
	}
	delete(a.raw, "GET /af-runner-0")
	if _, err := e.Start(context.Background(), engine.Spec{Image: "rte:1"}, strings.NewReader("")); err == nil || !strings.Contains(err.Error(), "the runner's pod af-runner-0 cannot be read") {
		t.Errorf("a runner's pod that cannot be read: %v", err)
	}
	a.raw["GET /af-runner-0"] = runnerPod
	a.raw["GET /persistentvolumeclaims/af-data"] = `{"spec":{"accessModes":["ReadWriteMany"]}}`
	if _, err := e.Start(context.Background(), engine.Spec{Image: "rte:1"}, strings.NewReader("")); err != nil {
		t.Errorf("once the claim can be read: %v", err)
	}
}

// TestJobScheduling checks the jobs' pods placed and sized as their settings say: the
// nodeSelector, tolerations, affinity and priority class on the pod, the resources on its init
// and job containers ; with a ReadWriteOnce claim, the pin added to the affinity, which stays the
// same for the next job.
func TestJobScheduling(t *testing.T) {
	was := pollEvery
	pollEvery = time.Millisecond
	defer func() { pollEvery = was }()
	userAffinity := func() map[string]any {
		return map[string]any{"nodeAffinity": map[string]any{"requiredDuringSchedulingIgnoredDuringExecution": map[string]any{
			"nodeSelectorTerms": []any{map[string]any{"matchExpressions": []any{map[string]any{"key": "kubernetes.io/os", "operator": "In", "values": []any{"linux"}}}}}}}}
	}
	place := func(e *Engine) {
		e.cfg.NodeSelector = map[string]string{"pool": "jobs"}
		e.cfg.Tolerations = []map[string]any{{"key": "jobs", "operator": "Exists", "effect": "NoSchedule"}}
		e.cfg.Affinity = userAffinity()
		e.cfg.PriorityClassName = "batch"
		e.cfg.Resources = map[string]any{"requests": map[string]any{"cpu": "250m"}, "limits": map[string]any{"memory": "1Gi"}}
	}
	terms := `"nodeSelectorTerms":[{"matchExpressions":[{"key":"kubernetes.io/os","operator":"In","values":["linux"]}]`
	pin := `"matchFields":[{"key":"metadata.name","operator":"In","values":["node-1"]}]`
	a := newAPI(t)
	e := engineOn(t, a)
	place(e)
	a2, e2 := mountsOn(t, `["ReadWriteOnce"]`, Mount{Source: "/app/dist/persistent/vars", Target: "/vars"})
	place(e2)
	for _, c := range []struct {
		a      *api
		e      *Engine
		pinned bool
	}{{a, e, false}, {a2, e2, true}} {
		for i := range 2 {
			if _, err := c.e.Start(context.Background(), engine.Spec{JobID: int64(i), Image: "rte:1"}, strings.NewReader("")); err != nil {
				t.Fatal(err)
			}
		}
		c.a.mu.Lock()
		for name, p := range c.a.pods {
			raw, _ := json.Marshal(p.spec)
			want := []string{`"nodeSelector":{"pool":"jobs"}`, `"tolerations":[{"effect":"NoSchedule","key":"jobs","operator":"Exists"}]`,
				`"priorityClassName":"batch"`, `"name":"job","resources":{"limits":{"memory":"1Gi"},"requests":{"cpu":"250m"}}`, terms + "}]"}
			if c.pinned {
				want[4] = terms + "," + pin + "}]"
			}
			for _, w := range want {
				if !strings.Contains(string(raw), w) {
					t.Errorf("pinned %v: the pod %s has no %s: %s", c.pinned, name, w, raw)
				}
			}
			if strings.Count(string(raw), `"resources":{"limits":{"memory":"1Gi"},"requests":{"cpu":"250m"}}`) != 2 {
				t.Errorf("pinned %v: the init and job containers do not both have the resources: %s", c.pinned, raw)
			}
		}
		c.a.mu.Unlock()
		if raw, _ := json.Marshal(c.e.cfg.Affinity); !strings.Contains(string(raw), terms+"}]") || strings.Contains(string(raw), "metadata.name") {
			t.Errorf("pinned %v: RTE_JOB_AFFINITY changed: %s", c.pinned, raw)
		}
	}
}

// TestAffinity checks a claim's pin added to RTE_JOB_AFFINITY: none without either, the user's
// as it is without a pin, the pin alone without the user's, the pin added to each required node
// term (ORed), the pod (anti-)affinity and preferred terms kept, and a term that is no object or
// a nodeAffinity of another shape not a panic.
func TestAffinity(t *testing.T) {
	pinTerm := `{"matchFields":[{"key":"metadata.name","operator":"In","values":["n1"]}]}`
	only := `{"nodeAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[` + pinTerm + `]}}}`
	for _, c := range []struct{ user, node, want string }{
		{``, ``, `null`},
		{`{"podAntiAffinity":{"x":1}}`, ``, `{"podAntiAffinity":{"x":1}}`},
		{``, `n1`, only},
		{`{}`, `n1`, only},
		{`{"nodeAffinity":"odd"}`, `n1`, only},
		{`{"podAffinity":{"a":1},"nodeAffinity":{"preferredDuringSchedulingIgnoredDuringExecution":[{"weight":1}]}}`, `n1`,
			`{"nodeAffinity":{"preferredDuringSchedulingIgnoredDuringExecution":[{"weight":1}],"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[` + pinTerm + `]}},"podAffinity":{"a":1}}`},
		{`{"nodeAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[{"matchExpressions":[1]},{"matchFields":[2]},"odd"]}}}`, `n1`,
			`{"nodeAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[` +
				`{"matchExpressions":[1],"matchFields":[{"key":"metadata.name","operator":"In","values":["n1"]}]},` +
				`{"matchFields":[2,{"key":"metadata.name","operator":"In","values":["n1"]}]},"odd"]}}}`},
	} {
		var user map[string]any
		if c.user != "" {
			_ = json.Unmarshal([]byte(c.user), &user)
		}
		if raw, _ := json.Marshal(affinity(user, c.node)); string(raw) != c.want {
			t.Errorf("%s on %q:\n got %s\nwant %s", c.user, c.node, raw, c.want)
		}
	}
}
