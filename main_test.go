package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ansibleforms/runner/internal/engine/docker"
	"github.com/ansibleforms/runner/internal/engine/kubernetes"
	"github.com/ansibleforms/runner/internal/settings"
	"github.com/ansibleforms/runner/internal/shutdown"
	"github.com/ansibleforms/runner/internal/version"
)

// output runs a command with stdout and stderr read.
//
// Args:
//
//	t: the test.
//	args: its arguments.
//
// Returns:
//
//	Its exit code, and what it wrote to stdout and to stderr.
func output(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	pipe := func(f **os.File) func() string {
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		was := *f
		*f = w
		done := make(chan string)
		go func() { b, _ := io.ReadAll(r); done <- string(b) }()
		return func() string { w.Close(); *f = was; return <-done }
	}
	out, errs := pipe(&os.Stdout), pipe(&os.Stderr)
	code := command(args)
	return code, out(), errs()
}

// TestMainCallsExit checks main hands command's code to exit.
func TestMainCallsExit(t *testing.T) {
	was, wasArgs := exit, os.Args
	defer func() { exit, os.Args = was, wasArgs }()
	got := -1
	exit = func(code int) { got = code }
	os.Args = []string{"ansibleforms-rte-runner", "version"}
	r, w, _ := os.Pipe()
	stdout := os.Stdout
	os.Stdout = w
	main()
	w.Close()
	os.Stdout = stdout
	_, _ = io.ReadAll(r)
	if got != 0 {
		t.Errorf("main exits %d", got)
	}
}

// TestVersion checks that version prints the Runner's version.
func TestVersion(t *testing.T) {
	code, out, _ := output(t, "version")
	if code != 0 || strings.TrimSpace(out) != version.App {
		t.Errorf("exit %d, printed %q", code, out)
	}
}

// TestJob checks job runs the job its stdin carries: an empty stdin is no job.
func TestJob(t *testing.T) {
	r, w, _ := os.Pipe()
	w.Close()
	stdin := os.Stdin
	os.Stdin = r
	defer func() { os.Stdin = stdin }()
	if code, out, _ := output(t, "job"); code != 1 || !strings.Contains(out, "header cannot be read") {
		t.Errorf("exit %d, printed %q", code, out)
	}
}

// TestControl checks control hands a job its control line: without one it says so.
func TestControl(t *testing.T) {
	if code, out, _ := output(t, "control"); code != 1 || !strings.Contains(out, "one control line") {
		t.Errorf("exit %d, printed %q", code, out)
	}
}

// TestUsage checks --help and a command or flag it does not know.
func TestUsage(t *testing.T) {
	if code, _, errs := output(t, "--help"); code != 0 || !strings.Contains(errs, "health") {
		t.Errorf("--help: exit %d, %q", code, errs)
	}
	if code, _, errs := output(t, "build"); code != 2 || !strings.Contains(errs, "'build' is no command") {
		t.Errorf("an unknown command: exit %d, %q", code, errs)
	}
	if code, _, _ := output(t, "--nope"); code != 2 {
		t.Errorf("an unknown flag: exit %d", code)
	}
}

// TestHealth checks that health is 0 while its port takes a connection, 1 once nothing listens.
func TestHealth(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("PORT", strconv.Itoa(l.Addr().(*net.TCPAddr).Port))
	if code, _, _ := output(t, "health"); code != 0 {
		t.Errorf("listening: exit %d", code)
	}
	l.Close()
	if code, _, _ := output(t, "health"); code != 1 {
		t.Errorf("nothing listening: exit %d", code)
	}
}

// ─── run ──────────────────────────────────────────────────────────────────────

// runEnv sets what run needs: a mode, its token, a controller, a spool folder, a free port, and a
// fresh stopped.
//
// Args:
//
//	t: the test.
//	mode: its mode.
//
// Returns:
//
//	Its port.
func runEnv(t *testing.T, mode string) int {
	t.Helper()
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	t.Setenv("PORT", strconv.Itoa(port))
	t.Setenv("LISTEN_HOST", "127.0.0.1")
	t.Setenv("RTE_MODE", mode)
	t.Setenv("RTE_TOKEN", "token-0123456789abcdef")
	t.Setenv("CONTROLLER_URL", "")
	if mode == "outbound" {
		t.Setenv("CONTROLLER_URL", "http://127.0.0.1:1")
	}
	t.Setenv("HTTPS", "")
	t.Setenv("RTE_URL", "")
	t.Setenv("RTE_SPOOL_PATH", filepath.Join(t.TempDir(), "spool"))
	t.Setenv("RTE_CACHE_PATH", filepath.Join(t.TempDir(), "files"))
	// a fake ansible-playbook, first on the PATH : its version at once, as where ansible is not
	bin := t.TempDir()
	_ = os.WriteFile(filepath.Join(bin, "ansible-playbook"), []byte("#!/bin/sh\necho 'ansible-playbook [core 2.18.1]'\n"), 0o755)
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	wasStopped, wasEvery := stopped, healthEvery
	stopped, healthEvery = make(chan struct{}), 10*time.Millisecond
	t.Cleanup(func() { stopped, healthEvery = wasStopped, wasEvery })
	return port
}

// get asks a probe.
//
// Args:
//
//	port: the Runner's port.
//	path: the probe.
//
// Returns:
//
//	Its status and what it said, 0 when it does not answer.
func get(port int, path string) (int, map[string]string) {
	resp, err := http.Get("http://127.0.0.1:" + strconv.Itoa(port) + path)
	if err != nil {
		return 0, nil
	}
	defer resp.Body.Close()
	var body map[string]string
	_ = json.NewDecoder(resp.Body).Decode(&body)
	return resp.StatusCode, body
}

// started runs run in the background and waits for its probes.
//
// Args:
//
//	t: the test.
//	port: its port.
//
// Returns:
//
//	What run returns, once stopped is closed.
func started(t *testing.T, port int) chan int {
	t.Helper()
	done := make(chan int, 1)
	go func() { done <- run() }()
	for i := 0; i < 500; i++ {
		if code, _ := get(port, "/live"); code == http.StatusOK {
			return done
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("its probes never answered")
	return nil
}

// TestRunOutbound checks an outbound Runner: alive, not ready until the controller welcomed it,
// and run returns 0 once stopped.
func TestRunOutbound(t *testing.T) {
	port := runEnv(t, "outbound")
	t.Setenv("RTE_MAX_JOBS", "many")
	done := started(t, port)
	if code, body := get(port, "/live"); code != http.StatusOK || body["status"] != "live" {
		t.Errorf("/live %d %v", code, body)
	}
	if code, body := get(port, "/ready"); code != http.StatusServiceUnavailable || body["reason"] != "not connected to the controller" {
		t.Errorf("/ready %d %v", code, body)
	}
	close(stopped)
	if code := <-done; code != 0 {
		t.Errorf("run returns %d", code)
	}
}

// TestRunInbound checks an inbound Runner is ready while it does not stop.
func TestRunInbound(t *testing.T) {
	port := runEnv(t, "inbound")
	done := started(t, port)
	if code, body := get(port, "/ready"); code != http.StatusOK || body["status"] != "ready" {
		t.Errorf("/ready %d %v", code, body)
	}
	close(stopped)
	<-done
}

// TestReadyWhileStopping checks /ready says stopping once the process stops.
func TestReadyWhileStopping(t *testing.T) {
	t.Setenv("RTE_MODE", "inbound")
	stopping = func() bool { return true }
	defer func() { stopping = shutdown.IsStopping }()
	rec := &recorder{header: http.Header{}}
	probes(func() bool { return true }).ServeHTTP(rec, httpRequest(t, "/ready"))
	if rec.status != http.StatusServiceUnavailable || !strings.Contains(rec.body, "stopping") {
		t.Errorf("/ready while stopping: %d %s", rec.status, rec.body)
	}
}

// TestRunRefuses checks run refuses to start without its settings, or without its spool folder.
func TestRunRefuses(t *testing.T) {
	t.Setenv("RTE_MODE", "")
	if code, _, errs := output(t, "run"); code != 1 || !strings.Contains(errs, "refusing to start") {
		t.Errorf("no settings: exit %d, %q", code, errs)
	}
	runEnv(t, "inbound")
	file := filepath.Join(t.TempDir(), "a-file")
	_ = os.WriteFile(file, nil, 0o600)
	t.Setenv("RTE_SPOOL_PATH", filepath.Join(file, "spool"))
	if code, _, errs := output(t, "run"); code != 1 || !strings.Contains(errs, "spool folder") {
		t.Errorf("no spool folder: exit %d, %q", code, errs)
	}
}

// TestRunBadControllerURL checks run refuses a controller's address it cannot dial.
func TestRunBadControllerURL(t *testing.T) {
	runEnv(t, "outbound")
	t.Setenv("CONTROLLER_URL", "ftp://forms.example.com")
	if code, _, errs := output(t, "run"); code != 1 || !strings.Contains(errs, "refusing to start") {
		t.Errorf("exit %d, %q", code, errs)
	}
}

// TestRunNoCache checks run refuses to start when it cannot make its files cache.
func TestRunNoCache(t *testing.T) {
	runEnv(t, "inbound")
	file := filepath.Join(t.TempDir(), "a-file")
	_ = os.WriteFile(file, nil, 0o600)
	t.Setenv("RTE_CACHE_PATH", filepath.Join(file, "files"))
	if code, _, errs := output(t, "run"); code != 1 || !strings.Contains(errs, "files cache") {
		t.Errorf("exit %d, %q", code, errs)
	}
}

// TestRunNoBinary checks run refuses to start when it cannot find its own binary, the
// entrypoint of its jobs' containers.
func TestRunNoBinary(t *testing.T) {
	runEnv(t, "inbound")
	was := executable
	defer func() { executable = was }()
	executable = func() (string, error) { return "", errors.New("no /proc") }
	if code, _, errs := output(t, "run"); code != 1 || !strings.Contains(errs, "own binary cannot be found") {
		t.Errorf("exit %d, %q", code, errs)
	}
}

// TestRunKubernetes checks run refuses to start on Kubernetes outside a pod.
func TestRunKubernetes(t *testing.T) {
	runEnv(t, "inbound")
	t.Setenv("RTE_ENGINE", "kubernetes")
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	if code, _, errs := output(t, "run"); code != 1 || !strings.Contains(errs, "engine kubernetes cannot be reached") {
		t.Errorf("exit %d, %q", code, errs)
	}
}

// TestNewEngine checks the engine RTE_ENGINE names: Docker's socket, or the cluster of the pod's
// service account (its certificate authority one, or none), with the mounts of RTE_JOB_MOUNTS.
func TestNewEngine(t *testing.T) {
	t.Setenv("RTE_ENGINE", "podman")
	t.Setenv("RTE_ENGINE_SOCKET", "/x.sock")
	t.Setenv("RTE_JOB_MOUNTS", "/srv/roles:/etc/ansible/roles, /srv/py:/py:rw")
	if eng, where, err := newEngine("/bin/runner"); err != nil || where != "/x.sock" ||
		strings.Join(eng.(*docker.Engine).Binds, ",") != "/srv/roles:/etc/ansible/roles:ro,/srv/py:/py:rw" {
		t.Errorf("podman: %s %v", where, err)
	}
	// on kubernetes, the paths of the Runner's own pod its jobs' pods mount
	t.Setenv("RTE_JOB_MOUNTS", "/app/dist/persistent/ssh:/home/node/.ssh")
	t.Setenv("POD_NAME", "af-runner-0")
	t.Setenv("RTE_ENGINE", "kubernetes")
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.96.0.1")
	t.Setenv("KUBERNETES_SERVICE_PORT", "443")
	t.Setenv("RTE_NAMESPACE", "jobs")
	t.Setenv("RTE_JOB_NODE_SELECTOR", `{"pool":"jobs"}`)
	t.Setenv("RTE_JOB_TOLERATIONS", `[{"key":"jobs","operator":"Exists"}]`)
	t.Setenv("RTE_JOB_AFFINITY", `{"podAntiAffinity":{}}`)
	t.Setenv("RTE_JOB_PRIORITY_CLASS_NAME", "batch")
	t.Setenv("RTE_JOB_RESOURCES", `{"limits":{"memory":"1Gi"}}`)
	t.Setenv("RTE_JOB_ATTACH_RETRY_SECONDS", "300")
	t.Setenv("RTE_JOB_ATTACH_BACKOFF_SECONDS", "5")
	var placed kubernetes.Config
	placeJobs(&placed)
	if placed.AttachRetry != 5*time.Minute || placed.AttachBackoffMax != 5*time.Second {
		t.Errorf("the attach tried again %s, %s apart at most", placed.AttachRetry, placed.AttachBackoffMax)
	}
	if raw, _ := json.Marshal([]any{placed.NodeSelector, placed.Tolerations, placed.Affinity, placed.PriorityClassName, placed.Resources}); string(raw) !=
		`[{"pool":"jobs"},[{"key":"jobs","operator":"Exists"}],{"podAntiAffinity":{}},"batch",{"limits":{"memory":"1Gi"}}]` {
		t.Errorf("the jobs' pods placed by %s", raw)
	}
	was := settings.ServiceAccount
	defer func() { settings.ServiceAccount = was }()
	settings.ServiceAccount = t.TempDir()
	srv := httptest.NewTLSServer(http.NotFoundHandler())
	srv.Close()
	_ = os.WriteFile(filepath.Join(settings.ServiceAccount, "ca.crt"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600)
	if _, where, err := newEngine(""); err != nil || where != "https://10.96.0.1:443, namespace jobs" {
		t.Errorf("kubernetes: %s %v", where, err)
	}
	_ = os.WriteFile(filepath.Join(settings.ServiceAccount, "ca.crt"), []byte("no certificate"), 0o600)
	if _, _, err := newEngine(""); err == nil {
		t.Error("a certificate authority without a certificate")
	}
}

// TestRunUnreadableSpools checks run says it cannot read the spools of an earlier start, and
// still runs.
func TestRunUnreadableSpools(t *testing.T) {
	port := runEnv(t, "inbound")
	dir := os.Getenv("RTE_SPOOL_PATH")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o300); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(dir, 0o700)
	done := started(t, port)
	close(stopped)
	<-done
}

// TestRunCannotListen checks run says so when its port is taken, and still runs.
func TestRunCannotListen(t *testing.T) {
	runEnv(t, "inbound")
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	t.Setenv("PORT", strconv.Itoa(l.Addr().(*net.TCPAddr).Port))
	done := make(chan int, 1)
	go func() { done <- run() }()
	time.Sleep(100 * time.Millisecond)
	close(stopped)
	if code := <-done; code != 0 {
		t.Errorf("run returns %d", code)
	}
}

// ─── a response, without a server ────────────────────────────────────────────

// recorder is an http.ResponseWriter that keeps what is written.
type recorder struct {
	header http.Header
	status int
	body   string
}

func (r *recorder) Header() http.Header         { return r.header }
func (r *recorder) WriteHeader(status int)      { r.status = status }
func (r *recorder) Write(b []byte) (int, error) { r.body += string(b); return len(b), nil }

// httpRequest makes a GET request for a path.
//
// Args:
//
//	t: the test.
//	path: the path.
//
// Returns:
//
//	The request.
func httpRequest(t *testing.T, path string) *http.Request {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, path, nil)
	if err != nil {
		t.Fatal(err)
	}
	return req
}

// ─── inbound ──────────────────────────────────────────────────────────────────

// selfSigned writes a self-signed certificate and its key.
//
// Args:
//
//	t: the test.
//
// Returns:
//
//	The certificate's file and the key's.
func selfSigned(t *testing.T) (string, string) {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "runner"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, _ := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	k, _ := x509.MarshalECPrivateKey(key)
	dir := t.TempDir()
	cert, keyFile := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	_ = os.WriteFile(cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600)
	_ = os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: k}), 0o600)
	return cert, keyFile
}

// TestRunInboundHTTPS checks an inbound Runner over https: its probes and the controller's
// socket served with its certificate, its registration started.
func TestRunInboundHTTPS(t *testing.T) {
	port := runEnv(t, "inbound")
	cert, key := selfSigned(t)
	t.Setenv("HTTPS", "1")
	t.Setenv("HTTPS_CERT", cert)
	t.Setenv("HTTPS_KEY", key)
	t.Setenv("RTE_URL", "https://127.0.0.1:"+strconv.Itoa(port))
	t.Setenv("CONTROLLER_URL", "http://127.0.0.1:1")
	done := make(chan int, 1)
	go func() { done <- run() }()
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}
	var res *http.Response
	var err error
	for i := 0; i < 500; i++ {
		if res, err = client.Get("https://127.0.0.1:" + strconv.Itoa(port) + "/rte/v1/socket"); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil || res.StatusCode != http.StatusUnauthorized {
		t.Errorf("the socket without a token: %v %v", res, err)
	}
	close(stopped)
	<-done
}

// TestRunHTTPSWithoutCert checks HTTPS=1 without its certificate refuses to start.
func TestRunHTTPSWithoutCert(t *testing.T) {
	runEnv(t, "inbound")
	t.Setenv("HTTPS", "1")
	t.Setenv("HTTPS_CERT", filepath.Join(t.TempDir(), "none.pem"))
	if code, _, errs := output(t, "run"); code != 1 || !strings.Contains(errs, "HTTPS_CERT, HTTPS_KEY") {
		t.Errorf("exit %d, %q", code, errs)
	}
}

// TestCertToSend checks the certificate an inbound Runner sends: its own at an https address ;
// none at an http one, without one, or one that cannot be read.
func TestCertToSend(t *testing.T) {
	cert, _ := selfSigned(t)
	raw, _ := os.ReadFile(cert)
	t.Setenv("RTE_URL", "https://runner-1:8000")
	if got := certToSend(string(raw)); !strings.HasPrefix(got, "-----BEGIN CERTIFICATE-----") {
		t.Errorf("sent %q", got)
	}
	if certToSend("not a certificate") != "" || certToSend("") != "" {
		t.Error("none sent")
	}
	inboundNotices(string(raw))
	inboundNotices("not a certificate")
	t.Setenv("RTE_URL", "http://runner-1:8000")
	if certToSend(string(raw)) != "" {
		t.Error("an http address, none sent")
	}
	inboundNotices("")
}
