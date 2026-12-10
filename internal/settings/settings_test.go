package settings

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// clear unsets every setting for a test.
//
// Args:
//
//	t: the test.
func clear(t *testing.T) {
	t.Helper()
	for _, k := range []string{"RTE_SPOOL_PATH", "RTE_CACHE_PATH", "ANSIBLE_PATH", "INVENTORY_PATH", "REPO_PATH", "RTE_MODE", "PORT", "LISTEN_HOST",
		"RTE_NAME", "RTE_TOKEN", "RTE_JOIN_TOKEN", "RTE_URL", "CONTROLLER_URL", "APP_URL", "CONTROLLER_TLS_VERIFY", "APP_TLS_VERIFY",
		"HTTPS", "HTTPS_CERT", "HTTPS_KEY", "METRICS_TOKEN", "RTE_MAX_JOBS", "RTE_CACHE_MB", "RTE_FILES", "RTE_DRAIN_SECONDS", "RTE_ENGINE", "RTE_JOB_MOUNTS", "RTE_IMAGES_ALLOWED",
		"RTE_JOB_NODE_SELECTOR", "RTE_JOB_TOLERATIONS", "RTE_JOB_AFFINITY", "RTE_JOB_PRIORITY_CLASS_NAME", "RTE_JOB_RESOURCES",
		"RTE_JOB_ATTACH_RETRY_SECONDS", "RTE_JOB_ATTACH_BACKOFF_SECONDS"} {
		t.Setenv(k, "")
	}
}

// TestFolders checks its folders: under Persistent by default, as the controller's own Runner's,
// else where their variables say.
func TestFolders(t *testing.T) {
	clear(t)
	p := Persistent
	if SpoolDir() != filepath.Join(p, "rte-spool") || CacheDir() != filepath.Join(p, "rte-files") || AnsiblePath() != filepath.Join(p, "playbooks") ||
		InventoryPath() != filepath.Join(p, "inventories") || RepoPath() != filepath.Join(p, "repositories") {
		t.Errorf("defaults %s %s %s %s %s", SpoolDir(), CacheDir(), AnsiblePath(), InventoryPath(), RepoPath())
	}
	t.Setenv("RTE_SPOOL_PATH", " /spool ")
	if SpoolDir() != "/spool" {
		t.Errorf("spool %q", SpoolDir())
	}
}

// TestWhoItIs checks its mode, port, address, node id, name, tokens and own address.
func TestWhoItIs(t *testing.T) {
	clear(t)
	was := hostname
	defer func() { hostname = was }()
	hostname = func() (string, error) { return "box", nil }
	if Mode() != "outbound" || Port() != 8000 || ListenHost() != "0.0.0.0" || NodeID() != "rte-box-8000" || Name() != "rte-box-8000" {
		t.Errorf("mode %q port %d host %s node %s name %s", Mode(), Port(), ListenHost(), NodeID(), Name())
	}
	t.Setenv("RTE_MODE", " Outbound ")
	t.Setenv("PORT", "9000")
	t.Setenv("LISTEN_HOST", " 127.0.0.1 ")
	t.Setenv("RTE_NAME", " runner-1 ")
	t.Setenv("RTE_TOKEN", "token-0123456789abcdef")
	t.Setenv("RTE_JOIN_TOKEN", " afj_x ")
	t.Setenv("RTE_URL", " https://runner-1:8000 ")
	if Mode() != "outbound" || Port() != 9000 || ListenHost() != "127.0.0.1" || NodeID() != "rte-box-9000" || Name() != "runner-1" {
		t.Errorf("mode %q port %d host %s node %s name %s", Mode(), Port(), ListenHost(), NodeID(), Name())
	}
	if Token() != "token-0123456789abcdef" || JoinToken() != "afj_x" || URL() != "https://runner-1:8000" {
		t.Errorf("token %q join %q url %q", Token(), JoinToken(), URL())
	}
	t.Setenv("PORT", "70000")
	if Port() != 8000 {
		t.Errorf("a port out of range is the default: %d", Port())
	}
	hostname = func() (string, error) { return "", errors.New("no name") }
	if Hostname() != "" {
		t.Error("an unreadable host name is empty")
	}
}

// TestController checks the controller's address and its certificate's check: CONTROLLER_* before
// APP_*, an empty one not set, only 0 turns the check off.
func TestController(t *testing.T) {
	clear(t)
	if ControllerURL() != "" || !ControllerTLSVerify() {
		t.Error("no address, the certificate checked, by default")
	}
	t.Setenv("APP_URL", "https://old.example.com")
	t.Setenv("APP_TLS_VERIFY", "0")
	if ControllerURL() != "https://old.example.com" || ControllerTLSVerify() {
		t.Errorf("APP_* alone: %s %v", ControllerURL(), ControllerTLSVerify())
	}
	t.Setenv("CONTROLLER_URL", "https://forms.example.com")
	t.Setenv("CONTROLLER_TLS_VERIFY", "1")
	if ControllerURL() != "https://forms.example.com" || !ControllerTLSVerify() {
		t.Errorf("CONTROLLER_* first: %s %v", ControllerURL(), ControllerTLSVerify())
	}
	t.Setenv("CONTROLLER_TLS_VERIFY", "0")
	if ControllerTLSVerify() {
		t.Error("CONTROLLER_TLS_VERIFY=0")
	}
}

// TestHTTPSAndMetrics checks its own HTTPS, its certificate's files and the metrics token.
func TestHTTPSAndMetrics(t *testing.T) {
	clear(t)
	if HTTPS() || HTTPSCert() != filepath.Join(Persistent, "certificates", "cert.pem") || HTTPSKey() != filepath.Join(Persistent, "certificates", "key.pem") || MetricsToken() != "" {
		t.Error("defaults")
	}
	t.Setenv("HTTPS", "1")
	t.Setenv("METRICS_TOKEN", "m")
	if !HTTPS() || MetricsToken() != "m" {
		t.Error("HTTPS=1 and METRICS_TOKEN")
	}
}

// TestRunSettings checks PROCESS_MAX_BUFFER and MASK_EXTRAVARS_REGEX, and their defaults.
func TestRunSettings(t *testing.T) {
	t.Setenv("PROCESS_MAX_BUFFER", "")
	t.Setenv("MASK_EXTRAVARS_REGEX", "")
	t.Setenv("RTE_IMAGE", "")
	if Image() != "ghcr.io/ansibleforms/ansibleforms-rte-core:7" {
		t.Error("the image's default")
	}
	t.Setenv("RTE_IMAGE", " my/rte:1 ")
	if Image() != "my/rte:1" {
		t.Error("RTE_IMAGE")
	}
	if ProcessMaxBuffer() != 50*1024*1024 || MaskRegex() != "password|secret|token" {
		t.Error("defaults")
	}
	t.Setenv("PROCESS_MAX_BUFFER", "1024")
	t.Setenv("MASK_EXTRAVARS_REGEX", "pin")
	if ProcessMaxBuffer() != 1024 || MaskRegex() != "pin" {
		t.Error("set")
	}
}

// TestParse checks the tunable settings are read as the controller reads them.
func TestParse(t *testing.T) {
	max, files := Tunables[0], Tunables[2]
	for raw, want := range map[any]any{"12": 12, " 0 ": 0, 7.0: 7, 3: 3, "10001": nil, "-1": nil, "x": nil, "": nil, 1.5: nil, true: nil} {
		got, ok := max.Parse(raw)
		if (want == nil) == ok || (ok && got != want) {
			t.Errorf("maxJobs %v: %v %v", raw, got, ok)
		}
	}
	if v, ok := files.Parse(" LOCAL "); !ok || v != "local" {
		t.Errorf("files LOCAL: %v %v", v, ok)
	}
	if _, ok := files.Parse("nfs"); ok {
		t.Error("files nfs")
	}
}

// TestFromEnv checks the tunable settings of the environment, and the warnings of the ones that
// are not valid.
func TestFromEnv(t *testing.T) {
	clear(t)
	t.Setenv("RTE_MAX_JOBS", "4")
	t.Setenv("RTE_CACHE_MB", "lots")
	t.Setenv("RTE_FILES", "nfs")
	set, warnings := FromEnv()
	if len(set) != 1 || set["maxJobs"] != 4 {
		t.Errorf("set %v", set)
	}
	if len(warnings) != 2 || !strings.Contains(warnings[0], "RTE_CACHE_MB") || !strings.Contains(warnings[1], "transfer, local") {
		t.Errorf("warnings %v", warnings)
	}
}

// TestProblems checks what keeps it from starting, mode by mode.
func TestProblems(t *testing.T) {
	clear(t)
	if p := Problems(); len(p) != 2 || !strings.Contains(p[0], "CONTROLLER_URL") {
		t.Errorf("no mode (outbound), no address, no token: %v", p)
	}
	t.Setenv("RTE_TOKEN", "token-0123456789abcdef")
	t.Setenv("RTE_MODE", "database")
	if p := Problems(); len(p) != 1 || !strings.Contains(p[0], "until 8.0") {
		t.Errorf("database: %v", p)
	}
	t.Setenv("RTE_MODE", "sideways")
	if p := Problems(); len(p) != 1 || !strings.Contains(p[0], "is not a mode") {
		t.Errorf("sideways: %v", p)
	}
	t.Setenv("RTE_MODE", "outbound")
	if p := Problems(); len(p) != 1 || !strings.Contains(p[0], "CONTROLLER_URL") {
		t.Errorf("outbound without an address: %v", p)
	}
	t.Setenv("CONTROLLER_URL", "https://forms.example.com")
	if p := Problems(); len(p) != 0 {
		t.Errorf("outbound: %v", p)
	}
	t.Setenv("RTE_MODE", "inbound")
	if p := Problems(); len(p) != 1 || !strings.Contains(p[0], "RTE_URL") {
		t.Errorf("inbound registering without its address: %v", p)
	}
	t.Setenv("CONTROLLER_URL", "")
	if p := Problems(); len(p) != 0 {
		t.Errorf("inbound, added by hand: %v", p)
	}
	t.Setenv("RTE_ENGINE", "lxc")
	if p := Problems(); len(p) != 1 || !strings.Contains(p[0], "is not an engine") {
		t.Errorf("an engine that is not one: %v", p)
	}
}

// TestEngine checks the engine, its socket, and the environment of the jobs' containers.
func TestEngine(t *testing.T) {
	for _, name := range []string{"RTE_ENGINE", "KUBERNETES_SERVICE_HOST", "RTE_ENGINE_SOCKET", "DOCKER_HOST", "CONTAINER_HOST", "LOG_LEVEL", "PROCESS_MAX_BUFFER", "MASK_EXTRAVARS_REGEX", "TZ"} {
		t.Setenv(name, "")
		os.Unsetenv(name)
	}
	if Engine() != "docker" || EngineSocket() != "/var/run/docker.sock" {
		t.Errorf("defaults: %s %s", Engine(), EngineSocket())
	}
	t.Setenv("DOCKER_HOST", "tcp://10.0.0.1:2375")
	if EngineSocket() != "/var/run/docker.sock" {
		t.Error("a DOCKER_HOST that is no unix socket is left")
	}
	t.Setenv("DOCKER_HOST", "unix:///run/user/1000/docker.sock")
	if EngineSocket() != "/run/user/1000/docker.sock" {
		t.Error("DOCKER_HOST")
	}
	t.Setenv("RTE_ENGINE", " Podman ")
	if Engine() != "podman" || EngineSocket() != "/run/podman/podman.sock" {
		t.Errorf("podman: %s %s", Engine(), EngineSocket())
	}
	t.Setenv("CONTAINER_HOST", "unix:///run/user/1000/podman/podman.sock")
	if EngineSocket() != "/run/user/1000/podman/podman.sock" {
		t.Error("CONTAINER_HOST")
	}
	t.Setenv("RTE_ENGINE_SOCKET", "unix:///x.sock")
	if EngineSocket() != "/x.sock" {
		t.Error("RTE_ENGINE_SOCKET")
	}
	t.Setenv("LOG_LEVEL", "debug")
	t.Setenv("TZ", "Europe/Madrid")
	t.Setenv("PYTHONPATH", "/py/lib")
	if env := strings.Join(JobEnv(), ","); env != "LOG_LEVEL=debug,TZ=Europe/Madrid,PYTHONPATH=/py/lib" {
		t.Errorf("job env %s", env)
	}
}

// TestKubernetes checks the Kubernetes settings: the engine in a pod, the pods' namespace (its
// variable, the Runner's own pod's, default), the Runner's image, and the pull secrets.
func TestKubernetes(t *testing.T) {
	for _, name := range []string{"RTE_ENGINE", "KUBERNETES_SERVICE_HOST", "RTE_NAMESPACE", "RTE_RUNNER_IMAGE", "RTE_IMAGE_PULL_SECRETS"} {
		t.Setenv(name, "")
	}
	was := ServiceAccount
	defer func() { ServiceAccount = was }()
	ServiceAccount = t.TempDir()
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.96.0.1")
	if Engine() != "kubernetes" {
		t.Error("in a pod")
	}
	t.Setenv("RTE_ENGINE", "docker")
	if Engine() != "docker" {
		t.Error("RTE_ENGINE first")
	}
	if Namespace() != "default" {
		t.Error("no namespace")
	}
	_ = os.WriteFile(filepath.Join(ServiceAccount, "namespace"), []byte("forms\n"), 0o600)
	if Namespace() != "forms" {
		t.Error("the pod's namespace")
	}
	t.Setenv("RTE_NAMESPACE", " jobs ")
	if Namespace() != "jobs" || OwnNamespace() != "forms" {
		t.Error("RTE_NAMESPACE")
	}
	wasHost := hostname
	defer func() { hostname = wasHost }()
	hostname = func() (string, error) { return "af-runner-0", nil }
	t.Setenv("POD_NAME", "")
	if PodName() != "af-runner-0" {
		t.Errorf("the pod's name from its host name: %s", PodName())
	}
	t.Setenv("POD_NAME", " af-runner-7d9 ")
	if PodName() != "af-runner-7d9" {
		t.Errorf("POD_NAME: %s", PodName())
	}
	if !strings.HasPrefix(RunnerImage(), "ghcr.io/ansibleforms/ansibleforms-rte-runner:") {
		t.Errorf("runner image %s", RunnerImage())
	}
	t.Setenv("RTE_RUNNER_IMAGE", "my/runner:1")
	if RunnerImage() != "my/runner:1" {
		t.Error("RTE_RUNNER_IMAGE")
	}
	if PullSecrets() != nil {
		t.Error("no pull secrets")
	}
	t.Setenv("RTE_IMAGE_PULL_SECRETS", " a, ,b ")
	if s := strings.Join(PullSecrets(), "|"); s != "a|b" {
		t.Errorf("pull secrets %s", s)
	}
	t.Setenv("RTE_ENGINE", "kubernetes")
	t.Setenv("RTE_MODE", "inbound")
	t.Setenv("CONTROLLER_URL", "")
	t.Setenv("RTE_TOKEN", "token-0123456789abcdef")
	if p := Problems(); len(p) != 0 {
		t.Errorf("kubernetes: %v", p)
	}
}

// TestJobMounts checks RTE_JOB_MOUNTS: read-only by default, rw on demand, refused entries, and
// refused on kubernetes when the jobs' pods are in another namespace than the Runner's.
func TestJobMounts(t *testing.T) {
	t.Setenv("RTE_JOB_MOUNTS", "")
	if m, err := JobMounts(); err != nil || len(m) != 0 {
		t.Errorf("none: %v %v", m, err)
	}
	t.Setenv("RTE_JOB_MOUNTS", " /srv/roles:/etc/ansible/roles ,, /srv/py:/py:rw,/a:/b:ro")
	m, err := JobMounts()
	if err != nil || len(m) != 3 || m[0] != (JobMount{"/srv/roles", "/etc/ansible/roles", false}) || !m[1].Write || m[2].Write {
		t.Errorf("mounts: %v %v", m, err)
	}
	for _, bad := range []string{"/a", "/a:/b:rx", "a:/b", "/a:b", "/a:/b:ro:x"} {
		t.Setenv("RTE_JOB_MOUNTS", bad)
		if _, err := JobMounts(); err == nil {
			t.Errorf("%q is taken", bad)
		}
	}
	clear(t)
	t.Setenv("RTE_TOKEN", "token-0123456789abcdef")
	t.Setenv("CONTROLLER_URL", "https://forms.example.com")
	t.Setenv("RTE_JOB_MOUNTS", "a:/b")
	if p := Problems(); len(p) != 1 || !strings.Contains(p[0], "absolute") {
		t.Errorf("a relative mount: %v", p)
	}
	t.Setenv("RTE_JOB_MOUNTS", "/a:/b")
	t.Setenv("RTE_ENGINE", "kubernetes")
	was := ServiceAccount
	defer func() { ServiceAccount = was }()
	ServiceAccount = t.TempDir()
	t.Setenv("RTE_NAMESPACE", "")
	if p := Problems(); len(p) != 0 {
		t.Errorf("mounts on kubernetes: %v", p)
	}
	t.Setenv("RTE_NAMESPACE", "jobs")
	if p := Problems(); len(p) != 1 || !strings.Contains(p[0], "own namespace default, not RTE_NAMESPACE=jobs") {
		t.Errorf("mounts on kubernetes in another namespace: %v", p)
	}
	t.Setenv("RTE_NAMESPACE", "")
	t.Setenv("RTE_ENGINE", "docker")
	if p := Problems(); len(p) != 0 {
		t.Errorf("mounts on docker: %v", p)
	}
}

// TestJobScheduling checks the settings that place the jobs' pods: none by default, each read
// as its JSON, and one that is not JSON of its shape a problem that names it.
func TestJobScheduling(t *testing.T) {
	clear(t)
	sel, errSel := JobNodeSelector()
	tol, errTol := JobTolerations()
	aff, errAff := JobAffinity()
	res, errRes := JobResources()
	if sel != nil || tol != nil || aff != nil || res != nil || JobPriorityClassName() != "" || errors.Join(errSel, errTol, errAff, errRes) != nil {
		t.Errorf("none: %v %v %v %v %v", sel, tol, aff, res, errors.Join(errSel, errTol, errAff, errRes))
	}
	// the attach of a job's pod tried again 2 minutes, 2 seconds apart at most, by default
	if retry, err := JobAttachRetry(); retry != 2*time.Minute || err != nil {
		t.Errorf("attach by default: %s %v", retry, err)
	}
	if backoff, err := JobAttachBackoffMax(); backoff != 2*time.Second || err != nil {
		t.Errorf("backoff by default: %s %v", backoff, err)
	}
	t.Setenv("RTE_JOB_ATTACH_RETRY_SECONDS", " 300 ")
	t.Setenv("RTE_JOB_ATTACH_BACKOFF_SECONDS", "5")
	if retry, err := JobAttachRetry(); retry != 5*time.Minute || err != nil {
		t.Errorf("attach set: %s %v", retry, err)
	}
	if backoff, err := JobAttachBackoffMax(); backoff != 5*time.Second || err != nil {
		t.Errorf("backoff set: %s %v", backoff, err)
	}
	// 0: a single try
	t.Setenv("RTE_JOB_ATTACH_RETRY_SECONDS", "0")
	if retry, err := JobAttachRetry(); retry != 0 || err != nil {
		t.Errorf("no retry: %s %v", retry, err)
	}
	t.Setenv("RTE_JOB_ATTACH_RETRY_SECONDS", "")
	t.Setenv("RTE_JOB_NODE_SELECTOR", ` {"pool":"jobs"} `)
	t.Setenv("RTE_JOB_TOLERATIONS", `[{"key":"jobs","operator":"Exists","effect":"NoSchedule"}]`)
	t.Setenv("RTE_JOB_AFFINITY", `{"podAntiAffinity":{}}`)
	t.Setenv("RTE_JOB_RESOURCES", `{"requests":{"cpu":"250m"},"limits":{"memory":"1Gi"}}`)
	t.Setenv("RTE_JOB_PRIORITY_CLASS_NAME", " batch ")
	sel, errSel = JobNodeSelector()
	tol, errTol = JobTolerations()
	aff, errAff = JobAffinity()
	res, errRes = JobResources()
	if err := errors.Join(errSel, errTol, errAff, errRes); err != nil || sel["pool"] != "jobs" || tol[0]["key"] != "jobs" ||
		aff["podAntiAffinity"] == nil || res["limits"].(map[string]any)["memory"] != "1Gi" || JobPriorityClassName() != "batch" {
		t.Errorf("set: %v %v %v %v %v", sel, tol, aff, res, err)
	}
	t.Setenv("RTE_TOKEN", "token-0123456789abcdef")
	t.Setenv("CONTROLLER_URL", "https://forms.example.com")
	t.Setenv("RTE_ENGINE", "kubernetes")
	if p := Problems(); len(p) != 0 {
		t.Errorf("set: %v", p)
	}
	t.Setenv("RTE_JOB_RESOURCES", `null`)
	if res, err := JobResources(); res != nil || err != nil {
		t.Errorf("null resources: %v %v", res, err)
	}
	// a number is a quantity, a null one is left out
	t.Setenv("RTE_JOB_RESOURCES", `{"requests":{"cpu":0.5,"memory":"1.5Gi","ephemeral-storage":"1e9"},"limits":{"cpu":null}}`)
	if res, err := JobResources(); err != nil || res["requests"].(map[string]any)["cpu"] != 0.5 || len(res["limits"].(map[string]any)) != 0 {
		t.Errorf("quantities: %v %v", res, err)
	}
	for _, c := range []struct{ name, bad string }{{"RTE_JOB_NODE_SELECTOR", `{"pool":1}`}, {"RTE_JOB_TOLERATIONS", `{"key":"jobs"}`},
		{"RTE_JOB_AFFINITY", `[]`}, {"RTE_JOB_RESOURCES", `{"requests":`}, {"RTE_JOB_RESOURCES", `{"cpu":"1"}`}, {"RTE_JOB_RESOURCES", `{"requests":"x"}`},
		{"RTE_JOB_RESOURCES", `{"request":{"cpu":"1"}}`}, {"RTE_JOB_RESOURCES", `{"limits":{"memory":"2 GB"}}`},
		{"RTE_JOB_RESOURCES", `{"limits":{"cpu":"lots"}}`}, {"RTE_JOB_RESOURCES", `{"limits":{"cpu":true}}`},
		{"RTE_JOB_ATTACH_RETRY_SECONDS", "-1"}, {"RTE_JOB_ATTACH_RETRY_SECONDS", "3601"}, {"RTE_JOB_ATTACH_RETRY_SECONDS", "2m"},
		{"RTE_JOB_ATTACH_BACKOFF_SECONDS", "0"}, {"RTE_JOB_ATTACH_BACKOFF_SECONDS", "61"}} {
		was := os.Getenv(c.name)
		t.Setenv(c.name, c.bad)
		t.Setenv("RTE_ENGINE", "kubernetes")
		if p := Problems(); len(p) != 1 || !strings.HasPrefix(p[0], c.name) || !strings.Contains(p[0], " is not ") {
			t.Errorf("%s=%s: %v", c.name, c.bad, p)
		}
		// read on kubernetes only
		t.Setenv("RTE_ENGINE", "docker")
		if p := Problems(); len(p) != 0 {
			t.Errorf("docker, %s=%s: %v", c.name, c.bad, p)
		}
		t.Setenv(c.name, was)
	}
	t.Setenv("RTE_JOB_ATTACH_RETRY_SECONDS", "2m")
	if _, err := JobAttachRetry(); err == nil || err.Error() != `RTE_JOB_ATTACH_RETRY_SECONDS="2m" is not a whole number from 0 to 3600` {
		t.Errorf("a retry that is no number: %v", err)
	}
}

// TestImagesAllowed checks the images a job may name: any without RTE_IMAGES_ALLOWED, else only the
// ones a pattern matches whole, * standing for any text, slashes included.
func TestImagesAllowed(t *testing.T) {
	clear(t)
	if ImagesAllowed() != nil || !ImageAllowed("docker.io/anything:1") {
		t.Error("any image without RTE_IMAGES_ALLOWED")
	}
	t.Setenv("RTE_IMAGES_ALLOWED", " ghcr.io/ansibleforms/*, ,registry.example.com/team/*:7*, quay.io/exact:1 ")
	if s := strings.Join(ImagesAllowed(), "|"); s != "ghcr.io/ansibleforms/*|registry.example.com/team/*:7*|quay.io/exact:1" {
		t.Errorf("patterns %s", s)
	}
	for ref, want := range map[string]bool{
		"ghcr.io/ansibleforms/ansibleforms-rte-full:7": true,
		"ghcr.io/ansibleforms/deep/path:1":             true,
		"ghcr.io/other/rte:7":                          false,
		"registry.example.com/team/rte-netapp:7.9.0":   true,
		"registry.example.com/team/rte-netapp:8.0.0":   false,
		"registry.example.com/team/a/b:7":              true,
		"quay.io/exact:1":                              true,
		"quay.io/exact:12":                             false,
		"evil.example.com/ghcr.io/ansibleforms/rte:7":  false,
	} {
		if got := ImageAllowed(ref); got != want {
			t.Errorf("%s: %v", ref, got)
		}
	}
	for pattern, text := range map[string]string{"a*b*c": "ac", "x*yy": "xy", "ab*b": "ab"} {
		if globMatch(pattern, text) {
			t.Errorf("%s matched %s", pattern, text)
		}
	}
}
