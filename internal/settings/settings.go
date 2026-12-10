// Package settings reads the Runner's settings from its environment. Each one is read when it is
// asked for, so a test can set the environment first.
//
// The names, defaults and ranges are the controller's own Runner's (server/src/rte in the
// application, its socket/settings.js and config/*.config.js): a Runner set up for that one
// starts unchanged with this one, its folders where they were.
package settings

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ansibleforms/runner/internal/version"
)

// ─── where it keeps its files ─────────────────────────────────────────────────

// Persistent is the folder its default folders are in: the controller's own Runner's
// persistent folder, so a volume mounted there for it serves this one too. The tests move it.
var Persistent = "/app/dist/persistent"

// pathOr reads a folder's setting.
//
// Args:
//
//	name: the variable.
//	def: its folder under Persistent when it is not set.
//
// Returns:
//
//	The folder.
func pathOr(name, def string) string {
	if v := strings.TrimSpace(os.Getenv(name)); v != "" {
		return v
	}
	return filepath.Join(Persistent, def)
}

// SpoolDir is where a job's items wait until the controller stored them (RTE_SPOOL_PATH).
//
// Returns:
//
//	The folder.
func SpoolDir() string { return pathOr("RTE_SPOOL_PATH", "rte-spool") }

// CacheDir is where the files the controller sent for its jobs are kept (RTE_CACHE_PATH).
//
// Returns:
//
//	The folder.
func CacheDir() string { return pathOr("RTE_CACHE_PATH", "rte-files") }

// AnsiblePath is the local playbooks' folder (ANSIBLE_PATH).
//
// Returns:
//
//	The folder.
func AnsiblePath() string { return pathOr("ANSIBLE_PATH", "playbooks") }

// InventoryPath is the local inventories' folder (INVENTORY_PATH).
//
// Returns:
//
//	The folder.
func InventoryPath() string { return pathOr("INVENTORY_PATH", "inventories") }

// RepoPath is the folder the controller's repositories are in, when they are mounted (REPO_PATH).
//
// Returns:
//
//	The folder.
func RepoPath() string { return pathOr("REPO_PATH", "repositories") }

// ─── who it is ────────────────────────────────────────────────────────────────

// Modes are the ways a Runner meets its controller: it dials the controller, or the controller
// dials it. The controller's own Runner also has a database mode ; this one has not.
var Modes = []string{"outbound", "inbound"}

// Mode is how it meets the controller (RTE_MODE), lower case : outbound when it is not set.
//
// Returns:
//
//	The mode as it is set, else outbound ; Problems says when it is none of Modes.
func Mode() string {
	if m := strings.ToLower(strings.TrimSpace(os.Getenv("RTE_MODE"))); m != "" {
		return m
	}
	return "outbound"
}

// Port is the port it listens on: its probes, and the controller's socket in inbound mode (PORT,
// 8000 by default).
//
// Returns:
//
//	The port.
func Port() int {
	if p, err := strconv.Atoi(strings.TrimSpace(os.Getenv("PORT"))); err == nil && p > 0 && p < 65536 {
		return p
	}
	return 8000
}

// ListenHost is the address it listens on (LISTEN_HOST), every interface by default.
//
// Returns:
//
//	The host.
func ListenHost() string {
	if h := strings.TrimSpace(os.Getenv("LISTEN_HOST")); h != "" {
		return h
	}
	return "0.0.0.0"
}

// hostname is the host's name ; the tests replace it.
var hostname = os.Hostname

// Hostname is the host's name, empty when it cannot be read.
//
// Returns:
//
//	The name.
func Hostname() string {
	h, _ := hostname()
	return h
}

// NodeID is the name it goes by among the controller's nodes: rte-<hostname>-<port>, the same
// after a restart of the same container, as the controller's own Runner's.
//
// Returns:
//
//	The node id.
func NodeID() string { return fmt.Sprintf("rte-%s-%d", Hostname(), Port()) }

// Name is its name in the controller's Runners (RTE_NAME), its node id by default.
//
// Returns:
//
//	The name.
func Name() string {
	if n := strings.TrimSpace(os.Getenv("RTE_NAME")); n != "" {
		return n
	}
	return NodeID()
}

// Token is its own token (RTE_TOKEN): the controller keeps it for it once it joins, and seals
// each job's credentials with it.
//
// Returns:
//
//	The token.
func Token() string { return os.Getenv("RTE_TOKEN") }

// JoinToken is the join token (RTE_JOIN_TOKEN) that approves it at once, the first time.
//
// Returns:
//
//	The join token, empty when it has none.
func JoinToken() string { return strings.TrimSpace(os.Getenv("RTE_JOIN_TOKEN")) }

// URL is its own address, the one the controller dials in inbound mode (RTE_URL).
//
// Returns:
//
//	The address, empty when it is not set.
func URL() string { return strings.TrimSpace(os.Getenv("RTE_URL")) }

// ─── its controller ───────────────────────────────────────────────────────────

// ControllerURL is the controller's address (CONTROLLER_URL, APP_URL before 7.6 ; an empty one is
// not set).
//
// Returns:
//
//	The address, empty when neither is set.
func ControllerURL() string {
	if u := strings.TrimSpace(os.Getenv("CONTROLLER_URL")); u != "" {
		return u
	}
	return strings.TrimSpace(os.Getenv("APP_URL"))
}

// ControllerTLSVerify tells whether it checks the controller's certificate
// (CONTROLLER_TLS_VERIFY=0 : a self-signed one, in one trusted network only ; APP_TLS_VERIFY
// before 7.6 ; an empty one is not set).
//
// Returns:
//
//	False only when the setting is 0.
func ControllerTLSVerify() bool {
	if v := strings.TrimSpace(os.Getenv("CONTROLLER_TLS_VERIFY")); v != "" {
		return v != "0"
	}
	return strings.TrimSpace(os.Getenv("APP_TLS_VERIFY")) != "0"
}

// ─── its own HTTPS and metrics ────────────────────────────────────────────────

// HTTPS tells whether it serves HTTPS (HTTPS=1).
//
// Returns:
//
//	True when HTTPS is 1.
func HTTPS() bool { return strings.TrimSpace(os.Getenv("HTTPS")) == "1" }

// HTTPSCert is its certificate's file (HTTPS_CERT).
//
// Returns:
//
//	The file.
func HTTPSCert() string { return pathOr("HTTPS_CERT", filepath.Join("certificates", "cert.pem")) }

// HTTPSKey is its private key's file (HTTPS_KEY).
//
// Returns:
//
//	The file.
func HTTPSKey() string { return pathOr("HTTPS_KEY", filepath.Join("certificates", "key.pem")) }

// MetricsToken is the token /metrics asks for (METRICS_TOKEN) ; without one, /metrics is off.
//
// Returns:
//
//	The token.
func MetricsToken() string { return os.Getenv("METRICS_TOKEN") }

// ─── a playbook's run ─────────────────────────────────────────────────────────

// Image is the RTE image a job's container runs (RTE_IMAGE): python and ansible-core in it.
//
// Returns:
//
//	The image, ghcr.io/ansibleforms/ansibleforms-rte-core of the Runner's major version by
//	default.
func Image() string {
	if v := strings.TrimSpace(os.Getenv("RTE_IMAGE")); v != "" {
		return v
	}
	return "ghcr.io/ansibleforms/ansibleforms-rte-core:7"
}

// Engine is what runs the jobs' containers (RTE_ENGINE): docker, podman or kubernetes.
//
// Returns:
//
//	The engine: kubernetes by default in a pod (KUBERNETES_SERVICE_HOST set), else docker.
func Engine() string {
	if v := strings.ToLower(strings.TrimSpace(os.Getenv("RTE_ENGINE"))); v != "" {
		return v
	}
	if os.Getenv("KUBERNETES_SERVICE_HOST") != "" {
		return "kubernetes"
	}
	return "docker"
}

// ServiceAccount is the folder of a pod's service account.
var ServiceAccount = "/var/run/secrets/kubernetes.io/serviceaccount"

// Namespace is the namespace of the jobs' pods (RTE_NAMESPACE).
//
// Returns:
//
//	The namespace: the Runner's own pod's by default, else default.
func Namespace() string {
	if v := strings.TrimSpace(os.Getenv("RTE_NAMESPACE")); v != "" {
		return v
	}
	return OwnNamespace()
}

// OwnNamespace is the namespace of the Runner's own pod, as its service account says.
//
// Returns:
//
//	The namespace, default when the service account does not say it.
func OwnNamespace() string {
	if raw, err := os.ReadFile(filepath.Join(ServiceAccount, "namespace")); err == nil && strings.TrimSpace(string(raw)) != "" {
		return strings.TrimSpace(string(raw))
	}
	return "default"
}

// PodName is the name of the Runner's own pod (POD_NAME, set from the downward API), else its
// host name: a pod's host name is its name, unless its spec sets another one.
//
// Returns:
//
//	The pod's name.
func PodName() string {
	if v := strings.TrimSpace(os.Getenv("POD_NAME")); v != "" {
		return v
	}
	return Hostname()
}

// RunnerImage is the Runner's own image, which a job's pod copies its binary from
// (RTE_RUNNER_IMAGE).
//
// Returns:
//
//	The image, ghcr.io/ansibleforms/ansibleforms-rte-runner of the Runner's version by default.
func RunnerImage() string {
	if v := strings.TrimSpace(os.Getenv("RTE_RUNNER_IMAGE")); v != "" {
		return v
	}
	return "ghcr.io/ansibleforms/ansibleforms-rte-runner:" + version.App
}

// PullSecrets are the image pull secrets of the jobs' pods (RTE_IMAGE_PULL_SECRETS, a comma
// separated list).
//
// Returns:
//
//	The secrets' names ; none by default.
func PullSecrets() []string {
	var names []string
	for _, n := range strings.Split(os.Getenv("RTE_IMAGE_PULL_SECRETS"), ",") {
		if n = strings.TrimSpace(n); n != "" {
			names = append(names, n)
		}
	}
	return names
}

// ImagesAllowed are the images a job may name to run in (RTE_IMAGES_ALLOWED): patterns separated
// by commas, * standing for any text, slashes included (ghcr.io/myteam/*). None, the default: any
// image the controller sends, as the controller is trusted with the playbooks themselves.
//
// Returns:
//
//	The patterns ; none by default.
func ImagesAllowed() []string {
	var patterns []string
	for _, p := range strings.Split(os.Getenv("RTE_IMAGES_ALLOWED"), ",") {
		if p = strings.TrimSpace(p); p != "" {
			patterns = append(patterns, p)
		}
	}
	return patterns
}

// ImageAllowed tells whether a job may run in an image it names: always without RTE_IMAGES_ALLOWED,
// else when one of its patterns matches the whole reference.
//
// Args:
//
//	ref: the image's reference.
//
// Returns:
//
//	Whether it may.
func ImageAllowed(ref string) bool {
	patterns := ImagesAllowed()
	if len(patterns) == 0 {
		return true
	}
	for _, p := range patterns {
		if globMatch(p, ref) {
			return true
		}
	}
	return false
}

// globMatch matches a whole text against a pattern where * stands for any text.
//
// Args:
//
//	pattern: the pattern.
//	text: the text.
//
// Returns:
//
//	Whether it matches.
func globMatch(pattern, text string) bool {
	parts := strings.Split(pattern, "*")
	if len(parts) == 1 {
		return pattern == text
	}
	if !strings.HasPrefix(text, parts[0]) {
		return false
	}
	text = text[len(parts[0]):]
	last := parts[len(parts)-1]
	for _, mid := range parts[1 : len(parts)-1] {
		i := strings.Index(text, mid)
		if i < 0 {
			return false
		}
		text = text[i+len(mid):]
	}
	return strings.HasSuffix(text, last)
}

// EngineSocket is the engine's unix socket: RTE_ENGINE_SOCKET, else DOCKER_HOST (docker) or
// CONTAINER_HOST (podman) when they name a unix socket, else the engine's usual one.
//
// Returns:
//
//	The socket's path.
func EngineSocket() string {
	if v := strings.TrimSpace(os.Getenv("RTE_ENGINE_SOCKET")); v != "" {
		return strings.TrimPrefix(v, "unix://")
	}
	host, def := "DOCKER_HOST", "/var/run/docker.sock"
	if Engine() == "podman" {
		host, def = "CONTAINER_HOST", "/run/podman/podman.sock"
	}
	if v := strings.TrimSpace(os.Getenv(host)); strings.HasPrefix(v, "unix://") {
		return strings.TrimPrefix(v, "unix://")
	}
	return def
}

// JobEnv is the environment each job's container gets: the Runner's settings its job reads,
// those set only.
//
// Returns:
//
//	NAME=value lines.
func JobEnv() []string {
	var env []string
	for _, name := range []string{"LOG_LEVEL", "PROCESS_MAX_BUFFER", "MASK_EXTRAVARS_REGEX", "TZ", "PYTHONPATH"} {
		if v, ok := os.LookupEnv(name); ok {
			env = append(env, name+"="+v)
		}
	}
	return env
}

// JobMount is a host folder or file each job's container gets (RTE_JOB_MOUNTS).
type JobMount struct {
	// Host is the path as the Runner sees it: in a container of the same engine, translated to
	// the host's through that container's mounts ; else the host's own. On Kubernetes, a path
	// under one of the Runner's pod's volumes, which the job's pod mounts.
	Host string
	// Container is where the job sees it.
	Container string
	// Write is true for rw ; read-only by default.
	Write bool
}

// JobMounts are the host folders and files each job's container gets, as AWX's "Paths to expose
// to isolated jobs": RTE_JOB_MOUNTS, a comma separated list of host:container[:ro|rw], read-only
// unless rw. On Docker and Podman the first path is a host's folder or file ; on Kubernetes it
// is under one of the Runner's pod's volumes (a persistentVolumeClaim, a secret or a configMap),
// which each job's pod mounts.
//
// Returns:
//
//	The mounts ; none by default.
//
// Errors:
//
//	When an entry is not host:container[:ro|rw] with two absolute paths.
func JobMounts() ([]JobMount, error) {
	var mounts []JobMount
	for _, entry := range strings.Split(os.Getenv("RTE_JOB_MOUNTS"), ",") {
		if entry = strings.TrimSpace(entry); entry == "" {
			continue
		}
		parts := strings.Split(entry, ":")
		m := JobMount{}
		switch {
		case len(parts) == 2:
		case len(parts) == 3 && (parts[2] == "ro" || parts[2] == "rw"):
			m.Write = parts[2] == "rw"
		default:
			return nil, fmt.Errorf("RTE_JOB_MOUNTS entry %q is not host:container[:ro|rw]", entry)
		}
		m.Host, m.Container = parts[0], parts[1]
		if !filepath.IsAbs(m.Host) || !filepath.IsAbs(m.Container) {
			return nil, fmt.Errorf("RTE_JOB_MOUNTS entry %q needs two absolute paths", entry)
		}
		mounts = append(mounts, m)
	}
	return mounts, nil
}

// ─── where the jobs' pods run (Kubernetes) ────────────────────────────────────

// jobJSON reads a setting that holds a field of the jobs' pods as JSON.
//
// Args:
//
//	name: the variable.
//	what: what its JSON has to be, for the error.
//	out: what it is read into ; left alone when the variable is unset or blank.
//
// Errors:
//
//	When it is not JSON of that shape.
func jobJSON(name, what string, out any) error {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return nil
	}
	if err := json.Unmarshal([]byte(raw), out); err != nil {
		return fmt.Errorf("%s is not %s: %v", name, what, err)
	}
	return nil
}

// JobNodeSelector is the nodeSelector of the jobs' pods (RTE_JOB_NODE_SELECTOR, a JSON object of
// strings).
//
// Returns:
//
//	The node labels ; none by default.
//
// Errors:
//
//	When it is not a JSON object of strings.
func JobNodeSelector() (map[string]string, error) {
	var v map[string]string
	if err := jobJSON("RTE_JOB_NODE_SELECTOR", "a JSON object of strings", &v); err != nil {
		return nil, err
	}
	return v, nil
}

// JobTolerations are the tolerations of the jobs' pods (RTE_JOB_TOLERATIONS, a JSON array of
// objects).
//
// Returns:
//
//	The tolerations ; none by default.
//
// Errors:
//
//	When it is not a JSON array of objects.
func JobTolerations() ([]map[string]any, error) {
	var v []map[string]any
	if err := jobJSON("RTE_JOB_TOLERATIONS", "a JSON array of objects", &v); err != nil {
		return nil, err
	}
	return v, nil
}

// jobSeconds reads a setting of the jobs' pods that is a whole number of seconds.
//
// Args:
//
//	name: its variable.
//	def: its default, in seconds.
//	low, high: the seconds it may be.
//
// Returns:
//
//	The duration ; its default when it is not set.
//
// Errors:
//
//	When it is not a whole number from low to high.
func jobSeconds(name string, def, low, high int) (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return time.Duration(def) * time.Second, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < low || n > high {
		return 0, fmt.Errorf("%s=%q is not a whole number from %d to %d", name, raw, low, high)
	}
	return time.Duration(n) * time.Second, nil
}

// JobAttachRetry is how long the attach of a job's pod is tried again while the API answers
// 5xx, as it does on a node just added until its kubelet's serving certificate is approved
// (RTE_JOB_ATTACH_RETRY_SECONDS, 0 to 3600, 0 for no retry).
//
// Returns:
//
//	The duration ; 2 minutes by default.
//
// Errors:
//
//	When it is not a whole number of seconds from 0 to 3600.
func JobAttachRetry() (time.Duration, error) {
	return jobSeconds("RTE_JOB_ATTACH_RETRY_SECONDS", 120, 0, 3600)
}

// JobAttachBackoffMax is the longest wait between two tries of an attach, the wait starting at a
// second and doubled (RTE_JOB_ATTACH_BACKOFF_SECONDS, 1 to 60).
//
// Returns:
//
//	The duration ; 2 seconds by default.
//
// Errors:
//
//	When it is not a whole number of seconds from 1 to 60.
func JobAttachBackoffMax() (time.Duration, error) {
	return jobSeconds("RTE_JOB_ATTACH_BACKOFF_SECONDS", 2, 1, 60)
}

// JobAffinity is the affinity of the jobs' pods (RTE_JOB_AFFINITY, a JSON object). A claim only
// ReadWriteOnce still pins them to the Runner's node.
//
// Returns:
//
//	The affinity ; none by default.
//
// Errors:
//
//	When it is not a JSON object.
func JobAffinity() (map[string]any, error) {
	var v map[string]any
	if err := jobJSON("RTE_JOB_AFFINITY", "a JSON object", &v); err != nil {
		return nil, err
	}
	return v, nil
}

// JobPriorityClassName is the priority class of the jobs' pods (RTE_JOB_PRIORITY_CLASS_NAME).
//
// Returns:
//
//	The class ; none by default.
func JobPriorityClassName() string {
	return strings.TrimSpace(os.Getenv("RTE_JOB_PRIORITY_CLASS_NAME"))
}

// quantity is a Kubernetes quantity written as a string, such as 250m, 1.5, 2Gi or 1e3.
var quantity = regexp.MustCompile(`^[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([KMGTPE]i|[numkMGTPE]|[eE][+-]?[0-9]+)?$`)

// JobResources are the resources of a job's containers (RTE_JOB_RESOURCES, a JSON object with
// requests and limits, each an object of quantities).
//
// Returns:
//
//	The resources ; none by default, so a LimitRange gives its defaults. A null quantity is left
//	out.
//
// Errors:
//
//	When it is not a JSON object of requests and limits, or a quantity is not one.
func JobResources() (map[string]any, error) {
	const what = "a JSON object of requests and limits, each an object of quantities"
	var v map[string]map[string]any
	if err := jobJSON("RTE_JOB_RESOURCES", what, &v); err != nil {
		return nil, err
	}
	if v == nil {
		return nil, nil
	}
	out := map[string]any{}
	for k, quantities := range v {
		// a typo such as {"cpu":"1"} or "2 GB" would otherwise fail every job's pod, not the start
		if k != "requests" && k != "limits" {
			return nil, fmt.Errorf("RTE_JOB_RESOURCES is not %s: %q is neither requests nor limits", what, k)
		}
		for name, q := range quantities {
			switch q := q.(type) {
			case nil:
				delete(quantities, name)
			case float64:
			case string:
				if !quantity.MatchString(q) {
					return nil, fmt.Errorf("RTE_JOB_RESOURCES is not %s: %s.%s %q is not a quantity", what, k, name, q)
				}
			default:
				return nil, fmt.Errorf("RTE_JOB_RESOURCES is not %s: %s.%s is not a quantity", what, k, name)
			}
		}
		out[k] = quantities
	}
	return out, nil
}

// ProcessMaxBuffer is the most of a playbook's stream stored (PROCESS_MAX_BUFFER), 50 MiB by
// default.
//
// Returns:
//
//	The bytes.
func ProcessMaxBuffer() int {
	if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv("PROCESS_MAX_BUFFER"))); err == nil && n > 0 {
		return n
	}
	return 50 * 1024 * 1024
}

// MaskRegex is the keys whose values the events plugin masks (MASK_EXTRAVARS_REGEX).
//
// Returns:
//
//	The pattern.
func MaskRegex() string {
	if v := os.Getenv("MASK_EXTRAVARS_REGEX"); v != "" {
		return v
	}
	return "password|secret|token"
}

// ─── the settings the controller may also set ─────────────────────────────────

// Tunable is a setting the controller's Runner page may set over the environment's: its key in
// the controller's settings message, its variable, its range or its values, and its default.
type Tunable struct {
	// Key is its name in the controller's settings message.
	Key string
	// Env is its environment variable.
	Env string
	// Min and Max bound a number.
	Min, Max int
	// Values are an enum's values ; none for a number.
	Values []string
	// Def is its default: a number's, or an enum's.
	Def any
}

// Tunables are the settings the controller's Runner page may set, as the controller has them.
var Tunables = []Tunable{
	{Key: "maxJobs", Env: "RTE_MAX_JOBS", Min: 0, Max: 10000, Def: 10},
	{Key: "cacheMb", Env: "RTE_CACHE_MB", Min: 0, Max: 1048576, Def: 1024},
	{Key: "files", Env: "RTE_FILES", Values: []string{"transfer", "local"}, Def: "transfer"},
	{Key: "drainSeconds", Env: "RTE_DRAIN_SECONDS", Min: 0, Max: 86400, Def: 25},
}

// Parse reads a raw value of a tunable setting as the controller does: an enum's value in lower
// case among its values, a number a whole number in its range.
//
// Args:
//
//	raw: the value, from the environment (a string) or the controller (a string or a number).
//
// Returns:
//
//	The value (a string or an int), and false when it is empty or not one.
func (s Tunable) Parse(raw any) (any, bool) {
	var text string
	switch v := raw.(type) {
	case string:
		text = strings.TrimSpace(v)
	case float64:
		text = strconv.FormatFloat(v, 'f', -1, 64)
	case int:
		text = strconv.Itoa(v)
	default:
		return nil, false
	}
	if text == "" {
		return nil, false
	}
	if s.Values != nil {
		text = strings.ToLower(text)
		for _, v := range s.Values {
			if v == text {
				return v, true
			}
		}
		return nil, false
	}
	n, err := strconv.Atoi(text)
	if err != nil || n < s.Min || n > s.Max {
		return nil, false
	}
	return n, true
}

// FromEnv reads the tunable settings set in the environment, and says which are set but not
// valid.
//
// Returns:
//
//	The valid ones by their key, and a warning for each one that is set but not valid.
func FromEnv() (map[string]any, []string) {
	set := map[string]any{}
	var warnings []string
	for _, s := range Tunables {
		raw := os.Getenv(s.Env)
		if strings.TrimSpace(raw) == "" {
			continue
		}
		if v, ok := s.Parse(raw); ok {
			set[s.Key] = v
			continue
		}
		if s.Values != nil {
			warnings = append(warnings, fmt.Sprintf("%s=%q is not one of %s: %v is used", s.Env, raw, strings.Join(s.Values, ", "), s.Def))
		} else {
			warnings = append(warnings, fmt.Sprintf("%s=%q is not a whole number from %d to %d: %v is used", s.Env, raw, s.Min, s.Max, s.Def))
		}
	}
	return set, warnings
}

// ─── can it start ─────────────────────────────────────────────────────────────

// Problems says why the Runner cannot start, when it cannot: its mode, its token, the
// controller's address it dials, its own address for the controller to dial.
//
// Returns:
//
//	The problems ; none when it can start.
func Problems() []string {
	var problems []string
	switch Mode() {
	case "outbound":
		if ControllerURL() == "" {
			problems = append(problems, "set CONTROLLER_URL, the controller's address it dials")
		}
	case "inbound":
		if ControllerURL() != "" && URL() == "" {
			problems = append(problems, "set RTE_URL, its own address the controller dials")
		}
	case "database":
		problems = append(problems, "set RTE_MODE to outbound or inbound: the database mode is the controller's own Runner's, until 8.0")
	default:
		problems = append(problems, fmt.Sprintf("RTE_MODE=%q is not a mode: set outbound or inbound", Mode()))
	}
	if e := Engine(); e != "docker" && e != "podman" && e != "kubernetes" {
		problems = append(problems, fmt.Sprintf("RTE_ENGINE=%q is not an engine: set docker, podman or kubernetes", e))
	}
	if mounts, err := JobMounts(); err != nil {
		problems = append(problems, err.Error())
	} else if len(mounts) > 0 && Engine() == "kubernetes" && Namespace() != OwnNamespace() {
		// a pod mounts only the claims, secrets and config maps of its own namespace
		problems = append(problems, fmt.Sprintf("RTE_JOB_MOUNTS on kubernetes needs the jobs' pods in the Runner's own namespace %s, not RTE_NAMESPACE=%s", OwnNamespace(), Namespace()))
	}
	if Engine() == "kubernetes" {
		// only the kubernetes engine reads them: a Docker Runner is not stopped by them
		_, errSelector := JobNodeSelector()
		_, errTolerations := JobTolerations()
		_, errAffinity := JobAffinity()
		_, errResources := JobResources()
		_, errAttach := JobAttachRetry()
		_, errBackoff := JobAttachBackoffMax()
		for _, err := range []error{errSelector, errTolerations, errAffinity, errResources, errAttach, errBackoff} {
			if err != nil {
				problems = append(problems, err.Error())
			}
		}
	}
	if len(Token()) < 16 {
		problems = append(problems, "set RTE_TOKEN (at least 16 characters)")
	}
	return problems
}
