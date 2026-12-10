// Package kubernetes is the engine of Kubernetes: its API, without client-go. A job's container
// is a pod of its own in the Runner's namespace: an init container of the Runner's image copies
// its binary into an emptyDir, and the job's container (RTE_IMAGE) runs it, its stdin attached
// through the API once it runs. Its stdin stays open after the job (stdinOnce false): a pause or a
// resume is written on it later through an attach of its own. A stop lowers the pod's activeDeadlineSeconds, so the kubelet
// sends a SIGTERM and keeps the pod and its logs until the Runner removes it.
//
// With RTE_JOB_MOUNTS, each job's pod also mounts the volumes of the Runner's own pod those paths
// are on (a persistentVolumeClaim, a secret or a configMap), at the paths the job sees them: a
// claim only ReadWriteOnce pins the job's pod to the Runner's node, where it is attached.
//
// RTE_JOB_NODE_SELECTOR, RTE_JOB_TOLERATIONS, RTE_JOB_AFFINITY, RTE_JOB_PRIORITY_CLASS_NAME and
// RTE_JOB_RESOURCES place each job's pod and size its containers, the agent's included ; a claim's
// pin is added to each required node term of the affinity.
//
// RTE_JOB_ATTACH_RETRY_SECONDS and RTE_JOB_ATTACH_BACKOFF_SECONDS try again an attach the API
// answers 5xx, as on a node just added until its kubelet's serving certificate is approved.
//
// The Runner's service account needs a Role on pods (create, get, list, patch, delete), pods/log
// (get), pods/attach (create, get) and persistentvolumeclaims (get): deploy/kubernetes-rbac.yaml.
package kubernetes

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/ansibleforms/runner/internal/engine"
	"github.com/ansibleforms/runner/internal/logger"
)

// Where a job's pod keeps the Runner's binary, and the binary in the Runner's image.
const (
	AgentDir    = "/.ansibleforms"
	AgentPath   = AgentDir + "/ansibleforms-rte-runner"
	ImageBinary = "/usr/local/bin/ansibleforms-rte-runner"
)

// Labels of a job's pod.
const (
	LabelJob    = "ansibleforms.job"
	LabelRunner = "ansibleforms.runner"
)

// What the tests replace: how often a pod starting is looked at, how long it may take, and the
// first wait before an attach is tried again.
var (
	pollEvery       = time.Second
	startTimeout    = 10 * time.Minute
	attachFirstWait = time.Second
)

// Config is how the Runner reaches the cluster, and what its pods are.
type Config struct {
	// API is the API server's address (https://host:port).
	API string
	// TokenFile is the service account's token, read again at each call (it rotates).
	TokenFile string
	// CA is the API server's certificate authority, as PEM ; none for the host's.
	CA []byte
	// Namespace is where the pods go.
	Namespace string
	// Runner is the Runner's id, its pods' label.
	Runner string
	// RunnerImage is the Runner's own image, its binary copied from it.
	RunnerImage string
	// PullSecrets are the image pull secrets of its pods.
	PullSecrets []string
	// Env is the environment each pod's job gets.
	Env []string
	// Self is the Runner's own pod, whose volumes Mounts are on.
	Self string
	// Mounts are the paths of the Runner's pod each job's pod gets (RTE_JOB_MOUNTS).
	Mounts []Mount
	// NodeSelector is the jobs' pods' nodeSelector (RTE_JOB_NODE_SELECTOR).
	NodeSelector map[string]string
	// Tolerations are the jobs' pods' tolerations (RTE_JOB_TOLERATIONS).
	Tolerations []map[string]any
	// Affinity is the jobs' pods' affinity (RTE_JOB_AFFINITY), a claim's pin added to it.
	Affinity map[string]any
	// PriorityClassName is the jobs' pods' priority class (RTE_JOB_PRIORITY_CLASS_NAME).
	PriorityClassName string
	// Resources are the requests and limits of a job's containers (RTE_JOB_RESOURCES).
	Resources map[string]any
	// AttachRetry is how long an attach the API answers 5xx is tried again
	// (RTE_JOB_ATTACH_RETRY_SECONDS) ; zero for a single try.
	AttachRetry time.Duration
	// AttachBackoffMax is the longest wait between two tries of an attach
	// (RTE_JOB_ATTACH_BACKOFF_SECONDS).
	AttachBackoffMax time.Duration
}

// Mount is a path of the Runner's pod each job's pod gets (RTE_JOB_MOUNTS).
type Mount struct {
	// Source is the path in the Runner's container: on one of its pod's volumes.
	Source string
	// Target is where the job sees it.
	Target string
	// Write is true for rw ; read-only by default.
	Write bool
}

// InCluster is the Config of a Runner in a pod: the API from KUBERNETES_SERVICE_HOST and
// KUBERNETES_SERVICE_PORT, the service account's token and certificate authority.
//
// Args:
//
//	serviceAccount: the folder of the pod's service account.
//
// Returns:
//
//	The config, its namespace, runner, images and environment to fill.
//
// Errors:
//
//	When the Runner is not in a pod, or its service account's certificate authority cannot be
//	read.
func InCluster(serviceAccount string) (Config, error) {
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return Config{}, errors.New("not in a pod: KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT are not set")
	}
	ca, err := os.ReadFile(filepath.Join(serviceAccount, "ca.crt"))
	if err != nil {
		return Config{}, fmt.Errorf("the service account's certificate authority cannot be read: %v", err)
	}
	return Config{API: "https://" + net.JoinHostPort(host, port), TokenFile: filepath.Join(serviceAccount, "token"), CA: ca}, nil
}

// Engine is a Kubernetes cluster.
type Engine struct {
	cfg Config
	// StopSeconds is how long a stopped pod has to end its job before it is killed.
	StopSeconds int
	client      *http.Client
	// mu guards shared, read from the Runner's pod on the first job that finds it (resolve)
	mu     sync.Mutex
	shared *shared
}

// New makes an engine.
//
// Args:
//
//	cfg: how it reaches the cluster.
//
// Returns:
//
//	The engine.
//
// Errors:
//
//	When the certificate authority holds no certificate.
func New(cfg Config) (*Engine, error) {
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if len(cfg.CA) > 0 {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(cfg.CA) {
			return nil, errors.New("the cluster's certificate authority holds no certificate")
		}
		tlsCfg.RootCAs = pool
	}
	cfg.API = strings.TrimRight(cfg.API, "/")
	return &Engine{cfg: cfg, StopSeconds: 60, client: &http.Client{Transport: &http.Transport{TLSClientConfig: tlsCfg}}}, nil
}

// ─── the API ──────────────────────────────────────────────────────────────────

// apiError is what the API answered when it refused.
type apiError struct {
	status  int
	message string
}

func (a *apiError) Error() string { return fmt.Sprintf("%s (%d)", a.message, a.status) }

// headers are a call's headers: its token.
//
// Returns:
//
//	The headers.
//
// Errors:
//
//	When the token cannot be read.
func (e *Engine) headers() (http.Header, error) {
	h := http.Header{}
	if e.cfg.TokenFile != "" {
		token, err := os.ReadFile(e.cfg.TokenFile)
		if err != nil {
			return nil, fmt.Errorf("the service account's token cannot be read: %v", err)
		}
		h.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	}
	return h, nil
}

// call calls the API.
//
// Args:
//
//	ctx: its context.
//	method: the HTTP method.
//	path: the path under the namespace (/pods/<name>), with its query.
//	body: what goes, as JSON ; nil for nothing.
//	contentType: its type.
//
// Returns:
//
//	The response, its body to close ; only a 2xx.
//
// Errors:
//
//	When the API cannot be reached, or refuses (an apiError).
func (e *Engine) call(ctx context.Context, method, path string, body any, contentType string) (*http.Response, error) {
	var in io.Reader
	if body != nil {
		// what goes is the engine's own maps: always JSON
		raw, _ := json.Marshal(body)
		in = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, e.cfg.API+"/api/v1/namespaces/"+url.PathEscape(e.cfg.Namespace)+path, in)
	if err != nil {
		return nil, err
	}
	h, err := e.headers()
	if err != nil {
		return nil, err
	}
	req.Header = h
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	res, err := e.client.Do(req)
	if err != nil {
		return nil, err
	}
	if res.StatusCode >= 300 {
		defer res.Body.Close()
		return nil, &apiError{status: res.StatusCode, message: apiMessage(res.Body)}
	}
	return res, nil
}

// apiMessage is what the API said when it refused: its Status's message, else its text.
func apiMessage(body io.Reader) string {
	var status struct {
		Message string `json:"message"`
	}
	raw, _ := io.ReadAll(io.LimitReader(body, 64*1024))
	if json.Unmarshal(raw, &status) != nil || status.Message == "" {
		return strings.TrimSpace(string(raw))
	}
	return status.Message
}

// callJSON calls the API, and reads its JSON answer.
//
// Args:
//
//	ctx: its context.
//	method: the HTTP method.
//	path: the path.
//	body: what goes ; nil for nothing.
//	contentType: its type.
//	out: what the answer is read into ; nil to drop it.
//
// Errors:
//
//	When the call fails.
func (e *Engine) callJSON(ctx context.Context, method, path string, body any, contentType string, out any) error {
	res, err := e.call(ctx, method, path, body, contentType)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if out == nil {
		_, _ = io.Copy(io.Discard, res.Body)
		return nil
	}
	return json.NewDecoder(res.Body).Decode(out)
}

// notFound tells the API said there is no such thing.
func notFound(err error) bool {
	var a *apiError
	return errors.As(err, &a) && a.status == http.StatusNotFound
}

// ─── a job's pod ──────────────────────────────────────────────────────────────

// labelValue is a value a label takes: at most 63 letters, digits, dashes, dots and underscores,
// a letter or a digit at each end ; a longer one cut and given a hash of the whole.
//
// Args:
//
//	v: the value.
//
// Returns:
//
//	The label's value.
func labelValue(v string) string {
	v = regexp.MustCompile(`[^A-Za-z0-9._-]`).ReplaceAllString(v, "-")
	if len(v) > 63 {
		sum := sha256.Sum256([]byte(v))
		v = v[:54] + "-" + hex.EncodeToString(sum[:])[:8]
	}
	return strings.Trim(v, "-._")
}

// pod is a job's pod.
//
// Args:
//
//	spec: its job and image.
//	sh: the Runner's pod's volumes it mounts (RTE_JOB_MOUNTS), its node and its fsGroup.
//
// Returns:
//
//	The pod, as the API takes it.
func (e *Engine) pod(spec engine.Spec, sh *shared) map[string]any {
	env := []map[string]string{{"name": "AF_JOB_LOGS", "value": "off"}}
	for _, kv := range e.cfg.Env {
		name, value, _ := strings.Cut(kv, "=")
		env = append(env, map[string]string{"name": name, "value": value})
	}
	var secrets []map[string]string
	for _, s := range e.cfg.PullSecrets {
		secrets = append(secrets, map[string]string{"name": s})
	}
	agent := []map[string]any{{"name": "agent", "mountPath": AgentDir}}
	volumes := append([]map[string]any{{"name": "agent", "emptyDir": map[string]any{}}}, sh.volumes...)
	mounts := append([]map[string]any{{"name": "agent", "mountPath": AgentDir, "readOnly": true}}, sh.mounts...)
	// what the restricted Pod Security Standard asks : the images run as node (1000), a name the
	// kubelet cannot check against runAsNonRoot, so the uid is given ; the Runner's fsGroup kept,
	// so its volumes' files read as they read for the Runner
	security := map[string]any{
		"runAsNonRoot": true, "runAsUser": JobUID, "runAsGroup": JobUID,
		"seccompProfile": map[string]any{"type": "RuntimeDefault"},
	}
	if sh.fsGroup != nil {
		security["fsGroup"] = *sh.fsGroup
	}
	job := map[string]any{
		"name": "job", "image": spec.Image, "command": []string{AgentPath, "job"}, "env": env,
		"stdin": true, "stdinOnce": false, "tty": false,
		"volumeMounts":    mounts,
		"securityContext": containerSecurity,
	}
	init := map[string]any{
		"name": "agent", "image": e.cfg.RunnerImage, "command": []string{"cp", ImageBinary, AgentPath}, "volumeMounts": agent,
		"securityContext": containerSecurity,
	}
	if len(e.cfg.Resources) > 0 {
		// the init container too: a ResourceQuota refuses a pod with a container that asks for nothing
		job["resources"] = e.cfg.Resources
		init["resources"] = e.cfg.Resources
	}
	podSpec := map[string]any{
		"restartPolicy": "Never", "terminationGracePeriodSeconds": e.StopSeconds,
		"automountServiceAccountToken": false, "enableServiceLinks": false,
		"imagePullSecrets": secrets,
		"volumes":          volumes,
		"securityContext":  security,
		"initContainers":   []map[string]any{init},
		"containers":       []map[string]any{job},
	}
	if len(e.cfg.NodeSelector) > 0 {
		podSpec["nodeSelector"] = e.cfg.NodeSelector
	}
	if len(e.cfg.Tolerations) > 0 {
		podSpec["tolerations"] = e.cfg.Tolerations
	}
	if e.cfg.PriorityClassName != "" {
		podSpec["priorityClassName"] = e.cfg.PriorityClassName
	}
	if a := affinity(e.cfg.Affinity, sh.node); len(a) > 0 {
		podSpec["affinity"] = a
	}
	return map[string]any{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]any{
			"generateName": fmt.Sprintf("af-job-%d-", spec.JobID),
			"labels":       map[string]string{LabelJob: strconv.FormatInt(spec.JobID, 10), LabelRunner: labelValue(e.cfg.Runner)},
		},
		"spec": podSpec,
	}
}

// affinity is a job's pod's affinity: RTE_JOB_AFFINITY's, and when a claim only ReadWriteOnce
// pins the pod to the Runner's node, that node added to each of its required node terms, which
// are ORed, so the pin holds whichever term matches.
//
// Args:
//
//	user: RTE_JOB_AFFINITY's affinity, left unchanged ; nil for none.
//	node: the Runner's node the pod is pinned to ; empty for none.
//
// Returns:
//
//	The affinity ; nil for none.
func affinity(user map[string]any, node string) map[string]any {
	if node == "" {
		return user
	}
	// a copy: the same affinity is every job's
	var out map[string]any
	raw, _ := json.Marshal(user)
	_ = json.Unmarshal(raw, &out)
	if out == nil {
		out = map[string]any{}
	}
	nodeAffinity, _ := out["nodeAffinity"].(map[string]any)
	if nodeAffinity == nil {
		nodeAffinity = map[string]any{}
		out["nodeAffinity"] = nodeAffinity
	}
	required, _ := nodeAffinity["requiredDuringSchedulingIgnoredDuringExecution"].(map[string]any)
	if required == nil {
		required = map[string]any{}
		nodeAffinity["requiredDuringSchedulingIgnoredDuringExecution"] = required
	}
	terms, _ := required["nodeSelectorTerms"].([]any)
	if len(terms) == 0 {
		terms = []any{map[string]any{}}
	}
	pin := map[string]any{"key": "metadata.name", "operator": "In", "values": []string{node}}
	for _, t := range terms {
		// a term that is no object is left for the API to refuse
		if term, ok := t.(map[string]any); ok {
			fields, _ := term["matchFields"].([]any)
			term["matchFields"] = append(fields, pin)
		}
	}
	required["nodeSelectorTerms"] = terms
	return out
}

// ─── the Runner's pod's volumes in the jobs (RTE_JOB_MOUNTS) ─────────────────

// shared is what a job's pod gets of the Runner's own pod: the volumes its mounts are on, the
// job container's mounts of them, the node it is pinned to, and the Runner's fsGroup.
type shared struct {
	volumes []map[string]any
	mounts  []map[string]any
	node    string
	fsGroup *int64
}

// selfPod is what the Runner reads of its own pod: its node, fsGroup, volumes and mounts.
type selfPod struct {
	Spec struct {
		NodeName        string `json:"nodeName"`
		SecurityContext struct {
			FSGroup *int64 `json:"fsGroup"`
		} `json:"securityContext"`
		Volumes []struct {
			Name                  string `json:"name"`
			PersistentVolumeClaim *struct {
				ClaimName string `json:"claimName"`
				ReadOnly  bool   `json:"readOnly"`
			} `json:"persistentVolumeClaim"`
			Secret    json.RawMessage `json:"secret"`
			ConfigMap json.RawMessage `json:"configMap"`
		} `json:"volumes"`
		Containers []struct {
			VolumeMounts []volumeMount `json:"volumeMounts"`
		} `json:"containers"`
	} `json:"spec"`
}

// volumeMount is a container's mount of one of its pod's volumes.
type volumeMount struct {
	Name        string `json:"name"`
	MountPath   string `json:"mountPath"`
	SubPath     string `json:"subPath"`
	SubPathExpr string `json:"subPathExpr"`
	ReadOnly    bool   `json:"readOnly"`
}

// sharedVolumes is what each job's pod gets of the Runner's pod, read once: again on the next job
// when it could not be read.
//
// Args:
//
//	ctx: its context.
//
// Returns:
//
//	What the job's pod gets ; nothing without RTE_JOB_MOUNTS.
//
// Errors:
//
//	When the Runner's pod or a claim cannot be read, or a mount is on no volume a job's pod
//	can mount.
func (e *Engine) sharedVolumes(ctx context.Context) (*shared, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.shared != nil {
		return e.shared, nil
	}
	sh, err := e.resolve(ctx)
	if err != nil {
		return nil, err
	}
	e.shared = sh
	return sh, nil
}

// resolve reads the Runner's own pod and finds the volume each of its mounts is on: the mount of
// its containers whose path holds it, the longest one, and that mount's volume. A job's pod
// mounts the same volume (a subPath for a path below the mount's), read-only unless rw. A claim
// whose access modes are only ReadWriteOnce pins it to the Runner's node ; ReadWriteMany or
// ReadOnlyMany, secrets and config maps do not.
//
// Args:
//
//	ctx: its context.
//
// Returns:
//
//	What the job's pod gets.
//
// Errors:
//
//	When the Runner's pod or a claim cannot be read, a path is on no volume, on one with a
//	subPathExpr, on a volume that is no persistentVolumeClaim, secret or configMap, or on a
//	ReadWriteOncePod claim.
func (e *Engine) resolve(ctx context.Context) (*shared, error) {
	sh := &shared{}
	if len(e.cfg.Mounts) == 0 {
		return sh, nil
	}
	// step 1 : the Runner's own pod
	var self selfPod
	if err := e.callJSON(ctx, http.MethodGet, "/pods/"+url.PathEscape(e.cfg.Self), nil, "", &self); err != nil {
		return nil, fmt.Errorf("the runner's pod %s cannot be read: %v", e.cfg.Self, err)
	}
	sh.fsGroup = self.Spec.SecurityContext.FSGroup
	// step 2 : each path's volume, given once to the job's pod
	names := map[string]string{}
	for _, m := range e.cfg.Mounts {
		var best *volumeMount
		for _, c := range self.Spec.Containers {
			for i, vm := range c.VolumeMounts {
				dest := strings.TrimSuffix(vm.MountPath, "/")
				if (m.Source == dest || strings.HasPrefix(m.Source, dest+"/")) && (best == nil || len(vm.MountPath) > len(best.MountPath)) {
					best = &c.VolumeMounts[i]
				}
			}
		}
		if best == nil {
			return nil, fmt.Errorf("%s is on none of the volumes of the runner's pod %s", m.Source, e.cfg.Self)
		}
		if best.SubPathExpr != "" {
			return nil, fmt.Errorf("%s is on the volume %s, mounted with a subPathExpr", m.Source, best.Name)
		}
		name, ok := names[best.Name]
		if !ok {
			name = fmt.Sprintf("shared-%d", len(names))
			volume, node, err := e.volume(ctx, self, best.Name, name)
			if err != nil {
				return nil, fmt.Errorf("%s: %v", m.Source, err)
			}
			if node {
				sh.node = self.Spec.NodeName
			}
			names[best.Name] = name
			sh.volumes = append(sh.volumes, volume)
		}
		mount := map[string]any{"name": name, "mountPath": m.Target, "readOnly": best.ReadOnly || !m.Write}
		rel := strings.TrimPrefix(strings.TrimPrefix(m.Source, strings.TrimSuffix(best.MountPath, "/")), "/")
		if sub := strings.Trim(best.SubPath+"/"+rel, "/"); sub != "" {
			mount["subPath"] = sub
		}
		sh.mounts = append(sh.mounts, mount)
	}
	return sh, nil
}

// volume is a job's pod's copy of one of the Runner's pod's volumes.
//
// Args:
//
//	ctx: its context.
//	self: the Runner's pod.
//	from: the volume's name in the Runner's pod.
//	name: its name in the job's pod.
//
// Returns:
//
//	The volume, and true when it pins the job's pod to the Runner's node: a claim only
//	ReadWriteOnce.
//
// Errors:
//
//	When it is no persistentVolumeClaim, secret or configMap, its claim cannot be read, or the
//	claim is ReadWriteOncePod.
func (e *Engine) volume(ctx context.Context, self selfPod, from, name string) (map[string]any, bool, error) {
	for _, v := range self.Spec.Volumes {
		if v.Name != from {
			continue
		}
		switch {
		case v.PersistentVolumeClaim != nil:
			claim := v.PersistentVolumeClaim.ClaimName
			var pvc struct {
				Spec struct {
					AccessModes []string `json:"accessModes"`
				} `json:"spec"`
			}
			if err := e.callJSON(ctx, http.MethodGet, "/persistentvolumeclaims/"+url.PathEscape(claim), nil, "", &pvc); err != nil {
				return nil, false, fmt.Errorf("the claim %s cannot be read: %v", claim, err)
			}
			modes := map[string]bool{}
			for _, mode := range pvc.Spec.AccessModes {
				modes[mode] = true
			}
			if modes["ReadWriteOncePod"] {
				return nil, false, fmt.Errorf("the claim %s is ReadWriteOncePod: no other pod can mount it", claim)
			}
			volume := map[string]any{"name": name, "persistentVolumeClaim": map[string]any{"claimName": claim, "readOnly": v.PersistentVolumeClaim.ReadOnly}}
			return volume, !modes["ReadWriteMany"] && !modes["ReadOnlyMany"], nil
		case v.Secret != nil:
			return map[string]any{"name": name, "secret": v.Secret}, false, nil
		case v.ConfigMap != nil:
			return map[string]any{"name": name, "configMap": v.ConfigMap}, false, nil
		}
		return nil, false, fmt.Errorf("the volume %s is no persistentVolumeClaim, secret or configMap", from)
	}
	// a mount names a volume of its pod: the API checks it
	return nil, false, fmt.Errorf("the volume %s is not in the runner's pod", from)
}

// podInfo is what the Runner reads of a pod.
type podInfo struct {
	Metadata struct {
		Name   string            `json:"name"`
		Labels map[string]string `json:"labels"`
	} `json:"metadata"`
	Status struct {
		Phase                 string            `json:"phase"`
		Reason                string            `json:"reason"`
		Conditions            []podCondition    `json:"conditions"`
		InitContainerStatuses []containerStatus `json:"initContainerStatuses"`
		ContainerStatuses     []containerStatus `json:"containerStatuses"`
	} `json:"status"`
}

// podCondition is a condition of a pod, such as PodScheduled.
type podCondition struct {
	Type    string `json:"type"`
	Status  string `json:"status"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

// unscheduled is why the scheduler places a pod nowhere, after ": " ; empty when it does.
//
// Args:
//
//	p: the pod.
//
// Returns:
//
//	The scheduler's reason and message ; empty for none.
func unscheduled(p podInfo) string {
	for _, c := range p.Status.Conditions {
		if c.Type == "PodScheduled" && c.Status == "False" {
			return fmt.Sprintf(": %s: %s", c.Reason, c.Message)
		}
	}
	return ""
}

// containerStatus is a container's state in a pod.
type containerStatus struct {
	Name  string `json:"name"`
	State struct {
		Waiting *struct {
			Reason  string `json:"reason"`
			Message string `json:"message"`
		} `json:"waiting"`
		Running    *struct{} `json:"running"`
		Terminated *struct {
			ExitCode int    `json:"exitCode"`
			Reason   string `json:"reason"`
		} `json:"terminated"`
	} `json:"state"`
}

// JobUID is the uid and gid a job's containers run as : the node user of the RTE images.
const JobUID = 1000

// containerSecurity is each container's part of the restricted Pod Security Standard.
var containerSecurity = map[string]any{
	"allowPrivilegeEscalation": false,
	"capabilities":             map[string]any{"drop": []string{"ALL"}},
}

// stuck are the reasons a container waits that it does not get past by itself.
var stuck = map[string]bool{"ErrImagePull": true, "ImagePullBackOff": true, "InvalidImageName": true, "CreateContainerConfigError": true, "CreateContainerError": true}

// get reads a pod.
func (e *Engine) get(ctx context.Context, name string) (podInfo, error) {
	var p podInfo
	err := e.callJSON(ctx, http.MethodGet, "/pods/"+url.PathEscape(name), nil, "", &p)
	return p, err
}

// waitRunning waits for a pod's job container to run.
//
// Args:
//
//	ctx: its context.
//	name: the pod.
//
// Errors:
//
//	When it ended first, is stuck (an image it cannot pull), or takes longer than startTimeout,
//	the scheduler's reason included when it placed the pod nowhere.
func (e *Engine) waitRunning(ctx context.Context, name string) error {
	deadline := time.Now().Add(startTimeout)
	for {
		p, err := e.get(ctx, name)
		if err != nil {
			return err
		}
		for _, c := range append(p.Status.InitContainerStatuses, p.Status.ContainerStatuses...) {
			if w := c.State.Waiting; w != nil && stuck[w.Reason] {
				return fmt.Errorf("its %s container cannot start: %s: %s", c.Name, w.Reason, w.Message)
			}
			if t := c.State.Terminated; t != nil && t.ExitCode != 0 {
				return fmt.Errorf("its %s container ended at once (status %d, %s)", c.Name, t.ExitCode, t.Reason)
			}
			if c.Name == "job" && c.State.Running != nil {
				return nil
			}
		}
		if p.Status.Phase == "Succeeded" || p.Status.Phase == "Failed" {
			return fmt.Errorf("it ended before its job came (%s %s)", p.Status.Phase, p.Status.Reason)
		}
		if time.Now().After(deadline) {
			// a selector, affinity or taint no node meets: the scheduler says which
			return fmt.Errorf("it did not start in %s%s", startTimeout, unscheduled(p))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollEvery):
		}
	}
}

// Start starts a job's pod: created, waited for until its job container runs, its stdin
// attached and the job written on it. A pod that cannot be started is removed.
func (e *Engine) Start(ctx context.Context, spec engine.Spec, stdin io.Reader) (string, error) {
	sh, err := e.sharedVolumes(ctx)
	if err != nil {
		return "", fmt.Errorf("RTE_JOB_MOUNTS: %v", err)
	}
	var created podInfo
	// not cancelled: a pod created must be known, so it can be removed
	if err := e.callJSON(context.WithoutCancel(ctx), http.MethodPost, "/pods", e.pod(spec, sh), "application/json", &created); err != nil {
		return "", err
	}
	name := created.Metadata.Name
	err = e.waitRunning(ctx, name)
	if err == nil {
		err = e.attach(ctx, name, stdin)
	}
	if err != nil {
		_ = e.Remove(context.WithoutCancel(ctx), name)
		return "", fmt.Errorf("the job's pod %s: %v", name, err)
	}
	return name, nil
}

// Send writes on a running pod's stdin through an attach of its own: the pod's stdin stays open
// after it (stdinOnce false).
func (e *Engine) Send(ctx context.Context, name string, data []byte) error {
	return e.attach(ctx, name, bytes.NewReader(data))
}

// dial opens a pod's attach websocket. A node just added is Ready before its kubelet's serving
// certificate is approved, and the API answers 5xx until it is: such an answer is tried again.
//
// Args:
//
//	ctx: its context.
//	name: the pod.
//	target: the attach's address.
//
// Returns:
//
//	The socket.
//
// Errors:
//
//	When the token cannot be read, the API refuses the attach (an answer below 500), the job
//	container ended, the context ends, or the API still answers 5xx after AttachRetry: the
//	API's message said, and how many tries it took.
func (e *Engine) dial(ctx context.Context, name, target string) (*websocket.Conn, error) {
	start := time.Now()
	deadline := start.Add(e.cfg.AttachRetry)
	wait := attachFirstWait
	for tries := 1; ; tries++ {
		// the token read at each try: it rotates
		h, err := e.headers()
		if err != nil {
			return nil, err
		}
		conn, res, err := websocket.Dial(ctx, target, &websocket.DialOptions{HTTPClient: e.client, HTTPHeader: h, Subprotocols: []string{"v5.channel.k8s.io", "v4.channel.k8s.io"}})
		if err == nil {
			if tries > 1 {
				// how long a new node's certificate took, to tune RTE_JOB_ATTACH_RETRY_SECONDS by
				logger.Notice("Kubernetes: pod %s attached after %d tries in %s", name, tries, time.Since(start).Round(time.Second))
			}
			return conn, nil
		}
		// the handshake's error gives the status only: the API's message says why
		why := err.Error()
		if res != nil && res.Body != nil {
			if msg := apiMessage(res.Body); msg != "" {
				why += ": " + msg
			}
		}
		retry := res != nil && res.StatusCode >= 500
		if retry {
			// a container that ended is answered 5xx too: say so rather than the API's message
			if ended := e.jobEnded(ctx, name); ended != "" {
				return nil, fmt.Errorf("its stdin cannot be attached: %s", ended)
			}
		}
		left := time.Until(deadline)
		if !retry || left <= 0 {
			if tries > 1 {
				why += fmt.Sprintf(" (tried %d times in %s)", tries, time.Since(start).Round(time.Second))
			}
			return nil, fmt.Errorf("its stdin cannot be attached: %s", why)
		}
		if tries == 1 {
			// once, so a job slow to start says why
			logger.Notice("Kubernetes: the attach of pod %s failed (%s): tried again for up to %s", name, why, e.cfg.AttachRetry)
		}
		// the last wait shortened: one last try at the deadline
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("its stdin cannot be attached: %s (%v)", why, ctx.Err())
		case <-time.After(min(wait, left)):
		}
		wait = min(wait*2, e.cfg.AttachBackoffMax)
	}
}

// jobEnded says how a pod's job container ended, read once its attach was answered 5xx.
//
// Args:
//
//	ctx: its context.
//	name: the pod.
//
// Returns:
//
//	How it ended ; empty while it runs, or when the pod cannot be read (the next try says why).
func (e *Engine) jobEnded(ctx context.Context, name string) string {
	p, err := e.get(ctx, name)
	if err != nil {
		return ""
	}
	for _, c := range p.Status.ContainerStatuses {
		if t := c.State.Terminated; c.Name == "job" && t != nil {
			return fmt.Sprintf("its job container ended (status %d, %s)", t.ExitCode, t.Reason)
		}
	}
	if p.Status.Phase == "Succeeded" || p.Status.Phase == "Failed" {
		return fmt.Sprintf("it ended (%s %s)", p.Status.Phase, p.Status.Reason)
	}
	return ""
}

// attach writes on a pod's stdin, through the API's attach websocket: each message its channel
// first (0 for stdin) ; this attach's stdin closed after it (a v5 close, else the socket's end),
// the pod's own left open (stdinOnce false).
//
// Args:
//
//	ctx: its context.
//	name: the pod.
//	stdin: the job.
//
// Errors:
//
//	When it cannot be attached or written.
func (e *Engine) attach(ctx context.Context, name string, stdin io.Reader) error {
	target := "ws" + strings.TrimPrefix(e.cfg.API, "http") + "/api/v1/namespaces/" + url.PathEscape(e.cfg.Namespace) + "/pods/" + url.PathEscape(name) + "/attach?container=job&stdin=true"
	conn, err := e.dial(ctx, name, target)
	if err != nil {
		return err
	}
	defer conn.CloseNow()
	// what the API says back (its status channel) read, so the socket's closing is heard
	go func() {
		for {
			if _, _, err := conn.Read(ctx); err != nil {
				return
			}
		}
	}()
	// each message: its channel (0, stdin), then a part of the job ; after the last one, a v5
	// socket's close of the stdin channel (255, 0)
	v5 := conn.Subprotocol() == "v5.channel.k8s.io"
	buf := make([]byte, 32*1024+1)
	for eof := false; !eof; {
		n, rerr := stdin.Read(buf[1:])
		if rerr != nil && rerr != io.EOF {
			return fmt.Errorf("the job cannot be read: %v", rerr)
		}
		eof = rerr == io.EOF
		var msgs [][]byte
		if n > 0 {
			msgs = append(msgs, buf[:n+1])
		}
		if eof && v5 {
			msgs = append(msgs, []byte{255, 0})
		}
		for _, m := range msgs {
			if err := conn.Write(ctx, websocket.MessageBinary, m); err != nil {
				return fmt.Errorf("the job cannot be written to its pod: %v", err)
			}
		}
	}
	return conn.Close(websocket.StatusNormalClosure, "")
}

// Logs reads a pod's job container's output from its start, followed to its end.
func (e *Engine) Logs(ctx context.Context, name string) (io.ReadCloser, error) {
	res, err := e.call(ctx, http.MethodGet, "/pods/"+url.PathEscape(name)+"/log?container=job&follow=true", nil, "")
	if err != nil {
		return nil, err
	}
	return res.Body, nil
}

// State says how a pod is: running while pending or running, its job container's exit code once
// it ended.
func (e *Engine) State(ctx context.Context, name string) (engine.State, error) {
	p, err := e.get(ctx, name)
	if err != nil {
		return engine.State{}, err
	}
	st := engine.State{Running: p.Status.Phase == "Pending" || p.Status.Phase == "Running"}
	for _, c := range p.Status.ContainerStatuses {
		if c.Name == "job" && c.State.Terminated != nil {
			st.ExitCode = c.State.Terminated.ExitCode
		}
	}
	return st, nil
}

// Stop stops a pod: its active deadline lowered to a second, so the kubelet sends its job a
// SIGTERM, then a SIGKILL after StopSeconds, and keeps the pod.
func (e *Engine) Stop(ctx context.Context, name string) error {
	return e.callJSON(ctx, http.MethodPatch, "/pods/"+url.PathEscape(name), map[string]any{"spec": map[string]any{"activeDeadlineSeconds": 1}}, "application/strategic-merge-patch+json", nil)
}

// Remove removes a pod at once ; one gone already is no error.
func (e *Engine) Remove(ctx context.Context, name string) error {
	err := e.callJSON(ctx, http.MethodDelete, "/pods/"+url.PathEscape(name)+"?gracePeriodSeconds=0", nil, "", nil)
	if notFound(err) {
		return nil
	}
	return err
}

// List finds the Runner's jobs' pods, running or ended, by their labels.
func (e *Engine) List(ctx context.Context) ([]engine.Found, error) {
	var list struct {
		Items []podInfo `json:"items"`
	}
	if err := e.callJSON(ctx, http.MethodGet, "/pods?labelSelector="+url.QueryEscape(LabelRunner+"="+labelValue(e.cfg.Runner)), nil, "", &list); err != nil {
		return nil, err
	}
	var found []engine.Found
	for _, p := range list.Items {
		if id, err := strconv.ParseInt(p.Metadata.Labels[LabelJob], 10, 64); err == nil && id > 0 {
			found = append(found, engine.Found{ID: p.Metadata.Name, JobID: id})
		}
	}
	return found, nil
}
