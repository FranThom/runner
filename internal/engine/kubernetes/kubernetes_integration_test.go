//go:build integration

package kubernetes

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ansibleforms/runner/internal/engine"
	"github.com/ansibleforms/runner/internal/jobstream"
	"github.com/ansibleforms/runner/internal/socket"
)

// realEngine is an engine on the real cluster, as the Runner's service account (AF_K8S_API,
// AF_K8S_TOKEN_FILE, AF_K8S_CA), its pods in the namespace default.
//
// Args:
//
//	t: the test.
//	self: the pod taken for the Runner's own (RTE_JOB_MOUNTS) ; empty for none.
//	mounts: the paths of that pod each job's pod gets.
//
// Returns:
//
//	The engine.
func realEngine(t *testing.T, self string, mounts ...Mount) *Engine {
	t.Helper()
	ca, err := os.ReadFile(os.Getenv("AF_K8S_CA"))
	if err != nil || os.Getenv("AF_RUNNER_IMAGE") == "" || os.Getenv("RTE_IMAGE") == "" {
		t.Fatal("set AF_K8S_API, AF_K8S_TOKEN_FILE, AF_K8S_CA, AF_RUNNER_IMAGE and RTE_IMAGE")
	}
	e, err := New(Config{API: os.Getenv("AF_K8S_API"), TokenFile: os.Getenv("AF_K8S_TOKEN_FILE"), CA: ca, Namespace: "default",
		Runner: "rte-integration", RunnerImage: os.Getenv("AF_RUNNER_IMAGE"), Env: []string{"LOG_LEVEL=info"}, Self: self, Mounts: mounts})
	if err != nil {
		t.Fatal(err)
	}
	e.StopSeconds = 10
	return e
}

// runReal runs a job's playbook (site.yml in dir) in a real pod, its lines read until its end as
// the Runner reads them, the pod removed after it.
//
// Args:
//
//	t: the test.
//	e: the engine.
//	id: the job.
//	dir: the playbook's folder.
//	extravars: its extra vars.
//	stop: true to stop the job 8 seconds after it started.
//	check: called with the pod's spec once it runs ; nil for none.
//
// Returns:
//
//	The job's end status, and its output with its end message.
func runReal(t *testing.T, e *Engine, id int64, dir string, extravars map[string]any, stop bool, check func(spec map[string]any)) (string, string) {
	t.Helper()
	var in bytes.Buffer
	extravars["__playbook__"], extravars["job_id"] = "site.yml", id
	h := jobstream.Header{ID: id, Playbook: "playbook", Extravars: extravars}
	if err := jobstream.WriteJob(&in, h, map[string]string{"playbook": dir}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	name, err := e.Start(ctx, engine.Spec{JobID: id, Image: os.Getenv("RTE_IMAGE")}, &in)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Remove(context.Background(), name)
	found, err := e.List(ctx)
	if err != nil || len(found) != 1 || found[0].ID != name || found[0].JobID != id {
		t.Errorf("listed %v %v", found, err)
	}
	if check != nil {
		var pod struct {
			Spec map[string]any `json:"spec"`
		}
		if err := e.callJSON(ctx, http.MethodGet, "/pods/"+name, nil, "", &pod); err != nil {
			t.Errorf("the pod %s cannot be read: %v", name, err)
		}
		check(pod.Spec)
	}
	if stop {
		go func() { time.Sleep(8 * time.Second); _ = e.Stop(ctx, name) }()
	}
	var out strings.Builder
	status := ""
	rd := &jobstream.Reader{}
	// the logs read again until the job's end, as the Runner reads them
	for status == "" && ctx.Err() == nil {
		if logs, err := e.Logs(ctx, name); err == nil {
			_ = rd.Read(logs, func(item map[string]any) {
				switch item["kind"] {
				case "output":
					out.WriteString(item["record"].(map[string]any)["output"].(string))
				case "end":
					status, _ = item["status"].(string)
					out.WriteString(item["message"].(string))
				}
			})
			logs.Close()
		}
		if status == "" {
			time.Sleep(time.Second)
		}
	}
	if st, err := e.State(ctx, name); err != nil {
		t.Errorf("state %v", err)
	} else if stop && st.Running {
		for st.Running && ctx.Err() == nil {
			time.Sleep(time.Second)
			st, _ = e.State(ctx, name)
		}
	}
	return status, out.String()
}

// TestRealPlaybook runs a real playbook in a pod of a real cluster, as the Runner's service
// account: its binary copied from AF_RUNNER_IMAGE by the init container, the job in RTE_IMAGE.
// One job ends successfully with its output, one stopped ends as aborted ; each is listed by its
// labels while it is there. A 2 MiB file goes in with the job, whole.
func TestRealPlaybook(t *testing.T) {
	e := realEngine(t, "")
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "site.yml"), []byte(`- hosts: localhost
  gather_facts: false
  tasks:
    - ansible.builtin.debug:
        msg: "hello from job {{ job_id }}"
    - ansible.builtin.stat:
        path: "{{ playbook_dir }}/big.bin"
      register: big
    - ansible.builtin.assert:
        that: big.stat.size == 2097152
    - ansible.builtin.pause:
        seconds: "{{ wait }}"
`), 0o644)
	// a big file: the job goes in many messages of the attach socket
	big := make([]byte, 2*1024*1024)
	for i := range big {
		big[i] = byte(i * 7)
	}
	_ = os.WriteFile(filepath.Join(dir, "big.bin"), big, 0o644)
	if status, out := runReal(t, e, 1, dir, map[string]any{"wait": 0}, false, nil); status != "success" || !strings.Contains(out, "hello from job 1") {
		t.Errorf("a job: %s\n%s", status, out)
	}
	if status, out := runReal(t, e, 2, dir, map[string]any{"wait": 120}, true, nil); status != "aborted" {
		t.Errorf("a job stopped: %s\n%s", status, out)
	}
}

// TestRealMounts runs a real playbook in a pod that mounts the volumes of the pod AF_K8S_SELF
// stands for the Runner's (RTE_JOB_MOUNTS): /data/vars of its ReadWriteOnce claim at /vars, its
// secret at /etc/af-keys. The playbook reads the file the Runner's pod wrote on its claim and the
// secret's key, and cannot write on the claim: it is read-only. Its RTE_JOB_AFFINITY gets the
// claim's pin in its required term, and the pod still schedules.
func TestRealMounts(t *testing.T) {
	if os.Getenv("AF_K8S_SELF") == "" {
		t.Fatal("set AF_K8S_SELF, a pod with a claim at /data holding vars/hello.txt and a secret at /etc/af-keys")
	}
	e := realEngine(t, os.Getenv("AF_K8S_SELF"),
		Mount{Source: "/data/vars", Target: "/vars"}, Mount{Source: "/etc/af-keys", Target: "/etc/af-keys"})
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "site.yml"), []byte(`- hosts: localhost
  gather_facts: false
  tasks:
    - ansible.builtin.slurp:
        src: /vars/hello.txt
      register: hello
    - ansible.builtin.debug:
        msg: "read: {{ hello.content | b64decode | trim }}"
    - ansible.builtin.slurp:
        src: /etc/af-keys/key
      register: key
    - ansible.builtin.assert:
        that: (key.content | b64decode) == "the runner key"
    - ansible.builtin.copy:
        content: "x"
        dest: /vars/written.txt
      register: written
      ignore_errors: true
    - ansible.builtin.assert:
        that: written is failed
`), 0o644)
	// a user affinity: the claim's pin is added to its required term, and the pod still schedules
	e.cfg.Affinity = linuxOnly()
	merged := func(spec map[string]any) {
		node, _ := spec["nodeName"].(string)
		var want map[string]any
		_ = json.Unmarshal([]byte(`{"nodeAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[
			{"matchExpressions":[{"key":"kubernetes.io/os","operator":"In","values":["linux"]}],
			 "matchFields":[{"key":"metadata.name","operator":"In","values":["`+node+`"]}]}]}}}`), &want)
		if !reflect.DeepEqual(spec["affinity"], want) {
			t.Errorf("the affinity is %v, expected %v", spec["affinity"], want)
		}
	}
	if status, out := runReal(t, e, 3, dir, map[string]any{}, false, merged); status != "success" || !strings.Contains(out, "read: hello from the claim") {
		t.Errorf("a job with the runner's volumes: %s\n%s", status, out)
	}
}

// linuxOnly is an affinity every kind node meets, as RTE_JOB_AFFINITY reads it.
func linuxOnly() map[string]any {
	var a map[string]any
	_ = json.Unmarshal([]byte(`{"nodeAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[
		{"matchExpressions":[{"key":"kubernetes.io/os","operator":"In","values":["linux"]}]}]}}}`), &a)
	return a
}

// TestRealScheduling runs a real playbook in a pod placed as RTE_JOB_* asks: a nodeSelector on
// the label CI puts on the node, a toleration, the PriorityClass af-ci-jobs, the job container's
// requests and limits, and an affinity. The pod's spec holds each as it was asked, and it runs.
// The node has no taint, so the toleration is only read back, not needed to schedule.
func TestRealScheduling(t *testing.T) {
	e := realEngine(t, "")
	toleration := map[string]any{"key": "af-ci/jobs", "operator": "Exists", "effect": "NoSchedule"}
	resources := map[string]any{"requests": map[string]any{"cpu": "100m", "memory": "64Mi"}, "limits": map[string]any{"cpu": "1", "memory": "512Mi"}}
	e.cfg.NodeSelector = map[string]string{"af-ci/jobs": "yes"}
	e.cfg.Tolerations = []map[string]any{toleration}
	e.cfg.PriorityClassName = "af-ci-jobs"
	e.cfg.Resources = resources
	e.cfg.Affinity = linuxOnly()
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "site.yml"), []byte(`- hosts: localhost
  gather_facts: false
  tasks:
    - ansible.builtin.debug:
        msg: "placed job {{ job_id }}"
`), 0o644)
	placed := func(spec map[string]any) {
		// the API answers JSON: what was asked, read back the same way
		var want struct {
			NodeSelector map[string]any `json:"nodeSelector"`
			Toleration   map[string]any `json:"toleration"`
			Resources    map[string]any `json:"resources"`
		}
		raw, _ := json.Marshal(map[string]any{"nodeSelector": e.cfg.NodeSelector, "toleration": toleration, "resources": resources})
		_ = json.Unmarshal(raw, &want)
		if !reflect.DeepEqual(spec["nodeSelector"], want.NodeSelector) {
			t.Errorf("nodeSelector %v", spec["nodeSelector"])
		}
		// the API adds its own tolerations (not-ready, unreachable)
		tolerations, _ := spec["tolerations"].([]any)
		found := false
		for _, tol := range tolerations {
			found = found || reflect.DeepEqual(tol, want.Toleration)
		}
		if !found {
			t.Errorf("tolerations %v, without %v", tolerations, want.Toleration)
		}
		if spec["priorityClassName"] != "af-ci-jobs" {
			t.Errorf("priorityClassName %v", spec["priorityClassName"])
		}
		if !reflect.DeepEqual(spec["affinity"], linuxOnly()) {
			t.Errorf("affinity %v", spec["affinity"])
		}
		// the init container too, or a ResourceQuota refuses the pod
		for _, kind := range []string{"initContainers", "containers"} {
			containers, _ := spec[kind].([]any)
			if len(containers) != 1 || !reflect.DeepEqual(containers[0].(map[string]any)["resources"], want.Resources) {
				t.Errorf("the %s' resources: %v", kind, containers)
			}
		}
	}
	if status, out := runReal(t, e, 4, dir, map[string]any{}, false, placed); status != "success" || !strings.Contains(out, "placed job 4") {
		t.Errorf("a placed job: %s\n%s", status, out)
	}
}

// TestRealPause pauses a real playbook in a real pod and resumes it, as the Runner does on a pause
// message: the pause written on the pod's stdin after its job through an attach of its own, the
// playbook held before its next task (a paused item, "Paused by" in its output), then let go on
// by a resume ("Resumed by"), its later tasks run and its end a success. Its checkpoints come
// sealed with the job's key, and open with the Runner's token.
func TestRealPause(t *testing.T) {
	e := realEngine(t, "")
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "site.yml"), []byte(`- hosts: localhost
  gather_facts: false
  tasks:
    - name: one
      ansible.builtin.set_fact:
        kept: "from task one"
    - name: two
      ansible.builtin.debug:
        msg: "task two sees {{ kept }}"
`), 0o644)
	const id, token = 5, "token-0123456789abcdef"
	key, _ := socket.JobKey(token, id)
	var in bytes.Buffer
	h := jobstream.Header{ID: id, Playbook: "playbook", Key: key, Extravars: map[string]any{"__playbook__": "site.yml"}}
	if err := jobstream.WriteJob(&in, h, map[string]string{"playbook": dir}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	name, err := e.Start(ctx, engine.Spec{JobID: id, Image: os.Getenv("RTE_IMAGE")}, &in)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Remove(context.Background(), name)
	// paused at once: held before its first task
	if err := e.Send(ctx, name, jobstream.ControlLine(true, "admin")); err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	var kinds []string
	status, opened, resumed := "", 0, false
	rd := &jobstream.Reader{}
	// the logs read again until the job's end, as the Runner reads them
	for status == "" && ctx.Err() == nil {
		if logs, err := e.Logs(ctx, name); err == nil {
			_ = rd.Read(logs, func(item map[string]any) {
				kind, _ := item["kind"].(string)
				switch kind {
				case "output":
					out.WriteString(item["record"].(map[string]any)["output"].(string))
				case "paused":
					// held: let go on a moment later
					if !resumed {
						resumed = true
						go func() { time.Sleep(2 * time.Second); _ = e.Send(ctx, name, jobstream.ControlLine(false, "bob")) }()
					}
				case "checkpoints":
					var entries []map[string]any
					sealed, _ := item["sealed"].(map[string]any)
					if err := socket.OpenJobSecrets(sealed, token, id, &entries); err != nil {
						t.Errorf("checkpoints: %v", err)
					}
					opened += len(entries)
				case "end":
					status, _ = item["status"].(string)
					out.WriteString(item["message"].(string))
				}
				if kind != "output" && kind != "events" && kind != "checkpoints" {
					kinds = append(kinds, kind)
				}
			})
			logs.Close()
		}
		if status == "" {
			time.Sleep(time.Second)
		}
	}
	text := out.String()
	if status != "success" || !strings.Contains(text, "Paused by admin") || !strings.Contains(text, "Resumed by bob") || !strings.Contains(text, "task two sees from task one") {
		t.Errorf("a job paused and resumed: %s\n%s", status, text)
	}
	if strings.Join(kinds, ",") != "started,paused,resumed,exited,end" || opened == 0 {
		t.Errorf("items %v, %d checkpoints", kinds, opened)
	}
}
