//go:build integration

package kubernetes

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ansibleforms/runner/internal/engine"
	"github.com/ansibleforms/runner/internal/jobstream"
)

// TestRealPlaybook runs a real playbook in a pod of a real cluster, as the Runner's service
// account (AF_K8S_API, AF_K8S_TOKEN_FILE, AF_K8S_CA): its binary copied from AF_RUNNER_IMAGE by
// the init container, the job in RTE_IMAGE. One job ends successfully with its output, one
// stopped ends as aborted ; each is listed by its labels while it is there. A 2 MiB file goes
// in with the job, whole.
func TestRealPlaybook(t *testing.T) {
	ca, err := os.ReadFile(os.Getenv("AF_K8S_CA"))
	if err != nil || os.Getenv("AF_RUNNER_IMAGE") == "" || os.Getenv("RTE_IMAGE") == "" {
		t.Fatal("set AF_K8S_API, AF_K8S_TOKEN_FILE, AF_K8S_CA, AF_RUNNER_IMAGE and RTE_IMAGE")
	}
	e, err := New(Config{API: os.Getenv("AF_K8S_API"), TokenFile: os.Getenv("AF_K8S_TOKEN_FILE"), CA: ca, Namespace: "default",
		Runner: "rte-integration", RunnerImage: os.Getenv("AF_RUNNER_IMAGE"), Env: []string{"LOG_LEVEL=info"}})
	if err != nil {
		t.Fatal(err)
	}
	e.StopSeconds = 10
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
	run := func(id int64, wait int, stop bool) (string, string) {
		var in bytes.Buffer
		h := jobstream.Header{ID: id, Playbook: "playbook", Extravars: map[string]any{"__playbook__": "site.yml", "job_id": id, "wait": wait}}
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
	if status, out := run(1, 0, false); status != "success" || !strings.Contains(out, "hello from job 1") {
		t.Errorf("a job: %s\n%s", status, out)
	}
	if status, out := run(2, 120, true); status != "aborted" {
		t.Errorf("a job stopped: %s\n%s", status, out)
	}
}
