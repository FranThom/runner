//go:build integration

package docker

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
	"github.com/ansibleforms/runner/internal/socket"
)

// TestRealPlaybook runs a real playbook in a container of a real host: the Runner's binary
// (AF_RUNNER_BINARY, a static build) in RTE_IMAGE, on the host's socket (RTE_ENGINE_SOCKET, else
// /var/run/docker.sock). Its lines are read as the container's logs: it started, said its
// output, and ended successfully ; a second job is aborted by a stop. Each is listed by its
// labels while it is there.
func TestRealPlaybook(t *testing.T) {
	binary, image := os.Getenv("AF_RUNNER_BINARY"), os.Getenv("RTE_IMAGE")
	if binary == "" || image == "" {
		t.Fatal("set AF_RUNNER_BINARY and RTE_IMAGE")
	}
	socket := os.Getenv("RTE_ENGINE_SOCKET")
	if socket == "" {
		socket = "/var/run/docker.sock"
	}
	e := New(socket, "rte-integration", binary, []string{"LOG_LEVEL=info"})
	e.StopSeconds = 10
	// a host folder mounted into every job, read-only (RTE_JOB_MOUNTS)
	shared := t.TempDir()
	_ = os.WriteFile(filepath.Join(shared, "greeting.txt"), []byte("mounted from the host"), 0o644)
	_ = os.Chmod(shared, 0o755)
	e.Binds = []string{shared + ":/mnt/af:ro"}
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "site.yml"), []byte(`- hosts: localhost
  gather_facts: false
  tasks:
    - ansible.builtin.debug:
        msg: "hello from job {{ job_id }}, {{ lookup('ansible.builtin.file', '/mnt/af/greeting.txt') }}"
    - ansible.builtin.pause:
        seconds: "{{ wait }}"
`), 0o644)
	run := func(id int64, wait int, stop bool) (string, string) {
		var in bytes.Buffer
		h := jobstream.Header{ID: id, Playbook: "playbook", Extravars: map[string]any{"__playbook__": "site.yml", "job_id": id, "wait": wait}}
		if err := jobstream.WriteJob(&in, h, map[string]string{"playbook": dir}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		cid, err := e.Start(ctx, engine.Spec{JobID: id, Image: image}, &in)
		if err != nil {
			t.Fatal(err)
		}
		defer e.Remove(context.Background(), cid)
		// a Runner that restarts finds it by its labels
		found, err := e.List(ctx)
		if err != nil || len(found) != 1 || found[0].ID != cid || found[0].JobID != id {
			t.Errorf("listed %v %v", found, err)
		}
		if stop {
			go func() { time.Sleep(8 * time.Second); _ = e.Stop(ctx, cid) }()
		}
		logs, err := e.Logs(ctx, cid)
		if err != nil {
			t.Fatal(err)
		}
		defer logs.Close()
		var out strings.Builder
		status := ""
		rd := &jobstream.Reader{}
		_ = rd.Read(logs, func(item map[string]any) {
			switch item["kind"] {
			case "output":
				out.WriteString(item["record"].(map[string]any)["output"].(string))
			case "end":
				status, _ = item["status"].(string)
				out.WriteString(item["message"].(string))
			}
		})
		return status, out.String()
	}
	if status, out := run(1, 0, false); status != "success" || !strings.Contains(out, "hello from job 1, mounted from the host") {
		t.Errorf("a job: %s\n%s", status, out)
	}
	if status, out := run(2, 120, true); status != "aborted" {
		t.Errorf("a job stopped: %s\n%s", status, out)
	}
}

// TestRealPause pauses a real playbook and resumes it, as the Runner does on a pause message: the
// pause handed to the job by an exec of the Runner's control command, the playbook held before
// its next task (a paused item, "Paused by" in its output), then let go on by a resume ("Resumed
// by"), its later tasks run and its end a success. Its checkpoints come sealed with the job's key,
// and open with the Runner's token. A second run started again from checkpoints begins at its
// task two, with the variable they restore.
func TestRealPause(t *testing.T) {
	binary, image := os.Getenv("AF_RUNNER_BINARY"), os.Getenv("RTE_IMAGE")
	if binary == "" || image == "" {
		t.Fatal("set AF_RUNNER_BINARY and RTE_IMAGE")
	}
	sock := os.Getenv("RTE_ENGINE_SOCKET")
	if sock == "" {
		sock = "/var/run/docker.sock"
	}
	e := New(sock, "rte-integration", binary, []string{"LOG_LEVEL=info"})
	e.StopSeconds = 10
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
	const id, token = 4, "token-0123456789abcdef"
	key, _ := socket.JobKey(token, id)
	var in bytes.Buffer
	h := jobstream.Header{ID: id, Playbook: "playbook", Key: key, Extravars: map[string]any{"__playbook__": "site.yml"}}
	if err := jobstream.WriteJob(&in, h, map[string]string{"playbook": dir}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cid, err := e.Start(ctx, engine.Spec{JobID: id, Image: image}, &in)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Remove(context.Background(), cid)
	// paused at once: held before its first task
	if err := e.Send(ctx, cid, jobstream.ControlLine(true, "admin")); err != nil {
		t.Fatal(err)
	}
	logs, err := e.Logs(ctx, cid)
	if err != nil {
		t.Fatal(err)
	}
	defer logs.Close()
	var out strings.Builder
	var kinds []string
	status, opened := "", 0
	rd := &jobstream.Reader{}
	_ = rd.Read(logs, func(item map[string]any) {
		kind, _ := item["kind"].(string)
		switch kind {
		case "output":
			out.WriteString(item["record"].(map[string]any)["output"].(string))
		case "paused":
			// held: let go on a moment later
			go func() { time.Sleep(2 * time.Second); _ = e.Send(ctx, cid, jobstream.ControlLine(false, "bob")) }()
		case "checkpoints":
			var entries []map[string]any
			if err := socket.OpenJobSecrets(asMap(item["sealed"]), token, id, &entries); err != nil {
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
	text := out.String()
	if status != "success" || !strings.Contains(text, "Paused by admin") || !strings.Contains(text, "Resumed by bob") || !strings.Contains(text, "task two sees from task one") {
		t.Errorf("a job paused and resumed: %s\n%s", status, text)
	}
	if strings.Join(kinds, ",") != "started,paused,resumed,exited,end" || opened == 0 {
		t.Errorf("items %v, %d checkpoints", kinds, opened)
	}

	// started again from its checkpoints: at task two, with the variable task one had set
	var again bytes.Buffer
	h = jobstream.Header{ID: id + 1, Playbook: "playbook", Key: key, Extravars: map[string]any{"__playbook__": "site.yml"},
		Resume: []byte(`{"startAt":"two","failed":[],"facts":{},"vars":{"localhost":{"kept":"restored"}}}`)}
	if err := jobstream.WriteJob(&again, h, map[string]string{"playbook": dir}); err != nil {
		t.Fatal(err)
	}
	cid, err = e.Start(ctx, engine.Spec{JobID: id + 1, Image: image}, &again)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Remove(context.Background(), cid)
	logs2, err := e.Logs(ctx, cid)
	if err != nil {
		t.Fatal(err)
	}
	defer logs2.Close()
	out.Reset()
	status = ""
	rd = &jobstream.Reader{}
	_ = rd.Read(logs2, func(item map[string]any) {
		switch item["kind"] {
		case "output":
			out.WriteString(item["record"].(map[string]any)["output"].(string))
		case "end":
			status, _ = item["status"].(string)
		}
	})
	text = out.String()
	if status != "success" || !strings.Contains(text, "task two sees restored") || strings.Contains(text, "TASK [one]") {
		t.Errorf("a job resumed from its checkpoints: %s\n%s", status, text)
	}
}

// asMap reads a JSON object.
func asMap(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}
