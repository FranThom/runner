package agent

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ansibleforms/runner/internal/ansible"
	"github.com/ansibleforms/runner/internal/jobstream"
	"github.com/ansibleforms/runner/internal/logger"
	"github.com/ansibleforms/runner/internal/output"
)

// items reads an agent's lines.
//
// Args:
//
//	t: the test.
//	out: its stdout.
//
// Returns:
//
//	Its items, in order.
func items(t *testing.T, out *bytes.Buffer) []map[string]any {
	t.Helper()
	var got []map[string]any
	rd := &jobstream.Reader{}
	_ = rd.Read(bytes.NewReader(out.Bytes()), func(i map[string]any) { got = append(got, i) })
	return got
}

// stream writes a job as the Runner sends it.
//
// Args:
//
//	t: the test.
//	h: the job.
//	folders: its folders.
//
// Returns:
//
//	The stream.
func stream(t *testing.T, h jobstream.Header, folders map[string]string) *bytes.Buffer {
	t.Helper()
	var b bytes.Buffer
	if err := jobstream.WriteJob(&b, h, folders); err != nil {
		t.Fatal(err)
	}
	return &b
}

// TestRun checks a job run in its container: its folders unpacked where its playbook and
// inventories are looked for, its secrets read, its plugins written, every item a line, masked.
func TestRun(t *testing.T) {
	pb, inv := t.TempDir(), t.TempDir()
	_ = os.WriteFile(filepath.Join(pb, "site.yml"), []byte("- hosts: all"), 0o644)
	_ = os.WriteFile(filepath.Join(inv, "hosts"), []byte("web1"), 0o644)
	was := runPlaybook
	defer func() { runPlaybook = was }()
	runPlaybook = func(j ansible.Job, sec ansible.Secrets, io ansible.IO) {
		dir, _ := j.PlaybookDir("")
		data, _ := os.ReadFile(filepath.Join(dir, "site.yml"))
		hosts, _ := os.ReadFile(filepath.Join(j.InventoryRoots[0].Dir, "hosts"))
		if _, err := os.Stat(filepath.Join(ansible.PluginsDir, "af_events.py")); err != nil {
			t.Error("the plugins are written")
		}
		j.Mask.Add(sec.Ansible.Password)
		io.Started(77)
		io.Output(output.Record{Output: string(data) + " " + string(hosts) + " pw-12345", Stream: "stdout", Order: 4})
		io.Events([]map[string]any{{"x": "pw-12345"}})
		io.Log("pw-12345")
		if io.AbortRequested() {
			io.ResetAbort()
		}
		io.Exited()
		io.End(5, "stdout", "success", "done pw-12345", map[string]any{})
	}
	h := jobstream.Header{ID: 9, LastOrder: 3, Playbook: "playbook", Inventories: []jobstream.Inventory{{Repository: "r", Folder: "inventory-0"}},
		Secrets: json.RawMessage(`{"ansible":{"user":"u","password":"pw-12345"}}`)}
	var out bytes.Buffer
	if code := Run(stream(t, h, map[string]string{"playbook": pb, "inventory-0": inv}), &out, make(chan os.Signal)); code != 0 {
		t.Errorf("exit %d", code)
	}
	if strings.Contains(out.String(), "pw-12345") {
		t.Error("a secret in the lines")
	}
	got := items(t, &out)
	var kinds []string
	for _, i := range got {
		kinds = append(kinds, i["kind"].(string))
	}
	if strings.Join(kinds, ",") != "started,output,events,log,exited,end" || !strings.Contains(got[1]["record"].(map[string]any)["output"].(string), "- hosts: all web1") {
		t.Errorf("items %v", got)
	}
}

// TestAbort checks a SIGTERM aborts the job: before its playbook started, stopped as it starts ;
// while it runs, its process group signalled at once.
func TestAbort(t *testing.T) {
	var mu sync.Mutex
	var signalled []int
	wasRun, wasKill := runPlaybook, kill
	defer func() { runPlaybook, kill = wasRun, wasKill }()
	kill = func(pid int, _ syscall.Signal) error {
		mu.Lock()
		signalled = append(signalled, pid)
		mu.Unlock()
		return nil
	}
	got := func() []int { mu.Lock(); defer mu.Unlock(); return append([]int(nil), signalled...) }
	signals := make(chan os.Signal, 1)
	signals <- syscall.SIGTERM
	runPlaybook = func(j ansible.Job, sec ansible.Secrets, io ansible.IO) {
		for !io.AbortRequested() {
			time.Sleep(time.Millisecond)
		}
		io.Started(11)
		io.End(1, "stderr", "aborted", "Playbook was aborted by the operator", map[string]any{})
	}
	var out bytes.Buffer
	Run(stream(t, jobstream.Header{Playbook: "p"}, nil), &out, signals)
	if s := got(); len(s) != 1 || s[0] != -11 {
		t.Errorf("before it started: %v", s)
	}
	mu.Lock()
	signalled = nil
	mu.Unlock()
	signals = make(chan os.Signal, 1)
	runPlaybook = func(j ansible.Job, sec ansible.Secrets, io ansible.IO) {
		io.Started(12)
		signals <- syscall.SIGTERM
		for !io.AbortRequested() {
			time.Sleep(time.Millisecond)
		}
		io.ResetAbort()
		io.End(1, "stderr", "aborted", "", map[string]any{})
	}
	Run(stream(t, jobstream.Header{Playbook: "p"}, nil), &out, signals)
	if s := got(); len(s) != 1 || s[0] != -12 {
		t.Errorf("while it ran: %v", s)
	}
}

// TestRunFails checks a job that cannot be run: its folder, its stream, its secrets, its
// plugins, no playbooks ; each said as its end.
func TestRunFails(t *testing.T) {
	end := func(out *bytes.Buffer) string {
		got := items(t, out)
		if len(got) != 1 || got[0]["kind"] != "end" || got[0]["status"] != "failed" {
			t.Fatalf("items %v", got)
		}
		return got[0]["message"].(string)
	}
	wasTemp := tempDir
	defer func() { tempDir = wasTemp }()
	tempDir = func() string { return filepath.Join(os.TempDir(), "missing-for-a-test") }
	var out bytes.Buffer
	if code := Run(strings.NewReader(""), &out, nil); code != 1 || end(&out) == "" {
		t.Error("no folder")
	}
	tempDir = wasTemp
	out.Reset()
	if Run(strings.NewReader("not a job"), &out, nil) != 1 || !strings.Contains(end(&out), "header cannot be read") {
		t.Error("a stream that is not a job")
	}
	out.Reset()
	if Run(stream(t, jobstream.Header{LastOrder: 4, Secrets: json.RawMessage(`[1]`)}, nil), &out, nil) != 1 || !strings.Contains(end(&out), "secrets cannot be read") {
		t.Error("secrets that are not")
	}
	wasRun := runPlaybook
	defer func() { runPlaybook = wasRun }()
	runPlaybook = func(j ansible.Job, sec ansible.Secrets, io ansible.IO) {
		_, err := j.PlaybookDir("")
		io.End(1, "stderr", "failed", "[ERROR]: "+err.Error(), map[string]any{})
	}
	out.Reset()
	Run(stream(t, jobstream.Header{}, nil), &out, nil)
	if !strings.Contains(end(&out), "without its playbooks") {
		t.Error("no playbooks")
	}
	wasPlugins := pluginsWrite
	defer func() { pluginsWrite = wasPlugins }()
	pluginsWrite = func(string) error { return errors.New("no room") }
	out.Reset()
	if Run(stream(t, jobstream.Header{}, nil), &out, nil) != 1 || !strings.Contains(end(&out), "no room") {
		t.Error("no plugins")
	}
}

// TestMain checks Main reads the process's stdin.
func TestMainReadsStdin(t *testing.T) {
	r, w, _ := os.Pipe()
	w.Close()
	stdin := os.Stdin
	os.Stdin = r
	defer func() { os.Stdin = stdin }()
	outR, outW, _ := os.Pipe()
	stdout := os.Stdout
	os.Stdout = outW
	code := Main()
	outW.Close()
	os.Stdout = stdout
	var b bytes.Buffer
	_, _ = b.ReadFrom(outR)
	if code != 1 || !strings.Contains(b.String(), "header cannot be read") {
		t.Errorf("exit %d, %q", code, b.String())
	}
}

// TestMainLogs checks the job command's log stays off its stdout: on its stderr, or nowhere
// with AF_JOB_LOGS=off.
func TestMainLogs(t *testing.T) {
	t.Setenv("LOG_LEVEL", "info")
	was := runPlaybook
	defer func() { runPlaybook = was }()
	runPlaybook = func(j ansible.Job, sec ansible.Secrets, io ansible.IO) {
		logger.Info("a log line of the job")
		io.End(1, "stdout", "success", "", map[string]any{})
	}
	run := func() (string, string) {
		in := stream(t, jobstream.Header{Playbook: "p"}, nil)
		r, w, _ := os.Pipe()
		go func() { _, _ = w.Write(in.Bytes()); w.Close() }()
		outR, outW, _ := os.Pipe()
		errR, errW, _ := os.Pipe()
		stdin, stdout, stderr := os.Stdin, os.Stdout, os.Stderr
		os.Stdin, os.Stdout, os.Stderr = r, outW, errW
		Main()
		os.Stdin, os.Stdout, os.Stderr = stdin, stdout, stderr
		outW.Close()
		errW.Close()
		var o, e bytes.Buffer
		_, _ = o.ReadFrom(outR)
		_, _ = e.ReadFrom(errR)
		return o.String(), e.String()
	}
	if out, errs := run(); strings.Contains(out, "a log line") || !strings.Contains(errs, "a log line") || !strings.Contains(out, `"end"`) {
		t.Errorf("out %q errs %q", out, errs)
	}
	t.Setenv("AF_JOB_LOGS", "off")
	if out, errs := run(); strings.Contains(out, "a log line") || errs != "" {
		t.Errorf("off: out %q errs %q", out, errs)
	}
}
