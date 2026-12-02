package agent

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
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
	"github.com/ansibleforms/runner/internal/mask"
	"github.com/ansibleforms/runner/internal/output"
	"github.com/ansibleforms/runner/internal/socket"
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

// TestPauseResume checks a job's pauses and resumes as they come after it on its stdin: a pause
// that came before the playbook started made with its pause file, who asked it in it ; a resume
// removes it, who resumed beside it ; its checkpoints recorded with its key and restored from its
// resume, their fact cache written ; the plugin's pause and resume said as items, its checkpoints
// sealed for the controller.
func TestPauseResume(t *testing.T) {
	key, _ := socket.JobKey("token-0123456789abcdef", 14)
	pr, pw := io.Pipe()
	resume := make(chan struct{})
	go func() {
		_ = jobstream.WriteJob(pw, jobstream.Header{ID: 14, Playbook: "p", Key: key, Resume: json.RawMessage(`{"startAt":"t2","failed":["web2"]}`)}, nil)
		_, _ = pw.Write(jobstream.ControlLine(true, "admin"))
		<-resume
		_, _ = pw.Write(jobstream.ControlLine(false, "bob"))
		pw.Close()
	}()
	was := runPlaybook
	defer func() { runPlaybook = was }()
	file := filepath.Join(t.TempDir(), "pause")
	runPlaybook = func(j ansible.Job, sec ansible.Secrets, jio ansible.IO) {
		if !j.Checkpoints || j.Resume == nil || j.Resume.StartAt != "t2" || j.Resume.Failed[0] != "web2" {
			t.Errorf("job %+v", j)
		}
		if _, err := os.Stat(filepath.Join(ansible.CachePluginsDir, "af_facts.py")); err != nil {
			t.Error("the fact cache is written")
		}
		jio.PauseFile(file)
		waitFor(t, func() bool { data, _ := os.ReadFile(file); return string(data) == `{"by":"admin"}` })
		close(resume)
		waitFor(t, func() bool { _, err := os.Stat(file); return os.IsNotExist(err) })
		if data, _ := os.ReadFile(file + ".resumed"); string(data) != `{"by":"bob"}` {
			t.Errorf("resumed %q", data)
		}
		jio.Paused("t1", "t2")
		jio.Resumed()
		jio.Checkpoints([]map[string]any{{"type": "progress", "value": map[string]any{"next": "t3"}}})
		jio.PauseFile("")
		jio.End(1, "stdout", "success", "", map[string]any{})
	}
	var out bytes.Buffer
	if code := Run(pr, &out, make(chan os.Signal)); code != 0 {
		t.Errorf("exit %d", code)
	}
	got := items(t, &out)
	if len(got) != 4 || got[0]["kind"] != "paused" || got[0]["after"] != "t1" || got[0]["next"] != "t2" || got[1]["kind"] != "resumed" || got[2]["kind"] != "checkpoints" {
		t.Fatalf("items %v", got)
	}
	var opened []map[string]any
	if err := socket.OpenJobSecrets(got[2]["sealed"], "token-0123456789abcdef", 14, &opened); err != nil || opened[0]["type"] != "progress" {
		t.Errorf("checkpoints %v, %v", opened, err)
	}
}

// waitFor waits until a condition holds, 5 seconds at most.
//
// Args:
//
//	t: the test.
//	ok: the condition.
func waitFor(t *testing.T, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatal("it did not happen in 5 seconds")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestSetPaused checks a pause's edges: asked again (its file left as it is, who asked kept when
// none is said), a resume of a job not paused, a pause file that cannot be written or was removed
// already, checkpoints without a key.
func TestSetPaused(t *testing.T) {
	var out bytes.Buffer
	l := &lines{w: jobstream.NewWriter(&out), mask: &mask.Job{}, id: 3}
	l.setPaused(false, "x")
	l.setPaused(true, "admin")
	l.setPaused(true, "")
	if !l.paused || l.by != "admin" {
		t.Errorf("paused %v by %q", l.paused, l.by)
	}
	dir := t.TempDir()
	l.PauseFile(filepath.Join(dir, "pause"))
	if err := os.Remove(filepath.Join(dir, "pause")); err != nil {
		t.Fatal(err)
	}
	l.setPaused(true, "other")
	if _, err := os.Stat(filepath.Join(dir, "pause")); !os.IsNotExist(err) {
		t.Error("a pause asked again wrote its file again")
	}
	l.setPaused(false, "")
	if data, _ := os.ReadFile(filepath.Join(dir, "pause.resumed")); string(data) != `{"by":null}` {
		t.Errorf("resumed %q", data)
	}
	l.PauseFile(filepath.Join(dir, "missing", "pause"))
	l.setPaused(true, "admin")
	l.PauseFile("")
	if l.paused {
		t.Error("a pause outlives its playbook")
	}
	l.Checkpoints([]map[string]any{{"type": "vars"}})
	if out.Len() != 0 {
		t.Errorf("lines %q", out.String())
	}
}

// TestRunResumeFails checks a job whose checkpoints cannot be read, and one whose fact cache
// cannot be written: each said as its end.
func TestRunResumeFails(t *testing.T) {
	var out bytes.Buffer
	if Run(stream(t, jobstream.Header{Resume: json.RawMessage(`[1]`)}, nil), &out, nil) != 1 || !strings.Contains(out.String(), "checkpoints cannot be read") {
		t.Errorf("checkpoints that are not: %s", out.String())
	}
	was := cacheWrite
	defer func() { cacheWrite = was }()
	cacheWrite = func(string) error { return errors.New("no room for the cache") }
	out.Reset()
	if Run(stream(t, jobstream.Header{Key: []byte{1}}, nil), &out, nil) != 1 || !strings.Contains(out.String(), "no room for the cache") {
		t.Errorf("no fact cache: %s", out.String())
	}
}

// TestControlPipe checks the pauses that come through the job's control pipe, as the control
// command writes them (Docker and Podman): read while the job runs, the pipe removed once it
// ended ; a control command that comes before the job made the pipe waits for it.
func TestControlPipe(t *testing.T) {
	wasTemp, wasRun := tempDir, runPlaybook
	defer func() { tempDir, runPlaybook = wasTemp, wasRun }()
	dir := t.TempDir()
	tempDir = func() string { return dir }
	file := filepath.Join(t.TempDir(), "pause")
	early := make(chan int)
	go func() {
		var b bytes.Buffer
		early <- Control([]string{string(bytes.TrimSpace(jobstream.ControlLine(true, "admin")))}, &b)
	}()
	runPlaybook = func(j ansible.Job, sec ansible.Secrets, jio ansible.IO) {
		if code := <-early; code != 0 {
			t.Errorf("an early control: %d", code)
		}
		jio.PauseFile(file)
		waitFor(t, func() bool { data, _ := os.ReadFile(file); return string(data) == `{"by":"admin"}` })
		var b bytes.Buffer
		if code := Control([]string{string(bytes.TrimSpace(jobstream.ControlLine(false, "bob")))}, &b); code != 0 {
			t.Errorf("control %d: %s", code, b.String())
		}
		waitFor(t, func() bool { _, err := os.Stat(file); return os.IsNotExist(err) })
		jio.End(1, "stdout", "success", "", map[string]any{})
	}
	var out bytes.Buffer
	time.Sleep(50 * time.Millisecond)
	if code := Run(stream(t, jobstream.Header{Playbook: "p"}, nil), &out, make(chan os.Signal)); code != 0 {
		t.Errorf("exit %d", code)
	}
	if _, err := os.Stat(controlPipe()); !os.IsNotExist(err) {
		t.Error("the control pipe is left")
	}
}

// TestControlFails checks a control command given no line, one whose pipe cannot be made, one no
// job reads ; and a job whose control pipe cannot be made or opened, which runs without it.
func TestControlFails(t *testing.T) {
	wasTemp, wasWait := tempDir, controlWait
	defer func() { tempDir, controlWait = wasTemp, wasWait }()
	var b bytes.Buffer
	if Control(nil, &b) != 1 || !strings.Contains(b.String(), "one control line") {
		t.Errorf("no line: %s", b.String())
	}
	tempDir = func() string { return filepath.Join(t.TempDir(), "missing") }
	b.Reset()
	if Control([]string{"x"}, &b) != 1 || !strings.Contains(b.String(), "cannot be made") {
		t.Errorf("no folder: %s", b.String())
	}
	if close := openControls(&lines{}); close == nil {
		t.Error("no closer")
	} else {
		close()
	}
	dir := t.TempDir()
	tempDir = func() string { return dir }
	controlWait = 50 * time.Millisecond
	b.Reset()
	if Control([]string{"x"}, &b) != 1 || !strings.Contains(b.String(), "does not read its control pipe") {
		t.Errorf("no reader: %s", b.String())
	}
	_ = os.Remove(controlPipe())
	_ = os.WriteFile(controlPipe(), nil, 0o000)
	openControls(&lines{})()
}
