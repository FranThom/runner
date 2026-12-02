package ansible

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ansibleforms/runner/internal/events"
	"github.com/ansibleforms/runner/internal/mask"
	"github.com/ansibleforms/runner/internal/output"
	"github.com/ansibleforms/runner/internal/sshkey"
)

// ─── a fake IO ────────────────────────────────────────────────────────────────

// fakeIO records what a run sends.
type fakeIO struct {
	mu      sync.Mutex
	out     []output.Record
	events  [][]map[string]any
	logs    []string
	started int
	exited  bool
	abort   bool
	resets  int
	end     struct {
		order                   int64
		stream, status, message string
		artifacts               map[string]any
	}
	ended bool
	// abortAfterStart sets abort once the playbook started.
	abortAfterStart bool
	// pauseFiles are the pause files named, paused and resumed what was said, checkpoints the
	// checkpoints sent
	pauseFiles  []string
	paused      []string
	resumed     int
	checkpoints []map[string]any
}

func (f *fakeIO) Output(r output.Record) { f.mu.Lock(); f.out = append(f.out, r); f.mu.Unlock() }
func (f *fakeIO) Events(e []map[string]any) {
	f.mu.Lock()
	f.events = append(f.events, e)
	f.mu.Unlock()
}
func (f *fakeIO) Log(c string) { f.mu.Lock(); f.logs = append(f.logs, c); f.mu.Unlock() }
func (f *fakeIO) Started(pid int) {
	f.mu.Lock()
	f.started = pid
	if f.abortAfterStart {
		f.abort = true
	}
	f.mu.Unlock()
}
func (f *fakeIO) Exited() { f.mu.Lock(); f.exited = true; f.mu.Unlock() }
func (f *fakeIO) End(order int64, stream, status, message string, artifacts map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ended = true
	f.end.order, f.end.stream, f.end.status, f.end.message, f.end.artifacts = order, stream, status, message, artifacts
}
func (f *fakeIO) AbortRequested() bool { f.mu.Lock(); defer f.mu.Unlock(); return f.abort }
func (f *fakeIO) ResetAbort()          { f.mu.Lock(); f.abort = false; f.resets++; f.mu.Unlock() }
func (f *fakeIO) PauseFile(file string) {
	f.mu.Lock()
	f.pauseFiles = append(f.pauseFiles, file)
	f.mu.Unlock()
}
func (f *fakeIO) Paused(after, next string) {
	f.mu.Lock()
	f.paused = append(f.paused, after+">"+next)
	f.mu.Unlock()
}
func (f *fakeIO) Resumed() { f.mu.Lock(); f.resumed++; f.mu.Unlock() }
func (f *fakeIO) Checkpoints(c []map[string]any) {
	f.mu.Lock()
	f.checkpoints = append(f.checkpoints, c...)
	f.mu.Unlock()
}

// output joins the output records.
func (f *fakeIO) text() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var b strings.Builder
	for _, r := range f.out {
		b.WriteString(r.Output)
	}
	return b.String()
}

// ─── a fake ansible-playbook ──────────────────────────────────────────────────

// script is the fake ansible-playbook: what it does follows SCENARIO.
const script = `#!/bin/sh
case "$SCENARIO" in
success)
  echo "args: $*"
  echo "warn" >&2
  cat "extravars_$JOB.json"; echo
  cat "he_extravars_$JOB.json"; echo
  [ -f "limit_$JOB.txt" ] && cat "limit_$JOB.txt"
  read -r vault; echo "vault: $vault"
  echo "callbacks: $ANSIBLE_CALLBACK_PLUGINS mask: $AF_EVENTS_MASK_REGEX cp: $ANSIBLE_SSH_CONTROL_PATH_DIR"
  echo '{"type":"play","play":"p"}' >> "$AF_EVENTS_FILE"
  echo '{"x":1}' > "$AF_ARTIFACTS_FILE"
  mkdir -p .joblogs
  echo "log line" > ".joblogs/job_log_$JOB.log"
  sleep 0.2
  echo "log line 2" >> ".joblogs/job_log_$JOB.log"
  printf 'status: attention\nmessage: disk\n' > ".joblogs/job_status_$JOB.yml"
  ;;
fail) echo "boom" >&2; exit 3 ;;
wait) sleep 5 ;;
term) kill -TERM $$ ; sleep 1 ;;
kill) kill -KILL $$ ;;
behind) (sleep 3; echo late) & echo "left one behind" ;;
badstatus) mkdir -p .joblogs; echo "a: [x" > ".joblogs/job_status_$JOB.yml" ;;
agent) echo "agent: $SSH_AUTH_SOCK" ;;
checkpoints)
  echo "args: $*"
  echo "pause: $AF_PAUSE_FILE cache: $ANSIBLE_CACHE_PLUGIN $ANSIBLE_CACHE_PLUGINS"
  echo "resume: $(cat "$AF_RESUME_FILE" 2>/dev/null)"
  echo '{"type":"task"}' >> "$AF_EVENTS_FILE"
  echo '{"type":"paused","data":{"after":"t1","next":"t2","by":"admin"}}' >> "$AF_EVENTS_FILE"
  echo '{"type":"resumed","data":{"by":"bob"}}' >> "$AF_EVENTS_FILE"
  echo '{"type":"progress","value":{"next":"t2"}}' >> "$AF_CHECKPOINT_FILE"
  sleep 0.1
  ;;
esac
`

// setup writes the fake ansible-playbook and a playbooks folder, and shortens the waits.
//
// Args:
//
//	t: the test.
//	scenario: what the fake does.
//
// Returns:
//
//	The playbooks folder.
func setup(t *testing.T, scenario string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "ansible-playbook")
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	t.Setenv("SCENARIO", scenario)
	t.Setenv("JOB", "42")
	t.Setenv("RTE_TOKEN", "never-for-a-playbook")
	t.Setenv("MASK_EXTRAVARS_REGEX", "")
	t.Setenv("ANSIBLE_CALLBACK_PLUGINS", "")
	t.Setenv("ANSIBLE_CONFIG", "")
	tmp := t.TempDir()
	wasKey := prepareKey
	prepareKey = func(id int64, key, passphrase string) (*sshkey.Key, error) {
		if passphrase == "wrong" {
			return nil, errors.New("is the passphrase right?")
		}
		if passphrase != "" {
			return &sshkey.Key{Extravars: map[string]any{}, Env: map[string]string{"SSH_AUTH_SOCK": "/agent.sock"}, Cleanup: func() {}}, nil
		}
		return wasKey(id, key, passphrase)
	}
	t.Cleanup(func() { prepareKey = wasKey })
	wasCmd, wasPlugins, wasPoll, wasDrain, wasTemp, wasEvery := Command, PluginsDir, Poll, drainWait, tempDir, events.Every
	Command, PluginsDir, Poll, drainWait, tempDir, events.Every = bin, "/plugins", 20*time.Millisecond, 300*time.Millisecond, func() string { return tmp }, 10*time.Millisecond
	t.Cleanup(func() {
		Command, PluginsDir, Poll, drainWait, tempDir, events.Every = wasCmd, wasPlugins, wasPoll, wasDrain, wasTemp, wasEvery
	})
	return dir
}

// job makes a job of the playbooks folder.
//
// Args:
//
//	dir: the playbooks folder.
//	ev: its extra vars.
//
// Returns:
//
//	The job.
func job(dir string, ev map[string]any) Job {
	return Job{ID: 42, Extravars: ev, LastOrder: 5, Mask: &mask.Job{}, PlaybookDir: func(sub string) (string, error) { return filepath.Join(dir, sub), nil }}
}

// ─── the tests ────────────────────────────────────────────────────────────────

// TestRunSuccess checks a run from start to end: its files, arguments and environment, the vault
// password on stdin, its output, events, log, artifacts and status file, its files removed, its
// end ; the credentials' secrets added to the mask.
func TestRunSuccess(t *testing.T) {
	dir := setup(t, "success")
	io := &fakeIO{}
	ev := map[string]any{"__playbook__": "site.yml", "__ansibleCredentials__": "c", "__vaultCredentials__": "v", "__limitHosts__": []any{"web1"}, "tpl": "{{ x }}"}
	sec := Secrets{Credentials: map[string]any{"db": map[string]any{"password": "dbpass1"}}, Ansible: &Credential{User: "u", Password: "pw12"}, Vault: &Vault{Password: "vault-pw"}}
	Run(job(dir, ev), sec, io)
	out := io.text()
	for _, want := range []string{
		"args: -e @extravars_42.json -e @he_extravars_42.json --vault-password-file=/bin/cat --limit @limit_42.txt site.yml",
		`"tpl":{"__ansible_unsafe":"{{ x }}"}`, `"__jobid__":42`, `"db":{"password":"dbpass1"}`,
		`{"ansible_password":"pw12","ansible_user":"u"}`, "web1\n", "vault: vault-pw",
		"callbacks: /plugins:~/.ansible/plugins/callback:/usr/share/ansible/plugins/callback mask: password|secret|token cp: ", "warn",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("no %q in\n%s", want, out)
		}
	}
	if strings.Contains(out, "never-for-a-playbook") {
		t.Error("RTE_TOKEN reached the playbook")
	}
	if io.started == 0 || !io.exited || io.end.status != "success" || io.end.message != "ok: [Playbook finished] with status (0)" || io.end.stream != "stdout" {
		t.Errorf("end %+v", io.end)
	}
	if io.end.artifacts["x"] != 1.0 || io.end.artifacts[StatusKey].(map[string]any)["message"] != "disk" {
		t.Errorf("artifacts %v", io.end.artifacts)
	}
	if len(io.events) == 0 || io.events[0][0]["type"] != "play" || len(io.logs) == 0 || !strings.Contains(io.logs[len(io.logs)-1], "log line 2") {
		t.Errorf("events %v logs %v", io.events, io.logs)
	}
	if io.out[0].Order != 6 || io.end.order <= io.out[len(io.out)-1].Order {
		t.Errorf("orders %d .. end %d", io.out[0].Order, io.end.order)
	}
	for _, f := range []string{"extravars_42.json", "he_extravars_42.json", "limit_42.txt", ".joblogs/job_log_42.log", ".joblogs/job_status_42.yml"} {
		if _, err := os.Stat(filepath.Join(dir, f)); !os.IsNotExist(err) {
			t.Errorf("%s is left", f)
		}
	}
}

// TestRunEnds checks the ends of a playbook: failed with its status, stopped by something else,
// ended by another signal, aborted by the operator.
func TestRunEnds(t *testing.T) {
	for scenario, want := range map[string]string{
		"fail": "failed [ERROR]: Playbook failed with status (3)",
		"term": "failed Playbook was aborted by the main process.  Likely some buffer or memory error occured.  Also check the maxBuffer option.",
		"kill": "failed [ERROR]: Playbook failed with status (null)",
	} {
		dir := setup(t, scenario)
		io := &fakeIO{}
		Run(job(dir, map[string]any{"__playbook__": "p"}), Secrets{}, io)
		if got := io.end.status + " " + io.end.message; got != want || io.end.stream != "stderr" {
			t.Errorf("%s: %q", scenario, got)
		}
	}
	dir := setup(t, "wait")
	io := &fakeIO{abortAfterStart: true}
	Run(job(dir, map[string]any{"__playbook__": "p"}), Secrets{}, io)
	if io.end.status != "aborted" || io.end.message != "Playbook was aborted by the operator" || io.resets != 1 {
		t.Errorf("aborted: %+v, resets %d", io.end, io.resets)
	}
}

// TestRunAbortFallback checks a process group that cannot be signalled: the process itself is.
func TestRunAbortFallback(t *testing.T) {
	dir := setup(t, "wait")
	was := killGroup
	killGroup = func(int, syscall.Signal) error { return errors.New("no group") }
	defer func() { killGroup = was }()
	io := &fakeIO{abortAfterStart: true}
	Run(job(dir, map[string]any{"__playbook__": "p"}), Secrets{}, io)
	if io.end.status != "aborted" {
		t.Errorf("end %+v", io.end)
	}
}

// TestRunLeftBehind checks a process the playbook left behind, its output open: read a while,
// then the job ends.
func TestRunLeftBehind(t *testing.T) {
	dir := setup(t, "behind")
	io := &fakeIO{}
	start := time.Now()
	Run(job(dir, map[string]any{"__playbook__": "p"}), Secrets{}, io)
	if time.Since(start) > 2*time.Second || io.end.status != "success" || !strings.Contains(io.text(), "left one behind") {
		t.Errorf("end %+v after %s", io.end, time.Since(start))
	}
}

// TestRunBadStatusFile checks a status file that cannot be read is said in the output.
func TestRunBadStatusFile(t *testing.T) {
	dir := setup(t, "badstatus")
	io := &fakeIO{}
	Run(job(dir, map[string]any{"__playbook__": "p"}), Secrets{}, io)
	if !strings.Contains(io.text(), "[WARNING]: The job status file could not be read: job_status_42.yml: ") || io.end.status != "success" {
		t.Errorf("output %q", io.text())
	}
}

// TestRunCannotStart checks a program that cannot start: the job ends, failed.
func TestRunCannotStart(t *testing.T) {
	dir := setup(t, "success")
	Command = filepath.Join(t.TempDir(), "none")
	io := &fakeIO{}
	Run(job(dir, map[string]any{"__playbook__": "p"}), Secrets{}, io)
	if !io.exited || !strings.HasPrefix(io.end.message, "Playbook failed: ") || io.end.order != 6 {
		t.Errorf("end %+v", io.end)
	}
}

// TestRunKeyAndKeep checks a private key written for ansible, and extra vars kept when asked.
func TestRunKeyAndKeep(t *testing.T) {
	dir := setup(t, "success")
	io := &fakeIO{}
	ev := map[string]any{"__playbook__": "p", "__ansibleCredentials__": true, "__keepExtravars__": true, "__allowJinjaInExtravars__": true, "tpl": "{{ x }}"}
	Run(job(dir, ev), Secrets{Ansible: &Credential{User: "u", PrivateKey: "-----BEGIN KEY-----\r\nabc\r\n-----END KEY-----\r\n"}}, io)
	out := io.text()
	if !strings.Contains(out, `"ansible_ssh_private_key_file":"`) || strings.Contains(out, "ansible_password") || !strings.Contains(out, `"tpl":"{{ x }}"`) {
		t.Errorf("output %s", out)
	}
	if _, err := os.Stat(filepath.Join(dir, "extravars_42.json")); err != nil {
		t.Error("extra vars kept")
	}
}

// TestRunAgentKey checks a key with a passphrase: its agent's socket in the playbook's
// environment, no key file in its extra vars.
func TestRunAgentKey(t *testing.T) {
	dir := setup(t, "agent")
	io := &fakeIO{}
	Run(job(dir, map[string]any{"__playbook__": "p", "__ansibleCredentials__": true}), Secrets{Ansible: &Credential{User: "u", PrivateKey: "k", Passphrase: "secret-pp"}}, io)
	if out := io.text(); !strings.Contains(out, "agent: /agent.sock") {
		t.Errorf("output %q", out)
	}
}

// TestRunRefused checks the ends before a playbook starts, each with its error.
func TestRunRefused(t *testing.T) {
	cases := []struct {
		name string
		ev   map[string]any
		sec  Secrets
		dir  func(string) (string, error)
		want string
	}{
		{"no ansible login", map[string]any{"__ansibleCredentials__": "c"}, Secrets{}, nil, "[ERROR]: Failed to get ansible credentials"},
		{"an ansible login in error", map[string]any{"__ansibleCredentials__": "c"}, Secrets{Ansible: &Credential{Error: "gone"}}, nil, "[ERROR]: Failed to get ansible credentials"},
		{"no vault", map[string]any{"__vaultCredentials__": "v"}, Secrets{Vault: &Vault{Error: "x"}}, nil, "[ERROR]: Failed to get vault credentials"},
		{"a key that cannot be used", map[string]any{"__ansibleCredentials__": "c"}, Secrets{Ansible: &Credential{PrivateKey: "k", Passphrase: "wrong"}}, nil, "[ERROR]: The private key of the ansible credentials cannot be used: "},
		{"no playbook folder", map[string]any{}, Secrets{}, func(string) (string, error) { return "", errors.New("no such repository") }, "[ERROR]: no such repository"},
		{"no host to re-run", map[string]any{"__limitHosts__": []any{"db*"}}, Secrets{}, nil, "[ERROR]: none of the failed hosts can be re-run"},
		{"a folder that is not there", map[string]any{}, Secrets{}, func(string) (string, error) { return "/nowhere", nil }, "[ERROR]: Playbook failed: the playbook folder /nowhere does not exist on runner"},
		{"no folder at all", map[string]any{}, Secrets{}, func(string) (string, error) { return "", nil }, "the playbook folder (none) does not exist"},
	}
	for _, c := range cases {
		dir := setup(t, "success")
		j := job(dir, c.ev)
		if c.dir != nil {
			j.PlaybookDir = c.dir
		}
		io := &fakeIO{}
		Run(j, c.sec, io)
		if !strings.Contains(io.end.message, c.want) || io.end.status != "failed" || io.end.order != 6 || io.started != 0 {
			t.Errorf("%s: %+v", c.name, io.end)
		}
	}
}

// TestRunInventories checks inventories resolved, one or a list, and a name that is both.
func TestRunInventories(t *testing.T) {
	dir := setup(t, "success")
	inv := t.TempDir()
	_ = os.Mkdir(filepath.Join(inv, "prod"), 0o700)
	j := job(dir, map[string]any{"__playbook__": "p", "__inventory__": []any{"prod", "x.ini"}})
	j.InventoryRoots = []Root{{Dir: inv}}
	io := &fakeIO{}
	Run(j, Secrets{}, io)
	if !strings.Contains(io.text(), "-i "+filepath.Join(inv, "prod")+" -i x.ini") {
		t.Errorf("output %s", io.text())
	}
	j = job(dir, map[string]any{"__playbook__": "p", "__inventory__": "prod"})
	j.InventoryRoots = []Root{{Dir: inv}, {Repository: "prod", Dir: inv}}
	io = &fakeIO{}
	Run(j, Secrets{}, io)
	if !strings.Contains(io.end.message, "both a repository and a folder") {
		t.Errorf("both: %+v", io.end)
	}
	j.Extravars = map[string]any{"__playbook__": "p", "__inventory__": []any{"prod"}}
	io = &fakeIO{}
	Run(j, Secrets{}, io)
	if !strings.Contains(io.end.message, "both a repository and a folder") {
		t.Errorf("both, in a list: %+v", io.end)
	}
}

// TestRunPrivateFolders checks each private folder that cannot be made ends the job ; and files
// that cannot be written in the playbook's folder.
func TestRunPrivateFolders(t *testing.T) {
	// the folders, in the order they are made : the ssh connections', the events', the artifacts'
	for fail := 1; fail <= 3; fail++ {
		dir := setup(t, "success")
		tmp, n := t.TempDir(), 0
		tempDir = func() string {
			n++
			if n == fail {
				return filepath.Join(tmp, "missing")
			}
			return tmp
		}
		io := &fakeIO{}
		Run(job(dir, map[string]any{"__playbook__": "p"}), Secrets{}, io)
		if io.end.status != "failed" || io.started != 0 {
			t.Errorf("folder %d: %+v", fail, io.end)
		}
	}
	dir := setup(t, "success")
	_ = os.Mkdir(filepath.Join(dir, "he_extravars_42.json"), 0o700)
	io := &fakeIO{}
	Run(job(dir, map[string]any{"__playbook__": "p"}), Secrets{}, io)
	if !strings.HasPrefix(io.end.message, "[ERROR]: Playbook failed: ") {
		t.Errorf("a file that cannot be written: %+v", io.end)
	}
	if _, err := os.Stat(filepath.Join(dir, "extravars_42.json")); !os.IsNotExist(err) {
		t.Error("the files written before are removed")
	}
	if credentialError(nil) == "" || credentialError(&Credential{Error: "e"}) != "e" || limitContent(nil) != "" {
		t.Error("helpers")
	}
}

// TestRunCheckpoints checks a playbook that records checkpoints and starts again from them: its
// arguments from its first unfinished task, its fact cache and its files in its environment, what
// it restores written, its pause file named while it runs ; its pause and resume said as items,
// out of its events, and its checkpoints sent.
func TestRunCheckpoints(t *testing.T) {
	dir := setup(t, "checkpoints")
	t.Setenv("ANSIBLE_CACHE_PLUGINS", "")
	was := CachePluginsDir
	CachePluginsDir = "/cache"
	defer func() { CachePluginsDir = was }()
	io := &fakeIO{}
	j := job(dir, map[string]any{"__playbook__": "site.yml"})
	j.Checkpoints = true
	j.Resume = &Resume{StartAt: "t2", Failed: []string{"web2"}, Vars: map[string]any{"web1": map[string]any{"a": 1.0}}}
	Run(j, Secrets{}, io)
	out := io.text()
	for _, want := range []string{
		"args: -e @extravars_42.json -e @he_extravars_42.json --limit all,!web2 --start-at-task t2 site.yml",
		"cache: af_facts /cache:~/.ansible/plugins/cache:/usr/share/ansible/plugins/cache",
		`resume: {"facts":{},"vars":{"web1":{"a":1}}}`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("no %q in\n%s", want, out)
		}
	}
	if len(io.pauseFiles) != 2 || !strings.HasSuffix(io.pauseFiles[0], "/pause") || !strings.Contains(out, "pause: "+io.pauseFiles[0]) || io.pauseFiles[1] != "" {
		t.Errorf("pause files %v", io.pauseFiles)
	}
	if len(io.paused) != 1 || io.paused[0] != "t1>t2" || io.resumed != 1 {
		t.Errorf("paused %v resumed %d", io.paused, io.resumed)
	}
	for _, batch := range io.events {
		for _, e := range batch {
			if e["type"] == "paused" || e["type"] == "resumed" {
				t.Errorf("a pause left in the events: %v", e)
			}
		}
	}
	if len(io.checkpoints) != 1 || io.checkpoints[0]["type"] != "progress" {
		t.Errorf("checkpoints %v", io.checkpoints)
	}
}
