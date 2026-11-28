package sshkey

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// fakes writes a fake ssh-agent and ssh-add: what they do follows FAKE ; ssh-add loads the key
// when the askpass script gives WANT.
//
// Args:
//
//	t: the test.
//	fake: what they do.
func fakes(t *testing.T, fake string) {
	t.Helper()
	bin := t.TempDir()
	agent := `#!/bin/sh
case "$FAKE" in
agent_exit) echo "no socket for you" >&2; exit 2 ;;
agent_quiet) exit 3 ;;
agent_nosocket) exec sleep 30 ;;
esac
: > "$5"
exec sleep 30
`
	add := `#!/bin/sh
case "$FAKE" in
add_slow) exec sleep 30 ;;
add_execfail) echo "ssh_askpass: exec(/tmp/x/askpass.sh): Permission denied" >&2; exit 1 ;;
add_quiet) exit 1 ;;
esac
pass=$("$SSH_ASKPASS")
again=$("$SSH_ASKPASS")
[ -n "$again" ] && { echo "asked twice" >&2; exit 1; }
[ "$pass" = "$WANT" ] || { echo "Enter passphrase"; printf 'Bad passphrase\ntry again\n' >&2; exit 1; }
[ -f "$1" ] && [ -S "$SSH_AUTH_SOCK" -o -f "$SSH_AUTH_SOCK" ] && [ "$SSH_ASKPASS_REQUIRE" = force ] && [ "$DISPLAY" = ":0" ] || exit 9
`
	_ = os.WriteFile(filepath.Join(bin, "ssh-agent"), []byte(agent), 0o755)
	_ = os.WriteFile(filepath.Join(bin, "ssh-add"), []byte(add), 0o755)
	t.Setenv("FAKE", fake)
	t.Setenv("WANT", "right-pp")
	tmp := t.TempDir()
	wasA, wasB, wasStart, wasTimeout, wasTemp, wasEnv := agentProgram, addProgram, agentStart, addTimeout, tempDir, environ
	agentProgram, addProgram = filepath.Join(bin, "ssh-agent"), filepath.Join(bin, "ssh-add")
	agentStart, addTimeout = 300*time.Millisecond, 300*time.Millisecond
	tempDir = func() string { return tmp }
	SetEnviron(func() map[string]string {
		return map[string]string{"PATH": os.Getenv("PATH"), "FAKE": fake, "WANT": "right-pp"}
	})
	t.Cleanup(func() {
		agentProgram, addProgram, agentStart, addTimeout, tempDir, environ = wasA, wasB, wasStart, wasTimeout, wasTemp, wasEnv
	})
}

// left lists what is left in the key's temporary folder.
//
// Returns:
//
//	The names.
func left() []string {
	entries, _ := os.ReadDir(tempDir())
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// TestNormalize checks a key's line breaks and its last one.
func TestNormalize(t *testing.T) {
	if got := Normalize("  a\r\nb\rc\n\n"); got != "a\nb\nc\n" {
		t.Errorf("%q", got)
	}
}

// TestNoPassphrase checks a key without a passphrase: its file in the hidden extra vars, removed
// by Cleanup.
func TestNoPassphrase(t *testing.T) {
	fakes(t, "")
	k, err := Prepare(7, "key\r\n", "")
	if err != nil {
		t.Fatal(err)
	}
	file := k.Extravars["ansible_ssh_private_key_file"].(string)
	if data, _ := os.ReadFile(file); string(data) != "key\n" || len(k.Env) != 0 {
		t.Errorf("file %q env %v", data, k.Env)
	}
	if st, _ := os.Stat(file); st.Mode().Perm() != 0o600 || !strings.HasPrefix(filepath.Base(filepath.Dir(file)), "af_sshkey_7_") {
		t.Errorf("mode %v folder %s", st.Mode(), file)
	}
	k.Cleanup()
	if len(left()) != 0 {
		t.Errorf("left %v", left())
	}
}

// TestAgent checks a key with a passphrase: loaded into an agent of its own, the passphrase given
// once, the key's file removed ; the agent's socket for the playbook ; all gone with Cleanup.
func TestAgent(t *testing.T) {
	fakes(t, "")
	k, err := Prepare(8, "key", "right-pp")
	if err != nil {
		t.Fatal(err)
	}
	sock := k.Env["SSH_AUTH_SOCK"]
	if filepath.Base(sock) != "agent.sock" || len(k.Extravars) != 0 {
		t.Errorf("env %v extravars %v", k.Env, k.Extravars)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(sock), "id_key")); !os.IsNotExist(err) {
		t.Error("the key's file is removed once loaded")
	}
	k.Cleanup()
	if len(left()) != 0 {
		t.Errorf("left %v", left())
	}
}

// TestAgentFails checks what keeps a key from being used, each said, nothing left behind.
func TestAgentFails(t *testing.T) {
	for fake, want := range map[string]string{
		"agent_exit":     "ssh-agent stopped at its start (status 2): no socket for you",
		"agent_quiet":    "ssh-agent stopped at its start (status 3)",
		"agent_nosocket": "ssh-agent did not open its socket in time",
		"add_slow":       "ssh-add did not load the private key in time",
		"add_execfail":   "cannot be run (Permission denied): the temporary folder is likely mounted noexec",
		"add_quiet":      "could not be loaded into ssh-agent (is the passphrase right?)",
		"wrong":          "could not be loaded into ssh-agent (is the passphrase right?): try again",
	} {
		fakes(t, fake)
		pp := "right-pp"
		if fake == "wrong" {
			pp = "wrong-pp"
		}
		if _, err := Prepare(9, "key", pp); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", fake, err)
		}
		if len(left()) != 0 {
			t.Errorf("%s: left %v", fake, left())
		}
	}
}

// TestPrograms checks a missing ssh-agent or ssh-add said so, and one that cannot start.
func TestPrograms(t *testing.T) {
	fakes(t, "")
	agentProgram = filepath.Join(t.TempDir(), "none")
	if _, err := Prepare(1, "k", "right-pp"); err == nil || !strings.HasPrefix(err.Error(), "ssh-agent is not available on this runner") {
		t.Errorf("no ssh-agent: %v", err)
	}
	agentProgram = t.TempDir()
	if _, err := Prepare(1, "k", "right-pp"); err == nil || !strings.HasPrefix(err.Error(), "ssh-agent could not start") {
		t.Errorf("an ssh-agent that is a folder: %v", err)
	}
	fakes(t, "")
	addProgram = filepath.Join(t.TempDir(), "none")
	if _, err := Prepare(1, "k", "right-pp"); err == nil || !strings.HasPrefix(err.Error(), "ssh-add is not available on this runner") {
		t.Errorf("no ssh-add: %v", err)
	}
	addProgram = t.TempDir()
	if _, err := Prepare(1, "k", "right-pp"); err == nil || !strings.HasPrefix(err.Error(), "ssh-add could not start") {
		t.Errorf("an ssh-add that is a folder: %v", err)
	}
}

// TestNoexec checks an askpass script that cannot run, as on a noexec temporary folder.
func TestNoexec(t *testing.T) {
	for errno, code := range map[syscall.Errno]string{syscall.EACCES: "EACCES", syscall.EPERM: "EPERM"} {
		fakes(t, "")
		was := runAskpass
		runAskpass = func(string) error { return &fs.PathError{Op: "fork/exec", Path: "x", Err: errno} }
		_, err := Prepare(2, "k", "right-pp")
		runAskpass = was
		if err == nil || !strings.Contains(err.Error(), "("+code+")") || !strings.Contains(err.Error(), "Set TMPDIR") {
			t.Errorf("%s: %v", code, err)
		}
	}
}

// TestWrites checks a key's folder or files that cannot be made.
func TestWrites(t *testing.T) {
	fakes(t, "")
	tempDir = func() string { return filepath.Join(os.TempDir(), "missing-folder-for-a-test") }
	if _, err := Prepare(3, "k", ""); err == nil || !strings.HasPrefix(err.Error(), "the private key could not be written") {
		t.Errorf("no folder: %v", err)
	}
	fakes(t, "")
	was := writeFile
	defer func() { writeFile = was }()
	writeFile = func(string, []byte, os.FileMode) error { return errors.New("disk full") }
	if _, err := Prepare(3, "k", ""); err == nil || !strings.Contains(err.Error(), "disk full") || len(left()) != 0 {
		t.Errorf("no key file: %v", err)
	}
	n := 0
	writeFile = func(name string, data []byte, perm os.FileMode) error {
		n++
		if n == 2 {
			return errors.New("no askpass")
		}
		return was(name, data, perm)
	}
	if _, err := Prepare(3, "k", "right-pp"); err == nil || err.Error() != "no askpass" || len(left()) != 0 {
		t.Errorf("no askpass: %v", err)
	}
}
