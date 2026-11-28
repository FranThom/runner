// Package sshkey makes a job's private key usable by ansible, as the controller's own Runner does
// (server/src/rte/sshKey.js in the application): written to a private file ; a key with a
// passphrase loaded into an ssh-agent of the job's own instead, the passphrase given once by an
// askpass script, and its file removed. Everything goes once the playbook ended.
package sshkey

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// ─── what the tests replace ───────────────────────────────────────────────────

var (
	// the programs, and how long each may take
	agentProgram = "ssh-agent"
	addProgram   = "ssh-add"
	agentStart   = 5 * time.Second
	addTimeout   = 30 * time.Second
	// tempDir is where the key's private folder is made ; writeFile writes its files.
	tempDir   = os.TempDir
	writeFile = os.WriteFile
	// environ is the environment the programs get: the playbook's.
	environ = func() map[string]string { return map[string]string{} }
	// runAskpass runs the askpass script once, to see it can run at all.
	runAskpass = func(askpass string) error {
		cmd := exec.Command(askpass)
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "AF_ASKPASS_DONE=" + askpass}
		return cmd.Run()
	}
)

// SetEnviron sets the environment ssh-agent and ssh-add get: the playbook's, without the
// Runner's own variables.
//
// Args:
//
//	env: what gives it.
func SetEnviron(env func() map[string]string) { environ = env }

// AgentKeyLifetime is how long the agent keeps the key: a day, the longest a job is left to run.
const AgentKeyLifetime = 24 * 60 * 60

// askpassScript gives the passphrase once: a second ask (a wrong passphrase) gets nothing.
const askpassScript = `#!/bin/sh
# AnsibleForms : the passphrase of the job's private key, once
[ -e "$AF_ASKPASS_DONE" ] && exit 1
: > "$AF_ASKPASS_DONE"
printf '%s\n' "$AF_KEY_PASSPHRASE"
`

// Key is a job's key, ready: the hidden extra vars and the environment that make ansible use it.
type Key struct {
	// Extravars are the hidden extra vars (the key's file when it has no passphrase).
	Extravars map[string]any
	// Env is the playbook's environment's addition (the agent's socket).
	Env map[string]string
	// Cleanup stops the agent and removes the key's folder.
	Cleanup func()
}

// ─── the key's file ───────────────────────────────────────────────────────────

// Normalize is a key as ssh reads it: its line breaks \n, one at its end.
//
// Args:
//
//	key: the key, as written or pasted.
//
// Returns:
//
//	The key.
func Normalize(key string) string {
	return strings.TrimSpace(regexp.MustCompile(`\r\n?`).ReplaceAllString(key, "\n")) + "\n"
}

// writeKey writes a job's key to a private folder of its own.
//
// Args:
//
//	jobID: the job.
//	key: the key.
//
// Returns:
//
//	The folder and the key's file.
//
// Errors:
//
//	When the folder or the file cannot be made.
func writeKey(jobID int64, key string) (string, string, error) {
	dir, err := os.MkdirTemp(tempDir(), fmt.Sprintf("af_sshkey_%d_", jobID))
	if err != nil {
		return "", "", err
	}
	file := filepath.Join(dir, "id_key")
	if err := writeFile(file, []byte(Normalize(key)), 0o600); err != nil {
		os.RemoveAll(dir)
		return "", "", err
	}
	return dir, file, nil
}

// ─── the agent ────────────────────────────────────────────────────────────────

// notAvailable says a program the key needs is missing.
//
// Args:
//
//	program: ssh-agent or ssh-add.
//
// Returns:
//
//	The error.
func notAvailable(program string) error {
	return fmt.Errorf("%s is not available on this runner: a private key with a passphrase is loaded into an ssh-agent for the job. Install the OpenSSH client (ssh-agent and ssh-add) on the runner, or use a key without a passphrase", program)
}

// cmdEnv is an environment as exec takes it.
//
// Args:
//
//	env: the variables.
//
// Returns:
//
//	The list.
func cmdEnv(env map[string]string) []string {
	out := make([]string, 0, len(env))
	for k, v := range env {
		out = append(out, k+"="+v)
	}
	return out
}

// startAgent starts the job's ssh-agent, its socket in the key's folder, and waits for it.
//
// Args:
//
//	dir: the key's folder.
//
// Returns:
//
//	The agent, what tells it ended, and its socket.
//
// Errors:
//
//	When it is missing, stops at its start, or opens no socket in 5 seconds.
func startAgent(dir string) (*exec.Cmd, chan error, string, error) {
	socket := filepath.Join(dir, "agent.sock")
	agent := exec.Command(agentProgram, "-D", "-t", strconv.Itoa(AgentKeyLifetime), "-a", socket)
	agent.Env = cmdEnv(environ())
	var stderr strings.Builder
	agent.Stderr = &stderr
	if err := agent.Start(); err != nil {
		if errors.Is(err, exec.ErrNotFound) || errors.Is(err, os.ErrNotExist) {
			return nil, nil, "", notAvailable("ssh-agent")
		}
		return nil, nil, "", fmt.Errorf("ssh-agent could not start: %v", err)
	}
	exited := make(chan error, 1)
	go func() { exited <- agent.Wait() }()
	deadline := time.After(agentStart)
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-exited:
			why := ""
			if s := strings.TrimSpace(stderr.String()); s != "" {
				why = ": " + s
			}
			return nil, nil, "", fmt.Errorf("ssh-agent stopped at its start (status %d)%s", agent.ProcessState.ExitCode(), why)
		case <-deadline:
			stopAgent(agent, exited)
			return nil, nil, "", errors.New("ssh-agent did not open its socket in time")
		case <-tick.C:
			if _, err := os.Stat(socket); err == nil {
				return agent, exited, socket, nil
			}
		}
	}
}

// stopAgent stops an agent, waiting a second at most.
//
// Args:
//
//	agent: the agent.
//	exited: closed (or sent to) once it ended.
func stopAgent(agent *exec.Cmd, exited <-chan error) {
	_ = agent.Process.Signal(syscall.SIGTERM)
	select {
	case <-exited:
	case <-time.After(time.Second):
	}
}

// ─── the passphrase ───────────────────────────────────────────────────────────

// cannotExecute says the askpass script cannot run: the temporary folder does not allow programs.
//
// Args:
//
//	dir: the key's folder.
//	detail: what was said.
//
// Returns:
//
//	The error.
func cannotExecute(dir, detail string) error {
	return fmt.Errorf("the askpass script in %s cannot be run (%s): the temporary folder is likely mounted noexec. Set TMPDIR on the runner to a folder that allows running programs", filepath.Dir(dir), detail)
}

// askpassExecFailed is ssh-add saying it could not run the askpass script.
var askpassExecFailed = regexp.MustCompile(`(?i)ssh_askpass: exec\(.*\): (Permission denied|Operation not permitted)`)

// addKey loads the key into the agent, its passphrase given once by the askpass script.
//
// Args:
//
//	dir: the key's folder.
//	keyFile: the key's file.
//	socket: the agent's socket.
//	passphrase: the key's passphrase.
//
// Errors:
//
//	When the script cannot run, ssh-add is missing, takes 30 seconds, or does not load the key.
func addKey(dir, keyFile, socket, passphrase string) error {
	askpass := filepath.Join(dir, "askpass.sh")
	if err := writeFile(askpass, []byte(askpassScript), 0o700); err != nil {
		return err
	}
	if err := runAskpass(askpass); errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.EPERM) {
		code := "EACCES"
		if errors.Is(err, syscall.EPERM) {
			code = "EPERM"
		}
		return cannotExecute(dir, code)
	}
	env := environ()
	display := env["DISPLAY"]
	if display == "" {
		display = ":0"
	}
	for k, v := range map[string]string{"SSH_AUTH_SOCK": socket, "SSH_ASKPASS": askpass, "SSH_ASKPASS_REQUIRE": "force", "DISPLAY": display,
		"AF_ASKPASS_DONE": filepath.Join(dir, "askpass.done"), "AF_KEY_PASSPHRASE": passphrase} {
		env[k] = v
	}
	add := exec.Command(addProgram, keyFile)
	add.Env = cmdEnv(env)
	add.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	var stderr strings.Builder
	add.Stderr = &stderr
	if err := add.Start(); err != nil {
		if errors.Is(err, exec.ErrNotFound) || errors.Is(err, os.ErrNotExist) {
			return notAvailable("ssh-add")
		}
		return fmt.Errorf("ssh-add could not start: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- add.Wait() }()
	select {
	case <-time.After(addTimeout):
		_ = add.Process.Kill()
		<-done
		return errors.New("ssh-add did not load the private key in time")
	case err := <-done:
		if err == nil {
			return nil
		}
		said := strings.TrimSpace(stderr.String())
		if m := askpassExecFailed.FindStringSubmatch(said); m != nil {
			return cannotExecute(dir, m[1])
		}
		if said != "" {
			lines := strings.Split(said, "\n")
			said = ": " + lines[len(lines)-1]
		}
		return fmt.Errorf("the private key could not be loaded into ssh-agent (is the passphrase right?)%s", said)
	}
}

// ─── a job's key ──────────────────────────────────────────────────────────────

// Prepare makes a job's key usable: its file in the hidden extra vars, or, with a passphrase,
// loaded into an agent of its own whose socket the playbook gets.
//
// Args:
//
//	jobID: the job.
//	key: the private key.
//	passphrase: its passphrase, empty for none.
//
// Returns:
//
//	The key, ready ; its Cleanup goes once the playbook ended.
//
// Errors:
//
//	When it cannot be used, said for the job's end.
func Prepare(jobID int64, key, passphrase string) (*Key, error) {
	dir, file, err := writeKey(jobID, key)
	if err != nil {
		return nil, fmt.Errorf("the private key could not be written: %v", err)
	}
	if passphrase == "" {
		return &Key{Extravars: map[string]any{"ansible_ssh_private_key_file": file}, Env: map[string]string{}, Cleanup: func() { os.RemoveAll(dir) }}, nil
	}
	agent, exited, socket, err := startAgent(dir)
	if err == nil {
		err = addKey(dir, file, socket, passphrase)
	}
	cleanup := func() {
		if agent != nil {
			stopAgent(agent, exited)
		}
		os.RemoveAll(dir)
	}
	if err != nil {
		cleanup()
		return nil, err
	}
	_ = os.Remove(file)
	return &Key{Extravars: map[string]any{}, Env: map[string]string{"SSH_AUTH_SOCK": socket}, Cleanup: cleanup}, nil
}
