package ansible

// This file runs the playbook: its files written, ansible-playbook started, its output, events,
// checkpoints and log sent as they come, a pause holding it before its next task, an abort
// stopping it, and its end said.

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ansibleforms/runner/internal/events"
	"github.com/ansibleforms/runner/internal/logger"
	"github.com/ansibleforms/runner/internal/mask"
	"github.com/ansibleforms/runner/internal/output"
	"github.com/ansibleforms/runner/internal/settings"
	"github.com/ansibleforms/runner/internal/sshkey"
)

// ─── what the tests replace ───────────────────────────────────────────────────

var (
	// Command is the program run.
	Command = "ansible-playbook"
	// PluginsDir is the folder of the job's callback plugins, written at the start.
	PluginsDir = ""
	// Poll is how often an abort and the job log are looked at.
	Poll = 2 * time.Second
	// drainWait is how long the output is read once the playbook ended: a process it left
	// behind may hold its pipes open.
	drainWait = 2 * time.Second
	// tempDir is where the private folders of a run are made.
	tempDir = os.TempDir
	// killGroup signals a process group.
	killGroup = syscall.Kill
	// prepareKey makes the job's private key usable.
	prepareKey = sshkey.Prepare
)

func init() {
	// ssh-agent and ssh-add get the playbook's environment, never the Runner's own variables
	sshkey.SetEnviron(playbookEnviron)
}

// playbookEnviron is the playbook's environment, of the Runner's own.
//
// Returns:
//
//	The variables, by name.
func playbookEnviron() map[string]string { return PlaybookEnv(os.Environ()) }

// ─── a job ────────────────────────────────────────────────────────────────────

// Credential is a job's ansible login, as the controller sends it sealed.
type Credential struct {
	User       string `json:"user"`
	Password   string `json:"password"`
	PrivateKey string `json:"privateKey"`
	Passphrase string `json:"passphrase"`
	Error      string `json:"error"`
}

// Vault is a job's vault password, as the controller sends it sealed.
type Vault struct {
	Password string `json:"password"`
	Error    string `json:"error"`
}

// Secrets are a job's secrets, as the controller sends them sealed: the form's credentials, its
// ansible login, its vault password.
type Secrets struct {
	Credentials map[string]any `json:"credentials"`
	Ansible     *Credential    `json:"ansible"`
	Vault       *Vault         `json:"vault"`
}

// IO is where a run sends what it does: the Runner turns each call into an item of the job.
type IO interface {
	// Output sends an output record.
	Output(output.Record)
	// Events sends a batch of events.
	Events([]map[string]any)
	// Log sends the job's log file, whole.
	Log(string)
	// Started says the playbook started, with its process.
	Started(pid int)
	// Exited says it ended.
	Exited()
	// End ends the job.
	End(order int64, stream, status, message string, artifacts map[string]any)
	// AbortRequested tells whether the job was cancelled ; ResetAbort clears it.
	AbortRequested() bool
	ResetAbort()
	// PauseFile names the file whose presence holds the playbook before its next task, once it
	// starts ; empty once it ended. A pause wanted then makes it at once.
	PauseFile(file string)
	// Paused says the playbook holds before its next task: after the task it paused after, next
	// the one it waits to start ; Resumed says it goes on.
	Paused(after, next string)
	Resumed()
	// Checkpoints sends a batch of the playbook's checkpoints.
	Checkpoints([]map[string]any)
}

// Job is a job to run.
type Job struct {
	// ID is the job's id.
	ID int64
	// Extravars are its extra vars.
	Extravars map[string]any
	// LastOrder is its last output number: the first record is the next one.
	LastOrder int64
	// Mask masks its secrets ; the run adds its credentials' to it.
	Mask *mask.Job
	// PlaybookDir resolves the playbook's folder for a sub folder.
	PlaybookDir func(sub string) (string, error)
	// InventoryRoots are the folders its inventories are in.
	InventoryRoots []Root
	// Checkpoints tells its playbook records checkpoints (the job has a key to seal them with).
	Checkpoints bool
	// Resume is what it restores when it starts again from its checkpoints ; nil for a first run.
	Resume *Resume
}

// ─── the run ──────────────────────────────────────────────────────────────────

// end ends a job before its playbook started, with an error.
//
// Args:
//
//	io: the job's IO.
//	order: the end's number.
//	message: what it says.
func end(io IO, order int64, message string) {
	io.End(order, "stderr", "failed", message, map[string]any{})
}

// privateDir makes a private folder for a run.
//
// Args:
//
//	prefix: what its name starts with ; the job's id follows.
//	jobID: the job.
//
// Returns:
//
//	The folder.
//
// Errors:
//
//	When it cannot be made.
func privateDir(prefix string, jobID int64) (string, error) {
	return os.MkdirTemp(tempDir(), fmt.Sprintf("%s_%d_", prefix, jobID))
}

// writePrivate writes a file only its owner reads.
//
// Args:
//
//	file: the file.
//	data: its content.
//
// Errors:
//
//	When it cannot be written.
func writePrivate(file string, data []byte) error {
	if err := os.WriteFile(file, data, 0o600); err != nil {
		return err
	}
	return os.Chmod(file, 0o600)
}

// Run runs a job's playbook, and ends the job.
//
// Args:
//
//	job: the job.
//	sec: its secrets.
//	io: where it sends what it does.
func Run(job Job, sec Secrets, io IO) {
	counter := job.LastOrder
	extravars := map[string]any{}
	for k, v := range job.Extravars {
		extravars[k] = v
	}
	extravars["__jobid__"] = float64(job.ID)
	job.Mask.Add(mask.Collect(sec.Credentials)...)
	merged := map[string]any{}
	for k, v := range extravars {
		merged[k] = v
	}
	for k, v := range sec.Credentials {
		merged[k] = v
	}

	// step 1 : the ansible login and the vault password, as hidden extra vars and stdin
	hidden := map[string]any{}
	var key *Credential
	if truthy(extravars["__ansibleCredentials__"]) {
		c := sec.Ansible
		if c == nil || c.Error != "" {
			logger.Error("[Job %d] Failed to get ansible credentials: %s", job.ID, credentialError(c))
			end(io, counter+1, "[ERROR]: Failed to get ansible credentials")
			return
		}
		hidden["ansible_user"] = c.User
		if c.PrivateKey == "" || c.Password != "" {
			hidden["ansible_password"] = c.Password
		}
		if c.PrivateKey != "" {
			key = c
		}
		job.Mask.Add(c.Password, c.PrivateKey, c.Passphrase)
	}
	vaultPassword := ""
	if truthy(extravars["__vaultCredentials__"]) {
		v := sec.Vault
		if v == nil || v.Error != "" {
			end(io, counter+1, "[ERROR]: Failed to get vault credentials")
			return
		}
		vaultPassword = v.Password
		job.Mask.Add(vaultPassword)
	}

	// step 2 : the inventories, by name a repository's or a local folder
	if inv, ok := extravars["__inventory__"]; ok && truthy(inv) {
		var err error
		if list, isList := inv.([]any); isList {
			resolved := make([]any, len(list))
			for i, item := range list {
				if resolved[i], err = ResolveInventory(item, job.InventoryRoots); err != nil {
					break
				}
			}
			extravars["__inventory__"] = resolved
		} else {
			extravars["__inventory__"], err = ResolveInventory(inv, job.InventoryRoots)
		}
		if err != nil {
			end(io, counter+1, "[ERROR]: "+err.Error())
			return
		}
	}

	// step 3 : the ssh connections' folder, and the private key
	controlPath, err := privateDir("af_cp", job.ID)
	if err != nil {
		end(io, counter+1, "[ERROR]: Playbook failed: "+err.Error())
		return
	}
	defer os.RemoveAll(controlPath)
	keyEnv := map[string]string{}
	if key != nil {
		k, err := prepareKey(job.ID, key.PrivateKey, key.Passphrase)
		if err != nil {
			logger.Error("[Job %d] The private key cannot be used: %v", job.ID, err)
			end(io, counter+1, "[ERROR]: The private key of the ansible credentials cannot be used: "+err.Error())
			return
		}
		defer k.Cleanup()
		for name, v := range k.Extravars {
			hidden[name] = v
		}
		keyEnv = k.Env
	}

	// step 4 : the playbook's folder and file, a re-run's limit
	directory, err := job.PlaybookDir(text(extravars["__playbookSubPath__"]))
	if err != nil {
		end(io, counter+1, "[ERROR]: "+err.Error())
		return
	}
	extravars["__playbook__"] = PlaybookFile(directory, text(extravars["__playbook__"]))
	rerun := RerunOf(extravars)
	if rerun != nil && len(rerun.Hosts) == 0 {
		end(io, counter+1, "[ERROR]: none of the failed hosts can be re-run: their names are read by ansible as patterns")
		return
	}
	files := Files{Extravars: fmt.Sprintf("extravars_%d.json", job.ID), Hidden: fmt.Sprintf("he_extravars_%d.json", job.ID), Vault: vaultPassword != ""}
	if rerun != nil {
		files.Limit = fmt.Sprintf("limit_%d.txt", job.ID)
	}
	if extravars["__allowJinjaInExtravars__"] != true {
		merged = MarkUnsafe(merged).(map[string]any)
	}
	extravarsJSON, _ := json.Marshal(merged)
	hiddenJSON, _ := json.Marshal(MarkUnsafe(hidden))
	// started again from its checkpoints: at its first unfinished task, without its failed hosts
	args := Args(extravars, files)
	if job.Checkpoints && job.Resume != nil {
		args = ResumeArgs(args, job.Resume)
		resumeNotice(job.ID, job.Resume)
	}
	logger.Notice("Running from directory: %s", directory)
	logger.Notice("Running playbook: %s", text(extravars["__playbook__"]))
	execute(job, io, run{
		directory: directory,
		args:      args,
		stdin:     vaultPassword,
		files:     files,
		keep:      truthy(extravars["__keepExtravars__"]),
		extravars: extravarsJSON,
		hidden:    hiddenJSON,
		limit:     limitContent(rerun),
		env:       withControlPath(keyEnv, controlPath),
	}, counter)
}

// withControlPath is the playbook's environment's additions: the key's (its agent's socket), and
// the ssh connections' folder.
//
// Args:
//
//	keyEnv: the key's additions.
//	controlPath: the ssh connections' folder.
//
// Returns:
//
//	The additions.
func withControlPath(keyEnv map[string]string, controlPath string) map[string]string {
	keyEnv["ANSIBLE_SSH_CONTROL_PATH_DIR"] = controlPath
	return keyEnv
}

// credentialError says why a job's ansible login cannot be used.
//
// Args:
//
//	c: the login, nil when the controller sent none.
//
// Returns:
//
//	The reason.
func credentialError(c *Credential) string {
	if c == nil {
		return "the controller sent no ansible credentials"
	}
	return c.Error
}

// limitContent is a re-run's limit file's content.
//
// Args:
//
//	r: the re-run's limit, nil for another run.
//
// Returns:
//
//	The content, "" for another run.
func limitContent(r *Rerun) string {
	if r == nil {
		return ""
	}
	return LimitFile(r)
}

// run is what execute runs.
type run struct {
	directory string
	args      []string
	stdin     string
	files     Files
	keep      bool
	extravars []byte
	hidden    []byte
	limit     string
	env       map[string]string
}

// jobLog sends a job's log file when it changed.
type jobLog struct {
	file string
	seen string
	io   IO
}

// sync sends the log when it changed since the last time ; at the end, removes it.
//
// Args:
//
//	final: tells that the playbook ended.
func (l *jobLog) sync(final bool) {
	st, err := os.Stat(l.file)
	if err != nil {
		return
	}
	if seen := fmt.Sprintf("%d:%d", st.Size(), st.ModTime().UnixNano()); seen != l.seen {
		l.seen = seen
		if content, err := os.ReadFile(l.file); err == nil {
			l.io.Log(string(content))
		}
	}
	if final {
		_ = os.Remove(l.file)
	}
}

// execute writes a run's files, starts ansible-playbook, follows it to its end and ends the job.
//
// Args:
//
//	job: the job.
//	io: where it sends what it does.
//	r: what it runs.
//	counter: the job's last output number.
func execute(job Job, io IO, r run, counter int64) {
	var written []string
	removeFiles := func() {
		for _, f := range written {
			if r.keep && filepath.Base(f) == r.files.Extravars {
				continue
			}
			_ = os.Remove(f)
		}
		written = nil
	}
	fail := func(err error) {
		removeFiles()
		end(io, counter+1, "[ERROR]: Playbook failed: "+err.Error())
	}

	// step 1 : the playbook's folder, and the files it reads
	if !isDir(r.directory) {
		fail(fmt.Errorf("the playbook folder %s does not exist on runner %s: mount the playbooks or the repository there, or set ANSIBLE_PATH", orNone(r.directory), settings.NodeID()))
		return
	}
	for _, f := range []struct {
		name string
		data []byte
	}{{r.files.Extravars, r.extravars}, {r.files.Hidden, r.hidden}, {r.files.Limit, []byte(r.limit)}} {
		if f.name == "" {
			continue
		}
		file := filepath.Join(r.directory, f.name)
		if err := writePrivate(file, f.data); err != nil {
			fail(err)
			return
		}
		written = append(written, file)
	}
	eventsDir, err := privateDir("af_events", job.ID)
	if err != nil {
		fail(err)
		return
	}
	defer os.RemoveAll(eventsDir)
	eventsFile := filepath.Join(eventsDir, "events.jsonl")
	_ = writePrivate(eventsFile, nil)
	// the pause file, in the same private folder (made only while the job is paused) ; and a
	// playbook that records checkpoints: their file, and what a resume restores
	pauseFile := filepath.Join(eventsDir, "pause")
	checkpointFile, resumeFile := "", ""
	if job.Checkpoints {
		checkpointFile = filepath.Join(eventsDir, "checkpoints.jsonl")
		_ = writePrivate(checkpointFile, nil)
		if job.Resume != nil {
			resumeFile = filepath.Join(eventsDir, "resume.json")
			restored, _ := json.Marshal(map[string]any{"facts": orEmpty(job.Resume.Facts), "vars": orEmpty(job.Resume.Vars)})
			_ = writePrivate(resumeFile, restored)
		}
	}
	artifactsDir, err := privateDir("af_artifacts", job.ID)
	if err != nil {
		fail(err)
		return
	}
	defer os.RemoveAll(artifactsDir)
	artifactsFile := filepath.Join(artifactsDir, "artifacts.json")

	// step 2 : ansible-playbook, in a process group of its own, its streams read
	env := PlaybookEnv(os.Environ())
	CallbackEnv(env, PluginsDir, r.directory, artifactsFile, eventsFile, settings.MaskRegex())
	env["AF_PAUSE_FILE"] = pauseFile
	if checkpointFile != "" {
		CheckpointEnv(env, CachePluginsDir, checkpointFile, resumeFile)
	}
	for k, v := range r.env {
		env[k] = v
	}
	cmd := exec.Command(Command, r.args...)
	cmd.Dir = r.directory
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	cmd.Stdin = strings.NewReader(r.stdin)
	outR, outW, _ := os.Pipe()
	errR, errW, _ := os.Pipe()
	cmd.Stdout, cmd.Stderr = outW, errW
	batcher := output.New(io.Output, counter, settings.ProcessMaxBuffer())
	log := &jobLog{file: filepath.Join(r.directory, ".joblogs", fmt.Sprintf("job_log_%d.log", job.ID)), io: io}
	if err := cmd.Start(); err != nil {
		outW.Close()
		errW.Close()
		outR.Close()
		errR.Close()
		removeFiles()
		TakeArtifacts(artifactsFile)
		TakeStatusFile(r.directory, job.ID)
		log.sync(true)
		io.Exited()
		end(io, batcher.Next(), "Playbook failed: "+err.Error())
		return
	}
	outW.Close()
	errW.Close()
	pid := cmd.Process.Pid
	logger.Info("[Job %d] Process started with PID: %d on host: %s", job.ID, pid, settings.NodeID())
	io.Started(pid)
	// a pause wanted before it started holds it before its first task ; none once it ended
	io.PauseFile(pauseFile)
	defer io.PauseFile("")
	tail := events.Start(eventsFile, "", func(batch []map[string]any) { EventsAndPauses(io, batch) })
	var checkpoints *events.Tail
	if checkpointFile != "" {
		checkpoints = events.Start(checkpointFile, "", io.Checkpoints)
	}
	var readers sync.WaitGroup
	for stream, pipe := range map[string]*os.File{"stdout": outR, "stderr": errR} {
		readers.Add(1)
		go func(stream string, pipe *os.File) {
			defer readers.Done()
			buf := make([]byte, 32*1024)
			for {
				n, err := pipe.Read(buf)
				if n > 0 {
					batcher.Add(stream, buf[:n])
				}
				if err != nil {
					return
				}
			}
		}(stream, pipe)
	}

	// step 3 : an abort looked at, and the job's log sent, every 2 seconds
	var killed sync.Once
	stop := func() {
		killed.Do(func() {
			logger.Warning("[Job %d] Abort requested, stopping the playbook", job.ID)
			if err := killGroup(-pid, syscall.SIGTERM); err != nil {
				_ = cmd.Process.Signal(syscall.SIGTERM)
			}
		})
	}
	done, polled := make(chan struct{}), make(chan struct{})
	ticker := time.NewTicker(Poll)
	go func() {
		defer close(polled)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if io.AbortRequested() {
					stop()
				}
				log.sync(false)
			case <-done:
				return
			}
		}
	}()

	// step 4 : its end, its output read to the end (a process it left behind cut short)
	state, _ := cmd.Process.Wait()
	// the poll ended before anything else is sent : nothing of the job comes after its end
	close(done)
	<-polled
	drained := make(chan struct{})
	go func() { readers.Wait(); close(drained) }()
	select {
	case <-drained:
	case <-time.After(drainWait):
		outR.Close()
		errR.Close()
		<-drained
	}
	outR.Close()
	errR.Close()
	batcher.Flush()
	if checkpoints != nil {
		checkpoints.Stop()
	}
	tail.Stop()
	removeFiles()
	artifacts := TakeArtifacts(artifactsFile)
	if value, problem, found := TakeStatusFile(r.directory, job.ID); found && problem != "" {
		io.Output(output.Record{Output: "[WARNING]: The job status file could not be read: " + problem, Stream: "stderr", Order: batcher.Next()})
	} else if found {
		artifacts[StatusKey] = value
	}
	log.sync(true)
	io.Exited()
	finish(io, state, batcher, artifacts)
}

// orEmpty is a map, an empty one for none (an empty object in JSON).
//
// Args:
//
//	m: the map.
//
// Returns:
//
//	The map.
func orEmpty(m map[string]any) map[string]any {
	if m == nil {
		return map[string]any{}
	}
	return m
}

// orNone says a folder, "(none)" when it is empty.
//
// Args:
//
//	dir: the folder.
//
// Returns:
//
//	Its text.
func orNone(dir string) string {
	if dir == "" {
		return "(none)"
	}
	return dir
}

// finish ends the job as its playbook ended, in the controller's own Runner's words: aborted by
// the operator, stopped by something else, failed with its status, or finished.
//
// Args:
//
//	io: the job's IO.
//	state: how the process ended.
//	b: the job's output numbering.
//	artifacts: what the playbook left.
func finish(io IO, state *os.ProcessState, b *output.Batcher, artifacts map[string]any) {
	status, _ := state.Sys().(syscall.WaitStatus)
	if status.Signaled() && status.Signal() == syscall.SIGTERM {
		if io.AbortRequested() {
			io.ResetAbort()
			io.End(b.Next(), "stderr", "aborted", "Playbook was aborted by the operator", artifacts)
			return
		}
		io.End(b.Next(), "stderr", "failed", "Playbook was aborted by the main process.  Likely some buffer or memory error occured.  Also check the maxBuffer option.", map[string]any{})
		return
	}
	if code := state.ExitCode(); code != 0 {
		shown := fmt.Sprint(code)
		if code < 0 {
			// ended by another signal : no code, as Node.js says it
			shown = "null"
		}
		io.End(b.Next(), "stderr", "failed", "[ERROR]: Playbook failed with status ("+shown+")", artifacts)
		return
	}
	io.End(b.Next(), "stdout", "success", "ok: [Playbook finished] with status (0)", artifacts)
}
