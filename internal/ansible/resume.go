package ansible

// This file holds a paused playbook and one that starts again from its checkpoints, as the
// controller's own Runner does (server/src/rte/ansible-core.js in the application): the af_events
// plugin holds the playbook before its next task while the pause file is there and says it as a
// paused and a resumed event, which become the job's paused and resumed items ; it and the af_facts
// fact cache write the playbook's checkpoints, which the controller keeps ; a playbook that starts
// again from them begins at its first unfinished task, without its failed hosts, its facts and
// variables restored.

import (
	"path/filepath"
	"strings"

	"github.com/ansibleforms/runner/internal/logger"
)

// CachePluginsDir is the folder of the af_facts cache plugin, written at the start.
var CachePluginsDir = ""

// defaultCachePaths are ansible's own cache plugins paths, when nothing names others.
var defaultCachePaths = []string{"~/.ansible/plugins/cache", "/usr/share/ansible/plugins/cache"}

// Resume is what a playbook that starts again from its checkpoints restores, as the controller
// sends it (sealed in the run message's resume).
type Resume struct {
	// StartAt is its first unfinished task ; empty to start it again from its start.
	StartAt string `json:"startAt"`
	// Failed are the hosts that had failed: left out of its limit, as ansible had left them out.
	Failed []string `json:"failed"`
	// Facts are each host's facts, the af_facts cache's ; Vars each host's variables (registered,
	// set_fact, include_vars), which the af_events plugin sets back.
	Facts map[string]any `json:"facts"`
	Vars  map[string]any `json:"vars"`
}

// ResumeArgs are the arguments of a playbook that starts again from its checkpoints: at its first
// unfinished task (--start-at-task), without the hosts that had failed (left out of its limit). A
// resume that starts it again from its start keeps the arguments as they are.
//
// Args:
//
//	args: its arguments (Args), its playbook last.
//	r: what it restores ; nil for a first run.
//
// Returns:
//
//	The arguments.
func ResumeArgs(args []string, r *Resume) []string {
	if r == nil {
		return args
	}
	out := append([]string(nil), args[:len(args)-1]...)
	playbook := args[len(args)-1]
	var exclude []string
	for _, h := range r.Failed {
		if IsLiteralHost(h) {
			exclude = append(exclude, "!"+h)
		}
	}
	if len(exclude) > 0 {
		at := -1
		for i, a := range out {
			if a == "--limit" {
				at = i
			}
		}
		// a limit from a file (a re-run on the failed hosts) is kept: its hosts were literal already
		if at < 0 {
			out = append(out, "--limit", "all,"+strings.Join(exclude, ","))
		} else if !strings.HasPrefix(out[at+1], "@") {
			out[at+1] += "," + strings.Join(exclude, ",")
		}
	}
	if r.StartAt != "" {
		out = append(out, "--start-at-task", r.StartAt)
	}
	return append(out, playbook)
}

// CheckpointEnv sets the environment of a playbook that records checkpoints: the af_facts fact
// cache (its folder first in the cache plugins path, then the ones named before, else ansible's
// own), the file the plugins write its checkpoints to, and, when it starts again from them, the
// file they restore from.
//
// Args:
//
//	env: the playbook's environment, changed.
//	cacheDir: the cache plugin's folder.
//	checkpointFile: the checkpoints file (AF_CHECKPOINT_FILE).
//	resumeFile: what a resume restores (AF_RESUME_FILE) ; empty when it starts afresh.
func CheckpointEnv(env map[string]string, cacheDir, checkpointFile, resumeFile string) {
	named := defaultCachePaths
	if v := env["ANSIBLE_CACHE_PLUGINS"]; v != "" {
		named = nil
		for _, p := range filepath.SplitList(v) {
			if p != "" {
				named = append(named, p)
			}
		}
	}
	seen := map[string]bool{}
	var paths []string
	for _, p := range append([]string{cacheDir}, named...) {
		if !seen[p] {
			seen[p] = true
			paths = append(paths, p)
		}
	}
	env["ANSIBLE_CACHE_PLUGINS"] = strings.Join(paths, string(filepath.ListSeparator))
	env["ANSIBLE_CACHE_PLUGIN"] = "af_facts"
	env["AF_CHECKPOINT_FILE"] = checkpointFile
	if resumeFile != "" {
		env["AF_RESUME_FILE"] = resumeFile
	}
}

// EventsAndPauses hands a batch of events on, with the plugin's pause and resume taken out of it:
// they become the job's paused and resumed items, in their place among the others.
//
// Args:
//
//	io: the job's IO.
//	batch: the events, in order.
func EventsAndPauses(io IO, batch []map[string]any) {
	var kept []map[string]any
	flush := func() {
		if len(kept) > 0 {
			io.Events(kept)
		}
		kept = nil
	}
	for _, e := range batch {
		switch e["type"] {
		case "paused":
			flush()
			data, _ := e["data"].(map[string]any)
			after, _ := data["after"].(string)
			next, _ := data["next"].(string)
			io.Paused(after, next)
		case "resumed":
			flush()
			io.Resumed()
		default:
			kept = append(kept, e)
		}
	}
	flush()
}

// resumeNotice says in the log that a playbook starts again from its checkpoints.
//
// Args:
//
//	jobID: the job.
//	r: what it restores.
func resumeNotice(jobID int64, r *Resume) {
	at := ""
	if r.StartAt != "" {
		at = " at task " + r.StartAt
	}
	logger.Notice("[Job %d] Resuming from its checkpoints%s", jobID, at)
}
