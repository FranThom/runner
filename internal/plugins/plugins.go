// Package plugins holds the ansible plugins of a job, as the controller's own Runner ships them
// (server/src/rte/callback_plugins and server/src/rte/cache_plugins in the application),
// unchanged: af_events writes the playbook's events as JSON lines (AF_EVENTS_FILE), holds it
// before its next task while the job is paused (AF_PAUSE_FILE) and writes its checkpoints
// (AF_CHECKPOINT_FILE) ; af_artifacts writes its set_stats data (AF_ARTIFACTS_FILE) ; the af_facts
// fact cache keeps its facts as checkpoints, and gives a resumed playbook its facts back
// (AF_RESUME_FILE). They are built into the binary and written to folders at the start, the
// folders ansible's callback and cache plugins paths then begin with.
package plugins

import (
	"embed"
	"os"
	"path/filepath"
)

//go:embed callback_plugins/*.py cache_plugins/*.py
var files embed.FS

// Write writes the callback plugins to a folder, made when it is not there.
//
// Args:
//
//	dir: the folder.
//
// Errors:
//
//	When the folder cannot be made or a plugin cannot be written.
func Write(dir string) error {
	return write("callback_plugins", dir)
}

// WriteCache writes the cache plugin (af_facts) to a folder, made when it is not there.
//
// Args:
//
//	dir: the folder.
//
// Errors:
//
//	When the folder cannot be made or the plugin cannot be written.
func WriteCache(dir string) error {
	return write("cache_plugins", dir)
}

// write writes the plugins of one embedded folder to a folder, made when it is not there.
//
// Args:
//
//	from: the embedded folder (callback_plugins, cache_plugins).
//	dir: the folder.
//
// Errors:
//
//	When the folder cannot be made or a plugin cannot be written.
func write(from, dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	entries, _ := files.ReadDir(from)
	for _, e := range entries {
		data, _ := files.ReadFile(from + "/" + e.Name())
		if err := os.WriteFile(filepath.Join(dir, e.Name()), data, 0o644); err != nil {
			return err
		}
	}
	return nil
}
