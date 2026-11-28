// Package plugins holds the two ansible callback plugins of a job, as the controller's own Runner
// ships them (server/src/rte/callback_plugins in the application), unchanged: af_events writes
// the playbook's events as JSON lines (AF_EVENTS_FILE), af_artifacts its set_stats data
// (AF_ARTIFACTS_FILE). They are built into the binary and written to a folder at the start, the
// folder ansible's callback plugins path then begins with.
package plugins

import (
	"embed"
	"os"
	"path/filepath"
)

//go:embed callback_plugins/*.py
var files embed.FS

// Write writes the plugins to a folder, made when it is not there.
//
// Args:
//
//	dir: the folder.
//
// Errors:
//
//	When the folder cannot be made or a plugin cannot be written.
func Write(dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	entries, _ := files.ReadDir("callback_plugins")
	for _, e := range entries {
		data, _ := files.ReadFile("callback_plugins/" + e.Name())
		if err := os.WriteFile(filepath.Join(dir, e.Name()), data, 0o644); err != nil {
			return err
		}
	}
	return nil
}
