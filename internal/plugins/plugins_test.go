package plugins

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestWrite checks the callback plugins and the cache plugin are written, as they are shipped.
func TestWrite(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "callback_plugins")
	if err := Write(dir); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"af_events.py", "af_artifacts.py"} {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || !strings.Contains(string(data), "CallbackBase") {
			t.Errorf("%s: %v", name, err)
		}
	}
	cache := filepath.Join(t.TempDir(), "cache_plugins")
	if err := WriteCache(cache); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(cache, "af_facts.py")); err != nil || !strings.Contains(string(data), "BaseCacheModule") {
		t.Errorf("af_facts.py: %v", err)
	}
}

// TestWriteFails checks a folder that cannot be made, and a plugin that cannot be written.
func TestWriteFails(t *testing.T) {
	file := filepath.Join(t.TempDir(), "a-file")
	_ = os.WriteFile(file, nil, 0o600)
	if err := Write(filepath.Join(file, "dir")); err == nil {
		t.Error("a folder under a file")
	}
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "af_artifacts.py"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := Write(dir); err == nil {
		t.Error("a plugin over a folder")
	}
}
