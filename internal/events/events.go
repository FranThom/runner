// Package events reads a playbook's events as the af_events plugin writes them (one JSON line
// each), as the controller's own Runner reads them (server/src/rte/events.js in the application):
// the file read every half second from where it was left, a line cut at its end kept for the next
// read, each event numbered from 1, handed on in batches of at most 500 events or 2 MiB.
package events

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"sync"
	"time"

	"github.com/ansibleforms/runner/internal/logger"
)

// How often the file is read, and the most a batch holds.
var (
	Every    = 500 * time.Millisecond
	MaxBatch = 500
	MaxBytes = 2 * 1024 * 1024
)

// Tail reads a playbook's events file while it runs.
type Tail struct {
	mu      sync.Mutex
	file    string
	dir     string
	write   func([]map[string]any)
	offset  int64
	partial []byte
	order   int64
	stop    chan struct{}
	done    chan struct{}
	stopped bool
}

// Start starts reading a file every half second.
//
// Args:
//
//	file: the events file.
//	dir: its private folder, removed with it at the end ; empty when it has none.
//	write: what takes each batch, in order.
//
// Returns:
//
//	The tail ; Stop ends it.
func Start(file, dir string, write func([]map[string]any)) *Tail {
	t := &Tail{file: file, dir: dir, write: write, stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(t.done)
		ticker := time.NewTicker(Every)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				t.read()
			case <-t.stop:
				return
			}
		}
	}()
	return t
}

// read reads what the file has more than the last time, and hands its events on.
func (t *Tail) read() {
	t.mu.Lock()
	defer t.mu.Unlock()
	f, err := os.Open(t.file)
	if err != nil {
		// not written yet
		return
	}
	defer f.Close()
	_, _ = f.Seek(t.offset, io.SeekStart)
	data, _ := io.ReadAll(f)
	if len(data) == 0 {
		return
	}
	t.offset += int64(len(data))
	lines := bytes.Split(append(t.partial, data...), []byte("\n"))
	t.partial = append([]byte(nil), lines[len(lines)-1]...)
	var batch []map[string]any
	size := 0
	for _, line := range lines[:len(lines)-1] {
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var e map[string]any
		if err := json.Unmarshal(line, &e); err != nil || e == nil {
			logger.Debug("An event line could not be read: %s", cut(string(line), 120))
			continue
		}
		t.order++
		e["order"] = t.order
		encoded, _ := json.Marshal(e)
		if len(batch) > 0 && (len(batch) >= MaxBatch || size+len(encoded) > MaxBytes) {
			t.write(batch)
			batch, size = nil, 0
		}
		batch = append(batch, e)
		size += len(encoded)
	}
	if len(batch) > 0 {
		t.write(batch)
	}
}

// cut cuts a text at a length.
//
// Args:
//
//	s: the text.
//	n: the length.
//
// Returns:
//
//	The text, at most n bytes.
func cut(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// Stop ends the reading: a last read, then the file and its folder removed.
func (t *Tail) Stop() {
	t.mu.Lock()
	if t.stopped {
		t.mu.Unlock()
		return
	}
	t.stopped = true
	t.mu.Unlock()
	close(t.stop)
	<-t.done
	t.read()
	_ = os.Remove(t.file)
	if t.dir != "" {
		_ = os.Remove(t.dir)
	}
}
