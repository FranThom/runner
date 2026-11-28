package events

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// batches keeps the batches a tail hands on.
type batches struct {
	mu  sync.Mutex
	got [][]map[string]any
}

// write keeps a batch.
func (b *batches) write(batch []map[string]any) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.got = append(b.got, batch)
}

// all lists the batches so far.
func (b *batches) all() [][]map[string]any {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([][]map[string]any(nil), b.got...)
}

// TestTail checks the events read as the file grows: a line cut at its end kept for the next
// read, an unreadable one and a blank one skipped, each numbered ; a last read at the stop, the
// file and its folder removed.
func TestTail(t *testing.T) {
	was := Every
	Every = 10 * time.Millisecond
	defer func() { Every = was }()
	dir := t.TempDir()
	sub := filepath.Join(dir, "af_events_1_x")
	_ = os.Mkdir(sub, 0o700)
	file := filepath.Join(sub, "events.jsonl")
	b := &batches{}
	tail := Start(file, sub, b.write)
	time.Sleep(30 * time.Millisecond)
	f, _ := os.OpenFile(file, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	_, _ = f.WriteString(`{"type":"play","play":"p"}` + "\n" + "not json\n\n" + `{"type":"ta`)
	for i := 0; i < 200 && len(b.all()) == 0; i++ {
		time.Sleep(5 * time.Millisecond)
	}
	_, _ = f.WriteString(`sk","task":"t"}` + "\n" + `null` + "\n")
	f.Close()
	tail.Stop()
	tail.Stop()
	all := b.all()
	var types []string
	for _, batch := range all {
		for _, e := range batch {
			types = append(types, fmt.Sprint(e["type"], ":", e["order"]))
		}
	}
	if strings.Join(types, ",") != "play:1,task:2" {
		t.Errorf("events %v", types)
	}
	if _, err := os.Stat(sub); !os.IsNotExist(err) {
		t.Error("the file and its folder are removed")
	}
}

// TestBatches checks a batch holds at most MaxBatch events and MaxBytes.
func TestBatches(t *testing.T) {
	wasN, wasB := MaxBatch, MaxBytes
	MaxBatch, MaxBytes = 2, 60
	defer func() { MaxBatch, MaxBytes = wasN, wasB }()
	file := filepath.Join(t.TempDir(), "events.jsonl")
	_ = os.WriteFile(file, []byte(strings.Repeat(`{"type":"ok"}`+"\n", 3)+`{"type":"`+strings.Repeat("x", 80)+`"}`+"\n"), 0o600)
	b := &batches{}
	tail := &Tail{file: file, write: b.write}
	tail.read()
	tail.read()
	sizes := []int{}
	for _, batch := range b.all() {
		sizes = append(sizes, len(batch))
	}
	if len(sizes) != 3 || sizes[0] != 2 || sizes[1] != 1 || sizes[2] != 1 {
		t.Errorf("batch sizes %v", sizes)
	}
	if cut("abc", 2) != "ab" || cut("a", 2) != "a" {
		t.Error("cut")
	}
}
