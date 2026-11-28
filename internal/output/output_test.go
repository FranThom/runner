package output

import (
	"strings"
	"sync"
	"testing"
	"time"
)

// collector keeps the records a batcher writes.
type collector struct {
	mu   sync.Mutex
	rows []Record
}

// write keeps a record.
func (c *collector) write(r Record) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rows = append(c.rows, r)
}

// got lists the records written.
func (c *collector) got() []Record {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Record(nil), c.rows...)
}

// TestJoinAndOrder checks the chunks of a stream in a row joined into one record, the streams
// kept apart in their order, numbered after the job's last output.
func TestJoinAndOrder(t *testing.T) {
	c := &collector{}
	b := New(c.write, 10, 0)
	b.Add("stdout", []byte("a"))
	b.Add("stdout", []byte("b"))
	b.Add("stderr", []byte("x"))
	b.Add("other", []byte("c"))
	b.Flush()
	rows := c.got()
	if len(rows) != 3 || rows[0] != (Record{"ab", "stdout", 11}) || rows[1] != (Record{"x", "stderr", 12}) || rows[2] != (Record{"c", "stdout", 13}) {
		t.Errorf("rows %v", rows)
	}
	if b.Order() != 13 || b.Next() != 14 {
		t.Errorf("order %d", b.Order())
	}
	b.Flush()
	if len(c.got()) != 3 {
		t.Error("nothing waiting, nothing written")
	}
}

// TestTimerAndSize checks a batch goes after half a second, or at once once 64 KiB wait.
func TestTimerAndSize(t *testing.T) {
	wasAfter, wasBytes := FlushAfter, FlushBytes
	FlushAfter, FlushBytes = 20*time.Millisecond, 8
	defer func() { FlushAfter, FlushBytes = wasAfter, wasBytes }()
	c := &collector{}
	b := New(c.write, 0, 0)
	b.Add("stdout", []byte("123"))
	for i := 0; i < 100 && len(c.got()) == 0; i++ {
		time.Sleep(5 * time.Millisecond)
	}
	if rows := c.got(); len(rows) != 1 || rows[0].Output != "123" {
		t.Errorf("after the timer: %v", rows)
	}
	b.Add("stdout", []byte("123456789"))
	if rows := c.got(); len(rows) != 2 || rows[1].Output != "123456789" {
		t.Errorf("at once when large: %v", rows)
	}
}

// TestCutCharacter checks a character cut between two reads joined again, and one left cut at
// the end sent as it is.
func TestCutCharacter(t *testing.T) {
	c := &collector{}
	b := New(c.write, 0, 0)
	euro := []byte("€")
	b.Add("stdout", append([]byte("a"), euro[:2]...))
	b.Add("stdout", euro[2:])
	b.Add("stderr", euro[:1])
	b.Flush()
	rows := c.got()
	if len(rows) != 2 || rows[0].Output != "a€" || rows[1].Output != "\xe2" {
		t.Errorf("rows %v", rows)
	}
	if whole, cut := complete([]byte("\x80\x80\x80\x80\x80")); len(whole) != 5 || cut != nil {
		t.Error("no character start in reach: kept whole")
	}
}

// TestMaxBytes checks a stream stored up to PROCESS_MAX_BUFFER, cut on a character, a warning in
// the rest's place, and nothing more of it ; the other stream goes on.
func TestMaxBytes(t *testing.T) {
	c := &collector{}
	b := New(c.write, 0, 5)
	b.Add("stdout", []byte("abcd€xyz"))
	b.Add("stdout", []byte("more"))
	b.Add("stderr", []byte("err"))
	b.Flush()
	rows := c.got()
	if len(rows) != 2 || !strings.HasPrefix(rows[0].Output, "abcd\n[WARNING]: the stdout of this job passed PROCESS_MAX_BUFFER (5 bytes)") || rows[1].Output != "err" {
		t.Errorf("rows %v", rows)
	}
	full := New(c.write, 0, 3)
	full.Add("stdout", []byte("abc"))
	full.Add("stdout", []byte("d"))
	full.Flush()
	if rows := c.got(); !strings.HasPrefix(rows[len(rows)-1].Output, "abc\n[WARNING]") {
		t.Errorf("full exactly, then more: %q", rows[len(rows)-1].Output)
	}
}
