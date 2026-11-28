// Package output turns what a playbook writes into the job's output records, as the controller's
// own Runner does (server/src/lib/outputBatcher.js in the application): its two streams read as
// UTF-8, gathered for half a second or 64 KiB, the chunks of the same stream in a row joined into
// one record, each record numbered in order ; and no more of a stream stored than
// PROCESS_MAX_BUFFER, a warning in its place, while the playbook goes on.
package output

import (
	"fmt"
	"sync"
	"time"
	"unicode/utf8"
)

// When a batch goes: after half a second, or once 64 KiB wait.
var (
	FlushAfter = 500 * time.Millisecond
	FlushBytes = 64 * 1024
)

// Record is one output record of a job, as the controller stores it.
type Record struct {
	// Output is the text.
	Output string
	// Stream is stdout or stderr.
	Stream string
	// Order numbers it among the job's output.
	Order int64
}

// chunk is a piece of a stream waiting for its batch.
type chunk struct {
	stream string
	text   string
}

// Batcher gathers a job's output into records. Its methods may be called from any goroutine.
type Batcher struct {
	mu        sync.Mutex
	write     func(Record)
	order     int64
	maxBytes  int
	pending   []chunk
	pendBytes int
	timer     *time.Timer
	// stored and capped are by stream ; partial holds a character cut between two reads.
	stored  map[string]int
	capped  map[string]bool
	partial map[string][]byte
}

// New makes a batcher.
//
// Args:
//
//	write: what takes each record, in order.
//	lastOrder: the job's last output number: the first record is the next one.
//	maxBytes: the most of a stream stored (PROCESS_MAX_BUFFER), 0 for no limit.
//
// Returns:
//
//	The batcher.
func New(write func(Record), lastOrder int64, maxBytes int) *Batcher {
	return &Batcher{write: write, order: lastOrder, maxBytes: maxBytes,
		stored: map[string]int{}, capped: map[string]bool{}, partial: map[string][]byte{}}
}

// streamOf is a stream's name: stderr, else stdout.
//
// Args:
//
//	s: the name given.
//
// Returns:
//
//	stdout or stderr.
func streamOf(s string) string {
	if s == "stderr" {
		return s
	}
	return "stdout"
}

// complete splits bytes into the whole characters and a character cut at their end.
//
// Args:
//
//	b: the bytes.
//
// Returns:
//
//	The whole part, and the cut character's bytes (none when the end is whole).
func complete(b []byte) ([]byte, []byte) {
	for i := len(b) - 1; i >= 0 && i >= len(b)-utf8.UTFMax; i-- {
		if utf8.RuneStart(b[i]) {
			if !utf8.FullRune(b[i:]) {
				return b[:i], b[i:]
			}
			break
		}
	}
	return b, nil
}

// Add takes what a stream wrote.
//
// Args:
//
//	stream: stdout or stderr.
//	data: what it wrote: a character cut at its end waits for the next read.
func (b *Batcher) Add(stream string, data []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := streamOf(stream)
	whole, cut := complete(append(b.partial[s], data...))
	b.partial[s] = append([]byte(nil), cut...)
	b.add(s, string(whole))
}

// add takes a text of a stream: cut at PROCESS_MAX_BUFFER, gathered, and its batch sent once
// large or old enough. The caller holds the lock.
//
// Args:
//
//	s: the stream.
//	text: the text.
func (b *Batcher) add(s, text string) {
	if b.capped[s] || text == "" {
		return
	}
	if b.maxBytes > 0 && b.stored[s]+len(text) > b.maxBytes {
		// what still fits (a stream not capped stored no more than maxBytes), cut on a
		// character's boundary
		room := b.maxBytes - b.stored[s]
		for room > 0 && !utf8.RuneStart(text[room]) {
			room--
		}
		text = text[:room] + fmt.Sprintf("\n[WARNING]: the %s of this job passed PROCESS_MAX_BUFFER (%d bytes): the rest is not stored, the playbook goes on\n", s, b.maxBytes)
		b.capped[s] = true
	}
	b.stored[s] += len(text)
	b.pending = append(b.pending, chunk{stream: s, text: text})
	b.pendBytes += len(text)
	if b.pendBytes >= FlushBytes {
		b.flush()
	} else if b.timer == nil {
		b.timer = time.AfterFunc(FlushAfter, b.Flush)
	}
}

// Flush sends what waits, now: at the playbook's end, and when the timer fires. A character
// still cut is sent as it is (U+FFFD in its place).
func (b *Batcher) Flush() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, s := range []string{"stdout", "stderr"} {
		if len(b.partial[s]) > 0 {
			rest := string(b.partial[s])
			b.partial[s] = nil
			b.add(s, rest)
		}
	}
	b.flush()
}

// flush sends the records of what waits. The caller holds the lock.
func (b *Batcher) flush() {
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}
	batch := b.pending
	b.pending, b.pendBytes = nil, 0
	var rows []chunk
	for _, c := range batch {
		if n := len(rows); n > 0 && rows[n-1].stream == c.stream {
			rows[n-1].text += c.text
			continue
		}
		rows = append(rows, c)
	}
	for _, r := range rows {
		b.order++
		b.write(Record{Output: r.text, Stream: r.stream, Order: b.order})
	}
}

// Order is the last number given: the job's end comes after it.
//
// Returns:
//
//	The number.
func (b *Batcher) Order() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.order
}

// Next gives the next number, to a record written apart (a warning, the job's end).
//
// Returns:
//
//	The number.
func (b *Batcher) Next() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.order++
	return b.order
}
