// Package jobstream is what goes between the Runner and a job's container: the job in, on the
// container's stdin, once, then its controls (a pause, a resume) as they come ; its items out, on
// its stdout, one numbered JSON line each.
//
//	in   one JSON line: the job (Header), its secrets among it
//	     then a tar of its folders: <folder>/<path> for each folder the job names
//	     then a JSON line per control: {"t":"pause","paused":true,"by":"admin"}
//	out  {"seq":1,"item":{"kind":"started",...}}
//	     {"seq":2,"item":{"kind":"output","record":{...}}}
//	     ... {"seq":n,"item":{"kind":"end",...}}
//
// A line is numbered so a stream read again (a dropped log stream, a Runner that restarted)
// skips what was read already.
package jobstream

import (
	"archive/tar"
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

// Header is a job as its container gets it.
type Header struct {
	// ID is the job's id.
	ID int64 `json:"id"`
	// Extravars are its extra vars ; LastOrder its last output number.
	Extravars map[string]any `json:"extravars"`
	LastOrder int64          `json:"lastOrder"`
	// Secrets are its secrets, as the controller sent them sealed.
	Secrets json.RawMessage `json:"secrets"`
	// Playbook is the folder of the stream its playbook's folder is (its sub folder under it).
	Playbook string `json:"playbook"`
	// Inventories are its inventories' folders: their repository, and their folder of the stream.
	Inventories []Inventory `json:"inventories"`
	// Key is the job's own key (socket.JobKey), which seals its checkpoints for the controller ;
	// none when it records none.
	Key []byte `json:"key,omitempty"`
	// Resume is what a playbook that starts again from its checkpoints restores (the run
	// message's resume, opened): { startAt, failed, facts, vars } ; none for a first run.
	Resume json.RawMessage `json:"resume,omitempty"`
}

// Inventory is a folder of a job's inventories.
type Inventory struct {
	// Repository is its repository's name, empty for the local inventories folder.
	Repository string `json:"repository"`
	// Folder is its folder of the stream.
	Folder string `json:"folder"`
}

// maxHeader is the longest header line read.
const maxHeader = 64 * 1024 * 1024

// ─── the job in ───────────────────────────────────────────────────────────────

// WriteJob writes a job: its header line, then its folders as a tar, each under its name.
//
// Args:
//
//	w: where it goes (the container's stdin).
//	h: the job.
//	folders: the folders by their name in the stream ; one that is not there is left out.
//
// Errors:
//
//	When it cannot be written or a folder cannot be read.
func WriteJob(w io.Writer, h Header, folders map[string]string) error {
	line, err := json.Marshal(h)
	if err != nil {
		return err
	}
	if _, err := w.Write(append(line, '\n')); err != nil {
		return err
	}
	tw := tar.NewWriter(w)
	names := make([]string, 0, len(folders))
	for name := range folders {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if err := addFolder(tw, name, folders[name]); err != nil {
			return err
		}
	}
	return tw.Close()
}

// addFolder adds a folder to the tar under a name: its folders and files, links followed as the
// controller's bundles follow them.
//
// Args:
//
//	tw: the tar.
//	name: its name in the stream.
//	dir: the folder.
//
// Errors:
//
//	When it cannot be read or written.
func addFolder(tw *tar.Writer, name, dir string) error {
	if _, err := os.Stat(dir); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	return filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(dir, path)
		target := filepath.ToSlash(filepath.Join(name, rel))
		info, err := os.Stat(path)
		if err != nil {
			return err
		}
		if info.IsDir() {
			return tw.WriteHeader(&tar.Header{Name: target + "/", Mode: int64(info.Mode().Perm()), Typeflag: tar.TypeDir})
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		if err := tw.WriteHeader(&tar.Header{Name: target, Mode: int64(info.Mode().Perm()), Size: info.Size(), Typeflag: tar.TypeReg}); err != nil {
			return err
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = io.Copy(tw, f)
		return err
	})
}

// ReadJob reads a job: its header, and its folders unpacked into a folder.
//
// Args:
//
//	r: where it comes from (stdin).
//	into: the folder its folders go in.
//
// Returns:
//
//	The job.
//
// Errors:
//
//	When it cannot be read, or its tar holds an entry outside its folder or a link.
func ReadJob(r io.Reader, into string) (Header, error) {
	return ReadJobFrom(NewReader(r), into)
}

// NewReader is the buffered reader of a job's stdin: ReadJobFrom reads the job from it, and
// ReadControls what comes after it.
//
// Args:
//
//	r: the stdin.
//
// Returns:
//
//	The reader.
func NewReader(r io.Reader) *bufio.Reader { return bufio.NewReaderSize(r, 64*1024) }

// ReadJobFrom reads a job as ReadJob does, from a buffered reader: it stops at the end of the
// tar, what comes after it (the controls) left in the reader.
//
// Args:
//
//	br: where it comes from (NewReader).
//	into: the folder its folders go in.
//
// Returns:
//
//	The job.
//
// Errors:
//
//	When it cannot be read, or its tar holds an entry outside its folder or a link.
func ReadJobFrom(br *bufio.Reader, into string) (Header, error) {
	var h Header
	line, err := readLine(br)
	if err != nil {
		return h, fmt.Errorf("the job's header cannot be read: %v", err)
	}
	if err := json.Unmarshal(line, &h); err != nil {
		return h, fmt.Errorf("the job's header cannot be read: %v", err)
	}
	tr := tar.NewReader(br)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return h, nil
		}
		if err != nil {
			return h, fmt.Errorf("the job's files cannot be read: %v", err)
		}
		name := filepath.Clean(hdr.Name)
		if filepath.IsAbs(name) || name == ".." || strings.HasPrefix(name, "../") {
			return h, fmt.Errorf("the job's files hold %s, outside their folder", hdr.Name)
		}
		target := filepath.Join(into, name)
		mode := os.FileMode(hdr.Mode).Perm()
		switch hdr.Typeflag {
		case tar.TypeDir:
			err = os.MkdirAll(target, mode|0o700)
		case tar.TypeReg:
			err = writeFile(target, tr, mode|0o600)
		default:
			return h, fmt.Errorf("the job's files hold %s, not a file nor a folder", hdr.Name)
		}
		if err != nil {
			return h, err
		}
	}
}

// readLine reads a line, at most maxHeader long.
//
// Args:
//
//	br: the reader.
//
// Returns:
//
//	The line, without its end.
//
// Errors:
//
//	When it cannot be read, or is too long.
func readLine(br *bufio.Reader) ([]byte, error) {
	var line []byte
	for {
		part, more, err := br.ReadLine()
		if err != nil {
			return nil, err
		}
		line = append(line, part...)
		if len(line) > maxHeader {
			return nil, errors.New("it is too long")
		}
		if !more {
			return line, nil
		}
	}
}

// writeFile writes a file of the tar.
//
// Args:
//
//	target: the file.
//	r: its content.
//	mode: its mode.
//
// Errors:
//
//	When it cannot be written.
func writeFile(target string, r io.Reader, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
		return err
	}
	out, err := os.OpenFile(target, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, r)
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	return err
}

// ─── the controls in ──────────────────────────────────────────────────────────

// Control is what the Runner asks of a running job after its start: hold its playbook before its
// next task (Paused), or let it go on ; By is who asked.
type Control struct {
	T      string `json:"t"`
	Paused bool   `json:"paused"`
	By     string `json:"by"`
}

// ControlLine is a pause or a resume as it goes on a job's stdin.
//
// Args:
//
//	paused: true to hold the playbook, false to let it go on.
//	by: who asked.
//
// Returns:
//
//	The line, its end included.
func ControlLine(paused bool, by string) []byte {
	line, _ := json.Marshal(Control{T: "pause", Paused: paused, By: by})
	return append(line, '\n')
}

// ReadControls reads the controls that come on a job's stdin after the job, each handed on ; a
// line that is not one skipped. It returns once the stdin ends.
//
// Args:
//
//	r: the rest of the stdin (ReadJobFrom's reader).
//	each: what takes each control.
func ReadControls(r io.Reader, each func(Control)) {
	scan := bufio.NewScanner(r)
	scan.Buffer(make([]byte, 4096), 64*1024)
	for scan.Scan() {
		var c Control
		if json.Unmarshal(scan.Bytes(), &c) == nil && c.T == "pause" {
			each(c)
		}
	}
}

// ─── the items out ────────────────────────────────────────────────────────────

// Line is an item of the job, numbered.
type Line struct {
	Seq  int64          `json:"seq"`
	Item map[string]any `json:"item"`
}

// Writer writes a job's items as numbered lines. Its Write may be called from any goroutine.
type Writer struct {
	mu  sync.Mutex
	w   io.Writer
	seq int64
}

// NewWriter makes a writer.
//
// Args:
//
//	w: where the lines go (stdout).
//
// Returns:
//
//	The writer.
func NewWriter(w io.Writer) *Writer { return &Writer{w: w} }

// Write writes an item, numbered after the last one.
//
// Args:
//
//	item: { kind, ... }.
func (w *Writer) Write(item map[string]any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.seq++
	line, _ := json.Marshal(Line{Seq: w.seq, Item: item})
	_, _ = w.w.Write(append(line, '\n'))
}

// Reader reads a job's lines, skipping the ones read already.
type Reader struct {
	// Last is the last line taken.
	Last int64
}

// Read reads a stream of lines: each one after Last handed on, Last moved ; a line that is not
// one (something else the container said) skipped.
//
// Args:
//
//	r: the stream (the container's logs, from their start).
//	each: what takes each item.
//
// Errors:
//
//	When the stream breaks (not at its end).
func (rd *Reader) Read(r io.Reader, each func(map[string]any)) error {
	scan := bufio.NewScanner(r)
	scan.Buffer(make([]byte, 64*1024), maxHeader)
	for scan.Scan() {
		var l Line
		if err := json.Unmarshal(scan.Bytes(), &l); err != nil || l.Seq == 0 || l.Item == nil {
			continue
		}
		if l.Seq <= rd.Last {
			continue
		}
		rd.Last = l.Seq
		each(l.Item)
	}
	return scan.Err()
}
