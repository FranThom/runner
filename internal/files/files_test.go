package files

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// entry is an entry of a test bundle.
type entry struct {
	name string
	body string
	kind byte
}

// bundleOf makes a tar.gz.
//
// Args:
//
//	entries: its entries.
//
// Returns:
//
//	Its bytes, and their sha256.
func bundleOf(entries ...entry) ([]byte, string) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, e := range entries {
		kind := e.kind
		if kind == 0 {
			kind = tar.TypeReg
		}
		hdr := &tar.Header{Name: e.name, Mode: 0o644, Size: int64(len(e.body)), Typeflag: kind}
		if kind != tar.TypeReg {
			hdr.Size = 0
			hdr.Mode = 0o755
			hdr.Linkname = "target"
		}
		_ = tw.WriteHeader(hdr)
		_, _ = tw.Write([]byte(e.body))
	}
	_ = tw.Close()
	_ = gz.Close()
	sum := sha256.Sum256(buf.Bytes())
	return buf.Bytes(), hex.EncodeToString(sum[:])
}

// hashOf is a bundle hash of a letter.
func hashOf(c string) string { return strings.Repeat(c, 64) }

// sender is a fake controller: asked for a bundle, it sends it in parts.
//
// Args:
//
//	c: the cache.
//	data: the bundle.
//	sum: the sha256 it says.
//
// Returns:
//
//	The ask, and how many times it was asked.
func sender(c *Cache, data []byte, sum string) (func(string) bool, *int32) {
	var asked int32
	return func(h string) bool {
		atomic.AddInt32(&asked, 1)
		go func() {
			time.Sleep(20 * time.Millisecond)
			half := len(data) / 2
			c.Deliver(map[string]any{"hash": h, "data": base64.StdEncoding.EncodeToString(data[:half])})
			c.Deliver(map[string]any{"hash": h, "data": base64.StdEncoding.EncodeToString(data[half:]), "last": true, "sha256": sum})
		}()
		return true
	}, &asked
}

// TestFetchAndCheckout checks a bundle fetched once for two jobs, unpacked into their folders,
// kept in the cache, used again from it ; and their folders released.
func TestFetchAndCheckout(t *testing.T) {
	c, err := New(t.TempDir(), 1<<20, "rte-host-8000")
	if err != nil {
		t.Fatal(err)
	}
	data, sum := bundleOf(entry{name: "site.yml", body: "- hosts: all"}, entry{name: "roles/", kind: tar.TypeDir}, entry{name: "roles/r/tasks/main.yml", body: "x"})
	ask, asked := sender(c, data, sum)
	h := hashOf("a")
	got := make(chan string, 2)
	for i := 0; i < 2; i++ {
		go func() {
			folder, _ := c.JobFolder(7)
			into, err := c.Checkout(h, ask, filepath.Join(folder, "playbooks"))
			if err != nil {
				t.Error(err)
			}
			got <- into
		}()
	}
	a, b := <-got, <-got
	if *asked != 1 {
		t.Errorf("asked %d times", *asked)
	}
	for _, into := range []string{a, b} {
		if data, err := os.ReadFile(filepath.Join(into, "roles/r/tasks/main.yml")); err != nil || string(data) != "x" {
			t.Errorf("unpacked %s: %v", into, err)
		}
	}
	if c.UsedBytes() != int64(len(data)) {
		t.Errorf("used %d", c.UsedBytes())
	}
	if _, err := c.Checkout(h, func(string) bool { t.Error("asked again"); return false }, filepath.Join(t.TempDir(), "x")); err != nil {
		t.Error(err)
	}
	c.Release(filepath.Dir(a))
	c.Release("/elsewhere")
	c.Release("")
	if _, err := os.Stat(filepath.Dir(a)); !os.IsNotExist(err) {
		t.Error("released")
	}
}

// TestKeepNone checks a cache of no size: a bundle goes once unpacked.
func TestKeepNone(t *testing.T) {
	c, _ := New(t.TempDir(), 0, "o")
	data, sum := bundleOf(entry{name: "a", body: "1"})
	ask, _ := sender(c, data, sum)
	if _, err := c.Checkout(hashOf("b"), ask, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	if c.UsedBytes() != 0 {
		t.Error("kept none")
	}
}

// TestRefused checks the bundles refused, each said: damaged, not a tar.gz, an entry outside its
// folder or a link, an error from the controller, nothing connected, a hash that is not one.
func TestRefused(t *testing.T) {
	c, _ := New(t.TempDir(), 1<<20, "o")
	good, _ := bundleOf(entry{name: "a", body: "1"})
	outside, outSum := bundleOf(entry{name: "../evil", body: "x"})
	abs, absSum := bundleOf(entry{name: "/etc/x", body: "x"})
	link, linkSum := bundleOf(entry{name: "l", kind: tar.TypeSymlink})
	cut := good[:len(good)/2]
	cutSum := sha256.Sum256(cut)
	for i, tc := range []struct {
		data []byte
		sum  string
		want string
	}{
		{good, hashOf("0"), "arrived damaged"},
		{[]byte("not gzip"), "", "no tar.gz"},
		{cut, hex.EncodeToString(cutSum[:]), "no tar.gz"},
		{outside, outSum, "outside their folder"},
		{abs, absSum, "outside their folder"},
		{link, linkSum, "not a file nor a folder"},
	} {
		ask, _ := sender(c, tc.data, tc.sum)
		if _, err := c.Ensure(hashOf(string(rune('a'+i))), ask); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%d: %v", i, err)
		}
	}
	errAsk := func(h string) bool {
		go c.Deliver(map[string]any{"hash": h, "error": "too large"})
		return true
	}
	if _, err := c.Ensure(hashOf("1"), errAsk); err == nil || !strings.Contains(err.Error(), "could not send the job's files: too large") {
		t.Errorf("controller error: %v", err)
	}
	if _, err := c.Ensure(hashOf("2"), func(string) bool { return false }); err == nil || !strings.Contains(err.Error(), "not connected") {
		t.Errorf("not connected: %v", err)
	}
	if _, err := c.Ensure("nope", nil); err == nil || !strings.Contains(err.Error(), "not a bundle hash") {
		t.Errorf("bad hash: %v", err)
	}
	if _, err := c.Checkout("nope", nil, t.TempDir()); err == nil {
		t.Error("checkout of a bad hash")
	}
	badData := func(h string) bool {
		go c.Deliver(map[string]any{"hash": h, "data": "%%%"})
		return true
	}
	if _, err := c.Ensure(hashOf("3"), badData); err == nil || !strings.Contains(err.Error(), "could not be written") {
		t.Errorf("bad base64: %v", err)
	}
	c.Deliver(map[string]any{"hash": hashOf("9")})
	entries, _ := os.ReadDir(c.dir)
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".part") {
			t.Errorf("a part is left: %s", e.Name())
		}
	}
}

// TestTimeoutAndFailAll checks a bundle that never arrives, and every transfer failed at once
// when the socket goes.
func TestTimeoutAndFailAll(t *testing.T) {
	was := FetchTimeout
	FetchTimeout = 50 * time.Millisecond
	defer func() { FetchTimeout = was }()
	c, _ := New(t.TempDir(), 1<<20, "o")
	if _, err := c.Ensure(hashOf("4"), func(string) bool { return true }); err == nil || !strings.Contains(err.Error(), "did not arrive within") {
		t.Errorf("timeout: %v", err)
	}
	FetchTimeout = time.Minute
	errs := make(chan error, 1)
	go func() { _, err := c.Ensure(hashOf("5"), func(string) bool { return true }); errs <- err }()
	for {
		c.mu.Lock()
		n := len(c.pending)
		c.mu.Unlock()
		if n == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.FailAll(errors.New("the socket closed"))
	if err := <-errs; err == nil || err.Error() != "the socket closed" {
		t.Errorf("fail all: %v", err)
	}
}

// TestEvict checks the cache's size: the least recently used bundles go, never the one that just
// arrived ; a smaller size evicts at once.
func TestEvict(t *testing.T) {
	dir := t.TempDir()
	c, _ := New(dir, 1<<20, "o")
	for i, name := range []string{hashOf("6"), hashOf("7"), hashOf("8")} {
		f := filepath.Join(dir, name+suffix)
		_ = os.WriteFile(f, make([]byte, 100), 0o600)
		at := time.Now().Add(time.Duration(i) * time.Minute)
		_ = os.Chtimes(f, at, at)
	}
	_ = os.WriteFile(filepath.Join(dir, "other.txt"), nil, 0o600)
	c.SetMaxBytes(150)
	if c.UsedBytes() != 100 {
		t.Errorf("used %d", c.UsedBytes())
	}
	if _, err := os.Stat(filepath.Join(dir, hashOf("8")+suffix)); err != nil {
		t.Error("the most recently used is kept")
	}
	c.SetMaxBytes(-5)
	if c.UsedBytes() != 0 {
		t.Errorf("used %d", c.UsedBytes())
	}
}

// TestPruneAndHeartbeat checks what an earlier start left is removed, and the folders of a Runner
// gone 10 minutes ; a Runner still here is left.
func TestPruneAndHeartbeat(t *testing.T) {
	dir := t.TempDir()
	mine := filepath.Join(dir, "jobs", "me", "3-x")
	_ = os.MkdirAll(mine, 0o700)
	_ = os.MkdirAll(filepath.Join(dir, hashOf("a")+".unpack"), 0o700)
	_ = os.WriteFile(filepath.Join(dir, hashOf("b")), nil, 0o600)
	old := filepath.Join(dir, hashOf("c")+".abc.part")
	fresh := filepath.Join(dir, hashOf("d")+".def.part")
	_ = os.WriteFile(old, nil, 0o600)
	_ = os.WriteFile(fresh, nil, 0o600)
	long := time.Now().Add(-time.Hour)
	_ = os.Chtimes(old, long, long)
	gone := filepath.Join(dir, "jobs", "gone")
	silent := filepath.Join(dir, "jobs", "silent")
	here := filepath.Join(dir, "jobs", "here")
	for _, d := range []string{gone, silent, here} {
		_ = os.MkdirAll(d, 0o700)
	}
	_ = os.WriteFile(filepath.Join(gone, alive), nil, 0o600)
	_ = os.Chtimes(filepath.Join(gone, alive), long, long)
	_ = os.Chtimes(silent, long, long)
	_ = os.WriteFile(filepath.Join(here, alive), nil, 0o600)
	c, err := New(dir, 1, "me")
	if err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]bool{mine: false, filepath.Join(dir, hashOf("a")+".unpack"): false, filepath.Join(dir, hashOf("b")): false, old: false, fresh: true, gone: false, silent: false, here: true, filepath.Join(c.jobsDir, alive): true} {
		if _, err := os.Stat(path); (err == nil) != want {
			t.Errorf("%s: there %v", path, err == nil)
		}
	}
	if c2, _ := New(t.TempDir(), 1, "!!!"); filepath.Base(c2.jobsDir) != "___" {
		t.Errorf("owner %s", c2.jobsDir)
	}
	if c3, _ := New(t.TempDir(), 1, ""); filepath.Base(c3.jobsDir) != "rte" {
		t.Errorf("no owner %s", c3.jobsDir)
	}
}

// TestNew checks a cache folder that cannot be made.
func TestNew(t *testing.T) {
	file := filepath.Join(t.TempDir(), "f")
	_ = os.WriteFile(file, nil, 0o600)
	if _, err := New(filepath.Join(file, "cache"), 1, "o"); err == nil {
		t.Error("a cache under a file")
	}
}

// TestErrors checks the errors of the disk: a part that cannot be written, a bundle that cannot be
// put in place, a folder that cannot be made, a bundle that cannot be unpacked ; a fail twice.
func TestErrors(t *testing.T) {
	dir := t.TempDir()
	c, _ := New(dir, 1<<20, "o")
	_ = os.Chmod(dir, 0o500)
	if _, err := c.Ensure(hashOf("e"), func(string) bool { return true }); err == nil || !strings.Contains(err.Error(), "could not be written") {
		t.Errorf("no part: %v", err)
	}
	_ = os.Chmod(dir, 0o700)
	c.fail(hashOf("e"), errors.New("twice"))
	data, sum := bundleOf(entry{name: "a", body: "1"})
	blocked := func(h string) bool {
		_ = os.Mkdir(filepath.Join(dir, h+suffix), 0o700)
		_ = os.WriteFile(filepath.Join(dir, h+suffix, "in-the-way"), nil, 0o600)
		inner, _ := sender(c, data, sum)
		return inner(h)
	}
	if _, err := c.Ensure(hashOf("f"), blocked); err == nil {
		t.Error("a bundle that cannot be put in place")
	}
	file := filepath.Join(t.TempDir(), "f")
	_ = os.WriteFile(file, nil, 0o600)
	ask, _ := sender(c, data, sum)
	if _, err := c.Checkout(hashOf("9"), ask, filepath.Join(file, "x")); err == nil {
		t.Error("a job folder under a file")
	}
	c.jobsDir = filepath.Join(file, "jobs")
	if _, err := c.JobFolder(1); err == nil {
		t.Error("a jobs folder under a file")
	}
	bundle := filepath.Join(t.TempDir(), "b.tar.gz")
	for _, entries := range [][]entry{{{name: "d/", kind: tar.TypeDir}}, {{name: "a", body: "1"}}, {{name: "sub/a", body: "1"}}} {
		data, _ := bundleOf(entries...)
		_ = os.WriteFile(bundle, data, 0o600)
		ro := t.TempDir()
		_ = os.Chmod(ro, 0o500)
		if err := unpack(bundle, ro); err == nil {
			t.Errorf("unpacked %v into a folder that refuses", entries)
		}
		_ = os.Chmod(ro, 0o700)
	}
	if err := unpack(filepath.Join(t.TempDir(), "none"), t.TempDir()); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a bundle gone: %v", err)
	}
}

// TestCheckoutAgain checks a bundle gone between its fetch and its unpacking: fetched again ; and
// what fails then.
func TestCheckoutAgain(t *testing.T) {
	c, _ := New(t.TempDir(), 1<<20, "o")
	data, sum := bundleOf(entry{name: "a", body: "1"})
	ask, _ := sender(c, data, sum)
	h := hashOf("0")
	if _, err := c.Ensure(h, ask); err != nil {
		t.Fatal(err)
	}
	was := unpackFile
	defer func() { unpackFile = was }()
	calls := 0
	unpackFile = func(file, into string) error {
		calls++
		if calls == 1 {
			return os.ErrNotExist
		}
		return was(file, into)
	}
	if _, err := c.Checkout(h, ask, t.TempDir()); err != nil || calls != 2 {
		t.Errorf("again: %v, %d calls", err, calls)
	}
	unpackFile = func(string, string) error { return errors.New("broken") }
	if _, err := c.Checkout(h, ask, t.TempDir()); err == nil || err.Error() != "broken" {
		t.Errorf("another error: %v", err)
	}
	calls = 0
	unpackFile = func(file, into string) error {
		calls++
		if calls == 1 {
			return os.ErrNotExist
		}
		return errors.New("still broken")
	}
	if _, err := c.Checkout(h, ask, t.TempDir()); err == nil || err.Error() != "still broken" {
		t.Errorf("broken again: %v", err)
	}
	calls = 0
	unpackFile = func(file, into string) error {
		calls++
		_ = os.Remove(file)
		return os.ErrNotExist
	}
	if _, err := c.Checkout(h, func(string) bool { return false }, t.TempDir()); err == nil || !strings.Contains(err.Error(), "not connected") {
		t.Errorf("not fetched again: %v", err)
	}
}
