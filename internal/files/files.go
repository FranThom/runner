// Package files keeps the files the controller sends for its jobs, as the controller's own Runner
// does (server/src/rte/socket/files.js in the application): each bundle (a .tar.gz of a job's
// playbooks or of an inventory) fetched by its hash over the socket, checked, kept in a cache up to
// its size, and unpacked into a private folder of the job.
//
//	<cache>/<hash>.tar.gz            a bundle, the most recently used kept
//	<cache>/<hash>.<random>.part     a bundle arriving
//	<cache>/jobs/<owner>/<job>-xxx   a job's files, while it runs
//	<cache>/jobs/<owner>/.alive      this Runner's heartbeat: the folders of a Runner gone 10
//	                                 minutes are removed by the others that share the cache
package files

import (
	"archive/tar"
	"compress/gzip"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ansibleforms/runner/internal/logger"
)

// What the tests shorten: how long a bundle may take to arrive, how long a Runner may be silent
// before its folders are taken for gone.
var (
	FetchTimeout = 10 * time.Minute
	OwnerGone    = 10 * time.Minute
	// unpackFile unpacks a bundle ; the tests replace it.
	unpackFile = unpack
)

// the names of the cache
const (
	suffix = ".tar.gz"
	jobs   = "jobs"
	alive  = ".alive"
)

// bundleHash is a bundle's hash, as the controller names it.
var bundleHash = regexp.MustCompile(`^[a-f0-9]{64}$`)

// transfer is a bundle arriving.
type transfer struct {
	file   string
	out    *os.File
	hasher hash.Hash
	timer  *time.Timer
	done   chan struct{}
	err    error
}

// Cache is the files of the jobs, on this Runner's disk. Its methods may be called from any
// goroutine.
type Cache struct {
	mu       sync.Mutex
	dir      string
	jobsDir  string
	maxBytes int64
	pending  map[string]*transfer
}

// New opens the cache: its folder made, what an earlier start left removed (this Runner's job
// folders, bundles half unpacked or half arrived), and its heartbeat written.
//
// Args:
//
//	dir: the cache's folder (RTE_CACHE_PATH).
//	maxBytes: the most its bundles take (RTE_CACHE_MB), 0 to keep none once unpacked.
//	owner: this Runner, its job folders' parent (its node id).
//
// Returns:
//
//	The cache.
//
// Errors:
//
//	When its folder cannot be made.
func New(dir string, maxBytes int64, owner string) (*Cache, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	name := regexp.MustCompile(`[^A-Za-z0-9._-]`).ReplaceAllString(owner, "_")
	if name == "" {
		name = "rte"
	}
	c := &Cache{dir: dir, jobsDir: filepath.Join(dir, jobs, name), maxBytes: max(0, maxBytes), pending: map[string]*transfer{}}
	c.prune()
	c.Heartbeat(time.Now())
	return c, nil
}

// prune removes what an earlier start left: this Runner's job folders, bundles half unpacked, and
// parts that stopped arriving.
func (c *Cache) prune() {
	_ = os.RemoveAll(c.jobsDir)
	entries, _ := os.ReadDir(c.dir)
	stale := time.Now().Add(-FetchTimeout)
	for _, e := range entries {
		target := filepath.Join(c.dir, e.Name())
		switch {
		case strings.HasSuffix(e.Name(), ".unpack") || bundleHash.MatchString(e.Name()):
			_ = os.RemoveAll(target)
		case strings.HasSuffix(e.Name(), ".part"):
			if info, err := e.Info(); err == nil && info.ModTime().Before(stale) {
				_ = os.Remove(target)
			}
		}
	}
}

// Heartbeat says this Runner is here, and removes the job folders of the Runners gone 10 minutes
// (a shared cache).
//
// Args:
//
//	now: the time.
func (c *Cache) Heartbeat(now time.Time) {
	if err := os.MkdirAll(c.jobsDir, 0o700); err == nil {
		err = os.WriteFile(filepath.Join(c.jobsDir, alive), []byte(now.UTC().Format(time.RFC3339Nano)), 0o600)
	}
	parent := filepath.Join(c.dir, jobs)
	entries, _ := os.ReadDir(parent)
	for _, e := range entries {
		folder := filepath.Join(parent, e.Name())
		if folder == c.jobsDir {
			continue
		}
		// its heartbeat, else the folder's own time (a Runner that never wrote one)
		var seen time.Time
		if info, err := os.Stat(filepath.Join(folder, alive)); err == nil {
			seen = info.ModTime()
		} else if info, err := e.Info(); err == nil {
			seen = info.ModTime()
		}
		if now.Sub(seen) > OwnerGone {
			logger.Notice("Runner: removing the jobs folder of a runner that is gone: %s", folder)
			_ = os.RemoveAll(folder)
		}
	}
}

// path is a bundle's file.
//
// Args:
//
//	h: its hash.
//
// Returns:
//
//	The file.
//
// Errors:
//
//	When the hash is not a bundle's.
func (c *Cache) path(h string) (string, error) {
	if !bundleHash.MatchString(h) {
		return "", fmt.Errorf("not a bundle hash: %s", h)
	}
	return filepath.Join(c.dir, h+suffix), nil
}

// Ensure has a bundle: the one cached (its time touched, the most recently used kept), else
// fetched from the controller ; a bundle asked for twice arrives once.
//
// Args:
//
//	h: its hash.
//	ask: sends the controller the fetch ; false when it is not connected.
//
// Returns:
//
//	The bundle's file.
//
// Errors:
//
//	When the hash is not one, the Runner is not connected, or the bundle does not arrive whole.
func (c *Cache) Ensure(h string, ask func(string) bool) (string, error) {
	file, err := c.path(h)
	if err != nil {
		return "", err
	}
	c.mu.Lock()
	if _, err := os.Stat(file); err == nil {
		c.mu.Unlock()
		now := time.Now()
		_ = os.Chtimes(file, now, now)
		return file, nil
	}
	t := c.pending[h]
	if t == nil {
		t, err = c.start(h)
		if err != nil {
			c.mu.Unlock()
			return "", err
		}
		c.mu.Unlock()
		if !ask(h) {
			c.fail(h, errors.New("not connected to the controller: the job's files cannot be fetched"))
		}
	} else {
		c.mu.Unlock()
	}
	<-t.done
	if t.err != nil {
		return "", t.err
	}
	return file, nil
}

// start opens a bundle's transfer. The caller holds the lock.
//
// Args:
//
//	h: its hash.
//
// Returns:
//
//	The transfer.
//
// Errors:
//
//	When its part cannot be written.
func (c *Cache) start(h string) (*transfer, error) {
	random := make([]byte, 6)
	_, _ = rand.Read(random)
	part := filepath.Join(c.dir, h+"."+hex.EncodeToString(random)+".part")
	out, err := os.OpenFile(part, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, fmt.Errorf("the job's files %s could not be written: %v", h[:12], err)
	}
	t := &transfer{file: part, out: out, hasher: sha256.New(), done: make(chan struct{})}
	t.timer = time.AfterFunc(FetchTimeout, func() {
		c.fail(h, fmt.Errorf("the files %s did not arrive within %d minutes", h[:12], int(FetchTimeout.Minutes())))
	})
	c.pending[h] = t
	return t, nil
}

// fail ends a bundle's transfer with an error: its part removed, those waiting for it told.
//
// Args:
//
//	h: its hash.
//	err: the error.
func (c *Cache) fail(h string, err error) {
	c.mu.Lock()
	t := c.pending[h]
	if t == nil {
		c.mu.Unlock()
		return
	}
	delete(c.pending, h)
	c.mu.Unlock()
	t.timer.Stop()
	_ = t.out.Close()
	_ = os.Remove(t.file)
	t.err = err
	close(t.done)
}

// FailAll ends every transfer with an error: the socket they come on is gone.
//
// Args:
//
//	err: the error.
func (c *Cache) FailAll(err error) {
	c.mu.Lock()
	hashes := make([]string, 0, len(c.pending))
	for h := range c.pending {
		hashes = append(hashes, h)
	}
	c.mu.Unlock()
	for _, h := range hashes {
		c.fail(h, err)
	}
}

// Deliver takes a part of a bundle the controller sends: its data written and hashed ; the last
// part checks the whole (its SHA-256, a tar.gz that reads) and puts it in the cache.
//
// Args:
//
//	msg: { hash, data (base64), last, sha256, error }.
func (c *Cache) Deliver(msg map[string]any) {
	h, _ := msg["hash"].(string)
	c.mu.Lock()
	t := c.pending[h]
	c.mu.Unlock()
	if t == nil {
		return
	}
	if e, _ := msg["error"].(string); e != "" {
		c.fail(h, fmt.Errorf("the controller could not send the job's files: %s", e))
		return
	}
	if data, _ := msg["data"].(string); data != "" {
		buf, err := base64.StdEncoding.DecodeString(data)
		if err == nil {
			_, err = t.out.Write(buf)
		}
		if err != nil {
			c.fail(h, fmt.Errorf("the job's files %s could not be written: %v", h[:12], err))
			return
		}
		t.hasher.Write(buf)
	}
	if last, _ := msg["last"].(bool); last {
		want, _ := msg["sha256"].(string)
		c.finish(h, t, want)
	}
}

// finish checks a bundle that arrived whole and puts it in the cache.
//
// Args:
//
//	h: its hash.
//	t: its transfer.
//	want: the SHA-256 the controller says, empty when it says none.
func (c *Cache) finish(h string, t *transfer, want string) {
	_ = t.out.Close()
	got := hex.EncodeToString(t.hasher.Sum(nil))
	if want != "" && got != want {
		c.fail(h, fmt.Errorf("the job's files arrived damaged (sha256 %s instead of %s)", got, want))
		return
	}
	if err := readable(t.file); err != nil {
		c.fail(h, err)
		return
	}
	file, _ := c.path(h)
	if err := os.Rename(t.file, file); err != nil {
		c.fail(h, err)
		return
	}
	c.mu.Lock()
	delete(c.pending, h)
	c.mu.Unlock()
	t.timer.Stop()
	logger.Notice("Runner: received the job files %s", h[:12])
	c.evict(h)
	close(t.done)
}

// ─── unpacking ────────────────────────────────────────────────────────────────

// readable checks a bundle reads to its end as a tar.gz, every entry a safe one.
//
// Args:
//
//	file: the bundle.
//
// Errors:
//
//	When it does not.
func readable(file string) error {
	return walk(file, func(*tar.Header, io.Reader) error { return nil })
}

// walk reads a bundle's entries, refusing any that would leave its folder or is a link.
//
// Args:
//
//	file: the bundle.
//	each: what takes each entry.
//
// Errors:
//
//	When it cannot be read, or holds an entry it refuses.
func walk(file string, each func(*tar.Header, io.Reader) error) error {
	f, err := os.Open(file)
	if err != nil {
		return err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return fmt.Errorf("the job's files are no tar.gz: %v", err)
	}
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("the job's files are no tar.gz: %v", err)
		}
		name := filepath.Clean(hdr.Name)
		if filepath.IsAbs(name) || name == ".." || strings.HasPrefix(name, "../") {
			return fmt.Errorf("the job's files hold %s, outside their folder", hdr.Name)
		}
		switch hdr.Typeflag {
		case tar.TypeReg, tar.TypeDir:
		default:
			return fmt.Errorf("the job's files hold %s, not a file nor a folder", hdr.Name)
		}
		if err := each(hdr, tr); err != nil {
			return err
		}
	}
}

// unpack unpacks a bundle into a folder.
//
// Args:
//
//	file: the bundle.
//	into: the folder.
//
// Errors:
//
//	When it cannot be read or written.
func unpack(file, into string) error {
	return walk(file, func(hdr *tar.Header, r io.Reader) error {
		target := filepath.Join(into, filepath.Clean(hdr.Name))
		mode := os.FileMode(hdr.Mode).Perm()
		if hdr.Typeflag == tar.TypeDir {
			return os.MkdirAll(target, mode|0o700)
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
			return err
		}
		out, err := os.OpenFile(target, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, mode|0o600)
		if err != nil {
			return err
		}
		_, err = io.Copy(out, r)
		if cerr := out.Close(); err == nil {
			err = cerr
		}
		return err
	})
}

// Checkout unpacks a bundle into a job's folder, fetched first when it is not cached ; with no
// cache size, the bundle goes once unpacked.
//
// Args:
//
//	h: its hash.
//	ask: sends the controller the fetch.
//	into: the folder.
//
// Returns:
//
//	The folder.
//
// Errors:
//
//	When it cannot be fetched or unpacked.
func (c *Cache) Checkout(h string, ask func(string) bool, into string) (string, error) {
	file, err := c.Ensure(h, ask)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(into, 0o700); err != nil {
		return "", err
	}
	if err := unpackFile(file, into); err != nil {
		// evicted between its fetch and its unpacking : fetched again
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		if file, err = c.Ensure(h, ask); err != nil {
			return "", err
		}
		if err := unpackFile(file, into); err != nil {
			return "", err
		}
	}
	c.mu.Lock()
	keepNone := c.maxBytes == 0 && c.pending[h] == nil
	c.mu.Unlock()
	if keepNone {
		_ = os.Remove(file)
	}
	return into, nil
}

// JobFolder makes a job's private folder, its files unpacked in it.
//
// Args:
//
//	jobID: the job.
//
// Returns:
//
//	The folder.
//
// Errors:
//
//	When it cannot be made.
func (c *Cache) JobFolder(jobID int64) (string, error) {
	if err := os.MkdirAll(c.jobsDir, 0o700); err != nil {
		return "", err
	}
	return os.MkdirTemp(c.jobsDir, fmt.Sprintf("%d-", jobID))
}

// Release removes a job's folder once it ran ; a folder that is not one of this Runner's jobs' is
// left.
//
// Args:
//
//	folder: the folder.
func (c *Cache) Release(folder string) {
	if folder == "" || filepath.Dir(folder) != c.jobsDir {
		return
	}
	_ = os.RemoveAll(folder)
}

// ─── its size ─────────────────────────────────────────────────────────────────

// bundle is a cached bundle.
type bundle struct {
	name string
	hash string
	size int64
	time time.Time
}

// bundles lists the cached bundles, the most recently used first.
//
// Returns:
//
//	The bundles.
func (c *Cache) bundles() []bundle {
	entries, _ := os.ReadDir(c.dir)
	var out []bundle
	for _, e := range entries {
		n := e.Name()
		if !strings.HasSuffix(n, suffix) || !bundleHash.MatchString(strings.TrimSuffix(n, suffix)) {
			continue
		}
		if info, err := e.Info(); err == nil {
			out = append(out, bundle{name: n, hash: strings.TrimSuffix(n, suffix), size: info.Size(), time: info.ModTime()})
		}
	}
	sort.Slice(out, func(a, b int) bool { return out[a].time.After(out[b].time) })
	return out
}

// evict removes the least recently used bundles beyond the cache's size, never the one kept.
//
// Args:
//
//	keep: the bundle kept, the one that just arrived ; empty for none.
func (c *Cache) evict(keep string) {
	c.mu.Lock()
	limit := c.maxBytes
	c.mu.Unlock()
	var total int64
	for _, b := range c.bundles() {
		if b.hash == keep {
			continue
		}
		total += b.size
		if total > limit {
			_ = os.Remove(filepath.Join(c.dir, b.name))
		}
	}
}

// SetMaxBytes changes the cache's size, its bundles evicted at once beyond it.
//
// Args:
//
//	maxBytes: the size, 0 to keep none once unpacked.
func (c *Cache) SetMaxBytes(maxBytes int64) {
	c.mu.Lock()
	c.maxBytes = max(0, maxBytes)
	c.mu.Unlock()
	c.evict("")
}

// UsedBytes is what its bundles take.
//
// Returns:
//
//	The bytes.
func (c *Cache) UsedBytes() int64 {
	var total int64
	for _, b := range c.bundles() {
		total += b.size
	}
	return total
}
