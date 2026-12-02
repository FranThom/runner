package jobstream

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// TestJobRoundTrip checks a job written and read again: its header, and its folders under their
// names, a folder that is not there left out.
func TestJobRoundTrip(t *testing.T) {
	src := t.TempDir()
	_ = os.MkdirAll(filepath.Join(src, "roles", "r"), 0o755)
	_ = os.WriteFile(filepath.Join(src, "site.yml"), []byte("- hosts: all"), 0o644)
	_ = os.WriteFile(filepath.Join(src, "roles", "r", "main.yml"), []byte("x"), 0o600)
	_ = os.Symlink(filepath.Join(src, "site.yml"), filepath.Join(src, "linked.yml"))
	_ = os.Symlink("/dev/null", filepath.Join(src, "device"))
	inv := t.TempDir()
	_ = os.WriteFile(filepath.Join(inv, "hosts"), []byte("web1"), 0o644)
	h := Header{ID: 7, Extravars: map[string]any{"a": 1.0}, LastOrder: 3, Secrets: json.RawMessage(`{"credentials":{}}`), Playbook: "playbook",
		Inventories: []Inventory{{Repository: "inv", Folder: "inventory-0"}}}
	var buf bytes.Buffer
	if err := WriteJob(&buf, h, map[string]string{"playbook": src, "inventory-0": inv, "gone": filepath.Join(src, "none")}); err != nil {
		t.Fatal(err)
	}
	into := t.TempDir()
	got, err := ReadJob(&buf, into)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != 7 || got.LastOrder != 3 || got.Playbook != "playbook" || got.Inventories[0].Repository != "inv" || string(got.Secrets) != `{"credentials":{}}` {
		t.Errorf("header %+v", got)
	}
	for file, want := range map[string]string{"playbook/site.yml": "- hosts: all", "playbook/roles/r/main.yml": "x", "playbook/linked.yml": "- hosts: all", "inventory-0/hosts": "web1"} {
		if data, err := os.ReadFile(filepath.Join(into, file)); err != nil || string(data) != want {
			t.Errorf("%s: %q %v", file, data, err)
		}
	}
	if _, err := os.Stat(filepath.Join(into, "playbook", "device")); err == nil {
		t.Error("a device is left out")
	}
}

// TestReadJobRefused checks what is refused in a stream: no header, a header that is not one, a
// header too long, a tar that breaks, an entry outside its folder or a link.
func TestReadJobRefused(t *testing.T) {
	tarOf := func(hdr *tar.Header, body string) string {
		var b bytes.Buffer
		tw := tar.NewWriter(&b)
		_ = tw.WriteHeader(hdr)
		_, _ = tw.Write([]byte(body))
		_ = tw.Close()
		return b.String()
	}
	for in, want := range map[string]string{
		"":                        "header cannot be read",
		"not json\n":              "header cannot be read",
		"{}\nnot a tar at all xx": "files cannot be read",
		"{}\n" + tarOf(&tar.Header{Name: "../x", Typeflag: tar.TypeReg}, ""):                    "outside their folder",
		"{}\n" + tarOf(&tar.Header{Name: "l", Typeflag: tar.TypeSymlink, Linkname: "/etc"}, ""): "not a file nor a folder",
	} {
		if _, err := ReadJob(strings.NewReader(in), t.TempDir()); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%.30q: %v", in, err)
		}
	}
	long := `{"extravars":{"a":"` + strings.Repeat("x", 70*1024*1024) + `"}}` + "\n"
	if _, err := ReadJob(strings.NewReader(long), t.TempDir()); err == nil || !strings.Contains(err.Error(), "too long") {
		t.Errorf("too long: %v", err)
	}
	file := filepath.Join(t.TempDir(), "f")
	_ = os.WriteFile(file, nil, 0o600)
	for _, hdr := range []*tar.Header{{Name: "d/", Typeflag: tar.TypeDir, Mode: 0o755}, {Name: "a/b", Typeflag: tar.TypeReg, Mode: 0o644}} {
		if _, err := ReadJob(strings.NewReader("{}\n"+tarOf(hdr, "")), file); err == nil {
			t.Errorf("%s under a file", hdr.Name)
		}
	}
	ro := t.TempDir()
	_ = os.Chmod(ro, 0o500)
	defer os.Chmod(ro, 0o700)
	if err := writeFile(filepath.Join(ro, "x"), strings.NewReader(""), 0o600); err == nil {
		t.Error("a file in a folder that refuses")
	}
}

// failWriter fails after a number of bytes.
type failWriter struct{ left int }

func (f *failWriter) Write(p []byte) (int, error) {
	if len(p) > f.left {
		return 0, errors.New("full")
	}
	f.left -= len(p)
	return len(p), nil
}

// TestWriteJobFails checks a job that cannot be written: its header, its files ; and a folder
// that cannot be read.
func TestWriteJobFails(t *testing.T) {
	src := t.TempDir()
	_ = os.WriteFile(filepath.Join(src, "a"), []byte(strings.Repeat("x", 4096)), 0o644)
	for _, left := range []int{0, 10, 600} {
		if err := WriteJob(&failWriter{left: left}, Header{}, map[string]string{"p": src}); err == nil {
			t.Errorf("a stream full after %d bytes", left)
		}
	}
	if err := WriteJob(&bytes.Buffer{}, Header{Extravars: map[string]any{"c": make(chan int)}}, nil); err == nil {
		t.Error("a header that is not JSON")
	}
	locked := t.TempDir()
	_ = os.MkdirAll(filepath.Join(locked, "sub"), 0o755)
	_ = os.WriteFile(filepath.Join(locked, "sub", "x"), nil, 0o644)
	_ = os.Chmod(filepath.Join(locked, "sub"), 0o000)
	defer os.Chmod(filepath.Join(locked, "sub"), 0o755)
	if err := WriteJob(&bytes.Buffer{}, Header{}, map[string]string{"p": locked}); err == nil {
		t.Error("a folder that cannot be read")
	}
	secret := filepath.Join(t.TempDir(), "secret")
	_ = os.WriteFile(secret, nil, 0o000)
	if err := WriteJob(&bytes.Buffer{}, Header{}, map[string]string{"p": filepath.Dir(secret)}); err == nil {
		t.Error("a file that cannot be read")
	}
	parent := t.TempDir()
	_ = os.Chmod(parent, 0o000)
	defer os.Chmod(parent, 0o700)
	if err := WriteJob(&bytes.Buffer{}, Header{}, map[string]string{"p": filepath.Join(parent, "x")}); err == nil {
		t.Error("a folder that cannot be looked at")
	}
	broken := t.TempDir()
	_ = os.Symlink(filepath.Join(broken, "none"), filepath.Join(broken, "dangling"))
	if err := WriteJob(&bytes.Buffer{}, Header{}, map[string]string{"p": broken}); err == nil {
		t.Error("a link to nothing")
	}
}

// TestLines checks the items written as numbered lines, and read again skipping what was read.
func TestLines(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); w.Write(map[string]any{"kind": "output"}) }()
	}
	wg.Wait()
	w.Write(map[string]any{"kind": "end"})
	stream := "noise from the image\n" + buf.String() + `{"seq":9}` + "\n"
	rd := &Reader{}
	var kinds []string
	if err := rd.Read(strings.NewReader(stream), func(i map[string]any) { kinds = append(kinds, i["kind"].(string)) }); err != nil {
		t.Fatal(err)
	}
	if strings.Join(kinds, ",") != "output,output,output,end" || rd.Last != 4 {
		t.Errorf("kinds %v last %d", kinds, rd.Last)
	}
	kinds = nil
	_ = rd.Read(strings.NewReader(stream), func(i map[string]any) { kinds = append(kinds, i["kind"].(string)) })
	if len(kinds) != 0 {
		t.Errorf("read again: %v", kinds)
	}
	if err := rd.Read(strings.NewReader(strings.Repeat("x", 70*1024*1024)), func(map[string]any) {}); err == nil {
		t.Error("a line too long breaks the stream")
	}
}

// TestControlsAfterTheJob checks the controls that come on the stdin after the job: read once the
// job's tar ended, without waiting for the stdin's end, a line that is not one skipped ; the key
// and the resume of the header kept.
func TestControlsAfterTheJob(t *testing.T) {
	pr, pw := io.Pipe()
	go func() {
		_ = WriteJob(pw, Header{ID: 8, Key: []byte{1, 2}, Resume: json.RawMessage(`{"startAt":"t2"}`)}, map[string]string{})
		_, _ = pw.Write(ControlLine(true, "admin"))
		_, _ = pw.Write([]byte("not json\n{\"t\":\"other\"}\n"))
		_, _ = pw.Write(ControlLine(false, "bob"))
		pw.Close()
	}()
	br := NewReader(pr)
	h, err := ReadJobFrom(br, t.TempDir())
	if err != nil || h.ID != 8 || len(h.Key) != 2 || string(h.Resume) != `{"startAt":"t2"}` {
		t.Fatalf("header %+v, %v", h, err)
	}
	var got []Control
	ReadControls(br, func(c Control) { got = append(got, c) })
	if len(got) != 2 || !got[0].Paused || got[0].By != "admin" || got[1].Paused || got[1].By != "bob" {
		t.Errorf("controls %+v", got)
	}
}
