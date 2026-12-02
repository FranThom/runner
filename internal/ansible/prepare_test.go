package ansible

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// TestValues checks the JSON readers: truthy, text and number, as JavaScript reads them.
func TestValues(t *testing.T) {
	for v, want := range map[any]bool{nil: false, false: false, true: true, 0.0: false, 2.0: true, "": false, "x": true} {
		if truthy(v) != want {
			t.Errorf("truthy %v", v)
		}
	}
	if !truthy([]any{}) || !truthy(map[string]any{}) {
		t.Error("an array or an object is truthy")
	}
	if text(nil) != "" || text(true) != "true" || text(2.5) != "2.5" || text([]any{"a", 1.0}) != "a,1" || text(map[string]any{"a": 1.0}) != `{"a":1}` {
		t.Error("text")
	}
	if number(true) != 1 || number(false) != 0 || number(3.0) != 3 || number(" 2 ") != 2 || number("x") != 0 || number(nil) != 0 {
		t.Error("number")
	}
}

// TestMarkUnsafe checks every text ansible would read as a template is marked, however deep.
func TestMarkUnsafe(t *testing.T) {
	in := map[string]any{"a": "{{ x }}", "b": []any{"{% y %}", "plain", 1.0}, "c": map[string]any{"d": "{# z #}"}}
	want := map[string]any{"a": map[string]any{"__ansible_unsafe": "{{ x }}"}, "b": []any{map[string]any{"__ansible_unsafe": "{% y %}"}, "plain", 1.0}, "c": map[string]any{"d": map[string]any{"__ansible_unsafe": "{# z #}"}}}
	if got := MarkUnsafe(in); !reflect.DeepEqual(got, want) {
		t.Errorf("marked %v", got)
	}
}

// TestRepoFolder checks a repository's name and folder.
func TestRepoFolder(t *testing.T) {
	if !ValidRepoName("my-repo.1") || ValidRepoName("../x") || ValidRepoName(".hidden") || ValidRepoName("a..b") {
		t.Error("names")
	}
	if f, err := RepoFolder("/repos", "r"); err != nil || f != "/repos/r" {
		t.Errorf("folder %s %v", f, err)
	}
	if _, err := RepoFolder("/repos", "../etc"); err == nil {
		t.Error("a name out of the folder")
	}
}

// TestNormalizeRepoPath checks the folder a repository reads as its root, as the controller
// checks it: relative, each folder a plain name, its trailing slashes dropped.
func TestNormalizeRepoPath(t *testing.T) {
	for in, want := range map[string]string{"": "", "  ": "", "/": "", "dev": "dev", " envs/prod/ ": "envs/prod", "a.b/c_d-1": "a.b/c_d-1"} {
		if got, err := NormalizeRepoPath(in); err != nil || got != want {
			t.Errorf("%q: %q %v", in, got, err)
		}
	}
	for in, why := range map[string]string{
		"/etc":                   "no leading /",
		strings.Repeat("a", 251): "longer than 250",
		"a//b":                   "an empty folder",
		"a/../b":                 "no . nor ..",
		"./a":                    "no . nor ..",
		"a/.git":                 "letters, digits",
		"a b":                    "letters, digits",
		"a/b..c":                 "letters, digits",
	} {
		if _, err := NormalizeRepoPath(in); err == nil || !strings.Contains(err.Error(), why) {
			t.Errorf("%q: %v", in, err)
		}
	}
}

// TestContentFolder checks a repository's root: its checkout, or its folder in it ; a bad name, a
// bad folder or one the checkout does not have refused.
func TestContentFolder(t *testing.T) {
	repos := t.TempDir()
	_ = os.MkdirAll(filepath.Join(repos, "r", "envs", "prod"), 0o700)
	_ = os.WriteFile(filepath.Join(repos, "r", "file"), nil, 0o600)
	if f, err := ContentFolder(repos, "r", ""); err != nil || f != filepath.Join(repos, "r") {
		t.Errorf("the checkout %s %v", f, err)
	}
	if f, err := ContentFolder(repos, "r", "envs/prod/"); err != nil || f != filepath.Join(repos, "r", "envs", "prod") {
		t.Errorf("its folder %s %v", f, err)
	}
	for _, c := range []struct{ name, sub, why string }{
		{"../r", "", "Invalid repository name"},
		{"r", "../x", "no . nor .."},
		{"r", "dev", "reads its folder 'dev', which is not in its checkout"},
		{"r", "file", "reads its folder 'file', which is not in its checkout"},
	} {
		if _, err := ContentFolder(repos, c.name, c.sub); err == nil || !strings.Contains(err.Error(), c.why) {
			t.Errorf("%s %s: %v", c.name, c.sub, err)
		}
	}
}

// TestPlaybookFile checks the playbook's file: as named, else with .yml or .yaml when only that
// one is there.
func TestPlaybookFile(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "site.yaml"), nil, 0o600)
	_ = os.WriteFile(filepath.Join(dir, "plain"), nil, 0o600)
	for in, want := range map[string]string{"site": "site.yaml", "site.yml": "site.yml", "plain": "plain", "none": "none", "": ""} {
		if got := PlaybookFile(dir, in); got != want {
			t.Errorf("%q: %q", in, got)
		}
	}
	_ = os.WriteFile(filepath.Join(dir, "both.yml"), nil, 0o600)
	if PlaybookFile(dir, "both") != "both.yml" || PlaybookFile("", "x") != "x" {
		t.Error(".yml first ; no folder, as named")
	}
}

// TestResolveInventory checks an inventory's name: a repository's or a local folder, any other
// value as it is, both an error.
func TestResolveInventory(t *testing.T) {
	local, repos := t.TempDir(), t.TempDir()
	_ = os.Mkdir(filepath.Join(local, "prod"), 0o700)
	_ = os.Mkdir(filepath.Join(repos, "inv"), 0o700)
	_ = os.Mkdir(filepath.Join(local, "both"), 0o700)
	_ = os.Mkdir(filepath.Join(repos, "both"), 0o700)
	roots := []Root{{Dir: local}, {Repository: "inv", Dir: filepath.Join(repos, "inv")}, {Repository: "both", Dir: filepath.Join(repos, "both")}, {Repository: "gone", Dir: filepath.Join(repos, "gone")}}
	for in, want := range map[any]any{" prod ": filepath.Join(local, "prod"), "inv": filepath.Join(repos, "inv"), "hosts.ini/x": "hosts.ini/x", "..": "..", "unknown": "unknown", 3.0: 3.0} {
		if got, err := ResolveInventory(in, roots); err != nil || got != want {
			t.Errorf("%v: %v %v", in, got, err)
		}
	}
	if _, err := ResolveInventory("both", roots); err == nil || !strings.Contains(err.Error(), "both a repository and a folder") {
		t.Errorf("both: %v", err)
	}
}

// TestRerun checks a re-run's limit: the literal hosts, the patterns it stays within, its file.
func TestRerun(t *testing.T) {
	if RerunOf(map[string]any{}) != nil {
		t.Error("no re-run")
	}
	r := RerunOf(map[string]any{"__limitHosts__": []any{"web1", "db*", "~re", 3.0, "a b", "", strings.Repeat("h", 251)}, "__limitWithin__": []any{"&prod", "!old", "bad", 1.0}})
	if !reflect.DeepEqual(r.Hosts, []string{"web1"}) || !reflect.DeepEqual(r.Within, []string{"&prod", "!old"}) {
		t.Errorf("rerun %+v", r)
	}
	if LimitFile(r) != "web1\n&prod\n!old\n" || LimitFile(&Rerun{}) != "" || LimitFile(&Rerun{Within: []string{"\n"}}) != "" {
		t.Errorf("limit file %q", LimitFile(r))
	}
}

// TestArgs checks ansible-playbook's arguments, in the controller's own Runner's order.
func TestArgs(t *testing.T) {
	ev := map[string]any{"__inventory__": []any{"a", 2.0, "b"}, "__tags__": []any{"t1", "t2"}, "__check__": true, "__diff__": 1.0, "__skipTags__": "s", "__verbosity__": 2.0, "__limit__": "web", "__playbook__": "site.yml"}
	got := strings.Join(Args(ev, Files{Extravars: "e.json", Hidden: "h.json", Vault: true}), " ")
	want := "-e @e.json -e @h.json --vault-password-file=/bin/cat -i a -i b -t t1,t2 --check --diff --skip-tags s -vv --limit web site.yml"
	if got != want {
		t.Errorf("args\n%s\n%s", got, want)
	}
	ev = map[string]any{"__inventory__": "one", "__verbose__": true, "__verbosity__": 9.0, "__limitHosts__": []any{"h"}, "__playbook__": "p"}
	if got := strings.Join(Args(ev, Files{Extravars: "e", Hidden: "h", Limit: "l.txt"}), " "); got != "-e @e -e @h -i one -vvv --limit @l.txt p" {
		t.Errorf("args %s", got)
	}
	if got := strings.Join(Args(map[string]any{"__verbosity__": 9.0}, Files{Extravars: "e", Hidden: "h"}), " "); got != "-e @e -e @h -vvvvv " {
		t.Errorf("args %q", got)
	}
	// a form without an inventory (inventory: "") : no -i at all
	if got := strings.Join(Args(map[string]any{"__inventory__": "", "__playbook__": "p"}, Files{Extravars: "e", Hidden: "h"}), " "); got != "-e @e -e @h p" {
		t.Errorf("no inventory %q", got)
	}
}

// TestPlaybookEnv checks the application's and the Runner's variables never reach a playbook.
func TestPlaybookEnv(t *testing.T) {
	env := PlaybookEnv([]string{"PATH=/bin", "RTE_TOKEN=x", "MYSQL_PWD=y", "DB_PASSWORD=z", "HOME=/h", "EMPTY="})
	if !reflect.DeepEqual(env, map[string]string{"PATH": "/bin", "HOME": "/h", "EMPTY": ""}) {
		t.Errorf("env %v", env)
	}
}

// TestPlaybookEnviron checks the Runner's own environment, filtered for ssh-agent and ssh-add.
func TestPlaybookEnviron(t *testing.T) {
	t.Setenv("RTE_TOKEN", "x")
	t.Setenv("SOME_VAR", "y")
	env := playbookEnviron()
	if _, ok := env["RTE_TOKEN"]; ok || env["SOME_VAR"] != "y" {
		t.Errorf("env %v", env)
	}
}

// TestCallbackEnv checks the plugins' folder first in the callback plugins path: before the ones
// the environment names, or ansible.cfg's, or ansible's own ; the files and the mask's keys.
func TestCallbackEnv(t *testing.T) {
	dir, home := t.TempDir(), t.TempDir()
	env := map[string]string{"ANSIBLE_CALLBACK_PLUGINS": "/a:/plugins::/b", "HOME": home}
	CallbackEnv(env, "/plugins", dir, "/art", "/ev", "pin")
	if env["ANSIBLE_CALLBACK_PLUGINS"] != "/plugins:/a:/b" || env["AF_ARTIFACTS_FILE"] != "/art" || env["AF_EVENTS_FILE"] != "/ev" || env["AF_EVENTS_MASK_REGEX"] != "pin" {
		t.Errorf("env %v", env)
	}
	env = map[string]string{"HOME": home}
	CallbackEnv(env, "/plugins", dir, "/art", "/ev", "")
	if env["ANSIBLE_CALLBACK_PLUGINS"] != "/plugins:~/.ansible/plugins/callback:/usr/share/ansible/plugins/callback" || env["AF_EVENTS_MASK_REGEX"] != "" {
		t.Errorf("ansible's own: %v", env)
	}
	_ = os.WriteFile(filepath.Join(dir, "ansible.cfg"), []byte("callback_plugins = /outside\n[ssh_connection]\ncallback_plugins=/no\n[defaults]\nforks=5\ncallback_plugins = ./cb::~/cb:/abs\n"), 0o600)
	env = map[string]string{"HOME": home}
	CallbackEnv(env, "/plugins", dir, "", "", "")
	if env["ANSIBLE_CALLBACK_PLUGINS"] != "/plugins:"+filepath.Join(dir, "cb")+":~/cb:/abs" {
		t.Errorf("ansible.cfg: %v", env["ANSIBLE_CALLBACK_PLUGINS"])
	}
	cfg := filepath.Join(t.TempDir(), "my.cfg")
	_ = os.WriteFile(cfg, []byte("[defaults]\nforks=5\n"), 0o600)
	env = map[string]string{"ANSIBLE_CONFIG": cfg, "HOME": home}
	CallbackEnv(env, "/plugins", dir, "", "", "")
	if !strings.HasPrefix(env["ANSIBLE_CALLBACK_PLUGINS"], "/plugins:~/.ansible") {
		t.Errorf("the first file read names none: %v", env["ANSIBLE_CALLBACK_PLUGINS"])
	}
	t.Setenv("HOME", home)
	env = map[string]string{}
	CallbackEnv(env, "/plugins", t.TempDir(), "", "", "")
	if !strings.HasPrefix(env["ANSIBLE_CALLBACK_PLUGINS"], "/plugins:") {
		t.Errorf("no HOME in the playbook's environment: %v", env["ANSIBLE_CALLBACK_PLUGINS"])
	}
}

// TestTakeArtifacts checks set_stats data read and removed ; none, or not an object, empty.
func TestTakeArtifacts(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "a.json")
	_ = os.WriteFile(file, []byte(`{"x":1}`), 0o600)
	if got := TakeArtifacts(file); got["x"] != 1.0 {
		t.Errorf("artifacts %v", got)
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Error("removed")
	}
	_ = os.WriteFile(file, []byte(`[1]`), 0o600)
	if len(TakeArtifacts(file)) != 0 || len(TakeArtifacts(file)) != 0 {
		t.Error("an array, then nothing: empty")
	}
}

// TestTakeStatusFile checks a job's status file: .yml first, .yaml removed too, a broken one said,
// an unreadable one said, none at all nothing.
func TestTakeStatusFile(t *testing.T) {
	dir := t.TempDir()
	logs := filepath.Join(dir, ".joblogs")
	_ = os.Mkdir(logs, 0o700)
	if _, _, found := TakeStatusFile(dir, 1); found {
		t.Error("none")
	}
	_ = os.WriteFile(filepath.Join(logs, "job_status_1.yml"), []byte("status: attention\nmessage: disk\n"), 0o600)
	_ = os.WriteFile(filepath.Join(logs, "job_status_1.yaml"), []byte("status: ok\n"), 0o600)
	v, problem, found := TakeStatusFile(dir, 1)
	if !found || problem != "" || v.(map[string]any)["message"] != "disk" {
		t.Errorf("status %v %q", v, problem)
	}
	if _, err := os.Stat(filepath.Join(logs, "job_status_1.yaml")); !os.IsNotExist(err) {
		t.Error("both removed")
	}
	_ = os.WriteFile(filepath.Join(logs, "job_status_2.yml"), []byte("a: [unclosed\n"), 0o600)
	if _, problem, found := TakeStatusFile(dir, 2); !found || !strings.HasPrefix(problem, "job_status_2.yml: ") {
		t.Errorf("broken: %q", problem)
	}
	_ = os.Mkdir(filepath.Join(logs, "job_status_3.yml"), 0o700)
	if _, problem, found := TakeStatusFile(dir, 3); !found || !strings.HasPrefix(problem, "job_status_3.yml: ") {
		t.Errorf("unreadable: %q", problem)
	}
}
