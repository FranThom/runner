package ansible

import (
	"reflect"
	"testing"
)

// TestResumeArgs checks the arguments of a playbook started again: at its first unfinished task,
// its failed hosts left out of its limit (one that is a pattern kept out of it), a limit from a
// file kept ; a first run and a resume from its start unchanged.
func TestResumeArgs(t *testing.T) {
	base := []string{"-e", "@x.json", "site.yml"}
	if got := ResumeArgs(base, nil); !reflect.DeepEqual(got, base) {
		t.Errorf("first run %v", got)
	}
	if got := ResumeArgs(base, &Resume{}); !reflect.DeepEqual(got, base) {
		t.Errorf("from its start %v", got)
	}
	for _, c := range []struct {
		args []string
		r    Resume
		want []string
	}{
		{base, Resume{StartAt: "t2", Failed: []string{"web1", "web*", "db1"}}, []string{"-e", "@x.json", "--limit", "all,!web1,!db1", "--start-at-task", "t2", "site.yml"}},
		{[]string{"--limit", "prod", "site.yml"}, Resume{Failed: []string{"web1"}}, []string{"--limit", "prod,!web1", "site.yml"}},
		{[]string{"--limit", "@limit.txt", "site.yml"}, Resume{StartAt: "t3", Failed: []string{"web1"}}, []string{"--limit", "@limit.txt", "--start-at-task", "t3", "site.yml"}},
	} {
		if got := ResumeArgs(c.args, &c.r); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%v %+v: %v", c.args, c.r, got)
		}
	}
	if base[2] != "site.yml" || len(base) != 3 {
		t.Errorf("the arguments given changed: %v", base)
	}
}

// TestCheckpointEnv checks a playbook's fact cache and checkpoint files: its cache folder first,
// the paths named before kept once, else ansible's own ; the resume file only when it resumes.
func TestCheckpointEnv(t *testing.T) {
	env := map[string]string{"ANSIBLE_CACHE_PLUGINS": "/mine::/cache"}
	CheckpointEnv(env, "/cache", "/ck.jsonl", "")
	if env["ANSIBLE_CACHE_PLUGINS"] != "/cache:/mine" || env["ANSIBLE_CACHE_PLUGIN"] != "af_facts" || env["AF_CHECKPOINT_FILE"] != "/ck.jsonl" || env["AF_RESUME_FILE"] != "" {
		t.Errorf("env %v", env)
	}
	env = map[string]string{}
	CheckpointEnv(env, "/cache", "/ck.jsonl", "/resume.json")
	if env["ANSIBLE_CACHE_PLUGINS"] != "/cache:~/.ansible/plugins/cache:/usr/share/ansible/plugins/cache" || env["AF_RESUME_FILE"] != "/resume.json" {
		t.Errorf("env %v", env)
	}
}

// TestEventsAndPauses checks a batch's pause and resume said in their place, the events around
// them sent in order, none sent when nothing is left.
func TestEventsAndPauses(t *testing.T) {
	io := &fakeIO{}
	EventsAndPauses(io, []map[string]any{
		{"type": "task"}, {"type": "paused", "data": map[string]any{"after": "a", "next": "b"}}, {"type": "resumed"}, {"type": "ok"},
	})
	if len(io.events) != 2 || io.events[0][0]["type"] != "task" || io.events[1][0]["type"] != "ok" || len(io.paused) != 1 || io.paused[0] != "a>b" || io.resumed != 1 {
		t.Errorf("events %v paused %v resumed %d", io.events, io.paused, io.resumed)
	}
	io = &fakeIO{}
	EventsAndPauses(io, []map[string]any{{"type": "paused"}})
	if len(io.events) != 0 || io.paused[0] != ">" {
		t.Errorf("events %v paused %v", io.events, io.paused)
	}
}
