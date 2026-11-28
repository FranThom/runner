package mask

import (
	"reflect"
	"sort"
	"testing"
)

// TestCollect checks the secrets found in a job's credentials: under a key that names one,
// however deep, texts and numbers ; nothing elsewhere.
func TestCollect(t *testing.T) {
	creds := map[string]any{
		"user":        "admin",
		"password":    "s3cret-pass",
		"db":          map[string]any{"api_key": []any{"key-1", 4321.0}, "host": "db1", "port": 3306.0},
		"Private_Key": map[string]any{"pem": "-----BEGIN X-----"},
		"flag":        true,
	}
	got := Collect(creds)
	sort.Strings(got)
	want := []string{"-----BEGIN X-----", "4321", "key-1", "s3cret-pass"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("collected %v, want %v", got, want)
	}
	if Collect("plain") != nil || Collect(nil) != nil {
		t.Error("a text alone is no secret")
	}
}

// TestJSONSpelling checks a secret's spelling inside a JSON string, as JavaScript writes it.
func TestJSONSpelling(t *testing.T) {
	for in, want := range map[string]string{
		`a"b\c`:     `a\"b\\c`,
		"tab\there": `tab\there`,
		"<&>":       "<&>",
		"x\u2028y":  "x\u2028y",
		"plain":     "plain",
	} {
		if got := jsonSpelling(in); got != want {
			t.Errorf("%q: %q, want %q", in, got, want)
		}
	}
}

// TestLines checks the pieces of a secret of several lines: a private key's lines, else the
// tokens that look secret ; none for one line.
func TestLines(t *testing.T) {
	if Lines("one line") != nil {
		t.Error("one line")
	}
	key := "-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC1rZXktdjEAAAAA\nshort\n-----END OPENSSH PRIVATE KEY-----"
	if got := Lines(key); !reflect.DeepEqual(got, []string{"b3BlbnNzaC1rZXktdjEAAAAA"}) {
		t.Errorf("a key's lines %v", got)
	}
	cert := "token: abcdefghij0123456789xyz\\nabcdefghij0123456789xyz\r\nno digits here at all\nsh0rt"
	if got := Lines(cert); !reflect.DeepEqual(got, []string{"abcdefghij0123456789xyz"}) {
		t.Errorf("tokens %v", got)
	}
}

// TestJob checks a job's masking: the longest secret first, its JSON spelling and its lines too,
// a short one left out ; deep values masked whatever their shape.
func TestJob(t *testing.T) {
	var j Job
	j.Add("abc", "pass", `pa"ss-word`)
	j.Add("pass-phrase-long", "multi\nline-token-abcdefghij0123")
	if got := j.Text("abc pass pass-phrase-long pa\\\"ss-word line-token-abcdefghij0123"); got != "abc ******** ******** ******** ********" {
		t.Errorf("masked %q", got)
	}
	if got := j.Text("nothing here"); got != "nothing here" {
		t.Errorf("unchanged %q", got)
	}
	deep := j.Deep(map[string]any{"a": []any{"pass", 1.0, map[string]any{"b": "x pass"}}, "n": nil})
	want := map[string]any{"a": []any{Mask, 1.0, map[string]any{"b": "x " + Mask}}, "n": nil}
	if !reflect.DeepEqual(deep, want) {
		t.Errorf("deep %v", deep)
	}
	var empty Job
	if empty.Text("pass") != "pass" {
		t.Error("no secrets, nothing masked")
	}
	var same Job
	same.Add("bbbb", "aaaa")
	if !reflect.DeepEqual(same.secrets, []string{"aaaa", "bbbb"}) {
		t.Errorf("as long, in order: %v", same.secrets)
	}
}
