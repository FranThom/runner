// Package mask keeps a job's secrets out of what the Runner sends: its output, its events, its
// log. As the controller's own Runner's (server/src/lib/outputMask.js in the application): the
// same secrets found, the same spellings masked, the same "********".
package mask

import (
	"bytes"
	"encoding/json"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// Mask is what a secret is replaced with.
const Mask = "********"

// minSecret is the shortest secret masked: a shorter one would mask common words.
const minSecret = 4

// secretKey is a key whose values are secrets, wherever it is in a job's credentials.
var secretKey = regexp.MustCompile(`(?i)pass(word)?|secret|token|private_?key|client_?key|api_?key`)

// Collect finds the secrets in a job's credentials: every text and number under a key that names
// a secret, however deep.
//
// Args:
//
//	value: the credentials, as JSON decoded them.
//
// Returns:
//
//	The secrets.
func Collect(value any) []string { return collect(value, false) }

// collect finds the secrets under a value.
//
// Args:
//
//	value: the value.
//	underSecretKey: tells that a key above it names a secret.
//
// Returns:
//
//	The secrets.
func collect(value any, underSecretKey bool) []string {
	switch v := value.(type) {
	case string:
		if underSecretKey {
			return []string{v}
		}
	case float64:
		if underSecretKey {
			return []string{numberText(v)}
		}
	case []any:
		var out []string
		for _, e := range v {
			out = append(out, collect(e, underSecretKey)...)
		}
		return out
	case map[string]any:
		keys := make([]string, 0, len(v))
		for k := range v {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var out []string
		for _, k := range keys {
			out = append(out, collect(v[k], underSecretKey || secretKey.MatchString(k))...)
		}
		return out
	}
	return nil
}

// numberText says a number as JavaScript's String() does, for the numbers a credential holds.
//
// Args:
//
//	f: the number.
//
// Returns:
//
//	Its text.
func numberText(f float64) string { return strconv.FormatFloat(f, 'f', -1, 64) }

// jsonSpelling is a secret as it reads inside a JSON string, as JavaScript's JSON.stringify
// writes it.
//
// Args:
//
//	s: the secret.
//
// Returns:
//
//	Its spelling, without the quotes.
func jsonSpelling(s string) string {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s)
	out := strings.TrimSuffix(b.String(), "\n")
	out = out[1 : len(out)-1]
	// JavaScript keeps these two as they are ; Go escapes them
	return strings.NewReplacer(`\u2028`, "\u2028", `\u2029`, "\u2029").Replace(out)
}

// the pieces of a secret of several lines that are masked on their own: a private key's lines,
// else the tokens that look secret
var (
	privateKeyArmour = regexp.MustCompile(`^\s*-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----`)
	tokenChars       = regexp.MustCompile(`[A-Za-z0-9+/=_-]+`)
	lineBreak        = regexp.MustCompile(`\r?\n|\r`)
	escapedBreak     = regexp.MustCompile(`\\[nr]`)
	hasLetter        = regexp.MustCompile(`[A-Za-z]`)
	hasDigit         = regexp.MustCompile(`[0-9]`)
)

// minLine and minToken are the shortest private key line and the shortest token masked on their
// own.
const (
	minLine  = 16
	minToken = 20
)

// Lines are the pieces of a secret of several lines that are masked on their own, as ansible may
// print such a secret a line at a time: a private key's lines (its armour left out), else every
// token of 20 characters or more with letters and digits.
//
// Args:
//
//	secret: the secret.
//
// Returns:
//
//	The pieces ; none for a secret of one line.
func Lines(secret string) []string {
	if !strings.ContainsAny(secret, "\r\n") {
		return nil
	}
	var lines []string
	for _, l := range lineBreak.Split(secret, -1) {
		lines = append(lines, strings.TrimSpace(l))
	}
	var out []string
	if privateKeyArmour.MatchString(secret) {
		for _, l := range lines {
			if len([]rune(l)) >= minLine && !strings.HasPrefix(l, "-----") {
				out = append(out, l)
			}
		}
		return out
	}
	seen := map[string]bool{}
	for _, l := range lines {
		for _, part := range escapedBreak.Split(l, -1) {
			for _, tok := range tokenChars.FindAllString(part, -1) {
				if len(tok) >= minToken && hasLetter.MatchString(tok) && hasDigit.MatchString(tok) && !seen[tok] {
					seen[tok] = true
					out = append(out, tok)
				}
			}
		}
	}
	return out
}

// Job is one job's secrets: what is masked in its output, the longest first.
type Job struct {
	secrets []string
}

// Add adds secrets: each one in its own spelling and in JSON's, and its lines ; one shorter than
// 4 characters is left out.
//
// Args:
//
//	secrets: the secrets.
func (j *Job) Add(secrets ...string) {
	set := map[string]bool{}
	for _, s := range j.secrets {
		set[s] = true
	}
	for _, s := range secrets {
		if len([]rune(s)) < minSecret {
			continue
		}
		set[s] = true
		set[jsonSpelling(s)] = true
		for _, l := range Lines(s) {
			set[l] = true
		}
	}
	j.secrets = j.secrets[:0]
	for s := range set {
		j.secrets = append(j.secrets, s)
	}
	// the longest first, so a secret inside another is not masked first ; then in order, the same
	// every time
	sort.Slice(j.secrets, func(a, b int) bool {
		la, lb := len([]rune(j.secrets[a])), len([]rune(j.secrets[b]))
		if la != lb {
			return la > lb
		}
		return j.secrets[a] < j.secrets[b]
	})
}

// Text masks a text.
//
// Args:
//
//	text: the text.
//
// Returns:
//
//	The text, its secrets masked.
func (j *Job) Text(text string) string {
	for _, s := range j.secrets {
		if strings.Contains(text, s) {
			text = strings.ReplaceAll(text, s, Mask)
		}
	}
	return text
}

// Deep masks every text in a value, however deep: an event's fields.
//
// Args:
//
//	value: the value, as JSON decoded it.
//
// Returns:
//
//	A copy, its texts masked.
func (j *Job) Deep(value any) any {
	switch v := value.(type) {
	case string:
		return j.Text(v)
	case []any:
		out := make([]any, len(v))
		for i, e := range v {
			out[i] = j.Deep(e)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, e := range v {
			out[k] = j.Deep(e)
		}
		return out
	}
	return value
}
