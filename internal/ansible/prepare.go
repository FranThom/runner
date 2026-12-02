// Package ansible runs a job's playbook as the controller's own Runner runs it
// (server/src/rte/ansible-core.js in the application): its extra vars in private files, its
// credentials as hidden extra vars, its inventories and its limit, ansible-playbook started in a
// process group of its own, its output, events and log sent as they come, an abort stopping it,
// and its end said with the same words and statuses.
//
// This file prepares the run: what goes on the command line and in the files, from the job.
package ansible

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// ─── the job's values ─────────────────────────────────────────────────────────

// truthy reads a JSON value as JavaScript does in a condition.
//
// Args:
//
//	v: the value.
//
// Returns:
//
//	False for nil, false, 0 and "", true otherwise.
func truthy(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case float64:
		return x != 0
	case string:
		return x != ""
	}
	return true
}

// text says a JSON value as JavaScript's String() does: an array its items joined by commas.
//
// Args:
//
//	v: the value.
//
// Returns:
//
//	Its text, "" for nil.
func text(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case bool:
		return strconv.FormatBool(x)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case []any:
		parts := make([]string, len(x))
		for i, e := range x {
			parts[i] = text(e)
		}
		return strings.Join(parts, ",")
	}
	b, _ := json.Marshal(v)
	return string(b)
}

// number reads a JSON value as JavaScript's Number() does, 0 for what is not a number.
//
// Args:
//
//	v: the value.
//
// Returns:
//
//	The number.
func number(v any) float64 {
	switch x := v.(type) {
	case bool:
		if x {
			return 1
		}
	case float64:
		return x
	case string:
		if f, err := strconv.ParseFloat(strings.TrimSpace(x), 64); err == nil {
			return f
		}
	}
	return 0
}

// jinja is what makes a text a Jinja template to ansible.
var jinja = regexp.MustCompile(`\{\{|\{%|\{#`)

// MarkUnsafe marks every text that ansible would read as a template as unsafe, however deep, so
// a value a user typed is never run as Jinja.
//
// Args:
//
//	value: the value, as JSON decoded it.
//
// Returns:
//
//	A copy, each such text as { "__ansible_unsafe": text }.
func MarkUnsafe(value any) any {
	switch v := value.(type) {
	case string:
		if jinja.MatchString(v) {
			return map[string]any{"__ansible_unsafe": v}
		}
		return v
	case []any:
		out := make([]any, len(v))
		for i, e := range v {
			out[i] = MarkUnsafe(e)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, e := range v {
			out[k] = MarkUnsafe(e)
		}
		return out
	}
	return value
}

// ─── the playbook and its folder ──────────────────────────────────────────────

// repoName is a repository's name, as the controller allows it.
var repoName = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9._-]*$`)

// ValidRepoName tells whether a name is a repository's.
//
// Args:
//
//	name: the name.
//
// Returns:
//
//	True for a valid name.
func ValidRepoName(name string) bool {
	return repoName.MatchString(name) && !strings.Contains(name, "..")
}

// RepoFolder is a repository's folder under the repositories folder.
//
// Args:
//
//	repoPath: the repositories folder (REPO_PATH).
//	name: the repository.
//
// Returns:
//
//	The folder.
//
// Errors:
//
//	When the name is not a repository's.
func RepoFolder(repoPath, name string) (string, error) {
	if !ValidRepoName(name) {
		return "", fmt.Errorf("Invalid repository name: %s", name)
	}
	return filepath.Join(repoPath, name), nil
}

// maxRepoPathLength is the longest folder a repository reads as its root, as the controller keeps it.
const maxRepoPathLength = 250

// NormalizeRepoPath checks the folder a repository reads as its root, as the controller does
// (Repo.normalizeRepoPath in the application): relative to its checkout, each folder a plain name
// (no leading /, no . nor .., no empty folder, no hidden one), its trailing slashes dropped.
//
// Args:
//
//	value: the folder given ("" : the whole checkout).
//
// Returns:
//
//	The folder, normalised ("" : none).
//
// Errors:
//
//	When it is not a folder inside the repository, saying why.
func NormalizeRepoPath(value string) (string, error) {
	// step 1 : trimmed, its trailing slashes dropped (prod/ is prod)
	text := strings.TrimRight(strings.TrimSpace(value), "/")
	if text == "" {
		return "", nil
	}
	// step 2 : relative, each folder a plain name
	if strings.HasPrefix(text, "/") {
		return "", fmt.Errorf("Invalid repository folder: %s. It is relative to the repository: no leading /.", text)
	}
	if len(text) > maxRepoPathLength {
		return "", fmt.Errorf("Invalid repository folder: it is longer than %d characters.", maxRepoPathLength)
	}
	for _, part := range strings.Split(text, "/") {
		switch {
		case part == "":
			return "", fmt.Errorf("Invalid repository folder: %s. It has an empty folder (//).", text)
		case part == "." || part == "..":
			return "", fmt.Errorf("Invalid repository folder: %s. It must stay inside the repository: no . nor .. in it.", text)
		case !ValidRepoName(part):
			return "", fmt.Errorf("Invalid repository folder: %s. Each folder has letters, digits, dots, dashes and underscores only, not starting with a dot.", text)
		}
	}
	return text, nil
}

// ContentFolder is a repository's root: its checkout under the repositories folder, or the folder
// of it the controller reads as its root. A folder the checkout does not have refuses the job,
// never read as the whole checkout or an empty one.
//
// Args:
//
//	repoPath: the repositories folder (REPO_PATH).
//	name: the repository.
//	sub: the folder it reads as its root ("" : the whole checkout).
//
// Returns:
//
//	The folder.
//
// Errors:
//
//	When the name or the folder is not valid, or the folder is not in the checkout.
func ContentFolder(repoPath, name, sub string) (string, error) {
	checkout, err := RepoFolder(repoPath, name)
	if err != nil {
		return "", err
	}
	rel, err := NormalizeRepoPath(sub)
	if err != nil {
		return "", err
	}
	if rel == "" {
		return checkout, nil
	}
	folder := filepath.Join(checkout, filepath.FromSlash(rel))
	if !isDir(folder) {
		return "", fmt.Errorf("Repository '%s' reads its folder '%s', which is not in its checkout on this Runner. Add the folder in git, or change the repository's folder.", name, rel)
	}
	return folder, nil
}

// exists tells whether a path exists.
//
// Args:
//
//	p: the path.
//
// Returns:
//
//	True when it does.
func exists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

// isDir tells whether a path is a folder.
//
// Args:
//
//	p: the path.
//
// Returns:
//
//	True when it is one.
func isDir(p string) bool {
	st, err := os.Stat(p)
	return err == nil && st.IsDir()
}

// yamlName is a playbook's name that says its extension.
var yamlName = regexp.MustCompile(`(?i)\.ya?ml$`)

// PlaybookFile is the playbook's file in its folder: as named, else with .yml or .yaml added
// when only that one is there.
//
// Args:
//
//	directory: the playbook's folder.
//	playbook: its name.
//
// Returns:
//
//	The file's name.
func PlaybookFile(directory, playbook string) string {
	if playbook == "" || yamlName.MatchString(playbook) || directory == "" || exists(filepath.Join(directory, playbook)) {
		return playbook
	}
	for _, ext := range []string{".yml", ".yaml"} {
		if exists(filepath.Join(directory, playbook+ext)) {
			return playbook + ext
		}
	}
	return playbook
}

// ─── inventories ──────────────────────────────────────────────────────────────

// Root is a folder inventories are in: the local inventories folder (no repository), or a
// repository's.
type Root struct {
	// Repository is the repository's name, empty for the local folder.
	Repository string
	// Dir is the folder.
	Dir string
}

// inventoryName is an inventory given by name: a repository's, or a folder of the local one.
var inventoryName = regexp.MustCompile(`^[\p{L}\p{N}_@+=,~-][\p{L}\p{N}_.@+=,~-]*$`)

// ResolveInventory finds the folder an inventory's name means: the repository of that name, or
// the folder of that name in the local inventories folder ; any other value as it is.
//
// Args:
//
//	item: the inventory, as the job names it.
//	roots: the folders inventories are in.
//
// Returns:
//
//	The inventory to pass to ansible.
//
// Errors:
//
//	When the name is both a repository and a local folder.
func ResolveInventory(item any, roots []Root) (any, error) {
	s, ok := item.(string)
	if !ok {
		return item, nil
	}
	value := strings.TrimSpace(s)
	if !inventoryName.MatchString(value) || value == ".." {
		return item, nil
	}
	var found []string
	for _, r := range roots {
		if r.Repository != "" {
			if r.Repository == value && isDir(r.Dir) {
				found = append(found, r.Dir)
			}
		} else if isDir(filepath.Join(r.Dir, value)) {
			found = append(found, filepath.Join(r.Dir, value))
		}
	}
	if len(found) > 1 {
		return nil, fmt.Errorf("Inventory '%s' is both a repository and a folder of the inventories folder (INVENTORY_PATH): rename one of them", value)
	}
	if len(found) == 1 {
		return found[0], nil
	}
	return item, nil
}

// ─── a re-run on the failed hosts ─────────────────────────────────────────────

// IsLiteralHost tells whether a host's name is read by ansible as the host itself, not as a
// pattern: a re-run's limit file names only those.
//
// Args:
//
//	name: the name.
//
// Returns:
//
//	True for a literal host.
func IsLiteralHost(name any) bool {
	s, ok := name.(string)
	if !ok || s == "" || len([]rune(s)) > 250 {
		return false
	}
	if regexp.MustCompile(`[\s\x00-\x1f\x7f]`).MatchString(s) || strings.ContainsAny(s[:1], "~!&@") {
		return false
	}
	return !strings.ContainsAny(s, "*?[]")
}

// Rerun is a re-run's limit: the failed hosts, and the patterns it stays within.
type Rerun struct {
	Hosts  []string
	Within []string
}

// withinLine is a pattern a re-run stays within.
var withinLine = regexp.MustCompile(`^[&!]\S+$`)

// RerunOf reads a re-run's limit from the job's extra vars (__limitHosts__, __limitWithin__).
//
// Args:
//
//	extravars: the job's extra vars.
//
// Returns:
//
//	The limit, nil when the job is no re-run.
func RerunOf(extravars map[string]any) *Rerun {
	hosts, ok := extravars["__limitHosts__"].([]any)
	if !ok {
		return nil
	}
	r := &Rerun{}
	for _, h := range hosts {
		if IsLiteralHost(h) {
			r.Hosts = append(r.Hosts, h.(string))
		}
	}
	within, _ := extravars["__limitWithin__"].([]any)
	for _, w := range within {
		if s, ok := w.(string); ok && withinLine.MatchString(s) {
			r.Within = append(r.Within, s)
		}
	}
	return r
}

// LimitFile is a re-run's limit file: one host or pattern a line.
//
// Args:
//
//	r: the re-run's limit.
//
// Returns:
//
//	Its content, "" when it names nothing.
func LimitFile(r *Rerun) string {
	var lines []string
	lines = append(lines, r.Hosts...)
	for _, w := range r.Within {
		if w = strings.NewReplacer("\r", "", "\n", "").Replace(w); w != "" {
			lines = append(lines, w)
		}
	}
	if len(lines) == 0 {
		return ""
	}
	return strings.Join(lines, "\n") + "\n"
}

// ─── the command line ─────────────────────────────────────────────────────────

// Files are the private files a run reads its values from.
type Files struct {
	// Extravars and Hidden are the extra vars' files, the hidden ones holding the credentials.
	Extravars, Hidden string
	// Limit is a re-run's limit file, empty for another run.
	Limit string
	// Vault tells that the vault password comes on stdin.
	Vault bool
}

// Args builds ansible-playbook's arguments, in the controller's own Runner's order.
//
// Args:
//
//	extravars: the job's extra vars, its inventories resolved.
//	f: the run's files.
//
// Returns:
//
//	The arguments.
func Args(extravars map[string]any, f Files) []string {
	args := []string{"-e", "@" + f.Extravars, "-e", "@" + f.Hidden}
	if f.Vault {
		args = append(args, "--vault-password-file=/bin/cat")
	}
	// none when the form names none (inventory: ""), as the controller's own Runner does : an
	// empty -i would make ansible read every file of the playbook's folder as an inventory
	var inventories []any
	switch inv := extravars["__inventory__"].(type) {
	case nil:
	case []any:
		inventories = inv
	default:
		if truthy(inv) {
			inventories = []any{inv}
		}
	}
	for _, i := range inventories {
		if s, ok := i.(string); ok {
			args = append(args, "-i", s)
		}
	}
	if truthy(extravars["__tags__"]) {
		args = append(args, "-t", text(extravars["__tags__"]))
	}
	if truthy(extravars["__check__"]) {
		args = append(args, "--check")
	}
	if truthy(extravars["__diff__"]) {
		args = append(args, "--diff")
	}
	if truthy(extravars["__skipTags__"]) {
		args = append(args, "--skip-tags", text(extravars["__skipTags__"]))
	}
	verbosity := number(extravars["__verbosity__"])
	if truthy(extravars["__verbose__"]) {
		args = append(args, "-vvv")
	} else if n := int(min(5, max(0, verbosity))); n > 0 {
		args = append(args, "-"+strings.Repeat("v", n))
	}
	if f.Limit != "" && RerunOf(extravars) != nil {
		args = append(args, "--limit", "@"+f.Limit)
	} else if truthy(extravars["__limit__"]) {
		args = append(args, "--limit", text(extravars["__limit__"]))
	}
	return append(args, text(extravars["__playbook__"]))
}

// ─── the playbook's environment ───────────────────────────────────────────────

// appEnv are the variables of the application and of the Runner that never reach a playbook: its
// tokens, its database, its settings (the controller's own Runner's list, server/src/lib/playbookEnv.js).
var appEnv = map[string]bool{}

func init() {
	for _, name := range strings.Fields(`
ACCESS_TOKEN_EXPIRATION ACCESS_TOKEN_ISSUER ACCESS_TOKEN_REFRESH_EXPIRATION ACCESS_TOKEN_SECRET
ADMIN_PASSWORD ADMIN_USERNAME AF_ROLE ALLOW_ENV_EDIT ALLOW_SCHEMA_CREATION ANSIBLE_PATH
API_BODY_LIMIT_MB API_TOKEN_MAX_DAYS AUDIT_RETENTION_DAYS AUTH_RATE_LIMIT AWX_API_PREFIX AWX_LOST_MINUTES AZURE_AUTHORITY_URI AZURE_GRAPH_URI BACKUP_COMMAND_TIMEOUT_SECONDS
BACKUP_PATH BASE_URL CONFIG_PATH CONFIG_SEED_PATH CONTENT_SECURITY_POLICY CONFIG_SEED_RELOAD_SECONDS
DB_HOST DB_PASSWORD DB_POOL_SIZE DB_PORT DB_USER DEFAULT_LANGUAGE
ENABLE_CHAT ENABLE_CONFIG_IN_DATABASE ENABLE_DB_QUERY_LOGGING ENABLE_MCP
ENCRYPTION_SECRET ENCRYPTION_SECRET_PREVIOUS ENTRA_AUTHORITY_URI ENTRA_GRAPH_URI EXPRESSION_SANITIZER EXTRAVARS_USER_FIELDS FORCE_DOTENV FORMS_BACKUP_PATH
FORMS_FOLDER_PATH FORMS_STAGING_PATH GIT_CLONE_COMMAND GIT_PULL_COMMAND GIT_PUSH_COMMAND
HOME_PATH HTTPS HTTPS_CERT HTTPS_KEY JOBS_LIST_SIZE JQ_TIMEOUT_SECONDS JOB_RETENTION_DAYS LAUNCH_VALIDATION STORED_JOB_UNUSED_DAYS
ABANDONED_JOBS_CRON AUDIT_CLEANUP_CRON CONFIG_SEED_RELOAD_CRON DEAD_NODES_CRON JOB_CLEANUP_CRON NIGHTLY_BACKUP_CRON
SCHEDULE_ENDS_CRON SCHEDULE_RESYNC_CRON STORED_JOB_CLEANUP_CRON TOKEN_CLEANUP_CRON PAUSED_JOBS_CRON JOB_PAUSE_MAX_HOURS
AUDIT_CLEANUP_ENABLED CONFIG_SEED_RELOAD_ENABLED JOB_CLEANUP_ENABLED NIGHTLY_BACKUP_ENABLED
STORED_JOB_CLEANUP_ENABLED TOKEN_CLEANUP_ENABLED
RUNNER_DIAL_SECONDS RUNNER_DISPATCH_SECONDS RUNNER_PRUNE_SECONDS
LOGIN_LOCKOUT_MINUTES LOGIN_MAX_FAILURES LOGIN_MAX_FAILURES_PER_IP LOG_COLOR_DEBUG LOG_COLOR_ERROR LOG_COLOR_INFO LOG_COLOR_NOTICE LOG_COLOR_WARN
LOG_CONSOLE_LEVEL LOG_FORMAT LOG_LEVEL LOG_PATH LOG_RETENTION_DAYS LOG_SYSLOG_APPNAME LOG_SYSLOG_HOST LOG_VIEW_LINES
LOG_SYSLOG_LEVEL LOG_SYSLOG_PATH LOG_SYSLOG_PORT LOG_SYSLOG_PROTOCOL LOG_SYSLOG_SOURCE
LOG_SYSLOG_TYPE LOG_TZ MANAGED_ENV_PATH MASK_EXTRAVARS_REGEX MAX_HTTP_HEADER_SIZE MCP_CHAT_FORMS_ONLY METRICS_TOKEN MCP_READ_ONLY
MYSQLDUMP_COMMAND MYSQL_COMMAND NAV_HOME_ICON NAV_HOME_LABEL NIGHTLY_BACKUP_RETENTION NODE_ENV
OLD_BACKUP_DAYS PASSWORD_MIN_LENGTH PORT PROCESS_MAX_BUFFER REGEX_FILTER_JOB_OUTPUT REINIT_ADMIN REPO_PATH
REST_ALLOWED_HOSTS REST_DENIED_HOSTS REST_IGNORE_CERTS REST_TIMEOUT_SECONDS RTE_DRAIN_SECONDS RTE_MAX_JOBS RTE_QUEUE_MINUTES RTE_REGISTER RTE_TOKEN RTE_URL SHOW_DESIGNER TRUST_PROXY
RTE_MODE CONTROLLER_URL CONTROLLER_TLS_VERIFY APP_URL APP_TLS_VERIFY LISTEN_HOST RTE_JOIN_TOKEN RTE_NAME RTE_FILES RTE_FILES_MAX_MB RTE_SPOOL_PATH RTE_CACHE_PATH RTE_CACHE_MB
UPGRADE_BACKUP UPLOAD_MAX_GB UPLOAD_PATH USE_YTT VARS_FILES_PATH INVENTORY_PATH WORKFLOWS_PATH VAULT_ADDR VAULT_CACHE_TTL_MS
VAULT_DEFAULT_MOUNT VAULT_KV_VERSION VAULT_NAMESPACE VAULT_SKIP_VERIFY VAULT_TOKEN
YTT_ALLOW_SYMLINK_DESTINATIONS YTT_DANGEROUS_ALLOW_ALL_SYMLINK_DESTINATIONS YTT_VARS_PREFIX`) {
		appEnv[name] = true
	}
}

// PlaybookEnv is the environment a playbook gets: the Runner's, without the variables of the
// application and the Runner (appEnv), nor any MYSQL_ one.
//
// Args:
//
//	environ: the Runner's environment, as os.Environ gives it.
//
// Returns:
//
//	The playbook's, by name.
func PlaybookEnv(environ []string) map[string]string {
	out := map[string]string{}
	for _, kv := range environ {
		name, value, _ := strings.Cut(kv, "=")
		if appEnv[name] || strings.HasPrefix(name, "MYSQL_") {
			continue
		}
		out[name] = value
	}
	return out
}

// defaultCallbackPaths are ansible's own callback plugins paths, when nothing names others.
var defaultCallbackPaths = []string{"~/.ansible/plugins/callback", "/usr/share/ansible/plugins/callback"}

// configHead and configCallback read an ansible.cfg: its sections, and its callback_plugins.
var (
	configHead     = regexp.MustCompile(`^\s*\[([^\]]+)\]`)
	configCallback = regexp.MustCompile(`(?i)^\s*callback_plugins\s*[=:]\s*(.*?)\s*$`)
)

// configCallbackPaths reads the callback plugins paths the first ansible.cfg ansible would read
// names ([defaults] callback_plugins), a relative one from that file's folder.
//
// Args:
//
//	directory: the playbook's folder.
//	env: the playbook's environment.
//
// Returns:
//
//	The paths, none when the first readable file names none.
func configCallbackPaths(directory string, env map[string]string) []string {
	home := env["HOME"]
	if home == "" {
		home, _ = os.UserHomeDir()
	}
	for _, file := range []string{env["ANSIBLE_CONFIG"], filepath.Join(directory, "ansible.cfg"), filepath.Join(home, ".ansible.cfg"), "/etc/ansible/ansible.cfg"} {
		if file == "" {
			continue
		}
		data, err := os.ReadFile(file)
		if err != nil {
			continue
		}
		section := ""
		for _, line := range regexp.MustCompile(`\r?\n`).Split(string(data), -1) {
			if m := configHead.FindStringSubmatch(line); m != nil {
				section = strings.ToLower(strings.TrimSpace(m[1]))
			}
			if m := configCallback.FindStringSubmatch(line); m != nil && section == "defaults" {
				var paths []string
				for _, p := range filepath.SplitList(m[1]) {
					if p == "" {
						continue
					}
					if !strings.HasPrefix(p, "~") && !filepath.IsAbs(p) {
						p = filepath.Join(filepath.Dir(file), p)
					}
					paths = append(paths, p)
				}
				return paths
			}
		}
		return nil
	}
	return nil
}

// CallbackEnv adds to a playbook's environment what loads the job's two plugins: their folder
// first in the callback plugins path (before the ones the environment or ansible.cfg name, else
// ansible's own), the files they write, and the keys the events plugin masks.
//
// Args:
//
//	env: the playbook's environment ; changed.
//	pluginsDir: the plugins' folder.
//	directory: the playbook's folder.
//	artifactsFile: the file af_artifacts writes.
//	eventsFile: the file af_events writes.
//	maskRegex: MASK_EXTRAVARS_REGEX.
func CallbackEnv(env map[string]string, pluginsDir, directory, artifactsFile, eventsFile, maskRegex string) {
	var named []string
	if v := env["ANSIBLE_CALLBACK_PLUGINS"]; v != "" {
		for _, p := range filepath.SplitList(v) {
			if p != "" {
				named = append(named, p)
			}
		}
	} else {
		named = configCallbackPaths(directory, env)
	}
	if len(named) == 0 {
		named = defaultCallbackPaths
	}
	seen := map[string]bool{}
	var paths []string
	for _, p := range append([]string{pluginsDir}, named...) {
		if !seen[p] {
			seen[p] = true
			paths = append(paths, p)
		}
	}
	env["ANSIBLE_CALLBACK_PLUGINS"] = strings.Join(paths, string(filepath.ListSeparator))
	env["AF_ARTIFACTS_FILE"] = artifactsFile
	env["AF_EVENTS_FILE"] = eventsFile
	if maskRegex != "" {
		env["AF_EVENTS_MASK_REGEX"] = maskRegex
	}
}

// ─── what the playbook leaves ─────────────────────────────────────────────────

// TakeArtifacts reads the set_stats data af_artifacts wrote, and removes its file.
//
// Args:
//
//	file: the file.
//
// Returns:
//
//	The data, empty when there is none or it is not an object.
func TakeArtifacts(file string) map[string]any {
	data := map[string]any{}
	if raw, err := os.ReadFile(file); err == nil {
		var parsed any
		if json.Unmarshal(raw, &parsed) == nil {
			if m, ok := parsed.(map[string]any); ok {
				data = m
			}
		}
	}
	_ = os.Remove(file)
	return data
}

// StatusKey is the artifact a job's status file is kept under.
const StatusKey = "af_job_status"

// TakeStatusFile reads the status a playbook left for its job (.joblogs/job_status_<id>.yml or
// .yaml), and removes it.
//
// Args:
//
//	directory: the playbook's folder.
//	jobID: the job.
//
// Returns:
//
//	Its value and true, or the reason it cannot be read and false ; nothing when there is none.
func TakeStatusFile(directory string, jobID int64) (any, string, bool) {
	var value any
	var problem string
	found := false
	for _, name := range []string{fmt.Sprintf("job_status_%d.yml", jobID), fmt.Sprintf("job_status_%d.yaml", jobID)} {
		file := filepath.Join(directory, ".joblogs", name)
		data, err := os.ReadFile(file)
		if err != nil {
			if !os.IsNotExist(err) && !found {
				found, problem = true, name+": "+err.Error()
			}
			continue
		}
		_ = os.Remove(file)
		if found {
			continue
		}
		found = true
		var v any
		if err := yaml.Unmarshal(data, &v); err != nil {
			problem = name + ": " + err.Error()
			continue
		}
		value = v
	}
	return value, problem, found
}
