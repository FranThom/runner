// Package docker is the engine of Docker and Podman: their API (Docker's, which Podman also
// speaks) on their unix socket, without their SDK. A job's container is created from RTE_IMAGE
// (pulled when the host does not have it), the Runner's own binary copied into it as its
// entrypoint, its stdin attached before it starts so the whole job goes in, and labelled with its
// job and its Runner. A pause or a resume is handed to its job later by an exec of that binary's
// control command: Podman closes a container's stdin once its first attach ends, whatever
// StdinOnce says, so nothing more can be written there.
package docker

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/ansibleforms/runner/internal/engine"
)

// apiVersion is the Docker API version asked: Docker 20.10 and Podman 3 speak it.
const apiVersion = "/v1.41"

// AgentPath is where the Runner's binary goes in a job's container.
const AgentPath = "/.ansibleforms/ansibleforms-rte-runner"

// Labels of a job's container.
const (
	LabelJob    = "ansibleforms.job"
	LabelRunner = "ansibleforms.runner"
)

// Engine is a Docker or Podman host.
type Engine struct {
	socket string
	runner string
	binary string
	env    []string
	// StopSeconds is how long a stopped container has to end its job before it is killed.
	StopSeconds int
	// Binds are the paths each job's container gets (source:container:ro|rw). A source is the
	// Runner's own path: in a container of the same engine, it is translated to the host's
	// through that container's mounts on the first job (resolve) ; else it is the host's.
	Binds    []string
	resolved sync.Once
	client   *http.Client
}

// New makes an engine.
//
// Args:
//
//	socket: the host's unix socket (/var/run/docker.sock, /run/podman/podman.sock).
//	runner: the Runner's id, its containers' label.
//	binary: the Runner's own binary, copied into each container.
//	env: the environment each container's job gets.
//
// Returns:
//
//	The engine.
func New(socket, runner, binary string, env []string) *Engine {
	e := &Engine{socket: socket, runner: runner, binary: binary, env: env, StopSeconds: 60}
	e.client = &http.Client{Transport: &http.Transport{DialContext: e.dial}}
	return e
}

// dial dials the host's socket.
func (e *Engine) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	var d net.Dialer
	return d.DialContext(ctx, "unix", e.socket)
}

// ─── the API ──────────────────────────────────────────────────────────────────

// apiError is what the host answered when it refused.
type apiError struct {
	status  int
	message string
}

func (a *apiError) Error() string { return fmt.Sprintf("%s (%d)", a.message, a.status) }

// call calls the API.
//
// Args:
//
//	ctx: its context.
//	method: the HTTP method.
//	path: the path, after the API version, with its query.
//	body: what goes ; nil for nothing.
//	contentType: its type.
//
// Returns:
//
//	The response, its body to close ; only a 2xx or a 304.
//
// Errors:
//
//	When the host cannot be reached, or refuses (an apiError).
func (e *Engine) call(ctx context.Context, method, path string, body io.Reader, contentType string) (*http.Response, error) {
	return e.callWith(ctx, method, path, body, contentType, nil)
}

// callWith calls the host's API as call does, with headers of its own (a pull's registry login).
//
// Args:
//
//	ctx: its context.
//	method: the HTTP method.
//	path: the path, after the API's version.
//	body: what is sent ; nil for nothing.
//	contentType: its type ; empty for none.
//	header: the other headers ; nil for none.
//
// Returns:
//
//	The answer, its status a success.
//
// Errors:
//
//	When the host cannot be reached, or refuses.
func (e *Engine) callWith(ctx context.Context, method, path string, body io.Reader, contentType string, header http.Header) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, "http://engine"+apiVersion+path, body)
	if err != nil {
		return nil, err
	}
	for k, v := range header {
		req.Header[k] = v
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	res, err := e.client.Do(req)
	if err != nil {
		return nil, err
	}
	if res.StatusCode >= 300 && res.StatusCode != http.StatusNotModified {
		defer res.Body.Close()
		return nil, refused(res)
	}
	return res, nil
}

// refused reads why the host refused.
func refused(res *http.Response) error {
	var msg struct {
		Message string `json:"message"`
	}
	raw, _ := io.ReadAll(io.LimitReader(res.Body, 64*1024))
	if json.Unmarshal(raw, &msg) != nil || msg.Message == "" {
		msg.Message = strings.TrimSpace(string(raw))
	}
	return &apiError{status: res.StatusCode, message: msg.Message}
}

// callJSON calls the API with a JSON body, and reads its JSON answer.
//
// Args:
//
//	ctx: its context.
//	method: the HTTP method.
//	path: the path.
//	in: what goes, as JSON ; nil for nothing.
//	out: what the answer is read into ; nil to drop it.
//
// Errors:
//
//	When the call fails.
func (e *Engine) callJSON(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		// what goes is the engine's own maps: always JSON
		raw, _ := json.Marshal(in)
		body = bytes.NewReader(raw)
	}
	res, err := e.call(ctx, method, path, body, "application/json")
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if out == nil {
		_, _ = io.Copy(io.Discard, res.Body)
		return nil
	}
	return json.NewDecoder(res.Body).Decode(out)
}

// notFound tells the host said there is no such thing.
func notFound(err error) bool {
	var a *apiError
	return errors.As(err, &a) && a.status == http.StatusNotFound
}

// ─── a job's container ────────────────────────────────────────────────────────

// pull pulls an image the host does not have.
//
// Args:
//
//	ctx: its context.
//	image: the image.
//	auth: the login of its registry, sent with the pull only ; nil for none.
//
// Errors:
//
//	When it cannot be pulled.
func (e *Engine) pull(ctx context.Context, image string, auth *engine.Auth) error {
	err := e.callJSON(ctx, http.MethodGet, "/images/"+image+"/json", nil, nil)
	if !notFound(err) {
		return err
	}
	var header http.Header
	if auth != nil {
		// the engine's X-Registry-Auth: the login as JSON, base64url
		raw, _ := json.Marshal(auth)
		header = http.Header{"X-Registry-Auth": {base64.URLEncoding.EncodeToString(raw)}}
	}
	res, err := e.callWith(ctx, http.MethodPost, "/images/create?fromImage="+url.QueryEscape(image), nil, "", header)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	// its progress, a JSON object a line: one with an error says the pull failed
	dec := json.NewDecoder(res.Body)
	for {
		var line struct {
			Error string `json:"error"`
		}
		if err := dec.Decode(&line); err == io.EOF {
			return nil
		} else if err != nil {
			return err
		}
		if line.Error != "" {
			return fmt.Errorf("the image %s cannot be pulled: %s", image, line.Error)
		}
	}
}

// agentTar is the Runner's binary as the tar the host copies into a container.
//
// Returns:
//
//	The tar.
//
// Errors:
//
//	When the binary cannot be read.
func (e *Engine) agentTar() (*bytes.Buffer, error) {
	data, err := os.ReadFile(e.binary)
	if err != nil {
		return nil, err
	}
	var b bytes.Buffer
	tw := tar.NewWriter(&b)
	_ = tw.WriteHeader(&tar.Header{Name: ".ansibleforms/", Mode: 0o755, Typeflag: tar.TypeDir})
	_ = tw.WriteHeader(&tar.Header{Name: ".ansibleforms/ansibleforms-rte-runner", Mode: 0o755, Size: int64(len(data)), Typeflag: tar.TypeReg})
	_, _ = tw.Write(data)
	_ = tw.Close()
	return &b, nil
}

// Start starts a job's container: its image pulled when missing, created with the Runner's
// binary as its entrypoint, its stdin attached, started, and the job written on its stdin. A
// container that cannot be started is removed.
func (e *Engine) Start(ctx context.Context, spec engine.Spec, stdin io.Reader) (string, error) {
	// once for good: a cancelled job must not leave the binds unresolved
	e.resolved.Do(func() { e.Binds = e.resolve(context.WithoutCancel(ctx), e.Binds) })
	if err := e.pull(ctx, spec.Image, spec.Auth); err != nil {
		return "", err
	}
	agent, err := e.agentTar()
	if err != nil {
		return "", fmt.Errorf("the runner's binary cannot be read: %v", err)
	}
	var created struct {
		ID string `json:"Id"`
	}
	// not cancelled: a container created must be known, so it can be removed
	err = e.callJSON(context.WithoutCancel(ctx), http.MethodPost, "/containers/create", map[string]any{
		"Image": spec.Image, "Entrypoint": []string{AgentPath}, "Cmd": []string{"job"}, "Env": e.env,
		"Labels":    map[string]string{LabelJob: strconv.FormatInt(spec.JobID, 10), LabelRunner: e.runner},
		"OpenStdin": true, "StdinOnce": true, "AttachStdin": true, "Tty": false,
		"HostConfig": map[string]any{"Binds": e.Binds},
	}, &created)
	if err != nil {
		return "", err
	}
	id := created.ID
	if err := e.begin(ctx, id, agent, stdin); err != nil {
		_ = e.Remove(context.WithoutCancel(ctx), id)
		return "", err
	}
	return id, nil
}

// begin copies the binary into a created container, attaches its stdin, starts it, and writes
// the job on its stdin.
//
// Args:
//
//	ctx: its context.
//	id: the container.
//	agent: the binary's tar.
//	stdin: the job.
//
// Errors:
//
//	When a step fails.
func (e *Engine) begin(ctx context.Context, id string, agent io.Reader, stdin io.Reader) error {
	res, err := e.call(ctx, http.MethodPut, "/containers/"+id+"/archive?path=%2F", agent, "application/x-tar")
	if err != nil {
		return err
	}
	res.Body.Close()
	conn, err := e.attach(ctx, id)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := e.callJSON(ctx, http.MethodPost, "/containers/"+id+"/start", nil, nil); err != nil {
		return err
	}
	if _, err := io.Copy(conn, stdin); err != nil {
		return fmt.Errorf("the job cannot be written to its container: %v", err)
	}
	// its stdin closed: the job read whole
	return conn.(*net.UnixConn).CloseWrite()
}

// Send hands a running container's job a control line (a pause, a resume): the Runner's binary's
// control command, run in the container by an exec, writes it on the job's control pipe. What
// the command said is the error when it fails.
func (e *Engine) Send(ctx context.Context, id string, data []byte) error {
	var created struct {
		ID string `json:"Id"`
	}
	err := e.callJSON(ctx, http.MethodPost, "/containers/"+id+"/exec", map[string]any{
		"Cmd": []string{AgentPath, "control", strings.TrimSpace(string(data))}, "AttachStdout": true, "AttachStderr": true,
	}, &created)
	if err != nil {
		return err
	}
	// its output, read to its end: the command has ended then
	res, err := e.call(ctx, http.MethodPost, "/exec/"+created.ID+"/start", strings.NewReader(`{"Detach":false,"Tty":false}`), "application/json")
	if err != nil {
		return err
	}
	said, _ := io.ReadAll(&demux{body: res.Body})
	res.Body.Close()
	var info struct {
		ExitCode int
	}
	if err := e.callJSON(ctx, http.MethodGet, "/exec/"+created.ID+"/json", nil, &info); err != nil {
		return err
	}
	if info.ExitCode != 0 {
		return fmt.Errorf("its control command ended with status %d: %s", info.ExitCode, strings.TrimSpace(string(said)))
	}
	return nil
}

// attach attaches a container's stdin: the HTTP connection the host takes over as its stream.
//
// Args:
//
//	ctx: its context.
//	id: the container.
//
// Returns:
//
//	The stream.
//
// Errors:
//
//	When it cannot be attached.
func (e *Engine) attach(ctx context.Context, id string) (net.Conn, error) {
	conn, err := e.dial(ctx, "", "")
	if err != nil {
		return nil, err
	}
	req, _ := http.NewRequest(http.MethodPost, "http://engine"+apiVersion+"/containers/"+id+"/attach?stream=1&stdin=1", nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "tcp")
	// a request that cannot be written leaves no answer to read: said below
	_ = req.Write(conn)
	res, err := http.ReadResponse(bufio.NewReader(conn), req)
	if err != nil {
		conn.Close()
		return nil, err
	}
	if res.StatusCode != http.StatusSwitchingProtocols && res.StatusCode != http.StatusOK {
		defer conn.Close()
		return nil, refused(res)
	}
	return conn, nil
}

// Logs reads a container's stdout from its start, followed to its end.
func (e *Engine) Logs(ctx context.Context, id string) (io.ReadCloser, error) {
	res, err := e.call(ctx, http.MethodGet, "/containers/"+id+"/logs?follow=1&stdout=1", nil, "")
	if err != nil {
		return nil, err
	}
	return &demux{body: res.Body}, nil
}

// demux reads a container's stdout out of the host's frames: 8 bytes (its stream, then its
// length), then its bytes.
type demux struct {
	body io.ReadCloser
	left int
}

func (d *demux) Read(p []byte) (int, error) {
	for d.left == 0 {
		var head [8]byte
		if _, err := io.ReadFull(d.body, head[:]); err != nil {
			if err == io.ErrUnexpectedEOF {
				err = io.EOF
			}
			return 0, err
		}
		d.left = int(binary.BigEndian.Uint32(head[4:]))
		if head[0] != 1 {
			// not its stdout: skipped
			if _, err := io.CopyN(io.Discard, d.body, int64(d.left)); err != nil {
				return 0, io.EOF
			}
			d.left = 0
		}
	}
	if len(p) > d.left {
		p = p[:d.left]
	}
	n, err := d.body.Read(p)
	d.left -= n
	if err == io.EOF && d.left > 0 {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

func (d *demux) Close() error { return d.body.Close() }

// hostname is the Runner's own host name: in a container, its id by default.
var hostname = os.Hostname

// mountinfo is where the Runner reads its own mounts: in a container, the engine's files of it
// (hostname, resolv.conf) are bind mounted from a folder named after its id, whatever its
// host name (network_mode: host gives it the host's).
var mountinfo = "/proc/self/mountinfo"

// containerIDRe finds a container's id in a path of the engine's: Docker's
// /var/lib/docker/containers/<id>/ and Podman's overlay-containers/<id>/.
var containerIDRe = regexp.MustCompile(`/(?:containers|overlay-containers)/([0-9a-f]{64})/`)

// selves are the names the Runner may have as a container: its host name, then the id in its
// own mounts.
//
// Returns:
//
//	The names, the likeliest first.
func selves() []string {
	var names []string
	if name, err := hostname(); err == nil && name != "" {
		names = append(names, name)
	}
	if data, err := os.ReadFile(mountinfo); err == nil {
		if m := containerIDRe.FindSubmatch(data); m != nil {
			names = append(names, string(m[1]))
		}
	}
	return names
}

// resolve translates the sources of binds from the Runner's own paths to the engine host's: when
// the Runner runs in a container of this engine (it finds itself by its host name, else by the
// id in its own mounts), a source under one of its mounts becomes that mount's source on the
// host. Else they stay as they are.
//
// Args:
//
//	ctx: the context of the call.
//	binds: source:container:mode.
//
// Returns:
//
//	The binds, their sources on the engine's host.
func (e *Engine) resolve(ctx context.Context, binds []string) []string {
	if len(binds) == 0 {
		return binds
	}
	var self struct {
		Mounts []struct {
			Source      string
			Destination string
		}
	}
	found := false
	for _, name := range selves() {
		if e.callJSON(ctx, http.MethodGet, "/containers/"+url.PathEscape(name)+"/json", nil, &self) == nil {
			found = true
			break
		}
	}
	if !found {
		return binds
	}
	out := make([]string, 0, len(binds))
	for _, b := range binds {
		source, rest, _ := strings.Cut(b, ":")
		best := -1
		for i, m := range self.Mounts {
			if (source == m.Destination || strings.HasPrefix(source, strings.TrimSuffix(m.Destination, "/")+"/")) &&
				(best < 0 || len(m.Destination) > len(self.Mounts[best].Destination)) {
				best = i
			}
		}
		if best >= 0 {
			source = self.Mounts[best].Source + strings.TrimPrefix(source, self.Mounts[best].Destination)
		}
		out = append(out, source+":"+rest)
	}
	return out
}

// State says how a container is.
func (e *Engine) State(ctx context.Context, id string) (engine.State, error) {
	var info struct {
		State struct {
			Running  bool
			ExitCode int
		}
	}
	if err := e.callJSON(ctx, http.MethodGet, "/containers/"+id+"/json", nil, &info); err != nil {
		return engine.State{}, err
	}
	return engine.State{Running: info.State.Running, ExitCode: info.State.ExitCode}, nil
}

// Stop stops a container: a SIGTERM, then a SIGKILL after StopSeconds.
func (e *Engine) Stop(ctx context.Context, id string) error {
	return e.callJSON(ctx, http.MethodPost, "/containers/"+id+"/stop?t="+strconv.Itoa(e.StopSeconds), nil, nil)
}

// List finds the Runner's jobs' containers, running or ended, by their labels.
func (e *Engine) List(ctx context.Context) ([]engine.Found, error) {
	filters, _ := json.Marshal(map[string][]string{"label": {LabelRunner + "=" + e.runner}})
	var list []struct {
		ID     string `json:"Id"`
		Labels map[string]string
	}
	if err := e.callJSON(ctx, http.MethodGet, "/containers/json?all=1&filters="+url.QueryEscape(string(filters)), nil, &list); err != nil {
		return nil, err
	}
	var found []engine.Found
	for _, c := range list {
		if id, err := strconv.ParseInt(c.Labels[LabelJob], 10, 64); err == nil && id > 0 {
			found = append(found, engine.Found{ID: c.ID, JobID: id})
		}
	}
	return found, nil
}

// Remove removes a container, running or not ; one gone already is no error.
func (e *Engine) Remove(ctx context.Context, id string) error {
	err := e.callJSON(ctx, http.MethodDelete, "/containers/"+id+"?force=1&v=1", nil, nil)
	if notFound(err) {
		return nil
	}
	return err
}
