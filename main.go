// Command ansibleforms-rte-runner runs the playbooks of an AnsibleForms controller: its RTE
// Runner. It meets the controller in one of two modes (RTE_MODE): it dials the controller
// (outbound), or the controller dials it (inbound). Either way one socket carries the jobs the
// controller hands it and what they send back.
//
//	ansibleforms-rte-runner [command]
package main

import (
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ansibleforms/runner/internal/agent"
	"github.com/ansibleforms/runner/internal/engine"
	"github.com/ansibleforms/runner/internal/engine/docker"
	"github.com/ansibleforms/runner/internal/engine/kubernetes"
	"github.com/ansibleforms/runner/internal/files"
	"github.com/ansibleforms/runner/internal/logger"
	"github.com/ansibleforms/runner/internal/runner"
	"github.com/ansibleforms/runner/internal/settings"
	"github.com/ansibleforms/runner/internal/shutdown"
	"github.com/ansibleforms/runner/internal/socket"
	"github.com/ansibleforms/runner/internal/version"
)

// usage lists the commands (--help). The Runner takes its settings from its environment
// (.env.example lists them), so it has no flags.
func usage() {
	fmt.Fprint(os.Stderr, `AnsibleForms RTE Runner

  ansibleforms-rte-runner [command]

Commands:
  run      meet the controller and run the jobs it hands over (default)
  health   exit 0 when its probes answer: the image's HEALTHCHECK
  job      run the job its stdin carries, inside the job's container (the Runner starts it)
  control  hand a running job a pause or a resume, inside its container (the Runner runs it)
  version  print its version

Its settings are environment variables: RTE_MODE, RTE_TOKEN, RTE_JOIN_TOKEN, RTE_NAME, RTE_URL,
CONTROLLER_URL, PORT and LOG_LEVEL, and the others .env.example lists.
`)
}

// What main and run call, the tests replace: the process's exit, what run waits on once
// started, whether the process stops, and how often it sends its health. Nothing closes stopped in the process: SIGTERM runs the closers of internal/shutdown,
// which end it.
var (
	exit        = os.Exit
	executable  = os.Executable
	stopped     = make(chan struct{})
	stopping    = shutdown.IsStopping
	healthEvery = 20 * time.Second
)

func main() {
	exit(command(os.Args[1:]))
}

// command runs the command its arguments name.
//
// Args:
//
//	args: the arguments, without the program's name.
//
// Returns:
//
//	The exit code: 0 done, 1 unhealthy or unable to start, 2 a command or flag it does not
//	know ; run never returns in the process.
func command(args []string) int {
	flags := flag.NewFlagSet("ansibleforms-rte-runner", flag.ContinueOnError)
	flags.Usage = usage
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	name := "run"
	if flags.NArg() > 0 {
		name = flags.Arg(0)
	}
	switch name {
	case "run":
		return run()
	case "health":
		return health()
	case "job":
		return agent.Main()
	case "control":
		return agent.Control(flags.Args()[1:], os.Stdout)
	case "version":
		fmt.Println(version.App)
		return 0
	}
	fmt.Fprintf(os.Stderr, "ansibleforms-rte-runner: '%s' is no command\n\n", name)
	usage()
	return 2
}

// newEngine makes the engine RTE_ENGINE names.
//
// Args:
//
//	binary: the Runner's own binary (Docker and Podman copy it into each container).
//
// Returns:
//
//	The engine, and where it is (its socket, or its cluster's API and namespace).
//
// Errors:
//
//	When the Runner is not in a pod that Kubernetes can be reached from.
func newEngine(binary string) (engine.Engine, string, error) {
	if settings.Engine() != "kubernetes" {
		eng := docker.New(settings.EngineSocket(), settings.NodeID(), binary, settings.JobEnv())
		// checked by Problems before the Runner starts
		mounts, _ := settings.JobMounts()
		for _, m := range mounts {
			eng.Binds = append(eng.Binds, m.Host+":"+m.Container+map[bool]string{false: ":ro", true: ":rw"}[m.Write])
		}
		return eng, settings.EngineSocket(), nil
	}
	cfg, err := kubernetes.InCluster(settings.ServiceAccount)
	if err != nil {
		return nil, "", err
	}
	cfg.Namespace, cfg.Runner, cfg.RunnerImage = settings.Namespace(), settings.NodeID(), settings.RunnerImage()
	cfg.PullSecrets, cfg.Env, cfg.Self = settings.PullSecrets(), settings.JobEnv(), settings.PodName()
	// checked by Problems before the Runner starts
	mounts, _ := settings.JobMounts()
	for _, m := range mounts {
		cfg.Mounts = append(cfg.Mounts, kubernetes.Mount{Source: m.Host, Target: m.Container, Write: m.Write})
	}
	placeJobs(&cfg)
	eng, err := kubernetes.New(cfg)
	if err != nil {
		return nil, "", err
	}
	return eng, cfg.API + ", namespace " + cfg.Namespace, nil
}

// placeJobs sets where the jobs' pods run, what their containers ask for and how long their
// attach is tried again (RTE_JOB_*).
//
// Args:
//
//	cfg: the kubernetes engine's settings.
func placeJobs(cfg *kubernetes.Config) {
	// checked by Problems before the Runner starts
	cfg.NodeSelector, _ = settings.JobNodeSelector()
	cfg.Tolerations, _ = settings.JobTolerations()
	cfg.Affinity, _ = settings.JobAffinity()
	cfg.Resources, _ = settings.JobResources()
	cfg.PriorityClassName = settings.JobPriorityClassName()
	cfg.AttachRetry, _ = settings.JobAttachRetry()
	cfg.AttachBackoffMax, _ = settings.JobAttachBackoffMax()
}

// health is the image's HEALTHCHECK: healthy when its port takes a connection.
//
// Returns:
//
//	The exit code: 0 healthy, 1 not.
func health() int {
	conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(settings.Port())), 4500*time.Millisecond)
	if err != nil {
		return 1
	}
	_ = conn.Close()
	return 0
}

// answer writes a probe's JSON answer.
//
// Args:
//
//	w: the response.
//	status: its HTTP status.
//	body: what it says.
func answer(w http.ResponseWriter, status int, body map[string]string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// probes are its container's probes, as the controller's own Runner answers them: /live while it
// runs, /ready once it can take jobs.
//
// Args:
//
//	connected: tells whether the controller welcomed it (outbound mode) ; inbound is ready while
//	  it does not stop.
//
// Returns:
//
//	The handler.
func probes(connected func() bool) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/live", func(w http.ResponseWriter, r *http.Request) {
		answer(w, http.StatusOK, map[string]string{"status": "live"})
	})
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		switch {
		case stopping():
			answer(w, http.StatusServiceUnavailable, map[string]string{"status": "not ready", "reason": "stopping"})
		case settings.Mode() == "outbound" && !connected():
			answer(w, http.StatusServiceUnavailable, map[string]string{"status": "not ready", "reason": "not connected to the controller"})
		default:
			answer(w, http.StatusOK, map[string]string{"status": "ready"})
		}
	})
	return mux
}

// certToSend is the certificate an inbound Runner sends the controller when it registers, so the
// controller dials it pinned to it: its own, when it serves https at an https address.
//
// Args:
//
//	certText: its certificate file, empty without HTTPS=1.
//
// Returns:
//
//	The certificates as PEM, empty when none goes.
func certToSend(certText string) string {
	if certText == "" || !strings.HasPrefix(strings.ToLower(settings.URL()), "https://") {
		return ""
	}
	pem, _, err := socket.ParseCertBundle(certText)
	if err != nil {
		logger.Warning("Runner '%s': HTTPS_CERT is not sent to the controller (%v): the controller does not pin it and checks this runner's certificate as any other", settings.Name(), err)
		return ""
	}
	return pem
}

// inboundNotices says how the controller reaches an inbound Runner: its certificate's
// fingerprint over https, a warning over plain http.
//
// Args:
//
//	certText: its certificate file, empty without HTTPS=1.
func inboundNotices(certText string) {
	switch {
	case certText != "":
		pinned := ""
		if certToSend(certText) != "" {
			pinned = " (sent to the controller when it registers: the controller dials it pinned to it)"
		}
		logger.Notice("Runner '%s': certificate fingerprint %s%s", settings.Name(), socket.CertFingerprint(certText), pinned)
	case strings.HasPrefix(strings.ToLower(settings.URL()), "http://"):
		logger.Warning("Runner '%s': inbound over plain http: the controller sends RTE_TOKEN in clear. Set HTTPS=1 and an https RTE_URL so the controller pins this runner's certificate", settings.Name())
	}
}

// run starts the Runner and keeps it running until SIGTERM or SIGINT.
//
// Returns:
//
//	1 when it cannot start ; otherwise 0, once stopped is closed (in the tests only).
func run() int {
	shutdown.Install()
	// step 1 : its settings, or why it cannot start ; the ones that are set but not valid said
	if problems := settings.Problems(); len(problems) > 0 {
		fmt.Fprintf(os.Stderr, "Runner: %s ; refusing to start\n", strings.Join(problems, " ; "))
		return 1
	}
	_, warnings := settings.FromEnv()
	for _, w := range warnings {
		logger.Warning("Runner: %s", w)
	}
	if err := os.MkdirAll(settings.SpoolDir(), 0o700); err != nil {
		fmt.Fprintf(os.Stderr, "Runner: its spool folder %s cannot be made (%v) ; refusing to start\n", settings.SpoolDir(), err)
		return 1
	}

	// step 2 : the engine of the jobs' containers, its own binary their entrypoint
	binary, err := executable()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Runner: its own binary cannot be found (%v) ; refusing to start\n", err)
		return 1
	}
	eng, where, err := newEngine(binary)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Runner: its engine %s cannot be reached (%v) ; refusing to start\n", settings.Engine(), err)
		return 1
	}
	logger.Notice("Runner '%s': its jobs run in containers of %s, on %s (%s)", settings.Name(), settings.Image(), settings.Engine(), where)

	// step 3 : the cache of the jobs' files, and the jobs an earlier start left, their items to
	// be sent again
	r := runner.New()
	cache, err := files.New(settings.CacheDir(), r.CacheBytes(), settings.NodeID())
	if err != nil {
		fmt.Fprintf(os.Stderr, "Runner: its files cache %s cannot be made (%v) ; refusing to start\n", settings.CacheDir(), err)
		return 1
	}
	r.SetCache(cache)
	r.SetEngine(eng)
	if err := r.ResumeSpools(); err != nil {
		logger.Error("Runner: the spools of an earlier start cannot be read: %v", err)
	}

	// step 4 : its probes (alive, and ready once the controller welcomed it in outbound mode) ;
	// in inbound mode the controller's socket ; over https with HTTPS=1, its own certificate
	mux := probes(r.IsWelcomed)
	inbound := settings.Mode() == "inbound"
	if inbound {
		mux.Handle(socket.RunnerSocketPath, socket.Listener(settings.Token(), r))
	}
	server := &http.Server{
		Addr:              net.JoinHostPort(settings.ListenHost(), strconv.Itoa(settings.Port())),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	certText := ""
	if settings.HTTPS() {
		pair, err := tls.LoadX509KeyPair(settings.HTTPSCert(), settings.HTTPSKey())
		if err != nil {
			fmt.Fprintf(os.Stderr, "Runner: HTTPS=1 needs its certificate and key (HTTPS_CERT, HTTPS_KEY): %v ; refusing to start\n", err)
			return 1
		}
		server.TLSConfig = &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}
		raw, _ := os.ReadFile(settings.HTTPSCert())
		certText = string(raw)
	}
	go func() {
		var err error
		if server.TLSConfig != nil {
			err = server.ListenAndServeTLS("", "")
		} else {
			err = server.ListenAndServe()
		}
		if err != nil && err != http.ErrServerClosed {
			logger.Error("Runner: it cannot listen on %s: %v", server.Addr, err)
		}
	}()
	shutdown.OnShutdown("listener", server.Close)
	logger.Notice("Runner '%s' %s starting, %s", settings.Name(), version.App, settings.Mode())

	// step 5 : its health every 20 seconds, and the controller's socket
	ticker, done := time.NewTicker(healthEvery), stopped
	go func() {
		for {
			select {
			case <-ticker.C:
				r.SendHealth()
			case <-done:
				return
			}
		}
	}()
	var dialer *socket.Dialer
	if settings.Mode() == "outbound" {
		d, err := socket.DialOut(settings.Token(), r)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Runner: %v ; refusing to start\n", err)
			return 1
		}
		dialer = d
		shutdown.OnShutdown("socket", d.Stop)
	} else {
		inboundNotices(certText)
		// with the controller's address : one call, so the controller knows it and dials it
		if settings.ControllerURL() != "" {
			go socket.Register(settings.Token(), certToSend(certText), done)
		}
	}

	<-done
	// released (in the tests only) : what it started stops, its dial last
	ticker.Stop()
	_ = server.Close()
	if dialer != nil {
		_ = dialer.Stop()
		<-dialer.Done()
	}
	return 0
}
