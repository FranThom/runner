package socket

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// registrar is a fake controller's registration: each call gets the next of its answers.
//
// Args:
//
//	t: the test.
//	answers: status and body, one per call, the last one for every call after.
//
// Returns:
//
//	How many calls it had, and the last body it took.
func registrar(t *testing.T, answers ...[2]any) (*atomic.Int32, *atomic.Value) {
	t.Helper()
	var n atomic.Int32
	var last atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/af/api/v2/rte/register" || r.Header.Get("Authorization") != "Bearer token-0123456789abcdef" || r.Header.Get("X-AF-RTE-Url") != "" {
			http.Error(w, "wrong", http.StatusNotFound)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var m map[string]any
		_ = json.Unmarshal(body, &m)
		last.Store(m)
		i := min(int(n.Add(1))-1, len(answers)-1)
		w.WriteHeader(answers[i][0].(int))
		_, _ = w.Write([]byte(answers[i][1].(string)))
	}))
	t.Cleanup(srv.Close)
	t.Setenv("CONTROLLER_URL", srv.URL+"/af/")
	t.Setenv("RTE_URL", "https://runner-1:8000")
	t.Setenv("HTTPS_PROXY", "")
	t.Setenv("https_proxy", "")
	wasFirst, wasStop := registerFirstWait, isStopping
	registerFirstWait, isStopping = 10*time.Millisecond, func() bool { return false }
	t.Cleanup(func() { registerFirstWait, isStopping = wasFirst, wasStop })
	return &n, &last
}

// TestRegisterURL checks the registration's address: the controller's, its base path kept.
func TestRegisterURL(t *testing.T) {
	if u, err := RegisterURL(" https://forms.example.com/af/ "); err != nil || u != "https://forms.example.com/af/api/v2/rte/register" {
		t.Errorf("%s %v", u, err)
	}
	for _, bad := range []string{"ftp://x", "nothing", "://"} {
		if _, err := RegisterURL(bad); err == nil {
			t.Errorf("%s: no error", bad)
		}
	}
}

// TestRegister checks a registration: tried again on 503, 429 and a controller not there yet,
// done once it answers ; its address and certificate sent.
func TestRegister(t *testing.T) {
	n, last := registrar(t, [2]any{503, `{"error":"starting"}`}, [2]any{429, ``}, [2]any{200, `{"runner":"runner-1","uri":"https://runner-1:8000","pending":false}`})
	Register("token-0123456789abcdef", "PEM", make(chan struct{}))
	if n.Load() != 3 {
		t.Errorf("%d calls", n.Load())
	}
	m := last.Load().(map[string]any)
	if m["mode"] != "inbound" || m["url"] != "https://runner-1:8000" || m["cert"] != "PEM" {
		t.Errorf("body %v", m)
	}
	n, last = registrar(t, [2]any{200, `{"runner":"runner-1","pending":true}`})
	Register("token-0123456789abcdef", "", make(chan struct{}))
	if _, has := last.Load().(map[string]any)["cert"]; has || n.Load() != 1 {
		t.Error("no certificate, none sent")
	}
}

// TestRegisterRefused checks a refusal ends the registration, said.
func TestRegisterRefused(t *testing.T) {
	n, _ := registrar(t, [2]any{401, `{"error":"no"}`})
	Register("token-0123456789abcdef", "", make(chan struct{}))
	if n.Load() != 1 {
		t.Errorf("%d calls", n.Load())
	}
}

// TestRegisterStops checks the registration ends when the Runner stops: while it waits, or before
// it tries ; a controller's address that is not one, and a controller not there.
func TestRegisterStops(t *testing.T) {
	registrar(t, [2]any{500, ``})
	registerFirstWait = time.Hour
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() { Register("token-0123456789abcdef", "", stop); close(done) }()
	time.Sleep(50 * time.Millisecond)
	close(stop)
	<-done
	isStopping = func() bool { return true }
	Register("token-0123456789abcdef", "", make(chan struct{}))
	isStopping = func() bool { return false }
	t.Setenv("CONTROLLER_URL", "ftp://x")
	Register("token-0123456789abcdef", "", make(chan struct{}))
	t.Setenv("CONTROLLER_URL", "http://127.0.0.1:1")
	registerFirstWait = 10 * time.Millisecond
	stop = make(chan struct{})
	go func() { time.Sleep(50 * time.Millisecond); close(stop) }()
	Register("token-0123456789abcdef", "", stop)
	if tokenFingerprint("x")[4] != '-' {
		t.Error("fingerprint")
	}
}
