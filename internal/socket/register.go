package socket

// An inbound Runner's registration: one call that makes the controller know it and dial it, as
// the controller's own Runner makes it (server/src/rte/socket/rte-socket.js registerInbound).

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ansibleforms/runner/internal/logger"
	"github.com/ansibleforms/runner/internal/settings"
)

// What the tests shorten: the first wait before trying again, and the longest.
var (
	registerFirstWait = 2 * time.Second
	registerMaxWait   = time.Minute
)

// RegisterURL is the controller's registration address: its address, its base path kept.
//
// Args:
//
//	controller: the controller's address (CONTROLLER_URL).
//
// Returns:
//
//	The address.
//
// Errors:
//
//	When the controller's address is not one.
func RegisterURL(controller string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(controller))
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return "", fmt.Errorf("CONTROLLER_URL must be an http or https address, not %s", controller)
	}
	return u.Scheme + "://" + u.Host + strings.TrimRight(u.Path, "/") + "/api/v2/rte/register", nil
}

// registration is the controller's answer.
type registration struct {
	Runner  string `json:"runner"`
	URI     string `json:"uri"`
	Pending bool   `json:"pending"`
	Error   string `json:"error"`
}

// Register tells the controller this inbound Runner is here: its address, and its certificate
// when it serves https. Tried again, 2 seconds later and twice as long each time up to a minute,
// while the controller cannot be reached, answers 5xx or 429 ; a refusal ends it.
//
// Args:
//
//	token: RTE_TOKEN.
//	cert: its certificate, sent so the controller pins it ; empty for none.
//	stop: closed when the Runner stops.
func Register(token, cert string, stop <-chan struct{}) {
	target, err := RegisterURL(settings.ControllerURL())
	if err != nil {
		logger.Error("Runner: registration: %v", err)
		return
	}
	u, _ := url.Parse(target)
	proxy := proxyURL(u.Hostname())
	client := &http.Client{Timeout: 15 * time.Second, Transport: &http.Transport{TLSClientConfig: tlsConfig(), Proxy: func(*http.Request) (*url.URL, error) { return proxy, nil }}}
	body := map[string]any{"mode": "inbound", "url": settings.URL()}
	if cert != "" {
		body["cert"] = cert
	}
	data, _ := json.Marshal(body)
	name := settings.Name()
	wait := registerFirstWait
	for {
		if isStopping() {
			return
		}
		req, _ := http.NewRequest(http.MethodPost, target, bytes.NewReader(data))
		req.Header = RunnerHeaders(token)
		req.Header.Set("Content-Type", "application/json")
		res, err := client.Do(req)
		why := ""
		status := 0
		if err != nil {
			why = Scrub(err.Error(), []string{token, settings.JoinToken()})
		} else {
			status = res.StatusCode
			raw, _ := io.ReadAll(io.LimitReader(res.Body, 64*1024))
			res.Body.Close()
			var answer registration
			_ = json.Unmarshal(raw, &answer)
			if status < 300 {
				if answer.Pending {
					logger.Warning("Runner '%s': asked to join as inbound runner '%s': the controller dials it once an admin approves it under Connections > Runners (fingerprint %s)", name, answer.Runner, tokenFingerprint(token))
				} else {
					logger.Notice("Runner '%s': registered with the controller as inbound runner '%s' at %s: the controller dials it from now on", name, answer.Runner, answer.URI)
				}
				return
			}
			why = answer.Error
			if why == "" {
				why = fmt.Sprintf("Request failed with status code %d", status)
			}
			if status < 500 && status != http.StatusTooManyRequests {
				logger.Error("Runner '%s': the controller refused the registration (%d): %s", name, status, why)
				return
			}
		}
		logger.Warning("Runner '%s': could not register with the controller yet (%s), trying again in %d seconds", name, why, int(wait.Seconds()))
		select {
		case <-stop:
			return
		case <-time.After(wait):
		}
		wait = min(wait*2, registerMaxWait)
	}
}

// tokenFingerprint is a token's fingerprint, as the controller shows it.
//
// Args:
//
//	token: the token.
//
// Returns:
//
//	abcd-ef12.
func tokenFingerprint(token string) string {
	h := sha256Hex(token)
	return h[:4] + "-" + h[4:8]
}
