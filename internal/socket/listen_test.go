package socket

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/coder/websocket"
)

// TestRightToken checks the token: the Runner's, compared whole ; none, another or no Bearer
// refused.
func TestRightToken(t *testing.T) {
	for header, want := range map[string]bool{"Bearer tok-1": true, "Bearer tok-2": false, "Bearer ": false, "tok-1": false, "": false} {
		if rightToken(header, "tok-1") != want {
			t.Errorf("%q", header)
		}
	}
	if rightToken("Bearer x", "") {
		t.Error("no token of its own, none right")
	}
}

// TestListener checks the controller's socket: refused without the right token, else handed to
// the Runner and read until it is gone.
func TestListener(t *testing.T) {
	p := &peer{}
	srv := httptest.NewServer(Listener("token-0123456789abcdef", p))
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	if _, res, err := websocket.Dial(context.Background(), url, &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": {"Bearer wrong"}}}); err == nil || res.StatusCode != http.StatusUnauthorized {
		t.Errorf("a wrong token: %v", err)
	}
	for _, node := range []string{"app-1", ""} {
		h := http.Header{"Authorization": {"Bearer token-0123456789abcdef"}}
		if node != "" {
			h.Set("X-AF-Node", node)
		}
		conn, _, err := websocket.Dial(context.Background(), url, &websocket.DialOptions{HTTPHeader: h})
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.Write(context.Background(), websocket.MessageText, []byte(`{"t":"welcome"}`))
		eventually(t, "a message", func() bool { _, got, _ := p.counts(); return len(got) > 0 })
		_ = conn.Close(websocket.StatusNormalClosure, "bye")
		eventually(t, "a socket let go", func() bool { _, _, d := p.counts(); return d > 0 })
	}
	req := httptest.NewRequest(http.MethodGet, "/rte/v1/socket", nil)
	req.Header.Set("Authorization", "Bearer token-0123456789abcdef")
	rec := httptest.NewRecorder()
	Listener("token-0123456789abcdef", p).ServeHTTP(rec, req)
	if rec.Code == http.StatusSwitchingProtocols {
		t.Error("a request that is no upgrade")
	}
}
