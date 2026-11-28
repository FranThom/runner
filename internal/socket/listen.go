package socket

// An inbound Runner's socket: the controller dials it at /rte/v1/socket with the Runner's token
// (server/src/rte/socket/rte-socket.js) ; a newer socket replaces an older one (the controller
// node holding the Runner's lease changed).

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"net/http"
	"strings"

	"github.com/coder/websocket"

	"github.com/ansibleforms/runner/internal/logger"
)

// RunnerSocketPath is where an inbound Runner takes the controller's socket.
const RunnerSocketPath = "/rte/v1/socket"

// sha256Hex is a text's SHA-256 in hexadecimal.
//
// Args:
//
//	s: the text.
//
// Returns:
//
//	The digest.
func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// rightToken tells whether a request carries the Runner's token, compared in constant time ;
// an empty one never is.
//
// Args:
//
//	header: the Authorization header.
//	token: RTE_TOKEN.
//
// Returns:
//
//	True when it does.
func rightToken(header, token string) bool {
	given, ok := strings.CutPrefix(header, "Bearer ")
	if !ok || given == "" || token == "" {
		return false
	}
	// compared as digests : as long, whatever was given
	a, b := sha256.Sum256([]byte(given)), sha256.Sum256([]byte(token))
	return subtle.ConstantTimeCompare(a[:], b[:]) == 1
}

// Listener takes the controller's socket: the Runner's token checked, the socket handed to the
// Runner and read until it is gone.
//
// Args:
//
//	token: RTE_TOKEN.
//	peer: the Runner.
//
// Returns:
//
//	The handler of RunnerSocketPath.
func Listener(token string, peer Peer) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !rightToken(r.Header.Get("Authorization"), token) {
			logger.Warning("Runner: refused a socket without the right token from %s", r.RemoteAddr)
			w.Header().Set("Connection", "close")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		from := r.Header.Get("X-AF-Node")
		if from == "" {
			from = r.RemoteAddr
		}
		s := NewSession(conn, "app "+from)
		peer.Attach(s)
		defer peer.Detach(s)
		s.Run(func(msg Message) { peer.Handle(s, msg) })
	})
}
