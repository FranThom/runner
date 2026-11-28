package socket

// An inbound Runner's certificate, as it sends it to the controller when it registers: the
// controller then dials it pinned to that certificate (server/src/rte/socket/protocol.js).

import (
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"strings"
)

// The largest certificate file taken (a leaf and its chain fit well under it), and the most
// certificates in it.
const (
	CertMaxBytes  = 32 * 1024
	certMaxBlocks = 8
)

// ParseCertBundle reads a certificate file: its certificates, each one checked, written again
// alone (no key, no other block).
//
// Args:
//
//	text: the file.
//
// Returns:
//
//	The certificates as PEM, one after the other, and the first one's DER.
//
// Errors:
//
//	When it is too large, holds no certificate or too many, or one cannot be read.
func ParseCertBundle(text string) (string, []byte, error) {
	if len(text) > CertMaxBytes {
		return "", nil, fmt.Errorf("the certificate is larger than %d KB", CertMaxBytes/1024)
	}
	const begin, end = "-----BEGIN CERTIFICATE-----", "-----END CERTIFICATE-----"
	var blocks []string
	for at := strings.Index(text, begin); at != -1; {
		stop := strings.Index(text[at+len(begin):], end)
		if stop == -1 {
			break
		}
		stop += at + len(begin) + len(end)
		blocks = append(blocks, text[at:stop])
		next := strings.Index(text[stop:], begin)
		if next == -1 {
			break
		}
		at = stop + next
	}
	if len(blocks) == 0 {
		return "", nil, errors.New("no PEM certificate (-----BEGIN CERTIFICATE-----) in it")
	}
	if len(blocks) > certMaxBlocks {
		return "", nil, fmt.Errorf("more than %d certificates in it", certMaxBlocks)
	}
	var out []string
	var first []byte
	for i, b := range blocks {
		block, _ := pem.Decode([]byte(b))
		var err error
		if block == nil {
			err = errors.New("not PEM")
		} else {
			_, err = x509.ParseCertificate(block.Bytes)
		}
		if err != nil {
			return "", nil, fmt.Errorf("certificate %d cannot be read: %v", i+1, err)
		}
		if first == nil {
			first = block.Bytes
		}
		out = append(out, strings.TrimSpace(string(pem.EncodeToMemory(block))))
	}
	return strings.Join(out, "\n") + "\n", first, nil
}

// CertFingerprint is a certificate's fingerprint, as the controller shows it on the Runner waiting
// for approval: the first 8 hexadecimal digits of its SHA-256, as abcd-ef12.
//
// Args:
//
//	text: the certificate file.
//
// Returns:
//
//	The fingerprint, empty when it is no certificate.
func CertFingerprint(text string) string {
	_, der, err := ParseCertBundle(text)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(der)
	h := hex.EncodeToString(sum[:4])
	return h[:4] + "-" + h[4:]
}
