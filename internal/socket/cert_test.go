package socket

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"strings"
	"testing"
	"time"
)

// selfSigned makes a self-signed certificate and its key, as PEM.
//
// Args:
//
//	t: the test.
//
// Returns:
//
//	The certificate and the key.
func selfSigned(t *testing.T) (string, string) {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "runner"}, DNSNames: []string{"localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	k, _ := x509.MarshalECPrivateKey(key)
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})), string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: k}))
}

// TestParseCertBundle checks a certificate file: its certificates only, rewritten ; refused when
// it holds none, too many, one that cannot be read, or is too large.
func TestParseCertBundle(t *testing.T) {
	cert, key := selfSigned(t)
	other, _ := selfSigned(t)
	got, der, err := ParseCertBundle("junk\n" + key + cert + "\n" + other + "-----BEGIN CERTIFICATE-----\nno end")
	if err != nil || strings.Count(got, "BEGIN CERTIFICATE") != 2 || strings.Contains(got, "PRIVATE") || !strings.HasSuffix(got, "-----\n") || len(der) == 0 {
		t.Errorf("bundle %q %v", got, err)
	}
	if fp := CertFingerprint(cert); len(fp) != 9 || fp[4] != '-' {
		t.Errorf("fingerprint %q", fp)
	}
	for text, want := range map[string]string{
		key:                                 "no PEM certificate",
		strings.Repeat(cert, 9):             "more than 8 certificates",
		strings.Repeat("x", CertMaxBytes+1): "larger than 32 KB",
		"-----BEGIN CERTIFICATE-----\n!!!\n-----END CERTIFICATE-----":  "certificate 1 cannot be read",
		"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----": "certificate 1 cannot be read",
	} {
		if _, _, err := ParseCertBundle(text); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%.40q: %v", text, err)
		}
	}
	if CertFingerprint("nothing") != "" {
		t.Error("no certificate, no fingerprint")
	}
}
