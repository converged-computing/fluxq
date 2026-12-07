package identity

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

// Pin is the SHA-256 of a certificate's public key. An agent that pins the
// control plane talks only to the holder of that key: a proxy or a mis-issued
// certificate from a public CA does not pass.
func Pin(cert *x509.Certificate) string {
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return "sha256:" + base64.StdEncoding.EncodeToString(sum[:])
}

// PinOfFile returns the pin of the first certificate in a PEM file.
func PinOfFile(certFile string) (string, error) {
	blob, err := os.ReadFile(certFile)
	if err != nil {
		return "", err
	}
	block, _ := pem.Decode(blob)
	if block == nil {
		return "", fmt.Errorf("%s: no PEM certificate", certFile)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return "", err
	}
	return Pin(cert), nil
}

// ClientOptions say how a client decides the server is the right one.
type ClientOptions struct {
	Pin    string // "sha256:..."; the server's key must be exactly this
	CAFile string // or: trust this CA bundle instead of the system roots
	// AllowPlainHTTP permits http:// to a loopback address only. It exists for
	// tests and a laptop demo.
	AllowPlainHTTP bool
}

// CheckURL refuses a server URL the options do not allow.
func (o ClientOptions) CheckURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return err
	}
	switch u.Scheme {
	case "https":
		return nil
	case "http":
		if !o.AllowPlainHTTP {
			return errors.New("refusing plain http: the control plane must be reached over https")
		}
		if ip := net.ParseIP(u.Hostname()); u.Hostname() == "localhost" || (ip != nil && ip.IsLoopback()) {
			return nil
		}
		return errors.New("plain http is only allowed to localhost")
	}
	return fmt.Errorf("unsupported URL scheme %q", u.Scheme)
}

// HTTPClient builds a client that enforces the options.
func (o ClientOptions) HTTPClient(timeout time.Duration) (*http.Client, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	switch {
	case o.Pin != "":
		want := o.Pin
		// Chain verification is replaced, not removed: the pin names one key,
		// which is stricter than any CA. A self-signed control plane is fine.
		// VerifyConnection is used because, unlike VerifyPeerCertificate, it
		// also runs when a TLS session is resumed.
		cfg.InsecureSkipVerify = true
		cfg.VerifyConnection = func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 {
				return errors.New("server sent no certificate")
			}
			if got := Pin(cs.PeerCertificates[0]); got != want {
				return fmt.Errorf("server key %s does not match the pinned key %s", got, want)
			}
			return nil
		}
	case o.CAFile != "":
		blob, err := os.ReadFile(o.CAFile)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(blob) {
			return nil, fmt.Errorf("%s: no certificates", o.CAFile)
		}
		cfg.RootCAs = pool
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig = cfg
	return &http.Client{Transport: tr, Timeout: timeout, CheckRedirect: noRedirect}, nil
}

// noRedirect refuses to follow a redirect. The control plane never sends one,
// and following one would carry a signed request, and whatever the answer
// holds, to a place the caller did not name.
func noRedirect(req *http.Request, _ []*http.Request) error {
	return fmt.Errorf("refusing to follow a redirect to %s", req.URL.Redacted())
}

// EnsureSelfSigned returns the certificate and key files in dir, creating a
// self-signed pair on first use. Agents pin the key, so no CA is needed; the
// names only have to cover how the server is addressed.
func EnsureSelfSigned(dir string, hosts []string) (certFile, keyFile string, err error) {
	certFile, keyFile = filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	if _, e1 := os.Stat(certFile); e1 == nil {
		if _, e2 := os.Stat(keyFile); e2 == nil {
			return certFile, keyFile, nil
		}
	}
	if err = os.MkdirAll(dir, 0o700); err != nil {
		return
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return
	}
	serial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 126))
	tpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "fluxq control plane"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().AddDate(5, 0, 0),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	for _, h := range append([]string{"localhost", "127.0.0.1"}, hosts...) {
		if ip := net.ParseIP(h); ip != nil {
			tpl.IPAddresses = append(tpl.IPAddresses, ip)
		} else if h != "" {
			tpl.DNSNames = append(tpl.DNSNames, h)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		return
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return
	}
	if err = os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil {
		return
	}
	err = os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600)
	return
}
