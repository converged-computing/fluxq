package identity

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Signed-request headers. The signature covers the method, the host the request
// was sent to, the path and query, a timestamp, a nonce and the body hash,
// under a fixed domain string so a request signature can never be confused
// with a jobspec signature.
//
// The host is signed because a key may be trusted by more than one control
// plane (a test server and a real one). Without it, a server that received a
// request could present it to the other as the key's holder. For that to hold
// the verifying server has to know its own name (Verifier.Hosts): the Host
// header of a replayed request is whatever the replayer wrote.
const (
	HeaderKey       = "X-Fluxq-Key"
	HeaderTimestamp = "X-Fluxq-Timestamp"
	HeaderNonce     = "X-Fluxq-Nonce"
	HeaderSignature = "X-Fluxq-Signature"

	requestDomain = "fluxq-request-v1"

	// DefaultSkew is how far a request's clock may be from the server's. It is
	// also how long a nonce has to be remembered.
	DefaultSkew = 2 * time.Minute

	// Header values are bounded so that what is remembered per request is too.
	maxKeyIDLen = 128
	maxNonceLen = 128
)

func requestMessage(method, host, target, ts, nonce string, body []byte) []byte {
	sum := sha256.Sum256(body)
	return []byte(requestDomain + "\n" + method + "\n" + host + "\n" + target + "\n" + ts + "\n" + nonce + "\n" + hex.EncodeToString(sum[:]))
}

// CanonicalHost is the one spelling of a host[:port] that is signed and
// compared: lower case, without the port when it is the scheme's default.
func CanonicalHost(host, scheme string) string {
	host = strings.ToLower(strings.TrimSpace(host))
	switch scheme {
	case "https":
		host = strings.TrimSuffix(host, ":443")
	case "http":
		host = strings.TrimSuffix(host, ":80")
	}
	return host
}

// PublicHost is CanonicalHost of a URL: the name a server is told it is
// published under. It is empty when the URL has no host.
func PublicHost(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return ""
	}
	return CanonicalHost(u.Host, u.Scheme)
}

// requestHost is the host a client request is addressed to.
func requestHost(req *http.Request) string {
	host := req.Host
	if host == "" {
		host = req.URL.Host
	}
	return CanonicalHost(host, req.URL.Scheme)
}

// servedHost is the host a request arrived for, as far as the request itself
// says. It is the client's word, not the server's.
func servedHost(r *http.Request) string {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	return CanonicalHost(r.Host, scheme)
}

// SignRequest signs req (whose body is exactly body) as keyID.
func SignRequest(req *http.Request, body []byte, keyID string, priv ed25519.PrivateKey, now time.Time) {
	ts := strconv.FormatInt(now.Unix(), 10)
	nonce := RandomToken(16)
	sig := ed25519.Sign(priv, requestMessage(req.Method, requestHost(req), req.URL.RequestURI(), ts, nonce, body))
	req.Header.Set(HeaderKey, keyID)
	req.Header.Set(HeaderTimestamp, ts)
	req.Header.Set(HeaderNonce, nonce)
	req.Header.Set(HeaderSignature, base64.StdEncoding.EncodeToString(sig))
}

// Verifier checks signed requests and remembers nonces so that none is
// accepted twice.
type Verifier struct {
	Skew time.Duration
	Now  func() time.Time
	// Hosts are the names this server is published under (PublicHost of its
	// public URL). When set, a request must have been signed for one of them:
	// one signed for another server is refused whatever its Host header says.
	// When empty the server does not know its own name and can only check the
	// signature against the request's Host header, which does not stop a
	// request that was signed for another server from being replayed here.
	Hosts []string

	mu    sync.Mutex
	seen  map[string]time.Time // key|nonce -> when it stops mattering
	sweep time.Time
}

func (v *Verifier) now() time.Time {
	if v.Now != nil {
		return v.Now()
	}
	return time.Now()
}

func (v *Verifier) skew() time.Duration {
	if v.Skew > 0 {
		return v.Skew
	}
	return DefaultSkew
}

// ErrUnsigned means the request carries no signature at all (as opposed to a
// bad one), so a caller can tell "not logged in" from "forged".
var ErrUnsigned = errors.New("request is not signed")

// Remembered is how many nonces the verifier is holding. Only requests that
// verified are remembered, so this grows with real traffic, not with noise.
func (v *Verifier) Remembered() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.seen)
}

var errBadSignature = errors.New("invalid request signature")

// Precheck is everything Verify can decide from the headers alone: that the
// request is signed at all, that the signature headers are well formed, and
// that its timestamp is current. A server calls it before reading the body,
// so a request that could never verify costs it nothing to refuse.
func (v *Verifier) Precheck(r *http.Request) error {
	_, _, _, _, err := v.headers(r)
	return err
}

func (v *Verifier) headers(r *http.Request) (keyID, ts, nonce string, sig []byte, err error) {
	keyID = r.Header.Get(HeaderKey)
	ts = r.Header.Get(HeaderTimestamp)
	nonce = r.Header.Get(HeaderNonce)
	sigText := r.Header.Get(HeaderSignature)
	bad := errBadSignature
	if keyID == "" && sigText == "" {
		return "", "", "", nil, ErrUnsigned
	}
	if keyID == "" || ts == "" || len(nonce) < 16 || sigText == "" {
		return "", "", "", nil, bad
	}
	if len(keyID) > maxKeyIDLen || len(nonce) > maxNonceLen {
		return "", "", "", nil, bad
	}
	sec, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		return "", "", "", nil, bad
	}
	if d := v.now().Sub(time.Unix(sec, 0)); d > v.skew() || d < -v.skew() {
		return "", "", "", nil, fmt.Errorf("request timestamp is %s from the server clock (limit %s)", d.Round(time.Second), v.skew())
	}
	sig, err = base64.StdEncoding.DecodeString(sigText)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return "", "", "", nil, bad
	}
	return keyID, ts, nonce, sig, nil
}

// Verify checks r against the key that lookup returns for the claimed key id,
// and returns that id. lookup is given the claimed id and decides whether it
// is known; an unknown id fails the same way a bad signature does.
func (v *Verifier) Verify(r *http.Request, body []byte, lookup func(keyID string) (ed25519.PublicKey, bool)) (string, error) {
	keyID, ts, nonce, sig, err := v.headers(r)
	if err != nil {
		return "", err
	}
	bad := errBadSignature
	now := v.now()
	pub, ok := lookup(keyID)
	if !ok {
		return "", bad
	}
	signedFor := func(host string) bool {
		return host != "" && ed25519.Verify(pub, requestMessage(r.Method, host, r.URL.RequestURI(), ts, nonce, body), sig)
	}
	names := v.Hosts
	if len(names) == 0 {
		names = []string{servedHost(r)}
	}
	verified := false
	for _, host := range names {
		if verified = signedFor(host); verified {
			break
		}
	}
	if !verified {
		// The key holder did sign this, for the name in the Host header, and
		// that is not a name this server answers to. Say so: the usual cause
		// is a client using an address other than the public URL.
		if len(v.Hosts) > 0 && signedFor(servedHost(r)) {
			return "", fmt.Errorf("request was signed for %q, but this control plane only accepts requests signed for %s (its public URL)",
				servedHost(r), strings.Join(v.Hosts, ", "))
		}
		return "", bad
	}
	// Only a correctly signed request reaches the nonce table, so it cannot be
	// filled by someone without a key.
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.seen == nil {
		v.seen = map[string]time.Time{}
	}
	if now.After(v.sweep) {
		for k, until := range v.seen {
			if now.After(until) {
				delete(v.seen, k)
			}
		}
		v.sweep = now.Add(v.skew())
	}
	k := keyID + "|" + nonce
	if _, dup := v.seen[k]; dup {
		return "", errors.New("request was already received (replay)")
	}
	v.seen[k] = now.Add(2 * v.skew())
	return keyID, nil
}
