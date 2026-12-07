package identity

import (
	"bytes"
	"crypto/ed25519"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A key trusted by two control planes must not let one of them act as the
// key's holder at the other: the host a request was sent to is signed, and a
// server that knows its own name accepts requests signed for that name only.
func TestRequestIsBoundToTheHostItWasSentTo(t *testing.T) {
	pub, priv, _ := GenerateKey()
	id := KeyID(pub)
	now := time.Now()
	lookup := func(k string) (ed25519.PublicKey, bool) { return pub, k == id }
	body := []byte(`{"cluster":"hazel"}`)
	clock := func() time.Time { return now }
	prod := func() *Verifier {
		return &Verifier{Now: clock, Hosts: []string{PublicHost("https://prod.example.org")}}
	}

	// The owner sends a request to staging. Staging (or whoever holds it now)
	// presents it, unchanged, to production: Host header and all.
	req := signed(t, priv, id, "POST", "https://staging.example.org/v1/agents/enroll", body, now)
	if _, err := prod().Verify(req, body, lookup); err == nil {
		t.Fatal("a request signed for another server must be refused, whatever its Host header says")
	} else if !strings.Contains(err.Error(), "staging.example.org") || !strings.Contains(err.Error(), "prod.example.org") {
		t.Errorf("the refusal must name both hosts so a misconfigured client can be fixed: %v", err)
	}
	// Rewriting the Host header to production's name does not help: it is
	// not what was signed.
	req = signed(t, priv, id, "POST", "https://staging.example.org/v1/agents/enroll", body, now)
	req.Host = "prod.example.org"
	if _, err := prod().Verify(req, body, lookup); err == nil {
		t.Fatal("a request signed for staging must not verify at production under a rewritten Host header")
	}
	// A server that was never told its name can only go by the Host header,
	// and so cannot refuse the replay. This is why serve warns without
	// --public-url.
	req = signed(t, priv, id, "POST", "https://staging.example.org/v1/agents/enroll", body, now)
	if _, err := (&Verifier{Now: clock}).Verify(req, body, lookup); err != nil {
		t.Fatalf("with no configured name the Host header is all there is: %v", err)
	}
	req.Host = "prod.example.org"
	req.Header.Set(HeaderNonce, RandomToken(16))
	if _, err := (&Verifier{Now: clock}).Verify(req, body, lookup); err == nil {
		t.Error("even then, a Host header that is not what was signed must not verify")
	}

	// The real thing: signed for production, and accepted there even when a
	// proxy in front has rewritten the Host header to an internal address.
	req = signed(t, priv, id, "POST", "https://prod.example.org/v1/agents/enroll", body, now)
	req.Host = "10.0.0.7:8080"
	if _, err := prod().Verify(req, body, lookup); err != nil {
		t.Errorf("a request signed for the public host must verify behind a proxy: %v", err)
	}

	// One spelling: case and a default port do not matter, another port does.
	for url, want := range map[string]bool{
		"https://PROD.Example.org/v1/jobs":      true,
		"https://prod.example.org:443/v1/jobs":  true,
		"https://prod.example.org:8443/v1/jobs": false,
		"http://prod.example.org:443/v1/jobs":   false,
	} {
		req := signed(t, priv, id, "GET", url, nil, now)
		if _, err := prod().Verify(req, nil, lookup); (err == nil) != want {
			t.Errorf("%s at https://prod.example.org: verified=%v, want %v (%v)", url, err == nil, want, err)
		}
	}
	for raw, want := range map[string]string{
		"https://Control.Example.org:443/x": "control.example.org",
		"https://control.example.org:8443":  "control.example.org:8443",
		"http://127.0.0.1:80":               "127.0.0.1",
		"http://127.0.0.1:8099/":            "127.0.0.1:8099",
		"":                                  "",
		"not a url":                         "",
	} {
		if got := PublicHost(raw); got != want {
			t.Errorf("PublicHost(%q) = %q, want %q", raw, got, want)
		}
	}
}

// What is remembered per request (key id and nonce) is bounded.
func TestOversizedSignatureHeadersAreRefused(t *testing.T) {
	pub, priv, _ := GenerateKey()
	id := KeyID(pub)
	now := time.Now()
	v := &Verifier{Now: func() time.Time { return now }}
	lookup := func(string) (ed25519.PublicKey, bool) { return pub, true }

	req := signed(t, priv, id, "GET", "http://x/v1/jobs", nil, now)
	req.Header.Set(HeaderNonce, strings.Repeat("n", 4096))
	if _, err := v.Verify(req, nil, lookup); err == nil {
		t.Error("an oversized nonce must be refused")
	}
	req = signed(t, priv, strings.Repeat("k", 4096), "GET", "http://x/v1/jobs", nil, now)
	if _, err := v.Verify(req, nil, lookup); err == nil {
		t.Error("an oversized key id must be refused")
	}
	req = signed(t, priv, id, "GET", "http://x/v1/jobs", nil, now)
	req.Header.Set(HeaderNonce, "short")
	if _, err := v.Verify(req, nil, lookup); err == nil {
		t.Error("a short nonce must be refused")
	}
	req = signed(t, priv, id, "GET", "http://x/v1/jobs", nil, now)
	req.Header.Set(HeaderSignature, "not base64 !!")
	if _, err := v.Verify(req, nil, lookup); err == nil {
		t.Error("a signature that is not base64 must be refused")
	}
	req = signed(t, priv, id, "GET", "http://x/v1/jobs", nil, now)
	req.Header.Set(HeaderTimestamp, "yesterday")
	if _, err := v.Verify(req, nil, lookup); err == nil {
		t.Error("a timestamp that is not a number must be refused")
	}
}

// A nonce is forgotten once its timestamp could no longer pass anyway, so the
// table does not grow without bound.
func TestNoncesAreForgottenAfterTheSkewWindow(t *testing.T) {
	pub, priv, _ := GenerateKey()
	id := KeyID(pub)
	now := time.Now()
	v := &Verifier{Now: func() time.Time { return now }, Skew: time.Minute}
	lookup := func(string) (ed25519.PublicKey, bool) { return pub, true }
	for i := 0; i < 5; i++ {
		req := signed(t, priv, id, "GET", "http://x/v1/jobs", nil, now)
		if _, err := v.Verify(req, nil, lookup); err != nil {
			t.Fatal(err)
		}
	}
	if len(v.seen) != 5 {
		t.Fatalf("want 5 nonces remembered, got %d", len(v.seen))
	}
	now = now.Add(10 * time.Minute)
	req := signed(t, priv, id, "GET", "http://x/v1/jobs", nil, now)
	if _, err := v.Verify(req, nil, lookup); err != nil {
		t.Fatal(err)
	}
	if len(v.seen) != 1 {
		t.Errorf("old nonces must be swept; %d remembered", len(v.seen))
	}
}

// ParsePublic is given text that arrived over the network. It must never treat
// that text as a path.
func TestParsePublicNeverReadsAFile(t *testing.T) {
	pub, _, _ := GenerateKey()
	path := filepath.Join(t.TempDir(), "owner.pub")
	if err := os.WriteFile(path, []byte(EncodePublic(pub)+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ParsePublic(path); err == nil {
		t.Fatal("ParsePublic must not read a key from a path")
	}
	got, err := ParsePublicOrFile(path)
	if err != nil || !bytes.Equal(got, pub) {
		t.Fatalf("ParsePublicOrFile must read a key file: %v", err)
	}
	if got, err := ParsePublicOrFile("  " + EncodePublic(pub) + "\n"); err != nil || !bytes.Equal(got, pub) {
		t.Errorf("ParsePublicOrFile must take the key text itself: %v", err)
	}

	// Only a small regular file is read: not a device, not a directory, not
	// something large.
	for _, p := range []string{"/dev/zero", t.TempDir(), filepath.Join(t.TempDir(), "missing")} {
		if _, err := ParsePublicOrFile(p); err == nil {
			t.Errorf("%s must not be read as a key", p)
		}
	}
	big := filepath.Join(t.TempDir(), "big")
	if err := os.WriteFile(big, bytes.Repeat([]byte("x"), maxKeyFile+1), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ParsePublicOrFile(big); err == nil {
		t.Error("an oversized file must not be read as a key")
	}

	for _, s := range []string{"", "ed25519:", "ed25519:!!!", "ed25519:AAAA", "rsa:AAAA"} {
		if _, err := ParsePublic(s); err == nil {
			t.Errorf("%q must not parse as a public key", s)
		}
	}
}

func TestDamagedPrivateKeyFilesAreRefused(t *testing.T) {
	dir := t.TempDir()
	for name, content := range map[string]string{
		"wrong-kind": "ed25519:AAAA\n",
		"bad-base64": privPrefix + "!!!\n",
		"short-seed": privPrefix + "AAAA\n",
	} {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadPrivate(path); err == nil {
			t.Errorf("%s: must not load", name)
		}
	}
	if _, err := LoadPrivate(filepath.Join(dir, "missing")); err == nil {
		t.Error("a missing key file must not load")
	}
}

func TestTokens(t *testing.T) {
	a, b := RandomToken(32), RandomToken(32)
	if a == b || len(a) < 40 {
		t.Fatalf("tokens must be long and distinct: %q %q", a, b)
	}
	if HashToken(a) == HashToken(b) || HashToken(a) != HashToken(a) || strings.Contains(HashToken(a), a) {
		t.Error("a token hash must be stable, distinct per token, and not contain the token")
	}
}

// tlsServer serves over TLS with a pair made by EnsureSelfSigned, as
// `serve --tls-auto` does.
func tlsServer(t *testing.T, h http.Handler) (srv *httptest.Server, certFile string) {
	t.Helper()
	certFile, keyFile, err := EnsureSelfSigned(filepath.Join(t.TempDir(), "tls"), []string{"control.example.org", "10.1.2.3"})
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	srv = httptest.NewUnstartedServer(h)
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{pair}}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv, certFile
}

func get(t *testing.T, opt ClientOptions, url string) (*http.Response, error) {
	t.Helper()
	c, err := opt.HTTPClient(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Get(url)
	if err == nil {
		resp.Body.Close()
	}
	return resp, err
}

func TestSelfSignedPairIsMadeOnceAndKeptPrivate(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "tls")
	cert, key, err := EnsureSelfSigned(dir, []string{"control.example.org"})
	if err != nil {
		t.Fatal(err)
	}
	pin, err := PinOfFile(cert)
	if err != nil || !strings.HasPrefix(pin, "sha256:") {
		t.Fatalf("pin of a new certificate: %q %v", pin, err)
	}
	if info, err := os.Stat(key); err != nil || info.Mode().Perm()&0o077 != 0 {
		t.Errorf("the TLS private key must be readable by its owner only: %v %v", info.Mode().Perm(), err)
	}
	// A restart must present the same key, or every agent's pin would break.
	cert2, _, err := EnsureSelfSigned(dir, []string{"another.example.org"})
	if err != nil {
		t.Fatal(err)
	}
	if again, _ := PinOfFile(cert2); again != pin {
		t.Errorf("the pair must be reused across restarts: pin %s became %s", pin, again)
	}

	bad := filepath.Join(t.TempDir(), "not-a-cert.pem")
	_ = os.WriteFile(bad, []byte("hello"), 0o644)
	if _, err := PinOfFile(bad); err == nil {
		t.Error("a file with no certificate has no pin")
	}
	if _, err := PinOfFile(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Error("a missing file has no pin")
	}
}

// The pin is the whole of an agent's trust in the control plane's address: it
// must accept exactly the pinned key.
func TestPinnedClientTalksOnlyToThePinnedKey(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	srv, certFile := tlsServer(t, ok)
	pin, err := PinOfFile(certFile)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := get(t, ClientOptions{Pin: pin}, srv.URL); err != nil {
		t.Fatalf("the pinned server must be reachable: %v", err)
	}
	// Another server, with a certificate of its own: an impostor or a proxy.
	other, _ := tlsServer(t, ok)
	if _, err := get(t, ClientOptions{Pin: pin}, other.URL); err == nil || !strings.Contains(err.Error(), "pinned") {
		t.Fatalf("a server with a different key must be refused, got %v", err)
	}
	// With neither a pin nor a CA, a self-signed server is not trusted.
	if _, err := get(t, ClientOptions{}, srv.URL); err == nil {
		t.Fatal("a self-signed server must be refused without a pin")
	}
	// Trusting the certificate as a CA bundle also works, and only for it.
	if _, err := get(t, ClientOptions{CAFile: certFile}, srv.URL); err != nil {
		t.Fatalf("the server must verify against its own certificate as CA: %v", err)
	}
	if _, err := get(t, ClientOptions{CAFile: certFile}, other.URL); err == nil {
		t.Fatal("a CA bundle must not cover another server's certificate")
	}

	if _, err := (ClientOptions{CAFile: filepath.Join(t.TempDir(), "missing")}).HTTPClient(time.Second); err == nil {
		t.Error("a missing CA file must be an error")
	}
	empty := filepath.Join(t.TempDir(), "empty.pem")
	_ = os.WriteFile(empty, []byte("no certificates here"), 0o644)
	if _, err := (ClientOptions{CAFile: empty}).HTTPClient(time.Second); err == nil {
		t.Error("a CA file with no certificates must be an error")
	}
}

// The pin must also hold on a resumed TLS session, where the certificate chain
// is not sent again.
func TestPinHoldsOnAResumedSession(t *testing.T) {
	srv, certFile := tlsServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	pin, _ := PinOfFile(certFile)
	c, err := ClientOptions{Pin: pin}.HTTPClient(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	tr := c.Transport.(*http.Transport)
	if tr.TLSClientConfig.VerifyConnection == nil {
		t.Fatal("the pin must be checked in VerifyConnection, which also runs on resumption")
	}
	tr.TLSClientConfig.ClientSessionCache = tls.NewLRUClientSessionCache(4)
	resumed := false
	check := tr.TLSClientConfig.VerifyConnection
	tr.TLSClientConfig.VerifyConnection = func(cs tls.ConnectionState) error {
		resumed = resumed || cs.DidResume
		return check(cs)
	}
	for i := 0; i < 3; i++ {
		resp, err := c.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		tr.CloseIdleConnections() // force a new connection, which may resume
	}
	if !resumed {
		t.Skip("the TLS stack did not resume a session; nothing to check")
	}
}

// A signed request must not be carried somewhere else by a redirect.
func TestClientDoesNotFollowRedirects(t *testing.T) {
	reached := false
	elsewhere := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { reached = true }))
	defer elsewhere.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, elsewhere.URL+"/v1/agents/register", http.StatusTemporaryRedirect)
	}))
	defer srv.Close()

	c, err := ClientOptions{AllowPlainHTTP: true}.HTTPClient(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Post(srv.URL+"/v1/agents/register", "application/json", strings.NewReader(`{"token":"secret"}`))
	if err == nil {
		resp.Body.Close()
		t.Fatal("a redirect must be an error, not followed")
	}
	if reached {
		t.Fatal("the request was sent on to the redirect target")
	}
}

func TestCheckURLRefusesWhatItCannotSecure(t *testing.T) {
	for _, raw := range []string{"ftp://control.example.org", "control.example.org:8080", "://bad"} {
		if err := (ClientOptions{AllowPlainHTTP: true}).CheckURL(raw); err == nil {
			t.Errorf("%q must be refused", raw)
		}
	}
	for _, raw := range []string{"http://localhost:8080", "http://[::1]:8080"} {
		if err := (ClientOptions{AllowPlainHTTP: true}).CheckURL(raw); err != nil {
			t.Errorf("%q is loopback and must be allowed: %v", raw, err)
		}
	}
}

func TestSignedJobspecLimits(t *testing.T) {
	pub, priv, _ := GenerateKey()
	trusted := map[string]ed25519.PublicKey{KeyID(pub): pub}
	now := time.Now()

	if _, err := SignJobspec(priv, []byte("not json"), SignOptions{}); err == nil {
		t.Error("something that is not JSON must not be signed")
	}
	s, err := SignJobspec(priv, []byte(`{"version":1}`), SignOptions{Now: now, Validity: time.Hour, MaxAttempts: 2})
	if err != nil {
		t.Fatal(err)
	}
	st, err := s.Verify(trusted, now)
	if err != nil {
		t.Fatal(err)
	}
	if st.MaxAttempts != 2 || st.NotAfter.Sub(st.IssuedAt) != time.Hour {
		t.Errorf("the limits asked for must be the limits signed: %+v", st)
	}
	if !st.AllowsSite("anywhere") {
		t.Error("a statement naming no site allows any site that trusts the signer")
	}
	// Defaults are filled in, never left open.
	d, _ := SignJobspec(priv, []byte(`{}`), SignOptions{Now: now})
	ds, _ := d.Verify(trusted, now)
	if ds.MaxAttempts != DefaultMaxAttempts || ds.NotAfter.Sub(ds.IssuedAt) != DefaultValidity {
		t.Errorf("defaults not applied: %+v", ds)
	}
	// Dated in the future: a signer's clock that far off is not believed.
	if _, err := s.Verify(trusted, now.Add(-time.Hour)); err == nil {
		t.Error("a statement issued in the future must not verify")
	}
	// Signed bytes that are not a statement at all.
	junk := SignedJobspec{Payload: []byte("[]"), Sig: []byte("x")}
	if _, err := junk.Verify(trusted, now); err == nil {
		t.Error("a payload that is not a statement must not verify")
	}
}
