package identity

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func signed(t *testing.T, priv ed25519.PrivateKey, keyID, method, url string, body []byte, at time.Time) *http.Request {
	t.Helper()
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	SignRequest(req, body, keyID, priv, at)
	return req
}

func TestRequestSignature(t *testing.T) {
	pub, priv, _ := GenerateKey()
	_, other, _ := GenerateKey()
	id := KeyID(pub)
	now := time.Now()
	lookup := func(k string) (ed25519.PublicKey, bool) { return pub, k == id }
	body := []byte(`{"a":1}`)
	v := &Verifier{Now: func() time.Time { return now }}

	req := signed(t, priv, id, "POST", "http://x/v1/jobs/submit?a=b", body, now)
	if got, err := v.Verify(req, body, lookup); err != nil || got != id {
		t.Fatalf("a correctly signed request must verify: %q %v", got, err)
	}
	// The very same request again is a replay.
	if _, err := v.Verify(req, body, lookup); err == nil || !strings.Contains(err.Error(), "replay") {
		t.Fatalf("the same request twice must be refused as a replay, got %v", err)
	}

	cases := map[string]func() (*http.Request, []byte){
		"body changed after signing": func() (*http.Request, []byte) {
			return signed(t, priv, id, "POST", "http://x/v1/jobs/submit", body, now), []byte(`{"a":2}`)
		},
		"moved to another path": func() (*http.Request, []byte) {
			r := signed(t, priv, id, "POST", "http://x/v1/jobs/submit", body, now)
			r.URL.Path = "/v1/jobs/cancel"
			return r, body
		},
		"method changed": func() (*http.Request, []byte) {
			r := signed(t, priv, id, "POST", "http://x/v1/jobs", body, now)
			r.Method = "DELETE"
			return r, body
		},
		"signed by a different key": func() (*http.Request, []byte) {
			return signed(t, other, id, "POST", "http://x/v1/jobs/submit", body, now), body
		},
		"captured and sent later": func() (*http.Request, []byte) {
			return signed(t, priv, id, "POST", "http://x/v1/jobs/submit", body, now.Add(-10*time.Minute)), body
		},
		"unknown key id": func() (*http.Request, []byte) {
			return signed(t, priv, "k_nobody", "POST", "http://x/v1/jobs/submit", body, now), body
		},
	}
	for name, mk := range cases {
		r, b := mk()
		if _, err := v.Verify(r, b, lookup); err == nil {
			t.Errorf("%s: must not verify", name)
		}
	}

	plain, _ := http.NewRequest("GET", "http://x/v1/jobs", nil)
	if _, err := v.Verify(plain, nil, lookup); err != ErrUnsigned {
		t.Errorf("a request with no signature must report ErrUnsigned, got %v", err)
	}
}

func TestSignedJobspec(t *testing.T) {
	pub, priv, _ := GenerateKey()
	evilPub, evil, _ := GenerateKey()
	trusted := map[string]ed25519.PublicKey{KeyID(pub): pub}
	now := time.Now()
	js := []byte(`{"version":1,"tasks":[{"command":["hostname"]}]}`)

	s, err := SignJobspec(priv, js, SignOptions{Now: now, Sites: []string{"hazel"}})
	if err != nil {
		t.Fatal(err)
	}
	st, err := s.Verify(trusted, now)
	if err != nil {
		t.Fatalf("a signed jobspec must verify for a site that trusts the signer: %v", err)
	}
	if st.Principal != KeyID(pub) || !bytes.Contains(st.Jobspec, []byte("hostname")) {
		t.Fatalf("statement does not carry what was signed: %+v", st)
	}
	if !st.AllowsSite("hazel") || st.AllowsSite("elsewhere") {
		t.Error("a statement naming sites must allow exactly those")
	}

	// The attack signing exists to stop: whoever relays the work swaps the
	// command and keeps the signature.
	swapped := *s
	swapped.Payload = bytes.Replace(s.Payload, []byte("hostname"), []byte("evilcmd!"), 1)
	if _, err := swapped.Verify(trusted, now); err == nil {
		t.Fatal("a jobspec changed after signing must not verify")
	}
	// Or re-signs it with their own key while claiming the user's identity.
	var forged Statement
	_ = json.Unmarshal(s.Payload, &forged)
	forged.Jobspec = json.RawMessage(`{"version":1,"tasks":[{"command":["evil"]}]}`)
	payload, _ := json.Marshal(forged)
	resigned := SignedJobspec{Payload: payload, Sig: ed25519.Sign(evil, jobspecMessage(payload))}
	if _, err := resigned.Verify(trusted, now); err == nil {
		t.Fatal("a statement claiming the user's key id but signed by another key must not verify")
	}
	// Or signs honestly as themselves, to a site that never heard of them.
	own, _ := SignJobspec(evil, js, SignOptions{Now: now})
	if _, err := own.Verify(trusted, now); err == nil {
		t.Fatal("a signer the site does not list must not verify")
	}
	_ = evilPub

	if _, err := s.Verify(trusted, now.Add(DefaultValidity+time.Hour)); err == nil {
		t.Error("a statement past not_after must not verify")
	}
	var none *SignedJobspec
	if _, err := none.Verify(trusted, now); err == nil {
		t.Error("an absent signature must not verify")
	}
	// A request signature must never pass as a jobspec signature.
	cross := SignedJobspec{Payload: s.Payload, Sig: ed25519.Sign(priv, s.Payload)}
	if _, err := cross.Verify(trusted, now); err == nil {
		t.Error("a signature made without the jobspec domain must not verify")
	}
}

func TestPrivateKeyFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sub", "user.key")
	pub, priv, _ := GenerateKey()
	if err := SavePrivate(path, priv); err != nil {
		t.Fatal(err)
	}
	if err := SavePrivate(path, priv); err == nil {
		t.Error("an existing key must never be overwritten")
	}
	got, err := LoadPrivate(path)
	if err != nil || !bytes.Equal(got.Public().(ed25519.PublicKey), pub) {
		t.Fatalf("key did not round-trip: %v", err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadPrivate(path); err == nil {
		t.Error("a key file other users can read must be refused")
	}
	if p, err := ParsePublic(EncodePublic(pub)); err != nil || !bytes.Equal(p, pub) {
		t.Errorf("public key did not round-trip: %v", err)
	}
}

func TestClientRefusesPlainHTTP(t *testing.T) {
	if err := (ClientOptions{}).CheckURL("http://control.example.org"); err == nil {
		t.Error("plain http must be refused by default")
	}
	if err := (ClientOptions{AllowPlainHTTP: true}).CheckURL("http://control.example.org"); err == nil {
		t.Error("plain http to a remote host must be refused even when allowed for localhost")
	}
	if err := (ClientOptions{AllowPlainHTTP: true}).CheckURL("http://127.0.0.1:8080"); err != nil {
		t.Errorf("plain http to loopback is the one allowed case: %v", err)
	}
	if err := (ClientOptions{}).CheckURL("https://control.example.org"); err != nil {
		t.Errorf("https must be allowed: %v", err)
	}
}
