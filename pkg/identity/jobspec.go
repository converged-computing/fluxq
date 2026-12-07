package identity

import (
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

const (
	jobspecDomain = "fluxq-jobspec-v1"

	// DefaultValidity is how long a signed jobspec may wait to be placed. Past
	// it no site will take the work, whatever the control plane says.
	DefaultValidity = 7 * 24 * time.Hour
	// DefaultMaxAttempts bounds how many times one signature can start a job
	// at one site (retries after a rejection or a lost agent).
	DefaultMaxAttempts = 4
)

// Statement is what a user signs: this jobspec, from me, good until then, to
// be started at most this many times per site.
//
// The limits are part of the signed bytes because the party they restrain is
// the control plane. Without them a compromised control plane could not write
// a job, but it could replay one the user did sign, forever.
type Statement struct {
	V  int    `json:"v"`
	ID string `json:"id"` // random; names this piece of work to every site
	// Principal is the signer's key id. It is inside the signed bytes so a
	// statement cannot be re-attributed.
	Principal   string    `json:"principal"`
	IssuedAt    time.Time `json:"issued_at"`
	NotAfter    time.Time `json:"not_after"`
	MaxAttempts int       `json:"max_attempts"`
	// Sites, when set, names the only clusters allowed to run this. Empty
	// means any site that trusts the signer.
	Sites   []string        `json:"sites,omitempty"`
	Jobspec json.RawMessage `json:"jobspec"`
}

// SignedJobspec is a Statement and its signature. Payload is the exact bytes
// that were signed. They are carried and verified as bytes and only then
// parsed, so no two parties ever have to agree on a canonical JSON form.
type SignedJobspec struct {
	Payload []byte `json:"payload"`
	Sig     []byte `json:"sig"`
}

// SignOptions narrows a statement. The zero value takes the defaults.
type SignOptions struct {
	Validity    time.Duration
	MaxAttempts int
	Sites       []string
	Now         time.Time
}

// SignJobspec signs a jobspec as the holder of priv.
func SignJobspec(priv ed25519.PrivateKey, jobspec []byte, opt SignOptions) (*SignedJobspec, error) {
	if !json.Valid(jobspec) {
		return nil, errors.New("jobspec is not valid JSON")
	}
	now := opt.Now
	if now.IsZero() {
		now = time.Now()
	}
	if opt.Validity <= 0 {
		opt.Validity = DefaultValidity
	}
	if opt.MaxAttempts <= 0 {
		opt.MaxAttempts = DefaultMaxAttempts
	}
	st := Statement{
		V: 1, ID: "st_" + RandomToken(12),
		Principal:   KeyID(priv.Public().(ed25519.PublicKey)),
		IssuedAt:    now.UTC().Truncate(time.Second),
		NotAfter:    now.Add(opt.Validity).UTC().Truncate(time.Second),
		MaxAttempts: opt.MaxAttempts, Sites: opt.Sites,
		Jobspec: json.RawMessage(jobspec),
	}
	payload, err := json.Marshal(st)
	if err != nil {
		return nil, err
	}
	return &SignedJobspec{Payload: payload, Sig: ed25519.Sign(priv, jobspecMessage(payload))}, nil
}

func jobspecMessage(payload []byte) []byte {
	return append([]byte(jobspecDomain+"\n"), payload...)
}

// Verify checks the signature against the keys the CALLER trusts and returns
// the statement. trusted maps key id to key and must come from local
// configuration: a site agent that learned whom to trust from the control
// plane would be trusting the control plane.
//
// It checks the signature, the signer and the validity window. Whether the
// work may run HERE, and how many times it already has, is the caller's check,
// because only the caller knows.
func (s *SignedJobspec) Verify(trusted map[string]ed25519.PublicKey, now time.Time) (Statement, error) {
	var st Statement
	if s == nil || len(s.Payload) == 0 || len(s.Sig) == 0 {
		return st, errors.New("jobspec is not signed")
	}
	// The principal has to be read to find the key, but nothing read here is
	// believed until the signature over these same bytes verifies.
	if err := json.Unmarshal(s.Payload, &st); err != nil {
		return Statement{}, fmt.Errorf("signed jobspec: %w", err)
	}
	pub, ok := trusted[st.Principal]
	if !ok {
		return Statement{}, fmt.Errorf("jobspec is signed by %q, which is not a trusted principal here", st.Principal)
	}
	if !ed25519.Verify(pub, jobspecMessage(s.Payload), s.Sig) {
		return Statement{}, errors.New("jobspec signature does not verify")
	}
	if st.V != 1 || st.ID == "" || len(st.Jobspec) == 0 {
		return Statement{}, errors.New("signed jobspec is malformed")
	}
	if now.After(st.NotAfter) {
		return Statement{}, fmt.Errorf("signed jobspec expired at %s", st.NotAfter.Format(time.RFC3339))
	}
	if st.IssuedAt.After(now.Add(DefaultSkew)) {
		return Statement{}, errors.New("signed jobspec is dated in the future")
	}
	return st, nil
}

// AllowsSite reports whether the statement may run on the named cluster.
func (st Statement) AllowsSite(name string) bool {
	if len(st.Sites) == 0 {
		return true
	}
	for _, s := range st.Sites {
		if s == name {
			return true
		}
	}
	return false
}
