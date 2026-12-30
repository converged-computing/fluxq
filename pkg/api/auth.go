package api

import (
	"bytes"
	"compress/gzip"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/converged-computing/fluxq/pkg/agentlink"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/manager"
	"github.com/converged-computing/fluxq/pkg/protocol"
)

// Auth turns on hardened mode. With it set, every endpoint needs a request
// signed by an owner key, except the two an agent uses (which need the agent's
// own key) and the health check. Without it the server is the open prototype
// it always was, and refuses to host site agents at all.
//
// One owner holds the control plane today. Owners is a set, and every agent
// and job records which key it came from, so several owners with separate
// resources is a policy change later and not a new protocol.
type Auth struct {
	Owners   map[string]ed25519.PublicKey // key id -> key
	Verifier *identity.Verifier
}

// NewAuth trusts the given owner keys. Set Verifier.Hosts to the name the
// server is published under (identity.PublicHost): only then is a request
// signed for another server refused here.
func NewAuth(owners ...ed25519.PublicKey) *Auth {
	a := &Auth{Owners: map[string]ed25519.PublicKey{}, Verifier: &identity.Verifier{}}
	for _, pub := range owners {
		a.Owners[identity.KeyID(pub)] = pub
	}
	return a
}

// maxBody bounds a request from a caller whose key is already known. A
// resource graph is the largest thing sent.
const maxBody = 64 << 20

// maxPlain bounds what a compressed body from a known agent may open to.
const maxPlain = 256 << 20

// maxRegisterBody bounds the one request that arrives before its sender is
// known: an agent registering. It carries a token and a key, nothing large.
const maxRegisterBody = 64 << 10

// readBody takes the whole body (the signature covers it), up to limit bytes,
// and puts it back for the handler.
func readBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, bool) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		http.Error(w, "request body too large or unreadable", http.StatusRequestEntityTooLarge)
		return nil, false
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	return body, true
}

// owner wraps a handler so only a signed owner request reaches it. In open
// mode it is the identity function.
func (s *Server) owner(h http.HandlerFunc) http.HandlerFunc {
	if s.Auth == nil {
		return h
	}
	lookup := func(id string) (ed25519.PublicKey, bool) {
		pub, ok := s.Auth.Owners[id]
		return pub, ok
	}
	return func(w http.ResponseWriter, r *http.Request) {
		// Nothing is read from a caller who does not at least name an owner
		// key: a body can be large, and the signature check needs all of it.
		claimed := r.Header.Get(identity.HeaderKey)
		if claimed == "" && r.Header.Get(identity.HeaderSignature) == "" {
			http.Error(w, "this control plane requires signed requests (set $FLUXQ_KEY to your user key)", http.StatusUnauthorized)
			return
		}
		if _, known := lookup(claimed); !known {
			http.Error(w, "invalid request signature", http.StatusUnauthorized)
			return
		}
		// A key id is not a secret, so naming one is not enough either: the
		// signature headers must be whole and the timestamp current.
		if err := s.Auth.Verifier.Precheck(r); err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		body, ok := readBody(w, r, maxBody)
		if !ok {
			return
		}
		keyID, err := s.Auth.Verifier.Verify(r, body, lookup)
		if err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		r.Header.Set(principalHeader, keyID)
		h(w, r)
	}
}

// principalHeader carries the verified key id to the handler. It is set only
// after verification, and any value a client sent is overwritten or removed.
const principalHeader = "X-Fluxq-Verified-Principal"

func principal(r *http.Request) string { return r.Header.Get(principalHeader) }

// ---- signed submit ----

// submitSigned is submit in hardened mode: the body is a jobspec the owner
// signed. The signature is checked here so a bad one is refused at the door,
// but this check protects the queue, not the sites: every site agent verifies
// the same signature again against its own list of principals.
func (s *Server) submitSigned(w http.ResponseWriter, r *http.Request) {
	var signed identity.SignedJobspec
	if err := json.NewDecoder(r.Body).Decode(&signed); err != nil || len(signed.Payload) == 0 {
		http.Error(w, "this control plane accepts only signed jobspecs (fluxq submit signs with $FLUXQ_KEY)", http.StatusBadRequest)
		return
	}
	st, err := signed.Verify(s.Auth.Owners, time.Now())
	if err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	var js jobspec.Jobspec
	if err := json.Unmarshal(st.Jobspec, &js); err != nil {
		http.Error(w, "jobspec: "+err.Error(), http.StatusBadRequest)
		return
	}
	id, err := s.M.SubmitSigned(&signed, st.ID, st.Sites, js)
	if errors.Is(err, manager.ErrDuplicate) {
		http.Error(w, err.Error()+" as "+id, http.StatusConflict)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, map[string]string{"id": id, "statement": st.ID, "principal": st.Principal})
}

// ---- agents ----

type EnrollResponse struct {
	// Token is shown once. It carries the server URL, its TLS pin and the
	// single-use secret; the server keeps only a hash of the secret.
	Token     string    `json:"token"`
	Cluster   string    `json:"cluster"`
	ExpiresAt time.Time `json:"expires_at"`
}

func (s *Server) enroll(w http.ResponseWriter, r *http.Request) {
	var req struct {
		agentlink.EnrollRequest
		TTLSeconds int `json:"ttl_s"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	req.TTL = time.Duration(req.TTLSeconds) * time.Second
	secret, expires, err := s.Link.Enroll(req.EnrollRequest, principal(r))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	url := s.PublicURL
	if url == "" {
		scheme := "http"
		if r.TLS != nil {
			scheme = "https"
		}
		url = scheme + "://" + r.Host
	}
	w.WriteHeader(http.StatusCreated)
	writeJSON(w, EnrollResponse{Cluster: req.Cluster, ExpiresAt: expires,
		Token: protocol.Bootstrap{URL: url, Pin: s.TLSPin, Secret: secret}.Encode()})
}

// registerAgent is the only call made with the enrollment secret. The request
// must be signed by the key it registers, which proves the caller holds the
// private half before the token is spent on it.
func (s *Server) registerAgent(w http.ResponseWriter, r *http.Request) {
	body, ok := readBody(w, r, maxRegisterBody)
	if !ok {
		return
	}
	var req protocol.RegisterRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	pub, err := identity.ParsePublic(req.PublicKey)
	if err != nil {
		http.Error(w, "public_key: "+err.Error(), http.StatusBadRequest)
		return
	}
	// The token is looked at before the signature. Checking a signature
	// records its nonce, and this is the one endpoint anyone can sign for
	// (with a key made up on the spot): without a live token there is nothing
	// to register, and nothing is remembered about the attempt.
	if !s.Link.TokenLive(req.Token) {
		http.Error(w, agentlink.ErrEnrollment.Error(), http.StatusUnauthorized)
		return
	}
	if _, err := s.Auth.Verifier.Verify(r, body, func(id string) (ed25519.PublicKey, bool) {
		return pub, id == identity.KeyID(pub)
	}); err != nil {
		http.Error(w, "registration must be signed by the key it registers", http.StatusUnauthorized)
		return
	}
	resp, err := s.Link.Register(req, pub)
	if errors.Is(err, agentlink.ErrEnrollment) {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	w.WriteHeader(http.StatusCreated)
	writeJSON(w, resp)
}

// joinAgent is a site asking to join with a key it made and no token. Like
// registration it is signed by the key it names, and anyone can send one, so
// it gives nothing by itself: the answer is "waiting" (202) until the owner
// approves, and then what a registration would have answered (201).
func (s *Server) joinAgent(w http.ResponseWriter, r *http.Request) {
	body, ok := readBody(w, r, maxRegisterBody)
	if !ok {
		return
	}
	var req protocol.JoinRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	pub, err := identity.ParsePublic(req.PublicKey)
	if err != nil {
		http.Error(w, "public_key: "+err.Error(), http.StatusBadRequest)
		return
	}
	// Before the signature, whose nonce is remembered: with the waiting list
	// full, a key nobody has heard of gets nothing remembered about it.
	if !s.Link.JoinKnown(pub) {
		http.Error(w, agentlink.ErrJoinsFull.Error(), http.StatusTooManyRequests)
		return
	}
	if _, err := s.Auth.Verifier.Verify(r, body, func(id string) (ed25519.PublicKey, bool) {
		return pub, id == identity.KeyID(pub)
	}); err != nil {
		http.Error(w, "a request to join must be signed by the key it names", http.StatusUnauthorized)
		return
	}
	resp, admitted, err := s.Link.Ask(req, pub)
	if err == nil && !admitted && s.JoinOpen {
		// Open joining: a site that asks is let in. It is told the owner's
		// key, which is the one whose signed jobs it will run.
		var by, byKey string
		for id, k := range s.Auth.Owners {
			if by == "" || id < by {
				by, byKey = id, identity.EncodePublic(k)
			}
		}
		if _, _, err = s.Link.Expect(req.Cluster, by, byKey); err == nil {
			resp, admitted, err = s.Link.Ask(req, pub)
		}
	}
	switch {
	case errors.Is(err, agentlink.ErrJoinsFull):
		http.Error(w, err.Error(), http.StatusTooManyRequests)
	case err != nil:
		http.Error(w, err.Error(), http.StatusConflict)
	case !admitted:
		w.WriteHeader(http.StatusAccepted)
		writeJSON(w, map[string]string{"state": "waiting", "key": identity.KeyID(pub)})
	default:
		w.WriteHeader(http.StatusCreated)
		writeJSON(w, resp)
	}
}

func (s *Server) joins(w http.ResponseWriter, r *http.Request) { writeJSON(w, s.Link.Joins()) }

func (s *Server) approveJoin(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Key string `json:"key"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	by := principal(r)
	var byKey string
	if pub, ok := s.Auth.Owners[by]; ok {
		byKey = identity.EncodePublic(pub)
	}
	a, err := s.Link.Approve(r.PathValue("cluster"), req.Key, by, byKey)
	if err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	writeJSON(w, map[string]string{"agent": a.ID, "cluster": a.Cluster, "manager": a.Manager, "by": by})
}

func (s *Server) expectJoin(w http.ResponseWriter, r *http.Request) {
	by := principal(r)
	var byKey string
	if pub, ok := s.Auth.Owners[by]; ok {
		byKey = identity.EncodePublic(pub)
	}
	a, admitted, err := s.Link.Expect(r.PathValue("cluster"), by, byKey)
	if err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	out := map[string]string{"cluster": r.PathValue("cluster"), "by": by, "state": "expected"}
	if admitted {
		out["state"], out["agent"], out["manager"] = "admitted", a.ID, a.Manager
	}
	writeJSON(w, out)
}

func (s *Server) denyJoin(w http.ResponseWriter, r *http.Request) {
	if err := s.Link.Deny(r.PathValue("cluster"), principal(r)); err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	writeJSON(w, map[string]string{"denied": r.PathValue("cluster")})
}

// syncAgent is the pull endpoint. Only the agent named in the path, signing
// with the key it registered, gets in.
func (s *Server) syncAgent(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	lookup := func(keyID string) (ed25519.PublicKey, bool) {
		if keyID != id {
			return nil, false
		}
		return s.Link.AgentKey(id)
	}
	// As for an owner: no body is read for an agent that does not exist.
	if _, known := lookup(r.Header.Get(identity.HeaderKey)); !known {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if s.Auth.Verifier.Precheck(r) != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	body, ok := readBody(w, r, maxBody)
	if !ok {
		return
	}
	if _, err := s.Auth.Verifier.Verify(r, body, lookup); err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	// An agent compresses a large batch (a big site's resource graph). It is
	// opened only now, after the signature said who sent it, and only so far.
	if r.Header.Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			http.Error(w, "bad gzip body", http.StatusBadRequest)
			return
		}
		plain, err := io.ReadAll(io.LimitReader(zr, maxPlain+1))
		if err != nil || len(plain) > maxPlain {
			http.Error(w, "request body too large or unreadable", http.StatusRequestEntityTooLarge)
			return
		}
		body = plain
	}
	var in protocol.Batch
	if err := json.Unmarshal(body, &in); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	wait := time.Duration(0)
	if n, err := strconv.Atoi(r.URL.Query().Get("wait")); err == nil && n > 0 {
		wait = time.Duration(n) * time.Second
		if limit := s.Link.Config().HeartbeatInterval; wait > limit {
			wait = limit
		}
	}
	out, err := s.Link.Sync(id, in, wait)
	switch {
	case errors.Is(err, agentlink.ErrUnknownAgent):
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	case errors.Is(err, agentlink.ErrScope):
		http.Error(w, err.Error(), http.StatusForbidden)
	case err != nil:
		http.Error(w, err.Error(), http.StatusBadRequest)
	default:
		writeJSON(w, out)
	}
}

// AgentInfo is an agent as the owner sees it. The key itself is not listed,
// only its id.
type AgentInfo struct {
	ID         string               `json:"id"`
	Cluster    string               `json:"cluster"`
	Manager    string               `json:"manager"`
	Owned      bool                 `json:"owned"`
	Scopes     []string             `json:"scopes"`
	Key        string               `json:"key"`
	Version    string               `json:"version"`
	Revoked    bool                 `json:"revoked"`
	LastSeen   time.Time            `json:"last_seen"`
	AsOf       time.Time            `json:"as_of"`
	Placeable  bool                 `json:"placeable"`
	Why        string               `json:"why,omitempty"`
	ETABuckets []protocol.ETABucket `json:"eta_buckets,omitempty"`
	// Standing is our record of the site: how often it started what it
	// took, and how its wait estimates have turned out. Absent for a revoked
	// agent and when no record is kept.
	Standing *agentlink.Standing `json:"standing,omitempty"`
	// Allocations the agent holds at its site. An active one is in the fleet
	// as the cluster "<cluster>.<alloc>".
	Allocations []protocol.Owned `json:"allocations,omitempty"`
}

func (s *Server) agents(w http.ResponseWriter, r *http.Request) {
	out := []AgentInfo{}
	for _, a := range s.Link.Agents() {
		info := AgentInfo{ID: a.ID, Cluster: a.Cluster, Manager: a.Manager, Owned: a.Owned, Scopes: a.Scopes,
			Version: a.Version, Revoked: a.Revoked, LastSeen: a.LastSeen, AsOf: a.AsOf, ETABuckets: a.ETABuckets,
			Allocations: s.Link.Allocations(a.ID)}
		if pub, err := identity.ParsePublic(a.PublicKey); err == nil {
			info.Key = identity.KeyID(pub)
		}
		if a.Revoked {
			info.Why = "revoked"
		} else {
			info.Placeable, info.Why = s.Link.Placeable(a.Cluster)
			if st, ok := s.Link.Standing(a.Cluster, 0); ok {
				st.ExpectedWaitS = nil // that is for a job of a given size
				info.Standing = &st
			}
		}
		out = append(out, info)
	}
	writeJSON(w, out)
}

func (s *Server) revokeAgent(w http.ResponseWriter, r *http.Request) {
	if err := s.Link.Revoke(r.PathValue("id")); err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) audit(w http.ResponseWriter, r *http.Request) {
	n, _ := strconv.Atoi(r.URL.Query().Get("n"))
	if n <= 0 {
		n = 100
	}
	recs := s.Link.Store.AuditTail(n)
	if recs == nil {
		recs = []agentlink.Record{}
	}
	writeJSON(w, recs)
}
