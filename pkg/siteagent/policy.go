package siteagent

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
	"unicode"

	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/protocol"
)

// Policy is the site's own word on what this agent may do. It lives in a file
// on the site, is read only from there, and nothing the control plane sends
// can widen it: the control plane can ask for less, never more.
//
// Every limit must be written down. A missing limit denies; it does not mean
// "unlimited", so a truncated or half-edited file fails closed.
type Policy struct {
	// Principals are the public keys whose signed jobspecs this agent will
	// run. This list is the root of trust for work. It is set at the site by
	// the person who owns the account, never fetched.
	Principals []string `json:"principals"`

	MaxNodes        int `json:"max_nodes"`          // per job; required
	MaxWalltimeS    int `json:"max_walltime_s"`     // per job; required. A job with no duration is refused.
	MaxActiveJobs   int `json:"max_active_jobs"`    // queued + running through this agent; required
	MaxGPUsPerNode  int `json:"max_gpus_per_node"`  // 0: no GPU jobs
	MaxCoresPerNode int `json:"max_cores_per_node"` // 0: whatever a node has

	// Queues and Banks a job may name. A job naming one that is not listed is
	// refused; with an empty list a job may not name one at all.
	Queues []string `json:"queues"`
	Banks  []string `json:"banks"`
}

// DefaultPolicy is what `agent init` writes: small enough to be safe to start
// with, and explicit so the owner sees every knob.
func DefaultPolicy(principal string) Policy {
	return Policy{Principals: []string{principal}, MaxNodes: 1, MaxWalltimeS: 3600, MaxActiveJobs: 4,
		Queues: []string{}, Banks: []string{}}
}

func LoadPolicy(path string) (Policy, map[string]ed25519.PublicKey, error) {
	var p Policy
	info, err := os.Stat(path)
	if err != nil {
		return p, nil, err
	}
	// Whoever can write the policy can grant themselves the account.
	if info.Mode().Perm()&0o022 != 0 {
		return p, nil, fmt.Errorf("%s is writable by other users (mode %04o); chmod go-w it", path, info.Mode().Perm())
	}
	blob, err := os.ReadFile(path)
	if err != nil {
		return p, nil, err
	}
	if err := json.Unmarshal(blob, &p); err != nil {
		return p, nil, fmt.Errorf("%s: %w", path, err)
	}
	if p.MaxNodes <= 0 || p.MaxWalltimeS <= 0 || p.MaxActiveJobs <= 0 {
		return p, nil, fmt.Errorf("%s: max_nodes, max_walltime_s and max_active_jobs must all be set (a missing limit denies everything)", path)
	}
	if len(p.Principals) == 0 {
		return p, nil, fmt.Errorf("%s: no principals; nobody's work would be accepted", path)
	}
	trusted := map[string]ed25519.PublicKey{}
	for _, s := range p.Principals {
		pub, err := identity.ParsePublic(s)
		if err != nil {
			return p, nil, fmt.Errorf("%s: principal %q: %w", path, s, err)
		}
		trusted[identity.KeyID(pub)] = pub
	}
	return p, trusted, nil
}

// refusal is a rejection with its protocol reason.
type refusal struct{ reason protocol.Reason }

func (r *refusal) Error() string { return r.reason.Code + ": " + r.reason.Detail }

func refuse(code, format string, args ...any) *refusal {
	return &refusal{protocol.Reason{Code: code, Detail: fmt.Sprintf(format, args...)}}
}

// Check decides whether a (verified) jobspec is within policy. active is how
// many jobs this agent already has queued or running.
func (p Policy) Check(raw []byte, active int) error {
	js, err := parseStrict(raw)
	if err != nil {
		return err
	}
	if len(js.Resources) == 0 || len(js.Command()) == 0 {
		return refuse(protocol.CodeUnsupported, "jobspec needs resources and a command")
	}
	// The limits below are per node and in nodes. A request that names no
	// node (bare slots or cores, which Flux may spread over any number of
	// nodes) cannot be held to them, so it is refused rather than counted as
	// one node.
	if !nodeRooted(js.Resources) {
		return refuse(protocol.CodeUnsupported, "resources must be requested as nodes for site policy to bound them (found a resource outside any node)")
	}
	if active >= p.MaxActiveJobs {
		r := refuse(protocol.CodeOverLimit, "%d jobs already active here (limit %d)", active, p.MaxActiveJobs)
		r.reason.RetryAfterS = 300
		return r
	}
	if n := js.Nodes(); n > p.MaxNodes {
		return refuse(protocol.CodePolicy, "%d nodes asked, site policy allows %d", n, p.MaxNodes)
	}
	d := int64(js.Duration() / time.Second)
	if d <= 0 {
		return refuse(protocol.CodePolicy, "no duration set; site policy caps walltime at %ds and will not run an unbounded job", p.MaxWalltimeS)
	}
	if d > int64(p.MaxWalltimeS) {
		return refuse(protocol.CodePolicy, "duration %ds exceeds the site policy limit of %ds", d, p.MaxWalltimeS)
	}
	if g := js.GPUsPerNode(); g > p.MaxGPUsPerNode {
		return refuse(protocol.CodePolicy, "%d GPUs per node asked, site policy allows %d", g, p.MaxGPUsPerNode)
	}
	if c := js.CoresPerNode(); p.MaxCoresPerNode > 0 && c > p.MaxCoresPerNode {
		return refuse(protocol.CodePolicy, "%d cores per node asked, site policy allows %d", c, p.MaxCoresPerNode)
	}
	if err := named(js, "queue", p.Queues); err != nil {
		return err
	}
	return named(js, "bank", p.Banks)
}

// CheckOwned is the check for a job sent into an allocation the user already
// holds. The site granted those resources when it started the allocation, so
// the size limits above (which guard the shared queue) do not apply again:
// the allocation is the limit. What is left is that the job must be a job, and
// must end before the allocation does.
func (p Policy) CheckOwned(raw []byte, remaining time.Duration) error {
	js, err := parseStrict(raw)
	if err != nil {
		return err
	}
	if len(js.Resources) == 0 || len(js.Command()) == 0 {
		return refuse(protocol.CodeUnsupported, "jobspec needs resources and a command")
	}
	d := js.Duration()
	if d <= 0 {
		return refuse(protocol.CodePolicy, "no duration set; a job in an allocation must say how long it runs")
	}
	if d > remaining {
		return refuse(protocol.CodePolicy, "duration %s is longer than the %s the allocation has left", d, remaining.Round(time.Second))
	}
	return nil
}

// parseStrict reads a jobspec the way policy will judge it, and refuses any
// document that another JSON reader could understand differently. Flux reads
// the same bytes this agent checks, and it matches keys exactly and may keep
// the first of two equal keys where Go matches them without regard to case and
// keeps the last. So {"count": 64, "Count": 1} would be one node here and 64
// to Flux. Rather than guess which reading Flux takes, a document with two
// keys in one object that differ only by case (or not at all) is refused.
func parseStrict(raw []byte) (jobspec.Jobspec, error) {
	var js jobspec.Jobspec
	if err := unambiguous(raw); err != nil {
		return js, refuse(protocol.CodeUnsupported, "jobspec is ambiguous: %v", err)
	}
	if err := json.Unmarshal(raw, &js); err != nil {
		return js, refuse(protocol.CodeUnsupported, "jobspec does not parse: %v", err)
	}
	return js, nil
}

// unambiguous walks a JSON document and fails on an object holding two keys
// that are equal once case is folded, and on anything after the document.
func unambiguous(raw []byte) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var value func(depth int) error
	value = func(depth int) error {
		if depth > maxJSONDepth {
			return fmt.Errorf("nested more than %d deep", maxJSONDepth)
		}
		tok, err := dec.Token()
		if err != nil {
			return err
		}
		d, ok := tok.(json.Delim)
		if !ok {
			return nil
		}
		switch d {
		case '{':
			seen := map[string]string{}
			for dec.More() {
				kt, err := dec.Token()
				if err != nil {
					return err
				}
				key, _ := kt.(string)
				f := foldKey(key)
				if prev, dup := seen[f]; dup {
					return fmt.Errorf("keys %q and %q in one object", prev, key)
				}
				seen[f] = key
				if err := value(depth + 1); err != nil {
					return err
				}
			}
		case '[':
			for dec.More() {
				if err := value(depth + 1); err != nil {
					return err
				}
			}
		}
		_, err = dec.Token() // the closing delimiter
		return err
	}
	if err := value(0); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return errors.New("more than one JSON document")
	}
	return nil
}

const maxJSONDepth = 64

// foldKey maps a key to one representative of everything encoding/json would
// treat as the same field name: each rune becomes the smallest rune it folds
// to, which covers the non-ASCII look-alikes (the long s, the Kelvin sign).
func foldKey(s string) string {
	return strings.Map(func(r rune) rune {
		low := r
		for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
			if f < low {
				low = f
			}
		}
		return low
	}, s)
}

// nodeRooted reports whether every resource asked for sits inside a node.
func nodeRooted(rs []jobspec.Resource) bool {
	if len(rs) == 0 {
		return false
	}
	for _, r := range rs {
		if r.Type == "node" {
			continue
		}
		if !nodeRooted(r.With) {
			return false
		}
	}
	return true
}

func named(js jobspec.Jobspec, key string, allowed []string) error {
	if js.Attributes == nil {
		return nil
	}
	v, present := js.Attributes.System[key]
	if !present {
		return nil
	}
	name, ok := v.(string)
	if !ok {
		return refuse(protocol.CodeUnsupported, "attributes.system.%s must be a string", key)
	}
	for _, a := range allowed {
		if a == name {
			return nil
		}
	}
	return refuse(protocol.CodePolicy, "%s %q is not allowed by site policy", key, name)
}

// reasonOf turns any error into a protocol reason.
func reasonOf(err error) protocol.Reason {
	var r *refusal
	if errors.As(err, &r) {
		return r.reason
	}
	return protocol.Reason{Code: protocol.CodeInternal, Detail: err.Error()}
}
