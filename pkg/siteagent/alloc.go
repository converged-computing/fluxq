package siteagent

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"time"
)

// An allocation is a block of the site's resources the user asked the site
// scheduler for and now holds: `flux batch -N 16 -t 2h`. It is made at the
// site, by the user, with the user's own credentials; the control plane cannot
// ask for one. Once it is running, the agent reports it and the control plane
// treats it as an owned cluster: modelled exactly, allocated from, and used
// ahead of the shared queue.

// AllocRequest is what the user asks the site for.
type AllocRequest struct {
	Name     string
	Nodes    int
	Walltime time.Duration
	Queue    string
	Bank     string
}

type AllocStatus struct {
	State     string    // protocol.AllocPending | protocol.AllocActive | "" (over)
	ExpiresAt time.Time // when the site takes it back; zero until it is running
}

// Allocator is a Backend whose scheduler can hand out allocations that take
// work of their own.
type Allocator interface {
	// Allocate asks the site for the allocation and returns the site's id.
	// It does not wait for it to start.
	Allocate(req AllocRequest) (native string, err error)
	Allocation(native string) (AllocStatus, error)
	// Within returns a Backend that submits into a running allocation.
	Within(native string) (Backend, error)
	Release(native string) error
}

// Allocation is one the agent directory knows about.
type Allocation struct {
	Name      string    `json:"name"`
	Native    string    `json:"native"`
	Nodes     int       `json:"nodes"`
	WalltimeS int       `json:"walltime_s"`
	CreatedAt time.Time `json:"created_at"`
}

func allocsPath(dir string) string { return filepath.Join(dir, "allocations.json") }

var allocName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,30}$`)

// LoadAllocations reads the allocations made from this agent directory. The
// file is written by `fluxq agent alloc` and only read by the running agent.
func LoadAllocations(dir string) ([]Allocation, error) {
	blob, err := os.ReadFile(allocsPath(dir))
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var list []Allocation
	if err := json.Unmarshal(blob, &list); err != nil {
		return nil, fmt.Errorf("%s: %w", allocsPath(dir), err)
	}
	return list, nil
}

// NewAllocation asks the site for an allocation and records it, so the agent
// running on this directory starts reporting it. Allocations that are over
// are dropped from the record on the way.
func NewAllocation(dir string, be Backend, req AllocRequest, now time.Time) (Allocation, error) {
	al, ok := be.(Allocator)
	if !ok {
		return Allocation{}, fmt.Errorf("the %s backend cannot make allocations", be.Name())
	}
	if !allocName.MatchString(req.Name) {
		return Allocation{}, errors.New("allocation name must be lowercase letters, digits, '_' or '-' (at most 31)")
	}
	if req.Nodes < 1 || req.Walltime < time.Minute {
		return Allocation{}, errors.New("an allocation needs at least one node and a walltime of a minute or more")
	}
	list, err := LoadAllocations(dir)
	if err != nil {
		return Allocation{}, err
	}
	kept := list[:0:0]
	for _, a := range list {
		st, err := al.Allocation(a.Native)
		if err == nil && st.State == "" {
			continue // over
		}
		if a.Name == req.Name {
			return Allocation{}, fmt.Errorf("allocation %q already exists here (%s); release it or pick another name", a.Name, a.Native)
		}
		kept = append(kept, a)
	}
	native, err := al.Allocate(req)
	if err != nil {
		return Allocation{}, err
	}
	a := Allocation{Name: req.Name, Native: native, Nodes: req.Nodes,
		WalltimeS: int(req.Walltime.Seconds()), CreatedAt: now.UTC()}
	if err := writeJSON(allocsPath(dir), append(kept, a), 0o600); err != nil {
		// The site has it and we could not write it down: give it back
		// rather than leave an allocation nobody is using.
		_ = al.Release(native)
		return Allocation{}, err
	}
	return a, nil
}

// ReleaseAllocation gives an allocation back to the site and forgets it.
func ReleaseAllocation(dir string, be Backend, name string) error {
	al, ok := be.(Allocator)
	if !ok {
		return fmt.Errorf("the %s backend cannot make allocations", be.Name())
	}
	list, err := LoadAllocations(dir)
	if err != nil {
		return err
	}
	kept := list[:0:0]
	found := false
	for _, a := range list {
		if a.Name != name {
			kept = append(kept, a)
			continue
		}
		found = true
		if err := al.Release(a.Native); err != nil {
			return err
		}
	}
	if !found {
		return fmt.Errorf("no allocation named %q here", name)
	}
	return writeJSON(allocsPath(dir), kept, 0o600)
}
