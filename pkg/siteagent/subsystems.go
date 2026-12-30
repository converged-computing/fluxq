package siteagent

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/protocol"
)

// What a site says of itself beyond its resources: its software, container
// runtimes, network, and whatever else a job may require. The agent does not
// find these out. The site puts a graph for each in the agent's directory,
//
//	DIR/subsystems/NAME.json    JGF; NAME is the subsystem ("software")
//
// by whatever means it has (a program run from cron, or by hand), and the
// agent passes on what is there with its resources. A job that requires
// lammps is then matched against the site's software graph, and nothing is
// allocated from it.
//
// The directory is read again on every heartbeat, and a file only when its
// size or time has changed. A file that cannot be used (not JSON, not a
// graph, too large) is said once in the log, and the graph last read from it
// stands until the file is good again or gone. A file that is gone is no
// longer reported, and the control plane drops it.

// SubsystemsDir is where the agent looks for the site's subsystem graphs.
func SubsystemsDir(dir string) string { return filepath.Join(dir, "subsystems") }

const (
	// The control plane keeps at most this many for an agent, and refuses a
	// heartbeat with more or with one larger than this (agentlink).
	maxSubsystems     = 16
	maxSubsystemBytes = 16 << 20

	// Graphs sent whole in one heartbeat come to at most this (one is
	// always sent, whatever its size). The control plane takes a request of
	// 64 MiB, and every graph at once could be four times that: a site that
	// went over would never report again, its resources and jobs included.
	// The graphs left out come with the heartbeats that follow.
	subsystemsBudget = 16 << 20
)

// The same names a cluster may have; "containment" is the resources, which
// the scheduler is asked for and a file cannot replace.
var subsystemName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)

// subsystemFile is one file of the directory as last read.
type subsystemFile struct {
	size  int64
	mtime time.Time
	hash  string // of blob; empty when no graph has been read from the file
	blob  []byte // the graph, encoded compactly: what is sent
	err   string // why the file as it is now cannot be used, logged once
}

// readSubsystems brings a.subsystems in line with the directory.
func (a *Agent) readSubsystems() {
	entries, err := os.ReadDir(SubsystemsDir(a.Dir))
	if err != nil && !os.IsNotExist(err) {
		if msg := err.Error(); msg != a.subsystemsErr {
			a.subsystemsErr = msg
			a.logf("subsystems: %v", err)
		}
		return
	}
	a.subsystemsErr = ""
	seen := map[string]bool{}
	var names []string
	for _, e := range entries {
		name, ok := strings.CutSuffix(e.Name(), ".json")
		if !ok || e.IsDir() || strings.HasPrefix(name, ".") {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if !subsystemName.MatchString(name) || name == graph.ContainmentSubsystem {
			a.subsystemSkipped(name, "the name is not one a subsystem may have")
			continue
		}
		if len(seen) >= maxSubsystems {
			a.subsystemSkipped(name, fmt.Sprintf("more than %d subsystems", maxSubsystems))
			continue
		}
		seen[name] = true
		a.readSubsystem(name)
	}
	for name, f := range a.subsystems {
		if !seen[name] {
			delete(a.subsystems, name)
			if f.hash != "" {
				a.logf("subsystems: %s is gone and is no longer reported", name)
			}
		}
	}
	for name := range a.subsystemsSkipped {
		if seen[name] || !contains(names, name) {
			delete(a.subsystemsSkipped, name)
		}
	}
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

// subsystemSkipped says once that a file is left out.
func (a *Agent) subsystemSkipped(name, why string) {
	if a.subsystemsSkipped == nil {
		a.subsystemsSkipped = map[string]bool{}
	}
	if !a.subsystemsSkipped[name] {
		a.subsystemsSkipped[name] = true
		a.logf("subsystems: %s.json is not reported: %s", protocol.Clean(name, 128), why)
	}
}

// readSubsystem reads one file if it has changed since it was last read.
func (a *Agent) readSubsystem(name string) {
	path := filepath.Join(SubsystemsDir(a.Dir), name+".json")
	if a.subsystems == nil {
		a.subsystems = map[string]*subsystemFile{}
	}
	f := a.subsystems[name]
	if f == nil {
		f = &subsystemFile{}
		a.subsystems[name] = f
	}
	fail := func(why string) {
		if why != f.err {
			f.err = why
			if f.hash != "" {
				why += "; what was read before stands"
			}
			a.logf("subsystems: %s.json: %s", name, why)
		}
	}
	info, err := os.Stat(path)
	if err != nil {
		fail(err.Error())
		return
	}
	if info.Size() == f.size && info.ModTime().Equal(f.mtime) && (f.hash != "" || f.err != "") {
		return
	}
	f.size, f.mtime = info.Size(), info.ModTime()
	// The limit is on the graph as it is sent, which is written without
	// spaces. A file written to be read is larger, so one up to twice the
	// limit is opened, and what was read from it is measured below.
	if info.Size() > 2*maxSubsystemBytes {
		fail(fmt.Sprintf("%d bytes, and the limit is %d for the graph as it is sent", info.Size(), maxSubsystemBytes))
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		fail(err.Error())
		return
	}
	var g graph.JGF
	if err := json.Unmarshal(raw, &g); err != nil {
		fail("not a graph in JGF: " + err.Error())
		return
	}
	if len(g.Graph.Nodes) == 0 {
		fail("a graph with no vertices")
		return
	}
	// What the control plane would refuse a whole heartbeat for is not sent.
	if err := protocol.SafeGraph(&g); err != nil {
		fail(err.Error())
		return
	}
	blob, err := json.Marshal(&g)
	if err != nil {
		fail(err.Error())
		return
	}
	if len(blob) > maxSubsystemBytes {
		fail(fmt.Sprintf("%d vertices come to %d bytes as sent, and the limit is %d", len(g.Graph.Nodes), len(blob), maxSubsystemBytes))
		return
	}
	sum := sha256.Sum256(blob)
	hash := hex.EncodeToString(sum[:])
	if f.err != "" || hash != f.hash {
		a.logf("subsystems: %s read, %d vertices", name, len(g.Graph.Nodes))
	}
	f.hash, f.blob, f.err = hash, blob, ""
}

// subsystemReport is the heartbeat's list: every subsystem the agent has a
// graph for, by name and hash, with the graph itself only where the control
// plane does not hold that hash, and of those only as many as fit in one
// heartbeat. One listed by its hash alone that the control plane does not
// hold is left out of its reply, and so comes whole with a later heartbeat.
func (a *Agent) subsystemReport() []protocol.Subsystem {
	a.readSubsystems()
	names := make([]string, 0, len(a.subsystems))
	for name, f := range a.subsystems {
		if f.hash != "" {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	var out []protocol.Subsystem
	sent := 0
	for _, name := range names {
		f := a.subsystems[name]
		s := protocol.Subsystem{Name: name, Hash: f.hash}
		if a.subsystemsKnown[name] != f.hash && (sent == 0 || sent+len(f.blob) <= subsystemsBudget) {
			s.Graph = f.blob
			sent += len(f.blob)
		}
		out = append(out, s)
	}
	return out
}
