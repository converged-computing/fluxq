package siteagent

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
)

func TestParseFluxStatus(t *testing.T) {
	for line, want := range map[string]string{
		"NEW||":                  protocol.WorkPending,
		"DEPEND||":               protocol.WorkPending,
		"PRIORITY||":             protocol.WorkPending,
		"SCHED||":                protocol.WorkPending,
		"RUN||":                  protocol.WorkRunning,
		"CLEANUP||":              protocol.WorkRunning,
		"INACTIVE|COMPLETED|0":   protocol.WorkCompleted,
		"INACTIVE|FAILED|1":      protocol.WorkFailed,
		"INACTIVE|TIMEOUT|142":   protocol.WorkFailed,
		"INACTIVE|CANCELED|-128": protocol.WorkCancelled,
	} {
		st, err := parseFluxStatus(line)
		if err != nil || st.State != want {
			t.Errorf("%q: want %s, got %+v %v", line, want, st, err)
		}
	}
	if st, _ := parseFluxStatus("INACTIVE|FAILED|3"); st.Exit == nil || st.Exit.Code != 3 {
		t.Errorf("a failed job must carry its exit code: %+v", st)
	}
	if st, _ := parseFluxStatus("INACTIVE|TIMEOUT|142"); st.Detail != "walltime exceeded" {
		t.Errorf("a timeout must say so: %+v", st)
	}
	// Why it failed, from the type of the exception Flux raised, if any.
	for line, want := range map[string]string{
		"INACTIVE|FAILED|1|":         CauseExit,
		"INACTIVE|FAILED|1":          CauseExit,
		"INACTIVE|FAILED|137|exec":   CauseNode,
		"INACTIVE|FAILED|1|alloc":    CauseAlloc,
		"INACTIVE|FAILED|1|prolog":   CauseSetup,
		"INACTIVE|TIMEOUT|142|":      CauseTimeout,
		"INACTIVE|FAILED|1|whatever": "",
	} {
		if st, err := parseFluxStatus(line); err != nil || st.State != protocol.WorkFailed || st.Cause != want {
			t.Errorf("%q: want cause %q, got %+v %v", line, want, st, err)
		}
	}
	for f, want := range map[Failure]string{
		{Status: JobStatus{Cause: CauseExit}, Started: 1}:    protocol.NextStop,
		{Status: JobStatus{Cause: CauseTimeout}, Started: 1}: protocol.NextStop,
		{Status: JobStatus{}, Started: 1}:                    protocol.NextStop,
		{Status: JobStatus{Cause: CauseNode}, Started: 1}:    protocol.NextHere,
		{Status: JobStatus{Cause: CauseNode}, Started: 2}:    protocol.NextElsewhere,
		{Status: JobStatus{Cause: CauseAlloc}, Started: 1}:   protocol.NextElsewhere,
		{Status: JobStatus{Cause: CauseSetup}, Started: 1}:   protocol.NextElsewhere,
	} {
		if next, _ := DefaultOnFailure(f); next != want {
			t.Errorf("%+v: advised %q, want %q", f, next, want)
		}
	}
	for _, line := range []string{"", "RUN", "RUN|x", "WHAT|IS|THIS", "a|b|c|d"} {
		if st, err := parseFluxStatus(line); err == nil {
			t.Errorf("%q: must not parse, got %+v", line, st)
		}
	}
}

func TestParseAllocStatus(t *testing.T) {
	if st, err := parseAllocStatus("RUN|1700000000.5"); err != nil || st.State != protocol.AllocActive || st.ExpiresAt.Unix() != 1700000000 {
		t.Errorf("running: %+v %v", st, err)
	}
	if st, err := parseAllocStatus("RUN|"); err != nil || st.State != protocol.AllocActive || !st.ExpiresAt.IsZero() {
		t.Errorf("running with no expiration: %+v %v", st, err)
	}
	for _, line := range []string{"NEW|0", "DEPEND|0", "PRIORITY|0", "SCHED|0"} {
		if st, err := parseAllocStatus(line); err != nil || st.State != protocol.AllocPending {
			t.Errorf("%q: %+v %v", line, st, err)
		}
	}
	for _, line := range []string{"CLEANUP|0", "INACTIVE|0"} {
		if st, err := parseAllocStatus(line); err != nil || st.State != "" {
			t.Errorf("%q must read as over: %+v %v", line, st, err)
		}
	}
	if _, err := parseAllocStatus("???"); err == nil {
		t.Error("an unknown state must be an error")
	}
}

func TestIdsetCount(t *testing.T) {
	for in, want := range map[string]int{
		"": 0, "0": 1, "0-7": 8, "0-3,8-11": 8, " 0 , 2 , 4-5 ": 4, "7-3": 0, "x": 0, "1,x,3": 2, "0-": 0,
	} {
		if got := IdsetCount(in); got != want {
			t.Errorf("IdsetCount(%q) = %d, want %d", in, got, want)
		}
	}
}

func TestParseRV1(t *testing.T) {
	groups, err := ParseRV1([]byte(`{"execution":{"R_lite":[
	  {"rank":"0-1","children":{"core":"0-15","gpu":"0-3"}},
	  {"rank":"2-5","children":{"core":"0-7"}},
	  {"rank":"6","children":{"core":"0-15","gpu":"0-3"}},
	  {"rank":"","children":{"core":"0-7"}}]}}`))
	if err != nil {
		t.Fatal(err)
	}
	// Same-shaped nodes fold together, in the order first seen. An entry with
	// no rank still counts as one node.
	if len(groups) != 2 || groups[0].Count != 3 || groups[0].Cores != 16 || groups[0].GPUs != 4 ||
		groups[1].Count != 5 || groups[1].Cores != 8 || groups[1].GPUs != 0 {
		t.Fatalf("groups: %+v", groups)
	}
	if _, err := ParseRV1([]byte(`{"execution":{"R_lite":[]}}`)); err == nil {
		t.Error("an empty resource set must be an error")
	}
	if _, err := ParseRV1([]byte(`not json`)); err == nil {
		t.Error("output that is not JSON must be an error")
	}
}

// RenderFlux may add a tag and drop fluxq's own `requires`. It must not change
// anything that decides what runs.
func TestRenderFluxKeepsWhatWasSigned(t *testing.T) {
	signed := []byte(`{
	  "resources":[{"type":"node","count":2,"with":[{"type":"slot","count":1,"label":"default","with":[{"type":"core","count":4}]}]}],
	  "tasks":[{"command":["lmp","-in","in.lj"],"slot":"default","count":{"per_slot":1}}],
	  "attributes":{"system":{"duration":600,"queue":"pbatch","environment":{"A":"1"}},"user":{"mine":"kept","fluxq":"overwritten"}},
	  "requires":{"architecture":[{"type":"arm64"}]}}`)
	out, err := RenderFlux(signed, "job-7", 3)
	if err != nil {
		t.Fatal(err)
	}
	var before, after map[string]json.RawMessage
	_ = json.Unmarshal(signed, &before)
	if err := json.Unmarshal(out, &after); err != nil {
		t.Fatal(err)
	}
	same := func(a, b json.RawMessage) bool {
		var x, y any
		_ = json.Unmarshal(a, &x)
		_ = json.Unmarshal(b, &y)
		return fmt.Sprint(x) == fmt.Sprint(y)
	}
	for _, key := range []string{"resources", "tasks"} {
		if !same(before[key], after[key]) {
			t.Errorf("%s changed in rendering:\n%s\n%s", key, before[key], after[key])
		}
	}
	if _, has := after["requires"]; has {
		t.Error("`requires` is fluxq's vocabulary and must not reach flux")
	}
	if string(after["version"]) != "1" {
		t.Errorf("a missing version is filled in as 1, got %s", after["version"])
	}
	var attrs struct {
		System json.RawMessage `json:"system"`
		User   struct {
			Mine  string `json:"mine"`
			Fluxq struct {
				Work    string `json:"work"`
				Attempt int    `json:"attempt"`
			} `json:"fluxq"`
		} `json:"user"`
	}
	if err := json.Unmarshal(after["attributes"], &attrs); err != nil {
		t.Fatal(err)
	}
	var beforeAttrs map[string]json.RawMessage
	_ = json.Unmarshal(before["attributes"], &beforeAttrs)
	if !same(beforeAttrs["system"], attrs.System) {
		t.Errorf("attributes.system changed in rendering: %s", attrs.System)
	}
	if attrs.User.Mine != "kept" || attrs.User.Fluxq.Work != "job-7" || attrs.User.Fluxq.Attempt != 3 {
		t.Errorf("attributes.user must keep the user's keys and gain the fluxq tag: %+v", attrs.User)
	}

	// A version the user set is theirs.
	out, _ = RenderFlux([]byte(`{"version":999,"tasks":[]}`), "w", 1)
	if !bytes.Contains(out, []byte(`"version":999`)) {
		t.Errorf("a signed version must not be replaced: %s", out)
	}
	// A work id is data, however it is spelled.
	out, err = RenderFlux([]byte(`{}`), `x","evil":"y`, 1)
	var doc map[string]any
	if err != nil || json.Unmarshal(out, &doc) != nil || len(doc) != 2 {
		t.Errorf("a hostile work id must stay inside its string: %s %v", out, err)
	}
	for _, bad := range []string{`not json`, `{"attributes":"a string"}`, `{"attributes":{"user":"a string"}}`} {
		if _, err := RenderFlux([]byte(bad), "w", 1); err == nil {
			t.Errorf("%s: must not render", bad)
		}
	}
}

// plainBackend is a scheduler that cannot hand out allocations.
type plainBackend struct{ Flux }

func (plainBackend) Name() string { return "plain" }

func TestAllocationsNeedABackendThatCanMakeThem(t *testing.T) {
	type noAlloc struct{ Backend }
	be := noAlloc{plainBackend{}}
	if _, err := NewAllocation(t.TempDir(), be, AllocRequest{Name: "a1", Nodes: 1, Walltime: time.Hour}, time.Now()); err == nil {
		t.Error("a backend with no allocations must refuse")
	}
	if err := ReleaseAllocation(t.TempDir(), be, "a1"); err == nil {
		t.Error("a backend with no allocations must refuse")
	}
}

// ---- site policy ----

func policyJob(nodes, cores, gpus, duration int, system string) []byte {
	with := fmt.Sprintf(`{"type":"core","count":%d}`, cores)
	if gpus > 0 {
		with += fmt.Sprintf(`,{"type":"gpu","count":%d}`, gpus)
	}
	return []byte(fmt.Sprintf(`{"version":1,
	 "resources":[{"type":"node","count":%d,"with":[{"type":"slot","count":1,"label":"default","with":[%s]}]}],
	 "tasks":[{"command":["hostname"],"slot":"default","count":{"per_slot":1}}],
	 "attributes":{"system":{"duration":%d%s}}}`, nodes, with, duration, system))
}

func TestPolicyCheck(t *testing.T) {
	p := Policy{MaxNodes: 4, MaxWalltimeS: 3600, MaxActiveJobs: 2, MaxGPUsPerNode: 1, MaxCoresPerNode: 8,
		Queues: []string{"pbatch"}, Banks: []string{"lc"}}
	ok := func(name string, raw []byte, active int) {
		t.Helper()
		if err := p.Check(raw, active); err != nil {
			t.Errorf("%s: must be allowed: %v", name, err)
		}
	}
	no := func(name string, raw []byte, active int, code string) {
		t.Helper()
		err := p.Check(raw, active)
		if err == nil {
			t.Errorf("%s: must be refused", name)
			return
		}
		if r := reasonOf(err); r.Code != code || r.Detail == "" || !strings.Contains(err.Error(), code) {
			t.Errorf("%s: want code %s with a reason, got %+v", name, code, r)
		}
	}
	ok("within every limit", policyJob(4, 8, 1, 3600, `,"queue":"pbatch","bank":"lc"`), 1)
	ok("names no queue or bank", policyJob(1, 1, 0, 60, ""), 0)
	no("too many nodes", policyJob(5, 1, 0, 60, ""), 0, protocol.CodePolicy)
	no("too long", policyJob(1, 1, 0, 3601, ""), 0, protocol.CodePolicy)
	no("no duration", policyJob(1, 1, 0, 0, ""), 0, protocol.CodePolicy)
	no("too many gpus", policyJob(1, 1, 2, 60, ""), 0, protocol.CodePolicy)
	no("too many cores", policyJob(1, 9, 0, 60, ""), 0, protocol.CodePolicy)
	no("a queue not listed", policyJob(1, 1, 0, 60, `,"queue":"pdebug"`), 0, protocol.CodePolicy)
	no("a bank not listed", policyJob(1, 1, 0, 60, `,"bank":"other"`), 0, protocol.CodePolicy)
	no("a queue that is not a string", policyJob(1, 1, 0, 60, `,"queue":["pbatch"]`), 0, protocol.CodeUnsupported)
	no("not json", []byte("nope"), 0, protocol.CodeUnsupported)
	no("no command", []byte(`{"resources":[{"type":"node","count":1}],"tasks":[]}`), 0, protocol.CodeUnsupported)
	no("no resources", []byte(`{"tasks":[{"command":["hostname"]}]}`), 0, protocol.CodeUnsupported)
	no("site is full", policyJob(1, 1, 0, 60, ""), 2, protocol.CodeOverLimit)

	// A request that names no node cannot be held to per-node limits: Flux
	// may spread it over as many nodes as it likes. It is refused, not
	// counted as one node.
	slots := `{"resources":[{"type":"slot","count":512,"label":"default","with":[{"type":"core","count":64}]}],
	  "tasks":[{"command":["hostname"],"slot":"default","count":{"per_slot":1}}],"attributes":{"system":{"duration":60}}}`
	no("slots outside any node", []byte(slots), 0, protocol.CodeUnsupported)
	mixed := `{"resources":[{"type":"node","count":1,"with":[{"type":"slot","count":1,"label":"default","with":[{"type":"core","count":1}]}]},
	  {"type":"slot","count":512,"label":"more","with":[{"type":"core","count":64}]}],
	  "tasks":[{"command":["hostname"],"slot":"default","count":{"per_slot":1}}],"attributes":{"system":{"duration":60}}}`
	no("a node and loose slots beside it", []byte(mixed), 0, protocol.CodeUnsupported)
	racks := `{"resources":[{"type":"rack","count":2,"with":[{"type":"node","count":2,"with":[{"type":"slot","count":1,"label":"default","with":[{"type":"core","count":1}]}]}]}],
	  "tasks":[{"command":["hostname"],"slot":"default","count":{"per_slot":1}}],"attributes":{"system":{"duration":60}}}`
	ok("nodes under a rack", []byte(racks), 0)
	no("more nodes than allowed, under racks", []byte(strings.Replace(racks, `"count":2,"with":[{"type":"node"`, `"count":3,"with":[{"type":"node"`, 1)), 0, protocol.CodePolicy)
	ranged := `{"resources":[{"type":"node","count":{"min":1,"max":64},"with":[{"type":"slot","count":1,"label":"default","with":[{"type":"core","count":1}]}]}],
	  "tasks":[{"command":["hostname"],"slot":"default","count":{"per_slot":1}}],"attributes":{"system":{"duration":60}}}`
	no("a node count given as a range", []byte(ranged), 0, protocol.CodeUnsupported)
	if r := reasonOf(p.Check(policyJob(1, 1, 0, 60, ""), 2)); r.RetryAfterS <= 0 {
		t.Errorf("a full site says when to try again: %+v", r)
	}

	// With no queues listed a job may not name one at all, and GPUs are off
	// unless a limit is written down.
	strict := Policy{MaxNodes: 1, MaxWalltimeS: 60, MaxActiveJobs: 1}
	if err := strict.Check(policyJob(1, 1, 0, 60, `,"queue":"pbatch"`), 0); err == nil {
		t.Error("a queue named against an empty list must be refused")
	}
	if err := strict.Check(policyJob(1, 1, 1, 60, ""), 0); err == nil {
		t.Error("a GPU job must be refused when no GPU limit is set")
	}
	if err := strict.Check(policyJob(1, 64, 0, 60, ""), 0); err != nil {
		t.Errorf("max_cores_per_node 0 means whatever a node has: %v", err)
	}

	if r := reasonOf(fmt.Errorf("disk full")); r.Code != protocol.CodeInternal || r.Detail != "disk full" {
		t.Errorf("any other error is internal: %+v", r)
	}
}

func TestPolicyCheckOwned(t *testing.T) {
	p := Policy{MaxNodes: 1, MaxWalltimeS: 60, MaxActiveJobs: 1}
	// The allocation is the limit: the shared-queue size limits do not apply.
	if err := p.CheckOwned(policyJob(64, 32, 4, 600, ""), time.Hour); err != nil {
		t.Errorf("a job that fits the time left must be allowed: %v", err)
	}
	for name, c := range map[string]struct {
		raw  []byte
		left time.Duration
	}{
		"outlives the allocation": {policyJob(1, 1, 0, 600, ""), 5 * time.Minute},
		"no duration":             {policyJob(1, 1, 0, 0, ""), time.Hour},
		"not json":                {[]byte("nope"), time.Hour},
		"no command":              {[]byte(`{"resources":[{"type":"node","count":1}],"tasks":[]}`), time.Hour},
	} {
		if err := p.CheckOwned(c.raw, c.left); err == nil {
			t.Errorf("%s: must be refused", name)
		}
	}
}

func TestLoadPolicyFailsClosed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "policy.json")
	write := func(content string, mode os.FileMode) {
		t.Helper()
		_ = os.Remove(path)
		if err := os.WriteFile(path, []byte(content), mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, mode); err != nil {
			t.Fatal(err)
		}
	}
	key := "ed25519:" + strings.Repeat("A", 43) + "="
	good := `{"principals":["` + key + `"],"max_nodes":1,"max_walltime_s":60,"max_active_jobs":1}`

	write(good, 0o600)
	p, trusted, err := LoadPolicy(path)
	if err != nil || len(trusted) != 1 || p.MaxNodes != 1 {
		t.Fatalf("a complete policy must load: %+v %v", p, err)
	}
	for name, content := range map[string]string{
		"not json":            `{`,
		"no node limit":       `{"principals":["` + key + `"],"max_walltime_s":60,"max_active_jobs":1}`,
		"no walltime limit":   `{"principals":["` + key + `"],"max_nodes":1,"max_active_jobs":1}`,
		"no job limit":        `{"principals":["` + key + `"],"max_nodes":1,"max_walltime_s":60}`,
		"no principals":       `{"principals":[],"max_nodes":1,"max_walltime_s":60,"max_active_jobs":1}`,
		"a bad principal":     `{"principals":["nobody"],"max_nodes":1,"max_walltime_s":60,"max_active_jobs":1}`,
		"a path as principal": `{"principals":["` + path + `"],"max_nodes":1,"max_walltime_s":60,"max_active_jobs":1}`,
	} {
		write(content, 0o600)
		if _, _, err := LoadPolicy(path); err == nil {
			t.Errorf("%s: must not load", name)
		}
	}
	// Whoever can write the policy can grant themselves the account.
	for _, mode := range []os.FileMode{0o620, 0o602, 0o666} {
		write(good, mode)
		if _, _, err := LoadPolicy(path); err == nil {
			t.Errorf("a policy with mode %04o must be refused", mode)
		}
	}
	_ = os.Remove(path)
	if _, _, err := LoadPolicy(path); err == nil {
		t.Error("a missing policy must be an error")
	}

	def := DefaultPolicy(key)
	if def.MaxNodes != 1 || def.MaxActiveJobs <= 0 || def.MaxWalltimeS <= 0 || def.MaxGPUsPerNode != 0 || len(def.Principals) != 1 {
		t.Errorf("the starting policy must be small and explicit: %+v", def)
	}
}

// A jobspec that Go and Flux could read differently is refused outright: the
// policy check must be judging the same job Flux will run.
func TestPolicyRefusesAJobspecWithTwoReadings(t *testing.T) {
	p := DefaultPolicy("ed25519:x")
	p.MaxNodes = 2
	job := func(node, system string) []byte {
		return []byte(`{"version":1,"resources":[{"type":"node",` + node + `,"with":[{"type":"slot","count":1,"label":"task","with":[{"type":"core","count":1}]}]}],` +
			`"tasks":[{"command":["hostname"],"slot":"task","count":{"per_slot":1}}],"attributes":{"system":{` + system + `}}}`)
	}
	if err := p.Check(job(`"count":1`, `"duration":60`), 0); err != nil {
		t.Fatalf("the plain job: %v", err)
	}
	for name, raw := range map[string][]byte{
		"count then Count":            job(`"count":64,"Count":1`, `"duration":60`),
		"Count then count":            job(`"Count":1,"count":64`, `"duration":60`),
		"count twice":                 job(`"count":64,"count":1`, `"duration":60`),
		"a long s in resources":       []byte(strings.Replace(string(job(`"count":1`, `"duration":60`)), `"resources":[`, `"resources":[{"type":"node","count":64}],"reſources":[`, 1)),
		"duration twice":              job(`"count":1`, `"duration":999999,"duration":60`),
		"a second document":           append(job(`"count":1`, `"duration":60`), []byte(` {}`)...),
		"a duration that wraps":       job(`"count":1`, `"duration":36028797018967568`),
		"a duration beyond any clock": job(`"count":1`, `"duration":1e300`),
		"a negative duration":         job(`"count":1`, `"duration":-5`),
	} {
		if err := p.Check(raw, 0); err == nil {
			t.Errorf("%s: allowed", name)
		}
		if err := p.CheckOwned(raw, time.Hour); err == nil {
			t.Errorf("%s: allowed into an allocation", name)
		}
	}
	// Counts that multiply past what an int holds are huge, not small.
	big := []byte(`{"version":1,"resources":[{"type":"slot","count":4294967296,"label":"task","with":[{"type":"node","count":4294967296,"with":[{"type":"core","count":1}]}]}],` +
		`"tasks":[{"command":["hostname"],"slot":"task","count":{"per_slot":1}}],"attributes":{"system":{"duration":60}}}`)
	if err := p.Check(big, 0); err == nil {
		t.Error("a node count that overflows was allowed")
	}
}
