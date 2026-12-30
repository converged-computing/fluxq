package siteagent

// THE SLURM HERE IS CANNED OUTPUT, NOT SLURM. These tests check that the
// backend asks Slurm the right questions, reads answers in Slurm's documented
// formats, and writes a batch script that cannot be subverted. They cannot
// check that a real Slurm answers this way or runs the script as meant; that
// needs a real cluster (see the notes in slurm.go).

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/converged-computing/fluxq/pkg/protocol"
)

// cannedSlurm answers each command from a table and records what was asked.
type cannedSlurm struct {
	t       *testing.T
	answers map[string]string // by command name, or "name arg" for a finer match
	fail    map[string]string
	calls   []string
	stdin   map[string]string
}

func (c *cannedSlurm) backend() Slurm {
	c.stdin = map[string]string{}
	return Slurm{Run: func(stdin []byte, name string, args ...string) ([]byte, error) {
		c.calls = append(c.calls, name+" "+strings.Join(args, " "))
		if stdin != nil {
			c.stdin[name] = string(stdin)
		}
		if msg, ok := c.fail[name]; ok {
			return nil, errors.New(name + ": " + msg)
		}
		out, ok := c.answers[name]
		if !ok {
			c.t.Fatalf("the backend ran %s %v, which this test did not expect", name, args)
		}
		return []byte(out), nil
	}}
}

const sinfoNodes = `n01|32|(null)|idle
n02|32|(null)|mix
n03|32|(null)|alloc
n03|32|(null)|alloc
n04|32|(null)|down*
n05|32|(null)|drain
g01|64|gpu:a100:4(S:0-1)|idle~
g02|64|gpu:a100:2,gpu:v100:2|alloc
`

func TestSlurmResources(t *testing.T) {
	c := &cannedSlurm{t: t, answers: map[string]string{"sinfo": sinfoNodes}}
	g, err := c.backend().Resources("oak")
	if err != nil {
		t.Fatal(err)
	}
	// n01-n03 and g01-g02 are up; n04 is down, n05 draining; n03 is listed
	// twice (two partitions) and counted once.
	if n := len(g.VerticesOfTypeExported("node")); n != 5 {
		t.Errorf("nodes in the graph: %d, want the 5 that are up", n)
	}
	if n := len(g.VerticesOfTypeExported("gpu")); n != 8 {
		t.Errorf("GPUs in the graph: %d, want 4 on each of two nodes", n)
	}
	if n := len(g.VerticesOfTypeExported("core")); n != 3*32+2*64 {
		t.Errorf("cores in the graph: %d", n)
	}
	again, _ := c.backend().Resources("oak")
	a, _ := g.JSON()
	b, _ := again.JSON()
	if a != b {
		t.Error("the same cluster must give the same graph every time")
	}

	c = &cannedSlurm{t: t, answers: map[string]string{"sinfo": "n01|8|(null)|down\n"}}
	if _, err := c.backend().Resources("oak"); err == nil {
		t.Error("a cluster with no node up has no resources to report")
	}
	for gres, want := range map[string]int{"(null)": 0, "": 0, "gpu:2": 2, "gpu:a100:4(S:0-1)": 4,
		"gpu:a100:2,gpu:v100:2": 4, "mps:100,gpu:1": 1, "gpu": 0, "license:5": 0} {
		if got := slurmGPUs(gres); got != want {
			t.Errorf("GPUs in %q: %d, want %d", gres, got, want)
		}
	}
}

func TestSlurmSubmitStatusCancel(t *testing.T) {
	c := &cannedSlurm{t: t, answers: map[string]string{"sbatch": "4242;oak\n", "scancel": ""}}
	s := c.backend()
	id, err := s.Submit([]byte("#!/bin/sh\nexec srun -- 'hostname'\n"))
	if err != nil || id != "4242" {
		t.Fatalf("submit: %q %v", id, err)
	}
	if c.calls[0] != "sbatch --parsable" || !strings.Contains(c.stdin["sbatch"], "srun") {
		t.Errorf("the script must reach sbatch on its standard input: %v", c.calls)
	}
	if err := s.Cancel(id); err != nil || c.calls[len(c.calls)-1] != "scancel 4242" {
		t.Errorf("cancel: %v %v", err, c.calls)
	}
	for _, out := range []string{"", "Submitted batch job 7\n", "abc\n", "12 34\n"} {
		c := &cannedSlurm{t: t, answers: map[string]string{"sbatch": out}}
		if id, err := c.backend().Submit(nil); err == nil {
			t.Errorf("sbatch printing %q was read as job %q", out, id)
		}
	}
	// A job id is only ever digits, so it can be nothing else on a command line.
	for _, bad := range []string{"", "-1", "1;rm", "--all", "1 2", "all"} {
		c := &cannedSlurm{t: t}
		if _, err := c.backend().Status(bad); err == nil {
			t.Errorf("Status(%q) must be refused", bad)
		}
		if err := c.backend().Cancel(bad); err == nil {
			t.Errorf("Cancel(%q) must be refused", bad)
		}
		if len(c.calls) != 0 {
			t.Errorf("%q reached a command: %v", bad, c.calls)
		}
	}

	scontrol := func(state, exit string) string {
		return fmt.Sprintf("JobId=4242 JobName=t UserId=u(1000) JobState=%s Reason=None ExitCode=%s RunTime=00:00:03 Command=/x JobState=IGNORED\n", state, exit)
	}
	for _, tc := range []struct {
		state, exit, want string
		code              int
		detail            string
	}{
		{"PENDING", "0:0", protocol.WorkPending, -1, ""},
		{"CONFIGURING", "0:0", protocol.WorkPending, -1, ""},
		{"RUNNING", "0:0", protocol.WorkRunning, -1, ""},
		{"COMPLETING", "0:0", protocol.WorkRunning, -1, ""},
		{"COMPLETED", "0:0", protocol.WorkCompleted, 0, ""},
		{"FAILED", "3:0", protocol.WorkFailed, 3, ""},
		{"FAILED", "0:9", protocol.WorkFailed, 137, ""},
		{"TIMEOUT", "0:0", protocol.WorkFailed, 0, "walltime exceeded"},
		{"OUT_OF_MEMORY", "0:125", protocol.WorkFailed, 253, "out of memory"},
		{"NODE_FAIL", "1:0", protocol.WorkFailed, 1, "node fail"},
		{"CANCELLED", "0:0", protocol.WorkCancelled, -1, ""},
	} {
		// For a cancelled job the accounting record is asked who did it.
		c := &cannedSlurm{t: t, answers: map[string]string{"scontrol": scontrol(tc.state, tc.exit),
			"sacct": fmt.Sprintf("CANCELLED by %d\n", os.Getuid())}}
		st, err := c.backend().Status("4242")
		if err != nil || st.State != tc.want || st.Detail != tc.detail {
			t.Errorf("%s %s: %+v %v", tc.state, tc.exit, st, err)
			continue
		}
		if by := map[bool]string{true: protocol.ByOwner}[tc.want == protocol.WorkCancelled]; st.CancelledBy != by {
			t.Errorf("%s: cancelled by %q, want %q", tc.state, st.CancelledBy, by)
		}
		if tc.code >= 0 && (st.Exit == nil || st.Exit.Code != tc.code) {
			t.Errorf("%s %s: exit %+v, want %d", tc.state, tc.exit, st.Exit, tc.code)
		}
	}
	// A job the controller has forgotten is looked up in accounting.
	c = &cannedSlurm{t: t, fail: map[string]string{"scontrol": "slurm_load_jobs error: Invalid job id specified"},
		answers: map[string]string{"sacct": "CANCELLED by 1000|0:15\n"}}
	if st, err := c.backend().Status("4242"); err != nil || st.State != protocol.WorkCancelled {
		t.Errorf("from accounting: %+v %v", st, err)
	}
	if last := c.calls[len(c.calls)-1]; !strings.HasPrefix(last, "sacct ") || !strings.Contains(last, "--jobs 4242") {
		t.Errorf("accounting was not asked about the job: %v", c.calls)
	}
	// Known to neither: an error, never a guess that it finished.
	c = &cannedSlurm{t: t, fail: map[string]string{"scontrol": "Invalid job id specified"}, answers: map[string]string{"sacct": "\n"}}
	if st, err := c.backend().Status("4242"); err == nil {
		t.Errorf("a job Slurm does not know was reported as %+v", st)
	}
	c = &cannedSlurm{t: t, answers: map[string]string{"scontrol": scontrol("SOMETHING_NEW", "0:0")}}
	if st, err := c.backend().Status("4242"); err == nil {
		t.Errorf("an unknown state was reported as %+v", st)
	}
}

func TestSlurmQueue(t *testing.T) {
	for text, want := range map[string]float64{"5:00": 300, "1:00:00": 3600, "2-00:00:00": 172800,
		"1-12": 129600, "1-12:30": 131400, "30": 1800, "0:00": 0} {
		if got, ok := slurmSeconds(text); !ok || got != want {
			t.Errorf("slurmSeconds(%q) = %v %v, want %v", text, got, ok, want)
		}
	}
	for _, text := range []string{"UNLIMITED", "NOT_SET", "INVALID", "", "1:2:3:4", "x-1", "-5"} {
		if got, ok := slurmSeconds(text); ok {
			t.Errorf("slurmSeconds(%q) = %v, want no limit", text, got)
		}
	}
	// Five nodes up, two of them idle. One job on two nodes with ten minutes
	// left, one with no limit; waiting, in priority order, a four-node job
	// for an hour and a one-node job.
	c := &cannedSlurm{t: t, answers: map[string]string{"sinfo": sinfoNodes, "squeue": `RUNNING|2|1:00:00|10:00
RUNNING|1|UNLIMITED|UNLIMITED
PENDING|4|1:00:00|1:00:00
PENDING|1|30:00|30:00
`}}
	q, err := c.backend().Queue()
	if err != nil {
		t.Fatal(err)
	}
	want := QueueState{Nodes: 5, Free: 2, Jobs: []QueueJob{
		{Running: true, Nodes: 2, Seconds: 600}, {Running: true, Nodes: 1, Seconds: 0},
		{Nodes: 4, Seconds: 3600}, {Nodes: 1, Seconds: 1800}}}
	if fmt.Sprint(q) != fmt.Sprint(want) {
		t.Errorf("queue:\n got %+v\nwant %+v", q, want)
	}
	if !strings.Contains(strings.Join(c.calls, "\n"), "squeue --noheader --all --states=PENDING,RUNNING") {
		t.Errorf("every user's jobs must be read: %v", c.calls)
	}
	// And the estimate the agent would report from it. The four-node job
	// starts when the two-node job ends (600s) and runs an hour, to 4200s.
	// The one-node job behind it starts when the job with no limit is taken
	// to end (an hour) and runs to 5400s. A new one-node job therefore waits
	// for the first nodes after both: 4200s; all five are free at 5400s.
	waits := map[int]int{}
	for _, b := range WaitBuckets(q) {
		waits[b.Nodes] = b.EstWaitS
	}
	if waits[1] != 4200 || waits[5] != 5400 {
		t.Errorf("waits by job size: %v", waits)
	}
}

const slurmJob = `{"version":1,
 "resources":[{"type":"node","count":2,"with":[{"type":"slot","count":4,"label":"s","with":[{"type":"core","count":2},{"type":"gpu","count":1}]}]}],
 "tasks":[{"command":["./app","--in","a b","it's"],"slot":"s","count":{"per_slot":1}}],
 "attributes":{"system":{"duration":90,"queue":"debug","bank":"proj-1","cwd":"/work/my dir",
   "environment":{"OMP_NUM_THREADS":"2","NOTE":"a 'quoted' $HOME ` + "`id`" + `"},"job":{"name":"sim.1"}}},
 "requires":{"software":[{"type":"x","count":1}]}}`

func TestRenderSlurm(t *testing.T) {
	out, err := RenderSlurm([]byte(slurmJob), "job-7", 2)
	if err != nil {
		t.Fatal(err)
	}
	want := `#!/bin/sh
#SBATCH --job-name=sim.1
#SBATCH --comment=fluxq:job-7/2
#SBATCH --nodes=2
#SBATCH --ntasks=8
#SBATCH --cpus-per-task=2
#SBATCH --gpus-per-node=4
#SBATCH --time=2
#SBATCH --partition=debug
#SBATCH --account=proj-1
export NOTE='a '\''quoted'\'' $HOME ` + "`id`" + `'
export OMP_NUM_THREADS='2'
cd -- '/work/my dir' || exit 1
exec srun -- './app' '--in' 'a b' 'it'\''s'
`
	if got := string(out); got != want {
		t.Errorf("script:\n%s\nwant:\n%s", got, want)
	}

	// Nothing a jobspec says may become a line of its own, a directive, or
	// shell syntax.
	hostile := func(mutate string) string { return strings.Replace(slurmJob, `"queue":"debug"`, mutate, 1) }
	for name, js := range map[string]string{
		"a queue with a newline":        hostile(`"queue":"debug\n#SBATCH --uid=0"`),
		"a queue with a space":          hostile(`"queue":"debug --uid=0"`),
		"a queue that is not text":      hostile(`"queue":7`),
		"a bank with a semicolon":       strings.Replace(slurmJob, `"bank":"proj-1"`, `"bank":"p;id"`, 1),
		"a variable name with syntax":   strings.Replace(slurmJob, `"OMP_NUM_THREADS"`, `"X=1; id #"`, 1),
		"a variable that is not text":   strings.Replace(slurmJob, `"OMP_NUM_THREADS":"2"`, `"OMP_NUM_THREADS":2`, 1),
		"a NUL in the command":          strings.Replace(slurmJob, `"a b"`, `"a\u0000b"`, 1),
		"no command":                    strings.Replace(slurmJob, `"command":["./app","--in","a b","it's"]`, `"command":[]`, 1),
		"no duration":                   strings.Replace(slurmJob, `"duration":90,`, ``, 1),
		"two tasks":                     strings.Replace(slurmJob, `"tasks":[`, `"tasks":[{"command":["x"],"slot":"s","count":{"per_slot":1}},`, 1),
		"an environment that is a list": strings.Replace(slurmJob, `"environment":{"OMP_NUM_THREADS":"2","NOTE":"a 'quoted' $HOME `+"`id`"+`"}`, `"environment":["A=1"]`, 1),
	} {
		if out, err := RenderSlurm([]byte(js), "job-7", 2); err == nil {
			t.Errorf("%s was rendered:\n%s", name, out)
		}
	}
	if _, err := RenderSlurm([]byte(slurmJob), "job 7\n#SBATCH --uid=0", 1); err == nil {
		t.Error("a work id that is not an id must be refused")
	}
	// A job name that could not be a directive value is replaced, not passed on.
	out, err = RenderSlurm([]byte(strings.Replace(slurmJob, `"sim.1"`, `"x\n#SBATCH --uid=0"`, 1)), "w", 1)
	if err != nil || !strings.Contains(string(out), "#SBATCH --job-name=fluxq\n") || strings.Contains(string(out), "uid") {
		t.Errorf("a hostile job name: %v\n%s", err, out)
	}
	// A command that looks like an option is still the command.
	out, err = RenderSlurm([]byte(strings.Replace(slurmJob, `"./app"`, `"--uid=0"`, 1)), "w", 1)
	if err != nil || !strings.Contains(string(out), "exec srun -- '--uid=0' ") {
		t.Errorf("a command starting with a dash: %v\n%s", err, out)
	}
}

// The quoting is the one thing here a real program can check: a real shell
// must read the script's words back exactly as the jobspec had them. srun and
// the directives are not involved; the script's last line is run with printf
// in srun's place.
func TestRenderSlurmQuotingSurvivesARealShell(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("no sh")
	}
	args := []string{"plain", "two words", "it's", `"double"`, "$HOME", "`id`", "$(id)", "a;b", "a&&b", "back\\slash",
		"new\nline", "tab\there", "*", "~", "!", "#not-a-comment", "-n", "--", "é", "'", "''", " "}
	quoted := make([]string, len(args))
	for i, a := range args {
		q, err := shellQuote(a)
		if err != nil {
			t.Fatal(err)
		}
		quoted[i] = q
	}
	dir := t.TempDir()
	script := filepath.Join(dir, "s.sh")
	body := "printf '%s\\0' " + strings.Join(quoted, " ") + "\n"
	if err := os.WriteFile(script, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(sh, script)
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("sh: %v", err)
	}
	got := strings.Split(strings.TrimSuffix(string(out), "\x00"), "\x00")
	if len(got) != len(args) {
		t.Fatalf("the shell read %d words, want %d: %q", len(got), len(args), got)
	}
	for i := range args {
		if got[i] != args[i] {
			t.Errorf("word %d: the shell read %q, the jobspec had %q", i, got[i], args[i])
		}
	}
	if _, err := shellQuote("a\x00b"); err == nil {
		t.Error("a NUL cannot be quoted")
	}
}

func TestBackendForManager(t *testing.T) {
	for _, name := range Managers {
		be, err := BackendFor(name, Resolved{})
		if err != nil || be.Name() != name {
			t.Errorf("BackendFor(%q): %v %v", name, be, err)
		}
	}
	if _, err := BackendFor("pbs", Resolved{}); err == nil {
		t.Error("an unknown scheduler has no backend")
	}
	// Flux and Slurm hold allocations. Kubernetes does not: there the nodes
	// are made by the provisioner, and it must say so, not pretend.
	for _, be := range []Backend{Flux{}, Slurm{}} {
		if _, ok := be.(Allocator); !ok {
			t.Errorf("%s is expected to make allocations", be.Name())
		}
	}
	for _, be := range []Backend{Kubernetes{}} {
		if _, ok := be.(Allocator); ok {
			t.Errorf("%s is not expected to make allocations yet; update the docs and this test together", be.Name())
		}
	}
}
