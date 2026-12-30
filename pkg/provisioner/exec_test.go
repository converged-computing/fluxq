package provisioner

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// A stand-in for a provider's program. A fleet with a "scarce" type is
// refused; any other is ready the second time it is asked after, and its job
// is running the first time and done the second. A released request is
// billed a hundred seconds at the price it was asked for at.
const fakeProgram = `#!/bin/sh
step=$1 id=$2 dir=$3
count() { n=$(cat "$dir/$1" 2>/dev/null || echo 0); n=$((n + 1)); echo $n >"$dir/$1"; echo $n; }
case $step in
  request) echo "$4" >"$dir/price" ;;
  delivery)
    if grep -q scarce "$dir/fleet.json"; then echo '{"asked":4,"supplied":1,"refused":true,"reason":"InsufficientInstanceCapacity"}'
    elif [ "$(count asked)" -ge 2 ]; then echo '{"asked":4,"supplied":4,"ready":true}'
    else echo '{"asked":4,"supplied":2}'; fi ;;
  run) grep -q '"lmp"' "$dir/job.json" || { echo "no job to run" >&2; exit 1; } ;;
  job)
    if [ "$(count polled)" -ge 2 ]; then echo '{"state":"completed","code":0}'; else echo '{"state":"running"}'; fi ;;
  release) touch "$dir/released"; awk -v p="$(cat "$dir/price")" 'BEGIN { printf "{\"seconds\":100,\"dollars\":%.4f}\n", p * 100 / 3600 }' ;;
  *) echo "no step $step" >&2; exit 2 ;;
esac
`

func execRig(t *testing.T) (*Backend, *ExecCloud, *clock) {
	t.Helper()
	dir := t.TempDir()
	prog := filepath.Join(dir, "cloud.sh")
	if err := os.WriteFile(prog, []byte(fakeProgram), 0o700); err != nil {
		t.Fatal(err)
	}
	c := &clock{time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)}
	cloud := &ExecCloud{Label: "fake", Program: prog, Dir: filepath.Join(dir, "requests"), Now: c.now,
		Types: []Offer{{Type: "scarce.4x", Cores: 16, PricePerHour: 0.50}, {Type: "plain.4x", Cores: 16, PricePerHour: 0.90}}}
	pol := &siteagent.ProvisionPolicy{Types: []string{"scarce.4x", "plain.4x"}, MaxInstances: 4, MaxPricePerHour: 10, MaxSpendPerJob: 10}
	return &Backend{Cloud: cloud, Dir: filepath.Join(dir, "agent"), Policy: pol, Now: c.now}, cloud, c
}

func TestAProgramIsTheCloud(t *testing.T) {
	b, cloud, c := execRig(t)
	if err := os.MkdirAll(b.Dir, 0o700); err != nil {
		t.Fatal(err)
	}
	st := run(t, b, c, "w1", job(4, 16, false))
	if st.State != protocol.WorkCompleted || st.Exit == nil || st.Exit.Code != 0 {
		t.Fatalf("the job should have completed: %+v", st)
	}
	tries := b.Tries()
	if len(tries) != 2 {
		t.Fatalf("two requests were to be made, the cheaper refused: %v", tries)
	}
	if tries[0].Fleet.String() != "4 x scarce.4x" || tries[0].Outcome != "refused" || tries[0].Supplied != 1 ||
		tries[0].Reason != "InsufficientInstanceCapacity" {
		t.Errorf("first try: %+v", tries[0])
	}
	if tries[1].Fleet.String() != "4 x plain.4x" || tries[1].Outcome != "delivered" {
		t.Errorf("second try: %+v", tries[1])
	}
	// Billed by the program at the price the fleet was asked for at.
	if got, want := tries[1].Dollars, 4*0.90*100/3600; got < want-0.0001 || got > want+0.0001 {
		t.Errorf("the delivered fleet cost %.4f, want %.4f", got, want)
	}
	// Both requests were released, and each has what it was asked.
	dirs, _ := filepath.Glob(filepath.Join(cloud.Dir, "*"))
	if len(dirs) != 2 {
		t.Fatalf("a directory a request: %v", dirs)
	}
	for _, d := range dirs {
		if _, err := os.Stat(filepath.Join(d, "released")); err != nil {
			t.Errorf("%s was not released", d)
		}
		if _, err := os.Stat(filepath.Join(d, "fleet.json")); err != nil {
			t.Errorf("%s has no fleet", d)
		}
	}
}

func TestAProgramThatFailsOrHangsIsAnErrorNotAnAnswer(t *testing.T) {
	_, cloud, _ := execRig(t)
	if _, err := cloud.Request(Fleet{{"unknown.4x", 4}}); err == nil || !strings.Contains(err.Error(), "does not sell") {
		t.Errorf("a type it does not sell: %v", err)
	}
	if _, err := cloud.Delivery("../elsewhere"); err == nil {
		t.Error("a request id is not a path")
	}
	id, err := cloud.Request(Fleet{{"plain.4x", 4}})
	if err != nil {
		t.Fatal(err)
	}
	// Run with nothing a job should have: the program says why on stderr.
	if err := cloud.Run(id, []byte(`{}`)); err == nil || !strings.Contains(err.Error(), "no job to run") {
		t.Errorf("the program's own reason should come back: %v", err)
	}
	slow := filepath.Join(filepath.Dir(cloud.Program), "slow.sh")
	if err := os.WriteFile(slow, []byte("#!/bin/sh\nsleep 5\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	cloud.Program, cloud.Timeout = slow, 200*time.Millisecond
	if _, err := cloud.Delivery(id); err == nil || !strings.Contains(err.Error(), "no answer") {
		t.Errorf("a program that hangs: %v", err)
	}
}

// A program that cannot be run is the provisioner's fault: the job is handed
// back and no fleet is written down as refused.
func TestAProgramThatCannotRunIsNotARefusal(t *testing.T) {
	dir := t.TempDir()
	prog := filepath.Join(dir, "cloud.sh")
	if err := os.WriteFile(prog, []byte("#!/bin/sh\nexit 0\n"), 0o600); err != nil { // not executable
		t.Fatal(err)
	}
	c := &ExecCloud{Program: prog, Dir: filepath.Join(dir, "req"), Types: study}
	_ = os.MkdirAll(c.Dir, 0o700)
	b := &Backend{Cloud: c, Dir: dir, Policy: &siteagent.ProvisionPolicy{Types: []string{"c7a.4xlarge", "c7i.8xlarge", "c5a.8xlarge"},
		MaxInstances: 4, MaxPricePerHour: 10, MaxSpendPerJob: 5}}
	raw, _ := json.Marshal(spec(t, 4, 16, ""))
	native, _ := b.Render(raw, "w", 1)
	id, err := b.Submit(native)
	if err != nil {
		t.Fatal(err)
	}
	st, err := b.Status(id)
	if err != nil {
		t.Fatal(err)
	}
	if st.State != protocol.WorkReturned || !strings.Contains(st.Detail, "cannot reach its cloud") {
		t.Errorf("want the job handed back for the provisioner's own fault: %+v", st)
	}
	if n := len(b.Tries()); n != 0 {
		t.Errorf("no fleet was refused by the cloud, yet %d tries were written down", n)
	}
}
