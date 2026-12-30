package provisioner

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

func spec(t *testing.T, nodes, cores int, user string) jobspec.Jobspec {
	t.Helper()
	raw := `{"version":1,
	 "resources":[{"type":"node","count":` + itoa(nodes) + `,"with":[{"type":"slot","count":1,"label":"default","with":[{"type":"core","count":` + itoa(cores) + `}]}]}],
	 "tasks":[{"command":["lmp"],"slot":"default","count":{"per_slot":1}}],
	 "attributes":{"system":{"duration":600},"user":{` + user + `}}}`
	var js jobspec.Jobspec
	if err := json.Unmarshal([]byte(raw), &js); err != nil {
		t.Fatal(err)
	}
	return js
}

func itoa(n int) string { b, _ := json.Marshal(n); return string(b) }

// The mixed-fleet study's types, with its times on demand (s).
var study = []Offer{
	{Type: "c7i.8xlarge", Cores: 16, PricePerHour: 1.428, Seconds: 72},
	{Type: "c7a.4xlarge", Cores: 16, PricePerHour: 0.821, Seconds: 79},
	{Type: "c5a.8xlarge", Cores: 16, PricePerHour: 1.232, Seconds: 106},
}

// A job is given fleets of more than one type only if the user signed for it.
func TestFleetsMixOnlyWhenSigned(t *testing.T) {
	if got := Fleets(spec(t, 4, 16, ""), study); len(got) != 3 {
		t.Fatalf("not signed for mixing: one fleet a type, got %d", len(got))
	}
	got := Fleets(spec(t, 4, 16, `"mix":true`), study)
	// 3 of one type, and the splits of 4 among 3 types that use two or more:
	// C(6,2) = 15 in all, less the 3 of one type.
	if len(got) != 15 {
		t.Fatalf("signed for mixing: want 15 fleets, got %d", len(got))
	}
	seen := map[string]bool{}
	for _, c := range got {
		if c.Fleet.Instances() != 4 || seen[c.Fleet.String()] {
			t.Errorf("a fleet of 4, each once: %s", c.Fleet)
		}
		seen[c.Fleet.String()] = true
	}
	for _, c := range got {
		if c.Fleet.String() == "3 x c7i.8xlarge + 1 x c5a.8xlarge" {
			if c.Seconds != 106 || c.PricePerHour < 3*1.428+1.232-1e-9 || c.PricePerHour > 3*1.428+1.232+1e-9 {
				t.Errorf("a mix runs at its slowest type's time and costs the sum: %+v", c)
			}
			return
		}
	}
	t.Error("3 c7i + 1 c5a is one of the mixes")
}

// With time free the cheapest run comes first; with time dear, the soonest.
func TestWeightedTradesDollarsForTime(t *testing.T) {
	cands := Fleets(spec(t, 4, 16, `"mix":true`), study)
	now := time.Now()
	if got := (Weighted{}).Order(cands, nil, now)[0].Fleet.String(); got != "4 x c7a.4xlarge" {
		t.Errorf("cost of a run: want 4 x c7a.4xlarge first, got %s", got)
	}
	if got := (Weighted{PerHour: 1000}).Order(cands, nil, now)[0].Fleet.String(); got != "4 x c7i.8xlarge" {
		t.Errorf("time dear: want 4 x c7i.8xlarge first, got %s", got)
	}
	// Unknown times go last.
	odd := append([]Candidate{{Fleet: Fleet{{"x", 4}}, PricePerHour: 0.01}}, cands...)
	if o := (Weighted{}).Order(odd, nil, now); o[len(o)-1].Fleet.String() != "4 x x" {
		t.Errorf("a fleet of unknown time comes last: %s", o[len(o)-1].Fleet)
	}
}

// instant is a cloud whose every fleet comes at once and whose job is over
// as soon as it starts.
type instant struct{ released int }

func (c *instant) Name() string                  { return "instant" }
func (c *instant) Offers() []Offer               { return study }
func (c *instant) Request(Fleet) (string, error) { return "r1", nil }
func (c *instant) Delivery(string) (Delivery, error) {
	return Delivery{Asked: 4, Supplied: 4, Ready: true}, nil
}
func (c *instant) Run(string, []byte) error { return nil }
func (c *instant) Job(string) (siteagent.JobStatus, error) {
	return siteagent.JobStatus{State: protocol.WorkCompleted, Exit: &protocol.Exit{}}, nil
}
func (c *instant) Release(string) (Bill, error) {
	c.released++
	return Bill{Seconds: 1, Dollars: 0.01}, nil
}

// A job over before it is first asked after still has its fleet released and
// its try written down before it is reported over.
func TestAJobOverAtOnceIsReleasedBeforeItIsReported(t *testing.T) {
	c := &instant{}
	b := &Backend{Cloud: c, Dir: t.TempDir(), Policy: &siteagent.ProvisionPolicy{Types: []string{"c7a.4xlarge", "c7i.8xlarge", "c5a.8xlarge"},
		MaxInstances: 4, MaxPricePerHour: 10, MaxSpendPerJob: 5}}
	raw, _ := json.Marshal(spec(t, 4, 16, ""))
	native, err := b.Render(raw, "w", 1)
	if err != nil {
		t.Fatal(err)
	}
	id, err := b.Submit(native)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		st, err := b.Status(id)
		if err != nil {
			t.Fatal(err)
		}
		if st.Over() {
			if c.released != 1 || len(b.Tries()) != 1 || b.Tries()[0].Outcome != "delivered" {
				t.Fatalf("reported over with released=%d tries=%+v", c.released, b.Tries())
			}
			return
		}
	}
	t.Fatal("never over")
}

// scarce is a cloud that never supplies one type, and says which.
type scarce struct {
	instant
	no    string
	asked []string
	last  Fleet
}

func (c *scarce) Request(f Fleet) (string, error) {
	c.last = f
	c.asked = append(c.asked, f.String())
	return "r", nil
}
func (c *scarce) Delivery(string) (Delivery, error) {
	if c.last.Counts()[c.no] > 0 {
		return Delivery{Asked: 4, Refused: true, Short: []string{c.no}}, nil
	}
	return Delivery{Asked: 4, Supplied: 4, Ready: true}, nil
}

// A type the cloud has just refused for a job is not asked for again in a
// mix for that job: the next fleet is the best one without it.
func TestATypeRefusedIsLeftOutOfTheNextFleets(t *testing.T) {
	c := &scarce{no: "c7i.8xlarge"}
	b := &Backend{Cloud: c, Dir: t.TempDir(), Strategy: Weighted{PerHour: 1000},
		Policy: &siteagent.ProvisionPolicy{Types: []string{"c7a.4xlarge", "c7i.8xlarge", "c5a.8xlarge"},
			MaxInstances: 4, MaxPricePerHour: 10, MaxSpendPerJob: 5}}
	raw, _ := json.Marshal(spec(t, 4, 16, `"mix":true`))
	native, _ := b.Render(raw, "w", 1)
	id, err := b.Submit(native)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		if st, _ := b.Status(id); st.Over() {
			break
		}
	}
	if len(c.asked) != 2 || c.asked[0] != "4 x c7i.8xlarge" || c.asked[1] != "4 x c7a.4xlarge" {
		t.Fatalf("want c7i asked once, then the best fleet without it: %v", c.asked)
	}
}

// A type's Most (its node group's largest size) bounds every fleet: no fleet
// of it alone beyond that, and no more of it in a mix.
func TestNoFleetAsksForMoreOfATypeThanCanBeHad(t *testing.T) {
	offers := []Offer{{Type: "a", Cores: 16, PricePerHour: 1, Most: 2}, {Type: "b", Cores: 16, PricePerHour: 2}, {Type: "big", Cores: 32, PricePerHour: 3, Most: 1}}
	got := Fleets(spec(t, 4, 16, `"mix":true,"repack":true`), offers)
	names := map[string]bool{}
	for _, c := range got {
		names[c.Fleet.String()] = true
		if c.Fleet.Counts()["a"] > 2 || c.Fleet.Counts()["big"] > 1 {
			t.Errorf("over what can be had: %s", c.Fleet)
		}
	}
	if !names["4 x b"] || !names["2 x a + 2 x b"] || !names["1 x a + 3 x b"] || len(got) != 3 {
		t.Errorf("4 b, and the mixes with one or two a; not 4 a, not 2 big: %v", names)
	}
}

// A job that asks for fewer cores a node than any type has runs on a type
// with more; where a type fits exactly, only that one is offered as written.
func TestASmallJobRunsOnATypeWithMoreCores(t *testing.T) {
	offers := []Offer{{Type: "small", Cores: 4, PricePerHour: 0.25}, {Type: "large", Cores: 16, PricePerHour: 1.5}}
	var one, four, big jobspec.Jobspec
	for js, cores := range map[*jobspec.Jobspec]int{&one: 1, &four: 4, &big: 32} {
		raw := fmt.Sprintf(`{"version":1,"resources":[{"type":"node","count":2,"with":[{"type":"slot","count":1,"label":"d","with":[{"type":"core","count":%d}]}]}],"tasks":[{"command":["true"],"slot":"d","count":{"per_slot":1}}]}`, cores)
		if err := json.Unmarshal([]byte(raw), js); err != nil {
			t.Fatal(err)
		}
	}
	names := func(cs []Candidate) string {
		var out []string
		for _, c := range cs {
			out = append(out, c.Fleet.String())
		}
		return strings.Join(out, "; ")
	}
	if got := names(Fleets(one, offers)); got != "2 x small; 2 x large" {
		t.Errorf("one core a node: %q", got)
	}
	if got := names(Fleets(four, offers)); got != "2 x small" {
		t.Errorf("four cores a node, which small has exactly: %q", got)
	}
	if got := names(Fleets(big, offers)); got != "" {
		t.Errorf("more cores a node than any type has: %q", got)
	}
}
