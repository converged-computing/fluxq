package matcher_test

import (
	"reflect"
	"sort"
	"testing"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/matcher"
)

// counted is a feasibility engine that writes down which clusters each
// question was about.
type counted struct {
	*matcher.SimMatcher
	asked [][]string
}

func (c *counted) Evaluate(js jobspec.Jobspec) []matcher.Candidate {
	out := c.SimMatcher.Evaluate(js)
	var ids []string
	for _, cand := range out {
		ids = append(ids, cand.Cluster)
	}
	c.asked = append(c.asked, ids)
	return out
}

func (c *counted) EvaluateOn(js jobspec.Jobspec, clusters []string) []matcher.Candidate {
	c.asked = append(c.asked, append([]string(nil), clusters...))
	return c.SimMatcher.EvaluateOn(js, clusters)
}

func (c *counted) last() []string {
	if len(c.asked) == 0 {
		return nil
	}
	l := append([]string(nil), c.asked[len(c.asked)-1]...)
	sort.Strings(l)
	return l
}

// Asked about some clusters, every engine gives for them what it gives when
// asked about all, and says nothing of the others.
func TestAskedAboutSomeClustersTheAnswerIsTheSame(t *testing.T) {
	fleet := func() *graph.Fleet {
		return graph.NewFleet(
			mkCluster(t, "tiny", nil, graph.NodeSpec{Count: 1, Cores: 4}),
			mkCluster(t, "wide", nil, graph.NodeSpec{Count: 16, Cores: 8}),
			mkCluster(t, "fat", nil, graph.NodeSpec{Count: 2, Cores: 64, MemGB: 512}),
			mkCluster(t, "gpu", nil, graph.NodeSpec{Count: 4, Cores: 32, GPUs: 4, MemGB: 128}),
		)
	}
	jobs := []jobspec.Jobspec{containmentJob(1, 4), containmentJob(2, 8), containmentJob(4, 32), containmentJob(2, 64), containmentJob(17, 1)}
	for name, e := range engines {
		t.Run(name, func(t *testing.T) {
			m, err := e.mk(fleet())
			if err != nil {
				t.Fatal(err)
			}
			for _, js := range jobs {
				all := map[string]matcher.Candidate{}
				for _, c := range m.Evaluate(js) {
					all[c.Cluster] = c
				}
				for _, some := range [][]string{{"wide"}, {"gpu", "tiny"}, {"fat", "nowhere"}, {"tiny", "wide", "fat", "gpu"}} {
					got := matcher.EvaluateOn(m, js, some)
					want := 0
					for _, id := range some {
						if _, ok := all[id]; ok {
							want++
						}
					}
					if len(got) != want {
						t.Fatalf("asked about %v: %d answers, want %d", some, len(got), want)
					}
					for _, c := range got {
						if !reflect.DeepEqual(c, all[c.Cluster]) {
							t.Errorf("asked about %v, %s: %+v; asked about all: %+v", some, c.Cluster, c, all[c.Cluster])
						}
					}
				}
				if got := matcher.EvaluateOn(m, js, nil); got != nil {
					t.Errorf("asked about no cluster: %+v", got)
				}
			}
		})
	}
}

// Whether a cluster could run a job is asked of its graphs once: again only
// when one of that cluster's graphs has changed, and never for a second job
// that asks for the same resources.
func TestAGraphIsNotAskedTheSameThingTwice(t *testing.T) {
	// Sites with their own schedulers: nothing is allocated from here.
	shared := map[string]string{"reserve": "false"}
	eng := &counted{SimMatcher: matcher.NewSim(nil)}
	m := matcher.Compose(eng, matcher.NewSim(nil))
	for _, c := range []graph.ClusterGraph{
		mkCluster(t, "small", shared, graph.NodeSpec{Count: 2, Cores: 8}),
		mkCluster(t, "big", shared, graph.NodeSpec{Count: 8, Cores: 32}),
		mkCluster(t, "other", shared, graph.NodeSpec{Count: 8, Cores: 32}),
	} {
		if err := m.AddCluster(c); err != nil {
			t.Fatal(err)
		}
	}
	feasible := func(cands []matcher.Candidate) map[string]bool {
		out := map[string]bool{}
		for _, c := range cands {
			out[c.Cluster] = c.Feasible
		}
		return out
	}
	job := containmentJob(4, 16)

	// Only the clusters named are asked.
	got := matcher.EvaluateOn(m, job, []string{"small", "big"})
	if want := []string{"big", "small"}; !reflect.DeepEqual(eng.last(), want) {
		t.Fatalf("asked %v, want %v", eng.last(), want)
	}
	if f := feasible(got); !reflect.DeepEqual(f, map[string]bool{"small": false, "big": true}) {
		t.Fatalf("answers: %v", f)
	}
	// Asked again, with one more cluster: only the new one is asked, and the
	// answers for the others are as they were.
	questions := len(eng.asked)
	got = m.Evaluate(job)
	if want := []string{"other"}; !reflect.DeepEqual(eng.last(), want) || len(eng.asked) != questions+1 {
		t.Fatalf("asked %v, want only %v", eng.asked[questions:], want)
	}
	if f := feasible(got); !reflect.DeepEqual(f, map[string]bool{"small": false, "big": true, "other": true}) {
		t.Fatalf("answers: %v", f)
	}
	for _, c := range got {
		if c.Feasible && !c.FreeNow {
			t.Errorf("%s is not ours to allocate: a feasible one is worth offering to: %+v", c.Cluster, c)
		}
	}
	// A different job that asks for the same resources: nobody is asked.
	same := containmentJob(4, 16)
	same.Tasks = []jobspec.Task{{Command: []string{"another", "program"}}}
	questions = len(eng.asked)
	if f := feasible(m.Evaluate(same)); !f["big"] || f["small"] || len(eng.asked) != questions {
		t.Fatalf("same resources, another program: asked %v, answers %v", eng.asked[questions:], f)
	}
	// A job that asks for something else is asked about.
	if f := feasible(m.Evaluate(containmentJob(2, 8))); !f["small"] || len(eng.asked) != questions+1 {
		t.Fatalf("other resources: asked %v, answers %v", eng.asked[questions:], f)
	}

	// small's graph changes (it reports more nodes): it is asked again, the
	// others are not, and the answer is the new one.
	bigger := mkCluster(t, "small", nil, graph.NodeSpec{Count: 4, Cores: 16})
	if err := m.AddSubsystem("small", graph.ContainmentSubsystem, bigger.Containment(), true); err != nil {
		t.Fatal(err)
	}
	questions = len(eng.asked)
	got = m.Evaluate(job)
	if want := []string{"small"}; !reflect.DeepEqual(eng.last(), want) || len(eng.asked) != questions+1 {
		t.Fatalf("after small changed: asked %v, want only %v", eng.asked[questions:], want)
	}
	if f := feasible(got); !f["small"] {
		t.Fatalf("small now has the nodes: %v", f)
	}

	// With remembering off every question goes to the graphs.
	m.(matcher.Rememberer).Remember(false)
	questions = len(eng.asked)
	m.Evaluate(job)
	m.Evaluate(job)
	if len(eng.asked) != questions+2 {
		t.Fatalf("remembering off: %d questions for 2", len(eng.asked)-questions)
	}
}

// What is free on a cluster allocated from here is never an old answer: it
// is asked for each time, whether one engine does both jobs or two do.
func TestWhatIsFreeOnAnOwnedClusterIsAlwaysAsked(t *testing.T) {
	cases := map[string]func() matcher.Matcher{
		"one engine": func() matcher.Matcher { s := matcher.NewSim(nil); return matcher.Compose(s, s) },
		"two":        func() matcher.Matcher { return matcher.Compose(matcher.NewSim(nil), matcher.NewSim(nil)) },
	}
	for name, mk := range cases {
		t.Run(name, func(t *testing.T) {
			m := mk()
			if err := m.AddCluster(mkCluster(t, "ours", map[string]string{"reserve": "all"}, graph.NodeSpec{Count: 4, Cores: 16})); err != nil {
				t.Fatal(err)
			}
			job := containmentJob(4, 16)
			free := func() bool {
				for _, c := range m.Evaluate(job) {
					if c.Cluster == "ours" {
						if !c.Feasible || !c.Owned {
							t.Fatalf("ours should be feasible and owned: %+v", c)
						}
						return c.FreeNow
					}
				}
				t.Fatal("no answer for ours")
				return false
			}
			if !free() {
				t.Fatal("empty: the job fits now")
			}
			alloc, ok, err := m.Allocate(job, "ours")
			if err != nil || !ok {
				t.Fatalf("allocate: %v %v", ok, err)
			}
			if free() {
				t.Fatal("all four nodes are taken: the job does not fit now")
			}
			if err := m.Free(alloc.ID); err != nil {
				t.Fatal(err)
			}
			if !free() {
				t.Fatal("freed: the job fits again")
			}
		})
	}
}
