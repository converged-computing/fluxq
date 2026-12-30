package matcher

import (
	"runtime"
	"sort"
	"sync"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/jobspec"
)

// A cluster is a set of graphs, one a subsystem, and asking whether a job is
// satisfied by one of them changes nothing: so they are all asked at the
// same time, every subsystem of every cluster, and an Evaluate takes as long
// as the slowest of them and not as long as their sum.

// together runs pieces of work at the same time, as many at once as there
// are processors. Wait returns when all of them have finished.
type together struct {
	wg  sync.WaitGroup
	sem chan struct{}
}

func newTogether() *together {
	return &together{sem: make(chan struct{}, runtime.GOMAXPROCS(0))}
}

// Go starts f, waiting for a place if as many are running as may.
func (t *together) Go(f func()) {
	t.wg.Add(1)
	t.sem <- struct{}{}
	go func() {
		defer func() { <-t.sem; t.wg.Done() }()
		f()
	}()
}

func (t *together) Wait() { t.wg.Wait() }

// required is the subsystems a job requires, in order: the order they are
// asked in, and the order a candidate lists them in.
func required(js jobspec.Jobspec) []string {
	subs := make([]string, 0, len(js.Requires))
	for sub := range js.Requires {
		subs = append(subs, sub)
	}
	sort.Strings(subs)
	return subs
}

// gate sorts a cluster's answers into what matched and what is missing, and
// says whether every subsystem the job requires was satisfied.
func gate(c *Candidate, subs []string, ok []bool) bool {
	all := true
	for k, sub := range subs {
		if ok[k] {
			c.Matched = append(c.Matched, sub)
		} else {
			c.Missing = append(c.Missing, sub)
			all = false
		}
	}
	return all
}

// satisfyAll asks every cluster's graphs for the subsystems a job requires,
// all at the same time: ok[i][k] is whether cluster i satisfies subs[k].
func satisfyAll(run *together, clusters []graph.ClusterGraph, js jobspec.Jobspec, subs []string) [][]bool {
	ok := make([][]bool, len(clusters))
	for i, cg := range clusters {
		ok[i] = make([]bool, len(subs))
		for k, sub := range subs {
			run.Go(func() { ok[i][k] = SubsystemSatisfies(cg, sub, js.Requires[sub]) })
		}
	}
	return ok
}
