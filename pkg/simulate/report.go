package simulate

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/converged-computing/fluxq/pkg/agentlink"
	"github.com/converged-computing/fluxq/pkg/manager"
	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/queue"
	"github.com/converged-computing/fluxq/pkg/score"
)

// Result is what a run produced. Times are seconds from the start of the run.
type Result struct {
	Summary Summary     `json:"summary"`
	Jobs    []JobResult `json:"jobs"`
}

// JobResult is one job of the workload, start to finish.
type JobResult struct {
	ID      string  `json:"id"`
	SubmitS float64 `json:"submit_s"`
	Nodes   int     `json:"nodes"`
	LimitS  float64 `json:"limit_s"`
	RunS    float64 `json:"run_s"`
	// State is how the job ended (completed, failed, cancelled), or
	// "unfinished" when the run ended first.
	State string `json:"state"`
	// Site is where it ran. WaitS is from its arrival at the control plane
	// until it started there, whatever happened in between; EndS is when it
	// finished. All three are absent for a job that never started.
	Site  string   `json:"site,omitempty"`
	WaitS *float64 `json:"wait_s,omitempty"`
	EndS  *float64 `json:"end_s,omitempty"`
	Cost  float64  `json:"cost"`
	// User is whose job it is, when the workload has users. Charge is what
	// the hold charged them when the job was last let go (0 under a hold
	// that charges nothing), Contested how many other jobs it competed with
	// for the same room then, and Held whether it was still waiting to be
	// let go when the run ended.
	User      string  `json:"user,omitempty"`
	Charge    float64 `json:"charge,omitempty"`
	Contested int     `json:"contested,omitempty"`
	Held      bool    `json:"held,omitempty"`
	// NotNow counts the times a site turned the job away for the time being
	// or handed it back. Tried lists each time a site took it.
	NotNow int    `json:"not_now"`
	Tried  []Try  `json:"tried"`
	Note   string `json:"note,omitempty"`
	// Weighed is how the sites stood when the job was last placed, best
	// first: what each said, and what the control plane made of it.
	Weighed []Weighed `json:"weighed,omitempty"`
}

// Weighed is one site as the control plane saw it when it placed a job.
type Weighed struct {
	Site  string  `json:"site"`
	Score float64 `json:"score"`
	// SaidWaitS is the site's own estimate of the job's wait. ExpectedWaitS
	// and Trust are the control plane's, from its record of the site.
	SaidWaitS     *int     `json:"said_wait_s,omitempty"`
	ExpectedWaitS *int     `json:"expected_wait_s,omitempty"`
	Trust         *float64 `json:"trust,omitempty"`
}

// Try is one time a site accepted a job.
type Try struct {
	Site string  `json:"site"`
	AtS  float64 `json:"at_s"`
	// Outcome: "ran", "returned" (handed back unstarted), "cancelled", or
	// "open" when the run ended with it still there.
	Outcome string `json:"outcome"`
	// HeldS is how long the site had it before it started or was given up.
	HeldS float64 `json:"held_s"`
}

// Stats summarises a set of times, in seconds.
type Stats struct {
	N      int     `json:"n"`
	Mean   float64 `json:"mean"`
	Median float64 `json:"median"`
	P95    float64 `json:"p95"`
	Max    float64 `json:"max"`
}

func stats(xs []float64) Stats {
	if len(xs) == 0 {
		return Stats{}
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	sum := 0.0
	for _, x := range s {
		sum += x
	}
	at := func(p float64) float64 { return s[int(math.Ceil(p*float64(len(s))))-1] }
	return Stats{N: len(s), Mean: round(sum / float64(len(s))), Median: at(0.5), P95: at(0.95), Max: s[len(s)-1]}
}

func round(x float64) float64 { return math.Round(x*1000) / 1000 }

type Summary struct {
	Jobs       int `json:"jobs"`
	Completed  int `json:"completed"`
	Failed     int `json:"failed"`
	Unfinished int `json:"unfinished"`
	// Wait is over the jobs that started; Turnaround (arrival to finish)
	// over those that completed.
	Wait       Stats   `json:"wait_s"`
	Turnaround Stats   `json:"turnaround_s"`
	Cost       float64 `json:"cost"`
	// NotNow is every time a site said "not now" to a job; Returned is how
	// many of those were work a site had taken and handed back unstarted.
	NotNow     int          `json:"not_now"`
	Returned   int          `json:"returned"`
	SimulatedS float64      `json:"simulated_s"`
	Ticks      int          `json:"ticks"`
	Sites      []SiteResult `json:"sites"`
}

type SiteResult struct {
	Name string `json:"name"`
	Kind string `json:"kind"`
	// Took is how many times the site accepted one of our jobs; Ran how
	// many of those started; Returned how many it handed back unstarted.
	Took      int     `json:"took"`
	Ran       int     `json:"ran"`
	Returned  int     `json:"returned"`
	NodeHours float64 `json:"node_hours"`
	Cost      float64 `json:"cost"`
	// Wait is how long the jobs that ran here waited, from arrival at the
	// control plane.
	Wait Stats `json:"wait_s"`
	// OtherJobs is how many of other users' jobs arrived here meanwhile.
	OtherJobs int `json:"other_jobs"`
	// SaidWaitS and HeldS compare the site's word with what happened, over
	// the jobs that ran here and had been given an estimate: the mean wait
	// the site estimated when each was offered, and the mean time each was
	// at the site before it started.
	SaidWaitS float64 `json:"said_wait_s"`
	HeldS     float64 `json:"held_s"`
	// Standing is the control plane's record of the site when the run
	// ended; absent with trust: off.
	Standing *agentlink.Standing `json:"standing,omitempty"`
}

func report(sc Scenario, m *manager.Manager, link *agentlink.Link, sites []*simSite, arrivals []Arrival, ids []string, ran time.Duration, ticks int) *Result {
	since := func(t time.Time) float64 { return round(t.Sub(Epoch).Seconds()) }
	type attempt struct {
		site string
		j    *simJob
	}
	tried := map[string][]attempt{}
	for _, s := range sites {
		for _, j := range s.be.record().ours {
			tried[j.work] = append(tried[j.work], attempt{s.spec.Name, j})
		}
	}
	res := &Result{Summary: Summary{Jobs: len(arrivals), SimulatedS: round(ran.Seconds()), Ticks: ticks}}
	var waits, turns []float64
	siteWaits := map[string][]float64{}
	said, held, timed := map[string]float64{}, map[string]float64{}, map[string]int{}
	for i, a := range arrivals {
		j, _ := m.Queue.Get(ids[i])
		r := JobResult{ID: ids[i], SubmitS: round(a.At.Seconds()), Nodes: a.Nodes, LimitS: a.Limit.Seconds(), RunS: a.Run.Seconds(),
			NotNow: j.Deferrals, Tried: []Try{}}
		switch j.State {
		case queue.Completed:
			r.State = "completed"
			res.Summary.Completed++
		case queue.Failed:
			r.State, r.Note = "failed", j.Note
			res.Summary.Failed++
		case queue.Cancelled:
			r.State = "cancelled"
		default:
			r.State, r.Note = "unfinished", string(j.State)+": "+j.Note
			res.Summary.Unfinished++
		}
		res.Summary.NotNow += j.Deferrals
		decision, _ := j.Decision.(score.Trace)
		for _, c := range decision.Ranked {
			wd := Weighed{Site: c.Cluster, Score: round(c.Score), SaidWaitS: c.EstWaitS, ExpectedWaitS: c.ExpectedWaitS}
			if c.Trust != nil {
				t := round(*c.Trust)
				wd.Trust = &t
			}
			r.Weighed = append(r.Weighed, wd)
		}
		list := tried[ids[i]]
		sort.SliceStable(list, func(x, y int) bool { return list[x].j.submit.Before(list[y].j.submit) })
		for _, t := range list {
			try := Try{Site: t.site, AtS: since(t.j.submit)}
			switch {
			case !t.j.start.IsZero():
				try.Outcome, try.HeldS = "ran", round(t.j.start.Sub(t.j.submit).Seconds())
				wait := round(t.j.start.Sub(Epoch.Add(a.At)).Seconds())
				r.Site, r.WaitS = t.site, &wait
				r.Cost += t.j.end.Sub(t.j.start).Hours() * float64(t.j.nodes) * priceOf(sites, t.site)
				if t.j.state == protocol.WorkCompleted {
					end := since(t.j.end)
					r.EndS = &end
				}
			case t.j.state == protocol.WorkReturned:
				try.Outcome, try.HeldS = "returned", round(t.j.end.Sub(t.j.submit).Seconds())
				res.Summary.Returned++
			case t.j.state == protocol.WorkCancelled:
				try.Outcome = "cancelled"
			default:
				try.Outcome = "open"
			}
			r.Tried = append(r.Tried, try)
		}
		// What each site had estimated, from the control plane's own record
		// of the attempt that ran.
		for n := 1; n <= j.Reschedules+j.Deferrals+1; n++ {
			if w, ok := link.Store.GetWork(ids[i], n); ok && w.EstWaitS != nil && w.Cluster == r.Site && len(r.Tried) > 0 &&
				(w.State == queue.Completed || w.State == queue.Failed || w.State == queue.Running) {
				said[r.Site] += float64(*w.EstWaitS)
				held[r.Site] += r.Tried[len(r.Tried)-1].HeldS
				timed[r.Site]++
			}
		}
		r.Cost = round(r.Cost)
		if r.WaitS != nil {
			waits = append(waits, *r.WaitS)
			siteWaits[r.Site] = append(siteWaits[r.Site], *r.WaitS)
		}
		if r.State == "completed" && r.EndS != nil {
			turns = append(turns, round(*r.EndS-r.SubmitS))
		}
		res.Jobs = append(res.Jobs, r)
	}
	res.Summary.Wait, res.Summary.Turnaround = stats(waits), stats(turns)
	for _, s := range sites {
		rec := s.be.record()
		sr := SiteResult{Name: s.spec.Name, Kind: s.spec.Kind, Took: len(rec.ours), NodeHours: round(rec.nodeSeconds / 3600),
			Cost: round(rec.cost), OtherJobs: rec.background, Wait: stats(siteWaits[s.spec.Name])}
		if n := timed[s.spec.Name]; n > 0 {
			sr.SaidWaitS, sr.HeldS = round(said[s.spec.Name]/float64(n)), round(held[s.spec.Name]/float64(n))
		}
		if st, ok := link.Standing(s.spec.Name, 0); ok {
			st.ExpectedWaitS = nil
			st.Trust, st.WaitFactor = round(st.Trust), round(st.WaitFactor)
			sr.Standing = &st
		}
		for _, j := range rec.ours {
			if !j.start.IsZero() {
				sr.Ran++
			}
			if j.state == protocol.WorkReturned {
				sr.Returned++
			}
		}
		res.Summary.Cost += rec.cost
		res.Summary.Sites = append(res.Summary.Sites, sr)
	}
	res.Summary.Cost = round(res.Summary.Cost)
	return res
}

func priceOf(sites []*simSite, name string) float64 {
	for _, s := range sites {
		if s.spec.Name == name {
			return s.spec.PricePerNodeHour
		}
	}
	return 0
}

func clockText(s float64) string {
	d := time.Duration(s * float64(time.Second)).Round(time.Second)
	return d.String()
}

// Text is the summary for a person to read.
func (r *Result) Text() string {
	var b strings.Builder
	s := r.Summary
	fmt.Fprintf(&b, "%d jobs over %s of simulated time: %d completed, %d failed, %d unfinished\n",
		s.Jobs, clockText(s.SimulatedS), s.Completed, s.Failed, s.Unfinished)
	fmt.Fprintf(&b, "wait (arrival to start):   mean %s   median %s   95%% under %s   longest %s\n",
		clockText(s.Wait.Mean), clockText(s.Wait.Median), clockText(s.Wait.P95), clockText(s.Wait.Max))
	fmt.Fprintf(&b, "turnaround (to finish):    mean %s   median %s   95%% under %s\n",
		clockText(s.Turnaround.Mean), clockText(s.Turnaround.Median), clockText(s.Turnaround.P95))
	fmt.Fprintf(&b, "a site said \"not now\" %d times; %d of those were work handed back unstarted\n", s.NotNow, s.Returned)
	fmt.Fprintf(&b, "cost of our work: %.2f\n\n", s.Cost)
	w := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "SITE\tKIND\tTOOK\tRAN\tHANDED BACK\tMEDIAN WAIT\tSAID / WAS\tNODE-HOURS\tCOST\tOTHERS' JOBS")
	for _, x := range s.Sites {
		fmt.Fprintf(w, "%s\t%s\t%d\t%d\t%d\t%s\t%s / %s\t%.1f\t%.2f\t%d\n", x.Name, x.Kind, x.Took, x.Ran, x.Returned,
			clockText(x.Wait.Median), clockText(x.SaidWaitS), clockText(x.HeldS), x.NodeHours, x.Cost, x.OtherJobs)
	}
	w.Flush()
	b.WriteString("SAID / WAS: the mean wait the site estimated for the jobs that ran there, and the mean they had\n")
	return b.String()
}
