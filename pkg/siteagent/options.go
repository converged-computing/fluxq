package siteagent

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"sigs.k8s.io/yaml"
)

// How an agent runs is kept in a file beside its key, so starting it is the
// same command every time and the choices are written down where the site's
// owner can read them. `fluxq agent init` writes the file with every option
// present, explained, and commented out at its default; a flag on
// `fluxq agent run` overrides the file for that run.
//
// This is not the site's policy. policy.json says what the site will run and
// for whom; this says how the agent goes about it. Nothing here can let in
// work that policy refuses.

// OptionsPath is the options file of an agent directory.
func OptionsPath(dir string) string { return filepath.Join(dir, "agent.yaml") }

// Options are the choices in the file. A nil field was not set there.
type Options struct {
	LongPoll         *bool              `json:"long_poll,omitempty"`
	Wait             *string            `json:"wait,omitempty"`
	DeclineOverWait  *string            `json:"decline_over_wait,omitempty"`
	ReturnAfter      *string            `json:"return_after,omitempty"`
	PricePerNodeHour *float64           `json:"price_per_node_hour,omitempty"`
	OnTimeout        *string            `json:"on_timeout,omitempty"`
	Kubernetes       *KubernetesOptions `json:"kubernetes,omitempty"`
}

// KubernetesOptions are read only by an agent whose site is Kubernetes.
type KubernetesOptions struct {
	Kubeconfig string `json:"kubeconfig,omitempty"`
	Context    string `json:"context,omitempty"`
	Namespace  string `json:"namespace,omitempty"`
	Image      string `json:"image,omitempty"`
}

// OptionsTemplate is the file `agent init` writes. Every option is here, at
// its default, commented out. Keep it in step with Options: a test reads each
// line back.
const OptionsTemplate = `# Options for this site's agent: how ` + "`fluxq agent run`" + ` behaves here.
#
# Every option is listed below at its default and commented out. To change
# one, remove the "#" in front of it and edit the value. A flag given to
# ` + "`fluxq agent run`" + ` overrides this file for that run, and
# ` + "`fluxq agent options --dir <this directory>`" + ` shows what is in effect.
#
# This is not the site's policy. policy.json (beside this file) says what
# work the site will run and for whom, and is always checked first. Nothing
# here can let in work that policy refuses.

# How the agent collects work from the control plane.
#   false  ask on a fixed interval (the interval is set by the control plane)
#   true   let the control plane hold each request open until there is work,
#          so an offer arrives at once. Needs a network path that allows a
#          request to stay open for up to one interval.
# Flag: --long-poll
#long_poll: false

# What the agent says about how long a job would wait in the site's queue.
#   scheduler only what the site's own scheduler says, and nothing where it
#             says nothing. For a new job: Slurm is asked when it would
#             start; Flux cannot be asked, so the wait is the median its
#             scheduler plans for the jobs of that size already waiting. For
#             each waiting job: the start time the scheduler has planned.
#   fcfs      a model worked out by the agent, not the scheduler's word: the
#             queue played forward with backfill, each job taken to run to
#             its time limit. It has been wrong in both directions.
#   windowed  that model, corrected by how this agent's recent jobs fared.
# Flag: --wait
#wait: scheduler

# Turn away work that policy allows when the site expects it to wait in the
# shared queue longer than this, so the control plane places it somewhere it
# starts sooner. A duration such as 30m or 2h. 0s takes everything that
# policy allows. Work for an allocation you hold is never turned away.
# Flag: --decline-over-wait
#decline_over_wait: 0s

# Hand back work the site took that has still not started after this long in
# the shared queue: the agent removes it from the queue and the control plane
# places it somewhere else (it may come back here later). A duration such as
# 30m or 2h. 0s leaves a job queued for as long as the scheduler keeps it. A
# job that has started is never taken back, nor is work in an allocation you
# hold.
# Flag: --return-after
#return_after: 0s

# What one node here costs you for an hour, in whatever unit you count cost
# in (dollars for a cloud; 0 for a cluster where your time is already
# granted). It is told to the control plane, which can weigh it against how
# long a job would wait when choosing between sites (fluxq serve --scorer
# cost). -1 says nothing about price.
# Flag: --price
#price_per_node_hour: -1

# What the site advises when a job reaches its time limit here: "stop" (the
# job is over; running it again would only repeat it) or "elsewhere" (the
# control plane runs it at another site and does not send it here again).
# "elsewhere" is for a site where a job can hang, in its launch or on a bad
# node, and be ended by the limit having done nothing; it also means a job
# that was only given too little time is run a second time somewhere else,
# so set it where the jobs' limits are known to be generous. No flag: set it
# here.
#on_timeout: stop

# Only for a site enrolled with --manager kubernetes. Ignored otherwise.
#kubernetes:
#  # The kubeconfig file and the context in it to use. Empty is kubectl's
#  # own default (the KUBECONFIG variable or ~/.kube/config, and its current
#  # context).
#  kubeconfig: ""
#  context: ""
#  # The namespace jobs are created in. The agent needs permission there to
#  # create, read and delete Jobs and to read Pods, and permission to list
#  # Nodes.
#  namespace: default
#  # The container image for a job that names none (a jobspec names one in
#  # attributes.user.image). Empty refuses such a job.
#  image: ""
`

// LoadOptions reads an options file. A file that does not exist is no
// options at all, which is every default. A key the agent does not know is
// an error: a misspelt option silently ignored is worse than a refusal.
func LoadOptions(path string) (Options, error) {
	var o Options
	blob, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return o, nil
	}
	if err != nil {
		return o, err
	}
	if err := yaml.UnmarshalStrict(blob, &o); err != nil {
		return o, fmt.Errorf("%s: %w", path, err)
	}
	if _, err := o.resolve(); err != nil {
		return o, fmt.Errorf("%s: %w", path, err)
	}
	return o, nil
}

// Resolved is Options with every default filled in and every value checked.
type Resolved struct {
	LongPoll        bool
	Wait            string
	DeclineOverWait time.Duration
	ReturnAfter     time.Duration
	// PricePerNodeHour is negative when the site says nothing about price.
	PricePerNodeHour float64
	// TimeoutElsewhere says a job that reached its time limit here should
	// be run somewhere else (on_timeout: elsewhere).
	TimeoutElsewhere bool
	Kubernetes       KubernetesOptions
}

// Resolve fills in the defaults and checks the values.
func (o Options) Resolve() (Resolved, error) { return o.resolve() }

func (o Options) resolve() (Resolved, error) {
	r := Resolved{Wait: "scheduler", PricePerNodeHour: -1, Kubernetes: KubernetesOptions{Namespace: "default"}}
	if p := o.PricePerNodeHour; p != nil {
		switch {
		case *p == -1:
		case *p < 0 || *p > 1e9:
			return r, errors.New("price_per_node_hour must be 0 or more (or -1 to say nothing)")
		default:
			r.PricePerNodeHour = *p
		}
	}
	if o.LongPoll != nil {
		r.LongPoll = *o.LongPoll
	}
	if o.Wait != nil {
		r.Wait = *o.Wait
	}
	if _, err := WaitEstimatorFor(r.Wait); err != nil {
		return r, fmt.Errorf("wait: %w", err)
	}
	if o.DeclineOverWait != nil {
		d, err := time.ParseDuration(*o.DeclineOverWait)
		if err != nil {
			return r, fmt.Errorf("decline_over_wait: %q is not a duration such as 30m", *o.DeclineOverWait)
		}
		if d < 0 {
			return r, errors.New("decline_over_wait cannot be negative")
		}
		r.DeclineOverWait = d
	}
	if o.ReturnAfter != nil {
		d, err := time.ParseDuration(*o.ReturnAfter)
		if err != nil {
			return r, fmt.Errorf("return_after: %q is not a duration such as 30m", *o.ReturnAfter)
		}
		if d < 0 {
			return r, errors.New("return_after cannot be negative")
		}
		r.ReturnAfter = d
	}
	if o.OnTimeout != nil {
		switch *o.OnTimeout {
		case "stop":
		case "elsewhere":
			r.TimeoutElsewhere = true
		default:
			return r, fmt.Errorf("on_timeout: %q is neither stop nor elsewhere", *o.OnTimeout)
		}
	}
	if k := o.Kubernetes; k != nil {
		r.Kubernetes = *k
		if r.Kubernetes.Namespace == "" {
			r.Kubernetes.Namespace = "default"
		}
	}
	return r, nil
}

// WriteOptionsTemplate writes the commented template into an agent directory
// unless an options file is already there. It reports whether it wrote one.
func WriteOptionsTemplate(dir string) (bool, error) {
	path := OptionsPath(dir)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if _, err := f.WriteString(OptionsTemplate); err != nil {
		f.Close()
		return false, err
	}
	return true, f.Close()
}

// Apply sets an opened agent up as the options say.
func (r Resolved) Apply(a *Agent) error {
	est, err := WaitEstimatorFor(r.Wait)
	if err != nil {
		return err
	}
	a.Config.LongPoll = a.Config.LongPoll || r.LongPoll
	a.Estimator = est
	a.QueueEvery = time.Minute
	a.ReturnAfter = r.ReturnAfter
	a.OnFailure = nil
	if r.TimeoutElsewhere {
		a.OnFailure = TimeoutElsewhere
	}
	a.Price = nil
	if r.PricePerNodeHour >= 0 {
		price := r.PricePerNodeHour
		a.Price = &price
	}
	a.Decider = nil
	if r.DeclineOverWait > 0 {
		a.Decider = DeclineOverWait{MaxWaitS: int(r.DeclineOverWait / time.Second)}
	}
	return nil
}
