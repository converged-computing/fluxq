package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/converged-computing/fluxq/pkg/provisioner"
	"github.com/converged-computing/fluxq/pkg/provisioner/nodegroups"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// provisionerManager is the manager a provisioner is enrolled with
// (`fluxq enroll --provisioner`).
const provisionerManager = "provisioner"

// provisionerFile is a provisioner's own settings, in its agent directory:
// its cloud, what that cloud sells, and how it chooses. What it may create
// is the site policy's provision section, not this file's.
//
// The cloud is one of two. node_groups is a cluster that stands empty, its
// node groups made ahead by its owner, which the provisioner scales
// (pkg/provisioner/nodegroups):
//
//	{"node_groups": {"provider": "eks", "cluster": "potpourri", "region": "us-east-2",
//	                 "template": "minicluster.yaml"},
//	 "offers": [{"type": "c7a.4xlarge", "cores": 16, "price_per_hour": 0.82, "seconds": 79},
//	            {"type": "c7a.4xlarge:spot", "cores": 16, "price_per_hour": 0.30, "seconds": 79}],
//	 "strategy": "weighted", "per_hour": 10, "by_record": true,
//	 "decide": "expected", "max_wait": "30m",
//	 "give_up_after": "10m", "max_tries": 4}
//
// program is a program that does each step itself (pkg/provisioner.ExecCloud),
// for a provider there is no code for here:
//
//	{"program": "/path/to/cloud", "offers": [...]}
type provisionerFile struct {
	Program    string              `json:"program,omitempty"`
	NodeGroups *nodeGroupsFile     `json:"node_groups,omitempty"`
	Offers     []provisioner.Offer `json:"offers"`
	// OffersFile, if set, is read for the offers instead (a list of them),
	// so that prices can be refreshed without touching the rest.
	OffersFile string `json:"offers_file,omitempty"`
	// Strategy: cheapest | most-instances | fewest-instances | fastest |
	// weighted. weighted with per_hour 0 is the cost of a run.
	Strategy    string  `json:"strategy"`
	PerHour     float64 `json:"per_hour,omitempty"`
	ByRecord    bool    `json:"by_record,omitempty"`
	GiveUpAfter string  `json:"give_up_after,omitempty"`
	MaxTries    int     `json:"max_tries,omitempty"`
	// Decide is what is done when a job has no fleet: substitute (ask down
	// the strategy's order and never wait; the default), wait (ask again
	// for the strategy's first fleet every wait_every, as long as the job
	// may wait), or expected (by expected cost from the record of each
	// instance type; strategy and by_record are not used, per_hour is).
	// A job waits max_wait at most ("30m"), all its waits together.
	// per_hour is what an hour is worth when the job does not say
	// (attributes.user.value_per_hour).
	Decide    string `json:"decide,omitempty"`
	WaitEvery string `json:"wait_every,omitempty"`
	MaxWait   string `json:"max_wait,omitempty"`
	// Estimate is how the record of requests (tries.jsonl) is read for what
	// the strategy and the decider expect of each fleet: its chance of
	// coming, its seconds to the job's end, its seconds billed. stated (the
	// offers alone, nothing learned), outage (supply by instance type, the
	// offers' times; the default), median (the last requests, by count) or
	// recent (every request, weighted by its age).
	//
	// EstimateProgram is a program that estimates in place of those: a
	// model in any language. It is run for each decision with the fleets
	// and the whole record as JSON on its standard input and writes its
	// estimates as JSON (pkg/provisioner.Program). Relative to the agent
	// directory. If it fails or its answer cannot be used, outage is used
	// for that decision and the decision says so.
	Estimate        string   `json:"estimate,omitempty"`
	EstimateProgram []string `json:"estimate_program,omitempty"`
	// ReturnBelow, with decide expected: a job is handed back to the
	// control plane without a request when no fleet's chance of coming
	// reaches it (0.1, say), to be placed at another site. Zero asks for
	// the likeliest fleet however unlikely.
	ReturnBelow float64 `json:"return_below,omitempty"`
}

// nodeGroupsFile names a cluster with node groups and how jobs run on it.
type nodeGroupsFile struct {
	// Provider: "eks" or "gke".
	Provider string `json:"provider"`
	Cluster  string `json:"cluster"`
	// Region, if not the AWS SDK's default for this user.
	Region string `json:"region,omitempty"`
	// For gke. Project, if not the credentials' own; Location, the
	// cluster's zone or region. A fleet's end is a Cloud Scheduler job:
	// SchedulerLocation is the region it is kept in and ServiceAccount the
	// account it resizes the node pool as. A node pool is offered when it
	// carries the node label fluxq-max, the most it may be scaled to.
	Project           string `json:"project,omitempty"`
	Location          string `json:"location,omitempty"`
	SchedulerLocation string `json:"scheduler_location,omitempty"`
	ServiceAccount    string `json:"service_account,omitempty"`
	// Kubeconfig and Context choose the cluster's Kubernetes API; empty is
	// the user's default kubeconfig and its current context.
	Kubeconfig string `json:"kubeconfig,omitempty"`
	Context    string `json:"context,omitempty"`
	Namespace  string `json:"namespace,omitempty"`
	// Template is the MiniCluster a job is written over: the image and
	// whatever else every job on this cluster runs with. Relative to the
	// agent directory.
	Template string `json:"template"`
	// FleetLife is the longest a fleet is kept ("90m"): the provider is told
	// to take it back by then whether or not this agent is still there.
	// Empty is the longest job site policy allows and half an hour.
	FleetLife string `json:"fleet_life,omitempty"`
	// KeepWarm is how long a fleet's nodes are kept after its job is over,
	// for the next job that asks for that type ("5m"). Empty: they go at
	// once. The time they stand unused is paid for and is on no job's bill;
	// it is written to requests/warm.jsonl.
	KeepWarm string `json:"keep_warm,omitempty"`
}

// nodeGroupCloud opens the cloud a node_groups section names.
func nodeGroupCloud(dir string, n *nodeGroupsFile, offers []provisioner.Offer) (*nodegroups.Cloud, *nodegroups.Kube, error) {
	if n.Provider != "eks" && n.Provider != "gke" {
		return nil, nil, fmt.Errorf("node_groups.provider %q: eks and gke are known", n.Provider)
	}
	if n.Template == "" {
		return nil, nil, fmt.Errorf("node_groups.template: the MiniCluster jobs run as is needed")
	}
	tmpl := n.Template
	if !filepath.IsAbs(tmpl) {
		tmpl = filepath.Join(dir, tmpl)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var scaler nodegroups.Scaler
	var err error
	if n.Provider == "gke" {
		scaler, err = nodegroups.NewGKE(ctx, n.Project, n.Location, n.Cluster, n.SchedulerLocation, n.ServiceAccount)
	} else {
		scaler, err = nodegroups.NewEKS(ctx, n.Region, n.Cluster)
	}
	if err != nil {
		return nil, nil, err
	}
	kube, err := nodegroups.NewKube(n.Kubeconfig, n.Context, n.Namespace, tmpl)
	if err != nil {
		return nil, nil, err
	}
	life := 2 * time.Hour
	if n.FleetLife != "" {
		if life, err = time.ParseDuration(n.FleetLife); err != nil || life < 10*time.Minute {
			return nil, nil, fmt.Errorf("node_groups.fleet_life %q: a duration of ten minutes or more", n.FleetLife)
		}
	} else if pol, _, err := siteagent.LoadPolicy(siteagent.PolicyPath(dir)); err == nil && pol.MaxWalltimeS > 0 {
		life = time.Duration(pol.MaxWalltimeS)*time.Second + 30*time.Minute
	}
	var warm time.Duration
	if n.KeepWarm != "" {
		if warm, err = time.ParseDuration(n.KeepWarm); err != nil || warm < 0 || warm > time.Hour {
			return nil, nil, fmt.Errorf("node_groups.keep_warm %q: a duration of an hour or less", n.KeepWarm)
		}
	}
	cloud := &nodegroups.Cloud{Scaler: scaler, Runner: kube, Dir: filepath.Join(dir, "requests"), Types: offers, Life: life, Warm: warm}
	if err := cloud.Open(ctx); err != nil {
		return nil, nil, err
	}
	return cloud, kube, nil
}

func provisionerPath(dir string) string { return filepath.Join(dir, "provisioner.json") }

// readProvisionerFile reads a provisioner's settings and its offers.
func readProvisionerFile(dir string) (provisionerFile, error) {
	var f provisionerFile
	raw, err := os.ReadFile(provisionerPath(dir))
	if err != nil {
		return f, fmt.Errorf("a provisioner needs %s, naming its cloud and offers: %w", provisionerPath(dir), err)
	}
	if err := json.Unmarshal(raw, &f); err != nil {
		return f, fmt.Errorf("%s: %w", provisionerPath(dir), err)
	}
	if f.OffersFile != "" {
		path := f.OffersFile
		if !filepath.IsAbs(path) {
			path = filepath.Join(dir, path)
		}
		blob, err := os.ReadFile(path)
		if err != nil {
			return f, err
		}
		if err := json.Unmarshal(blob, &f.Offers); err != nil {
			return f, fmt.Errorf("%s: %w", path, err)
		}
	}
	if (f.Program == "") == (f.NodeGroups == nil) || len(f.Offers) == 0 {
		return f, fmt.Errorf("%s: needs offers, and one of node_groups and program", provisionerPath(dir))
	}
	return f, nil
}

// provisionerCheck looks at a provisioner's cloud and changes nothing: the
// node groups it found and how many nodes each has now, what it would offer
// and at what price, and whether the cluster can run a job. For before the
// first job is sent.
func provisionerCheck(dir string) error {
	f, err := readProvisionerFile(dir)
	if err != nil {
		return err
	}
	if f.NodeGroups == nil {
		if _, err := os.Stat(f.Program); err != nil {
			return err
		}
		fmt.Printf("cloud: the program %s (it is not run by this check)\n", f.Program)
		return nil
	}
	cloud, kube, err := nodeGroupCloud(dir, f.NodeGroups, f.Offers)
	if err != nil {
		return err
	}
	defer cloud.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	groups, err := cloud.Scaler.Groups(ctx)
	if err != nil {
		return err
	}
	offered := map[string]provisioner.Offer{}
	for _, o := range cloud.Offers() {
		offered[o.Type] = o
	}
	fmt.Printf("cloud: %s\n", cloud.Name())
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "GROUP\tOFFERED AS\tMOST\tASKED FOR\tNODES NOW\tREADY\t$/HOUR\tCORES")
	for _, g := range groups {
		n, err := kube.Nodes(ctx, cloud.Scaler.Selector(g.Name))
		if err != nil {
			return fmt.Errorf("the cluster's nodes: %w", err)
		}
		price, cores := "not offered: no price", "-"
		if o, ok := offered[g.Offer()]; ok {
			price, cores = fmt.Sprintf("%.4f", o.PricePerHour), fmt.Sprint(o.Cores)
		}
		fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t%d\t%d\t%s\t%s\n", g.Name, g.Offer(), g.Max, g.Desired, n.Present, n.Ready, price, cores)
	}
	_ = tw.Flush()
	fmt.Printf("a fleet is kept %s at most: %s takes it back then by itself\n", cloud.Life, cloud.Name())
	if cloud.Warm > 0 {
		fmt.Printf("a fleet's nodes are kept %s after its job, for the next job of that type; what that costs is in requests/warm.jsonl\n", cloud.Warm)
	} else {
		fmt.Println("a fleet's nodes go when its job is over (node_groups.keep_warm keeps them for the next job)")
	}
	strays, err := cloud.Strays(ctx)
	if err != nil {
		return err
	}
	for _, s := range strays {
		fmt.Printf("left running: node group %s is asked for %d %s that no request of this agent holds; the agent scales it to zero when it starts\n", s.Group, s.Desired, s.Offer)
	}
	if noGroup, _ := cloud.Unmatched(); len(noGroup) > 0 {
		fmt.Printf("priced, with no node group (not offered): %s\n", strings.Join(noGroup, ", "))
	}
	if err := kube.Check(ctx); err != nil {
		return err
	}
	fmt.Println("the cluster serves MiniClusters; the template reads as one")
	pol, _, err := siteagent.LoadPolicy(siteagent.PolicyPath(dir))
	if err != nil {
		return err
	}
	if pol.Provision == nil {
		fmt.Println("site policy has no provision section: this agent may create nothing")
		return nil
	}
	allowed := map[string]bool{}
	for _, t := range pol.Provision.Types {
		allowed[t] = true
	}
	var denied []string
	for t := range offered {
		if !allowed[t] {
			denied = append(denied, t)
		}
	}
	sort.Strings(denied)
	if len(denied) > 0 {
		fmt.Printf("offered, and not allowed by site policy: %s\n", strings.Join(denied, ", "))
	}
	return nil
}

// provisionerBackend sets up a provisioner from its directory. strategy and
// perHour, if given (non-empty, non-negative), win over the file's.
func provisionerBackend(dir, strategy string, perHour float64) (*provisioner.Backend, string, error) {
	f, err := readProvisionerFile(dir)
	if err != nil {
		return nil, "", err
	}
	if strategy != "" {
		f.Strategy = strategy
	}
	if perHour >= 0 {
		f.PerHour = perHour
	}
	var s provisioner.Strategy
	switch f.Strategy {
	case "", "cheapest":
		s = provisioner.Cheapest{}
	case "most-instances":
		s = provisioner.MostInstances{}
	case "fewest-instances":
		s = provisioner.FewestInstances{}
	case "fastest":
		s = provisioner.Fastest{}
	case "weighted", "cost-of-run":
		s = provisioner.Weighted{PerHour: f.PerHour}
	default:
		return nil, "", fmt.Errorf("strategy %q: one of cheapest, most-instances, fewest-instances, fastest, weighted", f.Strategy)
	}
	if f.ByRecord {
		s = provisioner.ByRecord{Inner: s}
	}
	var giveUp time.Duration
	if f.GiveUpAfter != "" {
		if giveUp, err = time.ParseDuration(f.GiveUpAfter); err != nil {
			return nil, "", fmt.Errorf("give_up_after: %w", err)
		}
	}
	var every, maxWait time.Duration
	if f.WaitEvery != "" {
		if every, err = time.ParseDuration(f.WaitEvery); err != nil {
			return nil, "", fmt.Errorf("wait_every: %w", err)
		}
	}
	if f.MaxWait != "" {
		if maxWait, err = time.ParseDuration(f.MaxWait); err != nil {
			return nil, "", fmt.Errorf("max_wait: %w", err)
		}
	}
	var d provisioner.Decider
	switch f.Decide {
	case "", "substitute":
		d = provisioner.InOrder{Strategy: s}
	case "wait":
		d = provisioner.Patient{Strategy: s, Every: every}
	case "expected":
		d = provisioner.Expected{ReturnBelow: f.ReturnBelow}
	default:
		return nil, "", fmt.Errorf("decide %q: one of substitute, wait, expected", f.Decide)
	}
	if f.ReturnBelow < 0 || f.ReturnBelow > 1 || (f.ReturnBelow > 0 && f.Decide != "expected") {
		return nil, "", fmt.Errorf("return_below %g: a chance between 0 and 1, with decide expected", f.ReturnBelow)
	}
	var est provisioner.Estimator
	if len(f.EstimateProgram) > 0 {
		if f.Estimate != "" {
			return nil, "", fmt.Errorf("estimate %q and estimate_program are both set: one of them", f.Estimate)
		}
		est = provisioner.Program{Argv: f.EstimateProgram, Dir: dir}
	} else if est, err = provisioner.NewEstimator(f.Estimate); err != nil {
		return nil, "", err
	}
	pol, _, err := siteagent.LoadPolicy(siteagent.PolicyPath(dir))
	if err != nil {
		return nil, "", err
	}
	var cloud provisioner.Cloud
	if f.NodeGroups != nil {
		ng, _, err := nodeGroupCloud(dir, f.NodeGroups, f.Offers)
		if err != nil {
			return nil, "", err
		}
		// What an agent that did not live to release it left behind.
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		strays, err := ng.Sweep(ctx)
		cancel()
		for _, s := range strays {
			log.Printf("provisioner: node group %s was left asked for %d %s by no request of this agent: scaled to zero", s.Group, s.Desired, s.Offer)
		}
		if err != nil {
			ng.Close()
			return nil, "", fmt.Errorf("what an earlier agent left running could not be scaled down: %w", err)
		}
		cloud = ng
	} else {
		ec := &provisioner.ExecCloud{Program: f.Program, Dir: filepath.Join(dir, "requests"), Types: f.Offers}
		if err := os.MkdirAll(ec.Dir, 0o700); err != nil {
			return nil, "", err
		}
		cloud = ec
	}
	b := &provisioner.Backend{Cloud: cloud, Dir: dir, Policy: pol.Provision, Strategy: s, Decider: d, Estimator: est,
		PerHour: f.PerHour, MaxWait: maxWait, GiveUpAfter: giveUp, MaxTries: f.MaxTries}
	return b, d.Name() + "; estimate: " + est.Name(), nil
}

// cloudSettings is a provisioner's settings as given to `agent init --cloud`:
// the file, and the files it names beside itself.
type cloudSettings struct {
	file     provisionerFile
	template []byte // node_groups.template, if it names one
}

// readCloudSettings reads a provisioner.json from wherever its owner keeps
// it. A template and an offers file it names are read relative to it, and
// the offers are folded in, so that what is installed is one file and the
// template.
func readCloudSettings(path string) (*cloudSettings, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c cloudSettings
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields() // a misspelt setting is not silently dropped
	if err := dec.Decode(&c.file); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	beside := func(name string) string {
		if filepath.IsAbs(name) {
			return name
		}
		return filepath.Join(filepath.Dir(path), name)
	}
	f := &c.file
	if f.OffersFile != "" {
		blob, err := os.ReadFile(beside(f.OffersFile))
		if err != nil {
			return nil, err
		}
		if err := json.Unmarshal(blob, &f.Offers); err != nil {
			return nil, fmt.Errorf("%s: %w", beside(f.OffersFile), err)
		}
		f.OffersFile = ""
	}
	if (f.Program == "") == (f.NodeGroups == nil) || len(f.Offers) == 0 {
		return nil, fmt.Errorf("%s: needs offers (each a type, its cores and its price an hour), and one of node_groups and program", path)
	}
	for _, o := range f.Offers {
		if o.Type == "" || o.Cores < 1 || o.PricePerHour <= 0 {
			return nil, fmt.Errorf("%s: offer %+v: a type, its cores and its price an hour are needed", path, o)
		}
	}
	if n := f.NodeGroups; n != nil {
		if n.Provider != "eks" && n.Provider != "gke" {
			return nil, fmt.Errorf("%s: node_groups.provider %q: eks and gke are known", path, n.Provider)
		}
		if n.Template == "" {
			return nil, fmt.Errorf("%s: node_groups.template: the MiniCluster jobs run as is needed", path)
		}
		if c.template, err = os.ReadFile(beside(n.Template)); err != nil {
			return nil, fmt.Errorf("the MiniCluster template: %w", err)
		}
		n.Template = "minicluster.yaml"
	} else if f.Program, err = filepath.Abs(beside(f.Program)); err != nil {
		return nil, err
	}
	return &c, nil
}

// install writes the settings into an agent's directory.
func (c *cloudSettings) install(dir string) error {
	if c.template != nil {
		if err := os.WriteFile(filepath.Join(dir, "minicluster.yaml"), c.template, 0o600); err != nil {
			return err
		}
	}
	raw, err := json.MarshalIndent(c.file, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(provisionerPath(dir), append(raw, '\n'), 0o600)
}
