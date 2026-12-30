package nodegroups

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
)

// GKEMaxLabel is the node label by which a GKE node pool says how many
// instances it may be scaled to. GKE keeps a largest size only for a pool
// its own autoscaler runs, and such a pool is not scaled from here: two
// would be deciding its size. So the label is also how a pool is offered: a
// pool without it is left alone.
//
//	gcloud container node-pools create c2d-16 ... --num-nodes 0 --node-labels fluxq-max=4
const GKEMaxLabel = "fluxq-max"

// GKE is the Scaler of a GKE cluster's node pools.
//
// A pool is scaled by the size of the managed instance group under it, as
// the Kubernetes cluster autoscaler does: it takes effect at once, where a
// change to the pool's own size is an operation on the cluster that must
// finish before the next can start. Why instances did not come is read from
// the instance group's own list of errors ("ZONE_RESOURCE_POOL_EXHAUSTED",
// "QUOTA_EXCEEDED").
//
// A pool is offered when it is running, has one machine type in one zone,
// is not run by GKE's autoscaler and carries the label fluxq-max.
//
// Google has no scheduled action on an instance group, so the fleet's end
// is a Cloud Scheduler job, one a pool, that sets the group's size to zero
// at the time as the service account named. It needs the Cloud Scheduler
// API on in the project, a location for the job (a region), and a service
// account that may resize the group. Cloud Scheduler's times are by month,
// day, hour and minute: a job left in place would run again a year on, so
// the job of a pool is replaced by each fleet's and can be removed by
// hand (its name is fluxq-fleet-end-<group>).
//
// Credentials are Google's application default ones (gcloud auth
// application-default login, a service account key, the instance's own).
// They need container.clusters.get, compute.instanceGroupManagers.get and
// .update, cloudscheduler.jobs.create and .update, and
// iam.serviceAccounts.actAs on the service account, and nothing that
// creates or deletes a cluster, a pool or an instance.
//
// A user's own credentials (gcloud auth application-default login) carry no
// project for Google to count a call against, and Cloud Scheduler asks for
// one: its calls name the cluster's project (the header
// x-goog-user-project), which needs serviceusage.services.use there.
type GKE struct {
	Project string
	// Location is the cluster's: a zone, or a region for a regional
	// cluster.
	Location string
	Cluster  string
	// SchedulerLocation is the region the jobs that end fleets are kept in;
	// ServiceAccount is the account they resize the group as.
	SchedulerLocation string
	ServiceAccount    string

	http *http.Client
	// quota is the project a call to Cloud Scheduler is counted against,
	// said only with a user's credentials.
	quota string
	// Where the three services are, so that tests can stand in for them.
	container, compute, scheduler string

	mu   sync.Mutex
	migs map[string]mig // pool -> its instance group
}

// mig is a managed instance group: its zone and its name.
type mig struct{ zone, name string }

// NewGKE opens a cluster's node pools with the user's own credentials.
// Project may be empty when the credentials name one.
func NewGKE(ctx context.Context, project, location, cluster, schedulerLocation, serviceAccount string) (*GKE, error) {
	switch {
	case cluster == "":
		return nil, errors.New("a GKE cluster's name is needed")
	case location == "":
		return nil, errors.New("the GKE cluster's location (its zone or region) is needed")
	case schedulerLocation == "" || serviceAccount == "":
		return nil, errors.New("a fleet's end is a Cloud Scheduler job: its location (a region) and the service account it runs as are needed")
	}
	// The credentials keep the context they are found with and use it every
	// time the token is renewed, about once an hour, for as long as the agent
	// runs: so it is one that is never cancelled, not the caller's, which is
	// over when this returns. With the caller's, every call after the first
	// hour failed ("oauth2.googleapis.com/token: context canceled") and nodes
	// were not given back [seen 2026-12-21].
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	live := context.Background()
	creds, err := google.FindDefaultCredentials(live, "https://www.googleapis.com/auth/cloud-platform")
	if err != nil {
		return nil, fmt.Errorf("Google credentials: %w", err)
	}
	if project == "" {
		project = creds.ProjectID
	}
	if project == "" {
		return nil, errors.New("the Google Cloud project is needed: the credentials do not name one")
	}
	g := &GKE{Project: project, Location: location, Cluster: cluster, SchedulerLocation: schedulerLocation, ServiceAccount: serviceAccount}
	var kind struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(creds.JSON, &kind) == nil && strings.HasSuffix(kind.Type, "authorized_user") {
		g.quota = project
	}
	g.http = oauth2.NewClient(live, creds.TokenSource)
	g.http.Timeout = 30 * time.Second
	return g, nil
}

func (g *GKE) Name() string { return "GKE cluster " + g.Cluster }

func (g *GKE) Selector(group string) string { return "cloud.google.com/gke-nodepool=" + group }

func orURL(s, d string) string {
	if s != "" {
		return strings.TrimRight(s, "/")
	}
	return d
}

// call makes one request of a Google API and reads its answer into out.
// What Google says went wrong is the error.
func (g *GKE) call(ctx context.Context, method, u string, in, out any) (int, error) {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return 0, err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, body)
	if err != nil {
		return 0, err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if g.quota != "" && strings.HasPrefix(u, g.schedulerURL()) {
		req.Header.Set("X-Goog-User-Project", g.quota)
	}
	resp, err := g.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return resp.StatusCode, err
	}
	if resp.StatusCode/100 != 2 {
		var e struct {
			Error struct {
				Message string `json:"message"`
				Status  string `json:"status"`
			} `json:"error"`
		}
		msg := strings.TrimSpace(string(raw))
		if json.Unmarshal(raw, &e) == nil && e.Error.Message != "" {
			msg = e.Error.Message
		}
		if len(msg) > 400 {
			msg = msg[:400]
		}
		return resp.StatusCode, fmt.Errorf("%s: %s", resp.Status, msg)
	}
	if out != nil {
		return resp.StatusCode, json.Unmarshal(raw, out)
	}
	return resp.StatusCode, nil
}

type gkePool struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Config struct {
		MachineType string            `json:"machineType"`
		Spot        bool              `json:"spot"`
		Preemptible bool              `json:"preemptible"`
		Labels      map[string]string `json:"labels"`
	} `json:"config"`
	Autoscaling struct {
		Enabled bool `json:"enabled"`
	} `json:"autoscaling"`
	InstanceGroupUrls []string `json:"instanceGroupUrls"`
}

// migOf reads a zone and a group's name out of an instance group's URL:
// .../zones/<zone>/instanceGroupManagers/<name>.
func migOf(u string) (mig, bool) {
	parts := strings.Split(strings.TrimRight(u, "/"), "/")
	for i := 0; i+3 < len(parts); i++ {
		if parts[i] == "zones" && (parts[i+2] == "instanceGroupManagers" || parts[i+2] == "instanceGroups") {
			return mig{zone: parts[i+1], name: parts[i+3]}, parts[i+1] != "" && parts[i+3] != ""
		}
	}
	return mig{}, false
}

func (g *GKE) migURL(m mig) string {
	return fmt.Sprintf("%s/compute/v1/projects/%s/zones/%s/instanceGroupManagers/%s",
		orURL(g.compute, "https://compute.googleapis.com"), url.PathEscape(g.Project), url.PathEscape(m.zone), url.PathEscape(m.name))
}

func (g *GKE) schedulerURL() string {
	return orURL(g.scheduler, "https://cloudscheduler.googleapis.com") + "/v1/"
}

// Groups are the cluster's node pools that are offered (see GKE). Desired
// is the instance group's target size, which is what is scaled here. A pool
// GKE is changing (an upgrade of its nodes: "RECONCILING") is not offered
// meanwhile, and can still be scaled: a fleet on it must be able to end.
func (g *GKE) Groups(ctx context.Context) ([]Group, error) {
	var out struct {
		NodePools []gkePool `json:"nodePools"`
	}
	u := fmt.Sprintf("%s/v1/projects/%s/locations/%s/clusters/%s/nodePools", orURL(g.container, "https://container.googleapis.com"),
		url.PathEscape(g.Project), url.PathEscape(g.Location), url.PathEscape(g.Cluster))
	if _, err := g.call(ctx, http.MethodGet, u, nil, &out); err != nil {
		return nil, err
	}
	sort.Slice(out.NodePools, func(i, k int) bool { return out.NodePools[i].Name < out.NodePools[k].Name })
	var groups []Group
	migs := map[string]mig{}
	for _, p := range out.NodePools {
		most, err := strconv.Atoi(p.Config.Labels[GKEMaxLabel])
		if err != nil || most < 1 || p.Autoscaling.Enabled || p.Config.MachineType == "" || len(p.InstanceGroupUrls) != 1 {
			continue
		}
		m, ok := migOf(p.InstanceGroupUrls[0])
		if !ok {
			continue
		}
		if p.Status != "RUNNING" {
			migs[p.Name] = m
			continue
		}
		var grp struct {
			TargetSize int `json:"targetSize"`
		}
		if _, err := g.call(ctx, http.MethodGet, g.migURL(m), nil, &grp); err != nil {
			return nil, fmt.Errorf("node pool %s: %w", p.Name, err)
		}
		migs[p.Name] = m
		groups = append(groups, Group{Name: p.Name, Type: p.Config.MachineType, Spot: p.Config.Spot || p.Config.Preemptible,
			Max: most, Desired: grp.TargetSize})
	}
	g.mu.Lock()
	g.migs = migs
	g.mu.Unlock()
	return groups, nil
}

func (g *GKE) group(ctx context.Context, name string) (mig, error) {
	g.mu.Lock()
	m, ok := g.migs[name]
	g.mu.Unlock()
	// Asked again when it is not known: the pools are as they were when
	// they were last listed.
	if !ok {
		if _, err := g.Groups(ctx); err != nil {
			return mig{}, err
		}
		g.mu.Lock()
		m, ok = g.migs[name]
		g.mu.Unlock()
	}
	if !ok {
		return mig{}, fmt.Errorf("%s has no usable node pool %s", g.Name(), name)
	}
	return m, nil
}

func (g *GKE) Scale(ctx context.Context, group string, n int) error {
	m, err := g.group(ctx, group)
	if err != nil {
		return err
	}
	_, err = g.call(ctx, http.MethodPost, g.migURL(m)+"/resize?size="+strconv.Itoa(n), nil, nil)
	return err
}

// Remove deletes these instances from the pool's instance group, which
// lowers the group's size by as many. An instance is named by its node's
// provider ID ("gce://project/zone/name"). One that is not the group's any
// more, or is being deleted already, is passed over by Google.
func (g *GKE) Remove(ctx context.Context, group string, instances []string) error {
	m, err := g.group(ctx, group)
	if err != nil {
		return err
	}
	var urls []string
	for _, id := range instances {
		parts := strings.Split(strings.TrimPrefix(id, "gce://"), "/")
		if !strings.HasPrefix(id, "gce://") || len(parts) != 3 || parts[1] == "" || parts[2] == "" {
			return fmt.Errorf("%q does not name a Compute Engine instance", id)
		}
		if parts[1] != m.zone {
			return fmt.Errorf("instance %s is in zone %s, and node pool %s is in %s", parts[2], parts[1], group, m.zone)
		}
		urls = append(urls, "zones/"+parts[1]+"/instances/"+parts[2])
	}
	if len(urls) == 0 {
		return nil
	}
	_, err = g.call(ctx, http.MethodPost, g.migURL(m)+"/deleteInstances",
		map[string]any{"instances": urls, "skipInstancesOnValidationError": true}, nil)
	return err
}

// Expire has Cloud Scheduler set the group's size to zero at a time. The
// job is the pool's one; this replaces its time.
func (g *GKE) Expire(ctx context.Context, group string, at time.Time) error {
	m, err := g.group(ctx, group)
	if err != nil {
		return err
	}
	// Cloud Scheduler runs on the minute: the one the time falls in.
	at = at.UTC().Truncate(time.Minute)
	parent := fmt.Sprintf("projects/%s/locations/%s", g.Project, g.SchedulerLocation)
	job := map[string]any{
		"name":        parent + "/jobs/" + expiry + "-" + group,
		"description": "fluxq: the end of a fleet on " + g.Name() + ", node pool " + group,
		"schedule":    fmt.Sprintf("%d %d %d %d *", at.Minute(), at.Hour(), at.Day(), int(at.Month())),
		// A name of the tz database. Google's reference says "utc" is UTC;
		// the service refused a job written so (2026-12-20, "The provided
		// schedule or timezone are invalid"). This is what gcloud sends.
		"timeZone": "Etc/UTC",
		"httpTarget": map[string]any{
			"uri":        g.migURL(m) + "/resize?size=0",
			"httpMethod": "POST",
			"oauthToken": map[string]any{"serviceAccountEmail": g.ServiceAccount, "scope": "https://www.googleapis.com/auth/cloud-platform"},
		},
		// Cloud Scheduler tries once unless told otherwise, and the next
		// time this job comes round is a year on.
		"retryConfig": map[string]any{"retryCount": 5},
	}
	base := g.schedulerURL()
	code, err := g.call(ctx, http.MethodPatch, base+job["name"].(string)+"?updateMask=schedule,timeZone,httpTarget,description,retryConfig", job, nil)
	if code == http.StatusNotFound {
		_, err = g.call(ctx, http.MethodPost, base+parent+"/jobs", job, nil)
	}
	return err
}

// Failures are the instance group's errors at or after since, newest
// first: Google's own record of an instance it could not create.
func (g *GKE) Failures(ctx context.Context, group string, since time.Time) ([]Failure, error) {
	m, err := g.group(ctx, group)
	if err != nil {
		return nil, err
	}
	type item struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
		Timestamp string `json:"timestamp"`
		Details   struct {
			Action   string `json:"action"`
			Instance string `json:"instance"`
		} `json:"instanceActionDetails"`
	}
	type dated struct {
		at time.Time
		f  Failure
	}
	var found []dated
	token := ""
	for page := 0; page < 10; page++ {
		var out struct {
			Items         []item `json:"items"`
			NextPageToken string `json:"nextPageToken"`
		}
		u := g.migURL(m) + "/listErrors?maxResults=500"
		if token != "" {
			u += "&pageToken=" + url.QueryEscape(token)
		}
		if _, err := g.call(ctx, http.MethodGet, u, nil, &out); err != nil {
			return nil, err
		}
		for _, it := range out.Items {
			at, err := time.Parse(time.RFC3339, it.Timestamp)
			if err != nil || at.Before(since.Truncate(time.Second)) {
				continue
			}
			reason := strings.TrimSpace(it.Error.Code + ": " + it.Error.Message)
			if reason == ":" {
				reason = "an instance was not created, with no reason given"
			}
			inst := it.Details.Instance
			if i := strings.LastIndex(inst, "/"); i >= 0 {
				inst = inst[i+1:]
			}
			found = append(found, dated{at, Failure{ID: it.Timestamp + " " + it.Error.Code + " " + inst, Reason: reason}})
		}
		if token = out.NextPageToken; token == "" {
			break
		}
	}
	sort.SliceStable(found, func(i, k int) bool { return found[i].at.After(found[k].at) })
	var fails []Failure
	for _, d := range found {
		fails = append(fails, d.f)
	}
	return fails, nil
}
