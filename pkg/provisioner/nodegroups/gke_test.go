package nodegroups

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"context"
)

// fakeGoogle stands in for the three Google services a GKE scaler calls.
type fakeGoogle struct {
	t      *testing.T
	size   map[string]int // instance group -> target size
	jobs   map[string]map[string]any
	calls  []string
	errors string // the body of listErrors
	// deleted are the instances deleteInstances was given, by group.
	deleted map[string][]string
}

func (g *fakeGoogle) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.calls = append(g.calls, r.Method+" "+r.URL.Path)
	p := r.URL.Path
	// The project a call is counted against is said to Cloud Scheduler, and
	// not to Compute Engine (here all three services are at one address, so
	// GKE's calls cannot be told from the scheduler's).
	if q := r.Header.Get("X-Goog-User-Project"); (strings.Contains(p, "/jobs") && q != "proj") || (strings.HasPrefix(p, "/compute/") && q != "") {
		g.t.Errorf("%s %s: x-goog-user-project %q", r.Method, p, q)
	}
	switch {
	case r.Method == "GET" && p == "/v1/projects/proj/locations/us-central1-a/clusters/packing/nodePools":
		io.WriteString(w, `{"nodePools":[
		 {"name":"c2d-16","status":"RUNNING","config":{"machineType":"c2d-standard-16","labels":{"fluxq-max":"4"}},
		  "instanceGroupUrls":["https://www.googleapis.com/compute/v1/projects/proj/zones/us-central1-a/instanceGroupManagers/gke-packing-c2d-16-grp"]},
		 {"name":"c2d-16-spot","status":"RUNNING","config":{"machineType":"c2d-standard-16","spot":true,"labels":{"fluxq-max":"8"}},
		  "instanceGroupUrls":["https://www.googleapis.com/compute/v1/projects/proj/zones/us-central1-a/instanceGroupManagers/gke-packing-c2d-16-spot-grp"]},
		 {"name":"system","status":"RUNNING","config":{"machineType":"e2-standard-2"},
		  "instanceGroupUrls":["https://www.googleapis.com/compute/v1/projects/proj/zones/us-central1-a/instanceGroupManagers/gke-packing-system-grp"]},
		 {"name":"autoscaled","status":"RUNNING","autoscaling":{"enabled":true},"config":{"machineType":"e2-standard-8","labels":{"fluxq-max":"4"}},
		  "instanceGroupUrls":["https://www.googleapis.com/compute/v1/projects/proj/zones/us-central1-a/instanceGroupManagers/gke-packing-autoscaled-grp"]},
		 {"name":"two-zones","status":"RUNNING","config":{"machineType":"e2-standard-8","labels":{"fluxq-max":"4"}},
		  "instanceGroupUrls":["https://x/zones/a/instanceGroupManagers/one","https://x/zones/b/instanceGroupManagers/two"]},
		 {"name":"upgrading","status":"RECONCILING","config":{"machineType":"e2-standard-8","labels":{"fluxq-max":"4"}},
		  "instanceGroupUrls":["https://www.googleapis.com/compute/v1/projects/proj/zones/us-central1-a/instanceGroupManagers/gke-packing-upgrading-grp"]},
		 {"name":"making","status":"PROVISIONING","config":{"machineType":"e2-standard-8","labels":{"fluxq-max":"4"}},
		  "instanceGroupUrls":["https://x/zones/a/instanceGroupManagers/three"]}]}`)
	case strings.HasPrefix(p, "/compute/v1/projects/proj/zones/us-central1-a/instanceGroupManagers/"):
		rest := strings.Split(strings.TrimPrefix(p, "/compute/v1/projects/proj/zones/us-central1-a/instanceGroupManagers/"), "/")
		switch {
		case r.Method == "GET" && len(rest) == 1:
			json.NewEncoder(w).Encode(map[string]any{"targetSize": g.size[rest[0]]})
		case r.Method == "POST" && len(rest) == 2 && rest[1] == "resize":
			var n int
			json.Unmarshal([]byte(r.URL.Query().Get("size")), &n)
			g.size[rest[0]] = n
			io.WriteString(w, `{}`)
		case r.Method == "POST" && len(rest) == 2 && rest[1] == "deleteInstances":
			var in struct {
				Instances []string `json:"instances"`
				Skip      bool     `json:"skipInstancesOnValidationError"`
			}
			json.NewDecoder(r.Body).Decode(&in)
			if !in.Skip {
				http.Error(w, `{"error":{"message":"an instance is already being deleted"}}`, 400)
				return
			}
			if g.deleted == nil {
				g.deleted = map[string][]string{}
			}
			g.deleted[rest[0]] = append(g.deleted[rest[0]], in.Instances...)
			g.size[rest[0]] -= len(in.Instances)
			io.WriteString(w, `{}`)
		case r.Method == "GET" && len(rest) == 2 && rest[1] == "listErrors":
			io.WriteString(w, g.errors)
		default:
			http.Error(w, `{"error":{"message":"no such call"}}`, 400)
		}
	case strings.HasPrefix(p, "/v1/projects/proj/locations/us-central1/jobs"):
		var job map[string]any
		json.NewDecoder(r.Body).Decode(&job)
		name, _ := job["name"].(string)
		switch r.Method {
		case "PATCH":
			if g.jobs[strings.TrimPrefix(p, "/v1/")] == nil {
				http.Error(w, `{"error":{"message":"Job not found.","status":"NOT_FOUND"}}`, 404)
				return
			}
			g.jobs[name] = job
		case "POST":
			g.jobs[name] = job
		}
		io.WriteString(w, `{}`)
	default:
		http.Error(w, `{"error":{"message":"The caller does not have permission","status":"PERMISSION_DENIED"}}`, 403)
	}
}

func TestGKEGroupsScalingFailuresAndTheFleetsEnd(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 16, 8, 0, 0, 0, time.UTC)
	fake := &fakeGoogle{t: t, size: map[string]int{"gke-packing-c2d-16-spot-grp": 2}, jobs: map[string]map[string]any{}, errors: `{"items":[
	 {"error":{"code":"QUOTA_EXCEEDED","message":"before"},"timestamp":"2026-12-16T07:00:00.000-00:00"},
	 {"error":{"code":"ZONE_RESOURCE_POOL_EXHAUSTED","message":"The zone does not have enough resources available to fulfill the request."},
	  "timestamp":"2026-12-16T08:01:00.123Z","instanceActionDetails":{"action":"CREATING","instance":"https://x/zones/a/instances/gke-packing-c2d-16-abcd"}},
	 {"error":{"code":"ZONE_RESOURCE_POOL_EXHAUSTED","message":"later"},"timestamp":"2026-12-16T08:02:00Z"}]}`}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	g := &GKE{Project: "proj", Location: "us-central1-a", Cluster: "packing", SchedulerLocation: "us-central1",
		ServiceAccount: "fleet-end@proj.iam.gserviceaccount.com", quota: "proj", http: srv.Client(), container: srv.URL, compute: srv.URL, scheduler: srv.URL}

	// Offered: running, one machine type in one zone, not autoscaled, and
	// labelled with the most it may hold. The rest are left alone.
	groups, err := g.Groups(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(groups) != 2 || groups[0] != (Group{Name: "c2d-16", Type: "c2d-standard-16", Max: 4}) ||
		groups[1] != (Group{Name: "c2d-16-spot", Type: "c2d-standard-16", Spot: true, Max: 8, Desired: 2}) {
		t.Fatalf("groups: %+v", groups)
	}
	if groups[1].Offer() != "c2d-standard-16:spot" || g.Selector("c2d-16") != "cloud.google.com/gke-nodepool=c2d-16" {
		t.Fatalf("offer %q selector %q", groups[1].Offer(), g.Selector("c2d-16"))
	}

	// Scaling is the instance group's size.
	if err := g.Scale(ctx, "c2d-16", 4); err != nil || fake.size["gke-packing-c2d-16-grp"] != 4 {
		t.Fatalf("scale: %v, sizes %v", err, fake.size)
	}
	if err := g.Scale(ctx, "system", 3); err == nil {
		t.Fatal("a pool that is not offered was scaled")
	}

	// A pool GKE is changing is not offered, and its fleet can still end.
	fake.size["gke-packing-upgrading-grp"] = 2
	if err := g.Scale(ctx, "upgrading", 0); err != nil || fake.size["gke-packing-upgrading-grp"] != 0 {
		t.Fatalf("scale of a pool being changed: %v, sizes %v", err, fake.size)
	}

	// Failures: those at or after the time, newest first.
	fails, err := g.Failures(ctx, "c2d-16", t0)
	if err != nil || len(fails) != 2 || !strings.HasPrefix(fails[0].Reason, "ZONE_RESOURCE_POOL_EXHAUSTED: later") ||
		!strings.Contains(fails[1].Reason, "does not have enough resources") || !strings.HasSuffix(fails[1].ID, "gke-packing-c2d-16-abcd") ||
		fails[0].ID == fails[1].ID {
		t.Fatalf("failures: %v %+v", err, fails)
	}

	// The fleet's end is a scheduler job that sets the group to zero: made
	// the first time, its time replaced after.
	end := time.Date(2026, 12, 16, 9, 30, 40, 0, time.UTC)
	if err := g.Expire(ctx, "c2d-16", end); err != nil {
		t.Fatal(err)
	}
	job := fake.jobs["projects/proj/locations/us-central1/jobs/fluxq-fleet-end-c2d-16"]
	target, _ := job["httpTarget"].(map[string]any)
	token, _ := target["oauthToken"].(map[string]any)
	if job["schedule"] != "30 9 16 12 *" || job["timeZone"] != "Etc/UTC" || target["httpMethod"] != "POST" ||
		target["uri"] != srv.URL+"/compute/v1/projects/proj/zones/us-central1-a/instanceGroupManagers/gke-packing-c2d-16-grp/resize?size=0" ||
		token["serviceAccountEmail"] != "fleet-end@proj.iam.gserviceaccount.com" ||
		job["retryConfig"].(map[string]any)["retryCount"] != float64(5) {
		t.Fatalf("the job: %+v", job)
	}
	if err := g.Expire(ctx, "c2d-16", end.Add(2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if got := fake.jobs["projects/proj/locations/us-central1/jobs/fluxq-fleet-end-c2d-16"]["schedule"]; got != "30 11 16 12 *" || len(fake.jobs) != 1 {
		t.Fatalf("the job was not replaced: %v, %d jobs", got, len(fake.jobs))
	}
	last := fake.calls[len(fake.calls)-1]
	if !strings.HasPrefix(last, "PATCH ") {
		t.Fatalf("the second end was not a change to the job: %s", last)
	}

	// What Google says went wrong is what is reported.
	g.container = srv.URL + "/nowhere"
	if _, err := g.Groups(ctx); err == nil || !strings.Contains(err.Error(), "does not have permission") {
		t.Fatalf("error: %v", err)
	}
}

// Instances are deleted from the pool's instance group by name, in one
// call that passes over any that are leaving already; Google lowers the
// group's size by as many.
func TestGKERemovesNamedInstances(t *testing.T) {
	ctx := context.Background()
	fake := &fakeGoogle{t: t, size: map[string]int{"gke-packing-c2d-16-grp": 4}, jobs: map[string]map[string]any{}}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	g := &GKE{Project: "proj", Location: "us-central1-a", Cluster: "packing", SchedulerLocation: "us-central1",
		ServiceAccount: "fleet-end@proj.iam.gserviceaccount.com", quota: "proj", http: srv.Client(), container: srv.URL, compute: srv.URL, scheduler: srv.URL}
	err := g.Remove(ctx, "c2d-16", []string{"gce://proj/us-central1-a/gke-packing-c2d-16-abcd", "gce://proj/us-central1-a/gke-packing-c2d-16-efgh"})
	if err != nil {
		t.Fatal(err)
	}
	got := fake.deleted["gke-packing-c2d-16-grp"]
	if len(got) != 2 || got[0] != "zones/us-central1-a/instances/gke-packing-c2d-16-abcd" || fake.size["gke-packing-c2d-16-grp"] != 2 {
		t.Fatalf("deleted by name, the size lowered by two: %v, size %d", got, fake.size["gke-packing-c2d-16-grp"])
	}
	calls := len(fake.calls)
	if err := g.Remove(ctx, "c2d-16", nil); err != nil || len(fake.calls) != calls {
		t.Errorf("nothing to remove is nothing asked: %v", err)
	}
	if err := g.Remove(ctx, "c2d-16", []string{"aws:///us-east-2a/i-0a"}); err == nil {
		t.Error("a name that is not a Compute Engine instance's is refused")
	}
	if err := g.Remove(ctx, "c2d-16", []string{"gce://proj/us-east1-b/other"}); err == nil || !strings.Contains(err.Error(), "zone") {
		t.Errorf("an instance in another zone is not the pool's: %v", err)
	}
}

// The token is renewed for as long as the agent runs, long after the context
// NewGKE was given is over: an agent an hour old could not give nodes back
// [2026-12-21]. Here the context is cancelled before the first token is
// asked for, which is the same thing sooner.
func TestGKETokenIsRenewedAfterTheConstructorsContextIsOver(t *testing.T) {
	tokens := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			tokens++
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"access_token":"t","token_type":"Bearer","expires_in":3600}`)
			return
		}
		if r.Header.Get("Authorization") != "Bearer t" {
			http.Error(w, "no token", http.StatusUnauthorized)
		}
	}))
	defer srv.Close()
	file := filepath.Join(t.TempDir(), "creds.json")
	// The credentials `gcloud auth application-default login` leaves, which
	// are the kind that keep the context for renewing.
	body, _ := json.Marshal(map[string]string{
		"type": "authorized_user", "client_id": "id", "client_secret": "s",
		"refresh_token": "r", "token_uri": srv.URL + "/token",
	})
	if err := os.WriteFile(file, body, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", file)

	ctx, cancel := context.WithCancel(context.Background())
	g, err := NewGKE(ctx, "p", "us-central1-a", "c", "us-central1", "sa@p.iam.gserviceaccount.com")
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	resp, err := g.http.Get(srv.URL + "/anything")
	if err != nil {
		t.Fatalf("a call after the constructor's context was over: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || tokens != 1 {
		t.Fatalf("status %d, tokens asked for %d", resp.StatusCode, tokens)
	}
}
