package siteagent

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"
)

// The template is the documentation of the options, so it must be true: as
// written it changes nothing, every option the agent has is in it, and taking
// the "#" off every option gives a file the agent reads as its defaults.
func TestOptionsTemplateIsEveryOptionAtItsDefault(t *testing.T) {
	dir := t.TempDir()
	wrote, err := WriteOptionsTemplate(dir)
	if err != nil || !wrote {
		t.Fatalf("writing the template: %v %v", wrote, err)
	}
	if info, _ := os.Stat(OptionsPath(dir)); info.Mode().Perm() != 0o600 {
		t.Errorf("the options file is mode %04o, want 0600", info.Mode().Perm())
	}
	asWritten, err := LoadOptions(OptionsPath(dir))
	if err != nil {
		t.Fatalf("the template as written must load: %v", err)
	}
	if !reflect.DeepEqual(asWritten, Options{}) {
		t.Errorf("the template as written must set nothing: %+v", asWritten)
	}
	defaults, err := Options{}.Resolve()
	if err != nil {
		t.Fatal(err)
	}

	// Uncomment the option lines: "#key: value", and "#  key: value" inside
	// a block. Prose is "# text", with one space, and stays a comment.
	option := regexp.MustCompile(`^#(  +)?[a-z_]+:( |$)`)
	var lines []string
	for _, line := range strings.Split(OptionsTemplate, "\n") {
		if option.MatchString(line) {
			line = line[1:]
		}
		lines = append(lines, line)
	}
	path := filepath.Join(dir, "all.yaml")
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")), 0o600); err != nil {
		t.Fatal(err)
	}
	all, err := LoadOptions(path)
	if err != nil {
		t.Fatalf("the template with every option uncommented must load: %v", err)
	}
	// Every field of Options is set by it: nothing the agent reads is
	// missing from the template.
	v := reflect.ValueOf(all)
	for i := 0; i < v.NumField(); i++ {
		if v.Field(i).IsNil() {
			t.Errorf("the template has no line for %s", v.Type().Field(i).Tag.Get("json"))
		}
	}
	kv := reflect.TypeOf(KubernetesOptions{})
	for i := 0; i < kv.NumField(); i++ {
		key := strings.Split(kv.Field(i).Tag.Get("json"), ",")[0]
		if !strings.Contains(OptionsTemplate, "#  "+key+":") {
			t.Errorf("the template has no line for kubernetes.%s", key)
		}
	}
	resolved, err := all.Resolve()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(resolved, defaults) {
		t.Errorf("uncommented, the template must be the defaults:\n got %+v\nwant %+v", resolved, defaults)
	}

	// It is written once. An owner's edits are never replaced.
	if err := os.WriteFile(OptionsPath(dir), []byte("wait: windowed\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if wrote, err := WriteOptionsTemplate(dir); err != nil || wrote {
		t.Errorf("an existing options file was overwritten: %v %v", wrote, err)
	}
	if o, _ := LoadOptions(OptionsPath(dir)); o.Wait == nil || *o.Wait != "windowed" {
		t.Errorf("the owner's file was not kept: %+v", o)
	}
}

func TestOptionsAreReadStrictly(t *testing.T) {
	dir := t.TempDir()
	load := func(body string) (Resolved, error) {
		path := filepath.Join(dir, "o.yaml")
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		o, err := LoadOptions(path)
		if err != nil {
			return Resolved{}, err
		}
		return o.Resolve()
	}
	r, err := load("long_poll: true\nwait: windowed\ndecline_over_wait: 45m\nreturn_after: 2h\nprice_per_node_hour: 1.5\nkubernetes:\n  namespace: work\n  image: busybox:1.36\n")
	want := Resolved{LongPoll: true, Wait: "windowed", DeclineOverWait: 45 * time.Minute, ReturnAfter: 2 * time.Hour, PricePerNodeHour: 1.5,
		Kubernetes: KubernetesOptions{Namespace: "work", Image: "busybox:1.36"}}
	if err != nil || !reflect.DeepEqual(r, want) {
		t.Errorf("a full file: %+v %v", r, err)
	}
	if r, err := load(""); err != nil || r.Wait != "scheduler" || r.Kubernetes.Namespace != "default" {
		t.Errorf("an empty file is the defaults: %+v %v", r, err)
	}
	if o, err := LoadOptions(filepath.Join(dir, "missing.yaml")); err != nil || !reflect.DeepEqual(o, Options{}) {
		t.Errorf("no file is no options: %+v %v", o, err)
	}
	for name, body := range map[string]string{
		"a misspelt option":            "long-poll: true\n",
		"an unknown option":            "max_nodes: 64\n",
		"an unknown kubernetes option": "kubernetes:\n  namespce: x\n",
		"an unknown estimator":         "wait: oracle\n",
		"a wait that is not a time":    "decline_over_wait: soon\n",
		"a negative wait":              "decline_over_wait: -5m\n",
		"a limit that is not a time":   "return_after: later\n",
		"a negative limit":             "return_after: -1h\n",
		"a timeout advice it has not":  "on_timeout: retry\n",
		"a negative price":             "price_per_node_hour: -3\n",
		"a price that is not a number": "price_per_node_hour: cheap\n",
		"the same option twice":        "wait: fcfs\nwait: windowed\n",
		"a value of the wrong kind":    "long_poll: sometimes\n",
		"not YAML":                     "{{{\n",
	} {
		if r, err := load(body); err == nil {
			t.Errorf("%s was accepted: %+v", name, r)
		}
	}
}

// docs/agent.md shows the template a user will find in their agent's
// directory. It must be the template, to the letter.
func TestTheDocumentedTemplateIsTheTemplate(t *testing.T) {
	doc, err := os.ReadFile(filepath.Join("..", "..", "docs", "agent.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(doc), "```yaml\n"+OptionsTemplate+"```") {
		t.Error("docs/agent.md does not show OptionsTemplate exactly; copy the template into it again")
	}
	for _, m := range Managers {
		if !strings.Contains(string(doc), "| `"+m+"` |") {
			t.Errorf("docs/agent.md does not say where to start an agent for %s", m)
		}
	}
}

// Queue and bank names belong to a site, so the site names them for a job
// that names none, and leaves alone a job that does.
func TestTheSiteNamesTheQueueForAJobThatNamesNone(t *testing.T) {
	// The names are the site's own, in policy.json: the first listed is
	// where a job that names none goes.
	if q, b := (Policy{Queues: []string{"pdebug", "pbatch"}, Banks: []string{"guests"}}).Own(); q != "pdebug" || b != "guests" {
		t.Fatalf("the first of each list: %q %q", q, b)
	}
	if q, b := (Policy{}).Own(); q != "" || b != "" {
		t.Errorf("empty lists leave it to the scheduler: %q %q", q, b)
	}
	if q, _ := (Policy{Queues: []string{"p debug; rm"}}).Own(); q != "" {
		t.Errorf("a name a scheduler would not take is not used: %q", q)
	}
	system := func(spec []byte) map[string]any {
		t.Helper()
		var doc struct {
			Attributes struct {
				System map[string]any `json:"system"`
			} `json:"attributes"`
			Tasks []any `json:"tasks"`
		}
		if err := json.Unmarshal(spec, &doc); err != nil || len(doc.Tasks) != 1 {
			t.Fatalf("the jobspec did not survive: %s %v", spec, err)
		}
		return doc.Attributes.System
	}
	plain := []byte(`{"version":1,"tasks":[{"command":["hostname"]}],"attributes":{"system":{"duration":60}}}`)
	got, err := withSiteDefaults(plain, "pdebug", "guests")
	if err != nil {
		t.Fatal(err)
	}
	if s := system(got); s["queue"] != "pdebug" || s["bank"] != "guests" || s["duration"] != float64(60) {
		t.Errorf("a job that names neither gets the site's: %v", s)
	}
	named := []byte(`{"version":1,"tasks":[{"command":["hostname"]}],"attributes":{"system":{"queue":"pbatch"}}}`)
	got, _ = withSiteDefaults(named, "pdebug", "guests")
	if s := system(got); s["queue"] != "pbatch" || s["bank"] != "guests" {
		t.Errorf("a job that names a queue keeps it: %v", s)
	}
	bare := []byte(`{"version":1,"tasks":[{"command":["hostname"]}]}`)
	got, _ = withSiteDefaults(bare, "pdebug", "")
	if s := system(got); s["queue"] != "pdebug" || s["bank"] != nil {
		t.Errorf("a job with no attributes at all: %v", s)
	}
	if got, _ := withSiteDefaults(plain, "", ""); string(got) != string(plain) {
		t.Error("a site that names nothing changes nothing")
	}
	// The wait reported for a job that names no queue is the wait in the
	// site's own choice of queue, when the scheduler has it.
	a := &Agent{SiteQueue: "pdebug"}
	site := QueueState{Default: "pbatch", ByQueue: map[string]QueueNodes{"pbatch": {Nodes: 10}, "pdebug": {Nodes: 2}}}
	if q := a.ownQueue(site); q != "pdebug" {
		t.Errorf("the site's own queue: %q", q)
	}
	a.SiteQueue = "nosuch"
	if q := a.ownQueue(site); q != "pbatch" {
		t.Errorf("a queue the scheduler does not have falls back to its default: %q", q)
	}
}

// Every job is told which site it is at, whatever it says of that itself.
func TestAJobIsToldWhichSiteItIsAt(t *testing.T) {
	env := func(spec []byte) map[string]string {
		t.Helper()
		var doc struct {
			Attributes struct {
				System struct {
					Environment map[string]string `json:"environment"`
					Duration    int               `json:"duration"`
				} `json:"system"`
			} `json:"attributes"`
		}
		if err := json.Unmarshal(spec, &doc); err != nil {
			t.Fatal(err)
		}
		if doc.Attributes.System.Duration != 60 {
			t.Fatalf("the rest of the job must be kept: %s", spec)
		}
		return doc.Attributes.System.Environment
	}
	plain := []byte(`{"version":1,"attributes":{"system":{"duration":60}}}`)
	got, err := withSiteName(plain, "hazel")
	if err != nil || len(env(got)) != 1 || env(got)[SiteVariable] != "hazel" {
		t.Fatalf("a job with no environment: %s, %v", got, err)
	}
	own := []byte(`{"version":1,"attributes":{"system":{"duration":60,"environment":{"OMP_NUM_THREADS":"4","FLUXQ_CLUSTER":"elsewhere"}}}}`)
	got, err = withSiteName(own, "hazel")
	if e := env(got); err != nil || len(e) != 2 || e[SiteVariable] != "hazel" || e["OMP_NUM_THREADS"] != "4" {
		t.Fatalf("a job with an environment of its own: %s, %v", got, err)
	}
	bare := []byte(`{"version":1,"attributes":{"system":{"duration":60}},"tasks":[]}`)
	if got, _ := withSiteName(bare, ""); string(got) != string(bare) {
		t.Fatalf("an agent with no name changes nothing: %s", got)
	}
	if _, err := withSiteName([]byte(`{"attributes":{"system":{"environment":"PATH=/bin"}}}`), "hazel"); err == nil {
		t.Fatal("an environment that is not an object must be refused")
	}
}
