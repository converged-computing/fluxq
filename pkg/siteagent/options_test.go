package siteagent

import (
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
	if r, err := load(""); err != nil || r.Wait != "fcfs" || r.Kubernetes.Namespace != "default" {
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
