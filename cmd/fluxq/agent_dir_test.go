package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// One home directory is often mounted on every cluster of a centre. --dir
// is a root, each site's agent is kept under its own name, and the same
// command on each cluster finds that cluster's agent and never another's.
func TestAgentDirectoriesAreNamedForTheirSites(t *testing.T) {
	here, err := os.Hostname()
	if err != nil || here == "" {
		t.Skip("no host name")
	}
	base := t.TempDir()
	t.Setenv("FLUXQ_AGENT_HOME", base)
	enrol := func(dir, cluster, host string) {
		t.Helper()
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		blob := `{"cluster":"` + cluster + `","manager":"flux","enrolled_on":"` + host + `"}`
		if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(blob), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if d, err := newAgentDir("", "dane"); err != nil || d != filepath.Join(base, "dane") {
		t.Fatalf("a new agent goes under its site's name: %q %v", d, err)
	}
	if d, _ := newAgentDir("/root", "dane"); d != "/root/dane" {
		t.Errorf("--dir is the root, and the site's name the directory in it: %q", d)
	}
	if d, _ := newAgentDir("/as-given", ""); d != "/as-given" {
		t.Errorf("a token that has not yet said the site's name: %q", d)
	}
	for _, bad := range []string{"..", "a/b", "Dane"} {
		if _, err := newAgentDir("", bad); err == nil {
			t.Errorf("%q cannot name a directory", bad)
		}
	}
	if _, err := agentDir("", ""); err == nil {
		t.Error("with no agent there is nothing to find")
	}

	// Another cluster's agent, seen through the shared home, is not this
	// machine's however alone it is there.
	other := "zz-elsewhere1003"
	enrol(filepath.Join(base, "tuo"), "tuo", other)
	if _, err := agentDir("", ""); err == nil || !strings.Contains(err.Error(), "fluxq agent init --cluster NAME") || !strings.Contains(err.Error(), other) {
		t.Errorf("another cluster's agent must not be picked up here: %v", err)
	}
	if d, _ := agentDir("", "tuo"); d != filepath.Join(base, "tuo") {
		t.Errorf("by name: %q", d)
	}
	// This cluster's own: found with no name, by root or by default.
	enrol(filepath.Join(base, "dane"), "dane", here)
	for _, root := range []string{"", base} {
		if d, err := agentDir(root, ""); err != nil || d != filepath.Join(base, "dane") {
			t.Errorf("the agent that joined from this machine (root %q): %q %v", root, d, err)
		}
	}
	// Two that could be this machine's: it has to be said.
	enrol(filepath.Join(base, "dane2"), "dane2", here)
	if _, err := agentDir("", ""); err == nil || !strings.Contains(err.Error(), "--cluster NAME") {
		t.Errorf("two agents for this machine and none named: %v", err)
	}
	t.Setenv("FLUXQ_AGENT_HOME", t.TempDir())
	if _, err := agentDir(base, "nope"); err == nil {
		t.Error("a site with no agent here is an error, not another site's agent")
	}

	// An agent kept straight in the root, from before names: found by the
	// name in its configuration.
	old := t.TempDir()
	enrol(old, "oak", here)
	if d, _ := agentDir(old, "oak"); d != old {
		t.Errorf("the older layout, by name: %q", d)
	}
	if d, _ := agentDir(old, ""); d != old {
		t.Errorf("the older layout, by machine: %q", d)
	}
}
