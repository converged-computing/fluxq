package siteagent

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/converged-computing/fluxq/pkg/protocol"
)

func TestTheAgentKeepsItsOwnBoundedLog(t *testing.T) {
	dir := t.TempDir()
	l, err := OpenLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	line := append(bytes.Repeat([]byte("x"), 1023), '\n')
	for i := 0; i < (maxLogBytes>>10)+10; i++ { // just over one file
		if _, err := l.Write(line); err != nil {
			t.Fatal(err)
		}
	}
	l.Write([]byte("last\n"))
	cur, _ := os.Stat(LogPath(dir))
	old, err := os.Stat(LogPath(dir) + ".1")
	if err != nil || old.Size() > maxLogBytes || cur.Size() > maxLogBytes || cur.Size() == 0 {
		t.Fatalf("the log was not turned over: current %v, previous %v (%v)", cur.Size(), old, err)
	}
	if cur.Mode().Perm() != 0o600 {
		t.Errorf("the log is readable by others: %v", cur.Mode().Perm())
	}
	tail, err := LogTail(dir, 3)
	if err != nil || len(tail) != 3 || tail[2] != "last" {
		t.Fatalf("tail: %v %v", len(tail), err)
	}
	// It is appended to, not begun again, by the next run.
	l2, _ := OpenLog(dir)
	l2.Write([]byte("again\n"))
	l2.Close()
	if tail, _ := LogTail(dir, 2); tail[0] != "last" || tail[1] != "again" {
		t.Errorf("a second run did not append: %q", tail)
	}
}

func TestAnAgentIsTiedToTheClusterItJoinedFrom(t *testing.T) {
	for host, want := range map[string]string{"tuolumne1003": "tuolumne", "oak7.site.gov": "oak", "Dane12": "dane", "login": "login"} {
		if got := HostFamily(host); got != want {
			t.Errorf("HostFamily(%q) = %q, want %q", host, got, want)
		}
	}
	here, err := os.Hostname()
	if err != nil || here == "" {
		t.Skip("no host name")
	}
	dir := t.TempDir()
	put := func(c Config) {
		t.Helper()
		if err := writeJSON(configPath(dir), c, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// Joined before the host was recorded: the first run writes it down.
	put(Config{Cluster: "oak", Manager: "flux"})
	if note, err := CheckHost(dir); err != nil || note == "" {
		t.Fatalf("first run: %q %v", note, err)
	}
	if c, _ := ReadConfig(dir); c.EnrolledOn != here {
		t.Fatalf("the host was not recorded: %+v", c)
	}
	if note, err := CheckHost(dir); err != nil || note != "" {
		t.Errorf("the same machine again: %q %v", note, err)
	}
	// The same directory, seen from another cluster through a shared home.
	put(Config{Cluster: "oak", Manager: "flux", EnrolledOn: "zz-another-cluster-" + "x1001"})
	if _, err := CheckHost(dir); err == nil || !strings.Contains(err.Error(), "fluxq agent init --cluster") {
		t.Errorf("an agent run on another cluster must be refused and told what to do: %v", err)
	}
	// A provisioner or a Kubernetes agent has no login node to be tied to.
	put(Config{Cluster: "kube", Manager: "kubernetes", EnrolledOn: "zz-pod-abc"})
	if _, err := CheckHost(dir); err != nil {
		t.Errorf("only login-node agents are tied to a host: %v", err)
	}
}

func TestOnlyTheEndOfAJobsOutputLeavesTheSite(t *testing.T) {
	if out, cut := tailOf([]byte("a\nb\n"), 100); string(out) != "a\nb\n" || cut {
		t.Errorf("short output is whole: %q %v", out, cut)
	}
	if out, cut := tailOf([]byte("first line\nsecond\nthird\n"), 12); string(out) != "third\n" || !cut {
		t.Errorf("the end, from the start of a line: %q %v", out, cut)
	}
	path := filepath.Join(t.TempDir(), "slurm-1.out")
	if err := os.WriteFile(path, []byte(strings.Repeat("x", 500)+"\nlast\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, cut, err := tailFile(path, 20); err != nil || !cut || !strings.HasSuffix(string(out), "last\n") || len(out) > 20 {
		t.Errorf("the end of a file: %q %v %v", out, cut, err)
	}
	// A job's output must not drive the terminal of whoever reads it.
	if got := protocol.CleanOutput("ok\x1b[2J\x07\tdone\n\xff", 100); got != "ok[2J\tdone\n?" {
		t.Errorf("made safe to print: %q", got)
	}
	if got := protocol.CleanOutput("0123456789", 4); got != "6789" {
		t.Errorf("bounded to the end: %q", got)
	}
}
