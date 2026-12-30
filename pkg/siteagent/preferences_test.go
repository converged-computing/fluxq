package siteagent_test

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// The owner of the account writes preferences.md in the agent's directory,
// and whoever writes a job for the site can read it at the control plane.
// The file is followed: changed, emptied and removed.
func TestPreferencesWrittenAtTheSiteAreReadAtTheControlPlane(t *testing.T) {
	r := newRig(t)
	path := siteagent.PreferencesPath(r.dir)
	write := func(text string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
		// A new time, whatever the filesystem's clock does within a test.
		when := time.Now().Add(time.Duration(len(text)) * time.Second)
		if err := os.Chtimes(path, when, when); err != nil {
			t.Fatal(err)
		}
	}
	pull := func() (string, bool) {
		t.Helper()
		r.advance(time.Second)
		r.pull()
		return r.link.Preferences("hazel")
	}
	if _, ok := pull(); ok {
		t.Fatal("no file, no preferences")
	}
	write("Work under /usr/workspace/me.\nNever write in the home directory.\n")
	if text, ok := pull(); !ok || !strings.Contains(text, "Never write in the home directory.") {
		t.Fatalf("the text must reach the control plane: %q %v", text, ok)
	}
	// Unchanged, it stands over further heartbeats.
	pull()
	if text, ok := pull(); !ok || !strings.HasPrefix(text, "Work under") {
		t.Fatalf("unchanged, it stands: %q %v", text, ok)
	}
	// What would drive a terminal is left out by the agent, not refused.
	write("Use the pdebug queue.\x1b[2J\n")
	if text, _ := pull(); text != "Use the pdebug queue.[2J\n" {
		t.Fatalf("a changed file replaces the text, as text only: %q", text)
	}
	// A file too long to send: what was read before stands.
	write(strings.Repeat("x", protocol.MaxPreferences+1))
	if text, _ := pull(); text != "Use the pdebug queue.[2J\n" {
		t.Fatalf("a file that cannot be used leaves what was read: %q", text)
	}
	// Emptied, and then gone.
	write("")
	if _, ok := pull(); ok {
		t.Fatal("an empty file is no preferences")
	}
	write("Back again.\n")
	if text, _ := pull(); text != "Back again.\n" {
		t.Fatalf("%q", text)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, ok := pull(); ok {
		t.Fatal("a file that is gone is no longer reported")
	}
}
