package siteagent_test

import (
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// One agent a directory: the second is refused and told who holds it, and
// the directory is free again the moment the first lets go.
func TestASecondAgentOnADirectoryIsRefused(t *testing.T) {
	dir := t.TempDir()
	release, warn, err := siteagent.Lock(dir)
	if err != nil || warn != "" {
		t.Fatalf("the first agent takes the directory: warn=%q err=%v", warn, err)
	}
	_, _, err = siteagent.Lock(dir)
	if !errors.Is(err, siteagent.ErrRunning) || !strings.Contains(err.Error(), "pid ") || !strings.Contains(err.Error(), dir) {
		t.Fatalf("a second agent must be refused, and told which directory and who holds it: %v", err)
	}
	release()
	again, warn, err := siteagent.Lock(dir)
	if err != nil || warn != "" {
		t.Fatalf("the directory is free once its agent has stopped: warn=%q err=%v", warn, err)
	}
	again()
	// A directory that cannot hold the lock file does not keep the agent
	// from running: it is warned of, not refused.
	if _, warn, err := siteagent.Lock(dir + "/not-there"); err != nil || warn == "" {
		t.Fatalf("no lock file is a warning: warn=%q err=%v", warn, err)
	}
	_ = os.Remove(siteagent.LockPath(dir))
}
