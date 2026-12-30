package siteagent

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// ErrRunning is an agent directory another running agent holds.
var ErrRunning = errors.New("another agent is running on this directory")

// LockPath is the file an agent holds for as long as it runs.
func LockPath(dir string) string { return filepath.Join(dir, "agent.lock") }

// Lock takes the agent directory for this process, for as long as it lives.
//
// Two agents on one directory each keep their own count of the messages
// they send and each write the one state file. The control plane takes a
// number once, so the answers of whichever counts lower are dropped as
// repeats: the site accepts work, the control plane never hears of it, and
// nothing says why (Tuolumne on 2026-12-27; Google for a night, the day
// after). So the second agent does not start.
//
// The lock is the kernel's (flock), not a file's presence: it goes when the
// process does, however that is, so there is never a stale one to clear. The
// file says who holds it, for the message. Where the file system cannot lock
// at all the agent still runs, and warn says so: a site is not kept out of
// the fleet by its home directory.
func Lock(dir string) (release func(), warn string, err error) {
	f, err := os.OpenFile(LockPath(dir), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return func() {}, fmt.Sprintf("cannot open %s (%v): nothing stops a second agent on this directory", LockPath(dir), err), nil
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			who, _ := os.ReadFile(LockPath(dir))
			f.Close()
			by := strings.TrimSpace(string(who))
			if by == "" {
				by = "it does not say which"
			}
			return nil, "", fmt.Errorf("%w: %s (%s). Stop that one first, or run this one on its own directory: two agents on one directory lose each other's messages", ErrRunning, dir, by)
		}
		f.Close()
		return func() {}, fmt.Sprintf("this file system does not lock %s (%v): nothing stops a second agent on this directory", LockPath(dir), err), nil
	}
	host, _ := os.Hostname()
	_ = f.Truncate(0)
	_, _ = f.WriteAt([]byte(fmt.Sprintf("pid %d on %s since %s\n", os.Getpid(), host, time.Now().UTC().Format(time.RFC3339))), 0)
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		f.Close()
	}, "", nil
}
