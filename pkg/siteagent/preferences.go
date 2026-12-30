package siteagent

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
)

// How the owner of the account wants work submitted and run at this site,
// in their own words, in one file of the agent's directory:
//
//	DIR/preferences.md    plain text: where to write and where not to,
//	                      which queue, what to load
//
// The agent does not read it for meaning and nothing here acts on it. It is
// passed on with the heartbeat, for whoever writes a job for this site (a
// person, or an agent on the user's machine) to read before they do. It is
// apart from what the site says it has (subsystems.go), which jobs are
// matched against.
//
// The file is looked at on every heartbeat and read only when its size or
// time has changed. One that cannot be used (too long) is said once in the
// log, and what was read before stands. One that is gone, or empty, is no
// longer reported, and the control plane drops it.

// PreferencesPath is where the agent looks for the site's preferences.
func PreferencesPath(dir string) string { return filepath.Join(dir, "preferences.md") }

// preferencesFile is the file as last read.
type preferencesFile struct {
	size  int64
	mtime time.Time
	seen  bool   // the file was there when last looked at
	hash  string // of text; empty when there is nothing to report
	text  string // what is sent: text only, control characters removed
	err   string // why the file as it is now cannot be used, logged once
}

// preferencesReport is the heartbeat's entry: the hash of the site's
// preferences, with the text only where the control plane does not hold it;
// nil when the site has none.
func (a *Agent) preferencesReport() *protocol.Preferences {
	a.readPreferences()
	f := &a.preferences
	if f.hash == "" {
		return nil
	}
	out := &protocol.Preferences{Hash: f.hash}
	if a.preferencesKnown != f.hash {
		out.Text = f.text
	}
	return out
}

func (a *Agent) readPreferences() {
	f := &a.preferences
	fail := func(why string) {
		if why != f.err {
			f.err = why
			if f.hash != "" {
				why += "; what was read before stands"
			}
			a.logf("preferences: %s", why)
		}
	}
	path := PreferencesPath(a.Dir)
	info, err := os.Stat(path)
	if os.IsNotExist(err) {
		if f.hash != "" {
			a.logf("preferences: %s is gone and is no longer reported", filepath.Base(path))
		}
		*f = preferencesFile{}
		return
	}
	if err != nil {
		fail(err.Error())
		return
	}
	if f.seen && info.Size() == f.size && info.ModTime().Equal(f.mtime) {
		return
	}
	f.seen, f.size, f.mtime = true, info.Size(), info.ModTime()
	if info.IsDir() || info.Size() > protocol.MaxPreferences {
		fail(fmt.Sprintf("%d bytes, and the limit is %d", info.Size(), protocol.MaxPreferences))
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		fail(err.Error())
		return
	}
	// Text only: what could drive the terminal of whoever reads it is left out.
	text := protocol.CleanOutput(string(raw), protocol.MaxPreferences)
	hash := ""
	if text != "" {
		hash = protocol.PreferencesHash(text)
	}
	if hash != f.hash || f.err != "" {
		if hash == "" {
			a.logf("preferences: the file is empty and is not reported")
		} else {
			a.logf("preferences: read, %d bytes", len(text))
		}
	}
	f.hash, f.text, f.err = hash, text, ""
}
