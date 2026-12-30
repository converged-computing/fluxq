package agentlink

import (
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
)

func prefs(text string) *protocol.Preferences {
	return &protocol.Preferences{Hash: protocol.PreferencesHash(text), Text: text}
}

// A site's owner writes how work is to be submitted and run there. The text
// is taken whole once and by hash after that, replaced when it changes,
// dropped when the site no longer has it, and it is apart from the site's
// subsystems: nothing is handed to the fleet.
func TestASitesPreferencesAreKeptForWhoeverWritesAJob(t *testing.T) {
	c := &clock{time.Now()}
	l := New(NewMemory(), Config{HeartbeatInterval: 10 * time.Second})
	l.Now = c.now
	hooked(l)
	d := describedBy(l)
	hazel := join(t, l, "hazel")
	report(t, l, c, hazel, "hazel", 2)
	send := func(p *protocol.Preferences) (protocol.Batch, error) {
		t.Helper()
		return l.Sync(hazel, beat(t, c, hazel, protocol.Heartbeat{Preferences: p}), 0)
	}
	if _, ok := l.Preferences("hazel"); ok {
		t.Fatal("a site that has sent none has none")
	}
	first := "Work under /usr/workspace/me.\nNever write in the home directory.\n"
	out, err := send(prefs(first))
	if err != nil {
		t.Fatal(err)
	}
	if text, ok := l.Preferences("hazel"); !ok || text != first || out.PreferencesHash != protocol.PreferencesHash(first) {
		t.Fatalf("the text must be kept and the reply say so: %q %v %q", text, ok, out.PreferencesHash)
	}
	if d.sets != 0 {
		t.Fatal("preferences are not a subsystem: nothing goes to the fleet")
	}
	// By hash alone it stands.
	if _, err := send(&protocol.Preferences{Hash: protocol.PreferencesHash(first)}); err != nil {
		t.Fatal(err)
	}
	if text, _ := l.Preferences("hazel"); text != first {
		t.Fatalf("by hash alone the text stands: %q", text)
	}
	// A change replaces it.
	second := "Use the pdebug queue for anything under 30 minutes.\n"
	if _, err := send(prefs(second)); err != nil {
		t.Fatal(err)
	}
	if text, _ := l.Preferences("hazel"); text != second {
		t.Fatalf("a changed text must replace the old: %q", text)
	}
	// What cannot be shown safely, or is not what it says it is, is refused,
	// and what was held stands.
	for name, bad := range map[string]*protocol.Preferences{
		"too long":            prefs(strings.Repeat("x", protocol.MaxPreferences+1)),
		"an escape sequence":  prefs("clear the screen \x1b[2J"),
		"not text":            prefs("\xff\xfe"),
		"another text's hash": {Hash: protocol.PreferencesHash("other"), Text: "this"},
	} {
		if _, err := send(bad); err == nil {
			t.Errorf("%s: must be refused", name)
		}
		if text, _ := l.Preferences("hazel"); text != second {
			t.Fatalf("%s: what was held must stand: %q", name, text)
		}
	}
	// Another cluster has none of it.
	if _, ok := l.Preferences("birch"); ok {
		t.Fatal("a cluster with no agent has no preferences")
	}
	// A site that no longer sends any has none.
	out, err = send(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := l.Preferences("hazel"); ok || out.PreferencesHash != "" {
		t.Fatal("preferences the site no longer has must be dropped")
	}
}
