package agentlink

import "time"

// Attempt is one request that was made of a site, as it turned out: when it
// was sent, when its outcome was known, and whether the site delivered.
type Attempt struct {
	Sent, Known time.Time
	Kept        bool
}

// Replay asks what the trust record would have done with a sequence of
// requests that were in fact all made: for each, in the order given (by
// Sent), whether the site would have been held at that moment, so that the
// request would not have gone. A request that would have gone is recorded
// with the outcome it had, exactly as the control plane records one (kept
// and broken above; a request sent while the record ends in failures is a
// probe). One that would not have gone leaves no record: its outcome was
// never seen.
//
// It reads a real history against the record; it is not a simulation. It
// rests on one assumption, that what a request met did not depend on which
// earlier requests were made.
func Replay(attempts []Attempt, cfg Config) (sent []bool) {
	cfg = cfg.withDefaults()
	var t Trust
	sent = make([]bool, len(attempts))
	for i, a := range attempts {
		r := t.at(a.Sent, cfg, nil)
		if r.Held {
			continue
		}
		sent[i] = true
		if r.Streak > 0 || !r.NextTry.IsZero() {
			t.ProbeAt = a.Sent
		}
		if a.Kept {
			if r := t.at(a.Known, cfg, nil); r.Streak > 0 && r.Down >= 0.5 {
				t.Seen = t.Seen[:len(t.Seen)-r.Streak] // that was an outage, and it is over
			}
			t.add(Outcome{At: a.Known.UTC(), Kept: true}, cfg.TrustWindow)
		} else {
			t.add(Outcome{At: a.Known.UTC(), LostS: a.Known.Sub(a.Sent).Seconds()}, cfg.TrustWindow)
		}
	}
	return sent
}
