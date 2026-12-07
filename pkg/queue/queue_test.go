package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/identity"
)

func TestStates(t *testing.T) {
	all := []State{Submitted, Matched, Dispatching, Running, Completed, Failed, Offered, Pending, Cancelled, Rejected, Lost}
	inFlight := map[State]bool{Matched: true, Dispatching: true, Offered: true, Pending: true, Running: true}
	terminal := map[State]bool{Completed: true, Failed: true, Cancelled: true}
	for _, s := range all {
		if s.InFlight() != inFlight[s] {
			t.Errorf("%s: InFlight() = %v", s, s.InFlight())
		}
		if s.Terminal() != terminal[s] {
			t.Errorf("%s: Terminal() = %v", s, s.Terminal())
		}
		if s.InFlight() && s.Terminal() {
			t.Errorf("%s cannot be both in flight and over", s)
		}
	}
	// The list given to SQL backends is exactly what InFlight accepts: a state
	// added to one and not the other would be a job the monitor never sees.
	listed := map[State]bool{}
	for _, s := range InFlightStates() {
		listed[State(s)] = true
	}
	if fmt.Sprint(listed) != fmt.Sprint(inFlight) {
		t.Errorf("InFlightStates() %v does not match InFlight() %v", listed, inFlight)
	}
}

func openSQLite(t *testing.T, dsn string) *SQLite {
	t.Helper()
	db, err := NewSQLiteDB(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	q, err := NewSQLite(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	if q.DB() != db {
		t.Fatal("DB() must be the handle the queue was opened on (river shares it)")
	}
	return q
}

func ids(jobs []Job) []string {
	out := []string{}
	for _, j := range jobs {
		out = append(out, j.ID)
	}
	sort.Strings(out)
	return out
}

// Every backend has to behave the same; the manager cannot tell them apart.
func TestQueueBackends(t *testing.T) {
	backends := map[string]func(t *testing.T) Queue{
		"memory": func(*testing.T) Queue { return NewMemory() },
		"sqlite": func(t *testing.T) Queue {
			return openSQLite(t, "file:"+filepath.Join(t.TempDir(), "q.sqlite3")+"?_txlock=immediate")
		},
	}
	for name, mk := range backends {
		t.Run(name, func(t *testing.T) {
			q := mk(t)
			if _, ok := q.Get("job-0001"); ok {
				t.Fatal("an empty queue has no jobs")
			}
			if len(q.All()) != 0 || len(q.Active()) != 0 || len(q.Provisional()) != 0 {
				t.Fatal("an empty queue lists nothing")
			}

			base := time.Now().Add(-time.Hour)
			states := []State{Submitted, Submitted, Matched, Dispatching, Offered, Pending, Running, Completed, Failed, Cancelled}
			for i, st := range states {
				j := Job{ID: fmt.Sprintf("job-%04d", i+1), State: st, SubmittedAt: base.Add(time.Duration(i) * time.Minute)}
				if err := q.Enqueue(j); err != nil {
					t.Fatal(err)
				}
			}
			if got := len(q.All()); got != len(states) {
				t.Fatalf("All: want %d jobs, got %d", len(states), got)
			}
			// Provisional is what is waiting to be placed, oldest first.
			prov := q.Provisional()
			if len(prov) != 2 || prov[0].ID != "job-0001" || prov[1].ID != "job-0002" {
				t.Fatalf("Provisional: %v", ids(prov))
			}
			// Active is what the monitor watches: every in-flight state,
			// including the ones a site agent adds, and nothing that is over.
			want := []string{"job-0003", "job-0004", "job-0005", "job-0006", "job-0007"}
			if got := ids(q.Active()); fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("Active: want %v, got %v", want, got)
			}

			j, ok := q.Get("job-0005")
			if !ok || j.State != Offered {
				t.Fatalf("Get: %+v %v", j, ok)
			}
			j.State, j.ClusterID, j.Note = Completed, "hazel", "finished"
			if err := q.Update(j); err != nil {
				t.Fatal(err)
			}
			got, _ := q.Get("job-0005")
			if got.State != Completed || got.ClusterID != "hazel" || got.Note != "finished" || got.UpdatedAt.IsZero() {
				t.Fatalf("Update did not stick: %+v", got)
			}
			if len(q.Active()) != 4 {
				t.Errorf("a finished job must leave Active: %v", ids(q.Active()))
			}
		})
	}
}

// A signed job has to come back from a durable queue exactly as it went in:
// the bytes are what a site verifies.
func TestSQLiteKeepsASignedJobAcrossARestart(t *testing.T) {
	dsn := "file:" + filepath.Join(t.TempDir(), "q.sqlite3") + "?_txlock=immediate"
	pub, priv, _ := identity.GenerateKey()
	signed, err := identity.SignJobspec(priv, []byte(`{"version":1,"tasks":[{"command":["hostname"]}]}`),
		identity.SignOptions{Sites: []string{"hazel"}})
	if err != nil {
		t.Fatal(err)
	}
	in := Job{ID: "job-0001", State: Offered, SubmittedAt: time.Now(), Signed: signed, StatementID: "st_1",
		Sites: []string{"hazel"}, Declined: []string{"birch"}, Reschedules: 2, ClusterID: "hazel", RemoteHandle: "job-0001#3"}

	db, err := NewSQLiteDB(dsn)
	if err != nil {
		t.Fatal(err)
	}
	q, err := NewSQLite(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(in); err != nil {
		t.Fatal(err)
	}
	db.Close()

	// A new process.
	q2 := openSQLite(t, dsn)
	out, ok := q2.Get("job-0001")
	if !ok {
		t.Fatal("the job did not survive a restart")
	}
	if out.Signed == nil || string(out.Signed.Payload) != string(signed.Payload) || string(out.Signed.Sig) != string(signed.Sig) {
		t.Fatal("the signature did not come back byte for byte")
	}
	if _, err := out.Signed.Verify(map[string]identityKey{identity.KeyID(pub): pub}, time.Now()); err != nil {
		t.Fatalf("a stored signature must still verify: %v", err)
	}
	if out.StatementID != "st_1" || fmt.Sprint(out.Sites) != "[hazel]" || fmt.Sprint(out.Declined) != "[birch]" ||
		out.Reschedules != 2 || out.RemoteHandle != "job-0001#3" || out.State != Offered {
		t.Fatalf("job fields did not survive: %+v", out)
	}
	if len(q2.Active()) != 1 {
		t.Error("an offered job must be picked up by the monitor after a restart")
	}
	// The stored form keeps the signature out of the way of anything that
	// reads jobs as JSON: it is a field, not a replacement for the spec.
	blob, _ := json.Marshal(out)
	if !json.Valid(blob) {
		t.Fatal("a job must encode as JSON")
	}
}
