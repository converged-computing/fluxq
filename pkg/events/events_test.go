package events

import (
	"context"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/pkg/jobspec"
	"github.com/converged-computing/fluxq/pkg/queue"
)

func stores(t *testing.T) map[string]func() Store {
	return map[string]func() Store{
		"memory": func() Store { return NewMemory(0) },
		"sqlite": func() Store {
			db, err := queue.NewSQLiteDB("file:" + filepath.Join(t.TempDir(), "e.sqlite3") + "?_txlock=immediate")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { db.Close() })
			s, err := NewSQLite(context.Background(), db)
			if err != nil {
				t.Fatal(err)
			}
			return s
		},
	}
}

func TestACursorReadsEveryEventOnceInOrder(t *testing.T) {
	for name, mk := range stores(t) {
		t.Run(name, func(t *testing.T) {
			l := New(mk())
			if p, err := l.Read(0, Filter{}, 10); err != nil || len(p.Events) != 0 || p.Next != 0 {
				t.Fatalf("an empty log: %+v %v", p, err)
			}
			for i := 0; i < 7; i++ {
				kind, job := "job.running", "job-a"
				if i%2 == 1 {
					kind, job = "site.offer", "job-b"
				}
				e, err := l.Append(Event{Kind: kind, Job: job, Workflow: "wf-" + job})
				if err != nil || e.Seq != uint64(i+1) || e.At.IsZero() {
					t.Fatalf("event %d: %+v %v", i, e, err)
				}
			}
			// In pages, from the start: each once, in order.
			var seen []uint64
			cursor := uint64(0)
			for {
				p, err := l.Read(cursor, Filter{}, 3)
				if err != nil {
					t.Fatal(err)
				}
				if len(p.Events) == 0 {
					break
				}
				for _, e := range p.Events {
					seen = append(seen, e.Seq)
				}
				cursor = p.Next
			}
			if len(seen) != 7 || seen[0] != 1 || seen[6] != 7 || cursor != 7 || l.Head() != 7 {
				t.Fatalf("want 1..7 and the cursor at 7, got %v, cursor %d, head %d", seen, cursor, l.Head())
			}
			// Filters: by job, by workflow, by kind and by a family of kinds.
			for f, want := range map[Filter]int{
				{Job: "job-b"}:                   3,
				{Workflow: "wf-job-a"}:           4,
				{Kind: "site.offer"}:             3,
				{Kind: "job."}:                   4,
				{Kind: "job"}:                    0, // not a family without its dot
				{Job: "job-a", Kind: "site."}:    0,
				{Job: "job-b", Workflow: "nope"}: 0,
			} {
				p, _ := l.Read(0, f, 100)
				if len(p.Events) != want {
					t.Errorf("%+v: want %d events, got %d", f, want, len(p.Events))
				}
				// What the filter passed over is not read again.
				if p.Next != 7 {
					t.Errorf("%+v: the cursor must move past what was passed over, got %d", f, p.Next)
				}
			}
			// A cursor from another log, ahead of this one, starts from here.
			if p, _ := l.Read(999, Filter{}, 10); len(p.Events) != 0 || p.Next != 7 {
				t.Errorf("a cursor ahead of the log: %+v", p)
			}
		})
	}
}

func TestSQLiteKeepsItsNumberingAcrossARestart(t *testing.T) {
	path := "file:" + filepath.Join(t.TempDir(), "e.sqlite3") + "?_txlock=immediate"
	open := func() (*Log, func()) {
		db, err := queue.NewSQLiteDB(path)
		if err != nil {
			t.Fatal(err)
		}
		s, err := NewSQLite(context.Background(), db)
		if err != nil {
			t.Fatal(err)
		}
		return New(s), func() { db.Close() }
	}
	l, closeIt := open()
	for i := 0; i < 3; i++ {
		_, _ = l.Append(Event{Kind: "job.running", Job: "j"})
	}
	closeIt()
	l, closeIt = open()
	defer closeIt()
	e, err := l.Append(Event{Kind: "job.completed", Job: "j"})
	if err != nil || e.Seq != 4 {
		t.Fatalf("the numbering must go on from where it was: %+v %v", e, err)
	}
	if p, _ := l.Read(3, Filter{}, 10); len(p.Events) != 1 || p.Events[0].Kind != "job.completed" {
		t.Fatalf("a cursor kept across the restart must still mean the same: %+v", p)
	}
}

func TestAReaderTooFarBehindIsToldWhatItMissed(t *testing.T) {
	l := New(NewMemory(4))
	for i := 0; i < 10; i++ {
		_, _ = l.Append(Event{Kind: "job.running"})
	}
	p, _ := l.Read(2, Filter{}, 100)
	if p.Missed != 4 || len(p.Events) != 4 || p.Events[0].Seq != 7 || p.Next != 10 {
		t.Fatalf("events 3 to 6 are gone: want missed 4 and events 7..10, got %+v", p)
	}
	if p, _ = l.Read(6, Filter{}, 100); p.Missed != 0 || len(p.Events) != 4 {
		t.Fatalf("a reader at the oldest kept event has missed nothing: %+v", p)
	}
}

func TestWaitReturnsOnAMatchingEventAndNotBefore(t *testing.T) {
	l := New(NewMemory(0))
	_, _ = l.Append(Event{Kind: "job.running", Job: "a"})
	got := make(chan Page, 1)
	go func() {
		p, _ := l.Wait(context.Background(), 1, Filter{Job: "a", Kind: "job.completed"}, 10)
		got <- p
	}()
	// Events the filter does not take do not answer the reader.
	_, _ = l.Append(Event{Kind: "job.completed", Job: "b"})
	_, _ = l.Append(Event{Kind: "job.pending", Job: "a"})
	select {
	case p := <-got:
		t.Fatalf("answered by an event it did not ask for: %+v", p)
	case <-time.After(50 * time.Millisecond):
	}
	_, _ = l.Append(Event{Kind: "job.completed", Job: "a"})
	select {
	case p := <-got:
		if len(p.Events) != 1 || p.Events[0].Seq != 4 || p.Next != 4 {
			t.Fatalf("want event 4: %+v", p)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a waiting reader must be woken by the event it asked for")
	}
	// With nothing to give, it ends with its context, and the cursor has
	// still moved past what it looked at.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	p, err := l.Wait(ctx, 0, Filter{Job: "nobody"}, 10)
	if err != nil || len(p.Events) != 0 || p.Next != 4 {
		t.Fatalf("a wait that ends empty: %+v %v", p, err)
	}
}

func TestNoEventIsLostBetweenAReadAndTheWait(t *testing.T) {
	// Many writers, one reader that only ever waits: it must see every event.
	l := New(NewMemory(0))
	const writers, each = 8, 200
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				_, _ = l.Append(Event{Kind: "job.running"})
			}
		}()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	seen, cursor := 0, uint64(0)
	for seen < writers*each {
		p, err := l.Wait(ctx, cursor, Filter{}, 50)
		if err != nil || ctx.Err() != nil {
			t.Fatalf("saw %d of %d: %v", seen, writers*each, err)
		}
		for _, e := range p.Events {
			if e.Seq != cursor+1 {
				t.Fatalf("event %d after %d: a gap or a repeat", e.Seq, cursor)
			}
			cursor = e.Seq
			seen++
		}
	}
	wg.Wait()
}

func spec(workflow string) jobspec.Jobspec {
	return jobspec.Jobspec{Version: 1, Attributes: &jobspec.Attributes{User: map[string]any{"workflow": workflow}}}
}

func TestEveryChangeToAJobIsAnEvent(t *testing.T) {
	l := New(NewMemory(0))
	q := Recording(queue.NewMemory(), l)
	j := queue.Job{ID: "job-1", Spec: spec("run-7"), State: queue.Submitted}
	if err := q.Enqueue(j); err != nil {
		t.Fatal(err)
	}
	step := func(change func(*queue.Job)) {
		t.Helper()
		j, _ = q.Get("job-1")
		change(&j)
		if err := q.Update(j); err != nil {
			t.Fatal(err)
		}
	}
	step(func(j *queue.Job) { j.State, j.ClusterID = queue.Matched, "hazel" })
	step(func(j *queue.Job) { j.State = queue.Offered })
	step(func(j *queue.Job) { j.Note = "only a note" }) // not an event
	step(func(j *queue.Job) { j.State = queue.Running })
	// hazel hands it back; it goes to be placed again.
	step(func(j *queue.Job) {
		j.State, j.ClusterID, j.Deferrals, j.Note = queue.Submitted, "", 1, "hazel handed the job back unstarted"
	})
	step(func(j *queue.Job) { j.State, j.ClusterID = queue.Matched, "cloud" })
	step(func(j *queue.Job) { j.State = queue.Running })
	one := 1
	step(func(j *queue.Job) { j.State, j.Cause, j.Exit, j.Note = queue.Failed, "exit", &one, "failed (exit 1)" })

	p, _ := l.Read(0, Filter{Workflow: "run-7"}, 100)
	var kinds []string
	for _, e := range p.Events {
		kinds = append(kinds, strings.TrimPrefix(e.Kind, "job."))
		if e.Job != "job-1" {
			t.Errorf("event without its job: %+v", e)
		}
	}
	if got := strings.Join(kinds, " "); got != "submitted matched offered running requeued matched running failed" {
		t.Fatalf("events: %s", got)
	}
	back := p.Events[4]
	if back.Cluster != "hazel" || back.Attempt != 1 || back.From != "running" || back.State != "submitted" ||
		back.Detail != "hazel handed the job back unstarted" || back.Terminal() {
		t.Errorf("the requeue must say which attempt ended, where and why: %+v", back)
	}
	if e := p.Events[5]; e.Cluster != "cloud" || e.Attempt != 2 {
		t.Errorf("the second placement is attempt 2 at cloud: %+v", e)
	}
	last := p.Events[7]
	if !last.Terminal() || last.Cause != "exit" || last.Exit == nil || *last.Exit != 1 || last.Cluster != "cloud" || last.From != "running" {
		t.Errorf("the last event must say why the job ended: %+v", last)
	}
	// A cause on a job that has not ended is not reported as its end.
	if e := p.Events[3]; e.Cause != "" || e.Exit != nil {
		t.Errorf("a running job has no cause yet: %+v", e)
	}
	if p, _ := l.Read(0, Filter{Workflow: "another"}, 100); len(p.Events) != 0 {
		t.Errorf("another workflow's reader sees none of it: %+v", p.Events)
	}
}
