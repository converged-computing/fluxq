// Package events is the control plane's record of what happened, in order.
//
// Every change to a job, and everything a site said or was sent, is one
// numbered Event in one append-only Log. A reader holds a cursor (the number
// of the last event it has seen) and asks for what came after, waiting if
// there is nothing yet. That one mechanism serves a workflow tool that needs
// to know when a step is done, a person watching a run, and an analysis that
// reads the whole history afterwards: the events are the data.
//
// The log is written by the control plane and is its account. A site's own
// statements are in it as the control plane received them (kinds beginning
// "site."), not signed by the site.
package events

import (
	"context"
	"strings"
	"sync"
	"time"
)

// Event is one thing that happened. Seq and At are set by the Log.
type Event struct {
	Seq uint64    `json:"seq"`
	At  time.Time `json:"at"`
	// Kind says what happened: "job.<state>" for a job that changed state
	// ("job.requeued" when an attempt ended and the job went back to be
	// placed again), "site.<what>" for something a site did or was sent.
	Kind string `json:"kind"`
	Job  string `json:"job,omitempty"`
	// Workflow is the label the user signed into the job
	// (attributes.user.workflow), so one run's jobs can be followed together.
	Workflow string `json:"workflow,omitempty"`
	// State is the job's state after the event, and From the one before.
	State string `json:"state,omitempty"`
	From  string `json:"from,omitempty"`
	// Cluster is where: the site an attempt is at, or came back from.
	Cluster string `json:"cluster,omitempty"`
	Agent   string `json:"agent,omitempty"`
	Attempt int    `json:"attempt,omitempty"`
	// Cause and Exit are why a job ended, as far as its site could tell:
	// "exit" is the program's own doing, "timeout" its time limit; "node" and
	// "alloc" are the site's. Empty when no site said.
	Cause  string `json:"cause,omitempty"`
	Exit   *int   `json:"exit,omitempty"`
	Detail string `json:"detail,omitempty"`
	// Nodes and SaidWaitS are on "site.offer" for a job sent to a site's
	// shared queue: the job's size, and what the site had said such a job
	// would wait (absent when it had said nothing). With when the job
	// started or left, they are all an estimate of a site's wait is
	// learned from, so the log alone is enough to learn it again.
	Nodes     int  `json:"nodes,omitempty"`
	SaidWaitS *int `json:"said_wait_s,omitempty"`
	// WaitedS is on "site.started": how long the job waited in the site's
	// shared queue before it started, in seconds.
	WaitedS *float64 `json:"waited_s,omitempty"`
}

// Terminal says whether the event ends its job.
func (e Event) Terminal() bool {
	switch e.Kind {
	case "job.completed", "job.failed", "job.cancelled":
		return true
	}
	return false
}

// Filter chooses events. The zero Filter takes every event.
type Filter struct {
	Job      string
	Workflow string
	// Kind matches a whole kind, or every kind under a prefix that ends in a
	// dot ("job." is every job event).
	Kind string
}

func (f Filter) Match(e Event) bool {
	if f.Job != "" && e.Job != f.Job {
		return false
	}
	if f.Workflow != "" && e.Workflow != f.Workflow {
		return false
	}
	if f.Kind != "" && e.Kind != f.Kind && !(strings.HasSuffix(f.Kind, ".") && strings.HasPrefix(e.Kind, f.Kind)) {
		return false
	}
	return true
}

// Store keeps the events. Seq starts at 1 and never repeats or goes back.
type Store interface {
	// Append stores e and returns the number it was given.
	Append(e Event) (uint64, error)
	// After returns up to limit events numbered above seq, oldest first.
	After(seq uint64, limit int) ([]Event, error)
	// Bounds are the numbers of the oldest and newest events kept; 0, 0 when
	// there are none.
	Bounds() (oldest, newest uint64)
}

// Log is the one event log of a control plane. It is safe for concurrent use.
type Log struct {
	// Now is the clock, for a simulator. Nil is time.Now.
	Now func() time.Time

	mu      sync.Mutex
	store   Store
	changed chan struct{} // closed, and replaced, on every append
	tap     func(Event)   // given every event as it is appended, in order
}

func New(s Store) *Log { return &Log{store: s, changed: make(chan struct{})} }

// Append adds an event and wakes every reader waiting for one.
func (l *Log) Append(e Event) (Event, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.Now != nil {
		e.At = l.Now().UTC()
	} else {
		e.At = time.Now().UTC()
	}
	seq, err := l.store.Append(e)
	if err != nil {
		return Event{}, err
	}
	e.Seq = seq
	if l.tap != nil {
		l.tap(e)
	}
	close(l.changed)
	l.changed = make(chan struct{})
	return e, nil
}

// Head is the number of the newest event, the cursor of a reader that wants
// only what happens from now on.
func (l *Log) Head() uint64 {
	_, newest := l.store.Bounds()
	return newest
}

// Page is an answer to a read.
type Page struct {
	Events []Event `json:"events"`
	// Next is the cursor for the following read. It can be ahead of the last
	// event returned: events the filter passed over are not read again.
	Next uint64 `json:"next"`
	// Missed counts events after the reader's cursor that are no longer
	// kept. A reader that sees it has a gap and should read the state it
	// follows (the jobs) afresh.
	Missed uint64 `json:"missed,omitempty"`
}

const scanBatch = 512

// Read returns up to limit events after the cursor that the filter takes.
func (l *Log) Read(after uint64, f Filter, limit int) (Page, error) {
	if limit <= 0 {
		limit = 100
	}
	p := Page{Events: []Event{}, Next: after}
	if oldest, newest := l.store.Bounds(); newest != 0 && after+1 < oldest {
		p.Missed = oldest - 1 - after
		p.Next = oldest - 1
	} else if after > newest {
		// A cursor from another log (the control plane lost its database):
		// start again from what there is.
		p.Missed, p.Next = 0, newest
		return p, nil
	}
	for len(p.Events) < limit {
		batch, err := l.store.After(p.Next, scanBatch)
		if err != nil {
			return p, err
		}
		for _, e := range batch {
			if len(p.Events) == limit {
				return p, nil
			}
			p.Next = e.Seq
			if f.Match(e) {
				p.Events = append(p.Events, e)
			}
		}
		if len(batch) < scanBatch {
			break
		}
	}
	return p, nil
}

// Wait is Read that, finding nothing, waits for an event the filter takes
// until ctx ends. It then returns an empty page with the cursor moved on.
func (l *Log) Wait(ctx context.Context, after uint64, f Filter, limit int) (Page, error) {
	for {
		l.mu.Lock()
		changed := l.changed
		l.mu.Unlock()
		p, err := l.Read(after, f, limit)
		if err != nil || len(p.Events) > 0 || p.Missed > 0 {
			return p, err
		}
		after = p.Next
		select {
		case <-ctx.Done():
			return p, nil
		case <-changed:
		}
	}
}

// Memory keeps the newest events in memory, and nothing across a restart.
type Memory struct {
	mu    sync.Mutex
	keep  int
	first uint64 // seq of events[0]
	evs   []Event
}

// DefaultKeep is how many events a Memory store holds before the oldest go.
const DefaultKeep = 1 << 16

// NewMemory keeps the newest keep events (DefaultKeep when keep is not
// positive).
func NewMemory(keep int) *Memory {
	if keep <= 0 {
		keep = DefaultKeep
	}
	return &Memory{keep: keep, first: 1}
}

func (m *Memory) Append(e Event) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e.Seq = m.first + uint64(len(m.evs))
	m.evs = append(m.evs, e)
	if over := len(m.evs) - m.keep; over > 0 {
		m.evs = append([]Event(nil), m.evs[over:]...)
		m.first += uint64(over)
	}
	return e.Seq, nil
}

func (m *Memory) After(seq uint64, limit int) ([]Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	i := 0
	if seq >= m.first {
		i = int(seq - m.first + 1)
	}
	if i >= len(m.evs) {
		return nil, nil
	}
	end := len(m.evs)
	if limit > 0 && i+limit < end {
		end = i + limit
	}
	return append([]Event(nil), m.evs[i:end]...), nil
}

func (m *Memory) Bounds() (uint64, uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.evs) == 0 {
		// Nothing kept, but the numbering may have moved on.
		return 0, m.first - 1
	}
	return m.first, m.first + uint64(len(m.evs)) - 1
}
