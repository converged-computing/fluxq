package agentlink

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
)

// SQLite is the durable Store. It shares the queue's database file, so one
// file holds everything a control plane has to remember: jobs, agents, the
// unacknowledged offers and the audit trail.
type SQLite struct {
	db *sql.DB
}

const linkSchema = `
CREATE TABLE IF NOT EXISTS fluxq_enrollments (token_hash TEXT PRIMARY KEY, data TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS fluxq_agents      (id TEXT PRIMARY KEY, registered_at TEXT NOT NULL, data TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS fluxq_outbox      (agent TEXT NOT NULL, seq INTEGER NOT NULL, data TEXT NOT NULL, PRIMARY KEY (agent, seq));
CREATE TABLE IF NOT EXISTS fluxq_work        (work TEXT NOT NULL, attempt INTEGER NOT NULL, data TEXT NOT NULL, PRIMARY KEY (work, attempt));
CREATE TABLE IF NOT EXISTS fluxq_audit       (id INTEGER PRIMARY KEY AUTOINCREMENT, data TEXT NOT NULL);
`

func NewSQLite(ctx context.Context, db *sql.DB) (*SQLite, error) {
	if _, err := db.ExecContext(ctx, linkSchema); err != nil {
		return nil, fmt.Errorf("create agent link schema: %w", err)
	}
	return &SQLite{db: db}, nil
}

func (s *SQLite) put(query string, v any, keys ...any) error {
	blob, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = s.db.Exec(query, append(keys, string(blob))...)
	return err
}

func (s *SQLite) get(v any, query string, keys ...any) bool {
	var data string
	if err := s.db.QueryRow(query, keys...).Scan(&data); err != nil {
		return false
	}
	return json.Unmarshal([]byte(data), v) == nil
}

func (s *SQLite) PutEnrollment(e Enrollment) error {
	return s.put(`INSERT INTO fluxq_enrollments (token_hash, data) VALUES (?, ?)
		ON CONFLICT (token_hash) DO UPDATE SET data = excluded.data`, e, e.TokenHash)
}

func (s *SQLite) GetEnrollment(h string) (Enrollment, bool) {
	var e Enrollment
	ok := s.get(&e, `SELECT data FROM fluxq_enrollments WHERE token_hash = ?`, h)
	return e, ok
}

func (s *SQLite) PutAgent(a Agent) error {
	return s.put(`INSERT INTO fluxq_agents (id, registered_at, data) VALUES (?, ?, ?)
		ON CONFLICT (id) DO UPDATE SET data = excluded.data`,
		a, a.ID, a.RegisteredAt.UTC().Format(time.RFC3339Nano))
}

func (s *SQLite) GetAgent(id string) (Agent, bool) {
	var a Agent
	ok := s.get(&a, `SELECT data FROM fluxq_agents WHERE id = ?`, id)
	return a, ok
}

func (s *SQLite) Agents() []Agent {
	rows, err := s.db.Query(`SELECT data FROM fluxq_agents ORDER BY registered_at`)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []Agent
	for rows.Next() {
		var data string
		var a Agent
		if rows.Scan(&data) == nil && json.Unmarshal([]byte(data), &a) == nil {
			out = append(out, a)
		}
	}
	return out
}

func (s *SQLite) PutOutbox(agent string, env protocol.Envelope) error {
	return s.put(`INSERT INTO fluxq_outbox (agent, seq, data) VALUES (?, ?, ?)
		ON CONFLICT (agent, seq) DO UPDATE SET data = excluded.data`, env, agent, env.Seq)
}

func (s *SQLite) Outbox(agent string) []protocol.Envelope {
	rows, err := s.db.Query(`SELECT data FROM fluxq_outbox WHERE agent = ? ORDER BY seq`, agent)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []protocol.Envelope
	for rows.Next() {
		var data string
		var e protocol.Envelope
		if rows.Scan(&data) == nil && json.Unmarshal([]byte(data), &e) == nil {
			out = append(out, e)
		}
	}
	return out
}

func (s *SQLite) TrimOutbox(agent string, upto uint64) error {
	_, err := s.db.Exec(`DELETE FROM fluxq_outbox WHERE agent = ? AND seq <= ?`, agent, upto)
	return err
}

func (s *SQLite) PutWork(w Work) error {
	return s.put(`INSERT INTO fluxq_work (work, attempt, data) VALUES (?, ?, ?)
		ON CONFLICT (work, attempt) DO UPDATE SET data = excluded.data`, w, w.Work, w.Attempt)
}

func (s *SQLite) GetWork(work string, attempt int) (Work, bool) {
	var w Work
	ok := s.get(&w, `SELECT data FROM fluxq_work WHERE work = ? AND attempt = ?`, work, attempt)
	return w, ok
}

func (s *SQLite) Audit(r Record) error {
	return s.put(`INSERT INTO fluxq_audit (data) VALUES (?)`, r)
}

func (s *SQLite) AuditTail(n int) []Record {
	if n <= 0 {
		n = 100
	}
	rows, err := s.db.Query(`SELECT data FROM (SELECT id, data FROM fluxq_audit ORDER BY id DESC LIMIT ?) ORDER BY id`, n)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []Record
	for rows.Next() {
		var data string
		var r Record
		if rows.Scan(&data) == nil && json.Unmarshal([]byte(data), &r) == nil {
			out = append(out, r)
		}
	}
	return out
}
