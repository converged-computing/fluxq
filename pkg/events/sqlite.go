package events

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
)

// SQLite keeps every event in the control plane's database file, beside the
// jobs and the agents, so a reader's cursor still means the same thing after
// a restart.
type SQLite struct {
	db *sql.DB
}

const schema = `CREATE TABLE IF NOT EXISTS fluxq_events (seq INTEGER PRIMARY KEY AUTOINCREMENT, data TEXT NOT NULL);`

func NewSQLite(ctx context.Context, db *sql.DB) (*SQLite, error) {
	if _, err := db.ExecContext(ctx, schema); err != nil {
		return nil, fmt.Errorf("create event log schema: %w", err)
	}
	return &SQLite{db: db}, nil
}

func (s *SQLite) Append(e Event) (uint64, error) {
	e.Seq = 0 // the row's number is the event's; it is not stored twice
	blob, err := json.Marshal(e)
	if err != nil {
		return 0, err
	}
	res, err := s.db.Exec(`INSERT INTO fluxq_events (data) VALUES (?)`, string(blob))
	if err != nil {
		return 0, err
	}
	id, err := res.LastInsertId()
	return uint64(id), err
}

func (s *SQLite) After(seq uint64, limit int) ([]Event, error) {
	if limit <= 0 {
		limit = scanBatch
	}
	rows, err := s.db.Query(`SELECT seq, data FROM fluxq_events WHERE seq > ? ORDER BY seq LIMIT ?`, seq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		var n uint64
		var data string
		if err := rows.Scan(&n, &data); err != nil {
			return out, err
		}
		var e Event
		if err := json.Unmarshal([]byte(data), &e); err != nil {
			return out, fmt.Errorf("event %d: %w", n, err)
		}
		e.Seq = n
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *SQLite) Bounds() (uint64, uint64) {
	var lo, hi sql.NullInt64
	if err := s.db.QueryRow(`SELECT MIN(seq), MAX(seq) FROM fluxq_events`).Scan(&lo, &hi); err != nil || !hi.Valid {
		return 0, 0
	}
	return uint64(lo.Int64), uint64(hi.Int64)
}
