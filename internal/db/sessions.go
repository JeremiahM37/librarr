package db

import (
	"context"
	"time"
)

// StoredSession is a persisted login session, keyed by the SHA-256 of the
// session token.
type StoredSession struct {
	TokenHash string
	UserID    int64
	Username  string
	Role      string
	Expiry    time.Time
}

// SaveSession inserts or replaces a session.
func (d *DB) SaveSession(s StoredSession) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, err := d.db.Exec(
		`INSERT OR REPLACE INTO sessions (token_hash, user_id, username, role, expiry) VALUES (?, ?, ?, ?, ?)`,
		s.TokenHash, s.UserID, s.Username, s.Role, float64(s.Expiry.Unix()),
	)
	return err
}

// DeleteSession removes one session.
func (d *DB) DeleteSession(tokenHash string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, err := d.db.Exec(`DELETE FROM sessions WHERE token_hash = ?`, tokenHash)
	return err
}

// PurgeExpiredSessions deletes sessions that have expired.
func (d *DB) PurgeExpiredSessions() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, err := d.db.Exec(`DELETE FROM sessions WHERE expiry < ?`, float64(time.Now().Unix()))
	return err
}

// LoadSessions returns every unexpired session.
func (d *DB) LoadSessions() ([]StoredSession, error) {
	rows, err := d.db.Query(
		`SELECT token_hash, user_id, username, role, expiry FROM sessions WHERE expiry >= ?`,
		float64(time.Now().Unix()),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []StoredSession
	for rows.Next() {
		var s StoredSession
		var exp float64
		if err := rows.Scan(&s.TokenHash, &s.UserID, &s.Username, &s.Role, &exp); err != nil {
			return nil, err
		}
		s.Expiry = time.Unix(int64(exp), 0)
		out = append(out, s)
	}
	return out, rows.Err()
}

// Ping verifies the database is reachable (used by the readiness probe).
func (d *DB) Ping(ctx context.Context) error {
	return d.db.PingContext(ctx)
}
