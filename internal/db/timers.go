package db

import (
	"database/sql"
	"time"
)

// GetTimer returns when a background job's wait last started, or the zero
// time when none is stored.
func (d *DB) GetTimer(name string) (time.Time, error) {
	var ts float64
	err := d.db.QueryRow("SELECT started_at FROM timers WHERE name = ?", name).Scan(&ts)
	if err == sql.ErrNoRows {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, err
	}
	return time.Unix(0, int64(ts*1e9)), nil
}

// SetTimer stores when a background job's wait started; the zero time clears
// it.
func (d *DB) SetTimer(name string, startedAt time.Time) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if startedAt.IsZero() {
		_, err := d.db.Exec("DELETE FROM timers WHERE name = ?", name)
		return err
	}
	_, err := d.db.Exec("INSERT OR REPLACE INTO timers (name, started_at) VALUES (?, ?)", name, unixSeconds(startedAt))
	return err
}
