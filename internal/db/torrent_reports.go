package db

import "database/sql"

// --- Reported torrents ---
//
// A torrent's outcome is announced once while it stays in the client. Its rows
// are dropped when it leaves, so a later download of the same torrent counts as
// a new one, also when Librarr restarted in between.

// createTorrentReports creates the table. Torrents already in the activity log
// start out as reported, so an upgrade does not announce old downloads.
func (d *DB) createTorrentReports() error {
	var name string
	err := d.db.QueryRow(`SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'torrent_reports'`).Scan(&name)
	if err != sql.ErrNoRows {
		return err
	}
	tx, err := d.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, stmt := range []string{
		`CREATE TABLE torrent_reports (
			hash TEXT NOT NULL,
			event_type TEXT NOT NULL,
			PRIMARY KEY (hash, event_type)
		)`,
		`INSERT INTO torrent_reports (hash, event_type)
			SELECT DISTINCT job_id, event_type FROM activity_log
			WHERE event_type IN ('torrent_import', 'download_failed') AND job_id != ''`,
	} {
		if _, err := tx.Exec(stmt); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// MarkTorrentReported records an outcome and reports whether it is new.
func (d *DB) MarkTorrentReported(hash, eventType string) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	res, err := d.db.Exec(`INSERT OR IGNORE INTO torrent_reports (hash, event_type) VALUES (?, ?)`, hash, eventType)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// TorrentReported reports whether an outcome is recorded for a torrent.
func (d *DB) TorrentReported(hash, eventType string) (bool, error) {
	var found bool
	err := d.db.QueryRow(
		`SELECT EXISTS(SELECT 1 FROM torrent_reports WHERE hash = ? AND event_type = ?)`, hash, eventType,
	).Scan(&found)
	return found, err
}

// ForgetTorrentReports drops the outcomes of torrents that are not in keep.
func (d *DB) ForgetTorrentReports(keep map[string]struct{}) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	rows, err := d.db.Query(`SELECT DISTINCT hash FROM torrent_reports`)
	if err != nil {
		return err
	}
	var gone []string
	for rows.Next() {
		var hash string
		if err := rows.Scan(&hash); err != nil {
			rows.Close()
			return err
		}
		if _, ok := keep[hash]; !ok {
			gone = append(gone, hash)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, hash := range gone {
		if _, err := d.db.Exec(`DELETE FROM torrent_reports WHERE hash = ?`, hash); err != nil {
			return err
		}
	}
	return nil
}
