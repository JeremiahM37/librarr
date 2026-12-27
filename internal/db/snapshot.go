package db

import (
	"database/sql"
	"fmt"
	"log/slog"
	"os"
	"time"

	_ "modernc.org/sqlite"
)

// Snapshot writes a transactionally consistent copy of the live database to
// dest using VACUUM INTO. Copying the raw .db file of a WAL-mode database
// while it is being written can produce a backup that is missing recent
// commits or is corrupt; VACUUM INTO does not. dest must not already exist.
func (d *DB) Snapshot(dest string) error {
	if _, err := os.Stat(dest); err == nil {
		return fmt.Errorf("snapshot destination already exists")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, err := d.db.Exec(`VACUUM INTO ?`, dest); err != nil {
		return fmt.Errorf("vacuum into: %w", err)
	}
	return nil
}

// ApplyPendingRestore swaps in "<path>.restore" (written by the restore API)
// as the live database. It must run before the database is opened. The
// candidate is checked with PRAGMA integrity_check first, the previous
// database is kept as "<path>.pre-restore-<timestamp>", and stale -wal/-shm
// files are removed so they cannot be replayed onto the restored database.
// A candidate that fails validation is renamed to "<path>.restore.rejected"
// and startup continues with the existing database.
func ApplyPendingRestore(path string) error {
	candidate := path + ".restore"
	if _, err := os.Stat(candidate); err != nil {
		return nil // nothing pending
	}

	if err := checkSQLiteIntegrity(candidate); err != nil {
		slog.Error("pending restore rejected: not a valid database", "error", err)
		_ = os.Rename(candidate, candidate+".rejected")
		return nil
	}

	if _, err := os.Stat(path); err == nil {
		prev := fmt.Sprintf("%s.pre-restore-%s", path, time.Now().Format("20060102-150405"))
		if err := os.Rename(path, prev); err != nil {
			return fmt.Errorf("keep previous database: %w", err)
		}
		slog.Info("previous database kept", "path", prev)
	}
	_ = os.Remove(path + "-wal")
	_ = os.Remove(path + "-shm")

	if err := os.Rename(candidate, path); err != nil {
		return fmt.Errorf("install restored database: %w", err)
	}
	slog.Info("restored database applied", "path", path)
	return nil
}

func checkSQLiteIntegrity(file string) error {
	conn, err := sql.Open("sqlite", "file:"+file+"?mode=ro")
	if err != nil {
		return err
	}
	defer conn.Close()
	var result string
	if err := conn.QueryRow(`PRAGMA integrity_check`).Scan(&result); err != nil {
		return err
	}
	if result != "ok" {
		return fmt.Errorf("integrity_check: %s", result)
	}
	return nil
}
