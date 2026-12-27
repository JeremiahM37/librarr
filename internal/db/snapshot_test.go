package db

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSnapshotAndRestore(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "librarr.db")
	d, err := New(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.CreateUser("alice", "hash", "admin"); err != nil {
		t.Fatal(err)
	}
	if err := d.Ping(context.Background()); err != nil {
		t.Fatalf("ping: %v", err)
	}

	snap := filepath.Join(dir, "snap.db")
	if err := d.Snapshot(snap); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if err := d.Snapshot(snap); err == nil {
		t.Fatal("expected error when destination exists")
	}
	// Mutate live DB after the snapshot, then restore the snapshot.
	if _, err := d.CreateUser("bob", "hash", "user"); err != nil {
		t.Fatal(err)
	}
	d.Close()

	if err := os.Rename(snap, path+".restore"); err != nil {
		t.Fatal(err)
	}
	d2, err := New(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer d2.Close()
	n, _ := d2.CountUsers()
	if n != 1 {
		t.Fatalf("expected restored DB with 1 user, got %d", n)
	}
	if _, err := os.Stat(path + ".restore"); !os.IsNotExist(err) {
		t.Fatal("restore file should be consumed")
	}
	matches, _ := filepath.Glob(path + ".pre-restore-*")
	if len(matches) != 1 {
		t.Fatalf("expected previous DB kept, got %v", matches)
	}
}

func TestPendingRestoreRejectsGarbage(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "librarr.db")
	d, err := New(path)
	if err != nil {
		t.Fatal(err)
	}
	d.CreateUser("alice", "hash", "admin")
	d.Close()

	if err := os.WriteFile(path+".restore", []byte("this is not sqlite"), 0600); err != nil {
		t.Fatal(err)
	}
	d2, err := New(path)
	if err != nil {
		t.Fatalf("garbage restore must not break startup: %v", err)
	}
	defer d2.Close()
	if n, _ := d2.CountUsers(); n != 1 {
		t.Fatalf("live DB should be untouched, users=%d", n)
	}
	if _, err := os.Stat(path + ".restore.rejected"); err != nil {
		t.Fatal("rejected file should be kept for inspection")
	}
}

func TestSessionPersistence(t *testing.T) {
	d, err := New(filepath.Join(t.TempDir(), "librarr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	live := StoredSession{TokenHash: "live", UserID: 1, Username: "a", Role: "admin", Expiry: time.Now().Add(time.Hour)}
	dead := StoredSession{TokenHash: "dead", UserID: 2, Username: "b", Role: "user", Expiry: time.Now().Add(-time.Hour)}
	for _, s := range []StoredSession{live, dead} {
		if err := d.SaveSession(s); err != nil {
			t.Fatal(err)
		}
	}
	got, err := d.LoadSessions()
	if err != nil || len(got) != 1 || got[0].TokenHash != "live" {
		t.Fatalf("LoadSessions = %v, %v", got, err)
	}
	if err := d.DeleteSession("live"); err != nil {
		t.Fatal(err)
	}
	if got, _ := d.LoadSessions(); len(got) != 0 {
		t.Fatalf("expected none, got %v", got)
	}
	if err := d.PurgeExpiredSessions(); err != nil {
		t.Fatal(err)
	}
}

func TestPragmasAreApplied(t *testing.T) {
	d, err := New(filepath.Join(t.TempDir(), "librarr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	var mode string
	if err := d.db.QueryRow(`PRAGMA journal_mode`).Scan(&mode); err != nil || mode != "wal" {
		t.Fatalf("journal_mode = %q (err %v), want wal", mode, err)
	}
	var timeout int
	if err := d.db.QueryRow(`PRAGMA busy_timeout`).Scan(&timeout); err != nil || timeout != 10000 {
		t.Fatalf("busy_timeout = %d (err %v), want 10000", timeout, err)
	}
}

// Readers must keep working while a writer holds the database.
func TestConcurrentReadsAndWritesDoNotBusy(t *testing.T) {
	d, err := New(filepath.Join(t.TempDir(), "librarr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	stop := make(chan struct{})
	errs := make(chan error, 8)
	for i := 0; i < 4; i++ {
		go func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := d.CountUsers(); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	for i := 0; i < 200; i++ {
		if err := d.SaveSession(StoredSession{TokenHash: "t", Expiry: time.Now().Add(time.Hour)}); err != nil {
			close(stop)
			t.Fatalf("write: %v", err)
		}
	}
	close(stop)
	select {
	case err := <-errs:
		t.Fatalf("concurrent read failed: %v", err)
	default:
	}
}
