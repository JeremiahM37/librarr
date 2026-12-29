package db

import (
	"path/filepath"
	"testing"
)

func TestTorrentReportsStartFromTheActivityLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "librarr.db")
	d, err := New(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range [][2]string{{"torrent_import", "seeding"}, {"torrent_import", "seeding"}, {"nzb_import", "nzo_1"}, {"torrent_import", ""}} {
		if err := d.LogEvent(e[0], "Dune", "", nil, e[1]); err != nil {
			t.Fatal(err)
		}
	}
	// A database from before the table existed.
	if _, err := d.db.Exec(`DROP TABLE torrent_reports`); err != nil {
		t.Fatal(err)
	}
	d.Close()

	reopen := func() *DB {
		d, err := New(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { d.Close() })
		return d
	}
	first := func(d *DB, hash string) bool {
		t.Helper()
		isFirst, err := d.MarkTorrentReported(hash, "torrent_import")
		if err != nil {
			t.Fatal(err)
		}
		return isFirst
	}

	d = reopen()
	if first(d, "seeding") {
		t.Error("an upgrade announces a torrent that was already imported")
	}
	if !first(d, "new") || first(d, "new") {
		t.Error("a new torrent must be announced exactly once")
	}
	if err := d.ForgetTorrentReports(map[string]struct{}{"new": {}}); err != nil {
		t.Fatal(err)
	}

	// The next start must not read the log again.
	d = reopen()
	if !first(d, "seeding") {
		t.Error("a torrent that left the client is still marked")
	}
	if first(d, "new") {
		t.Error("a torrent still in the client lost its mark")
	}
}
