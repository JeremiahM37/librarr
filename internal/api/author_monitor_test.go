package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

const day = 24 * time.Hour

// authorLoopTest runs test against a server and a stub Open Library that
// answers with the given status and counts its requests. It runs in a synctest
// bubble: time.Sleep moves a fake clock, so days pass at once.
func authorLoopTest(t *testing.T, status int, test func(t *testing.T, s *Server, calls *atomic.Int32)) {
	t.Helper()
	var calls atomic.Int32
	stub := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(status)
		fmt.Fprintf(w, `{"docs":[{"key":"/works/OL1W","title":"Debut","author_name":[%q]}]}`, r.URL.Query().Get("author"))
	}))
	// The fake clock stands still while a connection is open.
	stub.Config.SetKeepAlivesEnabled(false)
	stub.Start()
	defer stub.Close()

	synctest.Test(t, func(t *testing.T) {
		s := wantedTestServer(t)
		s.authorMonitor.SetOpenLibraryURL(stub.URL)
		test(t, s, &calls)
	})
}

func followAuthor(t *testing.T, s *Server, name string, intervalDays int) {
	t.Helper()
	if _, err := s.db.AddMonitoredAuthor(name, intervalDays); err != nil {
		t.Fatal(err)
	}
}

// wantCallsAfter lets d pass, then checks the number of requests so far.
func wantCallsAfter(t *testing.T, d time.Duration, calls *atomic.Int32, want int32) {
	t.Helper()
	time.Sleep(d)
	synctest.Wait()
	if got := calls.Load(); got != want {
		t.Fatalf("after another %v: %d Open Library requests, want %d", d, got, want)
	}
}

func TestAuthorMonitor_ChecksSoonAfterStartup(t *testing.T) {
	authorLoopTest(t, http.StatusOK, func(t *testing.T, s *Server, calls *atomic.Int32) {
		followAuthor(t, s, "Ann Leckie", 7)
		followAuthor(t, s, "Martha Wells", 7)
		go s.StartScheduler(t.Context())

		wantCallsAfter(t, 5*time.Minute, calls, 2)
		wantCallsAfter(t, 6*day, calls, 2)
		wantCallsAfter(t, day+time.Hour, calls, 4)
	})
}

func TestAuthorMonitor_FollowsEachAuthorsInterval(t *testing.T) {
	authorLoopTest(t, http.StatusOK, func(t *testing.T, s *Server, calls *atomic.Int32) {
		followAuthor(t, s, "Daily Author", 1)
		followAuthor(t, s, "Monthly Author", 30)
		go s.StartScheduler(t.Context())

		wantCallsAfter(t, 5*time.Minute, calls, 2)
		wantCallsAfter(t, 12*time.Hour, calls, 2)
		wantCallsAfter(t, 12*time.Hour, calls, 3)
		wantCallsAfter(t, 2*day, calls, 5)
	})
}

func TestAuthorMonitor_SettingAppliesWithoutRestart(t *testing.T) {
	authorLoopTest(t, http.StatusOK, func(t *testing.T, s *Server, calls *atomic.Int32) {
		s.cfg.AuthorMonitorEnabled = false
		followAuthor(t, s, "Ann Leckie", 1)
		go s.StartScheduler(t.Context())
		wantCallsAfter(t, 3*day, calls, 0)

		saveAuthorMonitorSetting(t, s, true)
		wantCallsAfter(t, time.Second, calls, 1)
		wantCallsAfter(t, day, calls, 2)

		saveAuthorMonitorSetting(t, s, false)
		wantCallsAfter(t, 3*day, calls, 2)
	})
}

func saveAuthorMonitorSetting(t *testing.T, s *Server, enabled bool) {
	t.Helper()
	rec := httptest.NewRecorder()
	s.handleSaveSettings(rec, adminReq("POST", "/api/settings", map[string]interface{}{"author_monitor_enabled": enabled}))
	if rec.Code != http.StatusOK {
		t.Fatalf("save: %d %s", rec.Code, rec.Body)
	}
}

// A failed check waits for the author's next interval like any other, so an
// Open Library outage is not met with a request every hour.
func TestAuthorMonitor_FailedCheckIsNotRepeatedEveryHour(t *testing.T) {
	authorLoopTest(t, http.StatusServiceUnavailable, func(t *testing.T, s *Server, calls *atomic.Int32) {
		followAuthor(t, s, "Ann Leckie", 7)
		go s.StartScheduler(t.Context())

		wantCallsAfter(t, 5*time.Minute, calls, 1)
		wantCallsAfter(t, 6*day, calls, 1)
		wantCallsAfter(t, day+time.Hour, calls, 2)
	})
}

func TestAuthorMonitor_SpacesOutRequests(t *testing.T) {
	authorLoopTest(t, http.StatusOK, func(t *testing.T, s *Server, calls *atomic.Int32) {
		for i := range 10 {
			followAuthor(t, s, fmt.Sprintf("Author %d", i), 7)
		}
		start := time.Now()
		s.authorMonitor.CheckAuthors(t.Context())
		if got, took := calls.Load(), time.Since(start); got != 10 || took < 9*time.Second {
			t.Fatalf("%d requests in %v, want 10 at no more than one per second", got, took)
		}
	})
}
