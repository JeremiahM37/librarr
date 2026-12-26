package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JeremiahM37/librarr/internal/models"
	"github.com/JeremiahM37/librarr/internal/scheduler"
	"github.com/JeremiahM37/librarr/internal/search"
	"github.com/JeremiahM37/librarr/internal/webhook"
)

// countingSource is a search source that finds nothing and counts its
// searches. With one wanted item, that is the number of scans.
type countingSource struct {
	searches atomic.Int32
	hang     chan struct{} // when set, searches hang until it is closed
}

func (c *countingSource) Name() string         { return "counting" }
func (c *countingSource) Label() string        { return "Counting" }
func (c *countingSource) Enabled() bool        { return true }
func (c *countingSource) SearchTab() string    { return "main" }
func (c *countingSource) DownloadType() string { return "direct" }
func (c *countingSource) Search(context.Context, string) ([]models.SearchResult, error) {
	c.searches.Add(1)
	if c.hang != nil {
		<-c.hang
	}
	return nil, nil
}

// wantScansAfter lets d pass, then checks the number of scans so far.
func (c *countingSource) wantScansAfter(t *testing.T, d time.Duration, want int32) {
	t.Helper()
	time.Sleep(d)
	synctest.Wait()
	if got := c.searches.Load(); got != want {
		t.Fatalf("after another %v: %d scans, want %d", d, got, want)
	}
}

// schedulerBubble runs test with a server that has one wanted item, a 24 h
// interval and no scheduler running yet. It runs in a synctest bubble:
// time.Sleep moves a fake clock, so days pass at once.
func schedulerBubble(t *testing.T, enabled bool, test func(t *testing.T, s *Server, src *countingSource)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		s := wantedTestServer(t)
		s.cfg.SchedulerEnabled = enabled
		if _, err := s.db.AddWishlistItem("Dune", "Frank Herbert", "ebook"); err != nil {
			t.Fatal(err)
		}
		test(t, s, &countingSource{})
	})
}

// schedulerLoopTest is schedulerBubble with the scheduler running.
func schedulerLoopTest(t *testing.T, enabled bool, test func(t *testing.T, s *Server, src *countingSource)) {
	t.Helper()
	schedulerBubble(t, enabled, func(t *testing.T, s *Server, src *countingSource) {
		bootScheduler(t, s, src)
		test(t, s, src)
	})
}

// bootScheduler starts a new scheduler on s's database, as a server does when
// it starts. The function it returns shuts it down.
func bootScheduler(t *testing.T, s *Server, src *countingSource) (shutdown func()) {
	t.Helper()
	mgr := search.NewManager(s.cfg, []search.Searcher{src}, search.NewHealthTracker(3, 300))
	s.scheduler = scheduler.NewScheduler(s.cfg, s.db, mgr, nil, webhook.NewSender())
	ctx, cancel := context.WithCancel(t.Context())
	go s.StartScheduler(ctx)
	synctest.Wait() // the loop has read its settings
	return func() {
		cancel()
		synctest.Wait()
	}
}

func mustOK(t *testing.T, handler http.HandlerFunc, req *http.Request) {
	t.Helper()
	rec := httptest.NewRecorder()
	handler(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("%s: %d %s", req.URL, rec.Code, rec.Body)
	}
}

func TestSchedulerLoop_SettingsApplyWithoutRestart(t *testing.T) {
	// Both ways to change the settings: the Settings screen and the API.
	saves := map[string]func(t *testing.T, s *Server, enabled bool, hours int){
		"settings": func(t *testing.T, s *Server, enabled bool, hours int) {
			mustOK(t, s.handleSaveSettings, adminReq("POST", "/api/settings",
				map[string]interface{}{"scheduler_enabled": enabled, "scheduler_interval_hours": hours}))
		},
		"scheduler config": func(t *testing.T, s *Server, enabled bool, hours int) {
			mustOK(t, s.handleSchedulerConfig, adminReq("PUT", "/api/scheduler/config",
				map[string]interface{}{"enabled": enabled, "interval_hours": hours}))
		},
	}
	for name, save := range saves {
		t.Run(name+"/switch", func(t *testing.T) {
			schedulerLoopTest(t, false, func(t *testing.T, s *Server, src *countingSource) {
				src.wantScansAfter(t, 72*time.Hour, 0)

				save(t, s, true, 24)
				src.wantScansAfter(t, 23*time.Hour, 0)
				src.wantScansAfter(t, 2*time.Hour, 1)
				src.wantScansAfter(t, 24*time.Hour, 2)

				save(t, s, false, 24)
				src.wantScansAfter(t, 72*time.Hour, 2)
			})
		})
		t.Run(name+"/interval", func(t *testing.T) {
			schedulerLoopTest(t, true, func(t *testing.T, s *Server, src *countingSource) {
				src.wantScansAfter(t, 5*time.Hour, 0)

				save(t, s, true, 6)
				src.wantScansAfter(t, 30*time.Minute, 0)
				src.wantScansAfter(t, time.Hour, 1)
				src.wantScansAfter(t, 6*time.Hour, 2)

				save(t, s, true, 48)
				src.wantScansAfter(t, 47*time.Hour, 2)
				src.wantScansAfter(t, time.Hour, 3)
			})
		})
	}
}

// The Settings screen sends every scheduler setting on each save, so a save
// that changes nothing here must not start the wait again.
func TestSchedulerLoop_OtherSavesKeepTheSchedule(t *testing.T) {
	schedulerLoopTest(t, true, func(t *testing.T, s *Server, src *countingSource) {
		for range 5 {
			src.wantScansAfter(t, 4*time.Hour, 0)
			mustOK(t, s.handleSaveSettings, adminReq("POST", "/api/settings",
				map[string]interface{}{"scheduler_enabled": true, "scheduler_interval_hours": 24, "scheduler_min_score": 50}))
		}
		src.wantScansAfter(t, 5*time.Hour, 1)
	})
}

func TestSchedulerLoop_ManualRunWorksWhenOff(t *testing.T) {
	schedulerLoopTest(t, false, func(t *testing.T, s *Server, src *countingSource) {
		mustOK(t, s.handleSchedulerRun, adminReq("POST", "/api/scheduler/run?wait=1", nil))
		src.wantScansAfter(t, 0, 1)
		src.wantScansAfter(t, 72*time.Hour, 1)
	})
}

// The first start has no stored time, as after an update: it waits a full
// interval. Later starts resume that wait, although no uptime reaches 24 h.
func TestSchedulerLoop_RestartsKeepTheSchedule(t *testing.T) {
	schedulerBubble(t, true, func(t *testing.T, s *Server, src *countingSource) {
		for boot := 1; boot <= 10; boot++ {
			shutdown := bootScheduler(t, s, src)
			src.wantScansAfter(t, 23*time.Hour, int32(boot*23/24))
			shutdown()
		}
	})
}

func TestSchedulerLoop_OverdueScanWaitsAfterStartup(t *testing.T) {
	schedulerBubble(t, true, func(t *testing.T, s *Server, src *countingSource) {
		shutdown := bootScheduler(t, s, src)
		src.wantScansAfter(t, time.Hour, 0)
		shutdown()
		time.Sleep(72 * time.Hour)

		bootScheduler(t, s, src)
		src.wantScansAfter(t, 4*time.Minute, 0)
		src.wantScansAfter(t, 2*time.Minute, 1)
		src.wantScansAfter(t, 23*time.Hour, 1)
		src.wantScansAfter(t, time.Hour, 2)
	})
}

// A server that dies during a scan must not scan again at each start.
func TestSchedulerLoop_CrashDuringScanDoesNotRepeatIt(t *testing.T) {
	schedulerBubble(t, true, func(t *testing.T, s *Server, src *countingSource) {
		src.hang = make(chan struct{})
		defer close(src.hang)
		bootScheduler(t, s, src) // never gets past its first scan
		src.wantScansAfter(t, 25*time.Hour, 1)

		for range 5 {
			shutdown := bootScheduler(t, s, src)
			src.wantScansAfter(t, time.Hour, 1)
			shutdown()
		}
	})
}

func TestSchedulerLoop_TurningOnStartsAFullWait(t *testing.T) {
	set := func(t *testing.T, s *Server, enabled bool) {
		mustOK(t, s.handleSchedulerConfig, adminReq("PUT", "/api/scheduler/config", map[string]interface{}{"enabled": enabled}))
		synctest.Wait()
	}
	cases := map[string]func(t *testing.T, s *Server, src *countingSource, shutdown func()){
		"while running": func(t *testing.T, s *Server, src *countingSource, shutdown func()) {
			set(t, s, false)
			set(t, s, true)
		},
		"across restarts": func(t *testing.T, s *Server, src *countingSource, shutdown func()) {
			shutdown()
			s.cfg.SchedulerEnabled = false
			bootScheduler(t, s, src)()
			s.cfg.SchedulerEnabled = true
			bootScheduler(t, s, src)
		},
	}
	for name, offAndOn := range cases {
		t.Run(name, func(t *testing.T) {
			schedulerBubble(t, true, func(t *testing.T, s *Server, src *countingSource) {
				shutdown := bootScheduler(t, s, src)
				src.wantScansAfter(t, 20*time.Hour, 0)
				offAndOn(t, s, src, shutdown)
				src.wantScansAfter(t, 23*time.Hour, 0)
				src.wantScansAfter(t, time.Hour, 1)
			})
		})
	}
}
