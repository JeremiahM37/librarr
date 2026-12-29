package download

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/JeremiahM37/librarr/internal/config"
	"github.com/JeremiahM37/librarr/internal/db"
	"github.com/JeremiahM37/librarr/internal/organize"
	"github.com/JeremiahM37/librarr/internal/webhook"
)

// webhookReceiver returns a sender and the payloads delivered through it.
func webhookReceiver(t *testing.T) (*webhook.Sender, <-chan webhook.Payload) {
	t.Helper()
	received := make(chan webhook.Payload, 10)
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		var p webhook.Payload
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			t.Errorf("decode webhook: %v", err)
		}
		received <- p
	}))
	t.Cleanup(server.Close)
	sender := webhook.NewSender()
	sender.SetConfigs([]webhook.Config{{URL: server.URL, Type: "generic", Enabled: true, Events: "*"}})
	return sender, received
}

func expectOutcome(t *testing.T, received <-chan webhook.Payload, event webhook.EventType, id, mediaType string) {
	t.Helper()
	select {
	case p := <-received:
		if p.Event != event || p.Extra["id"] != id || p.Extra["media_type"] != mediaType {
			t.Fatalf("webhook = %s %v, want %s for %s %s", p.Event, p.Extra, event, mediaType, id)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("no %s webhook for %s", event, id)
	}
}

func expectNoOutcome(t *testing.T, received <-chan webhook.Payload) {
	t.Helper()
	select {
	case p := <-received:
		t.Fatalf("unexpected webhook: %s %v", p.Event, p.Extra)
	case <-time.After(150 * time.Millisecond):
	}
}

func newOutcomeWatcher(cfg *config.Config, database *db.DB, sender *webhook.Sender) *Watcher {
	w := NewWatcher(cfg, database, &fakeTorrentClient{}, nil, organize.NewOrganizer(cfg), nil, nil)
	w.SetWebhookSender(sender)
	return w
}

func TestImportedTorrentIsReportedOnceAcrossRestarts(t *testing.T) {
	incoming := t.TempDir()
	cfg := &config.Config{IncomingDir: incoming, FileOrgEnabled: false}
	_, database := newNZBTestWatcher(t, cfg)
	sender, received := webhookReceiver(t)
	if err := os.WriteFile(filepath.Join(incoming, "Dune.epub"), []byte("epub"), 0o644); err != nil {
		t.Fatal(err)
	}
	torrent := TorrentInfo{Name: "Dune.epub", Hash: "abc", Progress: 1, State: "stalledUP"}

	newOutcomeWatcher(cfg, database, sender).importTorrent(torrent, "ebook")
	expectOutcome(t, received, webhook.EventDownloadComplete, "abc", "ebook")

	// A torrent kept for seeding is seen again by the next process.
	newOutcomeWatcher(cfg, database, sender).importTorrent(torrent, "ebook")
	expectNoOutcome(t, received)
}

func TestRemovedTorrentReportsWebhookWhenRedownloaded(t *testing.T) {
	t.Run("imported then redownloaded and imported", func(t *testing.T) {
		incoming := t.TempDir()
		cfg := &config.Config{IncomingDir: incoming, QBCategory: "librarr", FileOrgEnabled: false}
		_, database := newNZBTestWatcher(t, cfg)
		sender, received := webhookReceiver(t)
		if err := os.WriteFile(filepath.Join(incoming, "Dune.epub"), []byte("epub"), 0o644); err != nil {
			t.Fatal(err)
		}
		torrent := TorrentInfo{Name: "Dune.epub", Hash: "abc", Category: "librarr", Progress: 1, State: "stalledUP"}
		client := &fakeTorrentClient{torrents: []TorrentInfo{torrent}}
		w := NewWatcher(cfg, database, client, nil, organize.NewOrganizer(cfg), nil, nil)
		w.SetWebhookSender(sender)

		w.checkCompleted()
		expectOutcome(t, received, webhook.EventDownloadComplete, "abc", "ebook")

		// Still in the client: no second webhook.
		w.checkCompleted()
		expectNoOutcome(t, received)

		// Removed from the client, then downloaded again: reports again.
		client.torrents = nil
		w.checkCompleted()
		client.torrents = []TorrentInfo{torrent}
		w.checkCompleted()
		expectOutcome(t, received, webhook.EventDownloadComplete, "abc", "ebook")
	})

	t.Run("imported then redownloaded and fails", func(t *testing.T) {
		incoming := t.TempDir()
		cfg := &config.Config{IncomingDir: incoming, QBCategory: "librarr", FileOrgEnabled: false}
		_, database := newNZBTestWatcher(t, cfg)
		sender, received := webhookReceiver(t)
		if err := os.WriteFile(filepath.Join(incoming, "Dune.epub"), []byte("epub"), 0o644); err != nil {
			t.Fatal(err)
		}
		torrent := TorrentInfo{Name: "Dune.epub", Hash: "abc", Category: "librarr", Progress: 1, State: "stalledUP"}
		client := &fakeTorrentClient{torrents: []TorrentInfo{torrent}}
		w := NewWatcher(cfg, database, client, nil, organize.NewOrganizer(cfg), nil, nil)
		w.SetWebhookSender(sender)

		w.checkCompleted()
		expectOutcome(t, received, webhook.EventDownloadComplete, "abc", "ebook")

		// Removed from the client, then downloaded again and fails.
		client.torrents = nil
		w.checkCompleted()
		client.torrents = []TorrentInfo{{Name: "Dune.epub", Hash: "abc", Category: "librarr", State: "error"}}
		w.checkCompleted()
		expectOutcome(t, received, webhook.EventDownloadFailed, "abc", "ebook")

		// Stays failed in the client: no duplicate failure webhook.
		w.checkCompleted()
		expectNoOutcome(t, received)
	})

	t.Run("failed then redownloaded and fails again", func(t *testing.T) {
		cfg := &config.Config{IncomingDir: t.TempDir(), QBCategory: "librarr"}
		_, database := newNZBTestWatcher(t, cfg)
		sender, received := webhookReceiver(t)
		failed := TorrentInfo{Name: "Dune.epub", Hash: "abc", Category: "librarr", State: "missingFiles"}
		client := &fakeTorrentClient{torrents: []TorrentInfo{failed}}
		w := NewWatcher(cfg, database, client, nil, organize.NewOrganizer(cfg), nil, nil)
		w.SetWebhookSender(sender)

		w.checkCompleted()
		expectOutcome(t, received, webhook.EventDownloadFailed, "abc", "ebook")

		// Removed from the client, then downloaded again and fails again.
		client.torrents = nil
		w.checkCompleted()
		client.torrents = []TorrentInfo{failed}
		w.checkCompleted()
		expectOutcome(t, received, webhook.EventDownloadFailed, "abc", "ebook")
	})
}

func TestTorrentReportsAcrossRestartsAndRetries(t *testing.T) {
	cfg := &config.Config{IncomingDir: t.TempDir(), QBCategory: "librarr"}
	_, database := newNZBTestWatcher(t, cfg)
	sender, received := webhookReceiver(t)
	client := &fakeTorrentClient{}
	poll := func(w *Watcher, state string) {
		client.torrents = nil
		if state != "" {
			client.torrents = []TorrentInfo{{Name: "Dune", Hash: "abc", Category: "librarr", State: state}}
		}
		w.checkCompleted()
	}
	start := func() *Watcher {
		w := NewWatcher(cfg, database, client, nil, organize.NewOrganizer(cfg), nil, nil)
		w.SetWebhookSender(sender)
		return w
	}

	w := start()
	poll(w, "error")
	expectOutcome(t, received, webhook.EventDownloadFailed, "abc", "ebook")
	poll(w, "")

	// Downloaded again after a restart: the removal is remembered.
	w = start()
	poll(w, "error")
	expectOutcome(t, received, webhook.EventDownloadFailed, "abc", "ebook")

	// Retrying in the client without removing it does not repeat the failure.
	poll(w, "downloading")
	poll(w, "error")
	poll(start(), "error")
	expectNoOutcome(t, received)

	// Removed while Librarr was not running.
	poll(start(), "")
	poll(start(), "missingFiles")
	expectOutcome(t, received, webhook.EventDownloadFailed, "abc", "ebook")
}

func TestTorrentFailureWebhook(t *testing.T) {
	tests := []struct {
		name     string
		state    string
		imported bool
		want     bool
	}{
		{"client error", "error", false, true},
		{"missing files", "missingFiles", false, true},
		{"still downloading", "downloading", false, false},
		{"payload moved by an earlier import", "missingFiles", true, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &config.Config{IncomingDir: t.TempDir()}
			_, database := newNZBTestWatcher(t, cfg)
			sender, received := webhookReceiver(t)
			if tt.imported {
				if _, err := database.MarkTorrentReported("abc", "torrent_import"); err != nil {
					t.Fatal(err)
				}
			}
			torrent := TorrentInfo{Name: "Dune", Hash: "abc", State: tt.state}

			w := newOutcomeWatcher(cfg, database, sender)
			w.reportTorrentFailure(torrent, "audiobook")
			if tt.want {
				expectOutcome(t, received, webhook.EventDownloadFailed, "abc", "audiobook")
			}
			w.reportTorrentFailure(torrent, "audiobook")
			newOutcomeWatcher(cfg, database, sender).reportTorrentFailure(torrent, "audiobook")
			expectNoOutcome(t, received)
		})
	}
}

func TestNZBOutcomeWebhooks(t *testing.T) {
	incoming := t.TempDir()
	sab := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"history":{"slots":[{"nzo_id":"nzo_bad","name":"Broken","status":"Failed","fail_message":"Aborted, cannot be completed"}]}}`))
	}))
	defer sab.Close()
	cfg := &config.Config{IncomingDir: incoming, SABnzbdURL: sab.URL, SABnzbdAPIKey: "key"}
	w, database := newNZBTestWatcher(t, cfg)
	sender, received := webhookReceiver(t)
	w.SetWebhookSender(sender)
	w.sab = NewSABnzbdClient(cfg)
	for _, id := range []string{"nzo_bad", "nzo_good"} {
		if err := database.RecordNZBJob(id, id, "ebook"); err != nil {
			t.Fatal(err)
		}
	}

	w.checkCompletedNZB()
	expectOutcome(t, received, webhook.EventDownloadFailed, "nzo_bad", "ebook")
	w.checkCompletedNZB()
	expectNoOutcome(t, received)

	if err := os.WriteFile(filepath.Join(incoming, "Good.epub"), []byte("epub"), 0o644); err != nil {
		t.Fatal(err)
	}
	w.importNZB(SABnzbdHistorySlot{NzoID: "nzo_good", Name: "Good.epub", Status: "Completed"}, "ebook")
	expectOutcome(t, received, webhook.EventDownloadComplete, "nzo_good", "ebook")
}

func TestFailedDirectDownloadWebhook(t *testing.T) {
	files := httptest.NewServer(http.NotFoundHandler())
	defer files.Close()
	cfg := &config.Config{IncomingDir: t.TempDir()}
	_, database := newNZBTestWatcher(t, cfg)
	sender, received := webhookReceiver(t)
	direct := NewDirectDownloader(cfg, files.Client())
	direct.validate = nil
	m := NewManager(cfg, database, nil, nil, direct, organize.NewOrganizer(cfg), nil, nil)
	m.SetWebhookSender(sender)

	job, err := m.StartDirectDownload(files.URL+"/dune.epub", "Dune", "gutenberg", "", "")
	if err != nil {
		t.Fatal(err)
	}
	expectOutcome(t, received, webhook.EventDownloadFailed, job.ID, "ebook")
}
