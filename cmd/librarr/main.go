// Command librarr runs the librarr server: book search, downloads, and
// library management with a web UI, Torznab endpoint, and OPDS feed.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/JeremiahM37/librarr/internal/api"
	"github.com/JeremiahM37/librarr/internal/config"
	"github.com/JeremiahM37/librarr/internal/db"
	"github.com/JeremiahM37/librarr/internal/download"
	"github.com/JeremiahM37/librarr/internal/logging"
	"github.com/JeremiahM37/librarr/internal/netutil"
	"github.com/JeremiahM37/librarr/internal/organize"
	"github.com/JeremiahM37/librarr/internal/search"
	"github.com/JeremiahM37/librarr/internal/version"
)

func main() {
	// Structured logging.
	// LOG_LEVEL (debug|info|warn|error) and LOG_FORMAT (text|json).
	slog.SetDefault(logging.New(os.Stderr, os.Getenv("LOG_LEVEL"), os.Getenv("LOG_FORMAT")))

	slog.Info("starting Librarr", "version", version.Version)

	// Load configuration.
	cfg := config.Load()

	// Initialize database.
	database, err := db.New(cfg.DBPath)
	if err != nil {
		slog.Error("failed to initialize database", "error", err)
		os.Exit(1)
	}
	defer database.Close()
	warnIfOpen(cfg, database)

	// Initialize health tracker.
	health := search.NewHealthTracker(cfg.CircuitBreakerThreshold, cfg.CircuitBreakerTimeout)

	// HTTP client shared across sources.
	httpClient := &http.Client{
		Timeout: 30 * time.Second,
	}

	// Initialize search sources.
	var sources []search.Searcher

	// Anna's Archive (primary source).
	sources = append(sources, search.NewAnnasArchive(cfg, httpClient))

	// Prowlarr (ebooks, audiobooks, manga).
	if cfg.HasProwlarr() {
		sources = append(sources, search.NewProwlarr(cfg, httpClient, "main"))
		sources = append(sources, search.NewProwlarr(cfg, httpClient, "audiobook"))
		sources = append(sources, search.NewProwlarr(cfg, httpClient, "manga"))
	}

	// AudioBookBay (always enabled for audiobook search).
	sources = append(sources, search.NewAudioBookBay(cfg, httpClient))

	// Free ebook sources (always enabled).
	sources = append(sources, search.NewGutenberg(cfg, httpClient))
	sources = append(sources, search.NewOpenLibrary(cfg, httpClient))

	// Auto-registered sources (Standard Ebooks, Librivox, MangaDex, Nyaa, Anna's Manga, Web Novels).
	registeredSources := search.CreateRegisteredSources(cfg, httpClient)
	sources = append(sources, registeredSources...)

	searchMgr := search.NewManager(cfg, sources, health)

	// Graceful shutdown context (used by background workers).
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Log enabled sources.
	for _, s := range sources {
		status := "disabled"
		if s.Enabled() {
			status = "enabled"
		}
		slog.Info("source loaded", "name", s.Name(), "label", s.Label(), "status", status, "tab", s.SearchTab())
	}

	// Initialize download components.
	qb := download.NewQBittorrentClient(cfg)
	transmission := download.NewTransmissionClient(cfg)
	sab := download.NewSABnzbdClient(cfg)
	torrentClient := download.SelectTorrentClient(cfg, qb, transmission)
	if torrentClient != nil {
		slog.Info("active torrent client", "client", torrentClient.Name())
		logImportPolicy(cfg)
	} else {
		slog.Info("no torrent client configured")
	}
	directDL := download.NewDirectDownloader(cfg, &http.Client{
		Timeout: 5 * time.Minute,
		// Refuse restricted addresses at connect time too, so a hostname that
		// re-resolves to an internal IP after validation (DNS rebinding) is
		// still blocked.
		Transport: netutil.NewGuardedTransport(),
		// Re-run the SSRF guard on every redirect hop: a public URL can 30x to
		// an internal address, which the initial check would never see.
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return fmt.Errorf("stopped after 10 redirects")
			}
			return netutil.ValidateOutboundURL(req.URL.String())
		},
	})
	organizer := organize.NewOrganizer(cfg)
	if updated, err := database.BackfillLibraryMetadata(func(path string) (string, string) {
		meta := organize.ExtractEbookMetadata(path)
		return meta.Title, meta.Author
	}); err != nil {
		slog.Warn("ebook metadata backfill failed", "error", err)
	} else if updated > 0 {
		slog.Info("ebook metadata backfill complete", "updated", updated)
	}
	targets := organize.NewLibraryTargets(cfg)
	downloadMgr := download.NewManager(cfg, database, torrentClient, sab, directDL, organizer, targets, health)

	// Try to connect to qBittorrent on startup (Transmission has no persistent
	// login — it handshakes a session id lazily on first request).
	if cfg.ActiveTorrentClient() == "qbittorrent" {
		if err := qb.Login(); err != nil {
			slog.Warn("qBittorrent initial login failed (will retry on demand)", "error", err)
		}
	}

	// Start download completion watcher (torrents + SABnzbd).
	watcher := download.NewWatcher(cfg, database, torrentClient, sab, organizer, targets, health)
	go watcher.Start(ctx)

	// Start audiobook folder scanner (Feature 21).
	scanner := organize.NewAudiobookScanner(cfg, database, targets)
	go scanner.Start(ctx)

	// Create HTTP server (also initializes webhook sender, scheduler, series detector).
	server := api.NewServer(cfg, database, searchMgr, downloadMgr, qb, transmission, sab, organizer, targets)

	// Start scheduled search goroutine.
	go server.StartScheduler(ctx)

	httpServer := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.Port),
		Handler:           server.Handler(),
		ReadHeaderTimeout: 10 * time.Second, // Slowloris guard
		// Defaults for ordinary JSON calls. Large uploads, backups and book
		// downloads extend their own deadlines (extendTransferDeadlines).
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 60 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	go func() {
		slog.Info("listening", "port", cfg.Port, "url", fmt.Sprintf("http://0.0.0.0:%d", cfg.Port))
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("server error", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	slog.Info("shutting down...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		slog.Error("shutdown error", "error", err)
	}

	slog.Info("shutdown complete")
}

// logImportPolicy states, once at startup, what happens to a torrent's files
// after import — the thing that decides whether a kept torrent can actually
// seed. Getting this wrong is invisible until a force-recheck drops the
// torrent to 0%, so it is worth a line in the log.
func logImportPolicy(cfg *config.Config) {
	mode := cfg.EffectiveImportMode()
	automatic := config.NormalizeImportMode(cfg.ImportMode) == config.ImportModeAuto
	slog.Info("import policy", "mode", mode, "automatic", automatic,
		"remove_torrent_after_import", cfg.RemoveTorrentAfterImport,
		"payload_kept", cfg.KeepsPayload())

	if !cfg.RemoveTorrentAfterImport && !cfg.KeepsPayload() {
		slog.Warn("kept torrents will not be able to seed: IMPORT_MODE=move takes their files into the library, so a force-recheck drops them to 0%",
			"fix", "unset IMPORT_MODE (or set it to hardlink) to keep the payload in place")
	}
	if !cfg.FileOrgEnabled && mode != config.ImportModeMove {
		slog.Warn("IMPORT_MODE has no effect while FILE_ORG_ENABLED=false: librarr indexes files where they already are",
			"mode", mode)
	}
}

// warnIfOpen tells the operator, loudly, when the instance has no
// authentication so they don't discover it from someone else.
func warnIfOpen(cfg *config.Config, database *db.DB) {
	if cfg.HasAuth() || cfg.HasAPIKey() {
		return
	}
	if n, err := database.CountUsers(); err == nil && n > 0 {
		return
	}
	slog.Warn("no authentication configured: the first account created becomes admin",
		"open_access", cfg.OpenAccess,
		"hint", "create the admin account now, or set AUTH_USERNAME/AUTH_PASSWORD or API_KEY; do not expose this instance to the internet until you do")
}
