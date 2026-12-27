// Package download manages download jobs and the supported download
// clients (qBittorrent, Transmission, rTorrent, Deluge, SABnzbd, and direct HTTP).
package download

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/JeremiahM37/librarr/internal/config"
	"github.com/JeremiahM37/librarr/internal/db"
	"github.com/JeremiahM37/librarr/internal/models"
	"github.com/JeremiahM37/librarr/internal/netutil"
	"github.com/JeremiahM37/librarr/internal/organize"
	"github.com/JeremiahM37/librarr/internal/search"
	"github.com/JeremiahM37/librarr/internal/webhook"
)

// Manager coordinates downloads, background jobs, and the post-download pipeline.
type Manager struct {
	cfg           *config.Config
	db            *db.DB
	torrent       TorrentClient
	sab           *SABnzbdClient
	direct        *DirectDownloader
	organizer     *organize.Organizer
	targets       *organize.LibraryTargets
	health        *search.HealthTracker
	webhookSender *webhook.Sender

	mu   sync.Mutex
	jobs map[string]*models.DownloadJob
}

// SetWebhookSender sets the webhook sender for download notifications.
func (m *Manager) SetWebhookSender(ws *webhook.Sender) {
	m.webhookSender = ws
}

// notifyDownload sends the final outcome of a download to the configured
// webhooks. id is the value the download API reports for it: a job ID, a
// torrent hash or an nzo_id, so a receiver can match the outcome to a request.
func notifyDownload(ws *webhook.Sender, event webhook.EventType, id, name, mediaType, message string) {
	if ws == nil {
		return
	}
	title, status := "Download Complete", "completed"
	if event == webhook.EventDownloadFailed {
		title, status = "Download Failed", "failed"
	}
	ws.Send(webhook.Payload{
		Event:   event,
		Title:   title,
		Message: netutil.SanitizeSensitiveText(message),
		Status:  status,
		Extra: map[string]interface{}{
			"id":         id,
			"name":       name,
			"media_type": mediaType,
		},
	})
}

// NewManager creates a download manager.
func NewManager(cfg *config.Config, database *db.DB, torrent TorrentClient, sab *SABnzbdClient, direct *DirectDownloader, organizer *organize.Organizer, targets *organize.LibraryTargets, health *search.HealthTracker) *Manager {
	m := &Manager{
		cfg:       cfg,
		db:        database,
		torrent:   torrent,
		sab:       sab,
		direct:    direct,
		organizer: organizer,
		targets:   targets,
		health:    health,
		jobs:      make(map[string]*models.DownloadJob),
	}

	// Load existing jobs from database.
	existingJobs, err := database.GetJobs()
	if err == nil {
		for _, j := range existingJobs {
			j := j
			m.jobs[j.ID] = &j
			if isActiveJobStatus(j.Status) {
				m.updateJob(&j, "dead_letter", "Interrupted by restart", "Download worker stopped before the job finished. Retry the download if needed.")
			}
		}
		if len(existingJobs) > 0 {
			slog.Info("loaded existing download jobs", "count", len(existingJobs))
		}
	}

	return m
}

func isActiveJobStatus(status string) bool {
	switch status {
	case "queued", "searching", "downloading", "importing", "retry_wait":
		return true
	default:
		return false
	}
}

// StartAnnasDownload starts a background download from Anna's Archive.
func (m *Manager) StartAnnasDownload(md5, title string) (*models.DownloadJob, error) {
	return m.StartAnnasDownloadFor(md5, title, 0)
}

// StartAnnasDownloadFor is StartAnnasDownload for a grab that satisfies a
// wanted-list row: the finished import links the row to the new file.
func (m *Manager) StartAnnasDownloadFor(md5, title string, wantedID int64) (*models.DownloadJob, error) {
	job := m.createJob(title, "annas", fmt.Sprintf("https://%s/md5/%s", m.cfg.AnnasArchiveDomain, md5))
	job.MD5 = md5
	job.MediaType = "ebook"
	job.WantedID = wantedID

	if err := m.db.SaveJob(job); err != nil {
		return nil, err
	}

	go m.runAnnasDownload(job)
	return job, nil
}

// StartTorrentDownload adds a torrent to the active torrent client.
func (m *Manager) StartTorrentDownload(torrentURL, title, savePath, category, expectedInfoHash string) error {
	if m.torrent == nil {
		return fmt.Errorf("no torrent download client configured")
	}
	if err := m.validateClientFetchURL(torrentURL); err != nil {
		return err
	}
	return m.torrent.AddTorrent(torrentURL, title, savePath, category, expectedInfoHash)
}

// validateClientFetchURL guards URLs handed to the torrent/NZB client. The
// client performs the HTTP GET itself, from its own network position, so an
// unvalidated URL is an SSRF sink Librarr cannot see the result of. Validated
// at this single entry point shared by every caller (download handlers, request
// fulfillment) so none can bypass it — same pattern as StartDirectDownload.
func (m *Manager) validateClientFetchURL(rawURL string) error {
	if isMagnetURL(rawURL) {
		// Magnets carry no fetch target; the client resolves them over DHT.
		return nil
	}
	if !isHTTPURL(rawURL) {
		return fmt.Errorf("unsupported download URL scheme")
	}
	// The configured Prowlarr origin is operator-supplied, not attacker-supplied,
	// and is normally a LAN address the outbound guard would reject.
	if m.cfg != nil && m.cfg.ProwlarrURL != "" {
		if _, err := netutil.ValidateSameOriginHTTPURL(rawURL, m.cfg.ProwlarrURL); err == nil {
			return nil
		}
	}
	return netutil.ValidateOutboundURL(rawURL)
}

// StartNZBDownload sends an NZB URL to SABnzbd and records the media type so
// the completion watcher can import it into the right library.
func (m *Manager) StartNZBDownload(nzbURL, title, mediaType string) (string, error) {
	if m.sab == nil {
		return "", fmt.Errorf("SABnzbd not configured")
	}
	if err := m.validateClientFetchURL(nzbURL); err != nil {
		return "", err
	}
	nzoID, err := m.sab.AddNZB(nzbURL, title)
	if err != nil {
		return "", err
	}
	if nzoID != "" {
		if err := m.db.RecordNZBJob(nzoID, title, mediaType); err != nil {
			slog.Warn("failed to record NZB job for import tracking", "nzo_id", nzoID, "error", err)
		}
	}
	return nzoID, nil
}

// StartDirectDownload starts a background download from a direct URL.
func (m *Manager) StartDirectDownload(fileURL, title, source, sourceID, author string) (*models.DownloadJob, error) {
	return m.StartDirectDownloadFor(fileURL, title, source, sourceID, author, 0)
}

// StartDirectDownloadFor is StartDirectDownload for a grab that satisfies a
// wanted-list row (wantedID 0 means none).
func (m *Manager) StartDirectDownloadFor(fileURL, title, source, sourceID, author string, wantedID int64) (*models.DownloadJob, error) {
	// Validate at the single entry point shared by every caller (API download
	// handler, request fulfillment, CSV import) so none can bypass the SSRF
	// guard. Redirect hops and HTML-scraped follow-up URLs are re-validated
	// downstream in the direct downloader.
	if err := m.direct.checkURL(fileURL); err != nil {
		return nil, err
	}

	job := m.createJob(title, source, fileURL)
	job.MediaType = "ebook"
	job.SourceID = sourceID
	job.WantedID = wantedID

	if err := m.db.SaveJob(job); err != nil {
		return nil, err
	}

	go m.runDirectDownload(job, fileURL, sourceID, author)
	return job, nil
}

func (m *Manager) createJob(title, source, url string) *models.DownloadJob {
	id := fmt.Sprintf("%08x", time.Now().UnixNano()%0xFFFFFFFF)

	job := &models.DownloadJob{
		ID:         id,
		Title:      title,
		Source:     source,
		Status:     "queued",
		URL:        url,
		MediaType:  "ebook",
		MaxRetries: m.cfg.MaxRetries,
		CreatedAt:  time.Now(),
		UpdatedAt:  time.Now(),
	}

	m.mu.Lock()
	m.jobs[id] = job
	m.mu.Unlock()

	return job
}

// validTransitions defines which status transitions are allowed.
var validTransitions = map[string]map[string]bool{
	"queued":      {"searching": true, "downloading": true, "error": true, "dead_letter": true},
	"searching":   {"downloading": true, "error": true, "dead_letter": true, "queued": true},
	"downloading": {"importing": true, "error": true, "dead_letter": true, "retry_wait": true, "completed": true},
	"importing":   {"completed": true, "error": true, "dead_letter": true},
	"retry_wait":  {"downloading": true, "searching": true, "queued": true, "error": true, "dead_letter": true},
	"error":       {"queued": true, "dead_letter": true}, // manual retry or dead letter
	"dead_letter": {"queued": true},                      // manual retry only
	"completed":   {},                                    // terminal state
}

func (m *Manager) updateJob(job *models.DownloadJob, status, detail, errMsg string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Validate transition.
	if allowed, ok := validTransitions[job.Status]; ok {
		if !allowed[status] && status != job.Status {
			slog.Warn("invalid status transition rejected",
				"job_id", job.ID,
				"from", job.Status,
				"to", status,
			)
			return
		}
	}

	// Record status history (keep last 25).
	transition := models.StatusTransition{
		From:      job.Status,
		To:        status,
		Detail:    detail,
		Timestamp: time.Now().Format(time.RFC3339),
	}
	job.StatusHistory = append(job.StatusHistory, transition)
	if len(job.StatusHistory) > 25 {
		job.StatusHistory = job.StatusHistory[len(job.StatusHistory)-25:]
	}

	job.Status = status
	job.Detail = detail
	job.Error = errMsg
	job.UpdatedAt = time.Now()
	if err := m.db.UpdateJobStatus(job.ID, status, detail, errMsg); err != nil {
		slog.Error("job status not persisted", "job_id", job.ID, "status", status, "error", err)
	}

	// A grab that failed for good no longer counts as "in flight" for the
	// wanted row it served, so the next scheduler pass can try again.
	if job.WantedID != 0 && (status == "error" || status == "dead_letter") {
		_ = m.db.SetWishlistActiveJob(job.WantedID, "")
	}
}

// setJobProgress updates a job's progress detail under the manager lock. The
// download progress callbacks run on the worker goroutine while other readers
// (status pollers, API handlers) may inspect the same job, so these writes must
// be synchronized like the rest of the job mutations.
func (m *Manager) setJobProgress(job *models.DownloadJob, detail string) {
	m.mu.Lock()
	job.Detail = detail
	job.UpdatedAt = time.Now()
	m.mu.Unlock()
}

// RetryDeadLetterJob manually retries a dead letter job.
func (m *Manager) RetryDeadLetterJob(jobID string) error {
	m.mu.Lock()
	job, ok := m.jobs[jobID]
	m.mu.Unlock()

	if !ok {
		// Try from DB.
		dbJob, err := m.db.GetJob(jobID)
		if err != nil {
			return fmt.Errorf("job not found: %s", jobID)
		}
		job = dbJob
		m.mu.Lock()
		m.jobs[jobID] = job
		m.mu.Unlock()
	}

	if job.Status != "dead_letter" && job.Status != "error" {
		return fmt.Errorf("job %s is in status %s, not dead_letter or error", jobID, job.Status)
	}

	job.RetryCount = 0
	m.updateJob(job, "queued", "Manual retry", "")

	// Restart download based on source.
	if job.MD5 != "" {
		go m.runAnnasDownload(job)
	} else if job.URL != "" {
		go m.runDirectDownload(job, job.URL, job.SourceID, "")
	}

	return nil
}

func (m *Manager) runAnnasDownload(job *models.DownloadJob) {
	m.updateJob(job, "downloading", "Downloading from Anna's Archive...", "")

	filePath, fileSize, downloadedMD5, err := m.direct.DownloadFromAnnas(job.MD5, job.Title, func(detail string) {
		m.setJobProgress(job, detail)
	})
	if err != nil {
		slog.Error("anna's archive download failed", "title", job.Title, "error", err)
		m.health.RecordFailure("annas", err.Error(), "download")
		if isAnnasNoMatchError(err) {
			m.updateJob(job, "dead_letter", "No LibGen match found", err.Error())
			notifyDownload(m.webhookSender, webhook.EventDownloadFailed, job.ID, job.Title, job.MediaType, fmt.Sprintf("'%s' could not be downloaded automatically: %s", job.Title, err.Error()))
			return
		}
		if job.RetryCount < job.MaxRetries {
			job.RetryCount++
			m.updateJob(job, "retry_wait", fmt.Sprintf("Retry %d/%d scheduled", job.RetryCount, job.MaxRetries), err.Error())
			go func() {
				time.Sleep(time.Duration(m.cfg.RetryBackoffSeconds) * time.Second)
				m.runAnnasDownload(job)
			}()
		} else {
			m.updateJob(job, "dead_letter", "Max retries exceeded", err.Error())
			notifyDownload(m.webhookSender, webhook.EventDownloadFailed, job.ID, job.Title, job.MediaType, fmt.Sprintf("'%s' failed after %d retries: %s", job.Title, job.MaxRetries, err.Error()))
		}
		return
	}

	m.health.RecordSuccess("annas", "download")

	// Run post-download pipeline.
	m.updateJob(job, "importing", "Organizing file...", "")

	// Try to extract author from EPUB metadata.
	author := ""
	if strings.HasSuffix(strings.ToLower(filePath), ".epub") {
		if meta, err := organize.ExtractEPUBMeta(filePath); err == nil && meta.Author != "" {
			author = meta.Author
		}
	}

	// A direct HTTP download is librarr's own file, not a seedable payload, so
	// it always moves regardless of IMPORT_MODE — hardlinking or copying would
	// leave a duplicate behind in the incoming directory forever.
	destPath, err := m.organizer.Moving().OrganizeEbook(filePath, job.Title, author)
	if err != nil {
		slog.Warn("organize failed, keeping in place", "error", err)
		destPath = filePath
	}

	// Record in library.
	outcome, err := m.db.AddItemWithOutcome(&models.LibraryItem{
		Title:        job.Title,
		Author:       author,
		FilePath:     destPath,
		OriginalPath: filePath,
		FileSize:     fileSize,
		FileFormat:   importedFormat(destPath),
		MediaType:    "ebook",
		Source:       "annas",
		SourceID:     downloadedMD5,
	})
	if err != nil {
		slog.Error("library record failed after import", "job_id", job.ID, "title", job.Title, "path", destPath, "error", err)
	}
	m.wantedImported(job, outcome)

	// Trigger library imports.
	if m.targets != nil {
		m.targets.ImportEbook(destPath, job.Title, author)
	}

	_ = m.db.LogEvent("download_complete", job.Title, fmt.Sprintf("Downloaded from Anna's Archive (%s)", search.HumanSize(fileSize)), nil, job.ID)

	m.updateJob(job, "completed", fmt.Sprintf("Done (%s)", search.HumanSize(fileSize)), "")
	slog.Info("download completed", "title", job.Title, "source", "annas", "size", fileSize)

	// Send webhook notification.
	notifyDownload(m.webhookSender, webhook.EventDownloadComplete, job.ID, job.Title, job.MediaType, fmt.Sprintf("'%s' downloaded from Anna's Archive (%s)", job.Title, search.HumanSize(fileSize)))
}

func isAnnasNoMatchError(err error) bool {
	if err == nil {
		return false
	}
	// Primary: sentinel match (works regardless of how the user-facing
	// message gets reworded or localized later).
	if errors.Is(err, errLibgenNoMatch) {
		return true
	}
	// Fallback: string match. Covers any path that builds a no-match message
	// without going through noMatchError or fetchLibgenDownloadURL — e.g.
	// an error string round-tripped through the job DB from an older build
	// that didn't wrap.
	msg := err.Error()
	return strings.Contains(msg, "matching LibGen MD5") ||
		strings.Contains(msg, "libgen no matching MD5") ||
		strings.Contains(msg, "File not found in DB")
}

func (m *Manager) runDirectDownload(job *models.DownloadJob, fileURL, sourceID, authorHint string) {
	m.updateJob(job, "downloading", "Downloading...", "")

	download := m.direct.DownloadFromURL
	if job.Source == "zlibrary" {
		download = func(url, title string, progressFn func(string)) (string, int64, error) {
			return m.direct.DownloadFromZLibrary(url, title, authorHint, sourceID, progressFn)
		}
	}

	filePath, fileSize, err := download(fileURL, job.Title, func(detail string) {
		m.setJobProgress(job, detail)
	})
	if err != nil {
		slog.Error("direct download failed", "title", job.Title, "error", err)
		m.updateJob(job, "error", "", err.Error())
		notifyDownload(m.webhookSender, webhook.EventDownloadFailed, job.ID, job.Title, job.MediaType, fmt.Sprintf("'%s' failed: %s", job.Title, err.Error()))
		return
	}

	m.updateJob(job, "importing", "Organizing file...", "")

	// Try to extract author from EPUB metadata.
	author := ""
	if strings.HasSuffix(strings.ToLower(filePath), ".epub") {
		if meta, err := organize.ExtractEPUBMeta(filePath); err == nil && meta.Author != "" {
			author = meta.Author
		}
	}

	// A direct HTTP download is librarr's own file, not a seedable payload, so
	// it always moves regardless of IMPORT_MODE — hardlinking or copying would
	// leave a duplicate behind in the incoming directory forever.
	destPath, err := m.organizer.Moving().OrganizeEbook(filePath, job.Title, author)
	if err != nil {
		slog.Warn("organize failed, keeping in place", "error", err)
		destPath = filePath
	}

	outcome, err := m.db.AddItemWithOutcome(&models.LibraryItem{
		Title:        job.Title,
		Author:       author,
		FilePath:     destPath,
		OriginalPath: filePath,
		FileSize:     fileSize,
		FileFormat:   importedFormat(destPath),
		MediaType:    "ebook",
		Source:       job.Source,
		SourceID:     job.SourceID,
	})
	if err != nil {
		slog.Error("library record failed after import", "job_id", job.ID, "title", job.Title, "path", destPath, "error", err)
	}
	m.wantedImported(job, outcome)

	// Trigger library imports.
	if m.targets != nil {
		m.targets.ImportEbook(destPath, job.Title, author)
	}

	_ = m.db.LogEvent("download_complete", job.Title, fmt.Sprintf("Downloaded (%s)", search.HumanSize(fileSize)), nil, job.ID)

	m.updateJob(job, "completed", fmt.Sprintf("Done (%s)", search.HumanSize(fileSize)), "")
	slog.Info("download completed", "title", job.Title, "source", job.Source, "size", fileSize)

	// Send webhook notification.
	notifyDownload(m.webhookSender, webhook.EventDownloadComplete, job.ID, job.Title, job.MediaType, fmt.Sprintf("'%s' downloaded (%s)", job.Title, search.HumanSize(fileSize)))
}

// GetDownloads returns combined download status from qBittorrent and background jobs.
func (m *Manager) GetDownloads() []models.DownloadStatus {
	var downloads []models.DownloadStatus

	// Active torrent client (qBittorrent, Transmission or rTorrent).
	if m.torrent != nil {
		for _, cat := range []struct {
			name  string
			label string
		}{
			{m.cfg.QBCategory, "torrent"},
			{m.cfg.QBAudiobookCategory, "audiobook"},
			{m.cfg.QBMangaCategory, "manga"},
		} {
			torrents, err := m.torrent.GetTorrents(cat.name)
			if err != nil {
				continue
			}
			for _, t := range torrents {
				downloads = append(downloads, models.DownloadStatus{
					Source:   cat.label,
					Title:    t.Name,
					Status:   MapTorrentStatus(t.State),
					Progress: float64(int(t.Progress*1000)) / 10, // round to 1 decimal
					Size:     search.HumanSize(t.TotalSize),
					Speed:    search.HumanSize(t.DlSpeed) + "/s",
					Hash:     t.Hash,
				})
			}
		}
	}

	// SABnzbd queue.
	if m.cfg.HasSABnzbd() && m.sab != nil {
		slots, err := m.sab.GetQueue()
		if err == nil {
			for _, slot := range slots {
				downloads = append(downloads, models.DownloadStatus{
					Source: "nzb",
					Title:  slot.Filename,
					Status: mapSABStatus(slot.Status),
					Size:   slot.Size,
					Detail: fmt.Sprintf("%s%% - %s left", slot.Percentage, slot.Timeleft),
					Hash:   slot.NzoID,
				})
			}
		}
	}

	// Background jobs.
	m.mu.Lock()
	for _, job := range m.jobs {
		downloads = append(downloads, models.DownloadStatus{
			Source:     job.Source,
			Title:      job.Title,
			Status:     job.Status,
			JobID:      job.ID,
			Error:      job.Error,
			Detail:     job.Detail,
			RetryCount: job.RetryCount,
			MaxRetries: job.MaxRetries,
		})
	}
	m.mu.Unlock()

	return downloads
}

func mapSABStatus(status string) string {
	switch strings.ToLower(status) {
	case "downloading":
		return "downloading"
	case "paused":
		return "paused"
	case "queued":
		return "queued"
	case "completed":
		return "completed"
	default:
		return status
	}
}

// ErrTorrentNotFound is returned for a torrent that is not one of Librarr's.
var ErrTorrentNotFound = errors.New("torrent not found")

// DeleteTorrent removes one of the torrents GetDownloads lists, with its files.
// Anything else is refused: the client may be shared with other apps, and
// qBittorrent reads "all" or a "|"-separated list in place of a hash.
func (m *Manager) DeleteTorrent(hash string) error {
	if m.torrent == nil {
		return fmt.Errorf("no torrent download client configured")
	}
	var listErr error
	for _, category := range []string{m.cfg.QBCategory, m.cfg.QBAudiobookCategory, m.cfg.QBMangaCategory} {
		torrents, err := m.torrent.GetTorrents(category)
		if err != nil {
			listErr = err
			continue
		}
		for _, t := range torrents {
			if t.Hash != "" && strings.EqualFold(t.Hash, hash) {
				return m.torrent.DeleteTorrent(t.Hash, true)
			}
		}
	}
	if listErr != nil {
		return fmt.Errorf("list torrents: %w", listErr)
	}
	return ErrTorrentNotFound
}

// DeleteJob removes a background download job.
func (m *Manager) DeleteJob(jobID string) error {
	m.mu.Lock()
	delete(m.jobs, jobID)
	m.mu.Unlock()
	return m.db.DeleteJob(jobID)
}

// ClearFinished removes completed/error/dead_letter jobs.
func (m *Manager) ClearFinished() (int, int, error) {
	m.mu.Lock()
	var jobsCleared int
	for id, job := range m.jobs {
		if job.Status == "completed" || job.Status == "error" || job.Status == "dead_letter" {
			delete(m.jobs, id)
			jobsCleared++
		}
	}
	m.mu.Unlock()

	dbCleared, err := m.db.ClearFinishedJobs()
	if err != nil {
		return jobsCleared, 0, err
	}

	// Clear completed torrents from the active torrent client.
	torrentsCleared := 0
	if m.torrent != nil {
		for _, cat := range []string{m.cfg.QBCategory, m.cfg.QBAudiobookCategory, m.cfg.QBMangaCategory} {
			torrents, err := m.torrent.GetTorrents(cat)
			if err != nil {
				continue
			}
			for _, t := range torrents {
				status := MapTorrentStatus(t.State)
				if status == "completed" || t.State == "error" || t.State == "missingFiles" {
					if err := m.torrent.DeleteTorrent(t.Hash, false); err == nil {
						torrentsCleared++
					}
				}
			}
		}
	}

	if dbCleared > jobsCleared {
		jobsCleared = dbCleared
	}
	return jobsCleared, torrentsCleared, nil
}

// HasSourceID checks if a source ID already exists in the library.
func (m *Manager) HasSourceID(sourceID string) bool {
	return m.db.HasSourceID(sourceID)
}
