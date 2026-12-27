package api

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/JeremiahM37/librarr/internal/db"
	"github.com/JeremiahM37/librarr/internal/download"
	"github.com/JeremiahM37/librarr/internal/models"
	"github.com/JeremiahM37/librarr/internal/organize"
)

// allowedUploadExts defines accepted file extensions for upload.
var allowedUploadExts = map[string]string{
	".epub": "ebook",
	".pdf":  "ebook",
	".mobi": "ebook",
	".azw3": "ebook",
	".m4b":  "audiobook",
	".mp3":  "audiobook",
	".zip":  "archive",
	".rar":  "archive",
}

// maxUploadSize is 500MB.
const maxUploadSize = 500 << 20

func (s *Server) handleUpload(w http.ResponseWriter, r *http.Request) {
	extendTransferDeadlines(w)
	// Enforce size limit.
	r.Body = http.MaxBytesReader(w, r.Body, maxUploadSize)

	if err := r.ParseMultipartForm(32 << 20); err != nil { // 32 MB held in memory; larger parts spill to disk
		writeJSON(w, http.StatusBadRequest, map[string]interface{}{
			"success": false,
			"error":   "File too large or invalid multipart form (max 500MB)",
		})
		return
	}

	file, header, err := r.FormFile("file")
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]interface{}{
			"success": false,
			"error":   "No file provided (use form field 'file')",
		})
		return
	}
	defer file.Close()

	ext := strings.ToLower(filepath.Ext(header.Filename))
	fileType, ok := allowedUploadExts[ext]
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]interface{}{
			"success": false,
			"error":   fmt.Sprintf("Unsupported file type: %s (accepted: .epub, .pdf, .mobi, .azw3, .m4b, .mp3, .zip, .rar)", ext),
		})
		return
	}

	// Determine media type from form field or extension.
	mediaType := r.FormValue("media_type")
	if mediaType == "" {
		if fileType == "archive" {
			mediaType = "ebook" // default for archives
		} else {
			mediaType = fileType
		}
	}

	if mediaType != "ebook" && mediaType != "audiobook" {
		writeJSON(w, http.StatusBadRequest, map[string]interface{}{
			"success": false,
			"error":   "media_type must be 'ebook' or 'audiobook'",
		})
		return
	}

	// Save under the file's own name in a private folder: the organizer keeps the file name it is
	// given, so a random temp name would end up as the book's name in the library and on downloads.
	tmpDir, err := os.MkdirTemp("", "librarr-upload-")
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]interface{}{
			"success": false,
			"error":   "Failed to create temp file",
		})
		return
	}
	defer os.RemoveAll(tmpDir)
	tmpFile, err := os.Create(filepath.Join(tmpDir, safeUploadName(header.Filename, ext)))
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]interface{}{
			"success": false,
			"error":   "Failed to create temp file",
		})
		return
	}
	tmpPath := tmpFile.Name()

	written, err := io.Copy(tmpFile, file)
	tmpFile.Close()
	if err != nil {
		os.Remove(tmpPath)
		writeJSON(w, http.StatusInternalServerError, map[string]interface{}{
			"success": false,
			"error":   "Failed to save uploaded file",
		})
		return
	}

	// Verify content matches declared extension via magic bytes. This covers
	// every allowed family (pdf/zip/rar/mobi/mp3/mp4) and, for .epub, requires a
	// real EPUB structure so an arbitrary ZIP cannot be uploaded as one. An
	// unrecognized signature is allowed through (cannot be proven a mismatch).
	if ok, _, detectErr := download.ContentMatchesExtension(tmpPath, ext); detectErr != nil {
		slog.Warn("upload content detection failed", "error", detectErr, "ext", ext)
	} else if !ok {
		os.Remove(tmpPath)
		writeJSON(w, http.StatusBadRequest, map[string]interface{}{
			"success": false,
			"error":   fmt.Sprintf("File content does not match its extension (%s)", ext),
		})
		return
	}

	username, _ := r.Context().Value(ctxUsername).(string)
	title := strings.TrimSpace(r.FormValue("title"))
	author := strings.TrimSpace(r.FormValue("author"))
	if (title == "" || author == "") && mediaType == "ebook" && fileType != "archive" {
		// A dropped file carries no form fields: read the title and author the book itself declares.
		if meta := organize.ExtractEbookMetadata(tmpPath); meta.Title != "" || meta.Author != "" {
			if title == "" {
				title = meta.Title
			}
			if author == "" {
				author = meta.Author
			}
		}
	}
	if title == "" {
		// Use filename without extension as title.
		title = strings.TrimSuffix(filepath.Base(header.Filename), ext)
	}

	// Organize the file. An upload is librarr's own temp file, not a download
	// client payload, so it always moves regardless of IMPORT_MODE — hardlinking
	// or copying it would strand the temp file in the incoming directory.
	var organizedPath string
	var orgErr error

	// An upload only exists once it is stored in the library, so it is filed whatever FILE_ORG_ENABLED says:
	// with organizing off the file would stay in the temporary folder and vanish when this request ends.
	uploadCfg := *s.cfg
	uploadCfg.FileOrgEnabled = true
	organizer := organize.NewOrganizer(&uploadCfg).Moving()

	switch mediaType {
	case "ebook":
		organizedPath, orgErr = organizer.OrganizeEbook(tmpPath, title, author)
		if orgErr == nil && s.targets != nil {
			s.targets.ImportEbook(organizedPath, title, author)
		}
	case "audiobook":
		organizedPath, orgErr = organizer.OrganizeAudiobook(tmpPath, title, author)
		if orgErr == nil && s.targets != nil {
			s.targets.ImportAudiobook()
		}
	default:
		organizedPath = tmpPath
	}

	if orgErr == nil && (mediaType == "ebook" || mediaType == "audiobook") && strings.HasPrefix(organizedPath, tmpDir+string(filepath.Separator)) {
		orgErr = fmt.Errorf("the book could not be stored in the library (is the library folder configured?)")
	}

	status := "completed"
	errMsg := ""
	if orgErr != nil {
		slog.Warn("upload organize failed", "error", orgErr)
		status = "error"
		errMsg = orgErr.Error()
		organizedPath = tmpPath
	}

	// Make it part of the library: without a library item the book would sit on disk but never
	// show in the library list, the OPDS feed or the download button.
	itemID, duplicate := int64(0), false
	if orgErr == nil && (mediaType == "ebook" || mediaType == "audiobook") {
		item := &models.LibraryItem{
			Title:        title,
			Author:       author,
			FilePath:     organizedPath,
			OriginalPath: header.Filename,
			FileSize:     written,
			FileFormat:   strings.TrimPrefix(strings.ToLower(filepath.Ext(organizedPath)), "."),
			MediaType:    mediaType,
			Source:       "upload",
			SourceID:     username,
		}
		outcome, addErr := s.db.AddItemWithOutcome(item)
		switch {
		case addErr != nil:
			slog.Warn("upload: could not record the library item", "error", addErr)
			orgErr, status, errMsg = addErr, "error", "The file was stored but could not be added to the library"
		case !outcome.Inserted:
			// the same book is already in the library: keep that one and drop the copy just filed
			duplicate, itemID = true, outcome.ExistingID
			if existing, gerr := s.db.GetItem(outcome.ExistingID); gerr == nil &&
				db.NormalizeLibraryPath(existing.FilePath) != db.NormalizeLibraryPath(organizedPath) {
				_ = os.Remove(organizedPath)
			}
		default:
			itemID = outcome.ID
		}
	}

	// Record in database.
	s.db.SaveUpload(username, filepath.Base(organizedPath), header.Filename, mediaType, written, organizedPath, status, errMsg)

	// Log activity.
	s.db.LogActivity(username, "upload", header.Filename, fmt.Sprintf("Uploaded %s (%s, %d bytes)", header.Filename, mediaType, written))

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"success":   orgErr == nil,
		"duplicate": duplicate,
		"item_id":   itemID,
		"title":     title,
		"filename":  filepath.Base(header.Filename),
		"type":      mediaType,
		"size":      written,
		"error":     errMsg,
	})
}

func (s *Server) handleListUploads(w http.ResponseWriter, r *http.Request) {
	limit := queryBoundedInt(r, "limit", 50, 1, 500)
	offset := queryBoundedInt(r, "offset", 0, 0, 1_000_000)

	uploads, err := s.db.GetUploads(limit, offset)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Failed to list uploads", err)
		return
	}

	if uploads == nil {
		uploads = nil
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"uploads": uploads,
		"limit":   limit,
		"offset":  offset,
	})
}

// safeUploadName turns a client-supplied file name into one that is safe to
// create on disk: no directories, no control or reserved characters, bounded
// length, and always the already-validated extension.
func safeUploadName(name, ext string) string {
	base := name
	if i := strings.LastIndexAny(base, `/\`); i >= 0 {
		base = base[i+1:]
	}
	base = strings.TrimSuffix(base, filepath.Ext(base))
	var b strings.Builder
	for _, r := range base {
		switch {
		case r < 0x20 || r == 0x7f, strings.ContainsRune(`<>:"|?*`, r):
			b.WriteRune('_')
		default:
			b.WriteRune(r)
		}
	}
	clean := strings.Trim(strings.TrimSpace(b.String()), ". ")
	if len([]rune(clean)) > 150 {
		clean = string([]rune(clean)[:150])
	}
	if clean == "" {
		clean = "upload"
	}
	return clean + ext
}
