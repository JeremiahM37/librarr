package api

import (
	"database/sql"
	"errors"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// handleLibraryFile sends one library book to the signed-in person's device.
func (s *Server) handleLibraryFile(w http.ResponseWriter, r *http.Request) {
	s.serveLibraryFile(w, r)
}

// serveLibraryFile streams the file behind the library item named by the {id}
// path value, as a download. Used by the OPDS feed and the web UI's download
// button. The path stored in the database is never trusted on its own: it is
// resolved through symlinks and must sit inside one of the configured library
// directories, so a tampered row cannot read arbitrary files.
func (s *Server) serveLibraryFile(w http.ResponseWriter, r *http.Request) {
	extendTransferDeadlines(w)
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		http.Error(w, "Invalid ID", http.StatusBadRequest)
		return
	}
	item, err := s.db.GetItem(id)
	if errors.Is(err, sql.ErrNoRows) {
		http.Error(w, "Item not found", http.StatusNotFound)
		return
	} else if err != nil {
		http.Error(w, "Failed to load item", http.StatusInternalServerError)
		return
	}
	if item.FilePath == "" {
		http.Error(w, "File not found on disk", http.StatusNotFound)
		return
	}
	realPath, err := filepath.EvalSymlinks(item.FilePath)
	if err != nil {
		http.Error(w, "File not found on disk", http.StatusNotFound)
		return
	}
	allowed := false
	for _, dir := range []string{s.cfg.EbookDir, s.cfg.AudiobookDir, s.cfg.MangaDir, s.cfg.IncomingDir, s.cfg.MangaIncomingDir} {
		if dir == "" {
			continue
		}
		absDir, err := filepath.Abs(dir)
		if err != nil {
			continue
		}
		// the library directory itself may be a symlink
		if resolved, err := filepath.EvalSymlinks(absDir); err == nil {
			absDir = resolved
		}
		if strings.HasPrefix(realPath, absDir+string(filepath.Separator)) || realPath == absDir {
			allowed = true
			break
		}
	}
	if !allowed {
		http.Error(w, "Access denied", http.StatusForbidden)
		return
	}
	if st, err := os.Stat(realPath); err != nil || st.IsDir() {
		http.Error(w, "File not found on disk", http.StatusNotFound)
		return
	}

	ext := strings.ToLower(strings.TrimPrefix(filepath.Ext(realPath), "."))
	contentType := formatMIMEs[ext]
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": filepath.Base(realPath)}))
	http.ServeFile(w, r, realPath)
}
