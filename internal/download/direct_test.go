package download

import (
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/JeremiahM37/librarr/internal/config"
)

// --- End-to-end download test: full flow from HTTP server to renamed file ---

// TestDownloadFile_PDFSavedAsEPUBGetsRenamed is the regression test for issue #8.
// A server returns a PDF with Content-Type: application/octet-stream
// (which defaults to .epub in the code). The file should end up with .pdf
// extension after the content-based detection.
func TestDownloadFile_PDFSavedAsEPUBGetsRenamed(t *testing.T) {
	// Realistic PDF content (not just magic bytes — need to pass the 1000 byte min size check)
	pdfContent := []byte("%PDF-1.6\n%\xE2\xE3\xCF\xD3\n")
	pdfContent = append(pdfContent, make([]byte, 2000)...)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Simulate libgen serving the file with an ambiguous content type.
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(pdfContent)
	}))
	defer server.Close()

	dir := t.TempDir()
	cfg := &config.Config{IncomingDir: dir, UserAgent: "test"}
	d := NewDirectDownloader(cfg, server.Client())
	d.validate = nil // httptest serves on loopback; not exercising the SSRF guard here

	filePath, size, err := d.downloadFile(server.URL, "C in a Nutshell", nil)
	if err != nil {
		t.Fatalf("downloadFile: %v", err)
	}
	if size != int64(len(pdfContent)) {
		t.Errorf("wrong size: got %d, expected %d", size, len(pdfContent))
	}
	if !strings.HasSuffix(filePath, ".pdf") {
		t.Errorf("file should have .pdf extension after content detection, got: %s", filePath)
	}
	// Verify the file is actually at the corrected path and the wrong-ext one is gone
	if _, err := os.Stat(filePath); err != nil {
		t.Errorf("corrected file not found: %v", err)
	}
}

func TestDownloadFile_EPUBKeepsCorrectExtension(t *testing.T) {
	// Valid EPUB header (ZIP) — should keep .epub extension
	epubContent := []byte{0x50, 0x4B, 0x03, 0x04, 0x14, 0x00, 0x00, 0x00}
	epubContent = append(epubContent, make([]byte, 2000)...)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/epub+zip")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(epubContent)
	}))
	defer server.Close()

	dir := t.TempDir()
	cfg := &config.Config{IncomingDir: dir, UserAgent: "test"}
	d := NewDirectDownloader(cfg, server.Client())
	d.validate = nil // httptest serves on loopback; not exercising the SSRF guard here

	// downloadFile runs EPUB validation after detection. A fake ZIP will fail
	// the validation (VerifyEPUBTitle errors -> "allowing download" warn path),
	// so the download should still succeed. We just verify the extension handling.
	filePath, _, err := d.downloadFile(server.URL, "Test Book", nil)
	if err != nil {
		// Validation may fail with our fake ZIP; we only care about extension logic
		if !strings.Contains(err.Error(), "EPUB verification") {
			t.Fatalf("unexpected error: %v", err)
		}
		// Even on verification failure, the file should have had .epub during detection
		return
	}
	if !strings.HasSuffix(filePath, ".epub") {
		t.Errorf("EPUB should keep .epub extension, got: %s", filePath)
	}
}

func TestDownloadFile_UnknownFormatKeepsOriginalExt(t *testing.T) {
	// Random binary data — no magic bytes match. Keep the content-type-derived ext.
	randomContent := make([]byte, 2000)
	for i := range randomContent {
		randomContent[i] = byte(i % 256)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/pdf")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(randomContent)
	}))
	defer server.Close()

	dir := t.TempDir()
	cfg := &config.Config{IncomingDir: dir, UserAgent: "test"}
	d := NewDirectDownloader(cfg, server.Client())
	d.validate = nil // httptest serves on loopback; not exercising the SSRF guard here

	filePath, _, err := d.downloadFile(server.URL, "Unknown Binary", nil)
	if err != nil {
		t.Fatalf("downloadFile: %v", err)
	}
	// Content-Type said PDF, content doesn't match any known format —
	// should keep .pdf (the content-type-derived extension).
	if !strings.HasSuffix(filePath, ".pdf") {
		t.Errorf("unknown content should keep content-type extension .pdf, got: %s", filePath)
	}
}

func TestResolveZLibraryBookFromSearchAcceptsResultShape(t *testing.T) {
	var searchCalled bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/eapi/book/search":
			searchCalled = true
			if err := r.ParseForm(); err != nil {
				t.Fatalf("ParseForm: %v", err)
			}
			if got := r.Form.Get("message"); got != "Seascraper Benjamin Wood" {
				t.Fatalf("message = %q", got)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"success":1,"result":[{"id":118708376,"title":"Seascraper","author":"Benjamin Wood","dl":"/dl/from-result"}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatalf("cookiejar: %v", err)
	}
	cfg := &config.Config{IncomingDir: t.TempDir(), UserAgent: "test"}
	d := NewDirectDownloader(cfg, server.Client())
	client := server.Client()
	client.Jar = jar

	resolved, err := d.resolveZLibraryBookFromSearch(client, server.URL, "Seascraper", "Benjamin Wood")
	if err != nil {
		t.Fatalf("resolveZLibraryBookFromSearch: %v", err)
	}
	if !searchCalled {
		t.Fatal("search endpoint was not called")
	}
	if resolved != server.URL+"/dl/from-result" {
		t.Fatalf("resolved = %q", resolved)
	}
}

func TestDownloadFile_TooSmallRejected(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("tiny"))
	}))
	defer server.Close()

	dir := t.TempDir()
	cfg := &config.Config{IncomingDir: dir, UserAgent: "test"}
	d := NewDirectDownloader(cfg, server.Client())
	d.validate = nil // httptest serves on loopback; not exercising the SSRF guard here

	_, _, err := d.downloadFile(server.URL, "Tiny", nil)
	if err == nil {
		t.Error("expected error for too-small file, got nil")
	}
	if !strings.Contains(err.Error(), "too small") {
		t.Errorf("expected 'too small' error, got: %v", err)
	}
	// File should be cleaned up
	files, _ := os.ReadDir(dir)
	if len(files) > 0 {
		t.Errorf("file should have been cleaned up, found: %v", files[0].Name())
	}
}

// TestDownloadFile_HTMLLoopIsBounded verifies that a mirror which keeps serving
// an HTML page whose "GET" link points at another HTML page cannot recurse
// forever. The hop limit must turn it into a clean error instead of exhausting
// the goroutine stack.
func TestDownloadFile_HTMLLoopIsBounded(t *testing.T) {
	var hits int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Content-Type", "text/html")
		// A GET link that points right back at another HTML page on this server.
		_, _ = fmt.Fprintf(w, `<html><body><a href="http://%s/next">GET</a></body></html>`, r.Host)
	}))
	defer server.Close()

	cfg := &config.Config{IncomingDir: t.TempDir(), UserAgent: "test"}
	d := NewDirectDownloader(cfg, server.Client())
	d.validate = nil // httptest serves on loopback; not exercising the SSRF guard here

	_, _, err := d.downloadFile(server.URL, "Loop", nil)
	if err == nil {
		t.Fatal("expected an error from an unbounded HTML redirect loop, got nil")
	}
	if !strings.Contains(err.Error(), "too many download hops") {
		t.Errorf("expected hop-limit error, got: %v", err)
	}
	if got := atomic.LoadInt32(&hits); got > maxDownloadHops+2 {
		t.Errorf("made %d requests; hop limit should cap it near %d", got, maxDownloadHops)
	}
}

// TestDownloadFile_RenameCollision — if we download a PDF masquerading as EPUB
// but a file with the correct .pdf name already exists in the incoming dir,
// document the behavior. os.Rename on Linux atomically replaces the target,
// which is what we want (the new download wins; the stale file is overwritten).
func TestDownloadFile_RenameCollision(t *testing.T) {
	pdfBytes := append([]byte("%PDF-1.6\n"), make([]byte, 2000)...)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(pdfBytes)
	}))
	defer server.Close()

	dir := t.TempDir()
	// Pre-create a stale file at the target path the rename will pick.
	stalePath := filepath.Join(dir, "Collide.pdf")
	if err := os.WriteFile(stalePath, []byte("STALE"), 0644); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{IncomingDir: dir, UserAgent: "test"}
	d := NewDirectDownloader(cfg, server.Client())
	d.validate = nil // httptest serves on loopback; not exercising the SSRF guard here

	path, _, err := d.downloadFile(server.URL, "Collide", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.HasSuffix(path, ".pdf") {
		t.Errorf("expected .pdf extension, got: %s", path)
	}
	// The stale content should have been overwritten with the new PDF bytes.
	got, _ := os.ReadFile(path)
	if string(got[:5]) != "%PDF-" {
		t.Errorf("stale file was not replaced; first bytes: %q", got[:5])
	}
}

// TestFetchLibgenDownloadURL_ProgressBeforeRequest — progress messages for a
// given mirror must be emitted *before* the HTTP request to that mirror,
// otherwise users see "Trying mirror X" after X already failed silently.
func TestFetchLibgenDownloadURL_ProgressBeforeRequest(t *testing.T) {
	events := []string{}

	m1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		events = append(events, "request:m1")
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer m1.Close()
	m2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		events = append(events, "request:m2")
		_, _ = w.Write([]byte(`<a href="get.php?md5=a&key=B">GET</a>`))
	}))
	defer m2.Close()

	cfg := newTestConfig([]string{m1.URL, m2.URL})
	d := NewDirectDownloader(cfg, m1.Client())

	_, err := d.fetchLibgenDownloadURL("a", func(msg string) {
		if strings.Contains(msg, m2.URL) {
			events = append(events, "progress:m2")
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	// progress:m2 must come before request:m2.
	pIdx, rIdx := -1, -1
	for i, e := range events {
		if e == "progress:m2" && pIdx < 0 {
			pIdx = i
		}
		if e == "request:m2" && rIdx < 0 {
			rIdx = i
		}
	}
	if pIdx < 0 || rIdx < 0 {
		t.Fatalf("missing events: %v", events)
	}
	if pIdx >= rIdx {
		t.Errorf("progress message emitted AFTER request (progress=%d, request=%d): %v", pIdx, rIdx, events)
	}
}

// --- Silence linter (io import used only in some builds) ---
var _ = io.Copy
