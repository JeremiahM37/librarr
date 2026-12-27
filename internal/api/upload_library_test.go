package api

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/JeremiahM37/librarr/internal/config"
	"github.com/JeremiahM37/librarr/internal/db"
	"github.com/JeremiahM37/librarr/internal/models"
	"github.com/JeremiahM37/librarr/internal/organize"
	"github.com/JeremiahM37/librarr/web"
)

// uploadEnv is a signed-in person talking to the real upload, library and file
// handlers behind the real authentication middleware.
type uploadEnv struct {
	t       *testing.T
	h       http.Handler
	cfg     *config.Config
	db      *db.DB
	session string
}

func newUploadEnv(t *testing.T) *uploadEnv {
	t.Helper()
	dir := t.TempDir()
	cfg := &config.Config{FileOrgEnabled: false, EbookDir: filepath.Join(dir, "ebooks"), AudiobookDir: filepath.Join(dir, "audio"), IncomingDir: filepath.Join(dir, "incoming")}
	database, err := db.New(filepath.Join(dir, "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.Close() })
	uid, err := database.CreateUser("alice", "unused", "user")
	if err != nil {
		t.Fatal(err)
	}
	sessions := NewSessionStore()
	token, err := sessions.Create(uid, "alice", "user")
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{cfg: cfg, db: database, organizer: organize.NewOrganizer(cfg), sessions: sessions}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/upload", s.handleUpload)
	mux.HandleFunc("GET /api/library", s.handleLibrary)
	mux.HandleFunc("GET /api/library/audiobooks", s.handleLibraryAudiobooks)
	mux.HandleFunc("GET /api/library/{id}/file", s.handleLibraryFile)
	mux.HandleFunc("GET /opds/download/{id}", s.handleOPDSDownload)
	return &uploadEnv{t: t, h: authMiddleware(cfg, database, sessions, mux), cfg: cfg, db: database, session: token}
}

func (e *uploadEnv) do(method, url string, body io.Reader, contentType string, signedIn bool) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, url, body)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if signedIn {
		req.AddCookie(&http.Cookie{Name: sessionCookieName, Value: e.session})
	}
	rr := httptest.NewRecorder()
	e.h.ServeHTTP(rr, req)
	return rr
}

func (e *uploadEnv) upload(filename string, content []byte, fields map[string]string, signedIn bool) *httptest.ResponseRecorder {
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for k, v := range fields {
		_ = mw.WriteField(k, v)
	}
	fw, _ := mw.CreateFormFile("file", filename)
	_, _ = fw.Write(content)
	_ = mw.Close()
	return e.do("POST", "/api/upload", &buf, mw.FormDataContentType(), signedIn)
}

func (e *uploadEnv) library() []map[string]any {
	rr := e.do("GET", "/api/library", nil, "", true)
	var out struct {
		Items []map[string]any `json:"items"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
		e.t.Fatalf("library response: %v: %s", err, rr.Body.String())
	}
	return out.Items
}

// makeEPUB builds the smallest EPUB the content check and the metadata reader accept.
func makeEPUB(t *testing.T, title, author string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	add := func(name, body string, store bool) {
		method := zip.Deflate
		if store {
			method = zip.Store
		}
		w, err := zw.CreateHeader(&zip.FileHeader{Name: name, Method: method})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = w.Write([]byte(body))
	}
	add("mimetype", "application/epub+zip", true)
	add("META-INF/container.xml", `<?xml version="1.0"?><container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="content.opf" media-type="application/oebps-package+xml"/></rootfiles></container>`, false)
	add("content.opf", fmt.Sprintf(`<?xml version="1.0"?><package xmlns="http://www.idpf.org/2007/opf" version="2.0"><metadata xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>%s</dc:title><dc:creator>%s</dc:creator></metadata></package>`, title, author), false)
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestUploadedBookAppearsInTheLibraryAndDownloadsBack(t *testing.T) {
	e := newUploadEnv(t)
	book := makeEPUB(t, "The Left Hand of Darkness", "Ursula K. Le Guin")

	rr := e.upload("some-scan-name.epub", book, nil, true) // no title or author given, as when a file is dropped
	if rr.Code != http.StatusOK {
		t.Fatalf("upload = %d: %s", rr.Code, rr.Body.String())
	}
	var up map[string]any
	_ = json.Unmarshal(rr.Body.Bytes(), &up)
	if up["success"] != true || up["duplicate"] != false || up["title"] != "The Left Hand of Darkness" {
		t.Fatalf("unexpected upload result: %v", up)
	}

	items := e.library()
	if len(items) != 1 {
		t.Fatalf("the book should be in the library, got %d items", len(items))
	}
	it := items[0]
	if it["title"] != "The Left Hand of Darkness" || it["author"] != "Ursula K. Le Guin" || it["media_type"] != "ebook" || it["source"] != "upload" || it["file_format"] != "epub" {
		t.Errorf("the library item should carry what the book declares: %v", it)
	}
	if int64(it["file_size"].(float64)) != int64(len(book)) {
		t.Errorf("file_size = %v, want %d", it["file_size"], len(book))
	}
	// stored on the server, under the library, with the file's own name (not a random temp name)
	path := it["file_path"].(string)
	if !strings.HasPrefix(path, e.cfg.EbookDir+string(filepath.Separator)) || !strings.HasSuffix(path, "some-scan-name.epub") {
		t.Errorf("stored at %q", path)
	}
	if stored, err := os.ReadFile(path); err != nil || !bytes.Equal(stored, book) {
		t.Errorf("the stored file differs from what was uploaded (%v)", err)
	}

	// available on a device: the same bytes come back as a download, over the web route and the OPDS one
	id := fmt.Sprintf("%d", int64(it["id"].(float64)))
	for _, url := range []string{"/api/library/" + id + "/file", "/opds/download/" + id} {
		dl := e.do("GET", url, nil, "", true)
		if dl.Code != http.StatusOK || !bytes.Equal(dl.Body.Bytes(), book) {
			t.Fatalf("GET %s = %d, %d bytes", url, dl.Code, dl.Body.Len())
		}
		if ct := dl.Header().Get("Content-Type"); ct != "application/epub+zip" {
			t.Errorf("%s Content-Type = %q", url, ct)
		}
		if cd := dl.Header().Get("Content-Disposition"); !strings.HasPrefix(cd, "attachment;") || !strings.Contains(cd, "some-scan-name.epub") {
			t.Errorf("%s Content-Disposition = %q", url, cd)
		}
	}
	if e.do("GET", "/api/library/9999/file", nil, "", true).Code != http.StatusNotFound {
		t.Error("an unknown item should be 404")
	}
}

func TestUploadNeedsASignedInPerson(t *testing.T) {
	e := newUploadEnv(t)
	if rr := e.upload("a.epub", makeEPUB(t, "A", "B"), nil, false); rr.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous upload = %d, want 401", rr.Code)
	}
	if n := len(e.library()); n != 0 {
		t.Fatalf("nothing should have been stored, got %d items", n)
	}
	e.upload("a.epub", makeEPUB(t, "A", "B"), nil, true)
	if rr := e.do("GET", "/api/library/1/file", nil, "", false); rr.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous download = %d, want 401", rr.Code)
	}
}

func TestUploadingTheSameBookTwiceKeepsOneCopy(t *testing.T) {
	e := newUploadEnv(t)
	book := makeEPUB(t, "Dune", "Frank Herbert")
	if rr := e.upload("dune.epub", book, nil, true); rr.Code != http.StatusOK {
		t.Fatal(rr.Body.String())
	}
	rr := e.upload("dune-again.epub", book, nil, true)
	var up map[string]any
	_ = json.Unmarshal(rr.Body.Bytes(), &up)
	if up["duplicate"] != true || up["success"] != true {
		t.Fatalf("the repeat should be reported as already in the library: %v", up)
	}
	if n := len(e.library()); n != 1 {
		t.Fatalf("library has %d items, want 1", n)
	}
	var files int
	_ = filepath.Walk(e.cfg.EbookDir, func(_ string, info os.FileInfo, _ error) error {
		if info != nil && !info.IsDir() {
			files++
		}
		return nil
	})
	if files != 1 {
		t.Errorf("%d files on disk, want 1: the repeat's copy should have been removed", files)
	}
}

func TestUploadRefusesWhatItShouldNot(t *testing.T) {
	e := newUploadEnv(t)
	cases := []struct {
		name, file string
		content    []byte
		fields     map[string]string
	}{
		{"wrong type", "virus.exe", []byte("MZ"), nil},
		{"epub that is not an epub", "fake.epub", []byte("PK\x03\x04 not really"), nil},
		{"unsupported media type", "a.epub", makeEPUB(t, "A", "B"), map[string]string{"media_type": "manga"}},
		{"no extension", "README", []byte("hello"), nil},
	}
	for _, c := range cases {
		rr := e.upload(c.file, c.content, c.fields, true)
		if rr.Code != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400 (%s)", c.name, rr.Code, rr.Body.String())
		}
	}
	if n := len(e.library()); n != 0 {
		t.Errorf("a refused upload must not reach the library, got %d items", n)
	}
}

func TestUploadedFileNameCannotEscape(t *testing.T) {
	for in, want := range map[string]string{
		"../../etc/passwd.epub":            "passwd.epub",
		`C:\Users\me\Book.epub`:            "Book.epub",
		"a<b>:c|d?.epub":                   "a_b__c_d_.epub",
		"   ...   .epub":                   "upload.epub",
		"nul\x00byte.epub":                 "nul_byte.epub",
		strings.Repeat("x", 400) + ".epub": strings.Repeat("x", 150) + ".epub",
	} {
		if got := safeUploadName(in, ".epub"); got != want {
			t.Errorf("safeUploadName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestLibraryFileRefusesPathsOutsideTheLibrary(t *testing.T) {
	e := newUploadEnv(t)
	secret := filepath.Join(t.TempDir(), "secret.epub")
	if err := os.WriteFile(secret, []byte("top secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	// a row pointing outside every library directory (a tampered database)
	outsideID, err := e.db.AddItem(&models.LibraryItem{Title: "outside", FilePath: secret, MediaType: "ebook", FileFormat: "epub"})
	if err != nil {
		t.Fatal(err)
	}
	if rr := e.do("GET", fmt.Sprintf("/api/library/%d/file", outsideID), nil, "", true); rr.Code != http.StatusForbidden || strings.Contains(rr.Body.String(), "secret") {
		t.Fatalf("outside file = %d %q, want 403", rr.Code, rr.Body.String())
	}
	// a symlink inside the library that points outside
	_ = os.MkdirAll(e.cfg.EbookDir, 0o755)
	link := filepath.Join(e.cfg.EbookDir, "link.epub")
	if err := os.Symlink(secret, link); err != nil {
		t.Skip("symlinks unavailable")
	}
	linkID, _ := e.db.AddItem(&models.LibraryItem{Title: "link", FilePath: link, MediaType: "ebook", FileFormat: "epub"})
	if rr := e.do("GET", fmt.Sprintf("/api/library/%d/file", linkID), nil, "", true); rr.Code != http.StatusForbidden {
		t.Fatalf("symlink escape = %d, want 403", rr.Code)
	}
}

// The browser and the server each hold the list of accepted types and the size
// limit. If they drift, the page either lets a file through that the server
// refuses or blocks one the server would take.
func TestBrowserUploadLimitsMatchTheServer(t *testing.T) {
	js, err := web.StaticFS.ReadFile("static/js/app.js")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`const UPLOAD_EXTS = \[([^\]]+)\]`).FindSubmatch(js)
	if m == nil {
		t.Fatal("UPLOAD_EXTS not found in app.js")
	}
	browser := map[string]bool{}
	for _, e := range regexp.MustCompile(`'(\.[a-z0-9]+)'`).FindAllStringSubmatch(string(m[1]), -1) {
		browser[e[1]] = true
	}
	for ext := range allowedUploadExts {
		if !browser[ext] {
			t.Errorf("the server accepts %s but the browser blocks it", ext)
		}
	}
	for ext := range browser {
		if _, ok := allowedUploadExts[ext]; !ok {
			t.Errorf("the browser lets %s through but the server refuses it", ext)
		}
	}
	// the file picker offers the same types
	html := string(web.IndexHTML)
	accept := regexp.MustCompile(`id="upload-input"[^>]*accept="([^"]+)"`).FindStringSubmatch(html)
	if accept == nil {
		t.Fatal("the file input has no accept list")
	}
	for ext := range allowedUploadExts {
		if !strings.Contains(accept[1], ext) {
			t.Errorf("the file picker does not offer %s", ext)
		}
	}
	size := regexp.MustCompile(`const UPLOAD_MAX_BYTES = (\d+) \* 1024 \* 1024`).FindSubmatch(js)
	if size == nil || fmt.Sprint(maxUploadSize>>20) != string(size[1]) {
		t.Errorf("the browser's size limit (%s MB) differs from the server's (%d MB)", size, maxUploadSize>>20)
	}
}
