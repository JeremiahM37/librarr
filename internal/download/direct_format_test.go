package download

import (
	"archive/zip"
	"bytes"
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/JeremiahM37/librarr/internal/config"
)

// zipOf builds a ZIP archive from name, content pairs, stored uncompressed.
func zipOf(t *testing.T, nameContent ...string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for i := 0; i < len(nameContent); i += 2 {
		w, err := zw.CreateHeader(&zip.FileHeader{Name: nameContent[i], Method: zip.Store})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(nameContent[i+1])); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// mobiFile builds the start of a MOBI or AZW3 file: the 78-byte PalmDB header,
// with the title first and "BOOKMOBI" at offset 60, one record entry, then the
// PalmDOC and MOBI headers. version is 6 for MOBI and 8 for AZW3.
func mobiFile(version uint32) []byte {
	b := make([]byte, 2500)
	copy(b, "My_Book")
	copy(b[60:], "BOOKMOBI")
	binary.BigEndian.PutUint16(b[76:], 1)  // record count
	binary.BigEndian.PutUint32(b[78:], 88) // offset of record 0
	copy(b[88+16:], "MOBI")
	binary.BigEndian.PutUint32(b[88+20:], 232) // MOBI header length
	binary.BigEndian.PutUint32(b[88+36:], version)
	return b
}

func TestDownloadFile_Extension(t *testing.T) {
	filler := strings.Repeat("x", 2000)
	padded := func(head string) []byte { return []byte(head + filler) }

	const opf = `<package xmlns="http://www.idpf.org/2007/opf"><metadata xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>My Book</dc:title></metadata></package>`
	const container = `<container><rootfiles><rootfile full-path="content.opf"/></rootfiles></container>`
	const fb2 = `<?xml version="1.0" encoding="windows-1251"?>` + "\r\n" +
		`<FictionBook xmlns="http://www.gribuser.ru/xml/fictionbook/2.0"><description>`
	page := "\xFF\xD8\xFF\xE0\x00\x10JFIF" + filler

	epub := zipOf(t, "mimetype", "application/epub+zip", "META-INF/container.xml", container, "content.opf", opf, "text.xhtml", filler)
	comic := zipOf(t, "My Book/", "", "My Book/001.jpg", page, "My Book/002.JPG", page, "ComicInfo.xml", "<ComicInfo/>")
	plainZip := zipOf(t, "readme.txt", filler, "001.jpg", page)
	utf16Text := padded("\xFF\xFEM\x00y\x00")

	tests := []struct {
		name        string
		body        []byte
		path        string // default /get.php, which says nothing
		disposition string
		contentType string // default application/octet-stream
		want        string // "" when the download must fail
	}{
		{name: "PDF", body: padded("%PDF-1.6\n%\xE2\xE3\xCF\xD3\n"), want: ".pdf"},
		{name: "PDF announced as EPUB", body: padded("%PDF-1.6\n"), path: "/My.Book.epub", contentType: "application/epub+zip", want: ".pdf"},

		{name: "EPUB", body: epub, want: ".epub"},
		{name: "EPUB announced as ZIP", body: epub, path: "/book.zip", want: ".epub"},
		{name: "EPUB without a mimetype entry", body: zipOf(t, "META-INF/container.xml", container, "content.opf", opf, "text.xhtml", filler), want: ".epub"},

		{name: "CBZ", body: comic, want: ".cbz"},
		{name: "CBZ announced as EPUB", body: comic, path: "/book.epub", contentType: "application/epub+zip", want: ".cbz"},
		{name: "CBZ with other files, announced", body: plainZip, disposition: `attachment; filename="My Book.cbz"`, want: ".cbz"},
		{name: "DOCX, announced", body: zipOf(t, "[Content_Types].xml", "<Types/>", "word/document.xml", filler), path: "/book.docx", want: ".docx"},
		{name: "zipped FB2", body: zipOf(t, "My_Book.fb2", fb2+filler), path: "/b/123/fb2", contentType: "application/fb2+zip", want: ".fb2.zip"},
		{name: "plain ZIP", body: plainZip, want: ".zip"},
		{name: "plain ZIP announced as EPUB", body: plainZip, path: "/book.epub", contentType: "application/epub+zip", want: ".zip"},
		{name: "damaged ZIP", body: padded("PK\x03\x04\x14\x00\x00\x00"), want: ".zip"},
		{name: "damaged ZIP announced as CBZ", body: padded("PK\x03\x04\x14\x00\x00\x00"), path: "/book.cbz", want: ".cbz"},

		{name: "CBR, RAR 4", body: padded("Rar!\x1A\x07\x00"), want: ".cbr"},
		{name: "CBR, RAR 5", body: padded("Rar!\x1A\x07\x01\x00"), want: ".cbr"},

		{name: "MOBI", body: mobiFile(6), want: ".mobi"},
		{name: "MOBI announced as EPUB", body: mobiFile(6), path: "/book.epub", want: ".mobi"},
		{name: "AZW3 named by Content-Disposition", body: mobiFile(8), disposition: `attachment; filename="My Book (2020).azw3"`, want: ".azw3"},
		{name: "AZW3 named in UTF-8", body: mobiFile(8), disposition: `attachment; filename*=UTF-8''%D0%9A%D0%BD%D0%B8%D0%B3%D0%B0.azw3`, want: ".azw3"},
		{name: "AZW3 named by the URL", body: mobiFile(8), path: "/files/My%20Book.AZW3?key=a.b", want: ".azw3"},
		{name: "AZW3 named by the redirect target", body: mobiFile(8), path: "/redirect", want: ".azw3"},

		{name: "FB2", body: padded(fb2), contentType: "application/xml", want: ".fb2"},
		{name: "FB2 with a byte order mark", body: padded("\xEF\xBB\xBF" + fb2), want: ".fb2"},
		{name: "DJVU, one page", body: padded("AT&TFORM\x00\x00\x10\x00DJVUINFO"), want: ".djvu"},
		{name: "DJVU, several pages", body: padded("AT&TFORM\x00\x00\x10\x00DJVMDIRM"), want: ".djvu"},
		{name: "MP3", body: padded("ID3\x03\x00\x00\x00"), want: ".mp3"},
		{name: "M4B", body: padded("\x00\x00\x00\x20ftypM4B "), want: ".m4b"},
		{name: "M4A, announced", body: padded("\x00\x00\x00\x20ftypM4A "), path: "/book.m4a", want: ".m4a"},

		{name: "text, announced", body: padded("Chapter 1\n"), path: "/book.txt", contentType: "text/plain", want: ".txt"},
		{name: "UTF-16 text, announced", body: utf16Text, path: "/book.txt", want: ".txt"},
		{name: "unknown", body: padded("Chapter 1\n")},
		{name: "unknown, announced as EPUB", body: padded("<!DOCTYPE html><title>Limit reached</title>"), path: "/book.epub", contentType: "application/epub+zip"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/redirect" {
					http.Redirect(w, r, "/files/book.azw3", http.StatusFound)
					return
				}
				contentType := tt.contentType
				if contentType == "" {
					contentType = "application/octet-stream"
				}
				w.Header().Set("Content-Type", contentType)
				if tt.disposition != "" {
					w.Header().Set("Content-Disposition", tt.disposition)
				}
				_, _ = w.Write(tt.body)
			}))
			defer server.Close()

			dir := t.TempDir()
			d := NewDirectDownloader(&config.Config{IncomingDir: dir, UserAgent: "test"}, server.Client())
			d.validate = nil // httptest serves on loopback; not exercising the SSRF guard here

			path := tt.path
			if path == "" {
				path = "/get.php"
			}
			got, _, err := d.downloadFile(server.URL+path, "My Book", nil)

			var left []string
			entries, _ := os.ReadDir(dir)
			for _, e := range entries {
				left = append(left, e.Name())
			}
			if tt.want == "" {
				if err == nil || !strings.Contains(err.Error(), "unrecognized file format") {
					t.Errorf("got %q, error %v; want an unrecognized format error", got, err)
				}
				if len(left) != 0 {
					t.Errorf("files left behind: %v", left)
				}
				return
			}
			if err != nil {
				t.Fatalf("downloadFile: %v", err)
			}
			if want := filepath.Join(dir, "My Book"+tt.want); got != want {
				t.Errorf("got %q, want %q", got, want)
			}
			if len(left) != 1 || left[0] != filepath.Base(got) {
				t.Errorf("incoming directory holds %v, want only %q", left, filepath.Base(got))
			}
		})
	}
}

func TestDownloadExtension_MissingFile(t *testing.T) {
	if _, err := downloadExtension("/nonexistent/file.bin", ".epub"); err == nil {
		t.Error("expected error for missing file, got nil")
	}
}
