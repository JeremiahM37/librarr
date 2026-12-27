package api

import (
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/JeremiahM37/librarr/internal/config"
)

const (
	opdsNavMIME  = "application/atom+xml;profile=opds-catalog;kind=navigation"
	opdsAcqMIME  = "application/atom+xml;profile=opds-catalog;kind=acquisition"
	opdsOSMIME   = "application/opensearchdescription+xml"
	opdsPageSize = 50
)

var formatMIMEs = map[string]string{
	"epub": "application/epub+zip",
	"pdf":  "application/pdf",
	"mobi": "application/x-mobipocket-ebook",
	"azw3": "application/x-mobi8-ebook",
	"mp3":  "audio/mpeg",
	"m4b":  "audio/mp4",
	"cbz":  "application/x-cbz",
	"cbr":  "application/x-cbr",
}

func xmlEscape(s string) string {
	s = strings.ReplaceAll(s, "&", "&amp;")
	s = strings.ReplaceAll(s, "<", "&lt;")
	s = strings.ReplaceAll(s, ">", "&gt;")
	s = strings.ReplaceAll(s, "\"", "&quot;")
	s = strings.ReplaceAll(s, "'", "&apos;")
	return s
}

func opdsNow() string {
	return time.Now().UTC().Format("2006-01-02T15:04:05Z")
}

// opdsBaseURL derives scheme://host from the incoming request, so OPDS
// links can be emitted as absolute URLs. Relative hrefs are technically
// legal in Atom (resolved against the feed's own URL per RFC 4287/3986),
// but CrossPoint's OPDS parser - built for an ESP32, not a general-purpose
// HTTP library - doesn't reliably do that resolution. A relative
// <link rel="self"> in particular has been observed failing feed
// validation on-device ("Failed to fetch feed") even though the same URL
// fetches a well-formed feed in a browser.
//
// No trusted-proxy gate on X-Forwarded-Proto here, unlike isSecureRequest
// in sso_proxy.go: getting the scheme wrong only affects which scheme
// shows up in a link *we hand back to the same client that asked* - there's
// no cookie or auth decision riding on it, so a spoofed header has nothing
// to gain.
func opdsBaseURL(r *http.Request) string {
	if r == nil || r.Host == "" {
		return ""
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	} else if proto := strings.TrimSpace(strings.Split(r.Header.Get("X-Forwarded-Proto"), ",")[0]); strings.EqualFold(proto, "https") {
		scheme = "https"
	}
	return scheme + "://" + r.Host
}

// opdsHref makes an OPDS link absolute (see opdsBaseURL) and appends the
// configured API key, so pagination, subsection, and download links stay
// authenticated and fully-qualified across clicks. An e-reader's OPDS
// client has no way to log in and hold a session cookie - the key has to
// travel in the URL itself, request to request. A path with no key
// configured skips that part (matches authMiddleware's "open instance"
// bypass for pure-LAN/no-auth setups), but still gets the base prepended.
func opdsHref(path, apiKey, base string) string {
	if base != "" && strings.HasPrefix(path, "/") {
		path = base + path
	}
	if apiKey == "" {
		return path
	}
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}
	return path + sep + "apikey=" + url.QueryEscape(apiKey)
}

func opdsFeedOpen(feedID, title, kind, selfHref, apiKey, base string, total, page int) string {
	mime := opdsNavMIME
	if kind == "acquisition" {
		mime = opdsAcqMIME
	}
	startIndex := (page-1)*opdsPageSize + 1
	return fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom"
      xmlns:opds="http://opds-spec.org/2010/catalog"
      xmlns:dc="http://purl.org/dc/terms/"
      xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/">
  <id>urn:librarr:%s</id>
  <title>%s</title>
  <updated>%s</updated>
  <author><name>Librarr</name></author>
  <link rel="self" href="%s" type="%s"/>
  <link rel="start" href="%s" type="%s"/>
  <link rel="search" href="%s" type="%s"/>
  <opensearch:totalResults>%d</opensearch:totalResults>
  <opensearch:itemsPerPage>%d</opensearch:itemsPerPage>
  <opensearch:startIndex>%d</opensearch:startIndex>
`, xmlEscape(feedID), xmlEscape(title), opdsNow(),
		xmlEscape(opdsHref(selfHref, apiKey, base)), mime,
		xmlEscape(opdsHref("/opds/", apiKey, base)), opdsNavMIME,
		xmlEscape(opdsHref("/opds/opensearch.xml", apiKey, base)), opdsOSMIME,
		total, opdsPageSize, startIndex)
}

func opdsNavEntry(entryID, title, content, href, mime string) string {
	return fmt.Sprintf(`  <entry>
    <title>%s</title>
    <id>urn:librarr:%s</id>
    <updated>%s</updated>
    <content type="text">%s</content>
    <link rel="subsection" href="%s" type="%s"/>
  </entry>
`, xmlEscape(title), xmlEscape(entryID), opdsNow(),
		xmlEscape(content), xmlEscape(href), mime)
}

func (s *Server) handleOPDSRoot(w http.ResponseWriter, r *http.Request) {
	totalBooks, _ := s.db.CountItems("ebook")
	totalAudio, _ := s.db.CountItems("audiobook")
	total := totalBooks + totalAudio
	apiKey := opdsLinkKey(s.cfg, r)
	base := opdsBaseURL(r)

	body := opdsFeedOpen("", "Librarr", "navigation", "/opds/", apiKey, base, total, 1)
	body += opdsNavEntry("library", fmt.Sprintf("My Library (%d items)", total),
		"Browse your downloaded books and audiobooks", opdsHref("/opds/books", apiKey, base), opdsAcqMIME)
	body += opdsNavEntry("ebooks", fmt.Sprintf("Ebooks (%d)", totalBooks),
		"Browse ebooks", opdsHref("/opds/books?type=ebook", apiKey, base), opdsAcqMIME)
	body += opdsNavEntry("audiobooks", fmt.Sprintf("Audiobooks (%d)", totalAudio),
		"Browse audiobooks", opdsHref("/opds/books?type=audiobook", apiKey, base), opdsAcqMIME)
	body += opdsNavEntry("search", "Search",
		"Search for new books", opdsHref("/opds/search?q={searchTerms}", apiKey, base), opdsAcqMIME)
	body += "</feed>"

	w.Header().Set("Content-Type", "application/atom+xml; charset=utf-8")
	w.Write([]byte(body))
}

func (s *Server) handleOPDSBooks(w http.ResponseWriter, r *http.Request) {
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	if page < 1 {
		page = 1
	}
	mediaType := r.URL.Query().Get("type")
	offset := (page - 1) * opdsPageSize

	items, _ := s.db.GetItems(mediaType, opdsPageSize, offset)
	total, _ := s.db.CountItems(mediaType)
	apiKey := opdsLinkKey(s.cfg, r)
	base := opdsBaseURL(r)

	selfHref := fmt.Sprintf("/opds/books?page=%d", page)
	if mediaType != "" {
		selfHref += "&type=" + mediaType
	}

	body := opdsFeedOpen("library", "My Library", "acquisition", selfHref, apiKey, base, total, page)

	// Pagination links.
	if page > 1 {
		prevHref := fmt.Sprintf("/opds/books?page=%d", page-1)
		if mediaType != "" {
			prevHref += "&type=" + mediaType
		}
		body += fmt.Sprintf("  <link rel=\"previous\" href=\"%s\" type=\"%s\"/>\n",
			xmlEscape(opdsHref(prevHref, apiKey, base)), opdsAcqMIME)
	}
	if offset+opdsPageSize < total {
		nextHref := fmt.Sprintf("/opds/books?page=%d", page+1)
		if mediaType != "" {
			nextHref += "&type=" + mediaType
		}
		body += fmt.Sprintf("  <link rel=\"next\" href=\"%s\" type=\"%s\"/>\n",
			xmlEscape(opdsHref(nextHref, apiKey, base)), opdsAcqMIME)
	}

	for _, item := range items {
		fmtStr := strings.ToLower(strings.TrimPrefix(item.FileFormat, "."))
		mime := formatMIMEs[fmtStr]
		if mime == "" {
			mime = "application/octet-stream"
		}

		author := item.Author
		if author == "" {
			author = "Unknown Author"
		}

		authorXML := ""
		if item.Author != "" {
			authorXML = fmt.Sprintf("    <author><name>%s</name></author>\n", xmlEscape(author))
		}

		body += fmt.Sprintf(`  <entry>
    <title>%s</title>
    <id>urn:librarr:item:%d</id>
    <updated>%s</updated>
%s    <dc:format>%s</dc:format>
    <link rel="http://opds-spec.org/acquisition"
          href="%s"
          type="%s"/>
  </entry>
`, xmlEscape(item.Title), item.ID,
			item.AddedAt.UTC().Format("2006-01-02T15:04:05Z"),
			authorXML, xmlEscape(mime),
			xmlEscape(opdsHref(fmt.Sprintf("/opds/download/%d", item.ID), apiKey, base)), xmlEscape(mime))
	}

	body += "</feed>"
	w.Header().Set("Content-Type", "application/atom+xml; charset=utf-8")
	w.Write([]byte(body))
}

func (s *Server) handleOPDSSearch(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query().Get("q")
	if query == "" {
		s.handleOPDSRoot(w, r)
		return
	}

	results, _ := s.searchMgr.Search(r.Context(), "main", query)
	apiKey := opdsLinkKey(s.cfg, r)
	base := opdsBaseURL(r)

	body := opdsFeedOpen("search", fmt.Sprintf("Search: %s", query), "acquisition",
		fmt.Sprintf("/opds/search?q=%s", xmlEscape(query)), apiKey, base, len(results), 1)

	for i, r := range results {
		if i >= 50 {
			break
		}
		fmtStr := r.Format
		if fmtStr == "" {
			fmtStr = "epub"
		}
		mime := formatMIMEs[fmtStr]
		if mime == "" {
			mime = "application/epub+zip"
		}

		authorXML := ""
		if r.Author != "" {
			authorXML = fmt.Sprintf("    <author><name>%s</name></author>\n", xmlEscape(r.Author))
		}

		id := r.SourceID
		if id == "" {
			id = r.MD5
		}
		if id == "" {
			id = fmt.Sprintf("search-%d", i)
		}

		body += fmt.Sprintf(`  <entry>
    <title>%s</title>
    <id>urn:librarr:search:%s</id>
    <updated>%s</updated>
%s  </entry>
`, xmlEscape(r.Title), xmlEscape(id), opdsNow(), authorXML)
	}

	body += "</feed>"
	w.Header().Set("Content-Type", "application/atom+xml; charset=utf-8")
	w.Write([]byte(body))
}

func (s *Server) handleOPDSDownload(w http.ResponseWriter, r *http.Request) {
	extendTransferDeadlines(w)
	idStr := r.PathValue("id")
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil {
		http.Error(w, "Invalid ID", http.StatusBadRequest)
		return
	}

	// Find the item.
	items, _ := s.db.GetItems("", 10000, 0)
	for _, item := range items {
		if item.ID == id {
			if item.FilePath == "" {
				http.Error(w, "File not found on disk", http.StatusNotFound)
				return
			}

			// Resolve the real path to prevent path traversal via symlinks or DB tampering.
			realPath, err := filepath.EvalSymlinks(item.FilePath)
			if err != nil {
				http.Error(w, "File not found on disk", http.StatusNotFound)
				return
			}

			// Validate the file is within an allowed directory.
			allowed := false
			for _, dir := range []string{s.cfg.EbookDir, s.cfg.AudiobookDir, s.cfg.MangaDir, s.cfg.IncomingDir, s.cfg.MangaIncomingDir} {
				if dir == "" {
					continue
				}
				absDir, err := filepath.Abs(dir)
				if err != nil {
					continue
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

			if _, err := os.Stat(realPath); os.IsNotExist(err) {
				http.Error(w, "File not found on disk", http.StatusNotFound)
				return
			}

			fmtStr := strings.ToLower(strings.TrimPrefix(filepath.Ext(realPath), "."))
			mime := formatMIMEs[fmtStr]
			if mime == "" {
				mime = "application/octet-stream"
			}

			w.Header().Set("Content-Type", mime)
			w.Header().Set("Content-Disposition",
				fmt.Sprintf("attachment; filename=%q", filepath.Base(realPath)))
			http.ServeFile(w, r, realPath)
			return
		}
	}

	http.Error(w, "Item not found", http.StatusNotFound)
}

func (s *Server) handleOPDSOpenSearch(w http.ResponseWriter, r *http.Request) {
	template := opdsHref("/opds/search?q={searchTerms}", opdsLinkKey(s.cfg, r), opdsBaseURL(r))
	xml := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<OpenSearchDescription xmlns="http://a9.com/-/spec/opensearch/1.1/">
  <ShortName>Librarr</ShortName>
  <Description>Search Librarr for books, audiobooks, and web novels</Description>
  <InputEncoding>UTF-8</InputEncoding>
  <OutputEncoding>UTF-8</OutputEncoding>
  <Url type="application/atom+xml;profile=opds-catalog;kind=acquisition"
       template="%s"/>
</OpenSearchDescription>`, xmlEscape(template))
	w.Header().Set("Content-Type", "application/opensearchdescription+xml; charset=utf-8")
	w.Write([]byte(xml))
}

// opdsLinkKey is the API key to stamp onto OPDS links. Clients that
// authenticated with HTTP Basic resend their credentials on every request, so
// their links stay clean and the key never lands in URLs, logs or Referers.
func opdsLinkKey(cfg *config.Config, r *http.Request) string {
	if method, _ := r.Context().Value(ctxAuthMethod).(string); method == "basic" {
		return ""
	}
	return cfg.APIKey
}
