package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"github.com/JeremiahM37/librarr/internal/models"
)

type libPage struct {
	Items  []map[string]any `json:"items"`
	Total  int              `json:"total"`
	Limit  int              `json:"limit"`
	Offset int              `json:"offset"`
	Page   int              `json:"page"`
	Pages  int              `json:"pages"`
}

func (e *uploadEnv) libPage(url string) libPage {
	e.t.Helper()
	rr := e.do("GET", url, nil, "", true)
	if rr.Code != http.StatusOK {
		e.t.Fatalf("GET %s = %d: %s", url, rr.Code, rr.Body.String())
	}
	var p libPage
	if err := json.Unmarshal(rr.Body.Bytes(), &p); err != nil {
		e.t.Fatalf("GET %s: %v: %s", url, err, rr.Body.String())
	}
	return p
}

// seedLibrary adds 120 ebooks ("Book 001" to "Book 120", authors alternating)
// and 3 audiobooks, all in the same second: the order between pages must not
// depend on timestamps.
func seedLibrary(e *uploadEnv) {
	e.t.Helper()
	for i := 1; i <= 120; i++ {
		author := "Author A"
		if i%2 == 1 {
			author = "Author B"
		}
		if _, err := e.db.AddItem(&models.LibraryItem{Title: fmt.Sprintf("Book %03d", i), Author: author, FilePath: fmt.Sprintf("/lib/ebooks/b%03d.epub", i), MediaType: "ebook", FileFormat: "epub"}); err != nil {
			e.t.Fatal(err)
		}
	}
	for i := 1; i <= 3; i++ {
		if _, err := e.db.AddItem(&models.LibraryItem{Title: fmt.Sprintf("Audio %d", i), Author: "Narrator", FilePath: fmt.Sprintf("/lib/audio/a%d.m4b", i), MediaType: "audiobook", FileFormat: "m4b"}); err != nil {
			e.t.Fatal(err)
		}
	}
}

func TestLibraryPagesCoverEverythingOnce(t *testing.T) {
	e := newUploadEnv(t)
	seedLibrary(e)

	first := e.libPage("/api/library?page=1")
	if first.Total != 120 || first.Pages != 3 || first.Page != 1 || first.Limit != 50 || len(first.Items) != 50 {
		t.Fatalf("page 1: total=%d pages=%d page=%d limit=%d items=%d", first.Total, first.Pages, first.Page, first.Limit, len(first.Items))
	}
	seen := map[float64]bool{}
	for page, want := range map[int]int{1: 50, 2: 50, 3: 20} {
		p := e.libPage(fmt.Sprintf("/api/library?page=%d", page))
		if len(p.Items) != want || p.Page != page {
			t.Fatalf("page %d: %d items (want %d), page=%d", page, len(p.Items), want, p.Page)
		}
		for _, it := range p.Items {
			id := it["id"].(float64)
			if seen[id] {
				t.Fatalf("item %v appears on two pages", id)
			}
			seen[id] = true
			if it["media_type"] != "ebook" {
				t.Errorf("an ebook page contains a %v", it["media_type"])
			}
		}
	}
	if len(seen) != 120 {
		t.Fatalf("the three pages hold %d distinct books, want 120", len(seen))
	}
	// newest first: the last book added leads page 1
	if first.Items[0]["title"] != "Book 120" {
		t.Errorf("first item = %v, want the newest (Book 120)", first.Items[0]["title"])
	}
	// past the end: empty, but the totals stay true so the UI can step back
	if p := e.libPage("/api/library?page=4"); len(p.Items) != 0 || p.Total != 120 || p.Pages != 3 {
		t.Errorf("page 4: %d items, total %d, pages %d", len(p.Items), p.Total, p.Pages)
	}
}

func TestLibraryOffsetStillWorksAndLimitIsHonoured(t *testing.T) {
	e := newUploadEnv(t)
	seedLibrary(e)
	byPage, byOffset := e.libPage("/api/library?page=2"), e.libPage("/api/library?offset=50&limit=50")
	if len(byOffset.Items) != 50 || byOffset.Page != 2 || byOffset.Offset != 50 {
		t.Fatalf("offset style: %d items, page %d, offset %d", len(byOffset.Items), byOffset.Page, byOffset.Offset)
	}
	for i := range byPage.Items {
		if byPage.Items[i]["id"] != byOffset.Items[i]["id"] {
			t.Fatalf("offset=50 and page=2 disagree at %d", i)
		}
	}
	if p := e.libPage("/api/library?page=2&limit=25"); len(p.Items) != 25 || p.Pages != 5 || p.Offset != 25 {
		t.Errorf("limit=25: %d items, pages %d, offset %d", len(p.Items), p.Pages, p.Offset)
	}
	if p := e.libPage("/api/library?limit=500"); p.Limit != 500 || len(p.Items) != 120 || p.Pages != 1 {
		t.Errorf("limit=500: limit %d, %d items, %d pages", p.Limit, len(p.Items), p.Pages)
	}
	// an absurd limit never produces an absurd page (out-of-range values fall back to the default)
	if p := e.libPage("/api/library?limit=100000"); p.Limit > 500 || len(p.Items) > 500 {
		t.Errorf("limit=100000 gave limit %d with %d items", p.Limit, len(p.Items))
	}
	for _, junk := range []string{"page=abc", "page=-3", "page=0", "limit=abc", "offset=-5"} {
		if p := e.libPage("/api/library?" + junk); p.Page != 1 || len(p.Items) == 0 {
			t.Errorf("%s: page %d with %d items, want page 1", junk, p.Page, len(p.Items))
		}
	}
}

func TestLibraryFilterMatchesTitleAndAuthorOnly(t *testing.T) {
	e := newUploadEnv(t)
	seedLibrary(e)
	// the text "book 07" is in Book 070 to Book 079, not in Book 007
	if p := e.libPage("/api/library?q=book%2007"); p.Total != 10 || len(p.Items) != 10 || p.Pages != 1 {
		t.Errorf("q=book 07: total %d, items %d, pages %d (want 10)", p.Total, len(p.Items), p.Pages)
	}
	// author, case-insensitive, and paged: 60 books by Author B
	b := e.libPage("/api/library?q=AUTHOR%20b&page=2")
	if b.Total != 60 || b.Pages != 2 || len(b.Items) != 10 {
		t.Errorf("q=AUTHOR b page 2: total %d, pages %d, items %d (want 60, 2, 10)", b.Total, b.Pages, len(b.Items))
	}
	for _, it := range b.Items {
		if it["author"] != "Author B" {
			t.Errorf("a filtered page holds %v by %v", it["title"], it["author"])
		}
	}
	// % and _ are plain characters, not wildcards
	for _, q := range []string{"%25", "_", "%25%25", "B_ok"} {
		if p := e.libPage("/api/library?q=" + q); p.Total != 0 || len(p.Items) != 0 {
			t.Errorf("q=%s matched %d items; it is not a wildcard", q, p.Total)
		}
	}
	// a quote or a SQL fragment is just text
	if p := e.libPage("/api/library?q=%27%20OR%201%3D1%20--"); p.Total != 0 {
		t.Errorf("an injection-shaped filter matched %d items", p.Total)
	}
	// blank means no filter; the filter stays within its media type
	if p := e.libPage("/api/library?q=%20%20"); p.Total != 120 {
		t.Errorf("a blank filter should list everything, got %d", p.Total)
	}
	if p := e.libPage("/api/library?q=audio"); p.Total != 0 {
		t.Errorf("an ebook filter found %d audiobooks", p.Total)
	}
}

func TestAudiobookLibraryPagesAndFiltersToo(t *testing.T) {
	e := newUploadEnv(t)
	seedLibrary(e)
	if p := e.libPage("/api/library/audiobooks"); p.Total != 3 || p.Pages != 1 || len(p.Items) != 3 {
		t.Fatalf("audiobooks: total %d, pages %d, items %d", p.Total, p.Pages, len(p.Items))
	}
	if p := e.libPage("/api/library/audiobooks?q=audio%202"); p.Total != 1 || p.Items[0]["title"] != "Audio 2" {
		t.Errorf("audiobook filter: %+v", p)
	}
	if p := e.libPage("/api/library/audiobooks?page=2"); len(p.Items) != 0 || p.Total != 3 {
		t.Errorf("audiobooks page 2: %d items, total %d", len(p.Items), p.Total)
	}
	if p := e.libPage("/api/library"); p.Total != 120 {
		t.Errorf("ebooks total %d; audiobooks must not count", p.Total)
	}
}

func TestEmptyLibraryAnswersCleanly(t *testing.T) {
	e := newUploadEnv(t)
	if p := e.libPage("/api/library"); p.Total != 0 || p.Pages != 0 || p.Items == nil || len(p.Items) != 0 {
		t.Errorf("empty library: %+v", p)
	}
}
