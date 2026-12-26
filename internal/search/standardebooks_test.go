package search

import (
	"net/http"
	"testing"
)

func TestStandardEbooksCatalog(t *testing.T) {
	srv := newRecordingServer(t, http.StatusOK, `<ol>
 <li typeof="schema:Book" about="/ebooks/other/book"><p><a><span property="schema:name">Unrelated</span></a></p></li>
 <li typeof="schema:Book" about="/ebooks/jane-austen/pride-and-prejudice">
 <div><a><picture><img src="/images/covers/pride.jpg"></picture></a></div>
 <p><a property="schema:url"><span property="schema:name">Pride &amp; Prejudice</span></a></p>
 <p class="author" property="schema:author"><a><span property="schema:name">Jane Austen</span></a></p>
 </li></ol>`)
	cfg := configWithRegistry(t)
	cfg.Sources.StandardEbooks.URL = srv.URL + "/"
	results, err := NewStandardEbooks(cfg, srv.Client()).Search(t.Context(), "Pride & Prejudice")
	if err != nil {
		t.Fatal(err)
	}
	if got := srv.requestURIs()[0]; got != "/ebooks?query=Pride+%26+Prejudice" {
		t.Fatalf("unexpected request %q", got)
	}
	if len(results) != 1 {
		t.Fatalf("expected one matching book, got %d", len(results))
	}
	book := results[0]
	want := srv.URL + "/ebooks/jane-austen/pride-and-prejudice/downloads/jane-austen_pride-and-prejudice.epub"
	if book.Title != "Pride & Prejudice" || book.Author != "Jane Austen" || book.SourceID != "standardebooks-jane-austen/pride-and-prejudice" ||
		book.CoverURL != srv.URL+"/images/covers/pride.jpg" || book.DownloadURL != want || book.EpubURL != want {
		t.Errorf("unexpected book: %+v", book)
	}
}
