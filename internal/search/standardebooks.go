package search

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/PuerkitoBio/goquery"

	"github.com/JeremiahM37/librarr/internal/config"
	"github.com/JeremiahM37/librarr/internal/models"
)

// StandardEbooks searches the Standard Ebooks public catalog.
type StandardEbooks struct {
	cfg    *config.Config
	client *http.Client
}

func NewStandardEbooks(cfg *config.Config, client *http.Client) *StandardEbooks {
	return &StandardEbooks{cfg: cfg, client: client}
}

func (s *StandardEbooks) Name() string         { return "standardebooks" }
func (s *StandardEbooks) Label() string        { return "Standard Ebooks" }
func (s *StandardEbooks) Enabled() bool        { return true }
func (s *StandardEbooks) SearchTab() string    { return "main" }
func (s *StandardEbooks) DownloadType() string { return "direct" }

func (s *StandardEbooks) Search(ctx context.Context, query string) ([]models.SearchResult, error) {
	// The OPDS feed requires a Patrons Circle login.
	base := strings.TrimRight(s.cfg.Sources.StandardEbooks.URL, "/")
	u := base + "/ebooks?query=" + url.QueryEscape(query)
	req, err := http.NewRequestWithContext(ctx, "GET", u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (compatible; Librarr/2.0)")

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("Standard Ebooks HTTP %d", resp.StatusCode)
	}

	doc, err := goquery.NewDocumentFromReader(resp.Body)
	if err != nil {
		return nil, err
	}
	qWords := extractWords(strings.ToLower(query))
	var results []models.SearchResult
	doc.Find(`li[typeof="schema:Book"]`).EachWithBreak(func(_ int, book *goquery.Selection) bool {
		path, ok := strings.CutPrefix(book.AttrOr("about", ""), "/ebooks/")
		title := strings.TrimSpace(book.Find(`p:not(.author) > a > [property="schema:name"]`).First().Text())
		if !ok || !strings.Contains(path, "/") || title == "" {
			return true
		}
		author := strings.TrimSpace(book.Find(`[property="schema:author"] [property="schema:name"]`).First().Text())
		coverURL := book.Find("img").AttrOr("src", "")
		if strings.HasPrefix(coverURL, "/") {
			coverURL = base + coverURL
		}

		// Relevance check: query words must overlap with title+author.
		combined := strings.ToLower(title + " " + author)
		combinedWords := extractWords(combined)
		overlap := 0
		for w := range qWords {
			if combinedWords[w] {
				overlap++
			}
		}
		if len(qWords) > 0 && overlap == 0 {
			return true
		}
		epubURL := fmt.Sprintf("%s/ebooks/%s/downloads/%s.epub",
			base, path, strings.ReplaceAll(path, "/", "_"))

		results = append(results, models.SearchResult{
			Source:      "standardebooks",
			Title:       title,
			Author:      author,
			SizeHuman:   "~1 MB",
			CoverURL:    coverURL,
			SourceID:    fmt.Sprintf("standardebooks-%s", path),
			EpubURL:     epubURL,
			DownloadURL: epubURL,
			Format:      "epub",
		})
		return len(results) < 15
	})

	return results, nil
}
