package download

import (
	"net/url"
	"testing"
)

func TestStandardEbooksRefresh(t *testing.T) {
	current, err := url.Parse("https://example.org/ebooks/a/b/downloads/a_b.epub")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ target, want string }{
		{current.Path + "?download-token=abc", current.String() + "?download-token=abc"},
		{"https://other.test" + current.Path + "?download-token=abc", ""},
		{"/other.epub?download-token=abc", ""},
		{current.Path, ""},
	} {
		body := `<meta http-equiv="refresh" content="0; url=` + tc.target + `" />`
		if got := standardEbooksRefresh(current, body); got != tc.want {
			t.Errorf("refresh %q returned %q, want %q", tc.target, got, tc.want)
		}
	}
}
