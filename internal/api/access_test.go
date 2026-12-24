package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/JeremiahM37/librarr/internal/config"
	"github.com/JeremiahM37/librarr/internal/db"
	"github.com/JeremiahM37/librarr/internal/download"
	"github.com/JeremiahM37/librarr/internal/models"
	"github.com/JeremiahM37/librarr/internal/search"
)

// These tests go through Server.Handler(), so they cover the middleware and
// the routing as well as the handlers.

type accessClient struct {
	t       *testing.T
	handler http.Handler
	db      *db.DB
}

func newAccessClient(t *testing.T, cfg *config.Config) *accessClient {
	t.Helper()
	database := newTestDB(t)
	health := search.NewHealthTracker(3, 300)
	qb := download.NewQBittorrentClient(cfg)
	manager := download.NewManager(cfg, database, download.SelectTorrentClient(cfg, qb, nil, nil), nil, nil, nil, nil, health)
	server := NewServer(cfg, database, search.NewManager(cfg, nil, health), manager, qb, nil, nil, nil, nil, nil)
	t.Cleanup(func() { setTrustedProxies(nil) })
	return &accessClient{t: t, handler: server.Handler(), db: database}
}

type reqOption func(*http.Request)

func withSession(token string) reqOption {
	return func(r *http.Request) { r.AddCookie(&http.Cookie{Name: sessionCookieName, Value: token}) }
}
func withHeader(name, value string) reqOption {
	return func(r *http.Request) { r.Header.Add(name, value) }
}
func fromPeer(addr string) reqOption { return func(r *http.Request) { r.RemoteAddr = addr } }

func (c *accessClient) do(method, path string, body any, opts ...reqOption) *httptest.ResponseRecorder {
	c.t.Helper()
	encoded := ""
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			c.t.Fatal(err)
		}
		encoded = string(b)
	}
	req := httptest.NewRequest(method, path, strings.NewReader(encoded))
	for _, opt := range opts {
		opt(req)
	}
	rr := httptest.NewRecorder()
	c.handler.ServeHTTP(rr, req)
	return rr
}

func (c *accessClient) want(status int, rr *httptest.ResponseRecorder) *httptest.ResponseRecorder {
	c.t.Helper()
	if rr.Code != status {
		c.t.Fatalf("status = %d, want %d; body: %s", rr.Code, status, rr.Body.String())
	}
	return rr
}

func (c *accessClient) login(username, password string) string {
	c.t.Helper()
	rr := c.want(http.StatusOK, c.do("POST", "/api/login", credentials(username, password)))
	var resp struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil || resp.Token == "" {
		c.t.Fatalf("login %s: no token in %s", username, rr.Body.String())
	}
	return resp.Token
}

func credentials(username, password string) map[string]string {
	return map[string]string{"username": username, "password": password}
}

const goodPassword = "correct horse battery"

// --- First account on a protected instance ---

func TestRegister_FirstUserOnProtectedInstance(t *testing.T) {
	configs := map[string]*config.Config{
		"password": {AuthUsername: "owner", AuthPassword: "owner-password"},
		"api key":  {APIKey: "the-key"},
		"both":     {AuthUsername: "owner", AuthPassword: "owner-password", APIKey: "the-key"},
	}
	for name, cfg := range configs {
		t.Run(name, func(t *testing.T) {
			c := newAccessClient(t, cfg)
			stranger := credentials("stranger", goodPassword)

			c.want(http.StatusForbidden, c.do("POST", "/api/register", stranger))
			c.want(http.StatusForbidden, c.do("POST", "/api/register", stranger, withHeader("X-Api-Key", "wrong")))
			c.want(http.StatusForbidden, c.do("POST", "/api/register", stranger, withSession("not-a-session")))
			if n, _ := c.db.CountUsers(); n != 0 {
				t.Fatalf("user count = %d, want 0", n)
			}
			var status map[string]any
			_ = json.Unmarshal(c.do("GET", "/api/auth/status", nil).Body.Bytes(), &status)
			if status["setup_required"] != false {
				t.Errorf("setup_required = %v, want false", status["setup_required"])
			}

			// The operator can still move to multi-user mode.
			var proof reqOption
			if cfg.HasAuth() {
				proof = withSession(c.login("owner", "owner-password"))
			} else {
				proof = withHeader("X-Api-Key", "the-key")
			}
			c.want(http.StatusCreated, c.do("POST", "/api/register", credentials("owner2", goodPassword), proof))
			c.want(http.StatusOK, c.do("GET", "/api/settings", nil, withSession(c.login("owner2", goodPassword))))
			if cfg.HasAuth() {
				// AUTH_USERNAME is retired, and with it the session it opened.
				c.want(http.StatusUnauthorized, c.do("GET", "/api/settings", nil, proof))
			}
		})
	}
}

func TestRegister_FirstUserOnOpenInstance(t *testing.T) {
	c := newAccessClient(t, &config.Config{})
	var status map[string]any
	_ = json.Unmarshal(c.do("GET", "/api/auth/status", nil).Body.Bytes(), &status)
	if status["setup_required"] != true {
		t.Errorf("setup_required = %v, want true", status["setup_required"])
	}
	c.want(http.StatusCreated, c.do("POST", "/api/register", credentials("first", goodPassword)))
	// Only once.
	c.want(http.StatusForbidden, c.do("POST", "/api/register", credentials("second", goodPassword)))
}

// The Add user button sends the admin's session to /api/register.
func TestRegister_AdminAddsUserWithoutInvite(t *testing.T) {
	c := newAccessClient(t, &config.Config{})
	seedLocalUser(t, c.db, "admin", "admin")
	seedLocalUser(t, c.db, "reader", "user")

	c.want(http.StatusCreated, c.do("POST", "/api/register", credentials("added", goodPassword), withSession(c.login("admin", "password"))))
	c.want(http.StatusForbidden, c.do("POST", "/api/register", credentials("sneaky", goodPassword), withSession(c.login("reader", "password"))))
	if user, err := c.db.GetUserByUsername("added"); err != nil || user.Role != "user" {
		t.Fatalf("added user = %+v, err %v; want role user", user, err)
	}
}

// --- Sessions end with the access they were opened with ---

func TestSessionsRevoked(t *testing.T) {
	setup := func(t *testing.T) (c *accessClient, id int64, admin, target string) {
		c = newAccessClient(t, &config.Config{})
		seedLocalUser(t, c.db, "root", "admin")
		id = seedLocalUser(t, c.db, "bob", "admin")
		admin, target = c.login("root", "password"), c.login("bob", "password")
		c.want(http.StatusOK, c.do("GET", "/api/settings", nil, withSession(target)))
		return c, id, admin, target
	}
	path := func(id int64) string { return fmt.Sprintf("/api/users/%d", id) }

	t.Run("deleted", func(t *testing.T) {
		c, id, admin, target := setup(t)
		c.want(http.StatusOK, c.do("DELETE", path(id), nil, withSession(admin)))
		c.want(http.StatusUnauthorized, c.do("GET", "/api/library", nil, withSession(target)))
		c.want(http.StatusOK, c.do("GET", "/api/settings", nil, withSession(admin)))
	})
	t.Run("demoted", func(t *testing.T) {
		c, id, admin, target := setup(t)
		c.want(http.StatusOK, c.do("PATCH", path(id), map[string]string{"role": "user"}, withSession(admin)))
		c.want(http.StatusUnauthorized, c.do("GET", "/api/settings", nil, withSession(target)))
		c.want(http.StatusForbidden, c.do("GET", "/api/settings", nil, withSession(c.login("bob", "password"))))
	})
	t.Run("same role keeps session", func(t *testing.T) {
		c, id, admin, target := setup(t)
		c.want(http.StatusOK, c.do("PATCH", path(id), map[string]string{"role": "admin"}, withSession(admin)))
		c.want(http.StatusOK, c.do("GET", "/api/settings", nil, withSession(target)))
	})
	t.Run("password reset by admin", func(t *testing.T) {
		c, id, admin, target := setup(t)
		c.want(http.StatusOK, c.do("PATCH", path(id), map[string]string{"password": goodPassword}, withSession(admin)))
		c.want(http.StatusUnauthorized, c.do("GET", "/api/library", nil, withSession(target)))
		c.want(http.StatusOK, c.do("GET", "/api/library", nil, withSession(admin)))
	})
	t.Run("own password change keeps this session only", func(t *testing.T) {
		c, _, _, target := setup(t)
		other := c.login("bob", "password")
		body := map[string]string{"current_password": "password", "new_password": goodPassword}
		c.want(http.StatusOK, c.do("POST", "/api/me/password", body, withSession(target)))
		c.want(http.StatusOK, c.do("GET", "/api/library", nil, withSession(target)))
		c.want(http.StatusUnauthorized, c.do("GET", "/api/library", nil, withSession(other)))
	})
}

// --- Login rate limit ---

func TestLoginRateLimit(t *testing.T) {
	const limit = 20
	attempts := func(t *testing.T, trusted []string, opts func(i int) []reqOption) (blocked int) {
		c := newAccessClient(t, &config.Config{AuthUsername: "owner", AuthPassword: "x", RateLimitEnabled: true, TrustedProxies: trusted})
		for i := range limit + 5 {
			if c.do("POST", "/api/login", credentials("owner", "guess"), opts(i)...).Code == http.StatusTooManyRequests {
				blocked++
			}
		}
		return blocked
	}
	forged := func(i int) reqOption { return withHeader("X-Forwarded-For", fmt.Sprintf("203.0.113.%d", i)) }

	if got := attempts(t, nil, func(i int) []reqOption { return []reqOption{forged(i)} }); got != 5 {
		t.Errorf("forged X-Forwarded-For: %d attempts blocked, want 5", got)
	}
	if got := attempts(t, nil, func(i int) []reqOption {
		return []reqOption{fromPeer(fmt.Sprintf("192.0.2.1:%d", 40000+i))}
	}); got != 5 {
		t.Errorf("new connection each time: %d attempts blocked, want 5", got)
	}
	// Behind a configured proxy the forwarded clients are told apart, and a
	// value the client sent itself does not count.
	trusted := []string{"192.0.2.1"}
	if got := attempts(t, trusted, func(i int) []reqOption { return []reqOption{forged(i)} }); got != 0 {
		t.Errorf("separate clients behind a trusted proxy: %d attempts blocked, want 0", got)
	}
	if got := attempts(t, trusted, func(i int) []reqOption {
		return []reqOption{forged(i), withHeader("X-Forwarded-For", "198.51.100.7")}
	}); got != 5 {
		t.Errorf("one client behind a trusted proxy: %d attempts blocked, want 5", got)
	}
}

func TestRateLimit_ForwardedAddressesShareAPeerCap(t *testing.T) {
	rl := NewRateLimiter(60, map[string]int{"api": 2, "peer": 5})
	handler := RateLimitMiddleware(rl, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	allowed := 0
	for i := range 10 {
		req := httptest.NewRequest("GET", "/api/library", nil)
		req.Header.Set("X-Forwarded-For", fmt.Sprintf("203.0.113.%d", i))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		if rr.Code == http.StatusOK {
			allowed++
		}
	}
	if allowed != 5 {
		t.Errorf("%d requests allowed, want the peer cap of 5", allowed)
	}
}

// --- Request export ---

func TestExportRequests_OwnOnlyForUsers(t *testing.T) {
	c := newAccessClient(t, &config.Config{})
	adminID := seedLocalUser(t, c.db, "root", "admin")
	aliceID := seedLocalUser(t, c.db, "alice", "user")
	seedLocalUser(t, c.db, "bob", "user")
	for id, owner := range map[string]int64{"r-admin": adminID, "r-alice": aliceID} {
		if err := c.db.CreateRequest(&models.Request{ID: id, UserID: owner, Title: "Title " + id, Status: "pending"}); err != nil {
			t.Fatal(err)
		}
	}
	for user, want := range map[string][]string{"root": {"r-admin", "r-alice"}, "alice": {"r-alice"}, "bob": nil} {
		body := c.want(http.StatusOK, c.do("GET", "/api/export/requests", nil, withSession(c.login(user, "password")))).Body.String()
		if strings.Count(body, `"title"`) != len(want) {
			t.Errorf("%s: want %d requests, got %s", user, len(want), body)
		}
		for _, id := range want {
			if !strings.Contains(body, "Title "+id) {
				t.Errorf("%s: %s missing from %s", user, id, body)
			}
		}
	}
}

// --- Deleting torrents ---

func TestDeleteTorrent_OnlyLibrarrTorrents(t *testing.T) {
	const ours, manga, theirs = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "cccccccccccccccccccccccccccccccccccccccc"
	var deleted []string
	qb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		switch r.URL.Path {
		case "/api/v2/auth/login":
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: "x"})
			fmt.Fprint(w, "Ok.")
		case "/api/v2/torrents/info":
			byCategory := map[string]string{"librarr": ours, "manga": manga, "tv": theirs}
			hash, ok := byCategory[r.Form.Get("category")]
			if !ok {
				fmt.Fprint(w, "[]")
				return
			}
			_ = json.NewEncoder(w).Encode([]map[string]any{{"hash": hash, "name": "n", "state": "downloading"}})
		case "/api/v2/torrents/delete":
			deleted = append(deleted, r.Form.Get("hashes")+" "+r.Form.Get("deleteFiles"))
		}
	}))
	defer qb.Close()

	c := newAccessClient(t, &config.Config{
		QBUrl: qb.URL, QBUser: "u", QBPass: "p",
		QBCategory: "librarr", QBAudiobookCategory: "audiobooks", QBMangaCategory: "manga",
	})
	seedLocalUser(t, c.db, "reader", "user")
	session := withSession(c.login("reader", "password"))

	for _, hash := range []string{"all", "ALL", ours + "|" + theirs, theirs, "nonsense"} {
		c.want(http.StatusNotFound, c.do("DELETE", "/api/downloads/torrent/"+url.PathEscape(hash), nil, session))
	}
	if len(deleted) != 0 {
		t.Fatalf("qBittorrent was asked to delete %q", deleted)
	}
	c.want(http.StatusOK, c.do("DELETE", "/api/downloads/torrent/"+ours, nil, session))
	c.want(http.StatusOK, c.do("DELETE", "/api/downloads/torrent/"+strings.ToUpper(manga), nil, session))
	if want := []string{ours + " true", manga + " true"}; fmt.Sprint(deleted) != fmt.Sprint(want) {
		t.Fatalf("deleted %q, want %q", deleted, want)
	}
}

// --- CORS ---

func TestCORS_OriginMustMatchWholeHost(t *testing.T) {
	c := newAccessClient(t, &config.Config{})
	for origin, allowed := range map[string]bool{
		"https://books.example.com":                  true,
		"http://BOOKS.example.com":                   true,
		"https://books.example.com.attacker.example": false,
		"https://attacker.example/books.example.com": false,
		"https://books.example.com:8443":             false,
		"null":                                       false,
	} {
		rr := c.do("GET", "/api/health", nil, withHeader("Origin", origin), func(r *http.Request) { r.Host = "books.example.com" })
		if got := rr.Header().Get("Access-Control-Allow-Credentials") == "true"; got != allowed {
			t.Errorf("origin %s: credentials allowed = %v, want %v", origin, got, allowed)
		}
	}
}
