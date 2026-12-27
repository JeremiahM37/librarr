package api

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/JeremiahM37/librarr/internal/config"
	"github.com/JeremiahM37/librarr/internal/db"
)

func newHardeningDB(t *testing.T) *db.DB {
	t.Helper()
	d, err := db.New(filepath.Join(t.TempDir(), "h.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

func okHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		role, _ := r.Context().Value(ctxUserRole).(string)
		w.Header().Set("X-Role", role)
		w.WriteHeader(http.StatusOK)
	})
}

func doReq(h http.Handler, method, path, remote string, hdr map[string]string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, nil)
	r.RemoteAddr = remote
	for k, v := range hdr {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestOpenAccessModes(t *testing.T) {
	t.Cleanup(func() { setTrustedProxies(nil) })
	setTrustedProxies(nil)
	database := newHardeningDB(t)

	cases := []struct {
		name   string
		mode   string
		remote string
		hdr    map[string]string
		want   int
	}{
		{"lan: loopback ok", "lan", "127.0.0.1:1", nil, 200},
		{"lan: private ok", "lan", "192.168.1.20:1", nil, 200},
		{"lan: public refused", "lan", "203.0.113.5:1", nil, 401},
		{"lan: private peer relaying via unknown proxy refused", "lan", "172.18.0.2:1", map[string]string{"X-Forwarded-For": "203.0.113.5"}, 401},
		{"always: public ok", "always", "203.0.113.5:1", nil, 200},
		{"zero value behaves as always", "", "203.0.113.5:1", nil, 200},
		{"never: loopback refused", "never", "127.0.0.1:1", nil, 401},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := authMiddleware(&config.Config{OpenAccess: tc.mode}, database, NewSessionStore(), okHandler())
			if got := doReq(h, "GET", "/api/settings", tc.remote, tc.hdr).Code; got != tc.want {
				t.Fatalf("got %d, want %d", got, tc.want)
			}
		})
	}

	t.Run("refused callers can still reach setup endpoints", func(t *testing.T) {
		h := authMiddleware(&config.Config{OpenAccess: "lan"}, database, NewSessionStore(), okHandler())
		for _, p := range []string{"/api/auth/status", "/api/register", "/readyz", "/"} {
			if got := doReq(h, "GET", p, "203.0.113.5:1", nil).Code; got != 200 {
				t.Errorf("%s: got %d, want 200", p, got)
			}
		}
	})

	t.Run("trusted proxy forwarding a LAN client is allowed", func(t *testing.T) {
		setTrustedProxies([]string{"172.18.0.0/16"})
		h := authMiddleware(&config.Config{OpenAccess: "lan"}, database, NewSessionStore(), okHandler())
		if got := doReq(h, "GET", "/api/settings", "172.18.0.2:1", map[string]string{"X-Forwarded-For": "192.168.1.9"}).Code; got != 200 {
			t.Fatalf("LAN client via trusted proxy: got %d", got)
		}
		if got := doReq(h, "GET", "/api/settings", "172.18.0.2:1", map[string]string{"X-Forwarded-For": "203.0.113.5"}).Code; got != 401 {
			t.Fatalf("public client via trusted proxy: got %d", got)
		}
	})
}

func TestFirstUserSetupGuard(t *testing.T) {
	t.Cleanup(func() { setTrustedProxies(nil) })
	setTrustedProxies(nil)
	register := func(cfg *config.Config, remote string, hdr map[string]string) int {
		d := newHardeningDB(t)
		h := handleRegister(cfg, d, NewSessionStore())
		r := httptest.NewRequest("POST", "/api/register", strings.NewReader(`{"username":"admin1","password":"correct-horse"}`))
		r.RemoteAddr = remote
		for k, v := range hdr {
			r.Header.Set(k, v)
		}
		w := httptest.NewRecorder()
		h(w, r)
		return w.Code
	}

	if got := register(&config.Config{OpenAccess: "lan"}, "192.168.1.5:1", nil); got != http.StatusCreated {
		t.Errorf("LAN first-run: got %d", got)
	}
	if got := register(&config.Config{OpenAccess: "lan"}, "203.0.113.5:1", nil); got != http.StatusForbidden {
		t.Errorf("public first-run must be refused: got %d", got)
	}
	// With an API key configured and no users, a stranger must not claim admin.
	withKey := &config.Config{OpenAccess: "always", APIKey: "k3y"}
	if got := register(withKey, "192.168.1.5:1", nil); got != http.StatusForbidden {
		t.Errorf("API-key instance, no key: got %d", got)
	}
	if got := register(withKey, "192.168.1.5:1", map[string]string{"X-Api-Key": "k3y"}); got != http.StatusCreated {
		t.Errorf("API-key instance, with key: got %d", got)
	}
}

func TestOPDSBasicAuth(t *testing.T) {
	database := newHardeningDB(t)
	hash, _ := hashPassword("s3cret-pw")
	if _, err := database.CreateUser("reader", hash, "user"); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{APIKey: "apikey123"}
	h := authMiddleware(cfg, database, NewSessionStore(), okHandler())
	basic := func(u, p string) map[string]string {
		return map[string]string{"Authorization": "Basic " + base64.StdEncoding.EncodeToString([]byte(u+":"+p))}
	}

	if w := doReq(h, "GET", "/opds/books", "10.0.0.5:1", basic("reader", "s3cret-pw")); w.Code != 200 {
		t.Errorf("valid user: %d", w.Code)
	}
	if w := doReq(h, "GET", "/opds/books", "10.0.0.5:1", basic("anyone", "apikey123")); w.Code != 200 {
		t.Errorf("api key as password: %d", w.Code)
	}
	w := doReq(h, "GET", "/opds/books", "10.0.0.5:1", basic("reader", "wrong"))
	if w.Code != 401 || !strings.Contains(w.Header().Get("WWW-Authenticate"), "Basic") {
		t.Errorf("wrong password: %d, challenge %q", w.Code, w.Header().Get("WWW-Authenticate"))
	}
	if w := doReq(h, "GET", "/opds/books", "10.0.0.5:1", nil); w.Code != 401 || w.Header().Get("WWW-Authenticate") == "" {
		t.Errorf("no creds should challenge: %d", w.Code)
	}
	// Basic must not unlock the JSON API.
	if w := doReq(h, "GET", "/api/library", "10.0.0.5:1", basic("reader", "s3cret-pw")); w.Code != 401 {
		t.Errorf("Basic on /api: %d", w.Code)
	}
	// Users with 2FA can't use Basic (it would bypass the second factor).
	u, _ := database.GetUserByUsername("reader")
	if err := database.SetTOTPSecret(u.ID, "JBSWY3DPEHPK3PXP"); err != nil {
		t.Fatal(err)
	}
	if err := database.EnableTOTP(u.ID); err != nil {
		t.Fatal(err)
	}
	if w := doReq(h, "GET", "/opds/books", "10.0.0.5:1", basic("reader", "s3cret-pw")); w.Code != 401 {
		t.Errorf("2FA user via Basic: %d", w.Code)
	}
}

func TestOPDSLinkKeyOmittedForBasic(t *testing.T) {
	cfg := &config.Config{APIKey: "apikey123"}
	r := httptest.NewRequest("GET", "/opds/", nil)
	if got := opdsLinkKey(cfg, r); got != "apikey123" {
		t.Fatalf("default should stamp key, got %q", got)
	}
	r = r.WithContext(context.WithValue(r.Context(), ctxAuthMethod, "basic"))
	if got := opdsLinkKey(cfg, r); got != "" {
		t.Fatalf("basic-authenticated client must not get the key in links, got %q", got)
	}
}

func TestTOTPAndRegisterUseLoginBucket(t *testing.T) {
	rl := NewRateLimiter(60, map[string]int{"login": 2, "api": 300, "default": 600})
	for _, p := range []string{"/api/login", "/api/login/totp", "/api/register"} {
		if got := rl.ruleForPath(p); got != "login" {
			t.Errorf("%s -> %q, want login", p, got)
		}
	}
}

func TestBasicAuthHeaderUsesLoginBucket(t *testing.T) {
	setTrustedProxies(nil)
	rl := NewRateLimiter(60, map[string]int{"login": 2, "default": 600})
	h := RateLimitMiddleware(rl, okHandler())
	hdr := map[string]string{"Authorization": "Basic " + base64.StdEncoding.EncodeToString([]byte("u:p"))}
	var last int
	for i := 0; i < 4; i++ {
		last = doReq(h, "GET", "/opds/books", "10.0.0.5:1", hdr).Code
	}
	if last != http.StatusTooManyRequests {
		t.Fatalf("Basic guessing should be limited, got %d", last)
	}
}

func TestPersistentSessionsSurviveRestart(t *testing.T) {
	database := newHardeningDB(t)
	s1 := NewPersistentSessionStore(database)
	token, err := s1.Create(7, "alice", "admin")
	if err != nil {
		t.Fatal(err)
	}

	s2 := NewPersistentSessionStore(database) // "restart"
	data, ok := s2.Get(token)
	if !ok || data.Username != "alice" || data.Role != "admin" || data.UserID != 7 {
		t.Fatalf("session not restored: %+v ok=%v", data, ok)
	}
	// Only a hash is stored, never the cookie value.
	stored, _ := database.LoadSessions()
	for _, st := range stored {
		if st.TokenHash == token {
			t.Fatal("raw token persisted")
		}
	}
	s2.Delete(token)
	s3 := NewPersistentSessionStore(database)
	if _, ok := s3.Get(token); ok {
		t.Fatal("deleted session came back after restart")
	}
}

func TestHSTSOnlyOverHTTPS(t *testing.T) {
	t.Cleanup(func() { setTrustedProxies(nil) })
	s := &Server{cfg: &config.Config{}}
	h := s.securityHeadersMiddleware(okHandler())

	setTrustedProxies(nil)
	if v := doReq(h, "GET", "/", "10.0.0.5:1", map[string]string{"X-Forwarded-Proto": "https"}).Header().Get("Strict-Transport-Security"); v != "" {
		t.Errorf("spoofed proto must not trigger HSTS, got %q", v)
	}
	setTrustedProxies([]string{"10.0.0.0/8"})
	if v := doReq(h, "GET", "/", "10.0.0.5:1", map[string]string{"X-Forwarded-Proto": "https"}).Header().Get("Strict-Transport-Security"); !strings.Contains(v, "max-age=") {
		t.Errorf("trusted https proxy should get HSTS, got %q", v)
	}
	if v := doReq(h, "GET", "/", "10.0.0.5:1", nil).Header().Get("Strict-Transport-Security"); v != "" {
		t.Errorf("plain HTTP must not get HSTS, got %q", v)
	}
}

func TestReadyz(t *testing.T) {
	database := newHardeningDB(t)
	s := &Server{cfg: &config.Config{}, db: database}
	w := doReq(http.HandlerFunc(s.handleReadyz), "GET", "/readyz", "10.0.0.5:1", nil)
	if w.Code != 200 {
		t.Fatalf("healthy: %d", w.Code)
	}
	database.Close()
	w = doReq(http.HandlerFunc(s.handleReadyz), "GET", "/readyz", "10.0.0.5:1", nil)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("closed DB should be unready, got %d", w.Code)
	}
}

func TestScheduledBackupIsConsistentAndPruned(t *testing.T) {
	dir := t.TempDir()
	database, err := db.New(filepath.Join(dir, "librarr.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if _, err := database.CreateUser("alice", "h", "admin"); err != nil {
		t.Fatal(err)
	}
	s := &Server{cfg: &config.Config{BackupKeep: 2}, db: database}

	for i := 0; i < 4; i++ {
		s.runScheduledBackup()
		// distinct second-resolution names
		zips, _ := filepath.Glob(filepath.Join(s.backupDir(), "*.zip"))
		_ = zips
		if i < 3 {
			waitNextSecond()
		}
	}
	zips, _ := filepath.Glob(filepath.Join(s.backupDir(), "*.zip"))
	if len(zips) != 2 {
		t.Fatalf("expected 2 retained backups, got %d: %v", len(zips), zips)
	}
	if age := s.newestBackupAge(); age > 1<<40 {
		t.Fatal("newestBackupAge should see the backups")
	}
}

func waitNextSecond() {
	// Backup file names have one-second resolution.
	time.Sleep(1100 * time.Millisecond)
}

func TestAuthFailsClosedWhenUserCountFails(t *testing.T) {
	database := newHardeningDB(t)
	h := authMiddleware(&config.Config{OpenAccess: "always"}, database, NewSessionStore(), okHandler())
	if got := doReq(h, "GET", "/api/settings", "127.0.0.1:1", nil).Code; got != 200 {
		t.Fatalf("open instance sanity check: %d", got)
	}
	database.Close() // CountUsers now errors
	if got := doReq(h, "GET", "/api/settings", "127.0.0.1:1", nil).Code; got != http.StatusUnauthorized {
		t.Fatalf("DB error must not open the instance, got %d", got)
	}
}

// The sign-in page is public (it must load before there is a session) but must
// still be served with the security headers, and must not embed inline script.
func TestLoginPageIsPublicAndCSPClean(t *testing.T) {
	if !isExempt("/login") {
		t.Fatal("/login must be reachable without authentication")
	}
	if len(loginHTML) == 0 {
		t.Fatal("login page not embedded")
	}
	re := regexp.MustCompile(`(?is)<script(?:\s[^>]*)?>\s*[^<\s]`)
	if re.Match(loginHTML) {
		t.Error("login.html contains an inline script, which the CSP forbids")
	}
	for _, id := range []string{"login-form", "totp-form", "register-form", "login-error", "first-run-banner"} {
		if !strings.Contains(string(loginHTML), `id="`+id+`"`) {
			t.Errorf("login.html missing #%s", id)
		}
	}
}
