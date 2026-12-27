package api

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/JeremiahM37/librarr/internal/config"
	"github.com/JeremiahM37/librarr/internal/db"
	"github.com/go-jose/go-jose/v4"
)

// idp is a minimal OpenID provider: discovery, keys and a token endpoint that
// returns an ID token carrying whatever claims the test sets.
type idp struct {
	srv    *httptest.Server
	key    *rsa.PrivateKey
	claims map[string]any
}

func newIDP(t *testing.T) *idp {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	p := &idp{key: key}
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{
			"issuer": p.srv.URL, "authorization_endpoint": p.srv.URL + "/authorize",
			"token_endpoint": p.srv.URL + "/token", "jwks_uri": p.srv.URL + "/jwks",
			"id_token_signing_alg_values_supported": []string{"RS256"},
		})
	})
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: "k1", Algorithm: "RS256", Use: "sig"}}})
	})
	mux.HandleFunc("/token", func(w http.ResponseWriter, _ *http.Request) {
		signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, (&jose.SignerOptions{}).WithType("JWT").WithHeader("kid", "k1"))
		if err != nil {
			t.Error(err)
			return
		}
		claims := map[string]any{"iss": p.srv.URL, "aud": "client", "iat": time.Now().Unix(), "exp": time.Now().Add(5 * time.Minute).Unix()}
		for k, v := range p.claims {
			claims[k] = v
		}
		payload, _ := json.Marshal(claims)
		obj, err := signer.Sign(payload)
		if err != nil {
			t.Error(err)
			return
		}
		tok, _ := obj.CompactSerialize()
		json.NewEncoder(w).Encode(map[string]any{"access_token": "x", "token_type": "Bearer", "id_token": tok})
	})
	p.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(p.srv.Close)
	return p
}

type flowEnv struct {
	idp      *idp
	db       *db.DB
	h        *OIDCHandler
	cfg      *config.Config
	sessions *SessionStore
}

func newFlowEnv(t *testing.T, mutate func(*config.Config)) *flowEnv {
	t.Helper()
	p := newIDP(t)
	database, err := db.New(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.Close() })
	cfg := &config.Config{
		OIDCEnabled: true, OIDCIssuer: p.srv.URL, OIDCClientID: "client", OIDCClientSecret: "secret",
		OIDCRedirectURI: "http://librarr.test/auth/oidc/callback", OIDCAutoCreateUsers: true,
		OIDCDefaultRole: "user", OIDCRequireEmailVerified: true, OIDCEmbedLogin: true,
	}
	if mutate != nil {
		mutate(cfg)
	}
	sessions := NewSessionStore()
	h := NewOIDCHandler(cfg, database, sessions)
	if h == nil {
		t.Fatal("OIDC handler did not initialise")
	}
	return &flowEnv{idp: p, db: database, h: h, cfg: cfg, sessions: sessions}
}

// login runs login then callback and returns the callback response.
func (e *flowEnv) login(t *testing.T, embed bool, claims map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	e.idp.claims = claims
	q := ""
	if embed {
		q = "?embed=1"
	}
	rr := httptest.NewRecorder()
	e.h.HandleLogin(rr, httptest.NewRequest(http.MethodGet, "/auth/oidc/login"+q, nil))
	loc, err := url.Parse(rr.Header().Get("Location"))
	if err != nil || loc.Query().Get("state") == "" {
		t.Fatalf("login did not redirect with a state: %q", rr.Header().Get("Location"))
	}
	cb := httptest.NewRecorder()
	e.h.HandleCallback(cb, httptest.NewRequest(http.MethodGet, "/auth/oidc/callback?code=abc&state="+loc.Query().Get("state"), nil))
	return cb
}

func hasSession(rr *httptest.ResponseRecorder) bool {
	for _, c := range rr.Result().Cookies() {
		if c.Name == sessionCookieName && c.Value != "" && c.MaxAge > 0 {
			return true
		}
	}
	return false
}

func person(sub, name, email string) map[string]any {
	return map[string]any{"sub": sub, "preferred_username": name, "email": email, "email_verified": true}
}

func TestEmbeddedLoginSuccessBreaksOutOfTheFrame(t *testing.T) {
	e := newFlowEnv(t, nil)
	rr := e.login(t, true, person("s-1", "alice@example.com", "alice@example.com"))
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `data-next="/"`) {
		t.Fatalf("want the break-out page to /, got %d %q", rr.Code, rr.Body.String())
	}
	if rr.Header().Get("X-Frame-Options") != "SAMEORIGIN" || !strings.Contains(rr.Header().Get("Content-Security-Policy"), "frame-ancestors 'self'") {
		t.Errorf("the page must be frameable by Librarr only: %v", rr.Header())
	}
	if !hasSession(rr) {
		t.Error("no session cookie was set")
	}
}

func TestPlainLoginSuccessRedirects(t *testing.T) {
	e := newFlowEnv(t, nil)
	rr := e.login(t, false, person("s-1", "alice@example.com", "alice@example.com"))
	if rr.Code != http.StatusFound || rr.Header().Get("Location") != "/" || !hasSession(rr) {
		t.Fatalf("got %d to %q (session %v)", rr.Code, rr.Header().Get("Location"), hasSession(rr))
	}
}

func TestEmbeddedUnverifiedEmailReturnsItsOwnMessage(t *testing.T) {
	e := newFlowEnv(t, nil)
	c := person("s-1", "alice@example.com", "alice@example.com")
	c["email_verified"] = false
	rr := e.login(t, true, c)
	if !strings.Contains(rr.Body.String(), `data-next="/login?sso_error=unverified"`) || hasSession(rr) {
		t.Fatalf("got %d %q (session %v)", rr.Code, rr.Body.String(), hasSession(rr))
	}
}

func TestFirstSSOAccountIsNotAdminUnlessNamed(t *testing.T) {
	e := newFlowEnv(t, func(c *config.Config) { c.OIDCAdminUsers = []string{"boss@example.com"} })
	e.login(t, false, person("s-1", "first@example.com", "first@example.com"))
	if u, err := e.db.GetUserByUsername("first@example.com"); err != nil || u.Role != "user" {
		t.Fatalf("the first SSO user must not be admin by being first: %+v %v", u, err)
	}
	e.login(t, false, person("s-2", "boss-login", "boss@example.com")) // named by email
	if u, err := e.db.GetUserByUsername("boss-login"); err != nil || u.Role != "admin" {
		t.Fatalf("a user named in OIDC_ADMIN_USERS must be admin: %+v %v", u, err)
	}
}

func TestSameProviderAccountKeepsItsUserWhenTheUsernameChanges(t *testing.T) {
	e := newFlowEnv(t, nil)
	e.login(t, false, person("s-1", "old-name", "a@example.com"))
	e.login(t, false, person("s-1", "new-name", "a@example.com"))
	if n, _ := e.db.CountUsers(); n != 1 {
		t.Fatalf("a renamed provider account must stay one user, got %d users", n)
	}
	if _, err := e.db.GetUserByUsername("new-name"); err == nil {
		t.Error("no account should have been created under the new name")
	}
}

func TestSSOCannotAdoptAnExistingLocalAccount(t *testing.T) {
	e := newFlowEnv(t, nil)
	id, err := e.db.CreateUser("admin", "hash", "admin")
	if err != nil {
		t.Fatal(err)
	}
	for _, embed := range []bool{false, true} {
		rr := e.login(t, embed, person("attacker", "admin", "admin@evil.example"))
		if hasSession(rr) {
			t.Fatalf("embed=%v: a provider account claiming the name admin got a session", embed)
		}
	}
	if linked, _ := e.db.HasOIDCIdentity(id); linked {
		t.Error("the local admin must not have been linked")
	}
}

func TestLinkingAnExistingAccountIsAnExplicitOptInAndOneShot(t *testing.T) {
	e := newFlowEnv(t, func(c *config.Config) { c.OIDCLinkExistingUsers = true })
	id, _ := e.db.CreateUser("jacob", "hash", "admin")
	if rr := e.login(t, false, person("real", "jacob", "j@example.com")); !hasSession(rr) {
		t.Fatalf("opted-in linking should sign the owner in: %d", rr.Code)
	}
	if linked, _ := e.db.HasOIDCIdentity(id); !linked {
		t.Fatal("the account should now be linked")
	}
	if rr := e.login(t, false, person("someone-else", "jacob", "x@example.com")); hasSession(rr) {
		t.Fatal("once linked, a different provider account must not take the same user")
	}
}

func TestDeletingAUserFreesItsIdentity(t *testing.T) {
	e := newFlowEnv(t, nil)
	e.login(t, false, person("s-1", "alice", "a@example.com"))
	u, _ := e.db.GetUserByUsername("alice")
	if err := e.db.DeleteUser(u.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := e.db.GetUserByOIDCIdentity(e.cfg.OIDCIssuer, "s-1"); err == nil {
		t.Error("the identity row should have been removed with the user")
	}
}

func TestSiteOf(t *testing.T) {
	for in, want := range map[string]string{
		"https://auth.example.com/":      "example.com",
		"https://librarr.example.com/cb": "example.com",
		"https://auth.example.co.uk/":    "example.co.uk",
		"http://localhost:5050/x":        "localhost",
		"https://auth.localhost:8443/":   "auth.localhost",
		"not a url":                      "",
	} {
		if got := siteOf(in); got != want {
			t.Errorf("siteOf(%q) = %q, want %q", in, got, want)
		}
	}
}
