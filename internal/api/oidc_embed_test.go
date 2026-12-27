package api

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/JeremiahM37/librarr/internal/config"
	"github.com/JeremiahM37/librarr/web"
	"golang.org/x/oauth2"
)

func embedCfg(embed bool) *config.Config {
	return &config.Config{
		OIDCEnabled: true, OIDCIssuer: "https://warden.example.com/", OIDCClientID: "id",
		OIDCClientSecret: "secret", OIDCEmbedLogin: embed,
	}
}

func embedHandler(cfg *config.Config) *OIDCHandler {
	return &OIDCHandler{
		cfg:    cfg,
		states: map[string]oidcState{},
		oauth2: oauth2.Config{
			ClientID: "id", Endpoint: oauth2.Endpoint{AuthURL: "https://warden.example.com/authorize"},
			RedirectURL: "https://librarr.example.com/auth/oidc/callback",
		},
	}
}

func stateOf(t *testing.T, rr *httptest.ResponseRecorder) string {
	t.Helper()
	loc, err := url.Parse(rr.Header().Get("Location"))
	if err != nil || loc.Query().Get("state") == "" {
		t.Fatalf("no state in redirect %q", rr.Header().Get("Location"))
	}
	return loc.Query().Get("state")
}

func TestOIDCLoginRemembersEmbeddedFlow(t *testing.T) {
	for _, tc := range []struct {
		name, query string
		embedCfg    bool
		want        bool
	}{
		{"embed requested and enabled", "?embed=1", true, true},
		{"embed requested but disabled", "?embed=1", false, false},
		{"plain login", "", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := embedHandler(embedCfg(tc.embedCfg))
			rr := httptest.NewRecorder()
			h.HandleLogin(rr, httptest.NewRequest(http.MethodGet, "/auth/oidc/login"+tc.query, nil))
			if rr.Code != http.StatusFound {
				t.Fatalf("status = %d", rr.Code)
			}
			ok, embedded := h.validateState(stateOf(t, rr))
			if !ok || embedded != tc.want {
				t.Errorf("validateState = (%v, %v), want (true, %v)", ok, embedded, tc.want)
			}
		})
	}
}

func TestOIDCCallbackErrorInsideFrameBreaksOut(t *testing.T) {
	h := embedHandler(embedCfg(true))
	h.states["s1"] = oidcState{expiry: time.Now().Add(time.Minute), embedded: true}
	rr := httptest.NewRecorder()
	h.HandleCallback(rr, httptest.NewRequest(http.MethodGet, "/auth/oidc/callback?state=s1&error=access_denied", nil))

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want the break-out page (200)", rr.Code)
	}
	if got := rr.Header().Get("X-Frame-Options"); got != "SAMEORIGIN" {
		t.Errorf("X-Frame-Options = %q, want SAMEORIGIN", got)
	}
	if csp := rr.Header().Get("Content-Security-Policy"); !strings.Contains(csp, "frame-ancestors 'self'") || strings.Contains(csp, "unsafe-inline") {
		t.Errorf("CSP = %q", csp)
	}
	if body := rr.Body.String(); !strings.Contains(body, `data-next="/login?sso_error=1"`) || strings.Contains(body, "<script>") {
		t.Errorf("unexpected body %q", body)
	}
}

func TestOIDCCallbackErrorOutsideFrameStaysPlain(t *testing.T) {
	h := embedHandler(embedCfg(true))
	h.states["s2"] = oidcState{expiry: time.Now().Add(time.Minute)}
	rr := httptest.NewRecorder()
	h.HandleCallback(rr, httptest.NewRequest(http.MethodGet, "/auth/oidc/callback?state=s2&error=access_denied", nil))
	if rr.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", rr.Code)
	}
}

func TestCSPFrameSrcOnlyOnLoginWhenEmbedEnabled(t *testing.T) {
	csp := func(cfg *config.Config, path string) string {
		s := &Server{cfg: cfg}
		rr := httptest.NewRecorder()
		s.securityHeadersMiddleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).
			ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
		if rr.Header().Get("X-Frame-Options") != "DENY" {
			t.Errorf("%s must stay unframeable", path)
		}
		return rr.Header().Get("Content-Security-Policy")
	}
	if got := csp(embedCfg(true), "/login"); !strings.Contains(got, "frame-src 'self' https://warden.example.com;") {
		t.Errorf("/login CSP lacks frame-src: %q", got)
	}
	if got := csp(embedCfg(true), "/"); strings.Contains(got, "frame-src") {
		t.Errorf("/ must not allow frames: %q", got)
	}
	if got := csp(embedCfg(false), "/login"); strings.Contains(got, "frame-src") {
		t.Errorf("embed disabled but frame-src present: %q", got)
	}
}

func TestOIDCEmbeddedRetryForcesFreshSignIn(t *testing.T) {
	prompt := func(query string) string {
		rr := httptest.NewRecorder()
		embedHandler(embedCfg(true)).HandleLogin(rr, httptest.NewRequest(http.MethodGet, "/auth/oidc/login"+query, nil))
		loc, _ := url.Parse(rr.Header().Get("Location"))
		return loc.Query().Get("prompt")
	}
	if got := prompt("?embed=1&retry=1"); got != "login" {
		t.Errorf("retry: prompt = %q, want login", got)
	}
	if got := prompt("?embed=1"); got != "" {
		t.Errorf("first attempt: prompt = %q, want none", got)
	}
	if got := prompt("?retry=1"); got != "" {
		t.Errorf("non-embedded retry must not change the flow, prompt = %q", got)
	}
}

// The page that breaks out of the frame only follows addresses its script
// knows. If the server starts sending one the script does not list, the person
// is left looking at a blank frame; so every target the callback can send must
// be in the script's list, and the list must not grow beyond them.
func TestFrameReturnTargetsMatchTheBreakOutScript(t *testing.T) {
	js, err := web.StaticFS.ReadFile("static/js/embed-return.js")
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []string{"/", "/login?sso_error=1", "/login?sso_error=unverified"} {
		rr := httptest.NewRecorder()
		frameReturn(rr, target)
		if !strings.Contains(rr.Body.String(), `data-next="`+target+`"`) {
			t.Errorf("frameReturn(%q) did not emit it", target)
		}
		if !strings.Contains(string(js), "'"+target+"'") {
			t.Errorf("the server can send %q but embed-return.js does not accept it", target)
		}
	}
	oidc, err := os.ReadFile("oidc.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range regexp.MustCompile(`"(/login\?sso_error=[a-z0-9]+)"`).FindAllStringSubmatch(string(oidc), -1) {
		if !strings.Contains(string(js), "'"+m[1]+"'") {
			t.Errorf("oidc.go sends %q but embed-return.js does not accept it", m[1])
		}
	}
}
