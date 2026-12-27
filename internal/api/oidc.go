package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/JeremiahM37/librarr/internal/config"
	"github.com/JeremiahM37/librarr/internal/db"
	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/net/publicsuffix"
	"golang.org/x/oauth2"
)

// OIDCHandler manages OIDC authentication flow.
type OIDCHandler struct {
	cfg      *config.Config
	db       *db.DB
	sessions *SessionStore

	provider *oidc.Provider
	verifier *oidc.IDTokenVerifier
	oauth2   oauth2.Config

	// State nonce store (state -> expiry).
	mu     sync.Mutex
	states map[string]oidcState
}

// oidcState is a pending login. embedded marks a flow started from the iframe
// on /login, whose callback must break out of the frame instead of redirecting
// inside it.
type oidcState struct {
	expiry   time.Time
	embedded bool
}

// NewOIDCHandler initializes the OIDC provider and returns a handler.
// Returns nil if OIDC is not configured.
func NewOIDCHandler(cfg *config.Config, database *db.DB, sessions *SessionStore) *OIDCHandler {
	if !cfg.HasOIDC() {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	provider, err := oidc.NewProvider(ctx, cfg.OIDCIssuer)
	if err != nil {
		slog.Error("failed to initialize OIDC provider", "issuer", cfg.OIDCIssuer, "error", err)
		return nil
	}

	verifier := provider.Verifier(&oidc.Config{ClientID: cfg.OIDCClientID})

	oauth2Cfg := oauth2.Config{
		ClientID:     cfg.OIDCClientID,
		ClientSecret: cfg.OIDCClientSecret,
		Endpoint:     provider.Endpoint(),
		Scopes:       []string{oidc.ScopeOpenID, "profile", "email"},
	}

	if cfg.OIDCRedirectURI != "" {
		oauth2Cfg.RedirectURL = cfg.OIDCRedirectURI
	}

	slog.Info("OIDC provider initialized", "issuer", cfg.OIDCIssuer, "provider_name", cfg.OIDCProviderName)
	if cfg.HasOIDCEmbed() {
		warnIfCrossSiteEmbed(cfg.OIDCIssuer, cfg.OIDCRedirectURI)
	}

	h := &OIDCHandler{
		cfg:      cfg,
		db:       database,
		sessions: sessions,
		provider: provider,
		verifier: verifier,
		oauth2:   oauth2Cfg,
		states:   make(map[string]oidcState),
	}

	// Periodically clean up expired OIDC state nonces.
	go func() {
		ticker := time.NewTicker(5 * time.Minute)
		for range ticker.C {
			h.mu.Lock()
			now := time.Now()
			for state, st := range h.states {
				if now.After(st.expiry) {
					delete(h.states, state)
				}
			}
			h.mu.Unlock()
		}
	}()

	return h
}

// generateState creates a random state string for CSRF protection. It returns
// an error if the CSPRNG fails, so login fails closed rather than proceed with
// a predictable state nonce.
func (h *OIDCHandler) generateState(embedded bool) (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate OIDC state: %w", err)
	}
	state := hex.EncodeToString(b)

	h.mu.Lock()
	h.states[state] = oidcState{expiry: time.Now().Add(10 * time.Minute), embedded: embedded}
	h.mu.Unlock()

	return state, nil
}

// validateState checks and consumes a state nonce, reporting whether the login
// was started from the embedded sign-in frame.
func (h *OIDCHandler) validateState(state string) (ok, embedded bool) {
	h.mu.Lock()
	defer h.mu.Unlock()

	st, found := h.states[state]
	if !found {
		return false, false
	}
	delete(h.states, state)
	return time.Now().Before(st.expiry), st.embedded
}

// frameReturn answers an embedded login's callback. The callback runs inside
// the iframe, so instead of redirecting within the frame it serves a tiny page
// whose script navigates the top window to next. It is the only response that
// may be framed, and only by Librarr itself.
func frameReturn(w http.ResponseWriter, next string) {
	h := w.Header()
	h.Set("X-Frame-Options", "SAMEORIGIN")
	h.Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; frame-ancestors 'self'; base-uri 'none'")
	h.Set("Content-Type", "text/html; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	fmt.Fprintf(w, `<!doctype html><html><head><meta charset="utf-8"><title>Signing in…</title><script src="/static/js/embed-return.js" defer></script></head><body data-next="%s"><noscript><a href="%s" target="_top">Continue</a></noscript></body></html>`, next, next)
}

// HandleLogin redirects to the OIDC provider.
func (h *OIDCHandler) HandleLogin(w http.ResponseWriter, r *http.Request) {
	if h == nil {
		writeJSON(w, http.StatusNotFound, map[string]interface{}{
			"success": false,
			"error":   "OIDC not configured",
		})
		return
	}

	// Auto-detect redirect URI from request if not set.
	oauth2Cfg := h.oauth2
	if oauth2Cfg.RedirectURL == "" {
		scheme := "http"
		if isSecureRequest(r) {
			scheme = "https"
		}
		host := r.Host
		oauth2Cfg.RedirectURL = fmt.Sprintf("%s://%s/auth/oidc/callback", scheme, host)
	}

	embedded := r.URL.Query().Get("embed") == "1" && h.cfg.HasOIDCEmbed()
	state, err := h.generateState(embedded)
	if err != nil {
		http.Error(w, "Failed to start login", http.StatusInternalServerError)
		return
	}
	var opts []oauth2.AuthCodeOption
	if embedded && r.URL.Query().Get("retry") == "1" {
		// After a failed embedded sign-in the provider still holds a session for the
		// same person, which would sign them straight back in and fail again.
		// Force a fresh sign-in so they can pick another account.
		opts = append(opts, oauth2.SetAuthURLParam("prompt", "login"))
	}
	http.Redirect(w, r, oauth2Cfg.AuthCodeURL(state, opts...), http.StatusFound)
}

// HandleCallback handles the OIDC provider callback.
func (h *OIDCHandler) HandleCallback(w http.ResponseWriter, r *http.Request) {
	if h == nil {
		writeJSON(w, http.StatusNotFound, map[string]interface{}{
			"success": false,
			"error":   "OIDC not configured",
		})
		return
	}

	// Validate state.
	state := r.URL.Query().Get("state")
	stateOK, embedded := h.validateState(state)
	if !stateOK {
		http.Error(w, "Invalid state parameter", http.StatusBadRequest)
		return
	}

	// fail reports a login error. Inside the sign-in frame the visitor would
	// see a bare error page in a small box, so send the top window back to the
	// login page, which shows a message, instead.
	const errUnverified = "Email address is not verified"
	fail := func(msg string, status int) {
		if embedded {
			next := "/login?sso_error=1"
			if msg == errUnverified {
				next = "/login?sso_error=unverified"
			}
			frameReturn(w, next)
			return
		}
		http.Error(w, msg, status)
	}

	// Check for errors from provider.
	if errParam := r.URL.Query().Get("error"); errParam != "" {
		errDesc := r.URL.Query().Get("error_description")
		slog.Warn("OIDC callback error", "error", errParam, "description", errDesc)
		fail(fmt.Sprintf("OIDC error: %s - %s", errParam, errDesc), http.StatusBadRequest)
		return
	}

	code := r.URL.Query().Get("code")
	if code == "" {
		fail("Missing authorization code", http.StatusBadRequest)
		return
	}

	// Auto-detect redirect URI for token exchange.
	oauth2Cfg := h.oauth2
	if oauth2Cfg.RedirectURL == "" {
		scheme := "http"
		if isSecureRequest(r) {
			scheme = "https"
		}
		oauth2Cfg.RedirectURL = fmt.Sprintf("%s://%s/auth/oidc/callback", scheme, r.Host)
	}

	// Exchange code for tokens.
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	token, err := oauth2Cfg.Exchange(ctx, code)
	if err != nil {
		slog.Error("OIDC token exchange failed", "error", err)
		fail("Failed to exchange authorization code", http.StatusInternalServerError)
		return
	}

	// Extract and verify ID token.
	rawIDToken, ok := token.Extra("id_token").(string)
	if !ok {
		fail("No ID token in response", http.StatusInternalServerError)
		return
	}

	idToken, err := h.verifier.Verify(ctx, rawIDToken)
	if err != nil {
		slog.Error("OIDC ID token verification failed", "error", err)
		fail("Invalid ID token", http.StatusInternalServerError)
		return
	}

	// Extract claims.
	var claims struct {
		Email             string `json:"email"`
		EmailVerified     bool   `json:"email_verified"`
		Name              string `json:"name"`
		PreferredUsername string `json:"preferred_username"`
		Sub               string `json:"sub"`
	}
	if err := idToken.Claims(&claims); err != nil {
		slog.Error("failed to parse OIDC claims", "error", err)
		fail("Failed to parse user info", http.StatusInternalServerError)
		return
	}

	// Roles come from the same token: which claim carries them depends on the provider.
	var rawClaims map[string]interface{}
	_ = idToken.Claims(&rawClaims)
	roles := rolesFromClaims(rawClaims, h.cfg.OIDCRoleClaim)
	if h.cfg.HasOIDCRoles() {
		slog.Info("OIDC roles", "sub", claims.Sub, "roles", roles)
	}

	// Determine username from claims (prefer preferred_username, then email, then sub).
	username := claims.PreferredUsername
	if username == "" {
		username = claims.Email
	}
	if username == "" {
		username = claims.Name
	}
	if username == "" {
		username = claims.Sub
	}

	// Sanitize username.
	username = strings.TrimSpace(username)
	if username == "" {
		fail("Could not determine username from OIDC claims", http.StatusInternalServerError)
		return
	}

	if h.cfg.OIDCRequireEmailVerified && claims.Email != "" && !claims.EmailVerified {
		slog.Warn("OIDC login rejected: email not verified", "email", claims.Email)
		fail(errUnverified, http.StatusForbidden)
		return
	}

	slog.Info("OIDC login", "username", username, "email", claims.Email, "sub", claims.Sub)

	// Find or create user.
	user, err := resolveOIDCIdentity(h.cfg, h.db, claims.Sub, username, claims.Email, roles)
	if err != nil {
		slog.Error("failed to resolve OIDC user", "username", username, "error", err)
		fail(err.Error(), http.StatusForbidden)
		return
	}
	if user == nil {
		fail("Failed to resolve OIDC user", http.StatusInternalServerError)
		return
	}

	syncOIDCRole(h.cfg, h.db, h.sessions, user, roles)

	// Create session.
	h.db.UpdateLastLogin(user.ID)
	sessionToken, err := h.sessions.Create(user.ID, user.Username, user.Role)
	if err != nil {
		fail("Failed to create session", http.StatusInternalServerError)
		return
	}
	setSessionCookie(w, r, sessionToken, 86400)

	// Redirect to app root.
	if embedded {
		frameReturn(w, "/")
		return
	}
	http.Redirect(w, r, "/", http.StatusFound)
}

// siteOf reduces a URL to its registrable domain ("auth.example.com" ->
// "example.com"); hosts that have none (localhost, IPs) stand for themselves.
func siteOf(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" {
		return ""
	}
	host := strings.ToLower(u.Hostname())
	if site, err := publicsuffix.EffectiveTLDPlusOne(host); err == nil {
		return site
	}
	return host
}

// warnIfCrossSiteEmbed explains the main way an embedded sign-in breaks in
// production. The frame only works everywhere when the provider and Librarr
// share a registrable domain; across sites, Safari blocks the provider's cookies
// in the frame and Firefox partitions them, so the form loads but signing in fails.
func warnIfCrossSiteEmbed(issuer, redirect string) {
	if redirect == "" {
		return // the redirect URI is derived from each request; nothing to compare yet
	}
	a, b := siteOf(issuer), siteOf(redirect)
	if a != "" && b != "" && a != b {
		slog.Warn("OIDC_EMBED_LOGIN: the identity provider and Librarr are on different sites; embedded sign-in can fail in Safari and Firefox. Host them under one parent domain (for example auth.example.com and librarr.example.com)",
			"provider_site", a, "librarr_site", b)
	}
}
