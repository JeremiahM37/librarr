package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"

	"github.com/JeremiahM37/librarr/internal/config"
	"github.com/JeremiahM37/librarr/internal/db"
)

// exemptPaths are paths that do not require authentication.
var exemptPaths = map[string]bool{
	"/":                 true, // Web UI (handles its own login)
	"/health":           true,
	"/api/health":       true,
	"/api/login":        true,
	"/api/login/totp":   true,
	"/api/register":     true,
	"/api/auth/status":  true,
	"/readyz":           true,
	"/api/openapi.json": true, // public API schema for AI/tooling discovery
}

// isExempt returns true if the path does not require auth.
func isExempt(path string) bool {
	if exemptPaths[path] {
		return true
	}
	// Torznab has its own apikey auth (checked inside the handler itself).
	// Both the canonical path and the Prowlarr-compat /api alias are exempt;
	// the alias is mounted as exact path /api only, so this does NOT match
	// /api/search, /api/library, etc.
	if path == "/api" || strings.HasPrefix(path, "/torznab/") {
		return true
	}
	// Static assets.
	if strings.HasPrefix(path, "/static/") {
		return true
	}
	// OPDS is NOT exempt: the feed lists the library and /opds/download
	// streams its files. E-readers authenticate with HTTP Basic, handled in
	// authMiddleware (see opds_auth.go).
	// Prometheus metrics.
	if path == "/metrics" {
		return true
	}
	// OIDC auth endpoints.
	if strings.HasPrefix(path, "/auth/oidc/") {
		return true
	}
	return false
}

// authIsEnforced reports whether protected routes reject an anonymous caller.
func authIsEnforced(cfg *config.Config, multiUser bool) bool {
	return multiUser || (cfg != nil && (cfg.HasAuth() || cfg.HasAPIKey()))
}

// resolveIdentity authenticates the request by API key or session cookie. On
// success it returns a context carrying the caller's role and name; otherwise
// it returns the request's own context and false. It never writes a response.
func resolveIdentity(r *http.Request, cfg *config.Config, sessions *SessionStore, multiUser bool) (context.Context, bool) {
	// Check API key (header or query param) -- machine-to-machine auth.
	if cfg.HasAPIKey() {
		apiKey := r.Header.Get("X-Api-Key")
		if apiKey == "" {
			apiKey = r.URL.Query().Get("apikey")
		}
		if subtle.ConstantTimeCompare([]byte(apiKey), []byte(cfg.APIKey)) == 1 {
			// API key users get admin-level access.
			ctx := context.WithValue(r.Context(), ctxUserRole, "admin")
			return context.WithValue(ctx, ctxUsername, "api"), true
		}
	}

	if data, ok := sessions.Get(sessionToken(r)); ok {
		if multiUser {
			ctx := context.WithValue(r.Context(), ctxUserID, data.UserID)
			ctx = context.WithValue(ctx, ctxUserRole, data.Role)
			return context.WithValue(ctx, ctxUsername, data.Username), true
		}
		// Legacy single-user session (when no multi-user DB users exist).
		if cfg.HasAuth() {
			ctx := context.WithValue(r.Context(), ctxUserRole, "admin")
			return context.WithValue(ctx, ctxUsername, cfg.AuthUsername), true
		}
	}

	return r.Context(), false
}

// authMiddleware returns an HTTP middleware that enforces authentication.
func authMiddleware(cfg *config.Config, database *db.DB, sessions *SessionStore, next http.Handler) http.Handler {
	opdsAuth := newOPDSBasicAuth()

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Check if multi-user is active (any users in DB).
		userCount, _ := database.CountUsers()
		multiUser := userCount > 0

		// Trusted reverse-proxy SSO headers should short-circuit the normal
		// login flow when OIDC is configured. This lets Authentik-backed
		// deployments log users in transparently instead of requiring a second
		// click on the Librarr login button.
		//
		// The identity headers are plain request headers, so they prove nothing
		// unless the immediate peer is a configured reverse proxy. From any
		// other peer they are ignored and the request authenticates (or fails)
		// like any other — never rejected outright, so a direct connection
		// with a valid session or API key keeps working.
		if cfg != nil && cfg.HasOIDCProxyHeaders() {
			username := proxyIdentityFromRequest(r)
			if username != "" && !remoteFromTrustedProxy(r) {
				slog.Warn("ignoring SSO identity header from a peer outside LIBRARR_TRUSTED_PROXIES",
					"remote", sanitizeLogValue(r.RemoteAddr), "username", sanitizeLogValue(username))
				username = ""
			}
			if username != "" {
				if user, err := resolveOIDCUser(cfg, database, username); err == nil && user != nil {
					if sessions != nil {
						if ensureSessionForUser(w, r, sessions, user) {
							_ = database.UpdateLastLogin(user.ID)
						}
					}
					ctx := context.WithValue(r.Context(), ctxUserID, user.ID)
					ctx = context.WithValue(ctx, ctxUserRole, user.Role)
					ctx = context.WithValue(ctx, ctxUsername, user.Username)
					next.ServeHTTP(w, r.WithContext(ctx))
					return
				} else if err != nil && cfg != nil && cfg.HasOIDC() {
					slog.Warn("proxy SSO login rejected", "username", sanitizeLogValue(username), "error", err)
				}
			}
		}

		// No multi-user, no legacy auth, no API key: the instance is open.
		// Treat the local caller as an admin rather than passing through
		// role-less, so admin-gated routes (e.g. POST /api/settings) work on
		// userless instances instead of failing requireAdmin with a 403.
		if !authIsEnforced(cfg, multiUser) {
			ctx := context.WithValue(r.Context(), ctxUserRole, "admin")
			ctx = context.WithValue(ctx, ctxUsername, "local")
			next.ServeHTTP(w, r.WithContext(ctx))
			return
		}

		// Exempt paths always pass through, but a caller who does present
		// valid credentials keeps their identity: /api/register needs it to
		// tell an admin from a stranger.
		ctx, authenticated := resolveIdentity(r, cfg, sessions, multiUser)
		if authenticated || isExempt(r.URL.Path) {
			next.ServeHTTP(w, r.WithContext(ctx))
			return
		}

		// E-readers cannot hold a session cookie or send X-Api-Key, so OPDS
		// paths also accept HTTP Basic, and answer with a challenge so the
		// reader prompts for credentials.
		if isOPDSPath(r.URL.Path) {
			ident, status := opdsAuth.authenticate(r, cfg, database, multiUser)
			if status == opdsAuthOK {
				ctx := context.WithValue(r.Context(), ctxUserID, ident.userID)
				ctx = context.WithValue(ctx, ctxUserRole, ident.role)
				ctx = context.WithValue(ctx, ctxUsername, ident.username)
				next.ServeHTTP(w, r.WithContext(ctx))
				return
			}
			if status == opdsAuthThrottled {
				w.Header().Set("Retry-After", "60")
				writeJSON(w, http.StatusTooManyRequests, map[string]interface{}{
					"success": false,
					"error":   "Too many failed login attempts",
				})
				return
			}
			w.Header().Set("WWW-Authenticate", `Basic realm="Librarr OPDS", charset="UTF-8"`)
		}

		// No valid auth found.
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"success": false,
			"error":   "Authentication required",
		})
	})
}

// requireAdmin is middleware that checks if the current user has admin role.
func requireAdmin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		role, _ := r.Context().Value(ctxUserRole).(string)
		if role != "admin" {
			writeJSON(w, http.StatusForbidden, map[string]interface{}{
				"success": false,
				"error":   "Admin access required",
			})
			return
		}
		next(w, r)
	}
}

// getUserIDFromContext extracts the user ID from the request context.
func getUserIDFromContext(r *http.Request) int64 {
	id, _ := r.Context().Value(ctxUserID).(int64)
	return id
}

// sanitizeLogValue strips control characters (incl. newlines) from a
// request-derived value and caps its length before it reaches a log line.
// slog already quotes values, but the proxy identity header is fully
// attacker-controlled on misconfigured deployments, so scrub it anyway.
func sanitizeLogValue(v string) string {
	v = strings.Map(func(r rune) rune {
		if r < 32 || r == 127 {
			return -1
		}
		return r
	}, v)
	// Explicit newline removal (already covered by the Map above) in the
	// form CodeQL's log-injection query recognizes as a sanitizer barrier.
	v = strings.ReplaceAll(v, "\n", "")
	v = strings.ReplaceAll(v, "\r", "")
	if len(v) > 64 {
		v = v[:64] + "…"
	}
	return v
}
