package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/JeremiahM37/librarr/internal/config"
	"github.com/JeremiahM37/librarr/internal/db"
)

// exemptPaths are paths that do not require authentication.
var exemptPaths = map[string]bool{
	"/":                 true, // Web UI (handles its own login)
	"/login":            true, // dedicated sign-in / setup page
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
	// OPDS feeds used to be unconditionally exempt here ("e-readers handle
	// auth separately") but nothing actually enforced that - the comment
	// was aspirational. Now that Librarr can be tunneled publicly (see
	// SETUP.md), that left the entire library, including direct download
	// links, reachable by anyone with no login at all. OPDS now goes
	// through the normal chain below: the "open instance" bypass still
	// covers pure-LAN/no-auth setups, and once an API key is configured,
	// opds.go stamps ?apikey= onto every link it emits so an e-reader's
	// OPDS client (which has no way to hold a login session) stays
	// authenticated across clicks without needing Basic Auth support.

	// /metrics is deliberately NOT exempt: it exposes job and library state,
	// so it goes through the normal auth chain (Prometheus can send X-Api-Key
	// or an apikey query param). Open no-auth instances still allow it.
	// OIDC auth endpoints.
	if strings.HasPrefix(path, "/auth/oidc/") {
		return true
	}
	return false
}

// authMiddleware returns an HTTP middleware that enforces authentication.
func authMiddleware(cfg *config.Config, database *db.DB, sessions *SessionStore, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Check if multi-user is active (any users in DB).
		userCount, countErr := database.CountUsers()
		multiUser := userCount > 0
		if countErr != nil {
			// Fail closed: treating a database error as "no users" would make
			// the instance look unauthenticated and open it up.
			slog.Error("auth: counting users failed; denying unauthenticated access", "error", countErr)
			multiUser = true
		}

		// Trusted reverse-proxy SSO headers should short-circuit the normal
		// login flow when OIDC is configured. This lets Authentik-backed
		// deployments log users in transparently instead of requiring a second
		// click on the Librarr login button.
		if cfg != nil && cfg.HasOIDCProxyHeaders() {
			username := proxyIdentityFromRequest(r)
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

		// No multi-user, no legacy auth, no API key: the instance has no
		// authentication configured. Callers allowed by LIBRARR_OPEN_ACCESS
		// (by default, LAN peers) act as admin so first-run setup and
		// admin-gated routes like POST /api/settings work; everyone else may
		// only reach the exempt paths needed to create the first account.
		if !multiUser && !cfg.HasAuth() && !cfg.HasAPIKey() {
			if openAccessAllowed(cfg, r) {
				ctx := context.WithValue(r.Context(), ctxUserRole, "admin")
				ctx = context.WithValue(ctx, ctxUsername, "local")
				next.ServeHTTP(w, r.WithContext(ctx))
				return
			}
			if isExempt(r.URL.Path) {
				next.ServeHTTP(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			json.NewEncoder(w).Encode(map[string]interface{}{
				"success":        false,
				"error":          "Setup required: this instance has no authentication configured. Create the admin account from the local network, or set AUTH_USERNAME/AUTH_PASSWORD or API_KEY.",
				"setup_required": true,
			})
			return
		}

		// Exempt paths always pass through.
		if isExempt(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}

		// Check API key (header or query param) -- machine-to-machine auth.
		if cfg.HasAPIKey() {
			apiKey := r.Header.Get("X-Api-Key")
			if apiKey == "" {
				apiKey = r.URL.Query().Get("apikey")
			}
			if subtle.ConstantTimeCompare([]byte(apiKey), []byte(cfg.APIKey)) == 1 {
				// API key users get admin-level access.
				ctx := context.WithValue(r.Context(), ctxUserRole, "admin")
				ctx = context.WithValue(ctx, ctxUsername, "api")
				next.ServeHTTP(w, r.WithContext(ctx))
				return
			}
		}

		// Check session cookie for multi-user mode.
		if multiUser {
			cookie, err := r.Cookie("librarr_session")
			if err == nil {
				if data, ok := sessions.Get(cookie.Value); ok {
					ctx := context.WithValue(r.Context(), ctxUserID, data.UserID)
					ctx = context.WithValue(ctx, ctxUserRole, data.Role)
					ctx = context.WithValue(ctx, ctxUsername, data.Username)
					next.ServeHTTP(w, r.WithContext(ctx))
					return
				}
			}
		}

		// Legacy single-user session auth (when no multi-user DB users exist).
		if !multiUser && cfg.HasAuth() {
			cookie, err := r.Cookie("librarr_session")
			if err == nil && sessions.Valid(cookie.Value) {
				ctx := context.WithValue(r.Context(), ctxUserRole, "admin")
				ctx = context.WithValue(ctx, ctxUsername, cfg.AuthUsername)
				next.ServeHTTP(w, r.WithContext(ctx))
				return
			}
		}

		// HTTP Basic, for OPDS only: e-reader clients can't hold a session
		// cookie or send a custom header, but all of them speak Basic. This
		// avoids putting the API key into every link.
		if strings.HasPrefix(r.URL.Path, "/opds") {
			if id, ok := basicAuthIdentity(cfg, database, r); ok {
				ctx := context.WithValue(r.Context(), ctxUserRole, id.role)
				ctx = context.WithValue(ctx, ctxUsername, id.username)
				ctx = context.WithValue(ctx, ctxAuthMethod, "basic")
				if id.userID != 0 {
					ctx = context.WithValue(ctx, ctxUserID, id.userID)
				}
				next.ServeHTTP(w, r.WithContext(ctx))
				return
			}
			w.Header().Set("WWW-Authenticate", `Basic realm="Librarr", charset="UTF-8"`)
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

// extendTransferDeadlines lifts the server-wide read/write timeouts for one
// request. The global ReadTimeout/WriteTimeout suit ordinary JSON calls but
// would abort large uploads, backups and book downloads over slow links.
// Idle connections are still bounded by IdleTimeout, and the transfer
// deadline here is finite so a stalled peer cannot hold a goroutine forever.
func extendTransferDeadlines(w http.ResponseWriter) {
	rc := http.NewResponseController(w)
	deadline := time.Now().Add(transferTimeout)
	_ = rc.SetReadDeadline(deadline)
	_ = rc.SetWriteDeadline(deadline)
}

// transferTimeout bounds a single large upload/download request.
const transferTimeout = 30 * time.Minute

// openAccessAllowed reports whether an unauthenticated instance should treat
// this request as admin (see config.Config.OpenAccess).
func openAccessAllowed(cfg *config.Config, r *http.Request) bool {
	switch cfg.OpenAccess {
	case "never":
		return false
	case "lan":
		return requestFromLAN(r)
	default: // "always" and the zero value
		return true
	}
}

// requestFromLAN reports whether the client is on loopback or a private
// network and the request was not relayed by an unknown proxy. A reverse
// proxy that is not listed in LIBRARR_TRUSTED_PROXIES makes every request look
// like it comes from the proxy's (private) address, so a request carrying
// forwarding headers from an untrusted peer is treated as non-LAN.
func requestFromLAN(r *http.Request) bool {
	if !remoteFromTrustedProxy(r) {
		for _, h := range []string{"X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto", "X-Real-Ip", "Forwarded"} {
			if r.Header.Get(h) != "" {
				return false
			}
		}
	}
	ip := net.ParseIP(clientIP(r))
	if ip == nil {
		return false
	}
	return ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast()
}

type basicIdentity struct {
	userID   int64
	username string
	role     string
}

// dummyBcryptHash is compared against when a username doesn't exist, so a
// missing account costs the same as a wrong password.
var dummyBcryptHash, _ = hashPassword("librarr-timing-equaliser")

// basicAuthIdentity validates HTTP Basic credentials. Accepted: a database
// user's password (users with 2FA enabled are refused, since Basic can't carry
// a second factor; they should use the API key), the legacy AUTH_USERNAME /
// AUTH_PASSWORD pair, or any username with the API key as the password.
func basicAuthIdentity(cfg *config.Config, database *db.DB, r *http.Request) (basicIdentity, bool) {
	username, password, ok := r.BasicAuth()
	if !ok || password == "" {
		return basicIdentity{}, false
	}
	if cfg.HasAPIKey() && subtle.ConstantTimeCompare([]byte(password), []byte(cfg.APIKey)) == 1 {
		return basicIdentity{username: "api", role: "admin"}, true
	}
	if userCount, _ := database.CountUsers(); userCount > 0 {
		user, err := database.GetUserByUsername(username)
		if err != nil || user == nil {
			checkPassword(password, dummyBcryptHash)
			return basicIdentity{}, false
		}
		if !checkPassword(password, user.PasswordHash) || user.TOTPEnabled {
			return basicIdentity{}, false
		}
		return basicIdentity{userID: user.ID, username: user.Username, role: user.Role}, true
	}
	if cfg.HasAuth() &&
		subtle.ConstantTimeCompare([]byte(username), []byte(cfg.AuthUsername)) == 1 &&
		subtle.ConstantTimeCompare([]byte(password), []byte(cfg.AuthPassword)) == 1 {
		return basicIdentity{username: cfg.AuthUsername, role: "admin"}, true
	}
	return basicIdentity{}, false
}
