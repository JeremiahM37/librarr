package api

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"

	"github.com/JeremiahM37/librarr/internal/config"
	"github.com/JeremiahM37/librarr/internal/db"
	"github.com/JeremiahM37/librarr/internal/models"
)

// trustedProxies holds the parsed CIDR ranges of reverse proxies whose
// forwarded headers (X-Forwarded-Proto / Forwarded) may be trusted. Set once
// at server start via setTrustedProxies and read concurrently per request.
var (
	trustedProxiesMu sync.RWMutex
	trustedProxies   []*net.IPNet
)

// setTrustedProxies parses a list of CIDRs or bare IPs (bare IPs become /32 or
// /128) into the trusted-proxy set. Invalid entries are skipped.
func setTrustedProxies(entries []string) {
	var nets []*net.IPNet
	for _, e := range entries {
		e = strings.TrimSpace(e)
		if e == "" {
			continue
		}
		if !strings.Contains(e, "/") {
			if ip := net.ParseIP(e); ip != nil {
				if ip.To4() != nil {
					e += "/32"
				} else {
					e += "/128"
				}
			}
		}
		if _, n, err := net.ParseCIDR(e); err == nil {
			nets = append(nets, n)
		}
	}
	trustedProxiesMu.Lock()
	trustedProxies = nets
	trustedProxiesMu.Unlock()
}

// remoteFromTrustedProxy reports whether the request's immediate peer
// (RemoteAddr) is in the configured trusted-proxy set. With no proxies
// configured this is always false, so spoofed forwarded headers are ignored.
func remoteFromTrustedProxy(r *http.Request) bool {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	return isTrustedProxyIP(ip)
}

// isTrustedProxyIP reports whether ip falls in the configured trusted-proxy set.
func isTrustedProxyIP(ip net.IP) bool {
	trustedProxiesMu.RLock()
	nets := trustedProxies
	trustedProxiesMu.RUnlock()
	for _, n := range nets {
		if n.Contains(ip) {
			return true
		}
	}
	return false
}

const (
	sessionCookieName = "librarr_session"
)

var authentikIdentityHeaders = []string{
	"X-Authentik-Username",
	"X-Authentik-Email",
	"X-Authentik-Name",
	"X-Authentik-Uid",
	"Remote-User",
	"X-Forwarded-User",
}

func proxyIdentityFromRequest(r *http.Request) string {
	for _, header := range authentikIdentityHeaders {
		if value := strings.TrimSpace(r.Header.Get(header)); value != "" {
			return value
		}
	}
	return ""
}

func isSecureRequest(r *http.Request) bool {
	if r.TLS != nil {
		return true
	}
	// Forwarded headers are honored only when the immediate peer is a
	// configured reverse proxy; otherwise any client could spoof them to flip
	// the Secure cookie flag on a plaintext connection.
	if !remoteFromTrustedProxy(r) {
		return false
	}
	proto := strings.TrimSpace(strings.Split(r.Header.Get("X-Forwarded-Proto"), ",")[0])
	if strings.EqualFold(proto, "https") {
		return true
	}
	return strings.Contains(strings.ToLower(r.Header.Get("Forwarded")), "proto=https")
}

func setSessionCookie(w http.ResponseWriter, r *http.Request, token string, maxAge int) {
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    token,
		Path:     "/",
		MaxAge:   maxAge,
		HttpOnly: true,
		Secure:   isSecureRequest(r),
		SameSite: http.SameSiteLaxMode,
	})
}

// resolveOIDCUser returns an existing Librarr user for the supplied SSO
// identity, or auto-creates one when OIDC user provisioning is enabled.
func resolveOIDCUser(cfg *config.Config, database *db.DB, username string) (*models.User, error) {
	if cfg == nil || !cfg.HasOIDC() {
		return nil, nil
	}

	username = strings.TrimSpace(username)
	if username == "" {
		return nil, fmt.Errorf("empty SSO username")
	}

	user, err := database.GetUserByUsername(username)
	if err == nil {
		return user, nil
	}

	if !cfg.OIDCAutoCreateUsers {
		return nil, fmt.Errorf("user %q not found and auto-creation is disabled", username)
	}

	userCount, _ := database.CountUsers()
	role := cfg.OIDCDefaultRole
	if userCount == 0 {
		role = "admin"
	}

	randomPass := make([]byte, 32)
	if _, err := rand.Read(randomPass); err != nil {
		return nil, fmt.Errorf("generate random password seed: %w", err)
	}
	passHash, err := hashPassword(hex.EncodeToString(randomPass))
	if err != nil {
		return nil, fmt.Errorf("hash random password: %w", err)
	}

	id, err := database.CreateUser(username, passHash, role)
	if err != nil {
		return nil, fmt.Errorf("create user: %w", err)
	}

	user, err = database.GetUser(id)
	if err != nil {
		return nil, fmt.Errorf("load created user: %w", err)
	}

	slog.Info("OIDC user created", "id", id, "username", username, "role", role)

	return user, nil
}

// ensureSessionForUser creates a Librarr session cookie for the given user if
// the request does not already carry a matching valid session.
func ensureSessionForUser(w http.ResponseWriter, r *http.Request, sessions *SessionStore, user *models.User) bool {
	if sessions == nil || user == nil {
		return false
	}

	if cookie, err := r.Cookie(sessionCookieName); err == nil {
		if data, ok := sessions.Get(cookie.Value); ok && data.UserID == user.ID && data.Username == user.Username && data.Role == user.Role {
			return false
		}
	}

	token, err := sessions.Create(user.ID, user.Username, user.Role)
	if err != nil {
		slog.Error("failed to create SSO proxy session", "error", err, "username", user.Username)
		return false
	}
	setSessionCookie(w, r, token, 86400)
	return true
}

// unusablePasswordHash returns the hash of a random secret nobody knows, for
// accounts that only ever sign in through SSO.
func unusablePasswordHash() (string, error) {
	seed := make([]byte, 32)
	if _, err := rand.Read(seed); err != nil {
		return "", fmt.Errorf("generate random password seed: %w", err)
	}
	return hashPassword(hex.EncodeToString(seed))
}

// zitadelRoleClaim matches Zitadel's project-role claims: an object whose keys are role names.
var zitadelRoleClaim = regexp.MustCompile(`^urn:zitadel:iam:org:project(:\d+)?:roles$`)

// rolesFromClaims collects the role names an ID token carries, lower-cased and
// without repeats. Identity providers disagree on where roles go, so all the
// usual places are read: "roles" and "permissions" (a list of names), Zitadel's
// project-role claims (an object keyed by role), and one extra claim the
// operator names (a list, an object keyed by role, or a single string).
func rolesFromClaims(raw map[string]interface{}, extraClaim string) []string {
	seen := map[string]bool{}
	var out []string
	add := func(name string) {
		name = strings.ToLower(strings.TrimSpace(name))
		if name != "" && !seen[name] {
			seen[name] = true
			out = append(out, name)
		}
	}
	collect := func(v interface{}) {
		switch x := v.(type) {
		case []interface{}:
			for _, e := range x {
				if str, ok := e.(string); ok {
					add(str)
				}
			}
		case map[string]interface{}:
			for k := range x {
				add(k)
			}
		case string:
			add(x)
		}
	}
	for k, v := range raw {
		if k == "roles" || k == "permissions" || (extraClaim != "" && k == extraClaim) || zitadelRoleClaim.MatchString(k) {
			collect(v)
		}
	}
	sort.Strings(out)
	return out
}

func hasRole(roles []string, want string) bool {
	want = strings.ToLower(strings.TrimSpace(want))
	for _, r := range roles {
		if r == want {
			return true
		}
	}
	return false
}

// roleFromProvider is the Librarr role the identity provider's roles call for:
// admin when the configured admin role is present, otherwise an ordinary user.
func roleFromProvider(cfg *config.Config, roles []string) string {
	if hasRole(roles, cfg.OIDCAdminRole) {
		return "admin"
	}
	if cfg.OIDCDefaultRole == "" || cfg.OIDCDefaultRole == "admin" {
		return "user"
	}
	return cfg.OIDCDefaultRole
}

// syncOIDCRole makes a signed-in person's Librarr role follow the identity
// provider, so granting or removing the admin role there is the only place it
// is managed. It never demotes the last admin (a misconfigured provider must not
// lock everyone out), and ends a demoted person's older sessions, which carry
// the old role.
func syncOIDCRole(cfg *config.Config, database *db.DB, sessions *SessionStore, user *models.User, roles []string) {
	if !cfg.HasOIDCRoles() || user == nil {
		return
	}
	want := roleFromProvider(cfg, roles)
	if user.Role == want {
		return
	}
	if user.Role == "admin" {
		admins := 0
		if all, err := database.ListUsers(); err == nil {
			for _, u := range all {
				if u.Role == "admin" {
					admins++
				}
			}
		}
		if admins <= 1 {
			slog.Warn("OIDC: this is the only admin and the provider does not grant the admin role; keeping admin so Librarr cannot be locked out. Give them the role in the identity provider",
				"user", user.Username, "admin_role", cfg.OIDCAdminRole, "roles_seen", roles)
			return
		}
	}
	if err := database.UpdateUser(user.ID, user.Username, want); err != nil {
		slog.Error("OIDC: could not update the user's role", "user", user.Username, "error", err)
		return
	}
	slog.Info("OIDC: role updated from the identity provider", "user", user.Username, "from", user.Role, "to", want)
	user.Role = want
	if sessions != nil {
		sessions.RevokeUser(user.ID)
	}
}

// oidcRole is the role a newly created SSO account gets. Admin is never
// implied by being first: only people named in OIDC_ADMIN_USERS (by username or
// email) start as admins, everyone else gets OIDC_DEFAULT_ROLE.
func oidcRole(cfg *config.Config, username, email string, roles []string) string {
	if cfg.HasOIDCRoles() {
		return roleFromProvider(cfg, roles) // the provider owns admin rights; OIDC_ADMIN_USERS is not consulted
	}
	for _, a := range cfg.OIDCAdminUsers {
		if strings.EqualFold(a, username) || (email != "" && strings.EqualFold(a, email)) {
			return "admin"
		}
	}
	if cfg.OIDCDefaultRole == "" {
		return "user"
	}
	return cfg.OIDCDefaultRole
}

// resolveOIDCIdentity maps a verified provider login to a Librarr user.
//
// The provider account (issuer + stable "sub") is what identifies a person, not
// the username claim: usernames and emails can be changed or reused at the
// provider, so matching on them alone would let someone adopt another person's
// account, an admin's included. The first login of a provider account links it
// to a user:
//   - a new username creates a fresh account (OIDC_AUTO_CREATE_USERS);
//   - a username that already belongs to a local account is refused, unless
//     OIDC_LINK_EXISTING_USERS is on and that account is not tied to another
//     provider account yet.
func resolveOIDCIdentity(cfg *config.Config, database *db.DB, sub, username, email string, roles []string) (*models.User, error) {
	if cfg == nil || !cfg.HasOIDC() {
		return nil, nil
	}
	username = strings.TrimSpace(username)
	if sub == "" || username == "" {
		return nil, fmt.Errorf("the identity provider did not return a usable account identifier")
	}

	if u, err := database.GetUserByOIDCIdentity(cfg.OIDCIssuer, sub); err == nil {
		return u, nil
	}

	if existing, err := database.GetUserByUsername(username); err == nil {
		if linked, _ := database.HasOIDCIdentity(existing.ID); linked {
			return nil, fmt.Errorf("the username %q already belongs to a different account", username)
		}
		if !cfg.OIDCLinkExistingUsers {
			return nil, fmt.Errorf("a local account named %q already exists and is not linked to this identity (an administrator can set OIDC_LINK_EXISTING_USERS=true to link it)", username)
		}
		if err := database.LinkOIDCIdentity(cfg.OIDCIssuer, sub, existing.ID); err != nil {
			return nil, fmt.Errorf("link identity: %w", err)
		}
		slog.Info("OIDC identity linked to existing user", "user", existing.Username, "sub", sub)
		return existing, nil
	}

	if !cfg.OIDCAutoCreateUsers {
		return nil, fmt.Errorf("user %q not found and auto-creation is disabled", username)
	}
	passHash, err := unusablePasswordHash()
	if err != nil {
		return nil, err
	}
	role := oidcRole(cfg, username, email, roles)
	id, err := database.CreateUser(username, passHash, role)
	if err != nil {
		return nil, fmt.Errorf("create user: %w", err)
	}
	if err := database.LinkOIDCIdentity(cfg.OIDCIssuer, sub, id); err != nil {
		_ = database.DeleteUser(id)
		return nil, fmt.Errorf("link identity: %w", err)
	}
	user, err := database.GetUser(id)
	if err != nil {
		return nil, fmt.Errorf("load created user: %w", err)
	}
	slog.Info("OIDC user created", "id", id, "username", username, "role", role)
	if role != "admin" {
		if n, _ := database.CountUsers(); n == 1 {
			slog.Warn("the first SSO account was created without admin rights; name admins in OIDC_ADMIN_USERS", "username", username)
		}
	}
	return user, nil
}
