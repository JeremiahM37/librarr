package api

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/JeremiahM37/librarr/internal/db"
)

// sessionPersister is the slice of *db.DB the session store needs to survive
// restarts. A nil persister keeps sessions in memory only.
type sessionPersister interface {
	SaveSession(db.StoredSession) error
	DeleteSession(tokenHash string) error
	PurgeExpiredSessions() error
	LoadSessions() ([]db.StoredSession, error)
}

// hashToken returns the key a session token is stored under, in memory and
// on disk. Only the hash is persisted, so a leaked database file does not
// contain usable cookies.
func hashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// contextKey is an unexported type for context keys in this package.
type contextKey string

const (
	ctxUserID   contextKey = "userID"
	ctxUserRole contextKey = "userRole"
	ctxUsername contextKey = "username"
	// ctxAuthMethod records how a request authenticated when it matters
	// downstream (currently "basic", so OPDS omits the API key from links).
	ctxAuthMethod contextKey = "authMethod"
)

// SessionData holds session metadata.
type SessionData struct {
	UserID   int64
	Username string
	Role     string
	Expiry   time.Time
}

// PendingTOTP holds a pending TOTP verification.
type PendingTOTP struct {
	UserID int64
	Expiry time.Time
}

// SessionStore manages session-based authentication with user tracking.
type SessionStore struct {
	mu          sync.RWMutex
	sessions    map[string]*SessionData // keyed by hashToken(token)
	pendingTOTP map[string]*PendingTOTP
	persist     sessionPersister
}

// NewSessionStore creates an in-memory session store.
func NewSessionStore() *SessionStore {
	return NewPersistentSessionStore(nil)
}

// NewPersistentSessionStore creates a session store backed by p, reloading
// unexpired sessions so logins survive a restart. Pending 2FA tokens stay in
// memory: they live five minutes and are single-use.
func NewPersistentSessionStore(p sessionPersister) *SessionStore {
	s := &SessionStore{
		sessions:    make(map[string]*SessionData),
		pendingTOTP: make(map[string]*PendingTOTP),
		persist:     p,
	}
	if p != nil {
		if err := p.PurgeExpiredSessions(); err != nil {
			slog.Warn("purge expired sessions failed", "error", err)
		}
		stored, err := p.LoadSessions()
		if err != nil {
			slog.Warn("load sessions failed; users will need to log in again", "error", err)
		}
		for _, st := range stored {
			s.sessions[st.TokenHash] = &SessionData{UserID: st.UserID, Username: st.Username, Role: st.Role, Expiry: st.Expiry}
		}
		if len(stored) > 0 {
			slog.Info("restored sessions", "count", len(stored))
		}
	}

	// Periodically clean up expired sessions and pending TOTP tokens.
	go func() {
		ticker := time.NewTicker(10 * time.Minute)
		for range ticker.C {
			now := time.Now()
			s.mu.Lock()
			for key, data := range s.sessions {
				if now.After(data.Expiry) {
					delete(s.sessions, key)
				}
			}
			for token, pending := range s.pendingTOTP {
				if now.After(pending.Expiry) {
					delete(s.pendingTOTP, token)
				}
			}
			s.mu.Unlock()
			if s.persist != nil {
				if err := s.persist.PurgeExpiredSessions(); err != nil {
					slog.Warn("purge expired sessions failed", "error", err)
				}
			}
		}
	}()

	return s
}

// Create generates a new session token for a user, valid for 24 hours. It
// returns an error if the system CSPRNG fails, so callers fail closed rather
// than mint a predictable all-zero token.
func (s *SessionStore) Create(userID int64, username, role string) (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate session token: %w", err)
	}
	token := hex.EncodeToString(b)

	data := &SessionData{
		UserID:   userID,
		Username: username,
		Role:     role,
		Expiry:   time.Now().Add(24 * time.Hour),
	}
	key := hashToken(token)
	s.mu.Lock()
	s.sessions[key] = data
	s.mu.Unlock()

	if s.persist != nil {
		if err := s.persist.SaveSession(db.StoredSession{TokenHash: key, UserID: userID, Username: username, Role: role, Expiry: data.Expiry}); err != nil {
			// The session still works until restart; don't fail the login.
			slog.Warn("persist session failed", "error", err)
		}
	}

	return token, nil
}

// CreatePendingTOTP creates a temporary token for TOTP verification (5 min
// expiry). Like Create, it fails closed if the CSPRNG errors.
func (s *SessionStore) CreatePendingTOTP(userID int64) (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate pending TOTP token: %w", err)
	}
	token := hex.EncodeToString(b)

	s.mu.Lock()
	s.pendingTOTP[token] = &PendingTOTP{
		UserID: userID,
		Expiry: time.Now().Add(5 * time.Minute),
	}
	s.mu.Unlock()

	return token, nil
}

// ValidatePendingTOTP checks and consumes a pending TOTP token.
func (s *SessionStore) ValidatePendingTOTP(token string) (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	pending, ok := s.pendingTOTP[token]
	if !ok {
		return 0, false
	}
	delete(s.pendingTOTP, token)

	if time.Now().After(pending.Expiry) {
		return 0, false
	}
	return pending.UserID, true
}

// Get retrieves session data if the token is valid.
func (s *SessionStore) Get(token string) (*SessionData, bool) {
	key := hashToken(token)
	s.mu.RLock()
	data, ok := s.sessions[key]
	s.mu.RUnlock()

	if !ok {
		return nil, false
	}
	if time.Now().After(data.Expiry) {
		s.Delete(token)
		return nil, false
	}
	return data, true
}

// Valid checks if a session token is valid and not expired (backward compat).
func (s *SessionStore) Valid(token string) bool {
	_, ok := s.Get(token)
	return ok
}

// RevokeUser ends every session a user has, in memory and on disk. Used when
// their role changes: a session carries the role it was created with.
func (s *SessionStore) RevokeUser(userID int64) {
	s.mu.Lock()
	var keys []string
	for key, d := range s.sessions {
		if d.UserID == userID {
			keys = append(keys, key)
			delete(s.sessions, key)
		}
	}
	s.mu.Unlock()
	if s.persist != nil {
		for _, key := range keys {
			if err := s.persist.DeleteSession(key); err != nil {
				slog.Warn("delete persisted session failed", "error", err)
			}
		}
	}
}

// Delete removes a session.
func (s *SessionStore) Delete(token string) {
	key := hashToken(token)
	s.mu.Lock()
	delete(s.sessions, key)
	s.mu.Unlock()
	if s.persist != nil {
		if err := s.persist.DeleteSession(key); err != nil {
			slog.Warn("delete persisted session failed", "error", err)
		}
	}
}
