# Changelog

All notable changes to this fork are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added
- `OIDC_ADMIN_ROLE` / `OIDC_ROLE_CLAIM`: admin rights follow a role in the identity provider (for Warden, a role you create and assign there), re-checked at every sign-in; demotion ends the person's open sessions and the last admin is never demoted. Settings is now visible only to admins.
- Drag-and-drop book upload (or **Add books**) on the Library tab: books are stored on the server, added to the library, listed in the OPDS feed and can be downloaded back from the library to the device in use (`GET /api/library/{id}/file`). Uploads read title and author from the book, keep one copy of a repeat, and are filed even when `FILE_ORG_ENABLED` is off.
- `OIDC_EMBED_LOGIN`: show the identity provider's sign-in page (built for Warden) in an iframe on `/login`. CSP `frame-src` is opened for the issuer origin on `/login` only; the OIDC callback of an embedded login answers with a frameable-by-self page that moves the top window on, and errors return to `/login?sso_error=1`.

### Changed
- With single sign-on enabled, Settings no longer shows User Management, invite codes or Two-Factor Authentication: the identity provider owns accounts and second factors. They are unchanged without SSO.
- Library lists honour `page` and `q` (title/author filter) and report `pages`; the older `offset` still works. Previously only the newest 50 ebooks were reachable and the filter box did nothing.
- Full UI redesign ("Midnight Library"): new palette, glass surfaces, animated aurora background, motion system with `prefers-reduced-motion` support.
- Sign-in and first-run setup moved from a modal to a dedicated `/login` page (`login.html`, `auth.js`); the app redirects there when unauthenticated.

### Security
- **SSO accounts are linked by the provider's stable `sub`, not by username.** Previously any provider account claiming an existing local username (an admin's, say) signed in as that account. Existing local accounts are now refused unless `OIDC_LINK_EXISTING_USERS=true`, and an already-linked account can never be claimed by another identity. New table `oidc_identities`.
- **The first SSO user is no longer made admin automatically.** Name admins in `OIDC_ADMIN_USERS`. (The trusted reverse-proxy header path is unchanged.)
- Embedded sign-in logs a startup warning when the provider and Librarr are on different sites.
- Static asset URLs carry a content hash, so a changed build can never be served stale from the browser cache.
- **Rate limiting no longer trusts `X-Forwarded-For` from arbitrary clients.** The header is honoured only
  when the connecting peer is in `LIBRARR_TRUSTED_PROXIES`, and the client IP is the first untrusted hop. The
  source port is no longer part of the identity (every connection used to get its own bucket).
- `/api/login/totp` and `/api/register` now share the strict login rate-limit bucket; requests carrying HTTP Basic
  credentials count against it too.
- **`/metrics` requires authentication** when authentication is configured.
- **Safer first-run behaviour:** with no authentication configured, only loopback/private-network clients are
  treated as admin (`LIBRARR_OPEN_ACCESS=lan`, default). Remote clients, including those relayed by an
  unconfigured reverse proxy, get a "setup required" response. The first admin account can no longer be claimed by
  a remote caller, and can no longer be claimed at all by an unauthenticated caller once `AUTH_*`/`API_KEY` exist.
- DNS-rebinding protection: the direct downloader refuses loopback/private/link-local/metadata addresses at
  connect time, not just when the URL is validated.
- HSTS (`Strict-Transport-Security`) is sent for requests that arrived over TLS (directly or via a trusted proxy).
- OPDS supports HTTP Basic auth (database users without 2FA, the legacy login, or the API key as password), so the
  API key no longer has to be embedded in every link.
- Login sessions are persisted (stored hashed) and survive restarts.
- Backup archives are written with mode `0600`.

### Fixed
- **SQLite was not actually running in WAL mode with a busy timeout.** The DSN used mattn-style parameters, which the
  `modernc.org/sqlite` driver silently ignores, so concurrent requests could fail instantly with `SQLITE_BUSY`. Pragmas
  are now passed as `_pragma=...` and covered by a test.
- **Authentication failed open on database errors.** A failed user count was ignored and treated as "no users", which
  could make a busy database look like an open instance. It now fails closed.
- **Restore never applied.** `POST /api/restore` wrote `librarr.db.restore` but nothing ever swapped it in. It is
  now integrity-checked and applied on the next start, keeping the previous database as
  `librarr.db.pre-restore-<timestamp>` and discarding stale `-wal`/`-shm` files.
- **Backups could be inconsistent.** The live WAL-mode database file was zipped as-is; backups now use SQLite
  `VACUUM INTO`.
- Zip write errors during backup creation are now reported instead of ignored.

### Added
- `/readyz` readiness probe (checks the database) and a container `HEALTHCHECK`.
- Scheduled backups (`BACKUP_ENABLED`, `BACKUP_INTERVAL_HOURS`, `BACKUP_KEEP`).
- `LOG_LEVEL` and `LOG_FORMAT` (`text`/`json`).
- Server `ReadHeaderTimeout`; large uploads, backups and downloads get their own bounded deadlines.
- `docker-compose.prod.yml`, Dependabot configuration, and this changelog.

### Changed
- **Go 1.26** and updated `golang.org/x/net`, `x/crypto`, `x/oauth2` and `go-jose`: `govulncheck` reported 22 reachable
  vulnerabilities on Go 1.25 / the old modules (fixes only ship in Go 1.26.x); it now reports none.
- Docker images are published only after the full test suite passes and a Trivy scan is clean, with provenance and
  an SBOM. `latest`/`edge`/`<sha>` come from `main`; `X.Y.Z` tags come from releases (the release workflow no
  longer moves `latest`).
- Base images are pinned by digest and GitHub Actions by commit SHA.
- The direct downloader no longer honours `HTTP_PROXY`/`HTTPS_PROXY` (the connect-time address check would otherwise
  reject the proxy itself).
- Repository links, badges and the security-advisory address point at this fork.

## [1.2.1] - 2026-08-14
Baseline for this changelog; see `git log` for earlier history.
