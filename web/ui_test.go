package web

import (
	"regexp"
	"testing"
)

// The frontend refactor that externalized the JS dropped the TOTP settings
// markup while leaving the handlers, their i18n strings, and the backend routes
// in place — so 2FA could not be enabled from the UI at all, silently, because
// loadTOTPStatus early-returns when its container is missing. These tests pin
// the contract between index.html and app.js so that drift fails the build.

func appJS(t *testing.T) string {
	t.Helper()
	b, err := StaticFS.ReadFile("static/js/app.js")
	if err != nil {
		t.Fatalf("read app.js: %v", err)
	}
	return string(b)
}

// TestTOTPSettingsMarkupExists checks every element the TOTP settings handlers
// address is present in the shipped HTML.
func TestTOTPSettingsMarkupExists(t *testing.T) {
	html := string(IndexHTML)
	for _, id := range []string{
		"totp-settings",
		"totp-disabled-section",
		"totp-enabled-section",
		"totp-setup-section",
		"totp-disable-section",
		"totp-secret-display",
		"totp-otpauth-uri",
		"totp-qr-wrap",
		"totp-qr-img",
		"totp-backup-codes",
		"totp-verify-code",
		"totp-disable-code",
	} {
		if !regexp.MustCompile(`id="` + regexp.QuoteMeta(id) + `"`).MatchString(html) {
			t.Errorf("index.html is missing id=%q, which app.js addresses by ID", id)
		}
	}
}

// TestClickActionsAreRegistered checks every data-action in the static markup
// resolves to a handler in the CLICK_ACTIONS registry. A button wired to a
// missing action fails silently at runtime — the dispatcher returns early.
func TestClickActionsAreRegistered(t *testing.T) {
	js := appJS(t)

	start := regexp.MustCompile(`(?m)^const CLICK_ACTIONS = \{`).FindStringIndex(js)
	if start == nil {
		t.Fatal("could not locate the CLICK_ACTIONS registry in app.js")
	}
	end := regexp.MustCompile(`(?m)^\};`).FindStringIndex(js[start[1]:])
	if end == nil {
		t.Fatal("could not locate the end of the CLICK_ACTIONS registry")
	}
	registry := js[start[1] : start[1]+end[0]]

	seen := map[string]bool{}
	for _, m := range regexp.MustCompile(`data-action="([A-Za-z0-9_]+)"`).FindAllStringSubmatch(string(IndexHTML), -1) {
		action := m[1]
		if seen[action] {
			continue
		}
		seen[action] = true
		if !regexp.MustCompile(`(?m)^\s*` + regexp.QuoteMeta(action) + `\s*:`).MatchString(registry) {
			t.Errorf("index.html wires data-action=%q but CLICK_ACTIONS has no such handler", action)
		}
	}
	if len(seen) == 0 {
		t.Fatal("found no data-action attributes in index.html — the scan is broken")
	}
}

// TestNoThirdPartyTOTPQR guards the regression this PR fixes: rendering the
// enrolment QR through an external service sent the otpauth URL — which carries
// the TOTP secret — off-box, and broke the offline-by-default guarantee in
// embed.go.
func TestNoThirdPartyTOTPQR(t *testing.T) {
	if regexp.MustCompile(`api\.qrserver\.com|chart\.googleapis\.com/chart\?.*qr`).MatchString(appJS(t)) {
		t.Error("app.js builds a TOTP QR code through a third-party service; the secret must not leave the instance")
	}
}

// ---- the sign-in page ----
//
// login.html, auth.js and i18n.js are three files that must agree. A stray brace
// in auth.js once stopped the script from running at all; the page then fell
// back to the local form and the identity provider's frame never appeared, with
// no error anywhere. These tests pin what the files promise each other.

func staticFile(t *testing.T, name string) string {
	t.Helper()
	b, err := StaticFS.ReadFile("static/" + name)
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return string(b)
}

func uniqueMatches(re, s string) []string {
	seen := map[string]bool{}
	var out []string
	for _, m := range regexp.MustCompile(re).FindAllStringSubmatch(s, -1) {
		if !seen[m[1]] {
			seen[m[1]] = true
			out = append(out, m[1])
		}
	}
	return out
}

// Every element auth.js looks up by id is on the page; a missing one throws and
// stops the script half way through.
func TestLoginScriptElementsExist(t *testing.T) {
	js, html := staticFile(t, "js/auth.js"), string(LoginHTML)
	ids := uniqueMatches(`\$\('([A-Za-z0-9_-]+)'\)`, js)
	if len(ids) < 10 {
		t.Fatalf("found only %d element lookups in auth.js; the scan is broken", len(ids))
	}
	for _, id := range ids {
		if !regexp.MustCompile(`id="` + regexp.QuoteMeta(id) + `"`).MatchString(html) {
			t.Errorf("auth.js looks up #%s but login.html has no such element", id)
		}
	}
}

// Every button on the page that carries data-action has a branch in auth.js.
func TestLoginActionsAreHandled(t *testing.T) {
	js, html := staticFile(t, "js/auth.js"), string(LoginHTML)
	actions := uniqueMatches(`data-action="([A-Za-z0-9_]+)"`, html)
	if len(actions) == 0 {
		t.Fatal("found no data-action attributes in login.html; the scan is broken")
	}
	for _, a := range actions {
		if !regexp.MustCompile(`act === '` + regexp.QuoteMeta(a) + `'`).MatchString(js) {
			t.Errorf("login.html wires data-action=%q but auth.js has no branch for it", a)
		}
	}
	// the script also creates this button's action itself
	if !regexp.MustCompile(`act === 'reloadPage'`).MatchString(js) {
		t.Error("auth.js lost its reloadPage action, used by the connection-error screen")
	}
}

// Every script and stylesheet the page loads is shipped.
func TestLoginAssetsAreShipped(t *testing.T) {
	html := string(LoginHTML)
	refs := append(uniqueMatches(`src="/static/([^"?]+)`, html), uniqueMatches(`href="/static/([^"?]+)`, html)...)
	if len(refs) < 4 {
		t.Fatalf("found only %d assets in login.html; the scan is broken", len(refs))
	}
	for _, r := range refs {
		if _, err := StaticFS.ReadFile("static/" + r); err != nil {
			t.Errorf("login.html loads /static/%s but it is not embedded", r)
		}
	}
}

// Every text key the page or its script asks for exists, so no raw key name is
// ever shown to a person.
func TestLoginTextKeysExist(t *testing.T) {
	i18n := staticFile(t, "js/i18n.js")
	en := i18n[regexp.MustCompile(`(?m)^  en: \{`).FindStringIndex(i18n)[0]:]
	keys := uniqueMatches(`data-i18n[a-z-]*="([A-Za-z0-9_]+)"`, string(LoginHTML))
	keys = append(keys, uniqueMatches(`\bt\('([A-Za-z0-9_]+)'\)`, staticFile(t, "js/auth.js"))...)
	if len(keys) < 15 {
		t.Fatalf("found only %d text keys; the scan is broken", len(keys))
	}
	for _, k := range keys {
		if !regexp.MustCompile(`(?m)^    ` + regexp.QuoteMeta(k) + `:`).MatchString(en) {
			t.Errorf("the sign-in page uses the text key %q but i18n.js does not define it", k)
		}
	}
}

// Signing out must land on the page that asks the provider for a fresh sign-in;
// landing on a plain /login would sign the person straight back in.
func TestLogoutLandsOnAFreshSignIn(t *testing.T) {
	if !regexp.MustCompile(`location\.replace\('/login\?signed_out=1'\)`).MatchString(appJS(t)) {
		t.Error("doLogout no longer sends the browser to /login?signed_out=1")
	}
	if !regexp.MustCompile(`loadSSOFrame\(/\[\?&\]signed_out=1`).MatchString(staticFile(t, "js/auth.js")) {
		t.Error("auth.js no longer loads the sign-in frame with a forced fresh sign-in after ?signed_out=1")
	}
}

// ---- uploading books ----

// The upload script looks elements up by id and index.html wires its actions;
// a drift would leave the Add books button or the drop zone silently dead.
func TestUploadMarkupAndScriptAgree(t *testing.T) {
	js, html := appJS(t), string(IndexHTML)
	for _, id := range []string{"upload-input", "upload-panel", "upload-list", "upload-overlay"} {
		if !regexp.MustCompile(`id="` + id + `"`).MatchString(html) {
			t.Errorf("index.html has no #%s, which the upload script uses", id)
		}
		if !regexp.MustCompile(`getElementById\('` + id + `'\)`).MatchString(js) {
			t.Errorf("app.js never looks up #%s; the markup is dead", id)
		}
	}
	// every change handler the page declares exists
	start := regexp.MustCompile(`(?m)^const CHANGE_ACTIONS = \{`).FindStringIndex(js)
	if start == nil {
		t.Fatal("could not locate CHANGE_ACTIONS")
	}
	end := regexp.MustCompile(`(?m)^\};`).FindStringIndex(js[start[1]:])
	registry := js[start[1] : start[1]+end[0]]
	for _, a := range uniqueMatches(`data-action-change="([A-Za-z0-9_]+)"`, html) {
		if !regexp.MustCompile(`(?m)^\s*` + a + `\s*:`).MatchString(registry) {
			t.Errorf("index.html declares data-action-change=%q but CHANGE_ACTIONS has no handler", a)
		}
	}
}

// Every text key the upload UI shows is defined.
func TestUploadTextKeysExist(t *testing.T) {
	i18n := staticFile(t, "js/i18n.js")
	en := i18n[regexp.MustCompile(`(?m)^  en: \{`).FindStringIndex(i18n)[0]:]
	keys := uniqueMatches(`t\('(upload_[a-z_]+|download_book)'`, appJS(t))
	keys = append(keys, uniqueMatches(`data-i18n="(upload_[a-z_]+)"`, string(IndexHTML))...)
	if len(keys) < 8 {
		t.Fatalf("found only %d upload text keys; the scan is broken", len(keys))
	}
	for _, k := range keys {
		if !regexp.MustCompile(`(?m)^    ` + k + `:`).MatchString(en) {
			t.Errorf("the upload UI uses the text key %q but i18n.js does not define it", k)
		}
	}
}

// File names reach the page as text, never as markup: the upload list is built
// with textContent. A file called <img onerror=...> must stay inert.
func TestUploadListNeverUsesInnerHTMLForFileNames(t *testing.T) {
	js := appJS(t)
	from := regexp.MustCompile(`function uploadRow\(`).FindStringIndex(js)
	to := regexp.MustCompile(`function enqueueUploads\(`).FindStringIndex(js)
	if from == nil || to == nil || to[0] < from[0] {
		t.Fatal("could not locate uploadRow")
	}
	if regexp.MustCompile(`innerHTML|insertAdjacentHTML|outerHTML`).MatchString(js[from[0]:to[0]]) {
		t.Error("uploadRow must build the row with textContent, not HTML: file names are untrusted")
	}
	if !regexp.MustCompile(`name\.textContent = entry\.file\.name`).MatchString(js) {
		t.Error("the file name should be set through textContent")
	}
}

// With single sign-on on, Settings must not offer Librarr's own user management
// or authenticator-app setup: the identity provider owns both. The markup stays
// for installs without it; the page decides from /api/config's oidc_enabled.
func TestSettingsHidesLocalAccountSectionsUnderSSO(t *testing.T) {
	js, html := appJS(t), string(IndexHTML)
	if !regexp.MustCompile(`id="user-mgmt-card"`).MatchString(html) {
		t.Fatal("index.html lost #user-mgmt-card, the whole User Management card")
	}
	from := regexp.MustCompile(`async function loadSettings\(`).FindStringIndex(js)
	if from == nil {
		t.Fatal("could not locate loadSettings")
	}
	end := regexp.MustCompile(`(?m)^\}`).FindStringIndex(js[from[0]:])
	body := js[from[0] : from[0]+end[0]]
	for _, want := range []string{
		`oidc_enabled`,
		`getElementById('user-mgmt-card')`,
		`if (!sso) loadTOTPStatus()`,
		`loadUsers()`,
		`loadInviteCodes()`,
	} {
		if !regexp.MustCompile(regexp.QuoteMeta(want)).MatchString(body) {
			t.Errorf("loadSettings no longer contains %q", want)
		}
	}
	// the user list and invite codes are only loaded when sso is off
	if m := regexp.MustCompile(`(?s)if \(!sso\) \{(.*?)\n    \}`).FindStringSubmatch(body); m == nil ||
		!regexp.MustCompile(`loadUsers\(\)`).MatchString(m[1]) || !regexp.MustCompile(`loadInviteCodes\(\)`).MatchString(m[1]) {
		t.Error("loadUsers and loadInviteCodes must be inside the `if (!sso)` block")
	}
}

// Settings holds server configuration, so only admins see it. Both Settings
// buttons start hidden and are revealed by applyRoleVisibility; switching to the
// tab by any other route is refused for anyone whose role is known and not admin.
func TestSettingsIsAdminOnlyInTheUI(t *testing.T) {
	js, html := appJS(t), string(IndexHTML)
	buttons := regexp.MustCompile(`<button[^>]*data-arg="settings"[^>]*>`).FindAllString(html, -1)
	if len(buttons) < 1 {
		t.Fatal("the Settings button is missing from the navigation")
	}
	for _, b := range buttons {
		if !regexp.MustCompile(`data-admin-only`).MatchString(b) || !regexp.MustCompile(`class="[^"]*\bhidden\b`).MatchString(b) {
			t.Errorf("a Settings button is visible to everyone or not marked admin-only: %s", b)
		}
	}
	for _, want := range []string{
		`function isAdminOrOpen()`,
		`function applyRoleVisibility()`,
		`querySelectorAll('[data-admin-only]')`,
		`if (tab === 'settings' && !isAdminOrOpen()) tab = 'search';`,
	} {
		if !regexp.MustCompile(regexp.QuoteMeta(want)).MatchString(js) {
			t.Errorf("app.js no longer contains %q", want)
		}
	}
	// the buttons are revealed once the role is known: after the user header is set, and when there are no accounts
	if n := len(regexp.MustCompile(`applyRoleVisibility\(\);`).FindAllString(js, -1)); n < 3 {
		t.Errorf("applyRoleVisibility is called %d times; it must run for a signed-in user, a signed-out header, and an instance without accounts", n)
	}
}

// The app shell: a sidebar with grouped navigation, a top bar and a phone bottom
// bar. They share the .nav-tab buttons, so switchTab keeps every one in step.
func TestAppShellContract(t *testing.T) {
	html, js := string(IndexHTML), appJS(t)
	for _, id := range []string{`id="sidebar"`, `id="main-nav"`, `id="page-title"`, `id="quick-search"`, `id="bottom-nav"`, `id="content"`, `id="topbar-add"`, `id="sidebar-scrim"`} {
		if !regexp.MustCompile(id).MatchString(html) {
			t.Errorf("index.html lost %s", id)
		}
	}
	if !regexp.MustCompile(`/static/css/shell\.css`).MatchString(html) {
		t.Error("index.html does not load shell.css")
	}
	// every navigation button names its tab, and each tab has a panel
	for _, m := range regexp.MustCompile(`data-action="switchTab" data-arg="(\w+)" data-tab="(\w+)"`).FindAllStringSubmatch(html, -1) {
		if m[1] != m[2] {
			t.Errorf("nav button data-arg=%q but data-tab=%q", m[1], m[2])
		}
		if !regexp.MustCompile(`id="tab-` + m[1] + `"`).MatchString(html) {
			t.Errorf("nav button for %q has no #tab-%s panel", m[1], m[1])
		}
	}
	// the bottom bar offers the menu, which must open the drawer
	if !regexp.MustCompile(`(?s)id="bottom-nav".*?data-action="toggleMobileNav"`).MatchString(html) {
		t.Error("the bottom bar has no Menu button to open the sidebar drawer")
	}
	for _, want := range []string{`function quickSearch(`, `document.body.dataset.tab = tab`, `aria-current`, `function setMobileNav(`} {
		if !regexp.MustCompile(regexp.QuoteMeta(want)).MatchString(js) {
			t.Errorf("app.js no longer contains %q", want)
		}
	}
	// the sign-in page must not pick up the app shell's styles
	login := string(LoginHTML)
	if regexp.MustCompile(`shell\.css`).MatchString(login) {
		t.Error("login.html must not load shell.css")
	}
}
