package api

import (
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/JeremiahM37/librarr/internal/config"
)

func withRoles(c map[string]any, roles ...string) map[string]any {
	list := make([]any, len(roles))
	for i, r := range roles {
		list[i] = r
	}
	c["roles"] = list
	return c
}

func sessionTokenOf(rr *httptest.ResponseRecorder) string {
	for _, c := range rr.Result().Cookies() {
		if c.Name == sessionCookieName && c.Value != "" {
			return c.Value
		}
	}
	return ""
}

func roleOf(t *testing.T, e *flowEnv, username string) string {
	t.Helper()
	u, err := e.db.GetUserByUsername(username)
	if err != nil {
		t.Fatalf("no user %q: %v", username, err)
	}
	return u.Role
}

func rolesConfig(c *config.Config) {
	c.OIDCAdminRole = "librarr_admin"
	c.OIDCAdminUsers = []string{"bootstrap@example.com"} // must be ignored once the provider owns roles
}

func TestRolesFromClaimsReadsEveryUsualPlace(t *testing.T) {
	cases := []struct {
		name  string
		claim map[string]any
		extra string
		want  []string
	}{
		{"roles list", map[string]any{"roles": []any{"Librarr_Admin", "x"}}, "", []string{"librarr_admin", "x"}},
		{"permissions list", map[string]any{"permissions": []any{"librarr_admin"}}, "", []string{"librarr_admin"}},
		{"zitadel generic", map[string]any{"urn:zitadel:iam:org:project:roles": map[string]any{"librarr_admin": map[string]any{"123": "example.com"}}}, "", []string{"librarr_admin"}},
		{"zitadel for one project", map[string]any{"urn:zitadel:iam:org:project:4242:roles": map[string]any{"librarr_admin": map[string]any{}}}, "", []string{"librarr_admin"}},
		{"custom list", map[string]any{"https://librarr/roles": []any{"librarr_admin"}}, "https://librarr/roles", []string{"librarr_admin"}},
		{"custom object", map[string]any{"groups": map[string]any{"librarr_admin": true}}, "groups", []string{"librarr_admin"}},
		{"custom single string", map[string]any{"role": "librarr_admin"}, "role", []string{"librarr_admin"}},
		{"duplicates and blanks collapse", map[string]any{"roles": []any{"a", "A", " ", ""}, "permissions": []any{"a"}}, "", []string{"a"}},
		{"unrelated claims are not roles", map[string]any{"email": "a@b", "groups": []any{"librarr_admin"}, "name": "x"}, "", nil},
		{"wrong types are ignored", map[string]any{"roles": 7, "permissions": []any{1, nil, true}}, "", nil},
		{"nothing at all", nil, "", nil},
	}
	for _, c := range cases {
		if got := rolesFromClaims(c.claim, c.extra); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}

func TestProviderRoleDecidesAdminAtCreation(t *testing.T) {
	e := newFlowEnv(t, rolesConfig)
	e.login(t, false, withRoles(person("s-1", "boss@example.com", "boss@example.com"), "librarr_admin"))
	e.login(t, false, person("s-2", "reader@example.com", "reader@example.com")) // no role: the first user is not admin by being first
	e.login(t, false, person("s-3", "bootstrap@example.com", "bootstrap@example.com"))
	for name, want := range map[string]string{"boss@example.com": "admin", "reader@example.com": "user", "bootstrap@example.com": "user"} {
		if got := roleOf(t, e, name); got != want {
			t.Errorf("%s: role %q, want %q (OIDC_ADMIN_USERS must not apply when the provider owns roles)", name, got, want)
		}
	}
}

func TestRoleFollowsTheProviderOnEveryLogin(t *testing.T) {
	e := newFlowEnv(t, rolesConfig)
	e.login(t, false, withRoles(person("a", "ann@example.com", "ann@example.com"), "librarr_admin"))
	e.login(t, false, withRoles(person("b", "bob@example.com", "bob@example.com"), "librarr_admin"))
	e.login(t, false, person("c", "cy@example.com", "cy@example.com"))

	// granted in the provider: promoted at the next sign-in
	e.login(t, false, withRoles(person("c", "cy@example.com", "cy@example.com"), "LIBRARR_ADMIN"))
	if got := roleOf(t, e, "cy@example.com"); got != "admin" {
		t.Fatalf("cy was granted the role but is %q", got)
	}

	// withdrawn: demoted, and the sessions they already had stop working
	old := sessionTokenOf(e.login(t, false, withRoles(person("b", "bob@example.com", "bob@example.com"), "librarr_admin")))
	if _, ok := e.sessions.Get(old); !ok {
		t.Fatal("setup: bob's session should be valid")
	}
	fresh := e.login(t, false, person("b", "bob@example.com", "bob@example.com"))
	if got := roleOf(t, e, "bob@example.com"); got != "user" {
		t.Fatalf("bob lost the role but is %q", got)
	}
	if _, ok := e.sessions.Get(old); ok {
		t.Error("a demoted person's older session still works with the old admin role")
	}
	if data, ok := e.sessions.Get(sessionTokenOf(fresh)); !ok || data.Role != "user" {
		t.Errorf("the new session should carry the new role: %+v ok=%v", data, ok)
	}
	if got := roleOf(t, e, "ann@example.com"); got != "admin" {
		t.Errorf("ann is untouched and should stay admin, got %q", got)
	}
}

func TestTheLastAdminIsNeverDemoted(t *testing.T) {
	e := newFlowEnv(t, rolesConfig)
	e.login(t, false, withRoles(person("a", "ann@example.com", "ann@example.com"), "librarr_admin"))
	// the provider stops sending the role (a misconfiguration or an accident): Librarr must stay manageable
	rr := e.login(t, false, person("a", "ann@example.com", "ann@example.com"))
	if got := roleOf(t, e, "ann@example.com"); got != "admin" {
		t.Fatalf("the only admin was demoted to %q", got)
	}
	if !hasSession(rr) {
		t.Error("the only admin should still be able to sign in")
	}
}

func TestRolesAreIgnoredUnlessConfigured(t *testing.T) {
	e := newFlowEnv(t, nil) // no OIDC_ADMIN_ROLE
	id, _ := e.db.CreateUser("ann@example.com", "x", "admin")
	if err := e.db.LinkOIDCIdentity(e.cfg.OIDCIssuer, "a", id); err != nil {
		t.Fatal(err)
	}
	e.login(t, false, person("a", "ann@example.com", "ann@example.com")) // carries no roles
	if got := roleOf(t, e, "ann@example.com"); got != "admin" {
		t.Errorf("without OIDC_ADMIN_ROLE nothing may change roles, got %q", got)
	}
	e.login(t, false, withRoles(person("z", "zed@example.com", "zed@example.com"), "librarr_admin"))
	if got := roleOf(t, e, "zed@example.com"); got != "user" {
		t.Errorf("a role claim must mean nothing when OIDC_ADMIN_ROLE is unset, got %q", got)
	}
}

func TestRoleCanComeFromACustomClaim(t *testing.T) {
	e := newFlowEnv(t, func(c *config.Config) { c.OIDCAdminRole = "librarr_admin"; c.OIDCRoleClaim = "https://librarr/groups" })
	c := person("s", "dee@example.com", "dee@example.com")
	c["https://librarr/groups"] = []any{"librarr_admin"}
	e.login(t, false, c)
	if got := roleOf(t, e, "dee@example.com"); got != "admin" {
		t.Errorf("custom claim: role %q", got)
	}
	// and Zitadel's own project-role claim, which is what Warden sends
	e2 := newFlowEnv(t, rolesConfig)
	z := person("s", "eve@example.com", "eve@example.com")
	z["urn:zitadel:iam:org:project:roles"] = map[string]any{"librarr_admin": map[string]any{"1": "example.com"}}
	e2.login(t, false, z)
	if got := roleOf(t, e2, "eve@example.com"); got != "admin" {
		t.Errorf("zitadel claim: role %q", got)
	}
}
