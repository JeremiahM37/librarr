import { FormEvent, StrictMode, useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import {
  api,
  authStatus,
  setUnauthorizedHandler,
  type Author,
  type AuthorCheckResult,
  type AuthStatus,
  type MediaType,
  type Profile,
  type WantedOutcome,
  type WantedState,
  type WishlistItem,
} from "./api";
import { Library } from "./Library";
import { Downloads } from "./Downloads";
import { AuthSettings } from "./AuthSettings";
import { AccountSettings } from "./AccountSettings";
import { GeneralSettings } from "./GeneralSettings";
import { formatDate, locales, useTranslation, type Locale } from "./i18n";
import { Search, type SearchIntent } from "./Search";
import "./style.css";

type Tab = "search" | "library" | "downloads" | "wishlist" | "settings";
type AuthView = "login" | "register" | "totp";
const oidcLoginPath = "/auth/oidc/login";
// Set on explicit sign-out so the login page doesn't bounce straight back to
// the identity provider, which would sign the browser in again.
const signedOutKey = "librarr_signed_out";
function readSignedOut(): boolean {
  try {
    return sessionStorage.getItem(signedOutKey) === "1";
  } catch {
    return false;
  }
}
function writeSignedOut(value: boolean): void {
  try {
    if (value) sessionStorage.setItem(signedOutKey, "1");
    else sessionStorage.removeItem(signedOutKey);
  } catch {
    // Storage unavailable: the login page just redirects as usual.
  }
}
const tabs: readonly Tab[] = [
  "search",
  "library",
  "downloads",
  "wishlist",
  "settings",
];

interface LoginResponse {
  success?: boolean;
  username?: string;
  role?: "admin" | "user";
  needs_totp?: boolean;
  session_pending?: string;
  backup_code_used?: boolean;
  redirect?: string;
  error?: string;
}
interface RegisterResponse {
  success?: boolean;
  token?: string;
  username?: string;
  role?: "admin" | "user";
  error?: string;
}

function App(): React.JSX.Element {
  const { t, locale, setLanguage } = useTranslation();
  const [auth, setAuth] = useState<AuthStatus | null>(null);
  const [tab, setTab] = useState<Tab>("search");
  const [mobileNav, setMobileNav] = useState(false);
  const [navVersion, setNavVersion] = useState(0);
  const [searchIntent, setSearchIntent] = useState<SearchIntent>();
  useEffect(() => {
    function keys(e: KeyboardEvent) {
      if ((e.ctrlKey || e.metaKey) && e.key === "k") {
        e.preventDefault();
        setTab("search");
        requestAnimationFrame(() =>
          document.getElementById("search-input")?.focus(),
        );
      }
    }
    window.addEventListener("keydown", keys);
    return () => window.removeEventListener("keydown", keys);
  }, []);
  const [notice, setNotice] = useState("");
  const refreshAuth = async (): Promise<void> =>
    setAuth(await authStatus());
  useEffect(() => {
    void refreshAuth().catch((e: unknown) =>
      setNotice(e instanceof Error ? e.message : t("unable_to_reach")),
    );
  }, []);
  useEffect(() => {
    setUnauthorizedHandler(() =>
      setAuth((previous) => ({
        ...previous,
        has_users: previous?.has_users ?? true,
        oidc_enabled: previous?.oidc_enabled ?? false,
        authenticated: false,
      })),
    );
    return () => setUnauthorizedHandler(undefined);
  }, []);
  // However the user got back in (the SSO button, a dashboard link, the
  // proxy), a later session expiry should redirect again, not show the
  // signed-out screen.
  useEffect(() => {
    if (auth?.authenticated) writeSignedOut(false);
  }, [auth?.authenticated]);
  if (auth === null)
    return (
      <main className="p-8 text-slate-200" aria-busy="true">
        {notice ? (
          <>
            <p role="alert">{notice}</p>
            <button
              onClick={() => {
                setNotice("");
                void refreshAuth().catch((e) => setNotice(String(e)));
              }}
            >
              {t("retry")}
            </button>
          </>
        ) : (
          t("loading_app")
        )}
      </main>
    );
  if (!auth.authenticated)
    return (
      <AuthScreen
        auth={auth}
        onAuthenticated={refreshAuth}
        notice={notice}
        setNotice={setNotice}
      />
    );
  return (
    <div
      id="app"
      className="min-h-screen bg-slate-950 text-slate-200 font-sans"
    >
      <Toast text={notice} />
      <header className="relative bg-slate-900 border-b border-slate-800">
        <div className="max-w-7xl mx-auto px-4 py-3 flex flex-wrap justify-between gap-x-3">
          <div className="flex items-center gap-2">
            <button
              className="hamburger-btn"
              data-action="toggleMobileNav"
              aria-label={t("nav_menu")}
              aria-expanded={mobileNav}
              aria-controls="main-nav"
              onClick={() => setMobileNav(!mobileNav)}
            >
              ☰
            </button>
            <img src="/static/logo.svg" alt="" aria-hidden="true" className="h-7 w-7" />
            <h1 className="text-lg font-bold text-white">Librarr</h1>
          </div>
          <div className="ml-auto flex gap-2 sm:gap-3 items-center text-sm sm:text-base">
            <select
              id="language-select"
              data-action="selectLanguage"
              aria-label={t("language")}
              value={locale}
              onChange={(event) => setLanguage(event.target.value as Locale)}
              className="bg-slate-900 text-slate-200 border border-slate-700 rounded px-1 py-0.5 text-sm"
            >
              {/* Short codes keep the header on one line on phones, as the
                  old EN/RU toggle did; the native name is the tooltip. */}
              {locales.map(({ code, label }) => (
                <option key={code} value={code} lang={code} title={label}>
                  {code.toUpperCase()}
                </option>
              ))}
            </select>
            <span id="header-username">{auth.username}</span>
            <span id="header-role">
              {auth.role && t(`role_${auth.role}`).toLowerCase()}
            </span>
            <button
              data-action="doLogout"
              onClick={() =>
                void api<{ logout_url?: string }>("/api/logout", {
                  method: "POST",
                })
                  .then((result) => {
                    writeSignedOut(true);
                    // SSO sessions also end at the identity provider (or
                    // the proxy), or it would sign the browser back in.
                    if (result.logout_url)
                      window.location.assign(result.logout_url);
                    else setAuth({ ...auth, authenticated: false });
                  })
                  .catch((e) => setNotice(String(e)))
              }
            >
              {t("sign_out")}
            </button>
          </div>
        </div>
        <nav
          id="main-nav"
          aria-label={t("nav_primary")}
          className={`max-w-7xl mx-auto px-2 flex flex-wrap gap-1 ${mobileNav ? "mobile-open" : ""}`}
        >
          {tabs.map((item) => (
            <button
              key={item}
              data-action="switchTab"
              data-arg={item}
              data-tab={item}
              onClick={() => {
                setTab(item);
                setNavVersion((x) => x + 1);
                setMobileNav(false);
              }}
              className={`nav-tab px-2 py-2 ${tab === item ? "active" : ""}`}
            >
              {t(
                (
                  {
                    search: "nav_search",
                    library: "nav_library",
                    downloads: "nav_downloads",
                    wishlist: "nav_wishlist",
                    settings: "nav_settings",
                  } as const
                )[item],
              )}
            </button>
          ))}
        </nav>
      </header>
      <main className="max-w-7xl mx-auto p-4">
        <Search
          setNotice={setNotice}
          intent={searchIntent}
          active={tab === "search"}
        />
        {tab === "wishlist" && (
          <Wanted
            key={navVersion}
            admin={auth.role === "admin"}
            setNotice={setNotice}
            onSearch={(query, media) => {
              setSearchIntent({ query, media, sequence: Date.now() });
              setTab("search");
            }}
          />
        )}
        {tab === "settings" && (
          <Settings
            admin={auth.role === "admin"}
            sso={auth.auth_source === "oidc"}
            setNotice={setNotice}
          />
        )}
        {tab === "library" && <Library setNotice={setNotice} />}
        {tab === "downloads" && <Downloads setNotice={setNotice} />}
      </main>
    </div>
  );
}

function Toast({ text }: { text: string }): React.JSX.Element {
  return (
    <div
      id="toast-container"
      aria-live="polite"
      className="fixed bottom-4 right-4 z-50"
    >
      {text && (
        <p className="bg-slate-800 border border-slate-600 rounded-lg px-4 py-3">
          {text}
        </p>
      )}
    </div>
  );
}

function AuthScreen({
  auth,
  onAuthenticated,
  notice,
  setNotice,
}: {
  auth: AuthStatus;
  onAuthenticated: () => Promise<void>;
  notice: string;
  setNotice: (message: string) => void;
}): React.JSX.Element {
  const { t } = useTranslation();
  // Without accounts the page offers to create the admin, unless the server is
  // already protected by AUTH_USERNAME or an API key and wants a sign-in first.
  const firstRun = auth.setup_required ?? !auth.has_users;
  const [view, setView] = useState<AuthView>(firstRun ? "register" : "login");
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [invite, setInvite] = useState("");
  const [code, setCode] = useState("");
  const [pending, setPending] = useState("");
  const [busy, setBusy] = useState(false);
  useEffect(
    () => setView(firstRun ? "register" : "login"),
    [firstRun],
  );
  // With LOCAL_AUTH_DISABLED everyone signs in through SSO, except local
  // admins, who open /login?local=1. First-run setup is always local.
  const ssoOnly =
    auth.has_users &&
    auth.oidc_enabled &&
    auth.local_login_enabled === false &&
    new URLSearchParams(window.location.search).get("local") !== "1";
  const [signedOut] = useState(readSignedOut);
  const autoRedirect = ssoOnly && !signedOut;
  useEffect(() => {
    if (autoRedirect) window.location.assign(oidcLoginPath);
  }, [autoRedirect]);
  const ssoLabel = t("login_with", {
    provider: auth.oidc_provider_name || "SSO",
  });
  async function login(event: FormEvent): Promise<void> {
    event.preventDefault();
    if (!username.trim() || !password)
      return setNotice(t("err_credentials_required"));
    setBusy(true);
    try {
      const result = await api<LoginResponse>("/api/login", {
        method: "POST",
        body: JSON.stringify({ username: username.trim(), password }),
      });
      if (result.redirect) {
        // An SSO account: hand off to the identity provider.
        window.location.assign(result.redirect);
        return;
      }
      if (!result.success)
        return setNotice(result.error ?? t("err_invalid_credentials"));
      if (result.needs_totp) {
        setPending(result.session_pending ?? "");
        setCode("");
        setView("totp");
        return;
      }
      await onAuthenticated();
      setNotice(t("signed_in"));
    } catch (e) {
      setNotice(e instanceof Error ? e.message : t("err_connection"));
    } finally {
      setBusy(false);
    }
  }
  async function register(event: FormEvent): Promise<void> {
    event.preventDefault();
    if (!username.trim() || !password)
      return setNotice(t("err_credentials_required"));
    setBusy(true);
    try {
      const result = await api<RegisterResponse>("/api/register", {
        method: "POST",
        body: JSON.stringify({
          username: username.trim(),
          password,
          ...(invite.trim() ? { invite_code: invite.trim() } : {}),
        }),
      });
      if (!result.success)
        return setNotice(result.error ?? t("registration_failed"));
      if (result.token) {
        await onAuthenticated();
        setNotice(t("admin_created"));
      } else {
        setPassword("");
        setInvite("");
        setView("login");
        setNotice(t("account_created"));
      }
    } catch (e) {
      setNotice(e instanceof Error ? e.message : t("err_connection"));
    } finally {
      setBusy(false);
    }
  }
  async function verifyTOTP(event: FormEvent): Promise<void> {
    event.preventDefault();
    if (!code.trim()) return setNotice(t("totp_enter_code"));
    setBusy(true);
    try {
      const result = await api<LoginResponse>("/api/login/totp", {
        method: "POST",
        body: JSON.stringify({ session_pending: pending, code: code.trim() }),
      });
      if (!result.success)
        return setNotice(result.error ?? t("err_invalid_code"));
      await onAuthenticated();
      setNotice(t(result.backup_code_used ? "backup_code_used" : "signed_in"));
    } catch (e) {
      setNotice(e instanceof Error ? e.message : t("err_connection"));
    } finally {
      setBusy(false);
    }
  }
  return (
    <main
      id="login-modal"
      className="min-h-screen bg-slate-950 flex items-center justify-center p-4"
    >
      <Toast text={notice} />
      <section
        className="bg-slate-900 border border-slate-700 rounded-xl p-8 w-full max-w-md shadow-2xl"
        aria-labelledby="auth-title"
      >
        <h1 id="auth-title" className="text-xl font-bold text-white">
          Librarr
        </h1>
        <p id="login-subtitle" className="text-sm text-slate-400 mb-5">
          {view === "register"
            ? auth.has_users
              ? t("create_your_account")
              : t("create_admin_account")
            : view === "totp"
              ? t("s_totp_title")
              : t("login_subtitle")}
        </p>
        {ssoOnly && (
          <div id="sso-only" className="space-y-4">
            <p className="text-sm text-slate-300">
              {t(autoRedirect ? "sso_redirecting" : "signed_out")}
            </p>
            {!autoRedirect && (
              <a
                id="oidc-login-link"
                href={oidcLoginPath}
                onClick={() => writeSignedOut(false)}
                className="block text-center"
              >
                {ssoLabel}
              </a>
            )}
          </div>
        )}
        {firstRun && (
          <p id="first-run-banner" className="mb-4 text-sm text-indigo-200">
            {t("first_run_hint")}
          </p>
        )}
        {!ssoOnly && view === "login" && (
          <form id="login-form" onSubmit={login} className="space-y-4">
            <Field
              id="login-username"
              label={t("label_username")}
              value={username}
              onChange={setUsername}
              autoComplete="username"
            />
            <Field
              id="login-password"
              label={t("label_password")}
              value={password}
              onChange={setPassword}
              type="password"
              autoComplete="current-password"
            />
            <button type="submit" disabled={busy}>
              {t(busy ? "signing_in" : "login_sign_in")}
            </button>
            {auth.oidc_enabled && (
              <a
                id="oidc-login-link"
                href={oidcLoginPath}
                onClick={() => writeSignedOut(false)}
                className="block text-center"
              >
                {ssoLabel}
              </a>
            )}
            <p
              id="login-register-link"
              hidden={auth.local_login_enabled === false || !auth.has_users}
            >
              {t("login_no_account")}{" "}
              <button
                type="button"
                data-action="showRegisterForm"
                onClick={() => setView("register")}
              >
                {t("register")}
              </button>
            </p>
          </form>
        )}
        {!ssoOnly && view === "register" && (
          <form id="register-form" onSubmit={register} className="space-y-4">
            <Field
              id="register-username"
              label={t("label_username")}
              value={username}
              onChange={setUsername}
              autoComplete="username"
            />
            <Field
              id="register-password"
              label={t("label_password")}
              value={password}
              onChange={setPassword}
              type="password"
              autoComplete="new-password"
            />
            <Field
              id="register-invite-code"
              label={t("invite_code")}
              value={invite}
              onChange={setInvite}
              hidden={!auth.has_users}
            />
            <button type="submit" disabled={busy}>
              {t(busy ? "creating_account" : "create_account")}
            </button>
            {auth.has_users && (
              <button
                type="button"
                data-action="showLoginForm"
                onClick={() => setView("login")}
              >
                {t("back_to_login")}
              </button>
            )}
          </form>
        )}
        {!ssoOnly && view === "totp" && (
          <form id="totp-form" onSubmit={verifyTOTP} className="space-y-4">
            <Field
              id="totp-code"
              label={t("totp_code_label")}
              value={code}
              onChange={setCode}
              autoComplete="one-time-code"
            />
            <button type="submit" disabled={busy}>
              {t(busy ? "verifying" : "totp_verify")}
            </button>
            <button
              type="button"
              data-action="showLoginForm"
              onClick={() => {
                setPending("");
                setView("login");
              }}
            >
              {t("back_to_login")}
            </button>
          </form>
        )}
      </section>
    </main>
  );
}

function Field({
  id,
  label,
  value,
  onChange,
  type = "text",
  autoComplete,
  hidden = false,
}: {
  id: string;
  label: string;
  value: string;
  onChange: (value: string) => void;
  type?: string;
  autoComplete?: string;
  hidden?: boolean;
}): React.JSX.Element {
  if (hidden) return <></>;
  return (
    <label className="block">
      <span className="block text-sm mb-1">{label}</span>
      <input
        id={id}
        type={type}
        required
        value={value}
        autoComplete={autoComplete}
        onChange={(event) => onChange(event.target.value)}
        className="w-full bg-slate-800 border border-slate-600 rounded-lg px-3 py-2"
      />
    </label>
  );
}

function WantedOutcomeTable({
  outcome,
  dryRun,
}: {
  outcome: WantedOutcome;
  dryRun: boolean;
}): React.JSX.Element {
  const { t } = useTranslation();
  const decisions = outcome.decisions ?? [];
  return (
    <div data-wanted-outcome className="mt-3 border-t border-slate-800 pt-3">
      <p className="text-xs text-slate-300">
        <strong>{outcome.action ?? ""}</strong> — {outcome.reason ?? ""}
        {outcome.candidate && (
          <span className="text-slate-400"> ({outcome.candidate})</span>
        )}
        {dryRun && <span className="text-slate-500"> {t("dry_run")}</span>}
      </p>
      {decisions.length > 0 && (
        <div className="overflow-x-auto mt-2">
          <table
            className="text-xs w-full"
            data-wanted-decisions={decisions.length}
          >
            <thead className="text-slate-500">
              <tr>
                <th aria-label={t("wanted_accepted")}></th>
                <th>{t("item_format")}</th>
                <th>{t("wanted_score")}</th>
                <th>{t("wanted_release")}</th>
                <th>{t("wanted_decision")}</th>
              </tr>
            </thead>
            <tbody>
              {decisions.map((decision, index) => (
                <tr
                  key={`${decision.title ?? ""}:${decision.format ?? ""}:${index}`}
                  className={
                    decision.accepted ? "text-emerald-300" : "text-slate-400"
                  }
                >
                  <td>
                    {decision.accepted ? (decision.upgrade ? "↑" : "✓") : "✗"}
                  </td>
                  <td className="font-mono">
                    {(decision.format ?? "?").toUpperCase()}
                  </td>
                  <td>{Math.round(decision.score ?? 0)}</td>
                  <td title={decision.title ?? ""}>
                    {decision.title ?? ""}{" "}
                    <span className="text-slate-600">
                      {decision.source ?? ""}
                    </span>
                  </td>
                  <td>{decision.reason ?? ""}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}

const wantedStates: readonly WantedState[] = [
  "missing",
  "upgrade",
  "downloading",
  "satisfied",
  "unmonitored",
];

function Wanted({
  onSearch,
  admin,
  setNotice,
}: {
  admin: boolean;
  onSearch: (query: string, media: MediaType) => void;
  setNotice: (s: string) => void;
}): React.JSX.Element {
  const { t } = useTranslation();
  const [items, setItems] = useState<WishlistItem[]>([]);
  const [counts, setCounts] = useState<Record<string, number>>({});
  const [profiles, setProfiles] = useState<Profile[]>([]);
  const [filter, setFilter] = useState("");
  const [form, setForm] = useState(false);
  const [title, setTitle] = useState("");
  const [author, setAuthor] = useState("");
  const [media, setMedia] = useState<MediaType>("ebook");
  const [profileID, setProfileID] = useState(0);
  useEffect(() => {
    if (!form) return;
    function close(e: KeyboardEvent) {
      if (e.key === "Escape") setForm(false);
    }
    window.addEventListener("keydown", close);
    return () => window.removeEventListener("keydown", close);
  }, [form]);
  const [details, setDetails] = useState<
    Record<number, { outcome: WantedOutcome; dryRun: boolean }>
  >({});
  const [upgrades, setUpgrades] = useState(true);
  const load = async () => {
    try {
      const [wanted, quality] = await Promise.all([
        api<{
          items?: WishlistItem[];
          counts?: Record<string, number>;
          upgrades_enabled?: boolean;
        }>("/api/wishlist"),
        api<Profile[]>("/api/quality-profiles"),
      ]);
      setItems(wanted.items ?? []);
      setCounts(wanted.counts ?? {});
      setUpgrades(wanted.upgrades_enabled !== false);
      setProfiles(quality);
    } catch (e) {
      setNotice(e instanceof Error ? e.message : t("failed_load_wishlist"));
    }
  };
  useEffect(() => {
    void load();
  }, []);
  const patch = async (id: number, body: Partial<WishlistItem>) => {
    setItems((old) =>
      old.map((item) => (item.id === id ? { ...item, ...body } : item)),
    );
    try {
      await api(`/api/wishlist/${id}`, {
        method: "PATCH",
        body: JSON.stringify(body),
      });
      await load();
    } catch (e) {
      setNotice(e instanceof Error ? e.message : t("failed_save"));
      await load();
    }
  };
  const run = async (id: number, dryRun: boolean) => {
    try {
      const response = await api<{ outcome?: WantedOutcome }>(
        `/api/wishlist/${id}/search`,
        { method: "POST", body: JSON.stringify({ dry_run: dryRun }) },
      );
      const outcome = response.outcome ?? {};
      setDetails((previous) => ({ ...previous, [id]: { outcome, dryRun } }));
      setNotice(
        t("wanted_search_started", {
          reason: outcome.reason ?? outcome.action ?? "",
        }),
      );
      await load();
    } catch (e) {
      setNotice(e instanceof Error ? e.message : t("err_connection"));
    }
  };
  const shown = items.filter((item) => !filter || item.state === filter);
  const summary = items.length
    ? wantedStates
        .filter((state) => counts[state])
        .map(
          (state) =>
            `${counts[state]} ${t(`wanted_state_${state}`).toLowerCase()}`,
        )
        .join(" · ")
    : t("wanted_intro");
  return (
    <section id="tab-wishlist" className="tab-content active">
      <div className="flex flex-wrap gap-2 items-center">
        <h2>{t("wishlist_title")}</h2>
        <p id="wanted-summary">{summary}</p>
        <select
          id="wanted-filter"
          value={filter}
          onChange={(e) => setFilter(e.target.value)}
        >
          <option value="">{t("wanted_filter_all")}</option>
          {wantedStates.map((state) => (
            <option key={state} value={state}>
              {t(`wanted_state_${state}`)}
            </option>
          ))}
        </select>
        {admin && (
          <button
            id="wanted-search-all"
            data-action="runSchedulerNow"
            onClick={() =>
              void api("/api/scheduler/run?wait=1", { method: "POST" })
                .then(load)
                .catch((e) => setNotice(String(e)))
            }
          >
            {t("wanted_search_all")}
          </button>
        )}
        <button data-action="showWishlistForm" onClick={() => setForm(true)}>
          {t("wishlist_add_book")}
        </button>
      </div>
      {!upgrades && items.length > 0 && (
        <p id="wanted-upgrades-off">{t("wanted_upgrades_off")}</p>
      )}
      {form && (
        <form
          id="wishlist-form"
          onSubmit={(e) => {
            e.preventDefault();
            void api("/api/wishlist", {
              method: "POST",
              body: JSON.stringify({
                title,
                author,
                media_type: media,
                quality_profile_id: profileID,
              }),
            })
              .then(() => {
                setForm(false);
                setTitle("");
                return load();
              })
              .catch((e) => setNotice(String(e)));
          }}
        >
          <input
            id="wl-title"
            placeholder={t("ph_wishlist_title")}
            value={title}
            onChange={(e) => setTitle(e.target.value)}
            required
          />
          <input
            id="wl-author"
            placeholder={t("ph_wishlist_author")}
            value={author}
            onChange={(e) => setAuthor(e.target.value)}
          />
          <select
            id="wl-type"
            value={media}
            onChange={(e) => setMedia(e.target.value as MediaType)}
          >
            {(["ebook", "audiobook", "manga"] as const).map((x) => (
              <option key={x} value={x}>
                {t(`opt_${x}`)}
              </option>
            ))}
          </select>
          <select
            id="wl-profile"
            aria-label={t("quality_profile")}
            value={profileID}
            onChange={(e) => setProfileID(Number(e.target.value))}
          >
            <option value="0">{t("wanted_profile_default")}</option>
            {profiles
              .filter((p) => p.media_type === media)
              .map((p) => (
                <option key={p.id} value={p.id}>
                  {p.name}
                </option>
              ))}
          </select>
          <button data-action="addWishlistItem">{t("add")}</button>
          <button type="button" onClick={() => setForm(false)}>
            {t("cancel")}
          </button>
        </form>
      )}
      {!items.length && (
        <p id="wishlist-empty" className="p-8 text-center">
          {t("wanted_intro")}
        </p>
      )}
      <div id="wishlist-list">
        {shown.map((item) => (
          <article
            key={item.id}
            data-wanted-id={item.id}
            className="bg-slate-900 p-3"
          >
            <h4>{item.title}</h4>
            <span data-wanted-state={item.state ?? "missing"}>
              {t(`wanted_state_${item.state ?? "missing"}`)}
            </span>
            {item.current_format && (
              <span>
                {t("wanted_on_disk", {
                  format: item.current_format.toUpperCase(),
                })}
              </span>
            )}
            <p title={item.last_result}>{item.last_result}</p>
            <label>
              <input
                data-action-change="toggleWantedMonitored"
                type="checkbox"
                checked={item.monitored ?? true}
                onChange={(e) =>
                  void patch(item.id, { monitored: e.target.checked })
                }
              />
              {t("wanted_monitored")}
            </label>
            <select
              data-action-change="setWantedProfile"
              value={item.quality_profile_id ?? 0}
              onChange={(e) =>
                void patch(item.id, {
                  quality_profile_id: Number(e.target.value),
                })
              }
            >
              <option value="0">{t("wanted_profile_default")}</option>
              {profiles
                .filter((p) => p.media_type === item.media_type)
                .map((p) => (
                  <option key={p.id} value={p.id}>
                    {p.name}
                  </option>
                ))}
            </select>
            <button
              data-action="searchWishlistItem"
              onClick={() => onSearch(item.title, item.media_type)}
            >
              {t("wishlist_search")}
            </button>
            {admin && (
              <>
                <button
                  data-action="searchWantedNow"
                  onClick={() => void run(item.id, false)}
                >
                  {t("wanted_search_now")}
                </button>
                <button
                  data-action="explainWanted"
                  onClick={() => void run(item.id, true)}
                >
                  {t("wanted_explain")}
                </button>
              </>
            )}
            <button
              data-action="deleteWishlistItem"
              onClick={() =>
                void api(`/api/wishlist/${item.id}`, { method: "DELETE" })
                  .then(load)
                  .catch((e) => setNotice(String(e)))
              }
            >
              {t("delete")}
            </button>
            {(() => {
              const detail = details[item.id];
              return detail ? <WantedOutcomeTable {...detail} /> : null;
            })()}
          </article>
        ))}
      </div>
    </section>
  );
}

function Settings({
  admin,
  sso,
  setNotice,
}: {
  admin: boolean;
  // The account signs in with SSO: no password or TOTP settings.
  sso: boolean;
  setNotice: (message: string) => void;
}): React.JSX.Element {
  const { t, locale } = useTranslation();
  const [profiles, setProfiles] = useState<Profile[]>([]);
  const [formats, setFormats] = useState<Record<string, string[]>>({});
  const [authors, setAuthors] = useState<Author[]>([]);
  const [authorInterval, setAuthorInterval] = useState(7);
  const [authorAutoAdd, setAuthorAutoAdd] = useState(true);
  const [name, setName] = useState("");
  const [media, setMedia] = useState<MediaType>("ebook");
  const load = async () => {
    if (!admin) return;
    try {
      const [quality, known, monitored] = await Promise.all([
        api<Profile[]>("/api/quality-profiles"),
        api<{ formats: Record<string, string[]> }>(
          "/api/quality-profiles/formats",
        ),
        api<{ authors?: Author[] }>("/api/authors"),
      ]);
      setProfiles(quality);
      setFormats(known.formats);
      setAuthors(monitored.authors ?? []);
    } catch (e) {
      setNotice(e instanceof Error ? e.message : t("failed_load_config"));
    }
  };
  useEffect(() => {
    void load();
  }, [admin]);
  if (!admin)
    return (
      <section id="tab-settings" className="tab-content active">
        <AuthSettings sso={sso} />
        <AccountSettings />
      </section>
    );
  const saveProfile = async (profile: Profile) => {
    try {
      await api(
        typeof profile.id === "string"
          ? "/api/quality-profiles"
          : `/api/quality-profiles/${profile.id}`,
        {
          method: typeof profile.id === "string" ? "POST" : "PUT",
          body: JSON.stringify({ ...profile, id: undefined }),
        },
      );
      await load();
    } catch (e) {
      setNotice(e instanceof Error ? e.message : t("failed_save"));
    }
  };
  const edit = (id: Profile["id"], fn: (profile: Profile) => Profile) =>
    setProfiles((rows) => rows.map((row) => (row.id === id ? fn(row) : row)));
  const checkAuthor = async (id: number) => {
    try {
      const data = await api<{ result?: AuthorCheckResult }>(
        `/api/authors/${id}/check`,
        { method: "POST" },
      );
      const result = data.result ?? {};
      const summary = result.error
        ? result.error
        : result.baseline
          ? t("author_baseline", { n: result.seen ?? 0 })
          : [
              t("author_new", { n: result.new?.length ?? 0 }),
              result.added ? t("author_added", { n: result.added }) : "",
            ]
              .filter(Boolean)
              .join(", ");
      setNotice(
        t("author_checked", {
          author: result.author ?? "",
          summary,
        }),
      );
      await load();
    } catch (error) {
      setNotice(error instanceof Error ? error.message : t("failed_save"));
    }
  };
  return (
    <section id="tab-settings" className="tab-content active">
      <AuthSettings sso={sso} />
      <AccountSettings />
      <GeneralSettings />
      <div className="flex flex-wrap gap-2">
        <button
          data-action="qpNew"
          data-arg={media}
          onClick={() =>
            setProfiles((rows) => [
              ...rows,
              {
                id: `new-${Date.now()}`,
                name: "",
                media_type: media,
                format_ranking: [...(formats[media] ?? [])].slice(0, 2),
                upgrade_allowed: true,
              },
            ])
          }
        >
          {t("profile_new")}
        </button>
        <select
          value={media}
          onChange={(e) => setMedia(e.target.value as MediaType)}
        >
          {(["ebook", "audiobook", "manga"] as const).map((x) => (
            <option key={x} value={x}>
              {t(`opt_${x}`)}
            </option>
          ))}
        </select>
      </div>
      <div id="quality-profiles-list">
        {profiles.map((profile) => (
          <article data-qp={profile.id} key={profile.id}>
            <input
              data-field="name"
              value={profile.name}
              onChange={(e) =>
                edit(profile.id, (p) => ({ ...p, name: e.target.value }))
              }
            />
            {profile.builtin && <span>{t("profile_builtin")}</span>}
            <div data-qp-ranking>
              {profile.format_ranking.map((format, index) => (
                <div data-qp-row={format} key={format}>
                  <input
                    data-action-change="qpToggleFormat"
                    data-format={format}
                    type="checkbox"
                    checked
                    onChange={() =>
                      edit(profile.id, (p) => {
                        const ranking = p.format_ranking.filter(
                          (x) => x !== format,
                        );
                        return {
                          ...p,
                          format_ranking: ranking,
                          cutoff_format: ranking.includes(p.cutoff_format || "")
                            ? p.cutoff_format
                            : ranking[0] || "",
                        };
                      })
                    }
                  />
                  {format}
                  <button
                    data-action="qpMove"
                    data-format={format}
                    data-dir="-1"
                    disabled={index === 0}
                    onClick={() =>
                      edit(profile.id, (p) => {
                        const r = [...p.format_ranking];
                        [r[index - 1]!, r[index]!] = [r[index]!, r[index - 1]!];
                        return { ...p, format_ranking: r };
                      })
                    }
                  >
                    ▲
                  </button>
                  <button
                    data-action="qpMove"
                    data-format={format}
                    data-dir="1"
                    disabled={index === profile.format_ranking.length - 1}
                    onClick={() =>
                      edit(profile.id, (p) => {
                        const r = [...p.format_ranking];
                        [r[index]!, r[index + 1]!] = [r[index + 1]!, r[index]!];
                        return { ...p, format_ranking: r };
                      })
                    }
                  >
                    ▼
                  </button>
                </div>
              ))}
            </div>
            {(formats[profile.media_type] || [])
              .filter((format) => !profile.format_ranking.includes(format))
              .map((format) => (
                <label className="block" key={format}>
                  <input
                    data-action-change="qpToggleFormat"
                    data-format={format}
                    type="checkbox"
                    checked={false}
                    onChange={() =>
                      edit(profile.id, (p) => ({
                        ...p,
                        format_ranking: [...p.format_ranking, format],
                        cutoff_format: p.cutoff_format || format,
                      }))
                    }
                  />
                  {t("profile_not_grabbed", { format: format.toUpperCase() })}
                </label>
              ))}
            <select
              data-field="cutoff_format"
              value={profile.cutoff_format ?? ""}
              onChange={(e) =>
                edit(profile.id, (p) => ({
                  ...p,
                  cutoff_format: e.target.value,
                }))
              }
            >
              {profile.format_ranking.map((f) => (
                <option key={f}>{f}</option>
              ))}
            </select>
            <label>
              <input
                type="checkbox"
                checked={profile.upgrade_allowed ?? false}
                onChange={(e) =>
                  edit(profile.id, (p) => ({
                    ...p,
                    upgrade_allowed: e.target.checked,
                  }))
                }
              />
              {t("profile_upgrades")}
            </label>
            <label>
              {t("profile_size")}{" "}
              <input
                data-field="preferred_size_min"
                type="number"
                min="0"
                value={Math.round((profile.preferred_size_min ?? 0) / 1048576)}
                onChange={(e) =>
                  edit(profile.id, (p) => ({
                    ...p,
                    preferred_size_min:
                      Math.max(0, Number(e.target.value) || 0) * 1048576,
                  }))
                }
              />
              <span className="mx-2">{t("profile_size_to")}</span>
              <input
                data-field="preferred_size_max"
                type="number"
                min="0"
                value={Math.round((profile.preferred_size_max ?? 0) / 1048576)}
                onChange={(e) =>
                  edit(profile.id, (p) => ({
                    ...p,
                    preferred_size_max:
                      Math.max(0, Number(e.target.value) || 0) * 1048576,
                  }))
                }
              />
            </label>
            <button
              data-action="qpSave"
              onClick={() => void saveProfile(profile)}
            >
              {t("save")}
            </button>
            {!profile.builtin && (
              <button
                data-action="qpDelete"
                onClick={() => {
                  if (
                    !window.confirm(
                      t("confirm_delete_profile", { name: profile.name }),
                    )
                  )
                    return;
                  if (typeof profile.id === "string") {
                    setProfiles((old) =>
                      old.filter((p) => p.id !== profile.id),
                    );
                    return;
                  }
                  void api(`/api/quality-profiles/${profile.id}`, {
                    method: "DELETE",
                  })
                    .then(load)
                    .catch((e) => setNotice(String(e)));
                }}
              >
                {t("delete")}
              </button>
            )}
          </article>
        ))}
      </div>
      <div>
        <div className="flex flex-wrap items-center gap-3">
          <input
            id="author-name"
            placeholder={t("s_author_name")}
            value={name}
            onChange={(e) => setName(e.target.value)}
          />
          <label>
            {t("s_author_interval")}{" "}
            <input
              id="author-interval"
              type="number"
              min="1"
              value={authorInterval}
              onChange={(e) => setAuthorInterval(Number(e.target.value))}
            />
          </label>
          <label>
            <input
              id="author-auto-add"
              type="checkbox"
              checked={authorAutoAdd}
              onChange={(e) => setAuthorAutoAdd(e.target.checked)}
            />{" "}
            {t("s_author_auto_add")}
          </label>
          <button
            data-action="addAuthor"
            onClick={() =>
              void api("/api/authors/monitor", {
                method: "POST",
                body: JSON.stringify({
                  name,
                  check_interval_days: authorInterval,
                  auto_add: authorAutoAdd,
                }),
              })
                .then(() => {
                  setName("");
                  return load();
                })
                .catch((e) => setNotice(String(e)))
            }
          >
            {t("s_author_follow")}
          </button>
        </div>
        {authors.map((a) => (
          <article data-author-id={a.id} key={a.id}>
            <strong>{a.name}</strong>
            <p className="text-xs text-slate-400">
              {a.seen_works
                ? `${t("author_works_known", { n: a.seen_works })} · ${a.last_checked && !a.last_checked.startsWith("0001") ? formatDate(locale, a.last_checked, "short") : t("never")}`
                : t("author_not_checked")}
            </p>
            <input
              data-action-change="authorInterval"
              type="number"
              value={a.check_interval_days}
              onChange={(e) =>
                void api(`/api/authors/${a.id}`, {
                  method: "PATCH",
                  body: JSON.stringify({
                    check_interval_days: Number(e.target.value),
                  }),
                })
                  .then(load)
                  .catch((e) => setNotice(String(e)))
              }
            />
            <label>
              <input
                data-action-change="authorAutoAdd"
                type="checkbox"
                checked={a.auto_add}
                onChange={(e) => {
                  const auto_add = e.target.checked;
                  setAuthors((old) =>
                    old.map((row) =>
                      row.id === a.id ? { ...row, auto_add } : row,
                    ),
                  );
                  void api(`/api/authors/${a.id}`, {
                    method: "PATCH",
                    body: JSON.stringify({ auto_add }),
                  })
                    .then(load)
                    .catch((e) => {
                      setNotice(String(e));
                      void load();
                    });
                }}
              />
              {t("author_auto_add")}
            </label>
            <button
              data-action="checkAuthor"
              onClick={() => void checkAuthor(a.id)}
            >
              {t("author_check_now")}
            </button>
            <button
              data-action="deleteAuthor"
              onClick={() => {
                if (window.confirm(t("confirm_unfollow", { name: a.name })))
                  void api(`/api/authors/${a.id}`, { method: "DELETE" })
                    .then(load)
                    .catch((e) => setNotice(String(e)));
              }}
            >
              {t("author_unfollow")}
            </button>
          </article>
        ))}
      </div>
    </section>
  );
}
const root = document.getElementById("root");
// i18n-ignore: a broken build, not a message for readers
if (root === null) throw new Error("Missing root");
createRoot(root).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
