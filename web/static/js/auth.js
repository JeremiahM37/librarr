// Sign-in / first-run setup page (login.html). Talks to the same /api/login,
// /api/login/totp, /api/register and /api/auth/status endpoints the main UI
// always used; on success it navigates to the app. Depends on i18n.js (t()).
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var pendingTOTPSession = '';
  var firstRun = false;

  function applyLanguage() {
    document.documentElement.lang = currentLang;
    document.querySelectorAll('[data-i18n]').forEach(function (el) { el.textContent = t(el.dataset.i18n); });
    document.querySelectorAll('[data-i18n-html]').forEach(function (el) { el.innerHTML = t(el.dataset.i18nHtml); });
    document.querySelectorAll('[data-i18n-placeholder]').forEach(function (el) { el.placeholder = t(el.dataset.i18nPlaceholder); });
    document.querySelectorAll('[data-toggle-password]').forEach(function (b) { b.setAttribute('aria-label', t('auth_show_password')); });
    if (!$('totp-form').classList.contains('hidden')) $('login-subtitle').textContent = t('s_totp_title');
    else if (!$('register-form').classList.contains('hidden')) $('login-subtitle').textContent = firstRun ? t('create_admin_account') : t('create_your_account');
  }

  function goToApp() { location.replace('/'); }

  var embedOrigin = '';
  var legacyOnly = false;

  function show(which) {
    ['login', 'totp', 'register'].forEach(function (n) { $(n + '-form').classList.toggle('hidden', n !== which); });
    $('sso-embed').classList.add('hidden');
    $('sso-embed').closest('.auth-card').classList.remove('is-sso');
    $('legacy-hint').classList.toggle('hidden', !(legacyOnly && which === 'login'));
  }
  // Embedded single sign-on: the identity provider's sign-in page inside Librarr's
  // own login screen. Its callback lands inside the frame and moves the window on.
  function loadSSOFrame(retry) {
    var f = $('sso-frame');
    f.setAttribute('allow', 'publickey-credentials-get ' + embedOrigin + '; publickey-credentials-create ' + embedOrigin);
    f.setAttribute('src', '/auth/oidc/login?embed=1' + (retry ? '&retry=1' : ''));
    f.classList.remove('hidden');
  }
  function showSSOLogin() {
    ['login', 'totp', 'register'].forEach(function (n) { $(n + '-form').classList.add('hidden'); });
    $('login-subtitle').textContent = t('login_subtitle');
    $('legacy-hint').classList.add('hidden');
    $('sso-embed').classList.remove('hidden');
    $('sso-embed').closest('.auth-card').classList.add('is-sso');
    var ssoErr = /[?&]sso_error=([a-z0-9]+)/.exec(location.search);
    if (ssoErr) {
      if (ssoErr[1] === 'unverified') $('sso-error').textContent = t('sso_unverified');
      // A failed sign-in must not reload the frame by itself: the provider's session
      // would sign the person straight back in and fail again, in a loop.
      $('sso-error').classList.remove('hidden');
      $('sso-frame').classList.add('hidden');
      $('sso-retry').classList.remove('hidden');
    } else if (!$('sso-frame').getAttribute('src')) {
      loadSSOFrame(/[?&]signed_out=1\b/.test(location.search));
    }
  }
  function showLoginForm() {
    show('login');
    $('login-subtitle').textContent = t('login_subtitle');
    $('login-username').focus();
  }
  function showRegisterForm() {
    show('register');
    $('login-subtitle').textContent = firstRun ? t('create_admin_account') : t('create_your_account');
    $('register-username').focus();
  }
  function showTOTPForm() {
    show('totp');
    $('login-subtitle').textContent = t('s_totp_title');
    $('totp-code').focus();
  }

  function fail(el, msg) { el.textContent = msg; el.classList.remove('hidden'); }

  document.addEventListener('click', function (e) {
    var a = e.target.closest('[data-action]');
    if (!a) return;
    var act = a.dataset.action;
    if (act === 'showRegisterForm') { e.preventDefault(); showRegisterForm(); }
    else if (act === 'reloadPage') { location.reload(); }
    else if (act === 'retrySSO') {
      $('sso-error').classList.add('hidden'); $('sso-retry').classList.add('hidden');
      loadSSOFrame(true);
    }
    else if (act === 'showLoginForm') { e.preventDefault(); showLoginForm(); }
  });

  $('login-form').addEventListener('submit', async function (e) {
    e.preventDefault();
    var err = $('login-error'); err.classList.add('hidden');
    var username = $('login-username').value.trim();
    var password = $('login-password').value;
    if (!username || !password) return fail(err, t('err_credentials_required'));
    try {
      var resp = await fetch('/api/login', {
        method: 'POST', credentials: 'include',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ username: username, password: password }),
      });
      var data = await resp.json().catch(function () { return {}; });
      if (resp.ok && data.success) {
        if (data.needs_totp) { pendingTOTPSession = data.session_pending; showTOTPForm(); return; }
        goToApp();
      } else {
        fail(err, data.error || t('err_invalid_credentials'));
      }
    } catch (_) { fail(err, t('err_connection')); }
  });

  $('totp-form').addEventListener('submit', async function (e) {
    e.preventDefault();
    var err = $('totp-error'); err.classList.add('hidden');
    var code = $('totp-code').value.trim();
    if (!code) return fail(err, t('err_code_required'));
    try {
      var resp = await fetch('/api/login/totp', {
        method: 'POST', credentials: 'include',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ session_pending: pendingTOTPSession, code: code }),
      });
      var data = await resp.json().catch(function () { return {}; });
      if (resp.ok && data.success) goToApp();
      else fail(err, data.error || t('err_invalid_code'));
    } catch (_) { fail(err, t('err_connection')); }
  });

  $('register-form').addEventListener('submit', async function (e) {
    e.preventDefault();
    var err = $('register-error'); err.classList.add('hidden');
    var username = $('register-username').value.trim();
    var password = $('register-password').value;
    var invite = ($('register-invite-code').value || '').trim();
    if (!username || !password) return fail(err, t('err_credentials_required'));
    try {
      var body = { username: username, password: password };
      if (invite) body.invite_code = invite;
      var resp = await fetch('/api/register', {
        method: 'POST', credentials: 'include',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      });
      var data = await resp.json().catch(function () { return {}; });
      if (resp.ok && data.success) {
        if (data.token) goToApp();               // first user: signed in as admin
        else { showLoginForm(); }                 // invited user: now sign in
      } else {
        fail(err, data.error || t('registration_failed'));
      }
    } catch (_) { fail(err, t('err_connection')); }
  });

  async function boot() {
    applyLanguage();
    try {
      var r = await fetch('/api/auth/status', { credentials: 'include' });
      if (!r.ok) throw new Error('status ' + r.status);
      var data = await r.json();
      if (data.authenticated && (data.has_users || data.legacy_auth_enabled || data.multi_user)) return goToApp();
      // Self-registration only makes sense once accounts exist, or on a truly empty
      // instance. With a legacy login configured and no accounts, the first admin is
      // created from Settings after signing in, so don't offer a dead-end Register link.
      legacyOnly = !data.has_users && data.legacy_auth_enabled;
      if (!legacyOnly) $('login-register-link').classList.remove('hidden');
      if (data.oidc_enabled) {
        $('login-oidc-btn').classList.remove('hidden');
        $('oidc-login-link').textContent = t('login_with', { provider: data.oidc_provider_name || 'SSO' });
      }
      if (!data.has_users && !data.legacy_auth_enabled) {
        // Nothing to sign in to yet: go straight to creating the admin account.
        firstRun = true;
        $('first-run-banner').classList.remove('hidden');
        $('invite-code-field').classList.add('hidden');
        document.querySelectorAll('#register-form a[data-action="showLoginForm"]').forEach(function (a) { a.parentElement.classList.add('hidden'); });
        showRegisterForm();
      } else if (data.oidc_embed && data.oidc_embed_origin) {
        embedOrigin = data.oidc_embed_origin;
        showSSOLogin();
      } else {
        showLoginForm();
      }
    } catch (_) { showBootError(); }
  }
  // The status request failed (rate limit, server restarting). Falling back to the local form would
  // hide the real sign-in, so say so and offer a retry instead.
  function showBootError() {
    ['login', 'totp', 'register'].forEach(function (n) { $(n + '-form').classList.add('hidden'); });
    $('sso-embed').classList.remove('hidden');
    $('sso-embed').closest('.auth-card').classList.add('is-sso');
    $('sso-frame').classList.add('hidden');
    $('sso-error').textContent = t('err_connection');
    $('sso-error').classList.remove('hidden');
    $('sso-retry').dataset.action = 'reloadPage';
    $('sso-retry').classList.remove('hidden');
  }
  boot();
})();
