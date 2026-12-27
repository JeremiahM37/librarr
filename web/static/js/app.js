// Shared i18n strings and t() live in i18n.js (loaded first).

function applyLanguage() {
  document.documentElement.lang = currentLang;

  document.querySelectorAll('[data-i18n]').forEach(el => {
    el.textContent = t(el.dataset.i18n);
  });
  document.querySelectorAll('[data-i18n-html]').forEach(el => {
    el.innerHTML = t(el.dataset.i18nHtml);
  });
  document.querySelectorAll('[data-i18n-placeholder]').forEach(el => {
    el.placeholder = t(el.dataset.i18nPlaceholder);
  });
  document.querySelectorAll('[data-i18n-title]').forEach(el => {
    el.title = t(el.dataset.i18nTitle);
  });
}

function refreshDynamicContent() {
  // Re-render current tab content with new language
  const tab = state.currentTab;
  if (tab === 'search' && state.searchResults.length > 0) {
    renderSearchResults();
  } else if (tab === 'downloads') {
    refreshDownloads();
  } else if (tab === 'library') {
    loadLibrary();
  } else if (tab === 'wishlist') {
    loadWishlist();
  } else if (tab === 'settings') {
    loadConfig();
    loadSources();
  }
}

// ============================================================
// STATE
// ============================================================
const state = {
  currentTab: 'search',
  searchTab: 'ebooks',
  libraryTab: 'ebooks',
  searchResults: [],
  pendingDownloads: new Set(),
  trackedDownloadJobs: new Map(),
  downloadOutcomes: new Map(),
  downloadOutcomeTimers: new Map(),
  downloadJobs: [],
  pendingRetryDownloads: new Set(),
  sortMode: 'relevance',
  libraryPage: 1,
  libraryPages: 1,
  config: null,
  downloadPollTimer: null,
  currentUser: null,
  currentRole: null,
  requestsFilter: 'pending',
  webhooks: [],
};

const SOURCE_COLORS = {
  annas:           { bg: '#7c3aed', text: 'white', label: "Anna's Archive" },
  torrent:         { bg: '#2563eb', text: 'white', label: 'Prowlarr' },
  prowlarr_manga:  { bg: '#2563eb', text: 'white', label: 'Prowlarr' },
  audiobook:       { bg: '#2563eb', text: 'white', label: 'Prowlarr' },
  audiobookbay:    { bg: '#059669', text: 'white', label: 'AudioBookBay' },
  gutenberg:       { bg: '#d97706', text: 'white', label: 'Gutenberg' },
  openlibrary:     { bg: '#dc2626', text: 'white', label: 'Open Library' },
  standardebooks:  { bg: '#0891b2', text: 'white', label: 'Standard Ebooks' },
  librivox:        { bg: '#7c3aed', text: 'white', label: 'Librivox' },
  mangadex:        { bg: '#ff6740', text: 'white', label: 'MangaDex' },
  nyaa_manga:      { bg: '#16a34a', text: 'white', label: 'Nyaa' },
  annas_manga:     { bg: '#7c3aed', text: 'white', label: "Anna's Manga" },
  webnovel:        { bg: '#6366f1', text: 'white', label: 'Web Novel' },
  flibusta:        { bg: '#b91c1c', text: 'white', label: 'Flibusta' },
  zlibrary:        { bg: '#4338ca', text: 'white', label: 'Z-Library' },
  tpb:             { bg: '#1e40af', text: 'white', label: 'ThePirateBay' },
  tpb_audiobook:   { bg: '#1e40af', text: 'white', label: 'ThePirateBay' },
  booktracker:     { bg: '#0e7490', text: 'white', label: 'BookTracker' },
  booktracker_audiobook: { bg: '#0e7490', text: 'white', label: 'BookTracker' },
};

const COVER_GRADIENTS = [
  'from-indigo-600 to-purple-700',
  'from-blue-600 to-cyan-700',
  'from-emerald-600 to-teal-700',
  'from-rose-600 to-pink-700',
  'from-amber-600 to-orange-700',
  'from-violet-600 to-fuchsia-700',
  'from-sky-600 to-blue-700',
  'from-lime-600 to-green-700',
];

const STATUS_STYLES = {
  downloading: { bg: 'bg-blue-500/20', text: 'text-blue-400', border: 'border-blue-500/30', label: 'Downloading' },
  completed:   { bg: 'bg-emerald-500/20', text: 'text-emerald-400', border: 'border-emerald-500/30', label: 'Completed' },
  error:       { bg: 'bg-red-500/20', text: 'text-red-400', border: 'border-red-500/30', label: 'Error' },
  organizing:  { bg: 'bg-yellow-500/20', text: 'text-yellow-400', border: 'border-yellow-500/30', label: 'Organizing' },
  dead_letter: { bg: 'bg-slate-500/20', text: 'text-slate-400', border: 'border-slate-500/30', label: 'Dead Letter' },
  queued:      { bg: 'bg-slate-500/20', text: 'text-slate-400', border: 'border-slate-500/30', label: 'Queued' },
  searching:   { bg: 'bg-indigo-500/20', text: 'text-indigo-400', border: 'border-indigo-500/30', label: 'Searching' },
  importing:   { bg: 'bg-purple-500/20', text: 'text-purple-400', border: 'border-purple-500/30', label: 'Importing' },
  retry_wait:  { bg: 'bg-amber-500/20', text: 'text-amber-400', border: 'border-amber-500/30', label: 'Retry Wait' },
  // Request-workflow statuses (pending, approved, processing, failed,
  // cancelled) - the rest (searching/downloading/completed) are shared
  // with download jobs and already covered above.
  pending:     { bg: 'bg-slate-500/20', text: 'text-slate-400', border: 'border-slate-500/30', label: 'Pending' },
  approved:    { bg: 'bg-indigo-500/20', text: 'text-indigo-400', border: 'border-indigo-500/30', label: 'Approved' },
  processing:  { bg: 'bg-purple-500/20', text: 'text-purple-400', border: 'border-purple-500/30', label: 'Processing' },
  failed:      { bg: 'bg-red-500/20', text: 'text-red-400', border: 'border-red-500/30', label: 'Failed' },
  cancelled:   { bg: 'bg-slate-500/20', text: 'text-slate-400', border: 'border-slate-500/30', label: 'Cancelled' },
};

const TERMINAL_DOWNLOAD_STATUSES = new Set(['completed', 'error', 'dead_letter']);

// ============================================================
// API HELPERS
// ============================================================
function getApiKey() {
  return localStorage.getItem('librarr_apikey') || '';
}

async function api(path, options = {}) {
  const url = new URL(path, window.location.origin);
  const key = getApiKey();
  if (key) url.searchParams.set('apikey', key);

  const resp = await fetch(url.toString(), {
    credentials: 'include',
    ...options,
    headers: {
      'Content-Type': 'application/json',
      ...(options.headers || {}),
    },
  });

  if (resp.status === 401) {
    showLoginModal();
    throw new Error('Unauthorized');
  }

  return resp;
}

// The backend sends a specific reason in the JSON body ("No torrent download
// client configured", "SABnzbd not configured", etc.) on non-2xx responses.
// pickErrorMessage/parseErrorMessage are the one shared rule every caller
// uses for turning that into an Error message, whether it already has the
// parsed body (pickErrorMessage) or still needs to read it (parseErrorMessage) -
// falling back to the bare status only when the body isn't JSON or has no
// error field, rather than always discarding it.
function pickErrorMessage(data, status) {
  return (data && data.error) || `API error: ${status}`;
}

async function parseErrorMessage(resp) {
  let data = {};
  try {
    data = await resp.json();
  } catch {
    // Response body wasn't JSON (or already consumed) - data stays {}.
  }
  return pickErrorMessage(data, resp.status);
}

async function apiJson(path, options = {}) {
  const resp = await api(path, options);
  if (!resp.ok) throw new Error(await parseErrorMessage(resp));
  return resp.json();
}

// ============================================================
// TOAST NOTIFICATIONS
// ============================================================
function showToast(message, type = 'info', options = {}) {
  const container = document.getElementById('toast-container');
  const {
    sticky = false,
    actionLabel = '',
    actionHref = '',
    actionTarget = '_blank',
  } = options;
  const colors = {
    info: 'bg-slate-800 border-slate-600',
    success: 'bg-emerald-900/80 border-emerald-600/50',
    error: 'bg-red-900/80 border-red-600/50',
    warning: 'bg-yellow-900/80 border-yellow-600/50',
  };
  const icons = {
    info: '<path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M13 16h-1v-4h-1m1-4h.01M21 12a9 9 0 11-18 0 9 9 0 0118 0z"/>',
    success: '<path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M9 12l2 2 4-4m6 2a9 9 0 11-18 0 9 9 0 0118 0z"/>',
    error: '<path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M10 14l2-2m0 0l2-2m-2 2l-2-2m2 2l2 2m7-2a9 9 0 11-18 0 9 9 0 0118 0z"/>',
    warning: '<path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M12 9v2m0 4h.01m-6.938 4h13.856c1.54 0 2.502-1.667 1.732-2.5L13.732 4c-.77-.833-1.964-.833-2.732 0L4.082 16.5c-.77.833.192 2.5 1.732 2.5z"/>',
  };
  const iconColors = { info: 'text-slate-400', success: 'text-emerald-400', error: 'text-red-400', warning: 'text-yellow-400' };

  const el = document.createElement('div');
  el.className = `toast-enter ${colors[type]} border rounded-lg px-4 py-3 shadow-xl flex items-start gap-3`;
  const messageWrap = document.createElement('div');
  messageWrap.className = 'flex-1 min-w-0';

  const messageEl = document.createElement('p');
  messageEl.className = 'text-sm text-slate-200';
  messageEl.textContent = message;
  messageWrap.appendChild(messageEl);

  if (actionLabel && actionHref) {
    const action = document.createElement('a');
    action.href = actionHref;
    action.target = actionTarget;
    action.rel = 'noreferrer noopener';
    action.className = 'mt-2 inline-flex items-center rounded-lg bg-indigo-600 px-2.5 py-1 text-xs font-medium text-white transition-colors hover:bg-indigo-500';
    action.textContent = actionLabel;
    messageWrap.appendChild(action);
  }

  const close = document.createElement('button');
  close.className = 'text-slate-500 hover:text-slate-300 flex-shrink-0';
  close.addEventListener('click', () => el.remove());
  close.innerHTML = '<svg class="w-4 h-4" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M6 18L18 6M6 6l12 12"/></svg>';

  const icon = document.createElement('svg');
  icon.className = `w-5 h-5 ${iconColors[type]} flex-shrink-0 mt-0.5`;
  icon.setAttribute('fill', 'none');
  icon.setAttribute('stroke', 'currentColor');
  icon.setAttribute('viewBox', '0 0 24 24');
  icon.innerHTML = icons[type];

  el.appendChild(icon);
  el.appendChild(messageWrap);
  el.appendChild(close);
  container.appendChild(el);

  if (!sticky) {
    setTimeout(() => {
      el.classList.remove('toast-enter');
      el.classList.add('toast-exit');
      setTimeout(() => el.remove(), 300);
    }, 4000);
  }
}

function isAnnaNoMatchError(msg) {
  return typeof msg === 'string' && (
    msg.includes('matching LibGen MD5') ||
    msg.includes('libgen no matching MD5') ||
    msg.includes('File not found in DB')
  );
}

function showAnnaNoMatchToast(title, annaUrl) {
  showToast(
    t('download_failed_anna_no_match'),
    'error',
    annaUrl ? {
      sticky: true,
      actionLabel: t('download_failed_anna_no_match_action'),
      actionHref: annaUrl,
    } : {
      sticky: true,
    }
  );
}

// ============================================================
// SIGN-IN lives on its own page (/login, see login.html + auth.js).
// ============================================================
function showLoginModal() {
  if (location.pathname !== '/login') location.replace('/login');
}
function hideLoginModal() {}

function updateUserHeader(username, role) {
  if (username) {
    document.getElementById('header-user').classList.remove('hidden');
    document.getElementById('header-user').classList.add('flex');
    document.getElementById('header-username').textContent = username;
    const av = document.getElementById('header-avatar');
    if (av) av.textContent = (username.trim()[0] || '?').toUpperCase();
    document.getElementById('header-role').textContent = role || 'user';
    document.getElementById('logout-btn').classList.remove('hidden');
    document.getElementById('logout-btn').classList.add('flex');
    state.currentUser = username;
    state.currentRole = role;
    applyRoleVisibility();
  } else {
    document.getElementById('header-user').classList.add('hidden');
    document.getElementById('logout-btn').classList.add('hidden');
    document.getElementById('logout-btn').classList.remove('flex');
    state.currentUser = null;
    state.currentRole = null;
    applyRoleVisibility();
  }
}

async function doLogout() {
  try {
    await fetch('/api/logout', { method: 'POST', credentials: 'include' });
  } catch (e) {}
  updateUserHeader(null, null);
  // signed_out makes the login page ask the identity provider for a fresh sign-in;
  // otherwise its own session would sign this person straight back in.
  location.replace('/login?signed_out=1');
}

// ============================================================
// MOBILE NAV
// ============================================================
// On small screens the sidebar is a drawer; on desktop it is always in view and these do nothing.
function setMobileNav(open) {
  document.body.classList.toggle('nav-open', open);
  document.querySelectorAll('[aria-controls="sidebar"]').forEach(b => b.setAttribute('aria-expanded', String(open)));
  const sb = document.getElementById('sidebar');
  if (open && sb && window.matchMedia('(max-width: 1023px)').matches) {
    const target = sb.querySelector('.nav-tab.active') || sb.querySelector('.nav-tab');
    if (target) target.focus({ preventScroll: true });
  }
}
function toggleMobileNav() { setMobileNav(!document.body.classList.contains('nav-open')); }
function closeMobileNav() { setMobileNav(false); }

// QUICK SEARCH + KEYBOARD SHORTCUTS
// ============================================================
// The top bar's search works from any tab: it opens Search and runs the query.
function quickSearch(q) {
  q = q.trim();
  if (!q) return;
  switchTab('search');
  const box = document.getElementById('search-input');
  box.value = q;
  doSearch(q);
}
document.getElementById('quick-search')?.addEventListener('keydown', (e) => {
  if (e.key === 'Enter') { quickSearch(e.target.value); e.target.value = ''; e.target.blur(); }
  if (e.key === 'Escape') e.target.blur();
});
document.addEventListener('keydown', (e) => {
  const tag = (document.activeElement && document.activeElement.tagName) || '';
  const typing = /^(INPUT|TEXTAREA|SELECT)$/.test(tag) || (document.activeElement && document.activeElement.isContentEditable);
  if (e.key === 'Escape' && document.body.classList.contains('nav-open')) { closeMobileNav(); return; }
  if (e.key === '/' && !typing && !e.ctrlKey && !e.metaKey && !e.altKey) {
    e.preventDefault();
    const qs = document.getElementById('quick-search');
    if (qs && qs.offsetParent !== null) qs.focus();
    else { switchTab('search'); document.getElementById('search-input').focus(); }
  }
});

// TAB NAVIGATION
// ============================================================
// Settings holds server configuration: only admins see it. A signed-in person whose role is
// known and is not admin gets neither the buttons nor the tab. An instance with no accounts has
// no role to check, and keeps them.
function isAdminOrOpen() {
  return !state.currentRole || state.currentRole === 'admin';
}

function applyRoleVisibility() {
  const show = isAdminOrOpen();
  document.querySelectorAll('[data-admin-only]').forEach(el => el.classList.toggle('hidden', !show));
  if (!show && state.currentTab === 'settings') switchTab('search');
}

function switchTab(tab) {
  if (tab === 'settings' && !isAdminOrOpen()) tab = 'search';
  closeMobileNav();
  state.currentTab = tab;

  // Update nav (sidebar and bottom bar share the .nav-tab buttons)
  document.querySelectorAll('.nav-tab').forEach(el => {
    const on = el.dataset.tab === tab;
    el.classList.toggle('active', on);
    if (on) el.setAttribute('aria-current', 'page'); else el.removeAttribute('aria-current');
  });
  document.body.dataset.tab = tab;
  const navBtn = document.querySelector('#main-nav .nav-tab[data-tab="' + tab + '"] [data-i18n]');
  const title = document.getElementById('page-title');
  if (title && navBtn) { title.textContent = navBtn.textContent; title.dataset.i18n = navBtn.dataset.i18n; }
  const main = document.getElementById('content');
  if (main) window.scrollTo({ top: 0 });

  // Update content
  document.querySelectorAll('.tab-content').forEach(el => {
    el.classList.toggle('active', el.id === `tab-${tab}`);
  });

  // Load data for the tab
  if (tab === 'library') loadLibrary();
  if (tab === 'downloads') { refreshDownloads(); startDownloadPolling(); }
  else stopDownloadPolling();
  if (tab === 'wishlist') loadWishlist();
  if (tab === 'settings') loadSettings();
  if (tab === 'discover') loadDiscoverIfEmpty();
  if (tab === 'calendar') loadCalendar();
  if (tab === 'requests') loadRequests(state.requestsFilter);
}

function switchSearchTab(tab) {
  state.searchTab = tab;
  document.querySelectorAll('.sub-tab').forEach(el => {
    el.classList.toggle('active', el.dataset.stab === tab);
  });
  // Clear results when switching
  document.getElementById('search-results').innerHTML = '';
  document.getElementById('search-sort-bar').classList.add('hidden');
  document.getElementById('search-no-results').classList.add('hidden');
  document.getElementById('search-empty').classList.remove('hidden');
  state.searchResults = [];

  // Update placeholder
  const placeholders = { ebooks: t('search_placeholder'), audiobooks: t('search_placeholder_ab'), manga: t('search_placeholder_manga') };
  document.getElementById('search-input').placeholder = placeholders[tab] || 'Search...';
  document.getElementById('search-input').value = '';
}

function switchLibraryTab(tab) {
  state.libraryTab = tab;
  state.libraryPage = 1;
  document.querySelectorAll('.lib-tab').forEach(el => {
    el.classList.toggle('active', el.dataset.ltab === tab);
  });
  loadLibrary();
}

// ============================================================
// SEARCH
// ============================================================
let searchTimeout = null;
let searchAbort = null;   // AbortController for in-flight request
let searchGeneration = 0; // monotonic counter — stale responses are discarded

document.getElementById('search-input').addEventListener('input', (e) => {
  clearTimeout(searchTimeout);
  const q = e.target.value.trim();
  if (q.length < 2) return;
  searchTimeout = setTimeout(() => doSearch(q), 300);
});

document.getElementById('search-input').addEventListener('keydown', (e) => {
  if (e.key === 'Enter') {
    clearTimeout(searchTimeout);
    const q = e.target.value.trim();
    if (q.length >= 1) doSearch(q);
  }
});

async function doSearch(query) {
  const endpoints = { ebooks: '/api/search', audiobooks: '/api/search/audiobooks', manga: '/api/search/manga' };
  const endpoint = endpoints[state.searchTab] || '/api/search';
  const streamEndpoint = `${endpoint}/stream`;

  // Abort any in-flight search — prevents stale results from overwriting
  // the new search when the old request finishes after the new one starts.
  if (searchAbort) searchAbort.abort();
  searchAbort = new AbortController();
  const gen = ++searchGeneration;

  // Show skeleton
  showSearchSkeleton();
  state.searchResults = [];
  document.getElementById('search-results').innerHTML = '';
  document.getElementById('search-empty').classList.add('hidden');
  document.getElementById('search-no-results').classList.add('hidden');
  document.getElementById('search-spinner').classList.remove('hidden');

  try {
    await doStreamingSearch(streamEndpoint, query, gen, searchAbort.signal);
  } catch (err) {
    if (err.name === 'AbortError') return; // expected — new search superseded this one
    if (gen !== searchGeneration) return;
    try {
      await doJsonSearch(endpoint, query, gen, searchAbort.signal);
    } catch (fallbackErr) {
      if (fallbackErr.name === 'AbortError') return;
      if (gen !== searchGeneration) return;
      document.getElementById('search-spinner').classList.add('hidden');
      hideSearchSkeleton();
      if (fallbackErr.message !== 'Unauthorized') {
        showToast(t('search_failed', {msg: fallbackErr.message}), 'error');
      }
    }
  }
}

async function doJsonSearch(endpoint, query, gen, signal) {
  const data = await apiJson(`${endpoint}?q=${encodeURIComponent(query)}`, { signal });
  if (gen !== searchGeneration) return;
  updateSearchResults(data.results || [], false);
}

async function doStreamingSearch(endpoint, query, gen, signal) {
  const resp = await api(`${endpoint}?q=${encodeURIComponent(query)}`, {
    signal,
    headers: { Accept: 'text/event-stream' },
  });
  if (!resp.ok) throw new Error(await parseErrorMessage(resp));
  if (!resp.body) throw new Error(`API error: ${resp.status}`);

  const reader = resp.body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';
  let completed = false;

  while (true) {
    const { value, done } = await reader.read();
    if (done) break;
    buffer += decoder.decode(value, { stream: true });
    const frames = buffer.split('\n\n');
    buffer = frames.pop() || '';
    for (const frame of frames) {
      const evt = parseSSEFrame(frame);
      if (!evt || gen !== searchGeneration) continue;
      if (evt.event === 'results' || evt.event === 'complete') {
        updateSearchResults(evt.data.results || [], evt.event !== 'complete');
        completed = evt.event === 'complete';
      }
    }
  }

  if (gen === searchGeneration && !completed) {
    document.getElementById('search-spinner').classList.add('hidden');
    if (state.searchResults.length === 0) {
      hideSearchSkeleton();
      document.getElementById('search-no-results').classList.remove('hidden');
    }
  }
}

function parseSSEFrame(frame) {
  let event = 'message';
  const dataLines = [];
  frame.split('\n').forEach(line => {
    if (line.startsWith('event:')) event = line.slice(6).trim();
    if (line.startsWith('data:')) dataLines.push(line.slice(5).trimStart());
  });
  if (dataLines.length === 0) return null;
  try {
    return { event, data: JSON.parse(dataLines.join('\n')) };
  } catch {
    return null;
  }
}

function updateSearchResults(results, searching) {
  state.searchResults = results || [];
  document.getElementById('search-spinner').classList.toggle('hidden', !searching);

  if (state.searchResults.length === 0) {
    document.getElementById('search-sort-bar').classList.add('hidden');
    if (searching) {
      document.getElementById('search-no-results').classList.add('hidden');
      return;
    }
    hideSearchSkeleton();
    document.getElementById('search-no-results').classList.toggle('hidden', searching);
    return;
  }

  hideSearchSkeleton();
  document.getElementById('search-no-results').classList.add('hidden');
  document.getElementById('search-sort-bar').classList.remove('hidden');
  document.getElementById('search-result-count').textContent = t('n_results', {n: state.searchResults.length});
  renderSearchResults();
}

function showSearchSkeleton() {
  const container = document.getElementById('search-skeleton');
  container.innerHTML = '';
  for (let i = 0; i < 12; i++) {
    container.innerHTML += `
      <div class="bg-slate-900 rounded-xl overflow-hidden border border-slate-800">
        <div class="skeleton h-48 w-full"></div>
        <div class="p-3 space-y-2">
          <div class="skeleton h-4 w-3/4 rounded"></div>
          <div class="skeleton h-3 w-1/2 rounded"></div>
          <div class="skeleton h-3 w-1/3 rounded"></div>
        </div>
      </div>
    `;
  }
  container.classList.remove('hidden');
}

function hideSearchSkeleton() {
  document.getElementById('search-skeleton').classList.add('hidden');
}

function setSortMode(mode) {
  state.sortMode = mode;
  document.querySelectorAll('.sort-btn').forEach(el => {
    const isActive = el.dataset.sort === mode;
    el.className = `sort-btn text-xs px-3 py-1 rounded-md transition-colors ${isActive ? 'bg-indigo-600 text-white' : 'bg-slate-800 text-slate-400 hover:text-white'}`;
  });
  renderSearchResults();
}

function sortResults(results) {
  const sorted = [...results];
  if (state.sortMode === 'seeders') {
    sorted.sort((a, b) => (b.seeders || 0) - (a.seeders || 0));
  } else if (state.sortMode === 'size') {
    sorted.sort((a, b) => parseSize(b.size || '') - parseSize(a.size || ''));
  }
  return sorted;
}

function parseSize(sizeStr) {
  if (!sizeStr) return 0;
  const s = sizeStr.toString().toUpperCase();
  const match = s.match(/([\d.]+)\s*(GB|MB|KB|B)?/);
  if (!match) return 0;
  const num = parseFloat(match[1]);
  const unit = match[2] || 'B';
  const multipliers = { B: 1, KB: 1024, MB: 1048576, GB: 1073741824 };
  return num * (multipliers[unit] || 1);
}

function renderSearchResults() {
  const container = document.getElementById('search-results');
  const sorted = sortResults(state.searchResults);
  state.renderedResults = sorted; // data-idx on cards indexes THIS (sorted) order
  container.innerHTML = sorted.map((r, i) => renderBookCard(r, i)).join('');
}

function renderBookCard(result, index) {
  const src = SOURCE_COLORS[result.source] || { bg: '#475569', text: 'white', label: result.source || 'Unknown' };
  const downloadKey = getDownloadKey(result);
  const isDownloading = state.pendingDownloads.has(downloadKey);
  const isTrackedAnnaDownload = hasTrackedAnnaDownload(downloadKey);
  const isTrackedDirectDownload = hasTrackedDirectDownload(downloadKey);
  const trackedJob = getTrackedDownloadJob(downloadKey);
  const downloadOutcome = state.downloadOutcomes.get(downloadKey);
  const coverHtml = result.cover_url
    ? `<img src="${escapeHtml(result.cover_url)}" alt="" class="w-full h-48 object-cover" loading="lazy" data-ph-title="${escapeHtml(result.title || '')}" data-ph-idx="${index}">`
    : makePlaceholderHtml(result.title || '?', index);

  // Ownership, resolved server-side against the library. Sits on the cover
  // rather than in the badge row so it is legible before reading the title —
  // the whole point is to stop a download that was about to happen.
  const ownedBadge = result.in_library
    ? `<span class="result-in-library absolute top-2 right-2 px-2 py-0.5 rounded text-xs font-medium bg-emerald-600 text-white" title="${escapeHtml(t('in_library_title', {title: result.library_title || result.title || ''}))}">${escapeHtml(t('in_library'))}</span>`
    : '';

  const seeders = result.seeders ? `<span class="text-emerald-400 text-xs font-medium">${t('n_seeds', {n: result.seeders})}</span>` : '';
  const leechers = result.leechers ? `<span class="text-amber-400 text-xs">${t('n_leech', {n: result.leechers})}</span>` : '';
  const sizeText = (result.size && result.size > 0) ? formatSize(result.size) : (result.size_human || result.sizeHuman || '');
  const size = sizeText ? `<span class="text-slate-400 text-xs font-medium">${escapeHtml(sizeText)}</span>` : '';
  const format = result.format ? `<span class="text-slate-500 text-xs uppercase">${escapeHtml(result.format)}</span>` : '';
  const indexer = result.indexer ? `<span class="text-slate-600 text-xs">${escapeHtml(result.indexer)}</span>` : '';
  // Edition metadata — what separates otherwise identical-looking hits.
  const language = result.language ? `<span class="result-language text-sky-400 text-xs uppercase font-medium">${escapeHtml(result.language)}</span>` : '';
  const year = result.year ? `<span class="result-year text-slate-500 text-xs">${escapeHtml(result.year)}</span>` : '';
  const publisher = result.publisher
    ? `<span class="result-publisher text-slate-500 text-xs truncate max-w-[10rem]" title="${escapeHtml(result.publisher)}">${escapeHtml(result.publisher)}</span>`
    : '';
  const copies = result.copies > 1
    ? `<span class="result-copies text-slate-500 text-xs" title="${escapeHtml(t('n_copies_title', {n: result.copies}))}">${escapeHtml(t('n_copies', {n: result.copies}))}</span>`
    : '';

  const buttonState = (isDownloading || isTrackedAnnaDownload || isTrackedDirectDownload) ? 'loading' : (downloadOutcome ? downloadOutcome.status : 'idle');
  const buttonStyles = {
    idle: 'bg-indigo-600 hover:bg-indigo-500 text-white',
    loading: 'bg-indigo-500/70 text-white cursor-not-allowed',
    success: 'bg-emerald-600 hover:bg-emerald-500 text-white cursor-default',
    error: 'bg-rose-600 hover:bg-rose-500 text-white cursor-pointer',
  };
  const buttonText = {
    idle: t('download'),
    loading: t('loading'),
    success: t('download_added'),
    error: t('download_failed_state'),
  };
  const buttonIcon = {
    idle: `<svg class="w-4 h-4" fill="none" stroke="currentColor" viewBox="0 0 24 24" aria-hidden="true"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M4 16v1a3 3 0 003 3h10a3 3 0 003-3v-1m-4-4l-4 4m0 0l-4-4m4 4V4"/></svg>`,
    loading: `<svg class="w-4 h-4 spin" viewBox="0 0 24 24" fill="none" aria-hidden="true"><circle class="opacity-25" cx="12" cy="12" r="9" stroke="currentColor" stroke-width="2"></circle><path class="opacity-90" fill="currentColor" d="M12 3a9 9 0 0 1 9 9h-2.5A6.5 6.5 0 0 0 12 5.5V3z"></path></svg>`,
    success: `<svg class="w-4 h-4" viewBox="0 0 24 24" fill="none" aria-hidden="true"><path stroke="currentColor" stroke-linecap="round" stroke-linejoin="round" stroke-width="2.5" d="M5 13l4 4L19 7"/></svg>`,
    error: `<svg class="w-4 h-4" viewBox="0 0 24 24" fill="none" aria-hidden="true"><path stroke="currentColor" stroke-linecap="round" stroke-linejoin="round" stroke-width="2.5" d="M12 8v4m0 4h.01M10.29 3.86 1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0Z"/></svg>`,
  };
  // An owned book keeps a working button — a second edition is a legitimate
  // want — but the label has to say what the click will do, because the server
  // rejects the plain request and only honours an explicit override.
  if (result.in_library && buttonState === 'idle') {
    buttonStyles.idle = 'bg-amber-600 hover:bg-amber-500 text-white';
    buttonText.idle = t('download_anyway');
  }

  const displayButtonText = buttonState === 'loading' && trackedJob?.detail
    ? escapeHtml(trackedJob.detail)
    : (buttonText[buttonState] || buttonText.idle);

  return `
    <div class="book-card bg-slate-900 rounded-xl overflow-hidden border border-slate-800 hover:border-slate-600 flex flex-col">
      <div class="relative">
        ${coverHtml}
        <span class="absolute top-2 left-2 px-2 py-0.5 rounded text-xs font-medium" style="background:${src.bg};color:${src.text}">${escapeHtml(src.label)}</span>
        ${ownedBadge}
      </div>
      <div class="p-3 flex-1 flex flex-col">
        <h3 class="text-sm font-semibold text-white line-clamp-2 mb-1" title="${escapeHtml(result.title || '')}">${escapeHtml(result.title || 'Unknown')}</h3>
        <p class="text-xs text-slate-400 mb-2 line-clamp-1">${escapeHtml(result.author || '')}</p>
        <div class="flex items-center gap-2 flex-wrap mt-auto mb-2">
          ${seeders}${leechers}${size}${format}${language}${year}${publisher}${indexer}${copies}
        </div>
        <button
          data-action="startDownload" data-idx="${index}"
          ${buttonState === 'idle' || buttonState === 'error' ? '' : 'disabled aria-busy="true"'}
          class="w-full ${buttonStyles[buttonState] || buttonStyles.idle} text-white text-sm font-medium py-1.5 rounded-lg transition-colors flex items-center justify-center gap-1.5 disabled:opacity-100"
        >
          ${buttonIcon[buttonState] || buttonIcon.idle}
          <span class="truncate">${displayButtonText}</span>
        </button>
      </div>
    </div>
  `;
}

// PLACEHOLDER_SIZES lets one placeholder generator serve both the grid
// cards (full-width) and the Discover modal's small cover thumbnail -
// otherwise a broken modal cover would fall back to a card-sized block that
// blows out the modal's two-column layout.
const PLACEHOLDER_SIZES = {
  card: 'w-full h-48',
  modal: 'w-24 h-36 rounded-lg shrink-0',
  rec: 'w-full h-28 rounded-t-lg',
};

function makePlaceholderHtml(title, index, size = 'card') {
  const gradient = COVER_GRADIENTS[index % COVER_GRADIENTS.length];
  const letter = (title || '?').charAt(0).toUpperCase();
  return `<div class="${PLACEHOLDER_SIZES[size] || PLACEHOLDER_SIZES.card} bg-gradient-to-br ${gradient} cover-placeholder">${escapeHtml(letter)}</div>`;
}

// Global function for img onerror fallback (see the delegated 'error'
// listener below - reads data-ph-title/data-ph-idx/data-ph-size off the
// failed <img>).
window.makePlaceholder = function(title, index, size = 'card') {
  return makePlaceholderHtml(title, index, size);
};

function formatSize(size) {
  if (typeof size === 'string') return size;
  if (typeof size === 'number') {
    if (size > 1073741824) return (size / 1073741824).toFixed(1) + ' GB';
    if (size > 1048576) return (size / 1048576).toFixed(1) + ' MB';
    if (size > 1024) return (size / 1024).toFixed(1) + ' KB';
    return size + ' B';
  }
  return '';
}

function getDownloadKey(result) {
  return [
    result.source || '',
    result.download_url || '',
    result.url || '',
    result.abb_url || '',
    result.info_hash || '',
    result.magnet || '',
    result.md5 || '',
    result.source_id || '',
    result.title || '',
    result.author || '',
  ].join('|');
}

function hasTrackedAnnaDownload(downloadKey) {
  for (const tracked of state.trackedDownloadJobs.values()) {
    if (tracked.key === downloadKey && tracked.source === 'annas') return true;
  }
  return false;
}

function hasTrackedDirectDownload(downloadKey) {
  for (const tracked of state.trackedDownloadJobs.values()) {
    if (tracked.key === downloadKey && tracked.source !== 'annas') return true;
  }
  return false;
}

function getTrackedDownloadJob(downloadKey) {
  for (const [jobId, tracked] of state.trackedDownloadJobs.entries()) {
    if (tracked.key !== downloadKey) continue;
    const job = state.downloadJobs.find(candidate => String(candidate.job_id) === String(jobId));
    if (job) return job;
  }
  return null;
}

function setDownloadOutcome(downloadKey, status, persist = false) {
  const prevTimer = state.downloadOutcomeTimers.get(downloadKey);
  if (prevTimer) clearTimeout(prevTimer);

  state.downloadOutcomes.set(downloadKey, { status });
  renderSearchResults();

  if (persist) return;

  const timer = setTimeout(() => {
    state.downloadOutcomes.delete(downloadKey);
    state.downloadOutcomeTimers.delete(downloadKey);
    renderSearchResults();
  }, 2500);
  state.downloadOutcomeTimers.set(downloadKey, timer);
}

function isTerminalDownloadStatus(status) {
  return status === 'completed' || status === 'error' || status === 'dead_letter';
}

function isActiveDownloadStatus(status) {
  return status === 'queued' || status === 'searching' || status === 'downloading' || status === 'organizing' || status === 'importing' || status === 'retry_wait';
}

function trackDownloadJob(downloadKey, jobId, title, source, url = '') {
  if (!jobId) return;
  state.trackedDownloadJobs.set(String(jobId), { key: downloadKey, title, source, url });
  startDownloadPolling();
  refreshDownloads();
  renderSearchResults();
}

// ============================================================
// DOWNLOAD
// ============================================================
async function startDownload(result) {
  const downloadKey = getDownloadKey(result);
  if (state.pendingDownloads.has(downloadKey)) return;

  state.pendingDownloads.add(downloadKey);
  renderSearchResults();

  try {
    const body = {
      title: result.title,
      // Direct-download sources (Gutenberg, Standard Ebooks) carry their
      // link in epub_url — without this fallback their Download button 400s.
      download_url: result.download_url || result.url || result.epub_url || '',
      abb_url: result.abb_url || '',
      source: result.source,
      source_id: result.source_id || '',
      md5: result.md5 || '',
      author: result.author || '',
      info_hash: result.info_hash || '',
      magnet: result.magnet || '',
      // Preserve usenet-vs-torrent routing: Prowlarr proxy download URLs don't
      // match the backend's NZB URL heuristics, so without this a usenet grab
      // is misrouted to the torrent client and silently discarded.
      media_type: result.media_type || '',
      download_protocol: result.download_protocol || '',
      // The server refuses books already in the library. Sending force with a
      // result the user was shown as owned is the "Download anyway" click.
      force: !!result.in_library,
    };

    const resp = await api('/api/download', {
      method: 'POST',
      body: JSON.stringify(body),
    });
    let data = {};
    try {
      data = await resp.json();
    } catch {
      data = {};
    }

    // The library can gain the book between the search and the click, so a
    // result that was not flagged can still come back owned. Flag it now: the
    // re-render turns this button into "Download anyway".
    if (resp.status === 409 && data.in_library) {
      result.in_library = true;
      if (data.library_item_id) result.library_item_id = data.library_item_id;
      if (data.library_title) result.library_title = data.library_title;
      showToast(t('already_in_library', {title: data.library_title || result.title}), 'warning');
      return;
    }
    // data was already parsed above (falling back to {} if the body wasn't
    // JSON) - reuse the same rule apiJson uses via pickErrorMessage, since
    // this call bypasses apiJson itself for the 409 check above.
    if (!resp.ok) throw new Error(pickErrorMessage(data, resp.status));

    if (result.source === 'annas' && data.job_id) {
      setDownloadOutcome(downloadKey, 'loading', true);
      trackAnnaDownload(data.job_id, downloadKey, result.title, result.download_url || result.url || '');
    } else if (data.success || data.job_id) {
      if (data.job_id) {
        setDownloadOutcome(downloadKey, 'loading', true);
        trackDownloadJob(downloadKey, data.job_id, result.title, result.source, result.download_url || result.url || '');
        showToast(t('download_started', {title: result.title}), 'info');
      } else {
        setDownloadOutcome(downloadKey, 'success');
        showToast(t('download_started', {title: result.title}), 'success');
      }
    } else {
      if (result.source === 'annas' && isAnnaNoMatchError(data.error || '')) {
        setDownloadOutcome(downloadKey, 'error', true);
        showAnnaNoMatchToast(result.title, result.download_url || result.url || '');
      } else {
        setDownloadOutcome(downloadKey, 'error');
        showToast(t('download_failed', {msg: data.error || t('unknown_error')}), 'error');
      }
    }
  } catch (err) {
    if (err.message !== 'Unauthorized') {
      if (result.source === 'annas' && isAnnaNoMatchError(err.message || '')) {
        setDownloadOutcome(downloadKey, 'error', true);
        showAnnaNoMatchToast(result.title, result.download_url || result.url || '');
      } else {
        setDownloadOutcome(downloadKey, 'error');
        showToast(t('download_failed', {msg: err.message}), 'error');
      }
    }
  } finally {
    state.pendingDownloads.delete(downloadKey);
    renderSearchResults();
  }
}

function setDownloadsRefreshLoading(loading) {
  const button = document.getElementById('downloads-refresh-btn');
  const icon = document.getElementById('downloads-refresh-icon');
  if (!button || !icon) return;

  button.disabled = loading;
  if (loading) {
    button.setAttribute('aria-busy', 'true');
    icon.classList.add('spin');
  } else {
    button.removeAttribute('aria-busy');
    icon.classList.remove('spin');
  }
}

async function refreshDownloads(manual = false) {
  if (manual) setDownloadsRefreshLoading(true);

  try {
    const data = await apiJson('/api/downloads');
    state.downloadJobs = data.downloads || data.jobs || [];
    syncTrackedDownloadJobs(state.downloadJobs);
    renderDownloadList();
  } catch (err) {
    if (err.message !== 'Unauthorized') {
      showToast(t('failed_load_downloads'), 'error');
    }
  } finally {
    if (manual) setDownloadsRefreshLoading(false);
  }
}

function renderDownloadList() {
  const jobs = state.downloadJobs || [];
  const container = document.getElementById('downloads-list');
  const emptyEl = document.getElementById('downloads-empty');

  // Update badge
  const activeCount = jobs.filter(j => isActiveDownloadStatus(j.status)).length;
  const badge = document.getElementById('dl-badge');
  if (activeCount > 0) {
    badge.textContent = activeCount;
    badge.classList.remove('hidden');
  } else {
    badge.classList.add('hidden');
  }

  if (jobs.length === 0) {
    container.innerHTML = '';
    emptyEl.classList.remove('hidden');
    return;
  }

  emptyEl.classList.add('hidden');
  container.innerHTML = jobs.map(renderDownloadJob).join('');
}

function renderDownloadJob(job) {
  const st = STATUS_STYLES[job.status] || STATUS_STYLES.queued;
  const progress = job.progress || 0;
  const showProgress = job.status === 'downloading' && progress > 0;
  const retryKey = String(job.job_id);
  const retryPending = state.pendingRetryDownloads.has(retryKey);

  let actions = '';
  if (job.status === 'error' || job.status === 'dead_letter') {
    actions = `
      <button
        data-action="retryDownload" data-job-id="${escapeHtml(job.job_id)}"
        ${retryPending ? 'disabled aria-busy="true"' : ''}
        class="px-2.5 py-1 text-xs bg-slate-700 hover:bg-slate-600 text-slate-300 rounded transition-colors flex items-center gap-1 disabled:opacity-100"
      >
        ${retryPending ? '<svg class="w-3.5 h-3.5 spin" viewBox="0 0 24 24" fill="none" aria-hidden="true"><circle class="opacity-25" cx="12" cy="12" r="9" stroke="currentColor" stroke-width="2"></circle><path class="opacity-90" fill="currentColor" d="M12 3a9 9 0 0 1 9 9h-2.5A6.5 6.5 0 0 0 12 5.5V3z"></path></svg>' : ''}
        <span>${retryPending ? t('loading') : t('retry')}</span>
      </button>`;
  }

  return `
    <div class="bg-slate-900 border ${st.border} rounded-xl p-4 flex flex-col sm:flex-row sm:items-center gap-3">
      <div class="flex-1 min-w-0">
        <div class="flex items-center gap-2 mb-1">
          <span class="px-2 py-0.5 rounded text-xs font-medium ${st.bg} ${st.text}">${t('status_' + job.status)}</span>
          ${job.source ? `<span class="text-xs text-slate-500">${escapeHtml(job.source)}</span>` : ''}
        </div>
        <h4 class="text-sm font-medium text-white truncate" title="${escapeHtml(job.title || '')}">${escapeHtml(job.title || 'Unknown')}</h4>
        ${job.detail ? `<p class="text-xs text-slate-400 mt-1 truncate" title="${escapeHtml(job.detail)}">${escapeHtml(job.detail)}</p>` : ''}
        ${job.max_retries > 0 && job.retry_count > 0 ? `<p class="text-xs text-amber-400 mt-1">${escapeHtml(`Attempt ${Math.min(job.retry_count + 1, job.max_retries + 1)}/${job.max_retries + 1}`)}</p>` : ''}
        ${job.error ? `<p class="text-xs text-red-400 mt-1 truncate">${escapeHtml(job.error)}</p>` : ''}
        ${showProgress ? `
          <div class="mt-2 w-full bg-slate-800 rounded-full h-1.5">
            <div class="progress-bar bg-indigo-500 h-1.5 rounded-full" style="width:${progress}%"></div>
          </div>
          <span class="text-xs text-slate-500 mt-1">${progress.toFixed(1)}%</span>
        ` : ''}
      </div>
      <div class="flex items-center gap-2 flex-shrink-0">
        ${job.size ? `<span class="text-xs text-slate-500">${escapeHtml(formatSize(job.size))}</span>` : ''}
        ${actions}
      </div>
    </div>
  `;
}

function syncTrackedDownloadJobs(jobs) {
  const jobsById = new Map((jobs || []).map(job => [String(job.job_id), job]));
  let hasPendingTrackedJob = false;

  for (const [jobId, tracked] of [...state.trackedDownloadJobs.entries()]) {
    const job = jobsById.get(jobId);
    if (!job) {
      hasPendingTrackedJob = true;
      continue;
    }

    if (job.status === 'completed') {
      state.trackedDownloadJobs.delete(jobId);
      setDownloadOutcome(tracked.key, 'success');
      showToast(t('download_complete', {title: tracked.title || job.title || t('unknown_title')}), 'success');
      continue;
    }

    if (TERMINAL_DOWNLOAD_STATUSES.has(job.status)) {
      state.trackedDownloadJobs.delete(jobId);
      if (isAnnaNoMatchError(job.error || '')) {
        setDownloadOutcome(tracked.key, 'error', true);
        showAnnaNoMatchToast(tracked.title || job.title || 'Unknown', tracked.url || '');
      } else {
        setDownloadOutcome(tracked.key, 'error');
        showToast(t('download_failed', {msg: job.error || t('unknown_error')}), 'error');
      }
      continue;
    }

    hasPendingTrackedJob = true;
    Object.assign(tracked, {
      status: job.status,
      detail: job.detail || '',
      retryCount: job.retry_count || 0,
      maxRetries: job.max_retries || 0,
    });
    setDownloadOutcome(tracked.key, 'loading', true);
  }

  const hasActiveJob = (jobs || []).some(job => isActiveDownloadStatus(job.status));
  if (!hasPendingTrackedJob && state.trackedDownloadJobs.size === 0 && !hasActiveJob) {
    stopDownloadPolling();
  }
}

function trackAnnaDownload(jobId, downloadKey, title, url) {
  for (const [trackedJobId, tracked] of [...state.trackedDownloadJobs.entries()]) {
    if (tracked.key === downloadKey) {
      state.trackedDownloadJobs.delete(trackedJobId);
    }
  }
  state.trackedDownloadJobs.set(String(jobId), { key: downloadKey, title, url: url || '', source: 'annas' });
  startDownloadPolling();
  refreshDownloads();
}

async function retryDownload(jobId) {
  const key = String(jobId);
  if (state.pendingRetryDownloads.has(key)) return;

  state.pendingRetryDownloads.add(key);
  renderDownloadList();

  try {
    await apiJson(`/api/downloads/jobs/${jobId}/retry`, { method: 'POST' });
    showToast(t('retrying_download'), 'info');
    await refreshDownloads();
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('retry_failed'), 'error');
  } finally {
    state.pendingRetryDownloads.delete(key);
    renderDownloadList();
  }
}

async function clearCompleted() {
  const button = document.getElementById('downloads-clear-btn');
  const icon = document.getElementById('downloads-clear-icon');
  if (button && icon) {
    button.disabled = true;
    button.setAttribute('aria-busy', 'true');
    icon.classList.remove('hidden');
  }

  try {
    await apiJson('/api/downloads/clear', { method: 'POST' });
    showToast(t('cleared_completed'), 'success');
    await refreshDownloads();
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('failed_clear'), 'error');
  } finally {
    if (button && icon) {
      button.disabled = false;
      button.removeAttribute('aria-busy');
      icon.classList.add('hidden');
    }
  }
}

function startDownloadPolling() {
  stopDownloadPolling();
  state.downloadPollTimer = setInterval(refreshDownloads, 5000);
}

function stopDownloadPolling() {
  if (state.downloadPollTimer) {
    clearInterval(state.downloadPollTimer);
    state.downloadPollTimer = null;
  }
}

// ============================================================
// DISCOVER — browse catalog metadata (Google Books + Open Library) and
// Request a book, distinct from the Search tab above (indexer search for
// a book you already know you want).
// ============================================================
let discoverTimeout = null;
let discoverAbort = null;
let discoverGeneration = 0;
state.discoverResults = [];
state.discoverRequesting = new Set(); // source_id currently being requested
state.discoverWatching = new Set(); // source_id currently being added to the wishlist
state.discoverGenre = 'fiction'; // active browse chip; null while a search query is active

const DISCOVER_GENRES = ['fiction', 'fantasy', 'mystery', 'science_fiction', 'romance', 'biography', 'history', 'young_adult', 'horror', 'thriller'];

document.getElementById('discover-input').addEventListener('input', (e) => {
  clearTimeout(discoverTimeout);
  const q = e.target.value.trim();
  if (q.length === 0) {
    // Cleared back to nothing typed - fall back to browsing instead of
    // leaving the last search's results stranded on screen.
    browseDiscoverGenre(state.discoverGenre || 'fiction');
    return;
  }
  if (q.length < 2) return;
  discoverTimeout = setTimeout(() => doDiscoverSearch(q), 300);
});

document.getElementById('discover-input').addEventListener('keydown', (e) => {
  if (e.key === 'Enter') {
    clearTimeout(discoverTimeout);
    const q = e.target.value.trim();
    if (q.length >= 1) doDiscoverSearch(q);
  }
});

// Loads the default browse row the first time Discover is opened. Cheap to
// call on every tab switch - it's a no-op once there's already something on
// screen (a search or a browsed genre).
function loadDiscoverIfEmpty() {
  renderDiscoverGenreChips();
  if (state.discoverResults.length === 0 && !document.getElementById('discover-input').value.trim()) {
    browseDiscoverGenre(state.discoverGenre || 'fiction');
  }
}

function renderDiscoverGenreChips() {
  document.getElementById('discover-genres').innerHTML = DISCOVER_GENRES.map(g => `
    <button data-action="browseDiscoverGenre" data-genre="${g}" class="px-3 py-1.5 rounded-full text-sm font-medium whitespace-nowrap transition-colors ${state.discoverGenre === g ? 'bg-indigo-600 text-white' : 'bg-slate-800 hover:bg-slate-700 text-slate-300'}">${escapeHtml(t(`genre_${g}`))}</button>
  `).join('');
}

async function doDiscoverSearch(query) {
  state.discoverGenre = null;
  renderDiscoverGenreChips();
  document.getElementById('discover-section-title').classList.add('hidden');
  await fetchDiscoverResults(`/api/discover/search?q=${encodeURIComponent(query)}`, err =>
    showToast(t('search_failed', { msg: err.message }), 'error'));
}

async function browseDiscoverGenre(subject) {
  document.getElementById('discover-input').value = '';
  state.discoverGenre = subject;
  renderDiscoverGenreChips();
  const titleEl = document.getElementById('discover-section-title');
  titleEl.textContent = t('discover_genre_heading', { genre: t(`genre_${subject}`) });
  titleEl.classList.remove('hidden');
  await fetchDiscoverResults(`/api/discover/genre/${encodeURIComponent(subject)}`, () =>
    showToast(t('discover_genre_failed'), 'error'));
}

// Shared fetch/render/error-state plumbing for both discover flows (search
// and genre-browse) - same abort/generation guarding either way, only the
// URL and the error toast wording differ.
async function fetchDiscoverResults(url, onError) {
  if (discoverAbort) discoverAbort.abort();
  discoverAbort = new AbortController();
  const gen = ++discoverGeneration;

  document.getElementById('discover-spinner').classList.remove('hidden');
  document.getElementById('discover-no-results').classList.add('hidden');

  try {
    const data = await apiJson(url, { signal: discoverAbort.signal });
    if (gen !== discoverGeneration) return; // a newer request superseded this one
    state.discoverResults = data.results || [];
    renderDiscoverResults();
    document.getElementById('discover-no-results').classList.toggle('hidden', state.discoverResults.length > 0);
  } catch (err) {
    if (err.name === 'AbortError') return;
    if (err.message !== 'Unauthorized') onError(err);
  } finally {
    if (gen === discoverGeneration) {
      document.getElementById('discover-spinner').classList.add('hidden');
    }
  }
}

function renderDiscoverResults() {
  const container = document.getElementById('discover-results');
  container.innerHTML = state.discoverResults.map((r, i) => renderDiscoverCard(r, i)).join('');
}

function renderDiscoverCard(result, index) {
  // data-ph-* wires this into the same broken-image fallback the Library/
  // Search grids already use (Open Library / Google Books cover URLs 404
  // often enough that this was leaving a bare broken-image icon before).
  const coverHtml = result.cover_url
    ? `<img src="${escapeHtml(result.cover_url)}" alt="" class="w-full h-48 object-cover" loading="lazy" data-ph-title="${escapeHtml(result.title || '')}" data-ph-idx="${index}">`
    : makePlaceholderHtml(result.title || '?', index);

  const ownedBadge = result.in_library
    ? `<span class="absolute top-2 right-2 px-2 py-0.5 rounded text-xs font-medium bg-emerald-600 text-white">${escapeHtml(t('in_library'))}</span>`
    : (result.requested
      ? `<span class="absolute top-2 right-2 px-2 py-0.5 rounded text-xs font-medium bg-amber-600 text-white">${escapeHtml(t('requested_badge'))}</span>`
      : (result.watching
        ? `<span class="absolute top-2 right-2 px-2 py-0.5 rounded text-xs font-medium bg-sky-600 text-white">${escapeHtml(t('watching_badge'))}</span>`
        : ''));

  const srcLabel = result.source === 'google_books' ? 'Google Books' : 'Open Library';

  return `
    <div class="book-card bg-slate-900 rounded-xl overflow-hidden border border-slate-800 hover:border-slate-600 flex flex-col cursor-pointer" data-action="openDiscoverDetail" data-idx="${index}">
      <div class="relative">
        ${coverHtml}
        <span class="absolute top-2 left-2 px-2 py-0.5 rounded text-xs font-medium bg-slate-700 text-slate-200">${escapeHtml(srcLabel)}</span>
        ${ownedBadge}
      </div>
      <div class="p-3 flex-1 flex flex-col">
        <h3 class="text-sm font-semibold text-white line-clamp-2 mb-1" title="${escapeHtml(result.title || '')}">${escapeHtml(result.title || 'Unknown')}</h3>
        <p class="text-xs text-slate-400 line-clamp-1">${escapeHtml(result.author || '')}</p>
      </div>
    </div>`;
}

let discoverDetailAbort = null;

function openDiscoverDetail(index) {
  const result = state.discoverResults[index];
  if (!result) return;
  openDiscoverDetailResult(result);
}

// Opens a recommended book from inside the modal (see renderDiscoverModalRecommended)
// - looked up by index into the currently-open result's own .recommended
// list, not state.discoverResults, since recommended items never appear in
// the main grid.
function openRecommendedBook(idx) {
  const current = state.discoverDetailResult;
  const rec = current && (current.recommended || [])[idx];
  if (!rec) return;
  openDiscoverDetailResult(rec);
}

function openDiscoverDetailResult(result) {
  state.discoverDetailResult = result;
  showDiscoverModal(result);

  // The search result carries only summary fields (no description, rating,
  // or recommendations) - fetch the full detail in the background and merge
  // it in once it lands, so the modal opens instantly instead of blocking
  // on a network round-trip. author is passed through as a hint: Open
  // Library's work-detail lookup can't resolve the author's name on its
  // own, so the backend needs the one the summary card already had to
  // compute "more by this author".
  if (discoverDetailAbort) discoverDetailAbort.abort();
  discoverDetailAbort = new AbortController();
  const signal = discoverDetailAbort.signal;

  const url = `/api/discover/book/${encodeURIComponent(result.source)}/${encodeURIComponent(result.source_id)}`
    + `?author=${encodeURIComponent(result.author || '')}`;

  apiJson(url, { signal })
    .then(detail => {
      if (signal.aborted || state.discoverDetailResult !== result) return; // modal moved on
      // Open Library's work-detail lookup (GetWork, server-side) only has a
      // much less reliable OLID-guessed cover to fall back to - no cover_i
      // the way search results have. If the summary card already had a
      // real cover, keep it rather than let a worse guess silently replace
      // a cover that was already working (this is why the cover used to
      // appear to "disappear" the moment you opened a book's description).
      if (result.cover_url && detail.cover_url) delete detail.cover_url;
      Object.assign(result, detail);
      showDiscoverModal(result);
    })
    .catch(err => {
      if (err.name === 'AbortError') return;
      if (err.message !== 'Unauthorized') {
        showToast(t('discover_detail_error'), 'error');
      }
    });
}

function renderRatingHtml(rating, count) {
  if (!rating || !count) return '';
  const rounded = Math.round(rating);
  const stars = '★'.repeat(Math.max(0, Math.min(5, rounded))) + '☆'.repeat(5 - Math.max(0, Math.min(5, rounded)));
  return `<p class="text-xs text-amber-400 flex items-center gap-1.5 mb-1">
      <span class="tracking-tight" aria-hidden="true">${stars}</span>
      <span class="text-slate-500">${rating.toFixed(1)} (${count})</span>
    </p>`;
}

function showDiscoverModal(result) {
  const modal = document.getElementById('discover-modal');
  modal.classList.remove('hidden');
  modal.classList.add('flex');

  // data-ph-* wires this into the shared broken-image fallback (see the
  // delegated 'error' listener) with the 'modal' size variant, so a cover
  // URL that 404s falls back to the gradient placeholder instead of a bare
  // broken-image icon - previously the cover had no fallback at all here,
  // so it visibly vanished the moment you opened a book's description.
  const coverHtml = result.cover_url
    ? `<img src="${escapeHtml(result.cover_url)}" alt="" class="w-24 h-36 object-cover rounded-lg shrink-0" data-ph-title="${escapeHtml(result.title || '')}" data-ph-idx="0" data-ph-size="modal">`
    : makePlaceholderHtml(result.title || '?', 0, 'modal');

  const metaBits = [result.published_date, result.page_count ? `${result.page_count}p` : '', (result.categories || [])[0]]
    .filter(Boolean).map(escapeHtml).join(' · ');

  document.getElementById('discover-modal-body').innerHTML = `
    ${coverHtml}
    <div class="min-w-0">
      <h2 class="text-lg font-bold text-white leading-tight mb-1">${escapeHtml(result.title || 'Unknown')}</h2>
      <p class="text-sm text-slate-400 mb-1">${escapeHtml(result.author || '')}</p>
      ${renderRatingHtml(result.rating, result.ratings_count)}
      <p class="text-xs text-slate-500">${metaBits}</p>
    </div>`;
  document.getElementById('discover-modal-description').textContent = result.description || '';
  renderDiscoverModalActions(result);
  renderDiscoverModalRecommended(result);
}

function renderDiscoverModalRecommended(result) {
  const container = document.getElementById('discover-modal-recommended');
  const items = result.recommended || [];
  if (items.length === 0) {
    container.classList.add('hidden');
    container.innerHTML = '';
    return;
  }
  container.classList.remove('hidden');
  container.innerHTML = `
    <h3 class="text-xs font-semibold text-slate-400 uppercase tracking-wide mb-2">${escapeHtml(t('discover_recommended_title'))}</h3>
    <div class="flex gap-2 overflow-x-auto pb-1">${items.map(renderRecommendedCard).join('')}</div>`;
}

function renderRecommendedCard(r, i) {
  const coverHtml = r.cover_url
    ? `<img src="${escapeHtml(r.cover_url)}" alt="" class="w-full h-28 object-cover rounded-t-lg" loading="lazy" data-ph-title="${escapeHtml(r.title || '')}" data-ph-idx="${i}" data-ph-size="rec">`
    : makePlaceholderHtml(r.title || '?', i, 'rec');
  return `
    <button data-action="openRecommendedBook" data-idx="${i}" class="w-24 flex-shrink-0 text-left bg-slate-800/60 hover:bg-slate-800 rounded-lg overflow-hidden transition-colors">
      ${coverHtml}
      <p class="text-[11px] text-slate-300 px-1.5 py-1 line-clamp-2 leading-tight">${escapeHtml(r.title || '')}</p>
    </button>`;
}

function renderDiscoverModalActions(result) {
  const el = document.getElementById('discover-modal-actions');
  if (result.in_library) {
    el.innerHTML = `<span class="inline-block px-3 py-1.5 rounded-lg bg-emerald-600/20 text-emerald-400 text-sm font-medium">${escapeHtml(t('in_library'))}</span>`;
    return;
  }

  const key = `${result.source}:${result.source_id}`;
  const requesting = state.discoverRequesting.has(key);
  const requestBtn = result.requested
    ? `<span class="inline-block px-3 py-1.5 rounded-lg bg-amber-600/20 text-amber-400 text-sm font-medium">${escapeHtml(t('requested_badge'))}</span>`
    : `<button data-action="requestDiscoverBook" ${requesting ? 'disabled aria-busy="true"' : ''} class="px-4 py-2 rounded-lg text-sm font-medium transition-colors ${requesting ? 'bg-indigo-500/70 text-white cursor-not-allowed' : 'bg-indigo-600 hover:bg-indigo-500 text-white'}">
        ${requesting ? escapeHtml(t('requesting')) : escapeHtml(t('request_button'))}
      </button>`;

  // Watch: add to the wishlist so a title with no current indexer hit (an
  // unreleased book, an out-of-print one) still has somewhere to land - the
  // wishlist already tolerates that today, no new table needed.
  const watching = state.discoverWatching.has(key);
  const watchBtn = result.watching
    ? `<span class="inline-block px-3 py-1.5 rounded-lg bg-sky-600/20 text-sky-400 text-sm font-medium">${escapeHtml(t('watching_badge'))}</span>`
    : `<button data-action="watchDiscoverBook" ${watching ? 'disabled aria-busy="true"' : ''} class="px-4 py-2 rounded-lg text-sm font-medium transition-colors border ${watching ? 'border-slate-700 text-slate-500 cursor-not-allowed' : 'border-slate-600 text-slate-200 hover:bg-slate-800'}">
        ${watching ? escapeHtml(t('requesting')) : escapeHtml(t('watch_button'))}
      </button>`;

  // Watch author: admin-only, mirrors the existing admin-gated
  // POST /api/authors/monitor - surfaces a previously headless backend
  // feature rather than adding a new one.
  const watchAuthorBtn = (state.currentRole === 'admin' && result.author)
    ? `<button data-action="watchDiscoverAuthor" class="block mt-2 text-xs text-slate-500 hover:text-slate-300 underline underline-offset-2">${escapeHtml(t('watch_author_button', { author: result.author }))}</button>`
    : '';

  el.innerHTML = `
    <div class="flex flex-wrap gap-2">${requestBtn}${watchBtn}</div>
    ${watchAuthorBtn}`;
}

function hideDiscoverModal() {
  if (discoverDetailAbort) discoverDetailAbort.abort();
  const modal = document.getElementById('discover-modal');
  modal.classList.add('hidden');
  modal.classList.remove('flex');
}

async function requestDiscoverBook() {
  const result = state.discoverDetailResult;
  if (!result) return;
  const key = `${result.source}:${result.source_id}`;
  state.discoverRequesting.add(key);
  renderDiscoverModalActions(result);

  try {
    const data = await apiJson('/api/requests', {
      method: 'POST',
      body: JSON.stringify({
        title: result.title,
        author: result.author || '',
        book_type: 'ebook',
        cover_url: result.cover_url || '',
        description: result.description || '',
        isbn: result.isbn || '',
        source: result.source,
        year: result.published_date || '',
      }),
    });
    if (data.success) {
      result.requested = true;
      result.request_id = data.request?.id;
      showToast(t('request_sent', { title: result.title }), 'success');
      reflectDiscoverFlag(result, 'requested');
    }
  } catch (err) {
    if (err.message !== 'Unauthorized') {
      showToast(t('request_failed', { msg: err.message }), 'error');
    }
  } finally {
    state.discoverRequesting.delete(key);
    renderDiscoverModalActions(result);
  }
}

// Mirrors the grid card's flag to match the modal's, without a re-search -
// shared by requestDiscoverBook and watchDiscoverBook.
function reflectDiscoverFlag(result, flag) {
  const idx = state.discoverResults.findIndex(r => r.source === result.source && r.source_id === result.source_id);
  if (idx !== -1) {
    state.discoverResults[idx][flag] = true;
    renderDiscoverResults();
  }
}

async function watchDiscoverBook() {
  const result = state.discoverDetailResult;
  if (!result) return;
  const key = `${result.source}:${result.source_id}`;
  state.discoverWatching.add(key);
  renderDiscoverModalActions(result);

  try {
    await apiJson('/api/wishlist', {
      method: 'POST',
      body: JSON.stringify({ title: result.title, author: result.author || '', media_type: 'ebook' }),
    });
    result.watching = true;
    showToast(t('added_to_wishlist'), 'success');
    reflectDiscoverFlag(result, 'watching');
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('failed_add_wishlist'), 'error');
  } finally {
    state.discoverWatching.delete(key);
    renderDiscoverModalActions(result);
  }
}

async function watchDiscoverAuthor() {
  const result = state.discoverDetailResult;
  if (!result || !result.author) return;
  try {
    await apiJson('/api/authors/monitor', {
      method: 'POST',
      body: JSON.stringify({ name: result.author }),
    });
    showToast(t('author_watch_added', { author: result.author }), 'success');
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('author_watch_failed'), 'error');
  }
}

// ============================================================
// LIBRARY
// ============================================================
let librarySearchTimeout = null;

document.getElementById('library-search').addEventListener('input', (e) => {
  clearTimeout(librarySearchTimeout);
  state.libraryPage = 1;
  librarySearchTimeout = setTimeout(() => loadLibrary(), 400);
});

async function loadLibrary() {
  const tab = state.libraryTab;
  const q = document.getElementById('library-search').value.trim();
  const page = state.libraryPage;

  const endpoints = {
    ebooks: `/api/library?page=${page}${q ? '&q=' + encodeURIComponent(q) : ''}`,
    audiobooks: `/api/library/audiobooks?page=${page}${q ? '&q=' + encodeURIComponent(q) : ''}`,
    manga: `/api/library/manga?page=${page}${q ? '&q=' + encodeURIComponent(q) : ''}`,
  };

  const container = document.getElementById('library-results');
  const emptyEl = document.getElementById('library-empty');
  const paginationEl = document.getElementById('library-pagination');

  try {
    const data = await apiJson(endpoints[tab]);
    const items = data.items || [];
    state.libraryPages = data.pages || 1;

    if (items.length === 0) {
      container.innerHTML = '';
      emptyEl.classList.remove('hidden');
      paginationEl.classList.add('hidden');
      return;
    }

    emptyEl.classList.add('hidden');

    // Group items by series and render with section headers
    const renderFn = tab === 'ebooks' ? renderLibraryEbook : tab === 'audiobooks' ? renderLibraryAudiobook : renderLibraryManga;
    container.innerHTML = renderGroupedBySeries(items, renderFn);

    // Pagination
    if (state.libraryPages > 1) {
      paginationEl.classList.remove('hidden');
      renderPagination(paginationEl, page, state.libraryPages);
    } else {
      paginationEl.classList.add('hidden');
    }
  } catch (err) {
    if (err.message !== 'Unauthorized') {
      container.innerHTML = `<div class="col-span-full text-center py-10 text-slate-500">${t('failed_load_library')}</div>`;
    }
  }
}

function seriesBaseName(series) {
  // Strip "#N", "Book N", "(N)", "Vol N", "Volume N" suffixes to get the base series name
  if (!series) return '';
  return series
    .replace(/\s*#\s*[\d.]+.*$/, '')
    .replace(/\s*Book\s+[\d.]+.*$/i, '')
    .replace(/\s*Vol(ume)?\s*\.?\s*[\d.]+.*$/i, '')
    .replace(/\s*\([\d.]+\).*$/, '')
    .replace(/\s*,\s*$/, '')
    .trim();
}

function renderGroupedBySeries(items, renderFn) {
  const groups = new Map(); // base series name → items
  const standalone = [];
  let idx = 0;

  for (const item of items) {
    const raw = item.series || '';
    const base = seriesBaseName(raw);
    if (base) {
      if (!groups.has(base)) groups.set(base, []);
      groups.get(base).push(item);
    } else {
      standalone.push(item);
    }
  }

  let html = '';
  for (const [series, groupItems] of groups) {
    if (groupItems.length > 1) {
      // Series header
      html += `<div class="col-span-full mt-4 mb-2 first:mt-0">
        <div class="flex items-center gap-3">
          <h3 class="text-sm font-semibold text-indigo-400">${escapeHtml(series)}</h3>
          <span class="text-xs text-slate-600">${t('n_items', {n: groupItems.length})}</span>
          <div class="flex-1 border-t border-slate-800"></div>
        </div>
      </div>`;
    }
    for (const item of groupItems) {
      html += renderFn(item, idx++);
    }
    if (groupItems.length > 1) {
      // Spacer after series group
      html += `<div class="col-span-full h-2"></div>`;
    }
  }

  // Standalone items (no series)
  if (standalone.length > 0 && groups.size > 0) {
    html += `<div class="col-span-full mt-4 mb-2">
      <div class="flex items-center gap-3">
        <h3 class="text-sm font-semibold text-slate-500">${t('other')}</h3>
        <div class="flex-1 border-t border-slate-800"></div>
      </div>
    </div>`;
  }
  for (const item of standalone) {
    html += renderFn(item, idx++);
  }

  return html;
}

function renderLibraryEbook(item, index) {
  const coverHtml = item.cover_url
    ? `<img src="${escapeHtml(item.cover_url)}" alt="" class="w-full h-48 object-cover" loading="lazy" data-ph-title="${escapeHtml(item.title || '')}" data-ph-idx="${index}">`
    : makePlaceholderHtml(item.title || '?', index);

  const format = item.format || (item.file_path || '').split('.').pop() || '';

  const seriesBadge = item.series ? `<p class="text-xs text-indigo-400 line-clamp-1 mb-1">${escapeHtml(item.series)}</p>` : '';

  return `
    <div class="book-card bg-slate-900 rounded-xl overflow-hidden border border-slate-800 hover:border-slate-600 relative group">
      ${coverHtml}
      ${downloadButtonHtml(item)}
      <button data-action="deleteLibraryItem" data-id="${escapeHtml(item.id || '')}" data-type="book" data-title="${escapeHtml(item.title || '')}"
        class="absolute top-2 right-2 w-7 h-7 bg-red-600/80 hover:bg-red-500 text-white rounded-full text-xs opacity-0 group-hover:opacity-100 transition-opacity flex items-center justify-center" title="Remove from library">&#x2715;</button>
      <div class="p-3">
        <h3 class="text-sm font-semibold text-white line-clamp-2 mb-1">${escapeHtml(item.title || 'Unknown')}</h3>
        <p class="text-xs text-slate-400 line-clamp-1 mb-1">${escapeHtml(item.author || '')}</p>
        ${seriesBadge}
        <div class="flex items-center gap-2 text-xs text-slate-500">
          ${format ? `<span class="uppercase">${escapeHtml(format)}</span>` : ''}
          ${item.size ? `<span>${escapeHtml(formatSize(item.size))}</span>` : ''}
        </div>
      </div>
    </div>
  `;
}

function renderLibraryAudiobook(item, index) {
  const coverHtml = item.cover_url
    ? `<img src="${escapeHtml(item.cover_url)}" alt="" class="w-full h-48 object-cover" loading="lazy" data-ph-title="${escapeHtml(item.title || '')}" data-ph-idx="${index}">`
    : makePlaceholderHtml(item.title || '?', index);

  const duration = item.duration_hours ? `${item.duration_hours.toFixed(1)}h` : '';

  return `
    <div class="book-card bg-slate-900 rounded-xl overflow-hidden border border-slate-800 hover:border-slate-600 relative group">
      ${coverHtml}
      ${downloadButtonHtml(item)}
      <button data-action="deleteLibraryItem" data-id="${escapeHtml(item.id || '')}" data-type="audiobook" data-title="${escapeHtml(item.title || '')}"
        class="absolute top-2 right-2 w-7 h-7 bg-red-600/80 hover:bg-red-500 text-white rounded-full text-xs opacity-0 group-hover:opacity-100 transition-opacity flex items-center justify-center" title="Remove from library">&#x2715;</button>
      <div class="p-3">
        <h3 class="text-sm font-semibold text-white line-clamp-2 mb-1">${escapeHtml(item.title || 'Unknown')}</h3>
        <p class="text-xs text-slate-400 line-clamp-1 mb-1">${escapeHtml(item.author || '')}</p>
        ${item.series ? `<p class="text-xs text-indigo-400 line-clamp-1 mb-1">${escapeHtml(item.series)}</p>` : ''}
        <div class="flex items-center gap-2 text-xs text-slate-500 mb-2">
          ${duration ? `<span>${duration}</span>` : ''}
          ${item.num_files ? `<span>${t('n_files', {n: item.num_files})}</span>` : ''}
        </div>
        ${item.abs_url ? `<a href="${escapeHtml(item.abs_url)}" target="_blank" class="text-xs text-indigo-400 hover:text-indigo-300 transition-colors">${t('open_in_abs')}</a>` : ''}
      </div>
    </div>
  `;
}

function renderLibraryManga(item, index) {
  const coverHtml = item.cover_url
    ? `<img src="${escapeHtml(item.cover_url)}" alt="" class="w-full h-48 object-cover" loading="lazy" data-ph-title="${escapeHtml(item.name || '')}" data-ph-idx="${index}">`
    : makePlaceholderHtml(item.name || '?', index);

  return `
    <div class="book-card bg-slate-900 rounded-xl overflow-hidden border border-slate-800 hover:border-slate-600">
      ${coverHtml}
      <div class="p-3">
        <h3 class="text-sm font-semibold text-white line-clamp-2 mb-1">${escapeHtml(item.name || 'Unknown')}</h3>
        <div class="flex items-center gap-2 text-xs text-slate-500 mb-2">
          ${item.pages ? `<span>${t('n_pages', {n: item.pages})}</span>` : ''}
          ${item.library ? `<span>${escapeHtml(item.library)}</span>` : ''}
        </div>
        ${item.kavita_url ? `<a href="${escapeHtml(item.kavita_url)}" target="_blank" class="text-xs text-indigo-400 hover:text-indigo-300 transition-colors">${t('open_in_kavita')}</a>` : ''}
      </div>
    </div>
  `;
}

async function deleteLibraryItem(id, type, title) {
  if (!id) return;
  if (!confirm(`Remove "${title}" from library?`)) return;
  try {
    await apiJson(`/api/library/${type}/${id}`, { method: 'DELETE' });
    showToast(`Removed "${title}"`, 'success');
    loadLibrary();
  } catch (err) {
    if (err.message !== 'Unauthorized') {
      showToast(`Failed to remove: ${err.message}`, 'error');
    }
  }
}

function renderPagination(container, currentPage, totalPages) {
  let html = '';

  // Previous
  html += `<button data-action="goLibraryPage" data-page="${currentPage - 1}" class="px-3 py-1.5 text-sm rounded-lg ${currentPage <= 1 ? 'bg-slate-800 text-slate-600 cursor-not-allowed' : 'bg-slate-800 hover:bg-slate-700 text-slate-300'}" ${currentPage <= 1 ? 'disabled' : ''}>${t('prev')}</button>`;

  // Page numbers
  const maxVisible = 7;
  let start = Math.max(1, currentPage - Math.floor(maxVisible / 2));
  let end = Math.min(totalPages, start + maxVisible - 1);
  if (end - start < maxVisible - 1) start = Math.max(1, end - maxVisible + 1);

  if (start > 1) {
    html += `<button data-action="goLibraryPage" data-page="1" class="px-3 py-1.5 text-sm rounded-lg bg-slate-800 hover:bg-slate-700 text-slate-300">1</button>`;
    if (start > 2) html += `<span class="text-slate-600 px-1">...</span>`;
  }

  for (let i = start; i <= end; i++) {
    html += `<button data-action="goLibraryPage" data-page="${i}" class="px-3 py-1.5 text-sm rounded-lg ${i === currentPage ? 'bg-indigo-600 text-white' : 'bg-slate-800 hover:bg-slate-700 text-slate-300'}">${i}</button>`;
  }

  if (end < totalPages) {
    if (end < totalPages - 1) html += `<span class="text-slate-600 px-1">...</span>`;
    html += `<button data-action="goLibraryPage" data-page="${totalPages}" class="px-3 py-1.5 text-sm rounded-lg bg-slate-800 hover:bg-slate-700 text-slate-300">${totalPages}</button>`;
  }

  // Next
  html += `<button data-action="goLibraryPage" data-page="${currentPage + 1}" class="px-3 py-1.5 text-sm rounded-lg ${currentPage >= totalPages ? 'bg-slate-800 text-slate-600 cursor-not-allowed' : 'bg-slate-800 hover:bg-slate-700 text-slate-300'}" ${currentPage >= totalPages ? 'disabled' : ''}>${t('next')}</button>`;

  container.innerHTML = html;
}

function goLibraryPage(page) {
  if (page < 1 || page > state.libraryPages) return;
  state.libraryPage = page;
  loadLibrary();
  window.scrollTo({ top: 0, behavior: 'smooth' });
}

// ============================================================
// WISHLIST
// ============================================================
async function loadWishlist() {
  try {
    const data = await apiJson('/api/wishlist');
    const items = data.items || [];
    const container = document.getElementById('wishlist-list');
    const emptyEl = document.getElementById('wishlist-empty');

    if (items.length === 0) {
      container.innerHTML = '';
      emptyEl.classList.remove('hidden');
      return;
    }

    emptyEl.classList.add('hidden');
    container.innerHTML = items.map(renderWishlistItem).join('');
  } catch (err) {
    if (err.message !== 'Unauthorized') {
      showToast(t('failed_load_wishlist'), 'error');
    }
  }
}

function renderWishlistItem(item) {
  const typeColors = { ebook: 'bg-indigo-500/20 text-indigo-400', audiobook: 'bg-purple-500/20 text-purple-400', manga: 'bg-pink-500/20 text-pink-400' };
  const tc = typeColors[item.media_type] || typeColors.ebook;
  const date = item.created_at ? new Date(item.created_at).toLocaleDateString() : '';

  return `
    <div class="bg-slate-900 border border-slate-800 rounded-xl px-4 py-3 flex items-center gap-4">
      <div class="flex-1 min-w-0">
        <div class="flex items-center gap-2 mb-0.5">
          <span class="px-2 py-0.5 rounded text-xs font-medium ${tc}">${escapeHtml(item.media_type || 'ebook')}</span>
          ${date ? `<span class="text-xs text-slate-600">${date}</span>` : ''}
        </div>
        <h4 class="text-sm font-medium text-white truncate">${escapeHtml(item.title || '')}</h4>
        ${item.author ? `<p class="text-xs text-slate-400">${escapeHtml(item.author)}</p>` : ''}
      </div>
      <div class="flex items-center gap-2 flex-shrink-0">
        <button data-action="searchWishlistItem" data-title="${escapeHtml(item.title)}" data-media-type="${escapeHtml(item.media_type || 'ebook')}" class="px-2.5 py-1 text-xs bg-indigo-600 hover:bg-indigo-500 text-white rounded transition-colors" title="${t('wishlist_search')}">${t('wishlist_search')}</button>
        <button data-action="deleteWishlistItem" data-id="${item.id}" class="px-2.5 py-1 text-xs bg-slate-700 hover:bg-red-600 text-slate-300 hover:text-white rounded transition-colors" title="Remove">
          <svg class="w-3.5 h-3.5" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M19 7l-.867 12.142A2 2 0 0116.138 21H7.862a2 2 0 01-1.995-1.858L5 7m5 4v6m4-6v6m1-10V4a1 1 0 00-1-1h-4a1 1 0 00-1 1v3M4 7h16"/></svg>
        </button>
      </div>
    </div>
  `;
}

function showWishlistForm() {
  document.getElementById('wishlist-form').classList.remove('hidden');
  document.getElementById('wl-title').focus();
}

function hideWishlistForm() {
  document.getElementById('wishlist-form').classList.add('hidden');
  document.getElementById('wl-title').value = '';
  document.getElementById('wl-author').value = '';
}

async function addWishlistItem() {
  const title = document.getElementById('wl-title').value.trim();
  const author = document.getElementById('wl-author').value.trim();
  const mediaType = document.getElementById('wl-type').value;

  if (!title) {
    showToast(t('err_title_required'), 'warning');
    return;
  }

  try {
    await apiJson('/api/wishlist', {
      method: 'POST',
      body: JSON.stringify({ title, author, media_type: mediaType }),
    });
    showToast(t('added_to_wishlist'), 'success');
    hideWishlistForm();
    loadWishlist();
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('failed_add_wishlist'), 'error');
  }
}

async function deleteWishlistItem(id) {
  try {
    await api(`/api/wishlist/${id}`, { method: 'DELETE' });
    showToast(t('removed_from_wishlist'), 'success');
    loadWishlist();
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('failed_delete'), 'error');
  }
}

function searchWishlistItem(title, mediaType) {
  const tabMap = { ebook: 'ebooks', audiobook: 'audiobooks', manga: 'manga' };
  switchTab('search');
  switchSearchTab(tabMap[mediaType] || 'ebooks');
  document.getElementById('search-input').value = title;
  doSearch(title);
}

// ============================================================
// CALENDAR — tracked authors, their release timeline, series gaps
// ============================================================
// A zero Go time.Time serializes as "0001-01-01T00:00:00Z" rather than
// being omitted (MonitoredAuthor.LastChecked has no omitzero/omitempty
// tag) - treat that as "never", same idea used for NextCheck being
// entirely absent (it does have omitzero) when never checked.
function isZeroDate(iso) {
  return !iso || iso.startsWith('0001-01-01');
}

async function loadCalendar() {
  loadTrackedAuthors();
  loadAuthorReleases();
  loadSeriesGaps();
}

async function loadTrackedAuthors() {
  document.getElementById('author-add-form').classList.toggle('hidden', state.currentRole !== 'admin');
  try {
    const data = await apiJson('/api/authors');
    const list = Array.isArray(data) ? data : (data.authors || []);
    const container = document.getElementById('tracked-authors-list');
    const emptyEl = document.getElementById('authors-empty');
    if (list.length === 0) {
      container.innerHTML = '';
      emptyEl.classList.remove('hidden');
      return;
    }
    emptyEl.classList.add('hidden');
    container.innerHTML = list.map(renderTrackedAuthor).join('');
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('cal_authors_load_failed'), 'error');
  }
}

function renderTrackedAuthor(a) {
  const lastChecked = isZeroDate(a.last_checked) ? t('cal_never_checked') : new Date(a.last_checked).toLocaleString();
  const nextCheck = a.next_check && !isZeroDate(a.next_check) ? new Date(a.next_check).toLocaleString() : t('cal_checking_soon');
  const lastFound = a.last_book_found
    ? `<p class="text-xs text-slate-400 truncate">${escapeHtml(t('cal_last_found', { title: a.last_book_found }))}</p>`
    : '';
  // Add/remove/check-now are admin-gated on the backend (mirrors the
  // existing admin-gated POST /api/authors/monitor from the Discover tab's
  // "Watch author" button) - hide the controls to match, not just rely on
  // the API call failing.
  const adminBtns = state.currentRole === 'admin' ? `
    <button data-action="checkAuthorNow" data-id="${a.id}" class="px-2.5 py-1 text-xs bg-slate-700 hover:bg-indigo-600 text-slate-300 hover:text-white rounded transition-colors whitespace-nowrap">${t('cal_check_now')}</button>
    <button data-action="deleteTrackedAuthor" data-id="${a.id}" data-name="${escapeHtml(a.name)}" class="px-2.5 py-1 text-xs bg-slate-700 hover:bg-red-600 text-slate-300 hover:text-white rounded transition-colors" title="${t('remove')}">
      <svg class="w-3.5 h-3.5" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M19 7l-.867 12.142A2 2 0 0116.138 21H7.862a2 2 0 01-1.995-1.858L5 7m5 4v6m4-6v6m1-10V4a1 1 0 00-1-1h-4a1 1 0 00-1 1v3M4 7h16"/></svg>
    </button>` : '';

  return `
    <div class="bg-slate-950/40 border border-slate-800 rounded-lg px-4 py-3 flex items-center gap-4">
      <div class="flex-1 min-w-0">
        <h4 class="text-sm font-medium text-white truncate">${escapeHtml(a.name)}</h4>
        ${lastFound}
        <p class="text-xs text-slate-600">${escapeHtml(t('cal_next_check', { date: nextCheck }))} · ${escapeHtml(t('cal_last_checked', { date: lastChecked }))}</p>
      </div>
      <div class="flex items-center gap-2 flex-shrink-0">${adminBtns}</div>
    </div>
  `;
}

async function addTrackedAuthor() {
  const nameInput = document.getElementById('new-author-name');
  const name = nameInput.value.trim();
  if (!name) {
    showToast(t('err_title_required'), 'warning');
    return;
  }
  try {
    await apiJson('/api/authors/monitor', {
      method: 'POST',
      body: JSON.stringify({ name }),
    });
    showToast(t('author_tracked', { author: name }), 'success');
    nameInput.value = '';
    loadTrackedAuthors();
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('author_track_failed'), 'error');
  }
}

async function deleteTrackedAuthor(id, name) {
  try {
    await apiJson(`/api/authors/${id}`, { method: 'DELETE' });
    showToast(t('author_removed', { author: name || '' }), 'success');
    loadTrackedAuthors();
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('author_remove_failed'), 'error');
  }
}

async function checkAuthorNow(id) {
  try {
    await apiJson(`/api/authors/${id}/check`, { method: 'POST' });
    showToast(t('author_check_started'), 'success');
    loadTrackedAuthors();
    loadAuthorReleases();
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('author_check_failed'), 'error');
  }
}

async function loadAuthorReleases() {
  try {
    const data = await apiJson('/api/authors/releases?limit=50');
    const list = data.releases || [];
    const container = document.getElementById('author-releases-list');
    const emptyEl = document.getElementById('releases-empty');
    if (list.length === 0) {
      container.innerHTML = '';
      emptyEl.classList.remove('hidden');
      return;
    }
    emptyEl.classList.add('hidden');
    container.innerHTML = list.map(renderAuthorRelease).join('');
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('cal_releases_load_failed'), 'error');
  }
}

function renderAuthorRelease(r) {
  const date = r.found_at && !isZeroDate(r.found_at) ? new Date(r.found_at).toLocaleDateString() : '';
  return `
    <div class="bg-slate-950/40 border border-slate-800 rounded-lg px-4 py-3 flex items-center gap-4">
      <div class="flex-1 min-w-0">
        <h4 class="text-sm font-medium text-white truncate">${escapeHtml(r.title || '')}</h4>
        <p class="text-xs text-slate-400 truncate">${escapeHtml(r.author_name || '')}${r.year ? ` (${r.year})` : ''}</p>
      </div>
      <span class="text-xs text-slate-600 flex-shrink-0">${date}</span>
    </div>
  `;
}

async function loadSeriesGaps() {
  try {
    const data = await apiJson('/api/series');
    const all = data.series || [];
    const gaps = all.filter(s => (s.missing_books || []).length > 0);
    const container = document.getElementById('series-gaps-list');
    const emptyEl = document.getElementById('series-gaps-empty');
    if (gaps.length === 0) {
      container.innerHTML = '';
      emptyEl.classList.remove('hidden');
      return;
    }
    emptyEl.classList.add('hidden');
    container.innerHTML = gaps.map(renderSeriesGap).join('');
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('cal_series_load_failed'), 'error');
  }
}

function renderSeriesGap(s) {
  const missing = s.missing_books || [];
  return `
    <div class="bg-slate-950/40 border border-slate-800 rounded-lg px-4 py-3 flex items-center gap-4">
      <div class="flex-1 min-w-0">
        <h4 class="text-sm font-medium text-white truncate">${escapeHtml(s.series_name || '')}</h4>
        <p class="text-xs text-slate-400">${escapeHtml(t('cal_series_progress', { owned: s.owned_count, total: s.known_total }))} · ${escapeHtml(t('cal_series_missing', { n: missing.length }))}</p>
      </div>
      <button data-action="searchSeriesGap" data-name="${escapeHtml(s.series_name || '')}" class="px-2.5 py-1 text-xs bg-indigo-600 hover:bg-indigo-500 text-white rounded transition-colors flex-shrink-0 whitespace-nowrap">${t('cal_search_missing')}</button>
    </div>
  `;
}

async function searchSeriesGap(name) {
  try {
    await apiJson(`/api/series/${encodeURIComponent(name)}/search-missing`, { method: 'POST' });
    showToast(t('series_search_started', { series: name }), 'success');
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('series_search_failed'), 'error');
  }
}

// ============================================================
// REQUESTS — approval queue for the Discover "Request" workflow. The
// backend (approve/cancel/retry/select/delete + the search+download
// pipeline in internal/api/requests.go) already existed; this is its
// first UI.
// ============================================================
async function switchRequestsFilter(filter) {
  state.requestsFilter = filter;
  document.querySelectorAll('.req-filter').forEach(el => {
    const active = el.dataset.filter === filter;
    el.classList.toggle('active', active);
    el.classList.toggle('bg-indigo-600', active);
    el.classList.toggle('text-white', active);
    el.classList.toggle('bg-slate-800', !active);
    el.classList.toggle('text-slate-400', !active);
  });
  await loadRequests(filter);
}

async function loadRequests(filter) {
  try {
    const qs = filter ? `?status=${encodeURIComponent(filter)}` : '';
    const data = await apiJson(`/api/requests${qs}`);
    const requests = data.requests || [];
    const container = document.getElementById('requests-list');
    const emptyEl = document.getElementById('requests-empty');

    if (requests.length === 0) {
      container.innerHTML = '';
      emptyEl.classList.remove('hidden');
    } else {
      emptyEl.classList.add('hidden');
      container.innerHTML = requests.map(renderRequestItem).join('');
    }
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('req_load_failed'), 'error');
  }
}

// Keeps the nav badge showing the pending count even when the Requests tab
// isn't open - admin-only signal that something needs approval (mirrors
// the Downloads tab's dl-badge). Regular users don't get a useful count
// here (they'd only ever see their own pending requests, which they
// already know about), so skip the fetch for them.
async function refreshRequestsBadge() {
  const badge = document.getElementById('requests-badge');
  if (state.currentRole !== 'admin') {
    badge.classList.add('hidden');
    return;
  }
  try {
    const data = await apiJson('/api/requests?status=pending&limit=1');
    const count = data.total || 0;
    if (count > 0) {
      badge.textContent = count > 99 ? '99+' : String(count);
      badge.classList.remove('hidden');
    } else {
      badge.classList.add('hidden');
    }
  } catch (err) {
    // Silent - this is a background nav badge, not worth a toast.
  }
}

function renderRequestItem(req) {
  const style = STATUS_STYLES[req.status] || STATUS_STYLES.pending;
  const coverHtml = req.cover_url
    ? `<img src="${escapeHtml(req.cover_url)}" alt="" class="w-12 h-[4.5rem] object-cover rounded shrink-0" data-ph-title="${escapeHtml(req.title || '')}" data-ph-idx="0" data-ph-size="modal">`
    : `<div class="w-12 h-[4.5rem] rounded shrink-0 bg-gradient-to-br from-indigo-600 to-purple-700 flex items-center justify-center text-sm font-bold text-white">${escapeHtml((req.title || '?').charAt(0).toUpperCase())}</div>`;
  const date = req.created_at ? new Date(req.created_at).toLocaleDateString() : '';
  const requester = (state.currentRole === 'admin' && req.username) ? `<span class="text-xs text-slate-600">· ${escapeHtml(req.username)}</span>` : '';

  const btns = [];
  if (state.currentRole === 'admin' && (req.status === 'pending' || req.status === 'failed')) {
    btns.push(`<button data-action="approveRequest" data-id="${req.id}" class="px-2.5 py-1 text-xs bg-emerald-600 hover:bg-emerald-500 text-white rounded transition-colors whitespace-nowrap">${t('req_approve')}</button>`);
  }
  if (state.currentRole === 'admin' && req.status === 'failed') {
    btns.push(`<button data-action="retryRequest" data-id="${req.id}" class="px-2.5 py-1 text-xs bg-indigo-600 hover:bg-indigo-500 text-white rounded transition-colors whitespace-nowrap">${t('req_retry')}</button>`);
  }
  if (req.status !== 'completed' && req.status !== 'cancelled') {
    btns.push(`<button data-action="cancelRequestItem" data-id="${req.id}" class="px-2.5 py-1 text-xs bg-slate-700 hover:bg-red-600 text-slate-300 hover:text-white rounded transition-colors whitespace-nowrap">${t('req_cancel')}</button>`);
  }
  if (state.currentRole === 'admin') {
    btns.push(`<button data-action="deleteRequestItem" data-id="${req.id}" title="${t('remove')}" class="px-2 py-1 text-xs bg-slate-700 hover:bg-red-600 text-slate-300 hover:text-white rounded transition-colors">
      <svg class="w-3.5 h-3.5" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M19 7l-.867 12.142A2 2 0 0116.138 21H7.862a2 2 0 01-1.995-1.858L5 7m5 4v6m4-6v6m1-10V4a1 1 0 00-1-1h-4a1 1 0 00-1 1v3M4 7h16"/></svg>
    </button>`);
  }

  // Row can carry up to 4 buttons (Approve/Retry/Cancel/Delete) - too many
  // to hold a fixed horizontal row at phone widths without overlapping the
  // title/author text next to them, so this stacks to a column below
  // sm rather than force everything onto one cramped line.
  return `
    <div class="bg-slate-900 border border-slate-800 rounded-xl px-4 py-3 flex flex-col sm:flex-row sm:items-center gap-3 sm:gap-4">
      <div class="flex items-center gap-4 min-w-0">
        ${coverHtml}
        <div class="flex-1 min-w-0">
          <div class="flex items-center gap-2 mb-0.5 flex-wrap">
            <span class="px-2 py-0.5 rounded text-xs font-medium ${style.bg} ${style.text}">${escapeHtml(t('reqstatus_' + req.status))}</span>
            ${date ? `<span class="text-xs text-slate-600">${date}</span>` : ''}
            ${requester}
          </div>
          <h4 class="text-sm font-medium text-white truncate">${escapeHtml(req.title || '')}</h4>
          ${req.author ? `<p class="text-xs text-slate-400 truncate">${escapeHtml(req.author)}</p>` : ''}
          ${req.attention_note ? `<p class="text-xs text-red-400 mt-0.5 truncate" title="${escapeHtml(req.attention_note)}">${escapeHtml(req.attention_note)}</p>` : ''}
        </div>
      </div>
      <div class="flex items-center gap-2 flex-shrink-0 flex-wrap sm:justify-end">${btns.join('')}</div>
    </div>`;
}

async function approveRequest(id) {
  try {
    await apiJson(`/api/requests/${id}/approve`, { method: 'PUT' });
    showToast(t('req_approved_toast'), 'success');
    loadRequests(state.requestsFilter);
    refreshRequestsBadge();
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('req_approve_failed'), 'error');
  }
}

async function retryRequest(id) {
  try {
    await apiJson(`/api/requests/${id}/retry`, { method: 'PUT' });
    showToast(t('req_retried_toast'), 'success');
    loadRequests(state.requestsFilter);
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('req_retry_failed'), 'error');
  }
}

async function cancelRequestItem(id) {
  try {
    await apiJson(`/api/requests/${id}/cancel`, { method: 'PUT' });
    showToast(t('req_cancelled_toast'), 'success');
    loadRequests(state.requestsFilter);
    refreshRequestsBadge();
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('req_cancel_failed'), 'error');
  }
}

async function deleteRequestItem(id) {
  try {
    await apiJson(`/api/requests/${id}`, { method: 'DELETE' });
    showToast(t('req_deleted_toast'), 'success');
    loadRequests(state.requestsFilter);
    refreshRequestsBadge();
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('req_delete_failed'), 'error');
  }
}

// ============================================================
// SETTINGS
// ============================================================
async function loadSettings() {
  loadConfig();
  loadSources();
  // With single sign-on the identity provider owns accounts and second factors, so Librarr's own
  // user management, invites and authenticator-app setup have nothing to do: leave them out.
  const sso = !!(state.config && state.config.oidc_enabled);
  document.getElementById('user-mgmt-card')?.classList.toggle('hidden', sso);
  if (!sso) loadTOTPStatus();
  loadSettingToggles();
  showChangePasswordIfMultiUser();
  if (state.currentRole === 'admin') {
    if (!sso) {
      loadUsers();
      loadInviteCodes();
    }
    loadWebhooks();
    loadDuplicates();
  }
}

// ------------------------------------------------------------
// Notifications / Webhooks — Discord, ntfy, Pushover, or a generic
// JSON receiver. The CRUD API and DB layer already supported any number
// of named channels; this is its first UI (see internal/api/webhooks.go).
// ------------------------------------------------------------
async function loadWebhooks() {
  try {
    const data = await apiJson('/api/webhooks');
    state.webhooks = data.webhooks || [];
    document.getElementById('webhooks-section').classList.remove('hidden');
    onWebhookTypeChange();
    const container = document.getElementById('webhooks-list');
    const emptyEl = document.getElementById('webhooks-empty');
    if (state.webhooks.length === 0) {
      container.innerHTML = '';
      emptyEl.classList.remove('hidden');
    } else {
      emptyEl.classList.add('hidden');
      container.innerHTML = state.webhooks.map(renderWebhookRow).join('');
    }
  } catch (err) {
    // Non-admin gets a 403 - section stays hidden, same as User Management.
  }
}

const WEBHOOK_TYPE_LABELS = { discord: 'Discord', ntfy: 'ntfy', pushover: 'Pushover', generic: 'Generic' };

function renderWebhookRow(cfg) {
  const target = cfg.type === 'pushover' ? t('s_wh_pushover_target') : (cfg.url || '');
  return `
    <div class="bg-slate-800/40 rounded-lg px-4 py-3 flex flex-col sm:flex-row sm:items-center gap-3">
      <div class="flex-1 min-w-0">
        <div class="flex items-center gap-2 mb-0.5">
          <span class="px-2 py-0.5 rounded text-xs font-medium bg-slate-700 text-slate-200">${escapeHtml(WEBHOOK_TYPE_LABELS[cfg.type] || cfg.type)}</span>
          <h4 class="text-sm font-medium text-white truncate">${escapeHtml(cfg.name || '')}</h4>
        </div>
        <p class="text-xs text-slate-500 truncate">${escapeHtml(target)}</p>
      </div>
      <div class="flex items-center gap-3 flex-shrink-0">
        <label class="relative inline-flex items-center cursor-pointer shrink-0" title="${t('s_wh_enabled')}">
          <input type="checkbox" class="sr-only peer" ${cfg.enabled ? 'checked' : ''} data-action-change="toggleWebhookEnabled" data-id="${cfg.id}">
          <div class="w-9 h-5 bg-slate-700 peer-focus:outline-none rounded-full peer peer-checked:after:translate-x-full peer-checked:after:border-white after:content-[''] after:absolute after:top-[2px] after:left-[2px] after:bg-white after:rounded-full after:h-4 after:w-4 after:transition-all peer-checked:bg-indigo-600"></div>
        </label>
        <button data-action="testWebhookRow" data-id="${cfg.id}" class="px-2.5 py-1 text-xs bg-slate-700 hover:bg-indigo-600 text-slate-300 hover:text-white rounded transition-colors whitespace-nowrap">${t('s_send_test')}</button>
        <button data-action="deleteWebhookItem" data-id="${cfg.id}" title="${t('remove')}" class="px-2 py-1 text-xs bg-slate-700 hover:bg-red-600 text-slate-300 hover:text-white rounded transition-colors">
          <svg class="w-3.5 h-3.5" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M19 7l-.867 12.142A2 2 0 0116.138 21H7.862a2 2 0 01-1.995-1.858L5 7m5 4v6m4-6v6m1-10V4a1 1 0 00-1-1h-4a1 1 0 00-1 1v3M4 7h16"/></svg>
        </button>
      </div>
    </div>`;
}

// Toggles which fields the add-webhook form shows: Pushover has no URL (a
// fixed API endpoint) but needs a token + user key; ntfy has a URL (its
// topic) plus an optional auth token; Discord/generic are URL-only.
function onWebhookTypeChange() {
  const type = document.getElementById('wh-type').value;
  const urlField = document.getElementById('wh-url-field');
  const urlLabel = document.getElementById('wh-url-label');
  const urlInput = document.getElementById('wh-url');
  const tokenField = document.getElementById('wh-token-field');
  const tokenLabel = document.getElementById('wh-token-label');
  const userkeyField = document.getElementById('wh-userkey-field');

  if (type === 'pushover') {
    urlField.classList.add('hidden');
    tokenField.classList.remove('hidden');
    tokenLabel.textContent = t('s_wh_token_pushover');
    userkeyField.classList.remove('hidden');
  } else if (type === 'ntfy') {
    urlField.classList.remove('hidden');
    urlLabel.textContent = t('s_wh_url_ntfy');
    urlInput.placeholder = 'https://ntfy.sh/my-topic';
    tokenField.classList.remove('hidden');
    tokenLabel.textContent = t('s_wh_token_ntfy');
    userkeyField.classList.add('hidden');
  } else {
    urlField.classList.remove('hidden');
    urlLabel.textContent = t('s_wh_url');
    urlInput.placeholder = type === 'discord' ? 'https://discord.com/api/webhooks/...' : 'https://example.com/webhook';
    tokenField.classList.add('hidden');
    userkeyField.classList.add('hidden');
  }
}

function readWebhookForm() {
  return {
    name: document.getElementById('wh-name').value.trim(),
    type: document.getElementById('wh-type').value,
    url: document.getElementById('wh-url').value.trim(),
    token: document.getElementById('wh-token').value.trim(),
    user_key: document.getElementById('wh-userkey').value.trim(),
    enabled: true,
    events: '*',
  };
}

async function addWebhook() {
  const cfg = readWebhookForm();
  try {
    await apiJson('/api/webhooks', { method: 'POST', body: JSON.stringify(cfg) });
    showToast(t('s_wh_added'), 'success');
    document.getElementById('wh-name').value = '';
    document.getElementById('wh-url').value = '';
    document.getElementById('wh-token').value = '';
    document.getElementById('wh-userkey').value = '';
    loadWebhooks();
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(err.message || t('s_wh_add_failed'), 'error');
  }
}

async function testWebhookForm() {
  const cfg = readWebhookForm();
  try {
    await apiJson('/api/webhooks/test', { method: 'POST', body: JSON.stringify(cfg) });
    showToast(t('s_wh_test_sent'), 'success');
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(err.message || t('s_wh_test_failed'), 'error');
  }
}

async function testWebhookRow(id) {
  const cfg = (state.webhooks || []).find(w => w.id === id);
  if (!cfg) return;
  try {
    await apiJson('/api/webhooks/test', { method: 'POST', body: JSON.stringify(cfg) });
    showToast(t('s_wh_test_sent'), 'success');
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('s_wh_test_failed'), 'error');
  }
}

async function toggleWebhookEnabled(id, enabled) {
  const cfg = (state.webhooks || []).find(w => w.id === id);
  if (!cfg) return;
  try {
    await apiJson(`/api/webhooks/${id}`, { method: 'PUT', body: JSON.stringify({ ...cfg, enabled }) });
    cfg.enabled = enabled;
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('s_wh_update_failed'), 'error');
    loadWebhooks(); // resync the toggle's visual state after a failed save
  }
}

async function deleteWebhookItem(id) {
  try {
    await apiJson(`/api/webhooks/${id}`, { method: 'DELETE' });
    showToast(t('s_wh_deleted'), 'success');
    loadWebhooks();
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('s_wh_delete_failed'), 'error');
  }
}

// ------------------------------------------------------------
// Duplicate Finder — the same signals documented (as manual sqlite3
// queries) in docs/library-duplicate-report.md, exposed as a real
// endpoint + UI instead of something only reachable with the raw DB file.
// ------------------------------------------------------------
async function loadDuplicates() {
  try {
    const data = await apiJson('/api/library/duplicates');
    const groups = data.groups || [];
    document.getElementById('duplicates-section').classList.remove('hidden');
    const container = document.getElementById('duplicates-list');
    const emptyEl = document.getElementById('duplicates-empty');
    if (groups.length === 0) {
      container.innerHTML = '';
      emptyEl.classList.remove('hidden');
    } else {
      emptyEl.classList.add('hidden');
      container.innerHTML = groups.map(renderDuplicateGroup).join('');
    }
  } catch (err) {
    // Non-admin gets a 403 - section stays hidden.
  }
}

const DUPLICATE_REASON_KEYS = {
  same_path: 's_dupes_reason_path',
  same_content: 's_dupes_reason_content',
  same_title_author: 's_dupes_reason_title',
};

function renderDuplicateGroup(group) {
  const reasonLabel = t(DUPLICATE_REASON_KEYS[group.reason] || group.reason);
  return `
    <div class="border border-slate-800 rounded-lg overflow-hidden">
      <div class="px-3 py-2 bg-slate-800/60 text-xs font-medium text-slate-300 uppercase tracking-wide">${escapeHtml(reasonLabel)}</div>
      <div class="divide-y divide-slate-800">${(group.items || []).map(renderDuplicateItem).join('')}</div>
    </div>`;
}

function renderDuplicateItem(item) {
  const size = item.file_size ? formatSize(item.file_size) : '';
  const subtitle = [item.author, item.file_format, size].filter(Boolean).map(escapeHtml).join(' · ');
  return `
    <div class="px-3 py-2 flex items-center gap-3">
      <div class="flex-1 min-w-0">
        <h4 class="text-sm text-white truncate">${escapeHtml(item.title || '(untitled)')}</h4>
        ${subtitle ? `<p class="text-xs text-slate-500 truncate">${subtitle}</p>` : ''}
        <p class="text-xs text-slate-600 truncate" title="${escapeHtml(item.file_path || '')}">${escapeHtml(item.file_path || '')}</p>
      </div>
      <button data-action="deleteDuplicateItem" data-id="${item.id}" class="px-2.5 py-1 text-xs bg-slate-700 hover:bg-red-600 text-slate-300 hover:text-white rounded transition-colors whitespace-nowrap">${t('s_dupes_delete_item')}</button>
    </div>`;
}

async function deleteDuplicateItem(id) {
  try {
    await apiJson(`/api/library/book/${id}`, { method: 'DELETE' });
    showToast(t('s_dupes_item_deleted'), 'success');
    loadDuplicates();
  } catch (err) {
    if (err.message !== 'Unauthorized') showToast(t('s_dupes_delete_failed'), 'error');
  }
}

// Show the self-service change-password card only when the user is logged in
// against a DB account. Env-credential single-user installs can't change pw
// here — those creds are sourced from AUTH_USERNAME / AUTH_PASSWORD.
async function showChangePasswordIfMultiUser() {
  try {
    const data = await apiJson('/api/auth/status');
    if (data.authenticated && data.user_id) {
      document.getElementById('change-password-section').classList.remove('hidden');
    }
  } catch (err) {}
}

// Guard with optional chaining: the change-password card is only present for
// DB-backed accounts, so this element is absent on env-credential / no-auth
// installs. Without the guard, the null deref threw at the top level and
// aborted the rest of this script — leaving later `const` declarations (e.g.
// INTEGRATION_FIELDS) uninitialized and breaking the integration Save button.
document.getElementById('change-password-form')?.addEventListener('submit', async (e) => {
  e.preventDefault();
  const errEl = document.getElementById('cp-error');
  errEl.classList.add('hidden');

  const current = document.getElementById('cp-current').value;
  const next = document.getElementById('cp-new').value;
  const confirm = document.getElementById('cp-confirm').value;

  if (!current || !next || !confirm) {
    errEl.textContent = 'All three fields are required';
    errEl.classList.remove('hidden');
    return;
  }
  if (next.length < 6) {
    errEl.textContent = 'New password must be at least 6 characters';
    errEl.classList.remove('hidden');
    return;
  }
  if (next !== confirm) {
    errEl.textContent = 'New password and confirmation do not match';
    errEl.classList.remove('hidden');
    return;
  }

  try {
    const res = await apiJson('/api/me/password', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ current_password: current, new_password: next }),
    });
    if (res.success) {
      document.getElementById('cp-current').value = '';
      document.getElementById('cp-new').value = '';
      document.getElementById('cp-confirm').value = '';
      showToast('Password updated', 'success');
    } else {
      errEl.textContent = res.error || 'Failed to update password';
      errEl.classList.remove('hidden');
    }
  } catch (err) {
    if (err.message !== 'Unauthorized') {
      errEl.textContent = 'Failed to update password';
      errEl.classList.remove('hidden');
    }
  }
});

// Settings keys backed by an input in the Integrations section, grouped by the
// integration name passed to saveIntegration().
const INTEGRATION_FIELDS = {
  annas:          ['annas_archive_domain', 'annas_archive_secret_key'],
  prowlarr:       ['prowlarr_url', 'prowlarr_api_key'],
  qbittorrent:    ['qb_url', 'qb_user', 'qb_pass'],
  transmission:   ['transmission_url', 'transmission_user', 'transmission_pass', 'torrent_client'],
  sabnzbd:        ['sabnzbd_url', 'sabnzbd_api_key', 'sabnzbd_category'],
  audiobookshelf: ['abs_url', 'abs_token'],
  kavita:         ['kavita_url', 'kavita_user', 'kavita_pass', 'kavita_ebook_library_id', 'kavita_manga_library_id'],
  komga:          ['komga_url', 'komga_user', 'komga_pass'],
  calibre:        ['calibre_url', 'calibre_library_path'],
};

async function loadSettingToggles() {
  try {
    const data = await apiJson('/api/settings');
    const removeTorrent = document.getElementById('remove-torrent-toggle');
    if (removeTorrent && data.remove_torrent_after_import !== undefined) {
      removeTorrent.checked = data.remove_torrent_after_import;
    }
    const importMode = document.getElementById('setting-import_mode');
    if (importMode && data.import_mode !== undefined) {
      importMode.value = data.import_mode;
      // Remembered so a failed save can put the select back where it was.
      importMode.dataset.current = data.import_mode;
    }
    renderEffectiveImportMode(data.effective_import_mode, data.remove_torrent_after_import);
    const langFilter = document.getElementById('foreign-lang-filter-toggle');
    if (langFilter && data.foreign_lang_filter !== undefined) {
      langFilter.checked = data.foreign_lang_filter;
    }
    // Populate integration inputs. Sensitive values come back as "--------"
    // from the server; the save handler drops that sentinel before writing.
    for (const fields of Object.values(INTEGRATION_FIELDS)) {
      for (const key of fields) {
        const el = document.getElementById(`setting-${key}`);
        if (el && data[key] !== undefined && data[key] !== null) {
          el.value = data[key];
        }
      }
    }
  } catch (err) {}
}

async function saveIntegration(name) {
  const fields = INTEGRATION_FIELDS[name];
  if (!fields) return;
  const payload = {};
  for (const key of fields) {
    const el = document.getElementById(`setting-${key}`);
    if (!el) continue;
    payload[key] = el.value;
  }
  try {
    const res = await apiJson('/api/settings', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    if (res.success) {
      showToast('Saved. Restart the container for new URLs/credentials to take effect.', 'success');
    } else {
      showToast(res.error || 'Failed to save', 'error');
    }
  } catch (err) {
    if (err.message !== 'Unauthorized') {
      showToast('Failed to save', 'error');
    }
  }
}

async function loadConfig() {
  try {
    const data = await apiJson('/api/config');
    state.config = data;

    const configEl = document.getElementById('config-info');
    const items = [];

    if (data.prowlarr) items.push(configItem('Prowlarr', data.prowlarr.url || t('not_configured')));
    if (data.qbittorrent) items.push(configItem('qBittorrent', data.qbittorrent.url || t('not_configured')));
    if (data.transmission) items.push(configItem('Transmission', data.transmission.url || t('not_configured')));
    if (data.sabnzbd) items.push(configItem('SABnzbd', data.sabnzbd.url || t('not_configured')));
    if (data.kavita_url) items.push(configItem('Kavita', data.kavita_url));
    if (data.audiobookshelf_url) items.push(configItem('Audiobookshelf', data.audiobookshelf_url));

    configEl.innerHTML = items.length > 0 ? items.join('') : `<p class="text-slate-500">${t('no_config_data')}</p>`;
  } catch (err) {
    if (err.message !== 'Unauthorized') {
      document.getElementById('config-info').innerHTML = `<p class="text-red-400">${t('failed_load_config')}</p>`;
    }
  }
}

function configItem(label, value) {
  return `
    <div class="flex items-center justify-between py-2 border-b border-slate-800 last:border-0">
      <span class="text-slate-300">${escapeHtml(label)}</span>
      <span class="text-slate-500 text-xs truncate max-w-[60%] text-right">${escapeHtml(value)}</span>
    </div>
  `;
}

async function loadSources() {
  const container = document.getElementById('sources-list');
  const loadingEl = document.getElementById('sources-loading');

  try {
    const data = await apiJson('/api/sources');
    const sources = Array.isArray(data) ? data : (data.sources || []);
    loadingEl.classList.add('hidden');

    if (sources.length === 0) {
      container.innerHTML = `<p class="text-slate-500 text-sm">${t('no_sources')}</p>`;
      return;
    }

    container.innerHTML = sources.map(s => {
      const enabled = s.enabled !== false;
      const tabLabel = s.search_tab || s.download_type || '';
      return `
        <div class="flex items-center justify-between bg-slate-800/50 rounded-lg px-4 py-2.5">
          <div class="flex items-center gap-3">
            <div class="w-2 h-2 rounded-full ${enabled ? 'bg-emerald-400' : 'bg-slate-600'}"></div>
            <span class="text-sm text-slate-300">${escapeHtml(s.label || s.name || 'Unknown')}</span>
            ${tabLabel ? `<span class="text-xs text-slate-600">${escapeHtml(tabLabel)}</span>` : ''}
          </div>
          <span class="text-xs ${enabled ? 'text-emerald-400' : 'text-slate-500'}">${enabled ? t('enabled') : t('disabled')}</span>
        </div>
      `;
    }).join('');
  } catch (err) {
    loadingEl.classList.add('hidden');
    if (err.message !== 'Unauthorized') {
      container.innerHTML = `<p class="text-red-400 text-sm">${t('failed_load_sources')}</p>`;
    }
  }
}

async function toggleForeignLangFilter() {
  const toggle = document.getElementById('foreign-lang-filter-toggle');
  if (!toggle) return;
  const enabled = toggle.checked;
  try {
    const res = await apiJson('/api/settings', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ foreign_lang_filter: enabled })
    });
    if (res.success) {
      showToast(enabled ? t('filter_enabled_toast') : t('filter_disabled_toast'), 'success');
    } else {
      toggle.checked = !enabled;
      showToast(t('filter_update_failed'), 'error');
    }
  } catch (err) {
    toggle.checked = !enabled;
    if (err.message !== 'Unauthorized') {
      showToast(t('filter_save_failed'), 'error');
    }
  }
}

async function toggleRemoveTorrent() {
  const toggle = document.getElementById('remove-torrent-toggle');
  if (!toggle) return;
  const enabled = toggle.checked;
  try {
    const res = await apiJson('/api/settings', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ remove_torrent_after_import: enabled })
    });
    if (res.success) {
      showToast(enabled ? 'Torrents will be removed after import' : 'Torrents will keep seeding after import', 'success');
      refreshImportModeHint();
    } else {
      toggle.checked = !enabled;
      showToast('Failed to update setting', 'error');
    }
  } catch (err) {
    toggle.checked = !enabled;
    if (err.message !== 'Unauthorized') {
      showToast('Failed to save setting', 'error');
    }
  }
}

// The mode imports actually run in. On Automatic it is decided by the
// remove-torrents setting, so spell out the result rather than leaving the
// user to work out which of the two settings won.
const EFFECTIVE_IMPORT_MODE_TEXT = {
  move: 'Imports move files into the library — a kept torrent could not seed.',
  hardlink: 'Imports hardlink into the library — kept torrents keep seeding, at no extra disk.',
  copy: 'Imports copy into the library — kept torrents keep seeding, using twice the disk.',
};

function renderEffectiveImportMode(mode, removeAfterImport) {
  const el = document.getElementById('import-mode-effective');
  if (!el || !mode) return;
  const select = document.getElementById('setting-import_mode');
  const automatic = select && select.value === '';
  const prefix = automatic ? `Automatic → ${mode}. ` : '';
  const suffix = mode === 'move' && removeAfterImport === false
    ? ' Pick Hardlink above, or turn the setting below back on.'
    : '';
  el.textContent = prefix + (EFFECTIVE_IMPORT_MODE_TEXT[mode] || '') + suffix;
  el.className = mode === 'move' && removeAfterImport === false
    ? 'text-xs text-amber-400 mt-1'
    : 'text-xs text-indigo-300 mt-1';
}

// Re-reads what the server decided after either setting changes.
async function refreshImportModeHint() {
  try {
    const data = await apiJson('/api/settings');
    renderEffectiveImportMode(data.effective_import_mode, data.remove_torrent_after_import);
  } catch (err) {
    // A stale hint is not worth a toast; the next settings load fixes it.
  }
}

const IMPORT_MODE_TOASTS = {
  '': 'Import mode follows the remove-torrents setting',
  move: 'Imports will move files into the library (torrents cannot keep seeding)',
  hardlink: 'Imports will hardlink into the library, so torrents keep seeding',
  copy: 'Imports will copy into the library, so torrents keep seeding',
};

async function saveImportMode() {
  const select = document.getElementById('setting-import_mode');
  if (!select) return;
  const mode = select.value;
  const previous = select.dataset.current || '';
  try {
    const res = await apiJson('/api/settings', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ import_mode: mode })
    });
    if (res.success) {
      select.dataset.current = mode;
      showToast(IMPORT_MODE_TOASTS[mode] || 'Import mode updated', 'success');
      refreshImportModeHint();
    } else {
      select.value = previous;
      showToast('Failed to update setting', 'error');
    }
  } catch (err) {
    select.value = previous;
    if (err.message !== 'Unauthorized') {
      showToast('Failed to save setting', 'error');
    }
  }
}

async function testConnection(service) {
  const statusEl = document.getElementById(`test-${service}-status`);
  statusEl.textContent = t('testing');
  statusEl.className = 'text-xs text-yellow-400';

  try {
    const data = await apiJson(`/api/test/${service}`, { method: 'POST' });
    if (data.success) {
      statusEl.textContent = t('connected');
      statusEl.className = 'text-xs text-emerald-400';
    } else {
      statusEl.textContent = data.error || t('conn_error');
      statusEl.className = 'text-xs text-red-400';
    }
  } catch (err) {
    // apiJson throws the backend's specific reason when it has one - show
    // it instead of a generic message, same as the success-with-error-body
    // branch above already does via data.error.
    statusEl.textContent = err.message !== 'Unauthorized' ? (err.message || t('conn_error')) : t('conn_error');
    statusEl.className = 'text-xs text-red-400';
  }
}

// ============================================================
// TOTP SETTINGS
// ============================================================
async function loadTOTPStatus() {
  const section = document.getElementById('totp-settings');
  // The TOTP settings markup is not rendered in every build/mode — without
  // this guard the Settings tab throws an uncaught TypeError on null.
  if (!section) return;
  try {
    const data = await apiJson('/api/totp/status');
    section.classList.remove('hidden');
    if (data.enabled) {
      document.getElementById('totp-disabled-section').classList.add('hidden');
      document.getElementById('totp-enabled-section').classList.remove('hidden');
    } else {
      document.getElementById('totp-disabled-section').classList.remove('hidden');
      document.getElementById('totp-enabled-section').classList.add('hidden');
    }
    document.getElementById('totp-setup-section').classList.add('hidden');
    document.getElementById('totp-disable-section').classList.add('hidden');
  } catch (err) {
    // Not in multi-user mode — hide TOTP settings.
    section.classList.add('hidden');
  }
}

async function setupTOTP() {
  try {
    const data = await apiJson('/api/totp/setup', { method: 'POST' });
    if (!data.success) {
      showToast(data.error || t('failed_setup_totp'), 'error');
      return;
    }
    document.getElementById('totp-disabled-section').classList.add('hidden');
    document.getElementById('totp-setup-section').classList.remove('hidden');
    document.getElementById('totp-secret-display').textContent = data.secret;
    document.getElementById('totp-otpauth-uri').textContent = data.qr_url || '';
    // The QR is rendered server-side and arrives as a data: URI — the otpauth
    // URL carries the TOTP secret, so it must never be handed to a third-party
    // QR service. If the server could not render one, the secret and otpauth
    // URI above are enough for manual entry.
    const qrWrap = document.getElementById('totp-qr-wrap');
    const qrImg = document.getElementById('totp-qr-img');
    if (data.qr_png) {
      qrImg.src = data.qr_png;
      qrWrap.classList.remove('hidden');
    } else {
      qrImg.removeAttribute('src');
      qrWrap.classList.add('hidden');
    }

    // Display backup codes.
    const codesEl = document.getElementById('totp-backup-codes');
    codesEl.innerHTML = data.backup_codes.map(c => `<span class="bg-slate-700 px-2 py-1 rounded text-center">${escapeHtml(c)}</span>`).join('');
  } catch (err) {
    showToast(t('failed_setup_totp'), 'error');
  }
}

async function verifyTOTP() {
  const code = document.getElementById('totp-verify-code').value.trim();
  if (!code) {
    showToast(t('enter_6digit_code'), 'warning');
    return;
  }
  try {
    const data = await apiJson('/api/totp/verify', {
      method: 'POST',
      body: JSON.stringify({ code }),
    });
    if (data.success) {
      showToast(t('totp_enabled_success'), 'success');
      loadTOTPStatus();
    } else {
      showToast(data.error || t('err_invalid_code'), 'error');
    }
  } catch (err) {
    showToast(t('verification_failed'), 'error');
  }
}

function cancelTOTPSetup() {
  document.getElementById('totp-setup-section').classList.add('hidden');
  document.getElementById('totp-disabled-section').classList.remove('hidden');
}

function showDisableTOTP() {
  document.getElementById('totp-enabled-section').classList.add('hidden');
  document.getElementById('totp-disable-section').classList.remove('hidden');
  document.getElementById('totp-disable-code').focus();
}

function cancelDisableTOTP() {
  document.getElementById('totp-disable-section').classList.add('hidden');
  document.getElementById('totp-enabled-section').classList.remove('hidden');
}

async function disableTOTP() {
  const code = document.getElementById('totp-disable-code').value.trim();
  if (!code) {
    showToast(t('enter_totp_code'), 'warning');
    return;
  }
  try {
    const data = await apiJson('/api/totp/disable', {
      method: 'POST',
      body: JSON.stringify({ code }),
    });
    if (data.success) {
      showToast(t('totp_disabled_success'), 'success');
      loadTOTPStatus();
    } else {
      showToast(data.error || t('err_invalid_code'), 'error');
    }
  } catch (err) {
    showToast(t('failed_disable_totp'), 'error');
  }
}

// ============================================================
// USER MANAGEMENT (ADMIN)
// ============================================================
async function loadUsers() {
  const section = document.getElementById('user-management');
  try {
    const data = await apiJson('/api/users');
    if (!data.success) return;
    section.classList.remove('hidden');

    const container = document.getElementById('users-list');
    const users = data.users || [];
    container.innerHTML = users.map(u => {
      const roleOptions = `<select data-action-change="changeUserRole" data-id="${u.id}" class="bg-slate-700 text-sm text-slate-300 rounded px-2 py-1 border-0">
        <option value="user" ${u.role === 'user' ? 'selected' : ''}>${t('role_user')}</option>
        <option value="admin" ${u.role === 'admin' ? 'selected' : ''}>${t('role_admin')}</option>
      </select>`;
      const totpBadge = u.totp_enabled ? '<span class="text-xs text-emerald-400 bg-emerald-400/10 px-1.5 py-0.5 rounded">2FA</span>' : '';
      const lastLogin = u.last_login ? new Date(u.last_login).toLocaleDateString() : t('never');
      return `
        <div class="flex flex-wrap items-center justify-between gap-2 bg-slate-800/50 rounded-lg px-4 py-3">
          <div class="flex items-center gap-3 min-w-0">
            <span class="text-sm font-medium text-white truncate">${escapeHtml(u.username)}</span>
            ${totpBadge}
            <span class="text-xs text-slate-600 whitespace-nowrap">${t('last_login', {date: lastLogin})}</span>
          </div>
          <div class="flex items-center gap-2 shrink-0">
            ${roleOptions}
            <button data-action="deleteUser" data-id="${u.id}" data-username="${escapeHtml(u.username)}" class="px-2 py-1 text-xs bg-slate-700 hover:bg-red-600 text-slate-400 hover:text-white rounded transition-colors" title="${t('failed_delete_user')}">
              <svg class="w-3.5 h-3.5" fill="none" stroke="currentColor" viewBox="0 0 24 24"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M19 7l-.867 12.142A2 2 0 0116.138 21H7.862a2 2 0 01-1.995-1.858L5 7m5 4v6m4-6v6m1-10V4a1 1 0 00-1-1h-4a1 1 0 00-1 1v3M4 7h16"/></svg>
            </button>
          </div>
        </div>
      `;
    }).join('');
  } catch (err) {
    // Not admin or multi-user not active — hide.
    section.classList.add('hidden');
  }
}

async function changeUserRole(id, role) {
  try {
    const data = await apiJson(`/api/users/${id}`, {
      method: 'PATCH',
      body: JSON.stringify({ role }),
    });
    if (data.success) {
      showToast(t('user_role_updated'), 'success');
    } else {
      showToast(data.error || t('failed_update_role'), 'error');
      loadUsers();
    }
  } catch (err) {
    showToast(t('failed_update_role'), 'error');
    loadUsers();
  }
}

async function deleteUser(id, username) {
  if (!confirm(t('confirm_delete_user', {username: username}))) return;
  try {
    const data = await apiJson(`/api/users/${id}`, { method: 'DELETE' });
    if (data.success) {
      showToast(t('user_deleted'), 'success');
      loadUsers();
    } else {
      showToast(data.error || t('failed_delete_user'), 'error');
    }
  } catch (err) {
    showToast(t('failed_delete_user'), 'error');
  }
}

async function addUser() {
  const username = document.getElementById('new-user-name').value.trim();
  const password = document.getElementById('new-user-pass').value;
  if (!username || !password) {
    showToast(t('err_credentials_required'), 'warning');
    return;
  }
  try {
    const data = await apiJson('/api/register', {
      method: 'POST',
      body: JSON.stringify({ username, password }),
    });
    if (data.success) {
      showToast(t('user_created'), 'success');
      document.getElementById('new-user-name').value = '';
      document.getElementById('new-user-pass').value = '';
      loadUsers();
    } else {
      showToast(data.error || t('failed_create_user'), 'error');
    }
  } catch (err) {
    showToast(t('failed_create_user'), 'error');
  }
}

// ============================================================
// INVITE CODES (admin)
// ============================================================
async function loadInviteCodes() {
  try {
    const data = await apiJson('/api/invites');
    const list = data.invites || [];
    const el = document.getElementById('invite-codes-list');
    if (list.length === 0) {
      el.innerHTML = `<p class="text-xs text-slate-500">No invite codes yet.</p>`;
      return;
    }
    el.innerHTML = list.map(inv => {
      const expires = inv.expires_at
        ? new Date(inv.expires_at * 1000).toLocaleDateString()
        : 'Never';
      const usesLabel = `${inv.uses} / ${inv.max_uses}`;
      const exhausted = inv.uses >= inv.max_uses;
      return `
        <div class="flex items-center justify-between bg-slate-800/50 rounded-lg px-3 py-2 text-sm">
          <div class="flex items-center gap-3 flex-1 min-w-0">
            <code class="text-indigo-400 font-mono text-xs truncate">${escapeHtml(inv.code)}</code>
            <span class="text-xs text-slate-500">role: ${escapeHtml(inv.role)}</span>
            <span class="text-xs ${exhausted ? 'text-amber-400' : 'text-slate-500'}">uses: ${usesLabel}</span>
            <span class="text-xs text-slate-500">expires: ${escapeHtml(expires)}</span>
          </div>
          <div class="flex items-center gap-1 flex-shrink-0">
            <button data-action="copyInviteCode" data-code="${escapeHtml(inv.code)}" class="px-2 py-1 text-xs bg-slate-700 hover:bg-slate-600 text-slate-300 rounded transition-colors" title="Copy">Copy</button>
            <button data-action="revokeInviteCode" data-id="${inv.id}" class="px-2 py-1 text-xs bg-red-700 hover:bg-red-600 text-white rounded transition-colors" title="Revoke">Revoke</button>
          </div>
        </div>`;
    }).join('');
  } catch (err) {
    if (err.message !== 'Unauthorized') {
      document.getElementById('invite-codes-list').innerHTML = `<p class="text-xs text-red-400">Failed to load invite codes</p>`;
    }
  }
}

async function generateInviteCode() {
  const role = document.getElementById('invite-role').value;
  const maxUses = parseInt(document.getElementById('invite-max-uses').value, 10) || 1;
  const expiresDays = parseInt(document.getElementById('invite-expires-days').value, 10) || 0;
  const expiresIn = expiresDays > 0 ? expiresDays * 86400 : 0;
  try {
    const res = await apiJson('/api/invites', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ role, max_uses: maxUses, expires_in: expiresIn }),
    });
    if (res.success) {
      showToast('Invite code generated', 'success');
      loadInviteCodes();
    } else {
      showToast(res.error || 'Failed to generate', 'error');
    }
  } catch (err) {
    if (err.message !== 'Unauthorized') {
      showToast('Failed to generate invite', 'error');
    }
  }
}

async function copyInviteCode(code) {
  try {
    await navigator.clipboard.writeText(code);
    showToast('Copied', 'success');
  } catch (err) {
    showToast('Copy failed — select the code manually', 'warning');
  }
}

async function revokeInviteCode(id) {
  if (!confirm('Revoke this invite code? Anyone with it will no longer be able to register.')) return;
  try {
    const res = await apiJson(`/api/invites/${id}`, { method: 'DELETE' });
    if (res.success) {
      showToast('Invite revoked', 'success');
      loadInviteCodes();
    } else {
      showToast(res.error || 'Failed to revoke', 'error');
    }
  } catch (err) {
    if (err.message !== 'Unauthorized') {
      showToast('Failed to revoke', 'error');
    }
  }
}

// ============================================================
// STATS
// ============================================================
async function loadStats() {
  try {
    const data = await apiJson('/api/stats');
    const statsEl = document.getElementById('header-stats');
    if (data.total_items !== undefined) {
      statsEl.textContent = t('n_items_in_library', {n: data.total_items});
      statsEl.classList.remove('hidden');
    }
  } catch (err) {
    // Silently ignore
  }
}

// ============================================================
// UTILITIES
// ============================================================
function escapeHtml(str) {
  if (!str) return '';
  const div = document.createElement('div');
  div.textContent = str;
  // textContent -> innerHTML escapes & < >, but not quotes, and most callers
  // interpolate into a quoted attribute (title=, alt=). A value containing a
  // quote would close the attribute early and drop the rest of the text.
  return div.innerHTML.replaceAll('"', '&quot;').replaceAll("'", '&#39;');
}

function escapeJs(str) {
  if (!str) return '';
  return str.replace(/\\/g, '\\\\').replace(/'/g, "\\'").replace(/"/g, '\\"').replace(/\n/g, '\\n');
}

// ============================================================
// KEYBOARD SHORTCUTS
// ============================================================
document.addEventListener('keydown', (e) => {
  // Ctrl/Cmd + K → focus search
  if ((e.ctrlKey || e.metaKey) && e.key === 'k') {
    e.preventDefault();
    switchTab('search');
    document.getElementById('search-input').focus();
  }

  // Escape → close modals, clear search
  if (e.key === 'Escape') {
    hideWishlistForm();
  }
});

// ============================================================
// INIT
// ============================================================
async function init() {
  try {
    // Test auth by hitting config
    const cfg = await apiJson('/api/config');
    state.config = cfg;

    // Update user header.
    if (cfg.current_user) {
      updateUserHeader(cfg.current_user, cfg.current_role);
    } else {
      applyRoleVisibility();   // no accounts: nothing to restrict, so show the admin-only parts
    }

    // Auth OK
    loadStats();
    refreshRequestsBadge();
    // Show default tab
    document.getElementById('search-empty').classList.remove('hidden');
    // Apply language on load
    applyLanguage();
  } catch (err) {
    if (err.message === 'Unauthorized') {
      // Login modal already shown by api()
    }
  }
}

// Start
init();

// ============================================================
// EVENT DELEGATION
// ============================================================
// ============================================================
// UPLOADS: drop books anywhere on the page, or use "Add books"
// ============================================================
// Files are sent one at a time to POST /api/upload, which checks them, stores
// them in the library on the server and records a library item, so they show
// up in the library, the OPDS feed and the download button on any device.
const UPLOAD_EXTS = ['.epub', '.pdf', '.mobi', '.azw3', '.m4b', '.mp3', '.zip', '.rar'];
const UPLOAD_MAX_BYTES = 500 * 1024 * 1024;   // keep in step with maxUploadSize on the server
const uploadState = { queue: [], running: false, added: 0, lastType: '' };

function uploadExtOf(name) {
  const i = name.lastIndexOf('.');
  return i < 0 ? '' : name.slice(i).toLowerCase();
}

// One row per file. Built with textContent: a file name is untrusted text.
function uploadRow(entry) {
  const li = document.createElement('li');
  li.className = 'text-sm';
  const top = document.createElement('div');
  top.className = 'flex items-center justify-between gap-3';
  const name = document.createElement('span');
  name.className = 'truncate text-slate-200';
  name.textContent = entry.file.name;
  const status = document.createElement('span');
  status.className = 'shrink-0 text-xs text-slate-400';
  top.append(name, status);
  const bar = document.createElement('div');
  bar.className = 'h-1 mt-1 rounded bg-slate-800 overflow-hidden';
  const fill = document.createElement('div');
  fill.className = 'h-full bg-indigo-500 transition-all';
  fill.style.width = '0%';
  bar.append(fill);
  li.append(top, bar);
  entry.ui = { li, status, fill, bar };
  return li;
}

function setUploadStatus(entry, text, kind, pct) {
  const ui = entry.ui;
  ui.status.textContent = text;
  ui.status.className = 'shrink-0 text-xs ' + (kind === 'ok' ? 'text-emerald-400' : kind === 'warn' ? 'text-amber-400' : kind === 'error' ? 'text-red-400' : 'text-slate-400');
  if (pct !== undefined) ui.fill.style.width = pct + '%';
  if (kind === 'error') ui.fill.className = 'h-full bg-red-500';
  if (kind === 'ok' || kind === 'warn') ui.fill.style.width = '100%';
}

function enqueueUploads(fileList) {
  const files = Array.from(fileList || []);
  if (!files.length) return;
  const panel = document.getElementById('upload-panel');
  const list = document.getElementById('upload-list');
  panel.classList.remove('hidden');
  if (state.currentTab !== 'library' && typeof switchTab === 'function') switchTab('library');
  for (const file of files) {
    const entry = { file };
    list.append(uploadRow(entry));
    if (!UPLOAD_EXTS.includes(uploadExtOf(file.name))) {
      setUploadStatus(entry, t('upload_unsupported'), 'error', 100);
    } else if (file.size > UPLOAD_MAX_BYTES) {
      setUploadStatus(entry, t('upload_too_large'), 'error', 100);
    } else {
      setUploadStatus(entry, t('upload_waiting'), 'info', 0);
      uploadState.queue.push(entry);
    }
  }
  runUploads();
}

function sendUpload(entry) {
  return new Promise(resolve => {
    const url = new URL('/api/upload', window.location.origin);
    const key = getApiKey();
    if (key) url.searchParams.set('apikey', key);
    const body = new FormData();
    body.append('file', entry.file, entry.file.name);
    const xhr = new XMLHttpRequest();
    xhr.open('POST', url.toString());
    xhr.withCredentials = true;
    xhr.upload.onprogress = e => {
      if (!e.lengthComputable) return;
      const pct = Math.min(99, Math.round((e.loaded / e.total) * 100));
      setUploadStatus(entry, t('upload_sending', { pct }), 'info', pct);
      if (e.loaded >= e.total) setUploadStatus(entry, t('upload_processing'), 'info', 99);
    };
    xhr.onerror = () => { setUploadStatus(entry, t('upload_failed'), 'error', 100); resolve(); };
    xhr.onload = () => {
      let data = {};
      try { data = JSON.parse(xhr.responseText); } catch { /* not JSON: fall through to the status */ }
      if (xhr.status === 401) {
        showLoginModal();
        setUploadStatus(entry, t('upload_failed'), 'error', 100);
      } else if (xhr.status === 200 && data.success) {
        uploadState.lastType = data.type || uploadState.lastType;
        if (data.duplicate) {
          setUploadStatus(entry, t('upload_duplicate'), 'warn');
        } else {
          uploadState.added += 1;
          setUploadStatus(entry, t('upload_done'), 'ok');
        }
      } else {
        setUploadStatus(entry, data.error || `${t('upload_failed')} (${xhr.status})`, 'error', 100);
      }
      resolve();
    };
    xhr.send(body);
  });
}

async function runUploads() {
  if (uploadState.running) return;
  uploadState.running = true;
  try {
    while (uploadState.queue.length) await sendUpload(uploadState.queue.shift());
  } finally {
    uploadState.running = false;
  }
  if (uploadState.added > 0) {
    showToast(t('upload_summary', { n: uploadState.added }), 'success');
    // show the shelf the book landed on, newest first
    const tab = uploadState.lastType === 'audiobook' ? 'audiobooks' : 'ebooks';
    if (typeof switchLibraryTab === 'function') switchLibraryTab(tab);
    loadStats();
  }
  uploadState.added = 0;
}

function clearUploads() {
  if (uploadState.running) return;
  document.getElementById('upload-list').replaceChildren();
  document.getElementById('upload-panel').classList.add('hidden');
}

// Dragging files over the page shows the drop target; dropping anywhere adds them.
(function initUploadDrop() {
  const overlay = document.getElementById('upload-overlay');
  if (!overlay) return;
  let depth = 0;
  const hasFiles = e => e.dataTransfer && Array.from(e.dataTransfer.types || []).includes('Files');
  document.addEventListener('dragenter', e => {
    if (!hasFiles(e)) return;
    e.preventDefault();
    depth += 1;
    overlay.classList.remove('hidden');
  });
  document.addEventListener('dragover', e => {
    if (!hasFiles(e)) return;
    e.preventDefault();                 // without this the browser refuses the drop
    e.dataTransfer.dropEffect = 'copy';
  });
  document.addEventListener('dragleave', e => {
    if (!hasFiles(e)) return;
    depth = Math.max(0, depth - 1);
    if (depth === 0) overlay.classList.add('hidden');
  });
  document.addEventListener('drop', e => {
    if (!hasFiles(e)) return;
    e.preventDefault();                 // otherwise the browser would open the file instead
    depth = 0;
    overlay.classList.add('hidden');
    enqueueUploads(e.dataTransfer.files);
  });
})();

// A book that lives on the server can be saved to the device you are using.
function libraryFileUrl(id) {
  const u = new URL(`/api/library/${encodeURIComponent(id)}/file`, window.location.origin);
  const key = getApiKey();
  if (key) u.searchParams.set('apikey', key);
  return u.pathname + u.search;
}

function downloadButtonHtml(item) {
  // only books stored by this server (numeric id, a file on disk); items listed from
  // an external library such as Audiobookshelf have neither
  if (!item.file_path || !/^\d+$/.test(String(item.id))) return '';
  return `<a href="${escapeHtml(libraryFileUrl(item.id))}" download
      class="absolute top-2 left-2 w-7 h-7 bg-indigo-600/80 hover:bg-indigo-500 text-white rounded-full opacity-0 group-hover:opacity-100 focus:opacity-100 transition-opacity flex items-center justify-center"
      title="${escapeHtml(t('download_book'))}" aria-label="${escapeHtml(t('download_book'))}">
      <svg class="w-3.5 h-3.5" fill="none" stroke="currentColor" viewBox="0 0 24 24" aria-hidden="true"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2.2" d="M12 4v11m0 0l-4-4m4 4l4-4M5 20h14"/></svg>
    </a>`;
}

// Replaces all inline on*= attributes so the UI runs under a strict
// Content-Security-Policy (script-src 'self'). Markup declares intent via
// data-action="..."; this explicit whitelist maps it to code — markup can
// never invoke anything that isn't registered here.
const CLICK_ACTIONS = {
  switchTab: el => switchTab(el.dataset.arg),
  switchSearchTab: el => switchSearchTab(el.dataset.arg),
  switchLibraryTab: el => switchLibraryTab(el.dataset.arg),
  setSortMode: el => setSortMode(el.dataset.arg),
  testConnection: el => testConnection(el.dataset.arg),
  saveIntegration: el => saveIntegration(el.dataset.arg),
  toggleMobileNav: () => toggleMobileNav(),
  closeMobileNav: () => closeMobileNav(),
  showLoginForm: () => showLoginForm(),
  showRegisterForm: () => showRegisterForm(),
  showWishlistForm: () => showWishlistForm(),
  hideWishlistForm: () => hideWishlistForm(),
  addWishlistItem: () => addWishlistItem(),
  generateInviteCode: () => generateInviteCode(),
  doLogout: () => doLogout(),
  clearCompleted: () => clearCompleted(),
  addUser: () => addUser(),
  setupTOTP: () => setupTOTP(),
  verifyTOTP: () => verifyTOTP(),
  cancelTOTPSetup: () => cancelTOTPSetup(),
  showDisableTOTP: () => showDisableTOTP(),
  cancelDisableTOTP: () => cancelDisableTOTP(),
  disableTOTP: () => disableTOTP(),
  refreshDownloads: () => refreshDownloads(true), // toolbar button forces a refresh
  // Dynamically rendered rows/cards:
  startDownload: el => {
    // data-idx indexes the *rendered* (sorted) list, not state.searchResults.
    const r = (state.renderedResults || [])[+el.dataset.idx];
    if (r) startDownload(r);
  },
  retryDownload: el => retryDownload(el.dataset.jobId),
  openDiscoverDetail: el => openDiscoverDetail(+el.dataset.idx),
  openRecommendedBook: el => openRecommendedBook(+el.dataset.idx),
  hideDiscoverModal: () => hideDiscoverModal(),
  requestDiscoverBook: () => requestDiscoverBook(),
  watchDiscoverBook: () => watchDiscoverBook(),
  watchDiscoverAuthor: () => watchDiscoverAuthor(),
  browseDiscoverGenre: el => browseDiscoverGenre(el.dataset.genre),
  deleteLibraryItem: el => deleteLibraryItem(el.dataset.id, el.dataset.type, el.dataset.title),
  pickUploadFiles: () => document.getElementById('upload-input').click(),
  clearUploads: () => clearUploads(),
  goLibraryPage: el => goLibraryPage(+el.dataset.page),
  searchWishlistItem: el => searchWishlistItem(el.dataset.title, el.dataset.mediaType),
  deleteWishlistItem: el => deleteWishlistItem(+el.dataset.id),
  deleteUser: el => deleteUser(+el.dataset.id, el.dataset.username),
  copyInviteCode: el => copyInviteCode(el.dataset.code),
  revokeInviteCode: el => revokeInviteCode(+el.dataset.id),
  addTrackedAuthor: () => addTrackedAuthor(),
  deleteTrackedAuthor: el => deleteTrackedAuthor(+el.dataset.id, el.dataset.name),
  checkAuthorNow: el => checkAuthorNow(+el.dataset.id),
  searchSeriesGap: el => searchSeriesGap(el.dataset.name),
  switchRequestsFilter: el => switchRequestsFilter(el.dataset.arg),
  approveRequest: el => approveRequest(el.dataset.id),
  retryRequest: el => retryRequest(el.dataset.id),
  cancelRequestItem: el => cancelRequestItem(el.dataset.id),
  deleteRequestItem: el => deleteRequestItem(el.dataset.id),
  addWebhook: () => addWebhook(),
  testWebhookForm: () => testWebhookForm(),
  testWebhookRow: el => testWebhookRow(+el.dataset.id),
  deleteWebhookItem: el => deleteWebhookItem(+el.dataset.id),
  loadDuplicates: () => loadDuplicates(),
  deleteDuplicateItem: el => deleteDuplicateItem(+el.dataset.id),
};

document.addEventListener('click', e => {
  const el = e.target.closest('[data-action]');
  if (!el) return;
  const fn = CLICK_ACTIONS[el.dataset.action];
  if (!fn) return;
  // Anchors previously used inline `return false` — keep them from navigating.
  if (el.tagName === 'A') e.preventDefault();
  fn(el, e);
});

const CHANGE_ACTIONS = {
  uploadFilesChosen: el => { enqueueUploads(el.files); el.value = ''; },
  changeUserRole: el => changeUserRole(+el.dataset.id, el.value),
  toggleForeignLangFilter: () => toggleForeignLangFilter(),
  toggleRemoveTorrent: () => toggleRemoveTorrent(),
  saveImportMode: () => saveImportMode(),
  onWebhookTypeChange: () => onWebhookTypeChange(),
  toggleWebhookEnabled: el => toggleWebhookEnabled(+el.dataset.id, el.checked),
};

document.addEventListener('change', e => {
  const el = e.target.closest('[data-action-change]');
  if (!el) return;
  const fn = CHANGE_ACTIONS[el.dataset.actionChange];
  if (fn) fn(el, e);
});

// Cover-image fallback (replaces inline onerror=). 'error' events don't
// bubble, so listen in the capture phase.
document.addEventListener('error', e => {
  const img = e.target;
  if (img instanceof HTMLImageElement && img.dataset.phTitle !== undefined) {
    img.outerHTML = window.makePlaceholder(img.dataset.phTitle, +(img.dataset.phIdx || 0), img.dataset.phSize || 'card');
  }
}, true);

// Open Library's cover API doesn't 404 for a work with no cover art - it
// serves a real 1x1 pixel image with a 200 status (most often hit via the
// OLID-derived URL the Discover detail modal uses, which is a worse guess
// than the numeric cover_i URL a search result may already have had). That
// never fires 'error', so the fallback above never ran for it and the
// cover just silently went blank the moment you opened a book's
// description. 'load' doesn't bubble either, hence the same capture-phase
// delegation, gated to naturally-tiny images so a real (if small) cover
// isn't mistaken for a missing one.
document.addEventListener('load', e => {
  const img = e.target;
  if (img instanceof HTMLImageElement && img.dataset.phTitle !== undefined
      && img.naturalWidth <= 1 && img.naturalHeight <= 1) {
    img.outerHTML = window.makePlaceholder(img.dataset.phTitle, +(img.dataset.phIdx || 0), img.dataset.phSize || 'card');
  }
}, true);
