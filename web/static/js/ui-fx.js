// UI polish layer: purely presentational behaviours that sit on top of app.js.
// Nothing here is required for the app to work; if this file fails to load the
// UI is fully functional, just without the extras. CSP-safe (external script,
// no eval, no inline handlers).
(function () {
  'use strict';

  // ---- Password show/hide toggles -----------------------------------------
  document.addEventListener('click', function (e) {
    var btn = e.target.closest('[data-toggle-password]');
    if (!btn) return;
    var input = document.getElementById(btn.getAttribute('data-toggle-password'));
    if (!input) return;
    var show = input.type === 'password';
    input.type = show ? 'text' : 'password';
    btn.setAttribute('aria-pressed', show ? 'true' : 'false');
    btn.setAttribute('aria-label', show ? 'Hide password' : 'Show password');
    input.focus();
  });

  // ---- Busy state on auth submit buttons ----------------------------------
  // app.js disables nothing itself, so mirror the in-flight request: mark the
  // button busy on submit and clear it when the error/hidden state changes or
  // after a safety timeout. Purely visual; double-submits are ignored.
  ['login-form', 'totp-form', 'register-form'].forEach(function (id) {
    var form = document.getElementById(id);
    if (!form) return;
    var btn = form.querySelector('.auth-submit');
    form.addEventListener('submit', function () {
      if (!btn) return;
      btn.classList.add('is-busy');
      btn.setAttribute('aria-busy', 'true');
      setTimeout(clear, 8000);
    }, true);
    function clear() {
      if (!btn) return;
      btn.classList.remove('is-busy');
      btn.removeAttribute('aria-busy');
    }
    var err = form.querySelector('.auth-error');
    if (err && 'MutationObserver' in window) {
      new MutationObserver(function () {
        if (!err.classList.contains('hidden')) clear();
      }).observe(err, { attributes: true, attributeFilter: ['class'] });
    }
    // Any other outcome (success hides the whole modal).
    var modal = document.getElementById('login-modal');
    if (modal && 'MutationObserver' in window) {
      new MutationObserver(function () {
        if (modal.classList.contains('hidden')) clear();
      }).observe(modal, { attributes: true, attributeFilter: ['class'] });
    }
  });

  // ---- Header elevation on scroll ------------------------------------------
  var header = document.querySelector('header.sticky');
  if (header) {
    var ticking = false;
    window.addEventListener('scroll', function () {
      if (ticking) return;
      ticking = true;
      requestAnimationFrame(function () {
        header.classList.toggle('scrolled', window.scrollY > 8);
        ticking = false;
      });
    }, { passive: true });
  }

  // ---- Sliding nav indicator ------------------------------------------------
  var nav = document.getElementById('main-nav');
  if (nav) {
    var bar = document.createElement('span');
    bar.className = 'nav-indicator';
    bar.setAttribute('aria-hidden', 'true');
    nav.appendChild(bar);

    var lastX = -1, lastW = -1;
    var place = function () {
      var active = nav.querySelector('.nav-tab.active');
      // On the mobile drawer the indicator is hidden by CSS; skip the work.
      if (!active || nav.offsetParent === null) return;
      var x = active.offsetLeft, w = active.offsetWidth;
      if (x === lastX && w === lastW) return;   // no-op: never feed our own observers
      lastX = x; lastW = w;
      bar.style.setProperty('--x', x + 'px');
      bar.style.setProperty('--w', w + 'px');
      if (!nav.classList.contains('has-indicator')) nav.classList.add('has-indicator');
    };
    place();
    // Only react to the active tab changing (switchTab toggles .active on the buttons).
    var obs = new MutationObserver(place);
    nav.querySelectorAll('.nav-tab').forEach(function (b) { obs.observe(b, { attributes: true, attributeFilter: ['class'] }); });
    if ('ResizeObserver' in window) new ResizeObserver(place).observe(nav); // badges/fonts change tab widths
    window.addEventListener('resize', place);
    if (document.fonts && document.fonts.ready) document.fonts.ready.then(place);
  }

  // ---- Cursor-following spotlight on cards ------------------------------------
  // One delegated listener (cards are re-rendered constantly); writes two CSS
  // variables the ::before gradient reads. Skipped for touch / reduced motion.
  var canHover = window.matchMedia && window.matchMedia('(hover: hover)').matches;
  var reduce = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  if (canHover && !reduce) {
    var raf = 0, lastEvt = null;
    document.addEventListener('pointermove', function (e) {
      lastEvt = e;
      if (raf) return;
      raf = requestAnimationFrame(function () {
        raf = 0;
        var card = lastEvt.target.closest && lastEvt.target.closest('.book-card');
        if (!card) return;
        var r = card.getBoundingClientRect();
        card.style.setProperty('--mx', (lastEvt.clientX - r.left) + 'px');
        card.style.setProperty('--my', (lastEvt.clientY - r.top) + 'px');
      });
    }, { passive: true });
  }

  // ---- Keep password-toggle labels in step with the language -------------------
  // (the buttons are static markup, so give them the translated label on load)
  if (typeof t === 'function') {
    document.querySelectorAll('[data-toggle-password]').forEach(function (b) {
      b.setAttribute('aria-label', t('auth_show_password'));
    });
  }
})();
