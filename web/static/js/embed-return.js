// Runs inside the sign-in iframe once the identity provider has sent the
// browser back to /auth/oidc/callback. Moves the whole window on to the app
// (or back to /login with an error) instead of rendering the app in the frame.
(function () {
  'use strict';
  var next = document.body.dataset.next;
  if (['/', '/login?sso_error=1', '/login?sso_error=unverified'].indexOf(next) < 0) next = '/';
  (window.top || window).location.replace(next);
})();
