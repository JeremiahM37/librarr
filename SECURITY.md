# Security Policy

## Supported versions

Security fixes land on `main` and ship in the next release. Only the latest
release is supported — please upgrade before reporting an issue against an
older tag.

## Reporting a vulnerability

Please report privately, not in a public issue:

- **Preferred:** [Report a vulnerability](https://github.com/jcraney143/librarr/security/advisories/new)
  via GitHub's private vulnerability reporting.
- Alternatively, open a GitHub issue titled "Security contact request" with no
  technical detail and we'll arrange a private channel.

A useful report includes the affected version or commit, the affected code
path, reproduction steps or a PoC, and the impact you believe it has.

### What to expect

- **Acknowledgement** within a few days.
- **Assessment** and a fix plan once the report is confirmed.
- **Disclosure** through a GitHub Security Advisory once a fix is released,
  coordinated with you on timing.

Librarr is a self-hosted, volunteer-maintained project — there is no bug
bounty, but valid reports are credited.

## Credit

Reporters are credited in the published GitHub Security Advisory, in the
release notes, and with a `Reported-by:` trailer on the fixing commit — unless
you'd rather stay anonymous. Tell us how you'd like to be named (real name,
handle, affiliation) when you report.

## Threat model

Librarr is designed to run on a private network or behind a reverse proxy with
authentication. Note in particular:

- **Do not expose an unauthenticated instance to the internet.** With no users
  in the database, no `AUTH_USERNAME`/`AUTH_PASSWORD`, and no `API_KEY`, callers on
  loopback or a private network are treated as administrators so first-run setup works
  (`LIBRARR_OPEN_ACCESS=lan`, the default). Everyone else, including requests relayed by a
  reverse proxy not listed in `LIBRARR_TRUSTED_PROXIES`, is refused until an account exists.
  `LIBRARR_OPEN_ACCESS=always` restores the old "everyone is admin" behaviour and is unsafe on
  anything reachable from the internet.
- The first account created via `/api/register` becomes the administrator, and can only be
  created from the local network (or with the API key / legacy login when one is configured).
  Create it immediately after deployment.
- Behind a reverse proxy, set `LIBRARR_TRUSTED_PROXIES`; otherwise rate limits cannot tell
  clients apart and `Secure`/HSTS are not applied.
- `/metrics` requires authentication whenever authentication is configured.
- `LIBRARR_INSECURE_ALLOW_PRIVATE_URLS=1` disables the SSRF guard on outbound
  download URLs. Only set it when you intentionally download from a LAN mirror.

Issues that require an already-privileged position (for example a
misconfiguration that grants an attacker admin credentials) are still worth
reporting — we just weigh them against this model.
