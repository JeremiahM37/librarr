"""Neighbouring labels and buttons must not run together ("Completedtorrent")."""
import pytest
from playwright.sync_api import expect
from test_react_library_downloads import _sign_in

# Texts and form fields less than 3px apart on the same line.
TOUCHING = """root => {
  const found = [], items = [];
  const walk = node => {
    if (node.nodeType === Node.TEXT_NODE) {
      const start = node.data.search(/\\S/);
      if (start < 0) return;
      const range = document.createRange();
      range.setStart(node, start);
      range.setEnd(node, node.data.trimEnd().length);
      items.push([node.data.trim(), node.parentElement, [...range.getClientRects()]]);
    } else if (['INPUT', 'SELECT'].includes(node.tagName)) {
      items.push([node.id || node.type, node, [node.getBoundingClientRect()]]);
    } else node.childNodes.forEach(walk);
  };
  walk(root);
  for (const [a, from, lefts] of items) for (const [b, to, rights] of items) {
    if (from === to) continue;
    for (const l of lefts) for (const r of rights) {
      const overlap = Math.min(l.bottom, r.bottom) - Math.max(l.top, r.top);
      if (overlap < Math.min(l.height, r.height) / 2 || r.left < l.left) continue;
      if (Math.abs(r.left - l.right) < 3) found.push(`${a}|${b}`);
    }
  }
  return found;
}"""


def _open(page, tab, width):
    if width < 640:
        page.locator('[data-action="toggleMobileNav"]').click()
    page.locator(f'[data-action="switchTab"][data-arg="{tab}"]').click()


@pytest.mark.parametrize("width", [375, 1280])
def test_labels_and_buttons_do_not_run_together(app, page, width):
    page.set_viewport_size({"width": width, "height": 900})
    _sign_in(app, page)
    page.route("**/api/downloads", lambda route: route.fulfill(json={"downloads": [
        {"source": "torrent", "hash": "a", "title": "Active", "status": "downloading", "progress": 42, "size": "1.2 GB", "speed": "3.4 MB/s"},
        {"source": "torrent", "hash": "b", "title": "Done", "status": "completed", "size": "12 MB"},
        {"source": "novel", "job_id": "c", "title": "Failed", "status": "error", "size": "1 MB", "speed": "0 B/s"},
    ]}))
    page.route("**/api/library?*", lambda route: route.fulfill(json={"items": [
        {"id": 1, "title": "Shelved twice", "abs_url": "https://abs.example/1", "kavita_url": "https://kavita.example/1"},
    ], "pages": 14}))
    page.route("**/api/authors", lambda route: route.fulfill(json={"authors": [
        {"id": 3, "name": "Fixture Author", "seen_works": 1, "check_interval_days": 7},
    ]}))

    for tab, ready in (
        ("downloads", '[data-download-id="c"]'),
        ("library", "#library-pagination"),
        ("settings", '[data-author-id="3"]'),
    ):
        _open(page, tab, width)
        expect(page.locator(ready)).to_be_visible()
        # Tailwind styles the new tab a moment after it renders.
        for _ in range(20):
            touching = page.locator(f"#tab-{tab}").evaluate(TOUCHING)
            if not touching:
                break
            page.wait_for_timeout(100)
        assert touching == []
