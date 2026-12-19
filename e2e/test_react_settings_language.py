"""Settings text follows the chosen language, with a stubbed API."""
from urllib.parse import urlsplit

from playwright.sync_api import expect


def test_settings_follow_the_chosen_language(app, page):
    replies = {
        "/api/auth/status": {
            "authenticated": True,
            "has_users": True,
            "username": "fixture",
            "role": "admin",
            "oidc_enabled": False,
        },
        "/api/settings": {"import_mode": "", "effective_import_mode": "hardlink"},
        "/api/quality-profiles/formats": {"formats": {"ebook": ["epub", "pdf"]}},
        "/api/quality-profiles": [
            {"id": 9, "name": "Fixture", "media_type": "ebook", "format_ranking": ["epub"]}
        ],
        "/api/authors": {
            "authors": [{"id": 3, "name": "Fixture Author", "seen_works": 1, "check_interval_days": 7}]
        },
    }
    page.route(
        f"{app['base']}/api/**",
        lambda route: route.fulfill(
            json=replies.get(urlsplit(route.request.url).path, {"success": True})
        ),
    )
    page.goto(app["base"], wait_until="networkidle")
    page.locator('[data-action="switchTab"][data-arg="settings"]').click()
    for code, hardlink, seeding, password, save, not_grabbed, works in (
        ("en", "Hardlink", "keep seeding", "Password", "Save", "PDF · not grabbed", "1 work known"),
        ("fr", "Lien physique (hardlink)", "restent partagés", "Mot de passe", "Enregistrer",
         "PDF · non récupéré", "1 œuvre connue"),
    ):
        page.select_option('[data-action="selectLanguage"]', code)
        expect(page.locator('#setting-import_mode option[value="hardlink"]')).to_have_text(hardlink)
        expect(page.locator("#import-mode-effective")).to_contain_text(seeding)
        expect(page.locator("label:has(#setting-qb_pass)")).to_contain_text(password)
        expect(page.locator('[data-action="saveWantedSettings"]')).to_have_text(save)
        expect(page.locator('[data-qp="9"]')).to_contain_text(not_grabbed)
        expect(page.locator('[data-author-id="3"]')).to_contain_text(works)
