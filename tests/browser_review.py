"""Optional UI check against the running synthetic review stack."""
from pathlib import Path
from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]

if __name__ == "__main__":
    with sync_playwright() as pw:
        browser = pw.chromium.launch(channel="msedge", headless=True)
        page = browser.new_page(viewport={"width":1440, "height":1050})
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.goto("http://127.0.0.1:8090/live")
        page.wait_for_selector("tbody tr")
        tabs = page.locator("nav button")
        assert tabs.count() == 9
        for i, expected in enumerate([24, 6, 60, 60, 47, 6, 12, 2, 500]):
            tabs.nth(i).click()
            assert page.locator("tbody tr").count() == expected, i
            if i == 1:
                assert "Pearson" in page.locator("#geo").inner_text()
                page.screenshot(path=ROOT/"results/local-work/dashboard.png", full_page=True)
            if i == 3:
                page.locator("select").select_option("City")
                assert page.locator("tbody tr").count() == 6
        assert not errors, errors
        browser.close()
        print("All nine dashboard tabs and city drill-down verified")
