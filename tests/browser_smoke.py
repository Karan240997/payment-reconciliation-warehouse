"""Optional: CHROMIUM_BINARY=/path/to/chromium python tests/browser_smoke.py out/index.html."""
import os
import sys
from pathlib import Path
from playwright.sync_api import expect, sync_playwright

url = Path(sys.argv[1]).resolve().as_uri()
with sync_playwright() as pw:
    browser = pw.chromium.launch(headless=True, executable_path=os.environ.get("CHROMIUM_BINARY"),
                                 args=["--no-sandbox", "--disable-dev-shm-usage"])
    for width, height in ((1280, 800), (390, 844)):
        context = browser.new_context(offline=True, viewport={"width": width, "height": height})
        page = context.new_page()
        errors, requests = [], []
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.on("request", lambda request: requests.append(request.url) if request.url.startswith(("http:", "https:")) else None)
        page.goto(url)
        expect(page.get_by_role("heading", name="Settlement close replay")).to_be_visible()
        expect(page.locator("#shown")).to_have_text("120 closes shown")
        switch = page.get_by_role("radio", name="Include the two-day-late corrections")
        if width > 400:
            page.get_by_role("radio", name="Original delivery").focus()
            page.keyboard.press("ArrowRight")
        else:
            switch.check()
        expect(switch).to_be_checked()
        expect(page.locator("#variance")).to_have_text("0 minor units")
        expect(page.get_by_role("table")).to_be_visible()
        page.get_by_label("Filter closes").select_option("variance")
        expect(page.locator("#shown")).to_have_text("5 closes shown")
        page.locator('details[data-status="variance"] summary').first.click()
        expect(page.locator('details[data-status="variance"][open]')).to_have_count(1)
        page.get_by_label("Filter closes").select_option("quarantine")
        expect(page.locator("#shown")).to_have_text("1 closes shown")
        assert page.evaluate("document.documentElement.scrollWidth === innerWidth")
        assert not errors and not requests, (errors, requests)
        context.close()
        print(f"PASS offline Chromium {width}×{height}")
    browser.close()
