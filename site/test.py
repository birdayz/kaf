# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.66.0"]
# ///
"""Exercise the published files at the Pages project path, not the domain root."""

import json
import shutil
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

from playwright.sync_api import sync_playwright


class Handler(SimpleHTTPRequestHandler):
    def log_request(self, *args):
        pass


def check(browser, url, output):
    errors = []
    page = browser.new_page(permissions=["clipboard-read", "clipboard-write"])
    page.set_default_timeout(5000)
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.on("response", lambda r: errors.append(r.url) if r.status >= 400 else None)
    page.goto(url)
    for name in ("tui", "desktop", "cli"):
        page.locator(f'[aria-controls="{name}"]').click()
        assert page.locator(f"#{name}").is_visible()
    page.locator(".install button").click()
    page.get_by_text("Copied", exact=True).wait_for()
    assert page.evaluate("navigator.clipboard.readText()") == page.locator(".install code").inner_text()
    page.locator("#theme").click()
    page.locator(".primary").click()
    page.wait_for_url(url + "start.html")
    assert page.locator("html").get_attribute("data-theme") == "light"
    page.locator(".snippet:has(.language-console) button").click()
    page.get_by_text("Copied", exact=True).wait_for()
    copied = page.evaluate("navigator.clipboard.readText()")
    assert copied.startswith("kaf topic create demo-orders") and "\ncustomer-7" not in copied
    page.keyboard.press("/")
    page.get_by_role("searchbox").fill("schema registry")
    page.locator("#results a").first.wait_for()
    page.keyboard.press("Enter")
    page.wait_for_url(url + "guide.html#schema-registry")
    page.set_viewport_size({"width": 375, "height": 800})
    page.locator("details nav").wait_for(state="hidden")
    page.locator("summary").click()
    page.locator('.directory a[href="guide.html#pipelines"]').click()
    page.wait_for_url(url + "guide.html#pipelines")
    assert not page.locator("details nav").is_visible()

    index = json.loads((output / "search.json").read_text())
    for path in output.glob("*.html"):
        page.goto(url + path.name)
        page.evaluate("document.fonts.ready")
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), path
        assert page.locator("h1").count() == 1, path
        for section in index:
            name, fragment = section["url"].split("#")
            if name == path.name:
                assert page.evaluate("id => !!document.getElementById(id)", fragment), section["url"]
    assert not errors, errors


if __name__ == "__main__":
    output = Path(__file__).resolve().parents[1] / "target/site/kaf"
    handler = partial(Handler, directory=output.parent)
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server, sync_playwright() as pw:
        Thread(target=server.serve_forever, daemon=True).start()
        chrome = shutil.which("google-chrome") or shutil.which("chromium")
        browser = pw.chromium.launch(executable_path=chrome, args=["--disable-gpu"])
        try:
            check(browser, f"http://127.0.0.1:{server.server_port}/kaf/", output)
        finally:
            browser.close()
            server.shutdown()
    print("Pages browser checks passed")
