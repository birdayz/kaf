"""Exercise the published files at the Pages project path, not the domain root."""

import json
import re
import shutil
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

from playwright.sync_api import expect, sync_playwright

from build import OUT as OUTPUT, ROOT, render

PAGES = {"index.html", "start.html", "guide.html", "desktop.html", "brokers.html", "changelog.html"}
INSTALL = "curl -fsSL https://github.com/birdayz/kaf/releases/latest/download/kaf-installer.sh | sh"
WINDOWS_INSTALL = "& { irm https://github.com/birdayz/kaf/releases/latest/download/kaf-installer.ps1 | iex }"
WINDOWS_ZIP = r"""& {
    $ErrorActionPreference = 'Stop'
    $zip = 'kaf_v1.0.0_windows_amd64.zip'
    $sha = [Security.Cryptography.SHA256]::Create()
    $digest = $sha.ComputeHash([IO.File]::ReadAllBytes("$PWD\$zip"))
    $hash = [BitConverter]::ToString($digest).Replace('-', '')
    $sums = [IO.File]::ReadAllLines("$PWD\SHA256SUMS")
    if ($sums -notcontains "$hash  $zip") { throw 'Checksum mismatch' }
    if ([IO.Directory]::Exists("$PWD\kaf")) { throw 'Choose a directory without a kaf folder' }
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    [IO.Compression.ZipFile]::ExtractToDirectory("$PWD\$zip", "$PWD\kaf")
    .\kaf\kaf.exe --version
}"""
DEV_INSTALL = "cargo install --git https://github.com/birdayz/kaf --locked kaf"
DESKTOP_INSTALL = INSTALL + " -s -- --desktop"
DESKTOP_DEMO = "kaf desktop --synthetic --cluster staging --open orders"
V1 = re.compile(r"^1\.0\.0(?:\s|$)")
QUICK_START = """kaf topic create demo-orders
echo '{"id":42,"total":19.95}' | kaf produce demo-orders -k customer-7
kaf consume demo-orders -o value
kaf consume demo-orders -o jsonl | jq -r '.key'"""


class Handler(SimpleHTTPRequestHandler):
    def log_request(self, *args):
        pass


def check_generator():
    # The README's desktop example appears on GitHub, not on start.html.
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert DESKTOP_DEMO in readme.split("## Desktop app\n")[1].splitlines()
    index = []
    html = render("CHANGELOG.md", """# Changelog
## [Unreleased]
### Changed
## [1.1.0] - UNRELEASED
## [1.1.0-rc.1] - 2027-01-15
### Changed
## [1.0.0] - 2026-12-14

[Unreleased]: https://example.org/future
[1.1.0]: https://example.org/planned
[1.1.0-rc.1]: https://example.org/tag
[1.0.0]: https://example.org/stable
""", index)
    assert 'href="https://example.org/tag"' in html and "example.org/future" not in html
    assert 'href="https://example.org/stable"' in html and "example.org/planned" not in html
    assert [i["title"] for i in index if V1.match(i["title"])] == ["1.0.0 - 2026-12-14"]
    assert index[3]["title"] == "1.1.0 - UNRELEASED"
    assert index[4]["title"] == "1.1.0-rc.1 - 2027-01-15"
    assert index[4]["url"] == "changelog.html#110-rc1---2027-01-15"
    assert [i["url"] for i in index if i["title"] == "Changed"] == [
        "changelog.html#changed", "changelog.html#changed-1"
    ]
    guide = render("docs/user-guide.md", """# User guide

[Install kaf](../README.md#install) · [Configuration](#configuration)
[Topics](#topics-and-records) · [Pipelines](#pipelines)

[Install kaf](../README.md#quick-start) before connecting to a broker.

[Topics](#records) are partitioned logs. See [Pipelines](#pipelines) or [install](../README.md#install).

## Records
## Pipelines
""", [])
    assert '<a href="start.html#quick-start">Install kaf</a> before connecting to a broker.' in guide
    assert '<a href="#records">Topics</a> are partitioned logs.' in guide
    assert 'id="records"' in guide and 'id="pipelines"' in guide
    assert guide.count('href="#pipelines"') == guide.count('href="start.html#install"') == 1
    assert "#topics-and-records" not in guide and "#configuration" not in guide


def check_pages(page, url):
    assert {p.name for p in OUTPUT.glob("*.html")} == PAGES
    headings = []
    for name in sorted(PAGES):
        page.goto(url + name)
        expect(page.locator("h1")).to_have_count(1)
        page.evaluate("document.fonts.ready")
        fonts = page.evaluate("[...document.fonts].filter(f => f.status === 'loaded').map(f => f.family + ':' + f.weight)")
        assert {"Inter:normal", "Inter:600 800", "JetBrains:normal"} <= set(fonts), (name, fonts)
        assert page.evaluate("[...document.images].every(img => img.naturalWidth > 0)"), name
        assert "<!-- check" not in page.locator("main").inner_text()
        for anchor, text in page.locator("article :is(h1,h2,h3,h4,h5,h6)").evaluate_all(
            "els => els.map(el => [el.id, el.textContent])"
        ):
            assert anchor
            headings.append((f"{name}#{anchor}", text))
        for width in (320, 768, 880, 881, 1280):
            page.set_viewport_size({"width": width, "height": 800})
            page.evaluate("() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)))")
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth"), (name, width)
            assert page.locator("article pre, article table").evaluate_all(
                "els => els.every(el => (el.scrollWidth > el.clientWidth) === (el.tabIndex === 0))"
            ), (name, width)
    index = json.loads((OUTPUT / "search.json").read_text(encoding="utf-8"))
    assert len({url for url, _ in headings}) == len(headings)
    assert sorted(headings) == sorted((item["url"], item["title"]) for item in index)


def check_articles(page, url):
    page.goto(url + "brokers.html")
    matrix = page.locator("article table").first
    expect(matrix.locator("thead")).to_contain_text("Kafka 2.1")
    expect(matrix.locator("thead")).to_contain_text("Redpanda 23.3")
    headers = matrix.locator("th").all_text_contents()
    row = matrix.locator("tr").filter(has_text="topic truncate").locator("td")
    expect(row.nth(headers.index("Redpanda 23.1"))).to_contain_text("❌ 5")
    desktop = page.locator('.directory a[href="desktop.html"]')
    expect(desktop).to_have_text("Desktop app")
    desktop.click()
    page.wait_for_url(url + "desktop.html")
    expect(page.locator("article h1")).to_have_text("Desktop app")
    expect(desktop).to_have_attribute("aria-current", "location")
    expect(page.locator("article")).to_contain_text("kaf desktop --help")
    shell = page.locator(".snippet:has(.language-sh)")
    copy(page, shell.nth(0), DESKTOP_INSTALL)
    copy(page, shell.nth(1), DESKTOP_DEMO)
    copy(page, shell.nth(2), DEV_INSTALL + " kaf-app-gpui")
    for image in ("gpui-messages-chips-dark.png", "gpui-producer-dark.png", "gpui-group-detail-light.png"):
        expect(page.locator(f'article a[href="{image}"] img[src="{image}"]')).to_be_visible()
    expect(page.locator("#current-limits")).to_be_visible()
    expect(page.locator("#screenshots")).to_be_visible()
    gallery = page.locator("#screenshots ~ table a").evaluate_all("els => els.map(a => a.getAttribute('href'))")
    sources = {p.name for p in (ROOT / "docs/gui-spikes/img").glob("gpui-*.png")}
    assert set(gallery) == sources
    assert {p.name for p in OUTPUT.glob("gpui-*.png")} == sources
    expect(page.locator("article")).not_to_contain_text("Historical performance and design notes")
    page.goto(url + "guide.html#consumer-groups")
    expect(page.locator("article")).to_contain_text("Lag is measured against the last stable offset.")
    copy(page, page.locator(".snippet:has(.language-powershell)"), WINDOWS_ZIP)
    page.goto(url + "changelog.html")
    expect(page.locator("#unreleased")).to_be_visible()
    expect(page.locator("h2").filter(has_text=V1)).to_be_visible()
    expect(page.locator("article li").filter(has_text="kaf ui --demo").first).to_be_visible()
    expect(page.locator('h2:has-text("Unreleased") a')).to_have_count(0)
    page.goto(url + "start.html")
    expect(page.locator("article")).to_contain_text(INSTALL)
    expect(page.locator("article h3")).to_have_text(["Linux and macOS", "Windows", "Package managers", "Developers"])
    expect(page.locator('article a[href="guide.html#windows-zip-installation"]')).to_be_visible()
    assert page.locator("article table code").all_text_contents() == [
        "yay -S kaf-bin", "brew install birdayz/kaf/kaf"
    ]
    expect(page.locator('article a[href="https://rustup.rs/"]')).to_be_visible()
    expect(page.locator('article a[href="cli-pipeline.png"]')).to_be_visible()
    page.get_by_role("link", name="kaf config add").click()
    page.wait_for_url(url + "guide.html#add-a-cluster")
    expect(page.locator('article img[src="tui-messages.png"]')).to_be_visible()
    expect(page.locator('article img[src="cli-pipeline.png"]')).to_be_visible()
    expect(page.locator("article table").first).to_contain_text("KAF_BROKERS")
    repo = "https://github.com/birdayz/kaf"
    expect(page.locator('article a[href="' + repo + '/tree/master/examples"]')).to_be_visible()
    expect(page.locator('article a[href="' + repo + '/blob/master/docs/releasing.md#channels"]')).to_be_visible()


def check_home(page, url):
    page.goto(url)
    for step, name in enumerate(("cli", "tui", "desktop", "cli")):
        if step:
            page.locator(f'[aria-controls="{name}"]').click()
        expect(page.locator(".interfaces > div:not(.switcher):visible")).to_have_id(name)
        expect(page.locator('.switcher [aria-pressed="true"]')).to_have_attribute("aria-controls", name)
        if name == "desktop":
            expect(page.locator('#desktop a[href="desktop.html"] code')).to_have_text("kaf desktop --synthetic")
            expect(page.locator('#desktop img[src="gpui-messages-chips-dark.png"]')).to_be_visible()
    expect(page.locator('.install a[href="desktop.html#run-it"]')).to_have_text("Desktop app")
    expect(page.locator(".install h2")).to_have_text("Install on Linux or macOS")
    expect(page.locator('.install a[href="start.html#windows"]')).to_have_text("Windows")
    expect(page.locator(".install")).not_to_contain_text("cargo install")
    copy(page, page.locator(".install"), INSTALL)
    check_theme(page, "dark")
    page.locator("#theme").click()
    check_theme(page, "light")
    page.locator(".primary").click()
    page.wait_for_url(url + "start.html")
    check_theme(page, "light")
    page.locator("#theme").click()
    page.reload()
    check_theme(page, "dark")
    copy(page, page.locator(".snippet:has(.language-console)"), QUICK_START)
    shell = page.locator(".snippet:has(.language-sh)")
    copy(page, shell.nth(0), INSTALL)
    copy(page, page.locator(".snippet:has(.language-powershell)"), WINDOWS_INSTALL)
    copy(page, shell.nth(1), DEV_INSTALL)
    copy(page, shell.nth(2), "docker run --rm -p 127.0.0.1:9092:9092 apache/kafka:4.1.1")


def check_theme(page, theme):
    expect(page.locator("body")).to_have_css("background-color", {
        "dark": "rgb(15, 17, 21)", "light": "rgb(255, 255, 255)"
    }[theme])
    expect(page.locator(".brand img:visible")).to_have_attribute("src", f"wordmark-on-{theme}.svg")


def copy(page, container, expected):
    page.locator("#notice").evaluate("el => el.textContent = ''")
    container.locator("button").click()
    expect(page.locator("#notice")).to_have_text("Copied")
    assert page.evaluate("navigator.clipboard.readText()") == expected


def check_navigation(page, url):
    page.set_viewport_size({"width": 375, "height": 800})
    for path, selector in [("brokers.html", "article table"), ("start.html", "pre:has(.language-console)")]:
        page.goto(url + path)
        area = page.locator(selector).first
        area.focus()
        page.keyboard.press("ArrowRight")
        page.wait_for_function("el => el.scrollLeft > 0", arg=area.element_handle())
    page.set_viewport_size({"width": 1280, "height": 800})
    page.goto(url + "guide.html#configuration")
    yaml = page.locator(".snippet:has(.language-yaml)")
    copy(page, yaml, yaml.locator("code").text_content().rstrip())
    current = page.locator(".directory [aria-current]")
    expect(current).to_have_text("Configuration")
    page.set_viewport_size({"width": 375, "height": 800})
    expect(page.locator("details nav")).to_be_hidden()
    page.locator("summary").click()
    page.locator('.directory a[href="guide.html#pipelines"]').click()
    page.wait_for_url(url + "guide.html#pipelines")
    expect(page.locator("details nav")).to_be_hidden()
    page.set_viewport_size({"width": 1280, "height": 800})
    expect(page.locator("details nav")).to_be_visible()
    expect(current).to_have_text("Pipelines")
    page.locator("#consumer-groups").evaluate("heading => heading.scrollIntoView()")
    expect(current).to_have_text("Consumer groups")


def check_search(page, url):
    # Hold the first request while reopening search, then fail it and retry.
    requests = []
    page.route("**/search.json", lambda route: requests.append(route))
    page.goto(url + "guide.html")
    assert not requests
    with page.expect_request("**/search.json"):
        page.keyboard.press("/")
    expect(page.get_by_role("dialog")).to_be_visible()
    expect(page.get_by_role("searchbox")).to_be_focused()
    page.keyboard.press("Escape")
    page.keyboard.press("Control+k")
    query = page.get_by_role("searchbox")
    expect(query).to_be_focused()
    assert len(requests) == 1
    expect(page.locator("#results")).to_contain_text("Loading")
    requests[0].fulfill(status=503, json=[])
    expect(page.locator("#results")).to_contain_text("Could not load")
    page.get_by_role("button", name="Close search").click()
    page.unroute("**/search.json")
    page.route("**/search.json", lambda route: (requests.append(route), route.continue_()))
    page.keyboard.press("Meta+k")
    query.fill("KAFKA_PASSWORD KAF_SECRET_STORE")
    results = page.locator("#results a")
    expect(results).to_have_count(1)
    expect(results.first).to_have_attribute("href", "guide.html#configuration")
    expect(results.first).to_contain_text("Configuration", use_inner_text=True)
    query.fill("desktop app")
    expect(results.first).to_have_attribute("href", "desktop.html#desktop-app")
    expect(results.first).to_have_text("Desktop app Desktop app", use_inner_text=True)
    expect(results.first.locator("small")).to_have_text("Desktop app")
    expect(results.nth(1)).to_have_attribute("href", "guide.html#desktop-app")
    expect(results.nth(1)).to_have_text("Desktop app User guide", use_inner_text=True)
    expect(results.nth(1).locator("small")).to_have_text("User guide")
    query.fill("--synthetic staging")
    expect(results.first).to_have_attribute("href", "desktop.html#run-it")
    expect(results.first.locator("small")).to_have_text("Desktop app")
    query.fill("not-a-search-hit")
    expect(results).to_have_count(0)
    expect(page.locator("#results")).to_contain_text("No matching")
    query.fill("schema registry")
    expect(results.first).to_have_attribute("href", "guide.html#schema-registry")
    page.keyboard.press("Enter")
    page.wait_for_url(url + "guide.html#schema-registry")
    expect(page.locator("dialog")).to_be_hidden()
    page.set_viewport_size({"width": 375, "height": 800})
    page.get_by_role("button", name="Search docs").click()
    expect(page.get_by_role("dialog")).to_be_visible()
    expect(query).to_be_focused()
    query.fill("compatibility")
    assert len(requests) == 2
    for key in ("ArrowDown", "ArrowUp"):
        page.keyboard.press(key)
    expect(query).to_be_focused()
    page.keyboard.press("ArrowDown")
    page.keyboard.press("ArrowDown")
    expect(results.nth(1)).to_be_focused()
    expect(results.first).to_have_attribute("href", "guide.html#compatibility")
    expect(results.first).to_contain_text("Compatibility", use_inner_text=True)
    expect(results.first.locator("small")).to_have_text("User guide")
    expect(results.nth(1)).to_have_attribute("href", "brokers.html#broker-compatibility")
    expect(results.nth(1)).to_contain_text("Broker compatibility", use_inner_text=True)
    expect(results.nth(1).locator("small")).to_have_text("Broker compatibility")
    page.keyboard.press("Enter")
    page.wait_for_url(url + "brokers.html#broker-compatibility")
    expect(page.locator("dialog")).to_be_hidden()


def check_restricted_browser(browser, url, errors):
    page = browser.new_page()
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.add_init_script("Object.defineProperty(window, 'localStorage', {get: () => {throw Error()}})")
    page.add_init_script("Object.defineProperty(navigator, 'clipboard', {value: undefined, configurable: true})")
    page.goto(url)
    expect(page.locator(".install button")).to_have_count(0)
    expect(page.locator(".install code")).to_have_text(INSTALL)
    page.locator("#theme").click()
    check_theme(page, "light")
    page.close()
    page = browser.new_page()
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.add_init_script("navigator.clipboard.writeText = async () => {throw Error()}")
    page.goto(url)
    page.locator(".install button").click()
    expect(page.locator("#notice")).to_contain_text("Clipboard unavailable")
    page.close()


def check(browser, url):
    errors = []
    page = browser.new_page(permissions=["clipboard-read", "clipboard-write"])
    page.set_default_timeout(5000)
    page.on("pageerror", lambda error: errors.append(str(error)))
    # Chrome can cancel the automatic favicon request when navigating away.
    def request_failed(request):
        if request.url == url + "icon-32.png" and request.failure == "net::ERR_ABORTED":
            return
        errors.append((request.url, request.failure))

    page.on("requestfailed", request_failed)
    page.on("request", lambda r: errors.append(r.url) if not r.url.startswith(url) else None)
    page.on("response", lambda r: errors.append(r.url) if r.status >= 400 and not r.url.endswith("/search.json") else None)
    check_pages(page, url)
    assert page.request.get(url + "icon-32.png").ok
    check_articles(page, url)
    check_home(page, url)
    check_navigation(page, url)
    check_search(page, url)
    check_restricted_browser(browser, url, errors)
    assert not errors, errors


if __name__ == "__main__":
    check_generator()
    handler = partial(Handler, directory=OUTPUT.parent)
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server, sync_playwright() as pw:
        Thread(target=server.serve_forever, daemon=True).start()
        chrome = shutil.which("google-chrome") or shutil.which("chromium")
        browser = pw.chromium.launch(executable_path=chrome, args=["--disable-gpu"])
        try:
            check(browser, f"http://127.0.0.1:{server.server_port}/kaf/")
        finally:
            browser.close()
            server.shutdown()
    print("Pages browser checks passed")
