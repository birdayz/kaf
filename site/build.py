"""Render the user-facing Markdown as a standalone GitHub Pages project site."""

import json
import posixpath
import re
import shutil
import tomllib
from html import escape
from pathlib import Path
from urllib.parse import urljoin

from jinja2 import Environment, FileSystemLoader, StrictUndefined
from markdown_it import MarkdownIt

SITE = Path(__file__).resolve().parent
ROOT = SITE.parent
OUT = ROOT / "target/site/kaf"
PACKAGE = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))["workspace"]["package"]
REPO = PACKAGE["repository"]
PAGES = {
    "README.md": ("start.html", "Getting started"),
    "docs/gui-spikes/gpui.md": ("desktop.html", "Desktop app"),
    "docs/user-guide.md": ("guide.html", "User guide"),
    "docs/broker-compat.md": ("brokers.html", "Broker compatibility"),
    "CHANGELOG.md": ("changelog.html", "Changelog"),
}


def content(source, text):
    if source == "README.md":
        # Reuse the install and live-tested quick start, without the GitHub masthead.
        text = "# Getting started\n\n" + text[text.index("## Install"):text.index("## Terminal UI")]
    elif source == "CHANGELOG.md":
        # Don't turn a planned release into a link to a tag that doesn't exist.
        text = text.replace("## [Unreleased]", "## Unreleased")
        text = re.sub(r"^## \[([^\]]+)\] - UNRELEASED", r"## \1 - UNRELEASED", text, flags=re.M)
    elif source == "docs/user-guide.md":
        # The site has its own navigation and the same screenshots as the README.
        text = re.sub(r"^\[(Install kaf|Topics)\]\([^)]*\) · \[.*$", "", text, flags=re.M)
        text = text.replace("## Terminal UI\n", "## Terminal UI\n\n![Message browser](img/tui-messages.png)\n")
    elif source == "docs/gui-spikes/gpui.md":
        # Publish the guide and gallery, not the test and historical performance notes.
        text = text[:text.index("## Tests")]
    return re.sub(r"^<!-- check.*?-->\n", "", text, flags=re.M)


def link(source, href):
    if href.startswith(("#", "https://", "http://", "mailto:")):
        return href
    path, sep, fragment = urljoin(source, href).partition("#")
    if path in PAGES:
        return PAGES[path][0] + sep + fragment
    if path.startswith(("docs/img/", "docs/gui-spikes/img/")):
        name = posixpath.basename(path)
        shutil.copyfile(ROOT / path, OUT / name)
        return name
    kind = "tree" if (ROOT / path).is_dir() else "blob"
    return f"{REPO}/{kind}/master/{path}{sep}{fragment}"


def highlight(code, language, _attrs):
    if language == "console":
        return re.sub(r"^\$ .+$", r"<b>\g<0></b>", escape(code), flags=re.M)
    return escape(code)


def render(source, text, index):
    md = MarkdownIt("commonmark", {"html": False, "highlight": highlight}).enable(["table", "strikethrough"])
    tokens = md.parse(content(source, text))
    filename, title = PAGES[source]
    ids = set()
    for i, token in enumerate(tokens):
        if token.type == "heading_open":
            heading = "".join(child.content for child in tokens[i + 1].children)
            slug = re.sub(r"[^a-z0-9 -]", "", heading.lower()).strip().replace(" ", "-")
            anchor = slug
            n = 0
            while anchor in ids:
                n += 1
                anchor = f"{slug}-{n}"
            ids.add(anchor)
            token.attrSet("id", anchor)
            index.append({"title": heading, "page": title, "url": f"{filename}#{anchor}", "text": ""})
        elif token.type in ("inline", "fence"):
            index[-1]["text"] += " " + token.content
        for child in token.children or []:
            if child.type in ("image", "link_open"):
                attr = "src" if child.type == "image" else "href"
                child.attrSet(attr, link(source, child.attrGet(attr)))
    return md.renderer.render(tokens, md.options, {})


def build():
    if OUT.exists():
        shutil.rmtree(OUT)
    OUT.mkdir(parents=True)
    for path in [SITE / "site.css", SITE / "site.js", ROOT / "assets/brand/icon-32.png",
                 ROOT / "assets/brand/wordmark-on-light.svg", ROOT / "assets/brand/wordmark-on-dark.svg"]:
        shutil.copy(path, OUT)
    assets = ROOT / "crates/kaf-app-gpui/assets"
    icons = assets / "icons"
    shutil.copy(icons / "LICENSE", OUT / "lucide-license.txt")
    fonts = assets / "fonts"
    for name in ("Inter-Regular.ttf", "Inter-SemiBold.ttf", "JetBrainsMono-Regular.ttf",
                 "Inter-OFL.txt", "JetBrainsMono-OFL.txt"):
        shutil.copy(fonts / name, OUT)

    env = Environment(loader=FileSystemLoader(SITE), autoescape=True, undefined=StrictUndefined)
    env.globals.update(repo=REPO, version=PACKAGE["version"],
                       icon=lambda name: (icons / f"{name}.svg").read_text(encoding="utf-8"))
    index = []
    for source, (filename, title) in PAGES.items():
        article = render(source, (ROOT / source).read_text(encoding="utf-8"), index)
        html = env.get_template("docs.html").render(title=title, source=source, filename=filename, article=article)
        (OUT / filename).write_text(html, encoding="utf-8")
    (OUT / "search.json").write_text(json.dumps(index, ensure_ascii=False), encoding="utf-8")
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    section = readme.split("### Install script\n", 1)[1].split("### Package managers\n", 1)[0]
    install = re.search(r"^```sh\n(.+)\n```$", section, re.M)[1]
    installer = re.search(r"(https://\S+/releases/download/v(\d+\.\d+\.\d+)/kaf-installer\.sh)\s", install)
    if not installer:
        raise ValueError("README install command needs a stable, versioned kaf-installer.sh URL")
    (OUT / "index.html").write_text(env.get_template("home.html").render(
        title="Apache Kafka in your terminal and on your desktop", filename="index.html", install=install,
        installer_url=installer[1], stable_version=installer[2]), encoding="utf-8")
    print(f"Built {len(PAGES) + 1} pages and indexed {len(index)} sections in {OUT}")


if __name__ == "__main__":
    build()
