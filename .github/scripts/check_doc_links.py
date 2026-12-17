"""Check local HTML pages and anchors in generated HexDocs."""
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlsplit


class Page(HTMLParser):
    def __init__(self, path):
        super().__init__()
        self.ids = set()
        self.links = set()
        self.feed(path.read_text())
        self.close()

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if attrs.get("id"):
            self.ids.add(attrs["id"])
        if tag == "a" and attrs.get("href"):
            self.links.add(attrs["href"])


pages = {p.name: Page(p) for p in Path("doc").glob("*.html")}
if "api-reference.html" not in pages:
    raise SystemExit("Build HexDocs first")
errors = []
for name, page in pages.items():
    for link in sorted(page.links):
        url = urlsplit(link)
        if url.scheme or url.netloc or url.path.startswith("/"):
            continue
        target = unquote(url.path) or name
        if target.endswith(".html") and (
            target not in pages or url.fragment and unquote(url.fragment) not in pages[target].ids
        ):
            errors.append(f"{name} -> {link}")
if errors:
    raise SystemExit("\n".join(errors))
print(f"Checked links on {len(pages)} pages")
