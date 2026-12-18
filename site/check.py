"""Check the generated site: links, anchors, the sidebar and reading paths."""

import re
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlsplit

SITE = Path(__file__).resolve().parent
BOOK = SITE / "book"
SRC = SITE / "src"


class Links(HTMLParser):
    def __init__(self):
        super().__init__()
        self.ids = set()
        self.urls = []
        self.article_links = set()
        self.in_article = False
        self.in_body = False
        self.first_tag = None
        self.in_intro = False
        self.has_intro = False

    def handle_starttag(self, tag, attrs):
        # Docusaurus puts breadcrumbs before the article header and pagination
        # after the article. Only the author's links count as reading paths.
        if tag == "article":
            self.in_article = True
        if tag == "footer":
            self.in_body = False
        if self.in_body and self.first_tag is None:
            self.first_tag = tag
            self.in_intro = tag == "p"
        fields = dict(attrs)
        if "id" in fields:
            self.ids.add(fields["id"])
        if tag in ("a", "img"):
            url = fields.get("href" if tag == "a" else "src")
            if url:
                self.urls.append(url)
                if tag == "a" and self.in_body:
                    self.article_links.add(url)

    def handle_endtag(self, tag):
        if tag == "header" and self.in_article:
            self.in_body = True
        elif tag == "article":
            self.in_body = self.in_article = False
        elif tag == "p":
            self.in_intro = False

    def handle_data(self, data):
        if self.in_intro and data.strip():
            self.has_intro = True


def unreachable(graph, start):
    visited = set()
    pending = [start]
    while pending:
        path = pending.pop()
        if path not in visited:
            visited.add(path)
            pending.extend(graph[path])
    return sorted(graph.keys() - visited)


def main():
    errors = []
    pages = {}
    for path in BOOK.rglob("*.html"):
        if path.name in ("print.html", "404.html"):
            continue
        page = Links()
        page.feed(path.read_text(encoding="utf-8"))
        pages[path] = page

    summary = (SRC / "SUMMARY.md").read_text(encoding="utf-8")
    chapters = re.findall(r"\]\(([^)]+\.md)\)", summary)
    if not chapters:
        errors.append("No chapters in SUMMARY.md")
    if len(set(chapters)) != len(chapters):
        errors.append("Duplicate chapter in SUMMARY.md")
    forward = {}
    backward = {}
    for chapter in chapters:
        target = BOOK if chapter == "introduction.md" else BOOK / chapter[:-3]
        if target / "index.html" not in pages:
            errors.append(f"Missing chapter {chapter}")
        article = target / "index.html"
        forward[article] = set()
        backward[article] = set()
        if article in pages and not pages[article].has_intro:
            errors.append(f"{chapter}: start with an introductory paragraph")
    for path, page in pages.items():
        for url in page.urls:
            parsed = urlsplit(url)
            if parsed.scheme or parsed.netloc:
                continue
            name = unquote(parsed.path)
            if name.startswith("/opensearch-serverless-operator/"):
                dest = BOOK / name[len("/opensearch-serverless-operator/"):]
            else:
                dest = path.parent / name if name else path
            dest = dest.resolve()
            if dest.is_dir():
                dest = dest / "index.html"
            if path in forward and dest in forward and url in page.article_links:
                forward[path].add(dest)
                backward[dest].add(path)
            if (not dest.is_relative_to(BOOK) or not dest.is_file()
                    or (parsed.fragment and dest in pages and unquote(parsed.fragment) not in pages[dest].ids)):
                errors.append(f"{path.relative_to(BOOK)}: unresolved {url}")

    # Every pair of articles is connected if the overview can reach each
    # article and each article has a path back to the overview.
    home = BOOK / "index.html"
    if home not in forward:
        errors.append("Missing overview in SUMMARY.md")
    else:
        for graph, direction in ((forward, "from"), (backward, "to")):
            for path in unreachable(graph, home):
                errors.append(f"{path.relative_to(BOOK)}: no article link path {direction} the overview")

    # Every page in the source tree is in the sidebar.
    for path in SRC.rglob("*.md"):
        name = path.relative_to(SRC).as_posix()
        if name != "SUMMARY.md" and path.relative_to(SRC).parts[0] != "theme" and name not in chapters:
            errors.append(f"Missing from SUMMARY.md: {name}")
    if errors:
        raise SystemExit("\n".join(errors))
    print(f"Checked {len(chapters)} chapters and {sum(len(p.urls) for p in pages.values())} links")


if __name__ == "__main__":
    main()
