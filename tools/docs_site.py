"""Render repository documentation at its existing paths inside MkDocs."""

import posixpath
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit, urlunsplit

from markdown.extensions import Extension
from markdown.treeprocessors import Treeprocessor
from mkdocs.structure.files import File
from pymdownx.slugs import slugify


ROOT = Path(__file__).resolve().parents[1]
REFERENCE_FILES = (
    "docs/**/*.md",
    "config/**/README.md",
    "runtime/README.md",
    "skills/opensearch-operator-dev/SKILL.md",
)


class RepositoryLinks(Treeprocessor):
    def __init__(self, extension):
        super().__init__()
        self.extension = extension

    def run(self, root):
        for link in root.iter("a"):
            href = link.get("href")
            if href:
                link.set("href", self.resolve(href))
        return root

    def resolve(self, href):
        source = self.extension.source
        repo = self.extension.repo
        url = urlsplit(href)
        path = unquote(url.path)
        absolute = False
        for kind in ("blob", "tree"):
            prefix = f"{repo}/{kind}/main/"
            if href.startswith(prefix):
                target = unquote(urlsplit(href[len(prefix):]).path).rstrip("/")
                absolute = True
                break
        else:
            if url.netloc or url.scheme or not path or path.startswith("/"):
                return href
            target = posixpath.normpath(posixpath.join(posixpath.dirname(source), path))

        if target == "README.md" and (absolute or source in self.extension.reference_files):
            target = "index.md"
        for candidate in (target, f"{target}/README.md"):
            if candidate in self.extension.site_files:
                return self.relative_url(candidate, url)

        if target.endswith(".md"):
            # Let the strict build report missing documentation targets.
            return self.relative_url(target, url)
        if absolute or source not in self.extension.reference_files:
            return href

        # Manifests, scripts and other source artifacts live in the repository.
        kind = "tree" if (ROOT / target).is_dir() else "blob"
        repo_url = urlsplit(repo)
        repo_path = f"{repo_url.path}/{kind}/main/{quote(target)}"
        return urlunsplit((repo_url.scheme, repo_url.netloc, repo_path, url.query, url.fragment))

    def relative_url(self, target, url):
        directory = posixpath.dirname(self.extension.source) or "."
        relative = posixpath.relpath(target, directory)
        return urlunsplit(("", "", quote(relative), url.query, url.fragment))


class RepositoryLinkExtension(Extension):
    def extendMarkdown(self, md):
        # Resolve repository paths before MkDocs rewrites links and checks anchors.
        md.treeprocessors.register(RepositoryLinks(self), "repository_links", 2)


def on_config(config):
    config.markdown_extensions.append(RepositoryLinkExtension())
    config.mdx_configs["toc"]["slugify"] = slugify(case="lower")


def link_extension(config):
    return next(
        extension
        for extension in config.markdown_extensions
        if isinstance(extension, RepositoryLinkExtension)
    )


def on_files(files, config):
    reference_files = set()
    for pattern in REFERENCE_FILES:
        for path in sorted(ROOT.glob(pattern)):
            uri = path.relative_to(ROOT).as_posix()
            files.append(File.generated(config, uri, abs_src_path=str(path)))
            reference_files.add(uri)
    extension = link_extension(config)
    extension.repo = config.repo_url.rstrip("/")
    extension.site_files = {file.src_uri for file in files}
    extension.reference_files = reference_files
    return files


def on_page_markdown(markdown, *, page, config, **kwargs):
    link_extension(config).source = page.file.src_uri
