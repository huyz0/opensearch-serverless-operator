const fs = require('node:fs');
const path = require('node:path');

const repo = 'https://github.com/huyz0/opensearch-serverless-operator';
const root = path.join(__dirname, '..');

// Reference pages are the repository's own files, copied at build time so the
// site never drifts from them. Each id maps to the file it is copied from.
const sources = {
  'reference/design.md': 'docs/design/rust-only.md',
  'reference/install.md': 'config/rust/README.md',
  'reference/node-image.md': 'runtime/README.md',
};

// A link to another copied file becomes a link to its page; any other
// repository path becomes a link to the file on GitHub.
function rewrite(content, source, page) {
  const pages = Object.fromEntries(Object.entries(sources).map(([id, file]) => [file, id]));
  return content.replace(/\]\(([^)#\s]+)(#[^)\s]*)?\)/g, (whole, target, hash = '') => {
    if (/^[a-z]+:/.test(target)) return whole;
    const file = path.posix.normalize(path.posix.join(path.posix.dirname(source), target));
    if (pages[file]) return `](${path.posix.relative(path.posix.dirname(page), pages[file])}${hash})`;
    const kind = fs.existsSync(path.join(root, file)) && fs.statSync(path.join(root, file)).isDirectory() ? 'tree' : 'blob';
    return `](${repo}/${kind}/main/${file}${hash})`;
  });
}

function prepare() {
  for (const [id, source] of Object.entries(sources)) {
    const content = fs.readFileSync(path.join(root, source), 'utf8');
    const file = path.join(__dirname, 'src', id);
    fs.mkdirSync(path.dirname(file), {recursive: true});
    // The footer keeps every page on a reading path back to the overview.
    const back = path.posix.relative(path.posix.dirname(id), 'reference.md');
    fs.writeFileSync(file, `${rewrite(content, source, id).trimEnd()}\n\nCopied from [\`${source}\`](${repo}/blob/main/${source}). Back to the [Reference](${back}).\n`);
  }
}

module.exports = {sources};
if (require.main === module) prepare();
