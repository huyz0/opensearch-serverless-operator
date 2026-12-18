// The site was MkDocs until December 2026. Keep its page URLs working.
const fs = require('node:fs');
const path = require('node:path');

const moved = {
  'guide/quickstart': 'get-started',
  'guide/configure': 'configure',
  'guide/operations': 'guides/status',
  'docs/design/rust-only': 'reference/design',
  'docs/design': 'reference/design',
  'config/rust': 'reference/install',
  'runtime': 'reference/node-image',
  'config/generated-v1alpha2': 'reference/api',
  'skills/opensearch-operator-dev/SKILL': 'develop',
  'examples/config/rust/instance.example.yaml': 'get-started',
  'examples/config/rust/deployment.yaml': 'reference/operator',
  'examples/config/rust/rbac.yaml': 'reference/operator',
  'examples/config/rust/kustomization.yaml': 'reference/install',
  'examples/config/rust/namespace.yaml': 'reference/install',
};
for (const [from, to] of Object.entries(moved)) {
  if (!fs.existsSync(path.join('book', to, 'index.html'))) throw new Error(`Missing destination for ${from}: ${to}`);
  const up = '../'.repeat(from.split('/').length);
  const dir = path.join('book', from);
  fs.mkdirSync(dir, {recursive: true});
  fs.writeFileSync(path.join(dir, 'index.html'), `<!doctype html>
<meta charset="utf-8">
<title>OpenSearch Serverless Operator</title>
<script>location.replace("${up}${to}/" + location.search + location.hash)</script>
<meta http-equiv="refresh" content="0; url=${up}${to}/">
<a href="${up}${to}/">Open documentation</a>
`);
}
