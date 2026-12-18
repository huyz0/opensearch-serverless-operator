const {themes} = require('prism-react-renderer');
const repo = 'https://github.com/huyz0/opensearch-serverless-operator';

module.exports = {
  title: 'OpenSearch Serverless Operator',
  tagline: 'Run the Rust OpenSearch Serverless node on Kubernetes',
  url: 'https://huyz0.github.io',
  baseUrl: '/opensearch-serverless-operator/',
  trailingSlash: true,
  onBrokenLinks: 'throw',
  markdown: {format: 'md', mermaid: true, hooks: {onBrokenMarkdownLinks: 'throw'}},
  presets: [['classic', {
    blog: false,
    pages: false,
    docs: {
      path: 'src',
      exclude: ['SUMMARY.md'],
      routeBasePath: '/',
      sidebarPath: require.resolve('./sidebars.js'),
      // Reference pages are copied from the repository by prepare.js; edit the source.
      editUrl: ({docPath}) => `${repo}/edit/main/${require('./prepare').sources[docPath] ?? 'site/src/' + docPath}`,
    },
    theme: {customCss: require.resolve('./custom.css')},
  }]],
  clientModules: [require.resolve('./custom.js')],
  themes: [
    '@docusaurus/theme-mermaid',
    [require.resolve('@easyops-cn/docusaurus-search-local'), {
      docsDir: 'src', docsRouteBasePath: '/', indexBlog: false, hashed: true,
    }],
  ],
  themeConfig: {
    colorMode: {respectPrefersColorScheme: true},
    docs: {sidebar: {hideable: true, autoCollapseCategories: false}},
    navbar: {
      title: 'OSS Operator',
      items: [
        {to: '/get-started/', activeBaseRegex: '/get-started/?$', label: 'Get started'},
        {to: '/reference/api/', activeBaseRegex: '/reference/api/?$', label: 'API'},
        {href: repo, label: 'GitHub', position: 'right'},
      ],
    },
    prism: {
      theme: themes.github, darkTheme: themes.dracula,
      additionalLanguages: ['bash', 'yaml', 'json', 'go', 'http'],
    },
  },
};
