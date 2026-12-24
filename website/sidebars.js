// @ts-check
// Hand-authored sidebar for the real gMountie docs. Doc IDs are file paths under
// ../docs without the extension (with a few overrides via per-doc frontmatter `id`).
// Categories use `collapsed: false` (the design's expanded mono section labels).

/** @type {import('@docusaurus/plugin-content-docs').SidebarsConfig} */
const sidebars = {
  docs: [
    'home',           // docs/index.md — slug "/"
    'quickstart',     // docs/quickstart.mdx
    'cli-cheatsheet', // docs/cli-cheatsheet.md
    'limitations',    // docs/limitations.md
    'comparison',     // docs/comparison.md
    'performance',    // docs/performance.mdx — live Bencher embeds
    {
      type: 'category',
      label: 'Server',
      collapsed: false,
      items: ['server/cli', 'server/config'],
    },
    {
      type: 'category',
      label: 'Client',
      collapsed: false,
      items: ['client/cli', 'client/config'],
    },
    {
      type: 'category',
      label: 'Concepts',
      collapsed: false,
      items: [
        'concepts/wire-protocol',
        'concepts/cache',
        'concepts/sessions-and-reconnect',
        'concepts/identity',
      ],
    },
    {
      type: 'category',
      label: 'Recipes',
      collapsed: false,
      link: {type: 'doc', id: 'recipes/index'}, // docs/recipes/index.md
      items: [
        'recipes/systemd',
        'recipes/docker',
        'recipes/mount-at-login',
        'recipes/mount-in-containers',
        'recipes/caddy-reverse-proxy',
        'recipes/upgrade-and-backup',
      ],
    },
    'troubleshooting',
    'error-catalog',
    'glossary',
    'roadmap',
    {
      type: 'category',
      label: 'Design',
      // Short sentence-case labels like the rest of the sidebar; the pages keep
      // their full H1 titles (they also render on GitHub).
      collapsed: false,
      items: [
        {type: 'doc', id: 'design/architecture', label: 'Architecture & protocol'},
        {type: 'doc', id: 'design/client-architecture', label: 'Client architecture'},
        {type: 'doc', id: 'design/macos-mount', label: 'macOS mount'},
        {type: 'doc', id: 'design/promises', label: 'Promises'},
        {type: 'doc', id: 'design/caching-and-consistency', label: 'Caching & consistency'},
        {type: 'doc', id: 'design/performance', label: 'Performance design'},
        {type: 'doc', id: 'design/identity-and-permissions', label: 'Identity & permissions'},
        {type: 'doc', id: 'design/reliability-and-recovery', label: 'Reliability & recovery'},
        {type: 'doc', id: 'design/security-and-transport', label: 'Security & transport'},
        {type: 'doc', id: 'design/server-side-copy-and-fs-ops', label: 'Server-side copy & FS ops'},
        {type: 'doc', id: 'design/operations-and-packaging', label: 'Operations & packaging'},
        {type: 'doc', id: 'design/delegation-recall', label: 'Write delegation & recall'},
      ],
    },
  ],
};

export default sidebars;
