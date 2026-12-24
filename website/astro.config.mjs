import { unified } from '@astrojs/markdown-remark';
import starlight from '@astrojs/starlight';
import { defineConfig } from 'astro/config';
import linksValidator from 'starlight-links-validator';
import { rehypeBasePath } from './src/lib/rehype-base-path.mjs';
import { rehypeWholeWords } from './src/lib/rehype-whole-words.mjs';

const siteUrl = process.env.SITE_URL || undefined;
const siteBase = process.env.SITE_BASE || undefined;
const siteUrlSlash = siteUrl ? (siteUrl.endsWith('/') ? siteUrl : `${siteUrl}/`) : undefined;

export default defineConfig({
  // Canonical tags and the sitemap exist only when the public URL is known.
  site: siteUrl,
  base: siteBase,
  trailingSlash: 'always',
  devToolbar: { enabled: false },
  markdown: { processor: unified({ gfm: true, rehypePlugins: [rehypeWholeWords, [rehypeBasePath, siteBase]] }) },
  vite: { server: { fs: { allow: ['..'] } } },
  integrations: [
    starlight({
      title: 'xqueue',
      description:
        'Fast, low-memory job queue, workflow engine, and pub/sub relay written in Rust.',
      logo: { dark: './src/assets/mark-dark.svg', light: './src/assets/mark-light.svg', alt: '' },
      customCss: [
        '@fontsource/inter/latin-400.css',
        '@fontsource/inter/latin-600.css',
        '@fontsource/ibm-plex-mono/latin-400.css',
        '@fontsource/ibm-plex-mono/latin-500.css',
        './src/styles/tokens.css',
        './src/styles/docs.css',
        './src/styles/home.css',
      ],
      components: {
        Hero: './src/components/home/Hero.astro',
        SocialIcons: './src/components/HeaderLinks.astro',
      },
      head: [
        { tag: 'meta', attrs: { name: 'theme-color', content: '#09090B' } },
        ...(siteUrlSlash
          ? [
              {
                tag: 'meta',
                attrs: { property: 'og:image', content: new URL('og.png', siteUrlSlash).href },
              },
            ]
          : []),
      ],
      plugins: [linksValidator()],
      sidebar: [
        { label: 'Start', items: ['quickstart', 'installation'] },
        { label: 'Build', items: ['queues', 'workers', 'flows-and-cron', 'workflows', 'relay'] },
        { label: 'Run', items: ['storage', 'configuration', 'cli', 'benchmarks'] },
        { label: 'Connect', items: ['sdks', 'mcp', 'protocol'] },
      ],
    }),
  ],
});
