import { defineEcConfig } from '@astrojs/starlight/expressive-code';

/** Code is colored with shades and weight only, using the logo grays. */
function grayscale(name, type, { background, text, strong, quiet }) {
  return {
    name,
    type,
    colors: { 'editor.background': background, 'editor.foreground': text },
    settings: [
      { settings: { foreground: text, background } },
      {
        scope: ['keyword', 'storage', 'entity.name.function', 'support.function', 'entity.name.tag'],
        settings: { foreground: strong, fontStyle: 'bold' },
      },
      {
        scope: ['string', 'punctuation.definition.string', 'punctuation', 'keyword.operator'],
        settings: { foreground: quiet, fontStyle: '' },
      },
      { scope: ['comment'], settings: { foreground: quiet, fontStyle: 'italic' } },
    ],
  };
}

const line = ({ theme }) => (theme.type === 'dark' ? '#27272A' : '#E4E4E7');

export default defineEcConfig({
  themes: [
    grayscale('xqueue-dark', 'dark', {
      background: '#09090B',
      text: '#E4E4E7',
      strong: '#FAFAFA',
      quiet: '#A1A1AA',
    }),
    grayscale('xqueue-light', 'light', {
      background: '#FAFAFA',
      text: '#27272A',
      strong: '#09090B',
      quiet: '#71717A',
    }),
  ],
  // Our shades already pass 4.5:1; automatic adjustment would invent new colors.
  minSyntaxHighlightingColorContrast: 0,
  defaultProps: { overridesByLang: { 'bash,sh,shell,powershell': { frame: 'none' } } },
  styleOverrides: {
    borderRadius: '0',
    borderColor: line,
    codeFontFamily: 'var(--__sl-font-mono)',
    codeFontSize: '0.875rem',
    codeLineHeight: '1.7',
    codePaddingInline: '1.25rem',
    codePaddingBlock: '1rem',
    uiFontFamily: 'var(--__sl-font-mono)',
    frames: {
      frameBoxShadowCssValue: 'none',
      editorTabBarBackground: 'transparent',
      editorTabBarBorderBottomColor: line,
      editorActiveTabBackground: 'transparent',
      editorActiveTabIndicatorTopColor: 'transparent',
      editorActiveTabIndicatorBottomColor: ({ theme }) =>
        theme.type === 'dark' ? '#FAFAFA' : '#09090B',
    },
  },
});
