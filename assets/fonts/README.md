# Fonts

Self-hosted web fonts in **woff2** format (smallest size, best browser support).
Sourced from Google Fonts.

## Families

| Family   | Weights                 | Files                                              |
|----------|-------------------------|----------------------------------------------------|
| Inter    | 400, 500, 600, 700      | `inter/Inter-{Regular,Medium,SemiBold,Bold}.woff2` |
| Roboto   | 400, 500, 700           | `roboto/Roboto-{Regular,Medium,Bold}.woff2`        |
| Poppins  | 400, 500, 600, 700      | `poppins/Poppins-{Regular,Medium,SemiBold,Bold}.woff2` |

## CSS

```css
@font-face {
  font-family: 'Inter';
  font-style: normal;
  font-weight: 400;
  font-display: swap;
  src: url('/assets/fonts/inter/Inter-Regular.woff2') format('woff2');
}
/* …repeat for each weight & family… */

:root {
  --font-sans: 'Inter', 'Roboto', system-ui, -apple-system, sans-serif;
  --font-display: 'Poppins', 'Inter', system-ui, sans-serif;
}

body { font-family: var(--font-sans); }
h1, h2, h3 { font-family: var(--font-display); }
```

## Why three families?

- **Inter** — default UI / body text (excellent legibility at small sizes).
- **Roboto** — fallback when Inter is unavailable (same metrics, familiar).
- **Poppins** — display / headlines (geometric, distinctive for marketing).

## License

All three families are released under the **SIL Open Font License 1.1**.
See https://scripts.sil.org/OFL for terms. The license permits free use,
modification, and redistribution.
