# Logo

The Thunders BigData System logo and its variants.

## Files

| File                          | Format | Size      | Purpose                                            |
|-------------------------------|--------|-----------|----------------------------------------------------|
| `logo.svg`                    | SVG    | 1280×320  | Master horizontal lockup (color on transparent)   |
| `logo.png`                    | PNG    | 1024×1024 | Raster app-icon mark for non-SVG contexts          |
| `logo.webp`                   | WEBP   | 1024×1024 | Same as PNG, smaller for web                       |
| `logo-dark.svg`               | SVG    | 1280×320  | Lockup with **white** wordmark for dark backgrounds |
| `logo-light.svg`              | SVG    | 1280×320  | Lockup with **navy** wordmark for light backgrounds |
| `logo-horizontal.svg`         | SVG    | 1280×320  | Icon left, wordmark right (default)                |
| `logo-vertical.svg`           | SVG    | 640×720   | Icon on top, wordmark below                        |
| `logo-icon.svg`               | SVG    | 512×512   | Mark only (no wordmark) — square app icon          |
| `logo-monochrome.svg`         | SVG    | 512×512   | Single-color mark (white bolt on navy)             |
| `logo-white.svg`              | SVG    | 1280×320  | All-white lockup for dark / photo backgrounds      |
| `logo-black.svg`              | SVG    | 1280×320  | All-black lockup for light / print backgrounds     |
| `favicon.svg`                 | SVG    | 64×64     | Modern SVG favicon                                 |
| `favicon.ico`                 | ICO    | multi     | Legacy favicon (16/32/48/64/128/256)               |
| `apple-touch-icon.png`        | PNG    | 180×180   | iOS home-screen icon                               |
| `android-chrome-192x192.png`  | PNG    | 192×192   | Android Chrome icon                                |
| `android-chrome-512x512.png`  | PNG    | 512×512   | Android Chrome icon (hi-res) / PWA icon            |

## When to use which

- **App header / navbar**: `logo-horizontal.svg` (light theme) or `logo-dark.svg` (dark theme).
- **Hero / login page dark background**: `logo-white.svg` or `logo-dark.svg`.
- **Email signatures / light print**: `logo-black.svg` or `logo-light.svg`.
- **Favicon**: declare both `favicon.svg` (modern) and `favicon.ico` (legacy) in `<head>`.
- **PWA manifest**: `android-chrome-192x192.png` and `android-chrome-512x512.png`.
- **iOS**: `apple-touch-icon.png` via `<link rel="apple-touch-icon" href="...">`.

## Clear space & sizing

- Maintain clear space equal to the height of the bolt on every side.
- Minimum display height for the horizontal lockup is **96px** (wordmark legible).
- Minimum display size for the icon-only mark is **24px**.
- Never recolor the bolt (must stay Lightning Yellow `#FFD700`) or the data
  cylinders (must stay Electric Blue `#00B4FF`) except in the monochrome /
  white / black variants.
