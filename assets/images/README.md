# Images

Raster backgrounds, banners, screenshots and thumbnails, plus SVG illustrations.

## Subfolders

| Folder           | Contents                                                     |
|------------------|--------------------------------------------------------------|
| `backgrounds/`   | Full-bleed page backgrounds (login, hero, dashboard, pattern)|
| `banners/`       | Marketing banners 1600×500 for landing-page hero sections   |
| `illustrations/` | Six 480×360 SVG illustrations for empty states & marketing   |
| `screenshots/`   | 1440×900 dashboard mockups for docs and demos               |
| `thumbnails/`    | 480×300 thumbnails for blog cards and video previews        |

## Palette used

All images share the brand palette: navy `#0A0E27`, electric blue `#00B4FF`,
deep blue `#0066FF`, lightning yellow `#FFD700`, amber `#FFB800`, slate
`#94A3B8`. See `../README.md` for the full token table.

## Re-rendering

The Python generators live in `/home/z/my-project/scripts/gen_images.py`.
Re-run after editing the palette constants at the top of the file:

```bash
python3 scripts/gen_images.py
```

## Notes

- PNGs are saved with `optimize=True`.
- The dashboard / analytics / pipeline / monitoring screenshots are mockups
  with realistic but synthetic data — do not treat numbers as real metrics.
- `pattern-bg.svg` is a seamless 200×200 tile; use as `background-image` with
  `background-repeat: repeat`.
