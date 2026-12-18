# Icons

49 line icons in 8 categories, all 24×24 SVG with `stroke="currentColor"` and
`stroke-width="2"`. They inherit text color, so they theme automatically.

## Categories

| Folder            | Count | Examples                                   |
|-------------------|-------|--------------------------------------------|
| `navigation/`     | 6     | dashboard, home, menu, sidebar, search, settings |
| `data/`           | 7     | database, data-lake, data-warehouse, dataset, data-source, data-table, data-storage |
| `analytics/`      | 6     | chart, bar-chart, line-chart, pie-chart, statistics, report |
| `ai/`             | 6     | ai, brain, neural-network, machine-learning, model, prediction |
| `infrastructure/` | 6     | cloud, server, container, kubernetes, docker, network |
| `status/`         | 6     | success, error, warning, pending, online, offline |
| `actions/`        | 8     | add, edit, delete, download, upload, refresh, filter, export |
| `social/`         | 4     | github, linkedin, youtube, website         |

## Usage

```html
<img src="/assets/icons/actions/add.svg" alt="Add" width="20" height="20" />
```

For automatic theming, inline the SVG so `currentColor` resolves:

```jsx
import addIcon from '/assets/icons/actions/add.svg?raw';

<span style={{ color: '#00B4FF' }} dangerouslySetInnerHTML={{ __html: addIcon }} />
```

Or use an icon component that injects the SVG. With Tailwind:

```html
<svg class="w-5 h-5 text-blue-500"><!-- paste file contents --></svg>
```

## Conventions

- ViewBox `0 0 24 24`, square.
- `fill="none"`, `stroke="currentColor"`, `stroke-width="2"`.
- `stroke-linecap="round"`, `stroke-linejoin="round"`.
- Status icons (`status/online.svg`, `status/success.svg`) use `fill="currentColor"`
  for the solid indicator dot, in addition to the outline.
- No fixed colors inside the SVG — color is always inherited from `color:`.

## Adding a new icon

1. Create `<name>.svg` in the right subfolder.
2. Start from the wrapper in `/home/z/my-project/scripts/gen_icons.py`.
3. Use 2px strokes, round caps, `0 0 24 24` viewBox.
4. Run `python3 scripts/gen_icons.py` to regenerate (no-op for unchanged files).
