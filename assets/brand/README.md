# kaf brand assets

The kaf mark is a geometric lowercase `k` followed by a chevron in the accent color.
All files are hand-made SVG (no fonts needed); PNGs are rendered from them with
`rsvg-convert`.

| File | Use |
|------|-----|
| `mark-dark.svg` | App icon: white k, periwinkle chevron on a navy tile |
| `mark-light.svg` | App icon for light backgrounds |
| `icon-{16..512}.png` | Rendered app icons (AppImage, desktop entries, favicons) |
| `wordmark-on-dark.svg` | "kaf" wordmark for dark backgrounds (README, GitHub dark mode) |
| `wordmark-on-light.svg` | "kaf" wordmark for light backgrounds |
| `social-preview.png` | GitHub social preview (1280×640; upload in repo settings) |

Colors (from `crates/kaf-design`): navy `#11162a`, background `#0f1115`, accent
`#7c9cff` (dark) / `#3556d6` (light), white.

Render PNGs: `rsvg-convert -w 256 mark-dark.svg -o icon-256.png`.
