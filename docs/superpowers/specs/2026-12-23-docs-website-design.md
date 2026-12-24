# xqueue Documentation Website Design

## Intent & Goals

Give `xqueue` a public documentation site inspired by [bunqueue.dev](https://bunqueue.dev/), built on the same technology (Astro + Starlight), that is beautiful, simple, and concise.

- **Audience:** developers evaluating or integrating `xqueue`.
- **Success:** a new reader understands what `xqueue` is from the first screen, runs a first job from Quickstart, and finds any core concept in one short page.
- **Identity:** derived entirely from the `xqueue` logo (`assets/xqueue-logo.svg`, `assets/xqueue-logo-light.svg`).

Agreed with the user: scope A (home plus short pages), identity from the `xqueue` logo, and the design summarized here. Assumed and open to correction: English copy, `website/` as location, Vercel as target.

## Non-Goals

- No full reference of the 146 TCP commands, 90 HTTP routes, or 85 MCP tools. It can be generated later without restructuring the site.
- No simulators, academy, blog, changelog page, dashboard, or versioned docs.
- No UI framework (React, Vue, Svelte) on the client.
- No changes to existing `docs/*.md`, which stay the internal engineering docs.
- No publishing: deploying, buying or attaching a domain, and publishing `xqueue-client` to npm are separate decisions for the user.

## Approaches Considered

- **A (selected): Starlight with our own theme and a hand-made home.** Search, sidebar, theme switch, and accessibility come from Starlight. We write only tokens, a few overrides, and the home.
- **B (rejected): copy the bunqueue docs and rebrand.** Inherits about 9,000 lines of layered CSS and reads as a clone.
- **C (rejected): Astro without Starlight.** Full control, but search, navigation, and table of contents must be rebuilt.

## Structure

```text
website/
├── package.json, bun.lock, tsconfig.json, vercel.json
├── astro.config.mjs            # Starlight config, sidebar, link validator
├── ec.config.mjs               # Monochrome code theme (light and dark)
├── public/                     # favicon.svg, og.png (one static 1200x630 image)
├── examples/                   # Runnable .ts and .sh samples, imported by pages with ?raw
├── tests/                      # bun tests that run examples/ against a real broker
└── src/
    ├── assets/                 # Logo mark extracted from assets/xqueue-logo*.svg
    ├── components/home/        # Hero, RingDiagram, Metrics, CodeTabs, StoragePath
    ├── components/             # Header override only if Starlight options are not enough
    ├── content/docs/           # index.mdx + 14 pages
    ├── data/                   # site.ts (version, links), benchmarks.json
    └── styles/                 # tokens.css, docs.css, home.css
```

Rules:

- Every hand-written file in `website/` stays `<= 300` lines, matching the repository rule. All CSS together stays under 600 lines.
- `src/data/site.ts` reads the version from the root `Cargo.toml` at build time. If it cannot, the build fails; there is no placeholder version.
- `src/data/benchmarks.json` is the only source for performance numbers, used by both the home and the Benchmarks page. Values match `README.md`.
- Rust samples live as `crates/xqueue-client/examples/*.rs` and `crates/xqueue-workflow/examples/*.rs`, so `cargo clippy --workspace --all-targets` compiles them. Pages import them with `?raw`.
- `.gitignore` gains `website/dist/` and `website/.astro/`.

## Visual Identity

**Color.** Only the seven logo colors:

| Role | Dark | Light |
| :--- | :--- | :--- |
| Background | `#09090B` | `#FAFAFA` |
| Headings, primary button | `#FAFAFA` | `#09090B` |
| Body text | `#E4E4E7` | `#27272A` |
| Secondary text | `#A1A1AA` | `#71717A` |
| Lines and borders | `#27272A` | `#E4E4E7` |
| Raised surface | `#1F1F23` | `#FAFAFA` with border |
| Decorative strokes, never text | `#71717A` | `#A1A1AA` |

- All text meets a 4.5:1 contrast ratio. `#71717A` is not used for text on dark (about 4.1:1).
- Links are underlined, since color does not distinguish them.
- Callouts differ by icon and label, not by hue. Code highlighting uses shades and weight only.

**Type.** Inter (400, 600), headings at 600 with `-0.032em` tracking, the ratio used in the logo wordmark. IBM Plex Mono (400, 500) for code, commands, and numbers. Fonts are self-hosted, Latin subset.

**Signature: the ring.** The logo's ring-buffer monogram becomes the product diagram in the hero. Jobs enter through the gray arc (waiting), travel along the bright arc (active), and leave through the tail of the Q (completed). It is one inline SVG animated with CSS. With `prefers-reduced-motion` it is a static, still meaningful drawing. It has a text alternative.

**Detail.** The rotated square at the center of the logo's X marks the current page in the sidebar. Strokes use square ends, as in the logo. No gradients, glows, or drop shadows.

## Home

1. **Header:** mark and wordmark, search, Docs, GitHub, theme switch.
2. **Hero:** headline "The job queue that idles at 27 MiB.", one sentence ("Queue, workflows, and pub/sub relay in one Rust binary."), the install command with a copy button and its platform label, a Quickstart link, and the ring.
3. **Metrics:** 1,229,022 jobs/s bulk push; 0.067 ms p99 serial push; 26.67 MiB idle RAM; 11,566 jobs/s durable SQLite. A line states the test machine and links to Benchmarks.
4. **Code:** one task (push and process a job) in four tabs: TypeScript, Rust, HTTP, CLI. Tabs work with the keyboard.
5. **Storage:** Memory, SQLite WAL, PostgreSQL HA, each with one line on when to choose it and the environment variable that enables it.
6. **Footer:** Docs, GitHub, version, MIT license.

On narrow screens the ring sits below the hero text and the metrics become a 2x2 grid. Nothing scrolls sideways except long code lines.

## Pages

| Group | Page | Covers |
| :--- | :--- | :--- |
| Start | Quickstart | Start a broker, push a job, process it |
| Start | Installation | Linux installer, systemd, build from source |
| Build | Queues | Adding jobs, priority, delay, dedup, groups, rate limits |
| Build | Workers | Processing, concurrency, retries, backoff, stalls, DLQ |
| Build | Flows & Cron | Parent-child flows, scheduled jobs |
| Build | Workflows | Steps, compensation, pivot, signals (Rust) |
| Build | Relay | Topics, wildcards, publish and subscribe |
| Run | Storage | Memory, SQLite with S3 backup, PostgreSQL HA |
| Run | Configuration | Ports, auth tokens, TLS, CORS, rate limits, sockets |
| Run | CLI | Server, job, and queue commands, `top`, `doctor` |
| Run | Benchmarks | Full results table and test conditions |
| Connect | SDKs | TypeScript and Rust clients |
| Connect | MCP | Transports, client setup, profiles, confirmation guard |
| Connect | Protocol | TCP v3 framing and handshake, HTTP, SSE, WebSocket |

Each page has the same shape: one sentence on what it is, one working example, one reference table, and links to what comes next. Target length is 400 words or fewer of prose per page.

## Content Accuracy

Facts come from the source code first, then `README.md` and `docs/*.md`. Two gaps were found on 2026-12-23 and the site must reflect them:

- **`xqueue-client` is on neither npm nor crates.io.** The SDKs page shows installation from the repository. When a package is published, only that page and `site.ts` change.
- **Releases v0.1.0 to v0.1.2 ship Linux archives only.** The install script is presented as Linux only. macOS and Windows use the build from source.

## Failure Behavior

- A broken internal link, missing example file, or unreadable version fails the build.
- Without JavaScript, all content is readable: code tabs show every panel in sequence, and the install command can be selected by hand.
- If clipboard access is denied, the copy button selects the command text instead of claiming success.

## Verification

1. `bun run build` in `website/`, including `starlight-links-validator`.
2. `bun test` in `website/`: starts a real `xqueue` binary on free ports with a temporary data path, then runs every TypeScript, HTTP, and CLI example and checks its result. No mocks.
3. `cargo clippy --workspace --all-targets -- -D warnings` compiles the Rust examples. Each one is also run once.
4. Browser review at 390, 768, and 1440 px, in light and dark, with keyboard only and with reduced motion.
5. File length and total CSS limits.

A new workflow, `.github/workflows/website.yml`, runs steps 1, 2, and 5 when `website/`, `sdk/typescript/`, or `crates/` change. The existing `ci.yml` is not modified.

## Delivery

- Work happens in a separate worktree branched from `main`, because the main checkout has many uncommitted changes in `crates/`. Examples therefore target the released v0.1.2 behavior.
- `vercel.json` prepares a static deployment with `website/` as root directory. The canonical site URL comes from a `SITE_URL` variable, and sitemap and canonical tags are emitted only when it is set.
