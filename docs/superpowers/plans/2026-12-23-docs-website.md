# xqueue Documentation Website Implementation Plan

> **For agentic workers:** This plan runs with parallel Orca workers, as the user asked. Task 1 is done first by the coordinator. Tasks 2-5 run at the same time, one worker and one worktree each. Task 6 integrates, Task 7 reviews. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the public `xqueue` documentation site: a home page and 14 short pages whose examples are proven to run.

**Architecture:** An Astro + Starlight static site in `website/`. Starlight provides search, sidebar, and theme switching; we add tokens, a small stylesheet, and a hand-made home. Every code sample is a real file, imported by the page with `?raw` and run by a test against a real broker.

**Tech Stack:** Astro 7.5, Starlight 0.43, starlight-links-validator 0.27, @fontsource Inter and IBM Plex Mono 5.3, Bun 1.5, Rust examples in the existing workspace.

**Spec:** `docs/superpowers/specs/2026-12-23-docs-website-design.md`

## Global Constraints

- Hand-written files in `website/` are `<= 300` lines. All CSS together is under 600 lines. Rust files stay `<= 300` lines.
- Only the seven logo colors: `#09090B`, `#FAFAFA`, `#E4E4E7`, `#27272A`, `#A1A1AA`, `#71717A`, `#1F1F23`. Text contrast is at least 4.5:1. No gradients, glows, or drop shadows.
- Inter 400/600, headings `-0.032em`; IBM Plex Mono 400/500. Latin subset, self-hosted.
- No client UI framework. Content stays readable without JavaScript. Motion respects `prefers-reduced-motion`.
- English copy. One sentence, one working example, one reference table, next links. 400 words of prose or fewer per page.
- Facts come from source code first, then `README.md` and `docs/*.md`. Never state a flag, option, default, or route without finding it in the source.
- `xqueue-client` is not on npm or crates.io. Never show `npm install xqueue-client`, `bun add xqueue-client`, or `cargo add xqueue-client`.
- Released binaries are Linux only. Label the install script "Linux"; macOS and Windows build from source.
- Do not edit existing `crates/**/src`, `sdk/**`, `docs/*.md`, `README.md`, or `.github/workflows/ci.yml`. If a sample exposes a product bug, report it; do not fix it here.
- Commits are local, on the branches named below. No push, pull request, deploy, or package publishing.

## Review Focus

1. **A macOS or Windows reader copies the Linux install command.** They should see the platform label and a link to the source build next to it. Test in Task 2.
2. **JavaScript is off or still loading.** All four home code samples are visible. Test in Task 2.
3. **Clipboard access is denied.** The command is selected and the button does not say "Copied". Test in Task 2.
4. **`SITE_URL` is unset or ends with a slash.** Unset gives no canonical tag and no sitemap; a trailing slash gives no double slash. Test in Task 5.
5. **README benchmark numbers change.** The site must not keep old ones silently. Test in Task 1.

## Parallel Layout

| Task | Runs | Branch | Owns (no one else edits these) |
| :--- | :--- | :--- | :--- |
| 1 Foundation | first, coordinator | `docs-website` | config, tokens, shared components, stubs, test harness |
| 2 Home | parallel | `docs-home` | `src/content/docs/index.mdx`, `src/components/home/`, `src/styles/home.css`, `src/lib/copy.ts`, `tests/home.test.ts` |
| 3 Start and Run pages | parallel | `docs-run` | 6 pages, their examples, `tests/run.test.ts` |
| 4 Build pages | parallel | `docs-build` | 5 pages, their examples, `order_saga.rs`, `tests/build.test.ts` |
| 5 Connect pages and delivery | parallel | `docs-connect` | 3 pages, their examples, `tests/connect.test.ts`, `tests/site-url.test.ts`, `website.yml`, `vercel.json`, `public/og.png` |
| 6 Integration | after 2-5, coordinator | `docs-website` | merges and fixes |
| 7 Review | last, fresh worker | read-only | findings only |

Workers 2-5 start together with `orca orchestration worker-start --worktree new-child --base-branch docs-website --name <branch> --agent claude`. Each spec contains the Global Constraints, the worker's task, and Task 1's Interfaces. Workers set `XQUEUE_BIN` and `XQUEUE_MCP_BIN` to the binaries built in Task 1, so nobody rebuilds the broker. Worker 4 also sets `CARGO_TARGET_DIR` to Task 1's `target/`.

---

### Task 1: Foundation

**Files:**
- Create: `website/{package.json,tsconfig.json,astro.config.mjs,ec.config.mjs}`, `website/public/favicon.svg`, `website/src/content.config.ts`
- Create: `website/src/data/{site.ts,benchmarks.json}`, `website/src/lib/{region.ts,version.ts}`, `website/src/components/Sample.astro`, `website/src/assets/{mark-dark.svg,mark-light.svg}`, `website/src/styles/{tokens.css,docs.css}`
- Create: 14 stub pages in `website/src/content/docs/`, plus a stub `index.mdx`
- Create: `website/examples/{quickstart.ts,quickstart.sh,http.sh}`, `crates/xqueue-client/examples/quickstart.rs`
- Test: `website/tests/{broker.ts,foundation.test.ts,quickstart.test.ts}`
- Modify: `.gitignore` (add `website/dist/`, `website/.astro/`, `website/.examples-tmp/`)

**Interfaces (used by Tasks 2-5):**
- Page slugs: `quickstart`, `installation`, `queues`, `workers`, `flows-and-cron`, `workflows`, `relay`, `storage`, `configuration`, `cli`, `benchmarks`, `sdks`, `mcp`, `protocol`. Links are written `/queues/`.
- Aliases: `@examples/*` is `website/examples/*`, `@crates/*` is `crates/*`, `@components/*` is `website/src/components/*`. `xqueue-client` resolves to `sdk/typescript/src/index.ts` through tsconfig `paths`, so no package is installed.
- `region(source: string, name = 'docs'): string` returns the dedented lines between `#region <name>` and `#endregion` comments (`//` or `#`). It throws if the region is missing or empty.
- `<Sample code={raw} lang="ts" title="queues.ts" />` applies `region` and renders Starlight's `Code`. Pages import with `import raw from '@examples/queues.ts?raw'`.
- `parseVersion(cargoToml: string): string` reads `[workspace.package] version` and throws if absent.
- `site: { version: string; repo: string; linuxInstall: string }` from `src/data/site.ts`.
- `benchmarks.json`: `{ environment: string; rows: { id: string; benchmark: string; result: string }[]; headline: { value: string; label: string; rowId: string }[] }`.
- `startBroker(env?: Record<string, string>): Promise<Broker>` with `Broker { tcpPort: number; httpPort: number; dir: string; stop(): Promise<void> }`. It uses free ports and a temporary data path.
- `runExample(file: string, broker: Broker): Promise<{ code: number; stdout: string; stderr: string }>`. It copies the sample to `website/.examples-tmp/`, replaces ports `6789` and `6790` with the broker's, puts `xqueue` on `PATH`, and sets `XQUEUE_TCP_PORT` and `XQUEUE_HTTP_PORT`. Samples therefore show the default ports.

- [ ] **Step 1:** Create the `docs-website` worktree from `main` (`133ea62`) with the superpowers:using-git-worktrees skill, and copy in the spec and this plan. Start `cargo build --bin xqueue --bin xqueue-mcp` in the background.
- [ ] **Step 2: Write the failing unit tests** in `foundation.test.ts`:

```ts
test('region returns dedented lines and rejects a missing region', () => {
  expect(region('a\n  // #region docs\n  x();\n  // #endregion\nb')).toBe('x();');
  expect(() => region('no markers')).toThrow('docs');
});
test('parseVersion reads the workspace version and rejects a missing one', () => {
  expect(parseVersion('[workspace.package]\nversion = "0.1.2"\n')).toBe('0.1.2');
  expect(() => parseVersion('[package]\nname = "x"')).toThrow();
});
test('benchmarks.json matches the README table exactly', () => {
  expect(benchmarks.rows.map((r) => [r.benchmark, r.result])).toEqual(readmeBenchmarkRows());
});
```

`readmeBenchmarkRows()` is a helper in the test file that parses the table under `## Benchmarks` in the root `README.md`.

- [ ] **Step 3:** Run `bun test tests/foundation.test.ts` in `website/`. Expected: FAIL, modules not found.
- [ ] **Step 4:** Create the project files and implement the interfaces until Step 3 passes. The sidebar has four groups (Start, Build, Run, Connect) in the spec's order, all expanded. `site` in `astro.config.mjs` is set only when `SITE_URL` is non-empty.
- [ ] **Step 5:** Write `tokens.css` (spec color table mapped to Starlight variables, both themes) and `docs.css` (type, underlined links, square-ended rules, sidebar current-page diamond, tables, callouts told apart by icon and label). `ec.config.mjs` uses grayscale themes for both modes.
- [ ] **Step 6: Write the failing quickstart tests.** Each starts one broker and runs one sample:

```ts
// quickstart.ts adds one job to "emails" and processes it, then exits.
expect(ts.code).toBe(0);  expect(ts.stdout).toContain('sent to user@example.com');
// quickstart.sh pushes with the CLI, then prints the queue counts.
expect(sh.code).toBe(0);  expect(sh.stdout).toContain('waiting');
// http.sh pushes, pulls, and acknowledges one job with curl.
expect(http.code).toBe(0); expect(http.stdout).toContain('"ok":true');
```

- [ ] **Step 7:** Write the three samples and `quickstart.rs` (same job as `quickstart.ts`, using `ClientTransport::connect_tcp`, `Queue`, `Worker::start`). Run `bun test`. Expected: PASS. Start a broker on port 6789 and run `cargo run -p xqueue-client --example quickstart`. Expected: `sent to user@example.com`, exit 0.
- [ ] **Step 8:** Run `bun run build`. Expected: 15 pages plus 404 built, no broken links. View one stub page in light and dark.
- [ ] **Step 9:** Commit on `docs-website`: `feat(website): scaffold docs site, theme, and tested examples`.

---

### Task 2: Home

**Files:**
- Create: `website/src/components/home/{Hero,RingDiagram,Metrics,CodeTabs,StoragePath}.astro`, `website/src/styles/home.css`, `website/src/lib/copy.ts`
- Modify: `website/src/content/docs/index.mdx`
- Test: `website/tests/home.test.ts`

**Interfaces:**
- Consumes: `site`, `benchmarks.headline`, `region`, `Sample`, and Task 1's four quickstart samples.
- Produces: `copyCommand(text: string, target: Node, env: { write(text: string): Promise<void>; select(target: Node): void }): Promise<'copied' | 'selected'>`.

- [ ] **Step 1: Write the failing tests.** The HTML tests read `dist/index.html` after a build:

```ts
test('copyCommand reports copied only when the clipboard accepted it', async () => {
  expect(await copyCommand('x', node, { write: async () => {}, select })).toBe('copied');
  expect(await copyCommand('x', node, { write: async () => { throw new Error('denied'); }, select })).toBe('selected');
  expect(select).toHaveBeenCalledTimes(1);
});
test('install command is labelled Linux and links to the source build', () => {
  expect(html).toContain('The job queue that idles at 27 MiB.');
  expect(installBlock).toContain('Linux');
  expect(installBlock).toContain('href="/installation/#build-from-source"');
});
test('all four code panels are visible without JavaScript', () => {
  expect(panels).toHaveLength(4);
  for (const panel of panels) expect(panel).not.toMatch(/\shidden[\s>=]/);
});
```

- [ ] **Step 2:** Run `bun run build && bun test tests/home.test.ts`. Expected: FAIL.
- [ ] **Step 3:** Build Hero, Metrics, CodeTabs, and StoragePath in the spec's order and copy. The script hides inactive panels after it loads and follows the ARIA tabs pattern (arrow keys, Home, End).
- [ ] **Step 4:** Build `RingDiagram.astro` from the logo geometry, so the mark and the diagram are the same shape:
  - Ring: radius 64, stroke 10. Bright arc `M -45.25 -45.25 A 64 64 0 1 1 -45.25 45.25`; the rest of the circle is the gray arc.
  - Tail: line from `(-26,-26)` to `(54,54)`, stroke 11, square ends.
  - Job path: `M -140 0 L -64 0 A 64 64 0 1 1 45.25 45.25 L 110 110`. Jobs are 10 px diamonds moved with CSS `offset-path`.
  - Labels: "waiting" at the gray arc, "active" on the bright arc, "completed" at the tail. Text alternative: "Jobs wait at the ring's opening, run around it, and leave completed through the tail."
  - With reduced motion, five diamonds rest at fixed points on the path.
- [ ] **Step 5:** Run the Step 2 command. Expected: PASS. Check 390, 768, and 1440 px in both themes; at 390 px `document.documentElement.scrollWidth` equals `clientWidth`.
- [ ] **Step 6:** Commit on `docs-home`: `feat(website): add home page`.

---

### Task 3: Start and Run pages

**Files:**
- Modify: `website/src/content/docs/{quickstart,installation,storage,configuration,cli,benchmarks}.mdx`
- Create: `website/examples/{storage.sh,configuration.sh,cli.sh}`
- Test: `website/tests/run.test.ts`

**Sources:** `install.sh`, `crates/xqueue-cli/src/args.rs`, `crates/xqueue-cli/src/{admin_cmds,client_cmds,backup_cmd,doctor}.rs`, `crates/xqueue-server/src/config/`, `docs/storage.md`, `README.md`.

- [ ] **Step 1: Write the failing tests:**

```ts
test('a job pushed to SQLite survives a broker restart', async () => {
  // storage.sh commands: start with SQLite, push "invoice", stop, start again, count
  expect(result.stdout).toContain('waiting after restart: 1');
});
test('a protected broker rejects a missing token and accepts a valid one', async () => {
  expect(result.stdout).toContain('without token: 401');
  expect(result.stdout).toContain('with token: 200');
});
test('cli.sh pushes, inspects, pauses, and resumes a queue', async () => {
  expect(result.code).toBe(0);
});
test('every documented CLI command exists', () => {
  for (const command of documentedCommands()) expect(helpFor(command).code).toBe(0);
});
```

`documentedCommands()` collects each `xqueue <command>` from the table in `cli.mdx`; `helpFor` runs `xqueue <command> --help`.

- [ ] **Step 2:** Run `bun test tests/run.test.ts`. Expected: FAIL.
- [ ] **Step 3:** Write the samples and the six pages. Page specifics:
  - **Quickstart:** start a broker, push, process, with `quickstart.sh` and `quickstart.ts`. State that the TypeScript client comes from the repository and link `/sdks/`.
  - **Installation:** headings "Linux", "systemd", "Build from source" (this exact heading; the home links to it), "Verify".
  - **Storage:** Memory, SQLite with S3 backup, PostgreSQL 17-19 HA; when to choose each; the variables that enable it.
  - **Configuration:** ports, sockets, auth tokens, TLS and `SIGHUP` reload, CORS, rate limits, with verified defaults.
  - **CLI:** one row per command, plus `top` and `doctor --deep`.
  - **Benchmarks:** the table rendered from `benchmarks.json`, the test machine, and how to run `benches/bench.ts`.
- [ ] **Step 4:** Run `bun test && bun run build`. Expected: PASS, no broken links.
- [ ] **Step 5:** Commit on `docs-run`: `docs(website): add start and run pages`.

---

### Task 4: Build pages

**Files:**
- Modify: `website/src/content/docs/{queues,workers,flows-and-cron,workflows,relay}.mdx`
- Create: `website/examples/{queues.ts,workers.ts,flows.ts,cron.sh,relay.ts}`, `crates/xqueue-workflow/examples/order_saga.rs`
- Test: `website/tests/build.test.ts`

**Sources:** `sdk/typescript/src/{queue,queue-groups,queue-admin,worker-types,flow,relay,types}.ts`, `sdk/typescript/README.md`, `crates/xqueue-workflow/src/{dsl,engine}/`, `crates/xqueue-workflow/tests/workflow_tests.rs`, `docs/workflows-mcp.md`.

- [ ] **Step 1: Write the failing tests.** Each sample exits 0 and prints the lines shown:

| Sample | What it does | Expected stdout |
| :--- | :--- | :--- |
| `queues.ts` | adds a normal job, then an urgent one with higher priority, then processes both | `urgent` printed before `normal` |
| `workers.ts` | fails once, then succeeds through retry | `attempt 1 failed`, then `done on attempt 2` |
| `flows.ts` | parent reads the results of two children | `report built from 2 children` |
| `cron.sh` | adds a cron named `nightly`, lists it, deletes it | `nightly` |
| `relay.ts` | subscribes to `orders.*`, publishes `orders.created` | `orders.created paid` |

- [ ] **Step 2:** Run `bun test tests/build.test.ts`. Expected: FAIL.
- [ ] **Step 3:** Write the five samples and `order_saga.rs`: steps `reserve` and `charge`, where `charge` fails and `reserve` is compensated, on a temporary `SqliteWorkflowStore`. It asserts the rollback status and prints `compensated: reserve`.
- [ ] **Step 4:** Write the five pages. Required reference tables: job options (Queues), worker options with defaults (Workers), child-failure policies (Flows & Cron), the 12 nodes (Workflows), topic wildcard rules (Relay). Workers also covers stalls and the dead letter queue. Workflows states that the engine is Rust only.
- [ ] **Step 5:** Run `bun test && bun run build`, then `cargo run -p xqueue-workflow --example order_saga` and `cargo clippy -p xqueue-workflow --all-targets -- -D warnings`. Expected: PASS, `compensated: reserve`, no warnings.
- [ ] **Step 6:** Commit on `docs-build`: `docs(website): add build pages`.

---

### Task 5: Connect pages and delivery

**Files:**
- Modify: `website/src/content/docs/{sdks,mcp,protocol}.mdx`
- Create: `website/examples/{ping-frame.ts,mcp-config.json}`, `website/public/og.png`, `website/vercel.json`, `.github/workflows/website.yml`
- Test: `website/tests/connect.test.ts`, `website/tests/site-url.test.ts`

**Sources:** `sdk/typescript/README.md`, `crates/xqueue-client/src/lib.rs`, `crates/xqueue-mcp/src/`, `crates/xqueue-server/src/{http,tcp,tcp_dispatch}/`, `docs/protocol.md`, `docs/workflows-mcp.md`.

- [ ] **Step 1: Write the failing tests:**

```ts
test('ping-frame.ts speaks the wire protocol without the SDK', async () => {
  // 4-byte big-endian length, then MessagePack {"cmd":"Ping"}
  expect(result.stdout).toContain('pong');
});
test('the documented MCP command starts a server that lists its tools', async () => {
  // spawn xqueue-mcp as in mcp-config.json, send initialize then tools/list
  expect(tools.length).toBeGreaterThan(0);
  expect(mcpPage).toContain(`${tools.length} tools`);
});
test('without SITE_URL there is no canonical tag and no sitemap', () => {
  expect(html).not.toContain('rel="canonical"');
  expect(existsSync(join(out, 'sitemap-index.xml'))).toBe(false);
});
test('a trailing slash in SITE_URL does not produce a double slash', () => {
  expect(html).toContain('<link rel="canonical" href="https://docs.example.test/queues/"');
});
```

The last two build into temporary output directories, with `SITE_URL` unset and set to `https://docs.example.test/`.

- [ ] **Step 2:** Run both test files. Expected: FAIL.
- [ ] **Step 3:** Write the samples and pages. SDKs shows how to use each client from the repository and compares TypeScript with Rust. MCP covers stdio, Streamable HTTP, profiles, and the confirmation guard. Protocol covers framing, `Hello`, the most used HTTP routes, SSE, and WebSocket, and links to the source for the full list.
- [ ] **Step 4:** Create `og.png` (1200x630, logo mark and home headline, logo colors) and `vercel.json` (static output `dist`, trailing slashes).
- [ ] **Step 5:** Create `website.yml`, triggered by changes in `website/`, `sdk/typescript/`, or `crates/`. It builds both binaries, runs `bun install --frozen-lockfile`, `bun run build`, and `bun test`, runs both Rust examples against a broker on 6789, and checks the line limits.
- [ ] **Step 6:** Run `bun test && bun run build`. Expected: PASS.
- [ ] **Step 7:** Commit on `docs-connect`: `docs(website): add connect pages, CI, and deploy config`.

---

### Task 6: Integration

- [ ] **Step 1:** Merge `docs-home`, `docs-run`, `docs-build`, and `docs-connect` into `docs-website`. The file lists do not overlap, so a conflict means a worker left its scope: inspect it before resolving.
- [ ] **Step 2:** Run the full gate from the repository root. Expected: all pass and both line checks print nothing.

```bash
(cd website && bun install --frozen-lockfile && bun run build && bun test)
cargo clippy --workspace --all-targets -- -D warnings
find crates -name '*.rs' -print0 | xargs -0 wc -l | awk '$2 != "total" && $1 > 300'
find website -type f \( -name '*.ts' -o -name '*.astro' -o -name '*.mdx' -o -name '*.css' -o -name '*.mjs' \) -not -path '*/node_modules/*' -not -path '*/dist/*' -not -path '*/.astro/*' -print0 | xargs -0 wc -l | awk '$2 != "total" && $1 > 300'
cat website/src/styles/*.css | wc -l   # under 600
grep -rnE '(npm install|bun add|cargo add) xqueue-client' website/src && exit 1 || true
```

- [ ] **Step 3:** Review in the browser at 390, 768, and 1440 px, light and dark: home, Quickstart, Queues, and Benchmarks. Check keyboard-only use, reduced motion, search for "retry", and no sideways scroll.
- [ ] **Step 4:** Read all 14 pages in order for one voice, no repeated explanations, and the 400-word limit. Fix and commit: `docs(website): integrate and polish`.

---

### Task 7: Independent review

- [ ] **Step 1:** Start one fresh worker on `docs-website`, read-only, with the spec, this plan, and the Review Focus list. It checks claims on the pages against the source and reports findings by severity.
- [ ] **Step 2:** Fix confirmed findings, rerun the Task 6 gate, and commit.
- [ ] **Step 3:** Give the user the local preview command, screenshots, and the open choices: domain, Vercel deploy, publishing `xqueue-client`, and macOS and Windows release binaries. Merge, push, and deploy only when the user asks.
