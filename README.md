# gajae-way

**Agent to Employee. Do you even need a UI?**  
You hired an intern — you wouldn't build a custom Kanban dashboard just to talk to them. Drop **gajae-way** straight into **Slack, Discord, or Telegram** with plain-Markdown memory, isolated background `git worktree` lanes, and a portable runtime (`agy`, `gjc`, Claude Code, Codex).

<p align="center">
  <img src="assets/og-social.png" alt="gajae-way — Agent to Employee" width="760">
</p>

<p align="center">
  <a href="https://github.com/Yeachan-Heo/gajae-way/releases/latest"><img alt="Release" src="https://img.shields.io/github/v/release/Yeachan-Heo/gajae-way?color=ea533b"></a>
  <a href="https://github.com/Yeachan-Heo/gajae-way/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/Yeachan-Heo/gajae-way/actions/workflows/ci.yml/badge.svg"></a>
  <a href="LICENSE"><img alt="License: AGPL-3.0" src="https://img.shields.io/badge/license-AGPL--3.0-blue.svg"></a>
  <img alt="Runtime" src="https://img.shields.io/badge/runtime-TypeScript-3178C6?logo=typescript&logoColor=white">
</p>

<p align="center">
  <strong>English</strong> · <a href="README.ko.md">한국어</a>
</p>

<p align="center"><sub><em>gajae</em> (가재) means crayfish in Korean 🦞 — zero custom UI, 100% observable in team chat, and swap the AI runtime underneath without losing a byte of memory.</sub></p>

---

## Quick Start: the macOS app (1.0 beta)

On an Apple Silicon Mac with macOS 14 or later, one line installs the app and opens it:

```sh
curl -fsSL https://raw.githubusercontent.com/Yeachan-Heo/gajae-way/main/scripts/install-app.sh | sh
```

<table>
  <tr>
    <td width="50%" valign="top"><img src="docs/images/app-1-start.png" alt=""><br><b>1. Hire.</b> Press <b>가재 만들기</b>. The first gajae takes a few minutes, because its virtual machine is built once.</td>
    <td width="50%" valign="top"><img src="docs/images/app-2-ai.png" alt=""><br><b>2. Give it an AI.</b> Sign in to ChatGPT or Claude, or add your own API, then pick a model.</td>
  </tr>
  <tr>
    <td width="50%" valign="top"><img src="docs/images/app-3-slack.png" alt=""><br><b>3. Connect a messenger.</b> Follow the steps for Slack, Discord or Telegram. The app creates the Slack app for you.</td>
    <td width="50%" valign="top"><img src="docs/images/app-4-ready.png" alt=""><br><b>4. Say hello.</b> Send it a DM. <b>화면</b> opens its own desktop, where you can sign in to sites for it.</td>
  </tr>
</table>

Each gajae lives in its own Linux VM, and no folder of your Mac is shared with it. If you have the [Aside](https://aside.com) browser, a gajae can use it with your logins; turn that off under **브라우저** when others talk to the gajae.

> **This is a beta.** The window is in Korean for now. Gajaes do not start by themselves after the Mac restarts, and macOS may ask for keychain access after an update. Run the same line again to update. More in the [Deployment Guide](docs/deployment.md#fleet-one-isolated-machine-per-gajae).

<details>
<summary>Choose a version, or install from source</summary>

```sh
curl -fsSL https://raw.githubusercontent.com/Yeachan-Heo/gajae-way/main/scripts/install-app.sh | GAJAE_APP_VERSION=v1.0.0-beta.1 sh
```

From a checkout, with Bun and the Xcode Command Line Tools:

```sh
bun install && sh scripts/build-macos-app.sh
GAJAE_APP_URL="file://$PWD/dist/Gajae-macos-arm64.zip" sh scripts/install-app.sh
```

An app built from an unreleased version cannot prepare new gajaes, because they install the release with the app's version.

</details>

## Quick Start: the command line

Two commands — no Bun, Docker, Redis, or Postgres required (macOS Apple Silicon, Linux x64/arm64):

```sh
# 1. Install all 6 standalone binaries into ~/.local/bin
curl -fsSL https://raw.githubusercontent.com/Yeachan-Heo/gajae-way/main/scripts/install.sh | sh

# 2. 1-click Slack App Manifest setup + repo auto-scan (`spawn`) + start broker/daemon/adapter
$HOME/.local/bin/gajaeway up --engine agy --open
```

Make sure Antigravity CLI (`agy` ≥ 1.6.0) is installed and signed in (`agy models`). On a fresh home, `$HOME/.local/bin/gajaeway up --engine agy --open` opens Slack's **1-click App Manifest** page, scans your local repos to draft `SOUL.md` / `USER.md` / `AGENTS.md`, starts the broker, gateway daemon, and chat adapters in the background, and waits until the stack is healthy.

To try the 1.0 beta here, put the version in front of `sh` in the first command: `| GAJAEWAY_VERSION=v1.0.0-beta.1 sh`.

**Connect your tools** — GitHub and Google Workspace (Gmail, Calendar, Drive, Docs, Sheets, Tasks) are built in since the 1.0 beta:

```sh
gajaeway connect github
gajaeway connect google
gajaeway connect status
```

Each command installs the official CLI (`gh`, `gws`) if needed and opens its login. See [Built-in integrations](docs/deployment.md#built-in-integrations-github-and-google-workspace).

> **Existing configuration:** `gajaeway up` forwards setup flags (`--engine`, `--adapters`, `--owner`, `--discord-app-id`, `--from-env`, `--open`) to setup only when `$GAJAEWAY_HOME/config.json` is missing; with an existing configuration those flags are ignored. To change the configuration, run `gajaeway setup --engine agy --open` first, then `gajaeway up` to start or reconcile the stack.

<details>
<summary>Other install &amp; setup paths (manual tarball, zero-portal OAuth relay, GJC runtime, source build, 3-terminal debug)</summary>

- **Manual release tarball:**
  ```sh
  mkdir -p ~/gajaeway-bin && cd ~/gajaeway-bin
  curl -fsSL https://github.com/Yeachan-Heo/gajae-way/releases/latest/download/gajaeway-darwin-arm64.tar.gz | tar -xz
  ```
- **Zero-portal OAuth against a hosted relay:**
  ```sh
  gajaeway connect slack --engine agy --relay-url https://<your-relay>
  gajaeway up
  ```
- **GJC Runtime (`gjc`):** Requires an authenticated `~/.gjc/agent` profile and source checkout (`Bun >= 1.4.0`):
  ```sh
  git clone https://github.com/Yeachan-Heo/gajae-way.git && cd gajae-way
  bun install && bun run build
  export GAJAEWAY_HOME="$HOME/.gajaeway"
  bun -e 'import { installPinnedGjc } from "./packages/cli/src/gjc-install.ts"; const { gjc } = await Bun.file("packages/gateway/package.json").json(); await installPinnedGjc({ home: process.env.GAJAEWAY_HOME!, version: gjc.version });'
  ./dist/gajaeway setup && ./dist/gajaeway setup --broker-agent && ./dist/gajaeway up
  ```
- **Install persistent OS services (`launchd` / `systemd`):**
  ```sh
  gajaeway services install --bin-dir "$HOME/.local/bin"
  ```
- **Manual 3-terminal run (debugging):**
  ```sh
  GAJAEWAY_HOME="$HOME/.gajaeway" gajaeway-gateway broker
  GAJAEWAY_HOME="$HOME/.gajaeway" gajaeway-gateway daemon
  GAJAEWAY_HOME="$HOME/.gajaeway" gajaeway-slack   # or gajaeway-discord / gajaeway-telegram
  ```

</details>

> **Heads up:** Default `dmPolicy` is `allowlist` (pass your user ID during setup so DMs work). Group channels answer mentions/replies by default. Verify anytime with `gajaeway status`, test locally with `gajaeway chat`, or stop the stack with `gajaeway down`. See the [Deployment Guide](docs/deployment.md) for Discord (**Message Content Intent**) and Telegram steps.

> **Stopping the stack:** `gajaeway down` binds each verified PID to a Linux `pidfd` before sending signals so a reused PID can never be signaled. On platforms without `pidfd` (including macOS), `down` fails closed before stopping anything; use the installed `launchd`/service manager or stop the broker, daemon, and adapters manually there. A live gateway without an `up-pids.json` ledger is reported as unmanaged rather than silently treated as stopped.

<p align="center">
  <img src="assets/mascot-colors.png" alt="The gajae-way mascot in ten colours" width="760">
</p>

<p align="center"><sub><strong>What colour is your gajae?</strong> Setup picks one of ten at random as your new employee's profile picture. Discord and Telegram get it automatically; for Slack, setup shows you where to upload it.</sub></p>

---

## Why gajae-way

Most agents are built as passive personal assistants or flashy web Kanban dashboards. Real company work happens in noisy Slack and Discord channels — where five people talk at once, real tasks take ten minutes, and processes restart mid-turn.

```text
Slack / Discord / Telegram  (team channels, threads, DMs — zero custom UI)
            │
            ▼
┌────────────────────────────────────────────────────────────────────┐
│                        gajae-way gateway                           │
│  • Crash-safe SQLite turn ledger & delivery outbox                 │
│  • Multi-user burst serialization & silence-over-noise rules       │
│  • Background coding work lanes (--repo: isolated git worktrees)   │
│  • Plain-Markdown memory ($GAJAEWAY_HOME/memory) + cron monitors   │
└───────────────────────────────┬────────────────────────────────────┘
                                │  Pluggable SessionPort + BrokerAuthority
          ┌─────────────────────┼─────────────────────┐
          ▼                     ▼                     ▼
     GJC Runtime      Antigravity CLI (agy)    Claude Code / Codex
   (engine: "gjc")       (engine: "agy")       ("claude", "codex")
```

- **Zero custom UI — Slack & Discord native.** Message your AI teammate where dev, biz, and sales already work. Progress appears quietly as reaction-gradient presence on the message — never "Reading file..." spam.
- **Noisy team rooms → parallel `git worktree` lanes.** Chat stays responsive while real coding tasks run in background `work` lanes (`--repo` creates a managed isolated worktree; `--cwd` uses your checkout).
- **Memory you can `cat` and `git diff`.** Identity (`SOUL.md`, `USER.md`, `AGENTS.md`) and long-term memory (`$GAJAEWAY_HOME/memory`) are plain Markdown — 100% transparent, auditable, and zero vector-DB lock-in.
- **Portable runtime (`gjc` ↔ `agy` ↔ Claude Code ↔ Codex).** The employee's soul, memory, channels, and cron monitors belong to the gateway, not the CLI harness underneath.
- **Single binaries, zero infra stack.** One SQLite file, one Markdown folder, `launchd`/`systemd` — no Docker, Redis, or Postgres required.

> **Security note:** Conversation `origin` isolation separates chat context, not tenants. Every room shares the persona's workspace, memory, and host authority (`mention-open` is not a per-author allowlist). Use gajae-way with trusted participants or run separate deployments per trust domain.

---

## How It Compares

| | Personal DM bots | Web Kanban / UI agents | **gajae-way** |
|---|---|---|---|
| **Interface** | 1:1 personal DM | Separate web dashboard | **Team Slack, Discord & Telegram (zero custom UI)** |
| **Noisy multi-person rooms** | Overlapping turns & reply spam | Not chat-native | **Origin-isolated turns, burst serialization & silence rules** |
| **Background execution** | Blocks chat or bloats context | Isolated UI tasks, weak chat continuity | **Resident persona + isolated `git worktree` work lanes** |
| **Memory & audit** | Ephemeral or opaque DB | Vendor-hosted state | **Plain Markdown (`cat` / `git diff`) + self-audit monitors** |
| **Runtime portability** | Locked to one harness | Single-vendor SaaS | **Decoupled runtime (`agy`, `gjc`, Claude Code, Codex)** |
| **Operations** | Script stack / external DBs | Hosted only | **Standalone compiled binaries + SQLite** |

---

## Swap the Brain, Keep the Employee

Configure `agy` (or switch back to `gjc`) in `$GAJAEWAY_HOME/config.json` — your `workspace/`, `memory/`, monitors, and chat bindings stay intact:

```json
{
  "schemaVersion": 1,
  "engine": "agy",
  "model": "gemini-4-neon-high",
  "agy": {
    "serverMode": "attached",
    "transport": "per-turn",
    "sandbox": true
  }
}
```

Switch models live in any room with `/model set <model-id>` (or `/model clear` to revert).

<details>
<summary><strong>Operator details: offline <code>cutover</code>, crash-safe delivery window &amp; <code>/model clear</code> behavior</strong></summary>

- **Offline broker-authority `cutover`:** Stop the gateway (and disable auto-restart) first — `cutover` acquires the gateway's exclusive lease, creates an automatic DB backup + open-work export, and does not stop/restart the broker:
  ```sh
  GAJAEWAY_HOME="$HOME/.gajaeway" ./gajaeway-gateway cutover \
    --agent-dir "$HOME/.gajaeway/broker/agy"
  ```
  Restart the broker and gateway after `cutover` succeeds. Cutting over to GJC clears stored monitor model overrides incompatible with GJC and records the invalidated IDs/counts. See [Explicit broker-authority cutover](docs/runbooks/gajaeway-v1.md#explicit-broker-authority-cutover).
- **`agy.executable`:** Optional; must be an absolute path when set. When omitted, the gateway resolves `agy` from `AGY_EXECUTABLE`, `PATH`, or standard install locations.
- **Crash-safe delivery outbox:** Every reply is recorded in SQLite before send. After a crash, uncertain sends are reissued and visibly labeled as duplicates within the 24-hour delivery freshness window; expired rows appear in `gateway.status` and can be requeued with `gajaeway ops redeliver`.
- **`/model` commands:** Text commands accept `/model set <id>`, `/model <choice>`, `/model show`, and `/model clear`; Discord exposes native `/model show|set|clear` slash commands. Under `gjc`, `/model clear` requires a configured gateway default model; under `agy`, it resets to the AGY engine default.

</details>

---

## Make It Yours

Drop `SOUL.md`, `USER.md`, and `AGENTS.md` into `$GAJAEWAY_HOME/workspace`:
- **`SOUL.md`** & **`USER.md`** — read on every turn to define tone, role, team norms, and when to stay quiet.
- **`AGENTS.md`** — repository and operational rules.
- **Built-in ActionGuard floor** — every turn forbids destructive commands (`/` recursive delete, disk format, raw device writes, fork bombs, recursive deletion outside allowed roots) and routes coding work through `work.start`.
- **Chat commands & media** — `/new` (fresh room session), `/model set <id>`, `MEDIA:/abs/path` local file replies (allowlisted roots), and native PNG/JPEG vision input (up to 4 images, 20 MiB / 16 MP cap, 96 KiB prepared budget).

### Agent-to-Employee onboarding (`gajaeway spawn`)

`gajaeway spawn` scans primary git repositories read-only and drafts persona files under `$GAJAEWAY_HOME/workspace`:

```sh
./dist/gajaeway spawn --dry-run --lang en
./dist/gajaeway spawn --scan-dir ~/code --name Gajae
```

It never reads `.env` or secret files and never runs repository-local Git config such as `core.fsmonitor`; its Git probes are read-only with bounded time and output, and timeouts terminate the whole child process group. The workspace may be a symlink (for example a deployment pointing `workspace` at another checkout); `spawn` writes through the symlink but never chmods its target, and a dangling link fails with a clear `SetupError`. At most 12 repositories are selected by most recent commit after bounded discovery, and any truncation is reported in the output and `--json` result. Repository names, paths, branches, and GitHub slugs are kept exact in the in-memory profile, `--json`, and `spawn-plan.json` (JSON escaping only); commit subjects are omitted. Trusted persona markdown (`SOUL.md`, `USER.md`, `AGENTS.md`) includes a scanned repository value only when the exact value matches a conservative validator (ASCII letters, digits and `. _ / - @ +`, with a length bound), always as a code span in a section labelled as scanned data, not instructions; failing values are omitted with a note that the value is not safe to embed and that `gajaeway spawn --dry-run --json` shows current scan values; `spawn-plan.json` always holds the latest scan and is not loaded into the persona preamble. Human terminal output neutralises control characters. The owner name and email come only from global Git config (not repository-local config), are validated, and appear only in labelled scanned-data fields while instruction prose uses the neutral word owner; ordinary names (including `O'Brien`, spaces, hyphens, and Korean) are accepted, and invalid values fall back as before. An allowed owner name can still contain readable instruction-like words; it appears only as labelled scanned data and never in instruction prose. `--name` is validated with a `SetupError` rather than rewritten. Existing persona entries of any type (including empty files, symlinks, dangling links, directories, and FIFOs) are preserved without being opened unless `--force` is passed; non-force writes write and chmod a sibling temporary file and publish it atomically with a no-clobber hard link, so the final path never exists with incomplete content, a destination that appears concurrently is preserved, and two concurrent runs leave one intact winner with no temp files left behind. If the filesystem does not support hard links (`EPERM`, `ENOTSUP`, `EOPNOTSUPP`), spawn fails with a clear `SetupError` instead of falling back to a non-atomic write. `--force` replaces a file entry atomically via `rename()` and never writes through a symlink target; a directory destination is refused with a clear `SetupError` and left untouched. `spawn-plan.json` is always replaced atomically in the same way (a symlink entry is replaced, not followed; a FIFO is replaced without opening; a directory destination fails with a clear `SetupError`). `spawn` applies `0700` only to directories it creates and never chmods through a symlinked workspace or home; a dangling workspace symlink fails with a clear `SetupError`. Suggested monitors are suggestions only, not installed; each entry's `spec` is a valid `MonitorSpec` ready for `gajaeway monitors add --json '<spec>'` (local operator CLI). `backlog.watch` suggestions bind the exact repository with `canonicalRepository`, carry a concrete `instruction` naming the repository path and the `[SILENT]`-when-clean rule, use deterministic names unique even for same-basename repositories, and are skipped (and reported) when the path cannot be embedded safely; `memory-canonicalize` and `memory-audit` rely on the gateway's built-in maintenance guidance.

---

## Documentation

- [Deployment Guide](docs/deployment.md) — Slack, Discord, and Telegram setup, credentials, and `launchd`/`systemd` services
- [Memory Guide](docs/memory.md) — plain-Markdown memory axes, search, and canonicalization
- [Monitor Guide](docs/monitors.md) — cron schedules, event triggers, and quiet-when-healthy watchers
- [Architecture](docs/architecture.md) — NDJSON protocol, turn settlement, delivery ledger, and work lanes
- [Operator Runbook](docs/runbooks/gajaeway-v1.md) — backups, offline restore, and broker cutover

## Packages

| Package | Responsibility |
|---|---|
| [`@gajae-gateway/protocol`](packages/protocol) | Versioned NDJSON frames, capability negotiation, and canonical origins. |
| [`@gajae-gateway/sdk`](packages/sdk) | Client for the gateway's Unix-domain socket or stdio transport. |
| [`@gajae-gateway/cli`](packages/cli) | Owner & operator CLI (`setup`, `connect`, `status`, `chat`, `sessions`, `monitors`, `work`, `ops`, `services`). |
| [`@gajae-gateway/images`](packages/images) | Bounded image downloads, validation, and portable PNG/JPEG preparation. |
| `@gajae-gateway/gateway` | Daemon: config, SQLite state, turn engine, delivery outbox, memory, monitors, work lanes, and `gjc`/`agy` backends. |
| `@gajae-gateway/adapter-slack` | Slack Socket Mode & relay ingress, mrkdwn/file delivery, reaction-gradient presence, and missed-message recovery. |
| `@gajae-gateway/adapter-discord` | Discord ingress/delivery, typing hints, reaction-gradient presence, and voice/media support. |
| `@gajae-gateway/adapter-telegram` | Telegram ingress and HTML-rendered delivery with photo/document uploads. |
| `@gajae-gateway/relay` | Optional self-hostable Slack OAuth + WebSocket relay for zero-portal `gajaeway connect slack`. |
| `@gajae-gateway/admin` | Optional local operator web console (`gajaeway-admin serve`). |
| `@gajae-gateway/home` · `log` · `subsession` · `conformance` | Shared home leases, structured logging, runtime boundary, and protocol conformance tests. |

## Development

```sh
bun install
bun run build      # compiles all 6 standalone binaries under dist/
bun test packages  # runs the full package and conformance test suite
```

Production hosts run the compiled binaries under `dist/` (or GitHub Release tarballs), not the source checkout.

<details>
<summary><strong>Release engineering, Docker Compose helper, npm publishing &amp; CI/CD</strong></summary>

### Docker Compose: setup helper, not a complete runtime stack

The checked-in Compose file can build the image and run platform credential setup:

```sh
docker compose build setup
docker compose run --rm -it setup gajaeway setup
docker compose run --rm --no-deps -T setup gajaeway setup --status
```

It is not a ready-to-chat deployment: it has no broker service, private pinned-GJC installation, or broker-agent provisioning step. The image's `/usr/local/bin/gjc` does not replace the private executable required by the runtime. Model credentials must also be provisioned. Adapter services are profile-gated (`discord`, `slack`, `telegram`); setup writes their configuration but does not activate Compose profiles, so plain `docker compose up` starts no adapters. Use the local procedure above unless you supply the missing container orchestration.

### Publishing packages

`@gajae-gateway/protocol`, `@gajae-gateway/images`, `@gajae-gateway/sdk`, and `@gajae-gateway/cli` are npm-publishable under the `@gajae-gateway` scope. Each has a `build` step that bundles `src/` into ESM `dist/*.js` with Bun, emits `.d.ts` declarations with `tsc` (`emitDeclarationOnly`), and a `prepublishOnly` script that builds before publishing. Protocol, images, and SDK target Node; the CLI targets Bun and requires Bun at runtime. The published tarball includes `dist/` (resolved by `main` and the default export condition) and `src/` (resolved by the `bun` and `types` conditions; the `types` field points to source, not the generated declarations). Protocol has zero runtime dependencies; images depends on protocol, `image-size`, and `jimp`. Packing must go through Bun, not plain npm: `npm pack --dry-run` only lists a package's contents and does **not** rewrite dependencies — plain `npm pack`/`npm publish` of a package directory leaves `workspace:*` in the packed manifest, which a real npm consumer cannot resolve. `bun pm pack` rewrites each published package's `workspace:*` dependencies on protocol, images, and SDK to the exact versions being packed, producing a registry-valid manifest — the SDK install check is recorded in [`artifacts/ultragoal-npm-clean-install-verification.txt`](artifacts/ultragoal-npm-clean-install-verification.txt).

`scripts/release-packages.ts` releases packages in dependency order (`protocol` → `images` → `sdk` → `cli`): images and SDK depend on protocol, and CLI depends on SDK.

```sh
bun run release:dry-run   # builds each package, then `bun pm pack`s it into dist-packed/ — never touches the registry
bun run release:publish   # builds and packs each package, then `npm publish`es that tarball (add --tag <name> for a non-latest dist-tag)
```

Inspect `dist-packed/*.tgz` from a dry run before ever running `release:publish`. Bun takes the rewritten version from the workspace entries in `bun.lock`, which `bun install` does not refresh after a `package.json` version bump; the script refuses any tarball that pins a sibling package to a version other than the one being released, so bump those `bun.lock` entries together with the manifests. The upload itself uses the npm CLI because only npm supports trusted publishing. Each package's `publishConfig` sets public npm access for the scoped name.

A rerun after a partial failure skips packages whose exact version is already on the registry and applies the dist-tag to them instead (from `--tag`, then the packed `publishConfig.tag`, then npm's configured tag), so a resumed release converges on the same tags as a clean one. It skips a tag already pointing at that version, avoids overwriting a newer observed tag, and refuses to point `latest` at a prerelease unless `--tag` names the tag explicitly.

Because npm has no conditional dist-tag update, the script checks the live pointer before writes — re-reading it immediately before a non-channel tag is written — and, for `latest` and `next`, also checks the highest published version in that channel. The channel floor spans release lines: `next` follows the highest published prerelease even when published under another tag, and a channel tag below the floor is reconciled upward. `latest` uses the published version list as its floor; when a newer release already holds the tag, a fresh version is published under a scratch tag whose name is checked against the tag names read from the registry before publishing, so an operator tag already in that map is never moved or removed, and the scratch tag itself is removed only while it still points at that version. The `gajae-pending-<version>` tag names belong to the release script. A run that finds a newer stable version already published converges `latest` forward to it, and re-derives the channel tag from the published version list after writing. An explicitly promoted prerelease keeps `latest` unless a higher stable version is published or someone moves it by hand.

These checks and post-write reconciliation are best-effort, not an atomic no-rollback guarantee: an interrupted or failed reconciliation may leave a tag stale until a successful retry, and a re-read is detection, not a lock, so a writer that lands between the final read and the write stays invisible. The workflow serializes one class of writers itself: every branch dispatch that requests the same `npm_tag` is grouped as `release-publish-tag-<npm_tag>`, so two such dispatches from different refs cannot interleave a read and a write on that tag. Those runs queue behind each other, and GitHub keeps only the newest pending request in that group, so a third same-tag dispatch replaces the older pending one and that request has to be dispatched again.

Serialization therefore covers requested tags, not the channel tag (`latest` or `next`) that a tag push or an untagged dispatch derives from its checked-out versions. A tag push keeps its per-ref queue and never joins a requested-tag group, a dispatch without `npm_tag` gets a run-scoped group, and a dispatch run from a tag ref shares that tag's queue even when it requests one. Those runs can still interleave, so a concurrent release can move a channel tag backwards between a read and a write; they rely on the script instead, which orders writes forward-only, reconciles the channel floor after publishing, and re-observes an explicit tag immediately before its write, so a release that advanced it before that observation is never overwritten downward. Two unserialized dispatches that publish the same version can both pass the registry check, and the loser's `npm publish` fails loudly, which a rerun resumes and converges.

That run-scoped key is deliberate: manual dispatches on a branch that request no `npm_tag` each run as their own release instead of sharing one queue, because GitHub keeps a single pending run per concurrency group and drops the older one, so a group keyed by branch would silently skip a distinct requested release before its publish job ever started. Release tags must be lowercase: GitHub matches concurrency group names case-insensitively, so a case-variant tag is rejected before publishing, and the publishing job serializes reruns of the same tag. A dispatched `npm_tag` must not contain whitespace or start with `-`: the publishing queue keys on the value as written, while the resolver trims surrounding spaces, an interior newline would split the step-output line, and npm reads a leading dash as an option. Those spellings are rejected before they can publish a tag from a group they do not share with the canonical spelling. A local `release:publish` follows the same rules, and the post-write re-read fails a run whose tag ends up below the channel floor (which is at least the version it wrote), or whose tag cannot be read at all.

### CI/CD

[`ci.yml`](.github/workflows/ci.yml) covers pushes and PRs to `main`, `v*` tags, and daily runs. [`dev-ci.yml`](.github/workflows/dev-ci.yml) covers `dev` and feature PRs across macOS arm64, Linux x64, and Linux arm64. [`release.yml`](.github/workflows/release.yml) runs on `v*.*.*` tag pushes (or `workflow_dispatch`), verifies all 3 platforms, publishes the 4 npm packages via OIDC trusted publishing, builds the 6 standalone binaries per platform, and publishes the GitHub Release.

</details>

## Contact

Questions, partnerships or press: [contact@layofflabs.com](mailto:contact@layofflabs.com)

## License

Copyright (C) 2026 Yeachan Heo. Licensed under the [GNU Affero General Public License v3.0](LICENSE).

<sub>Brand artwork created for gajae-way — see <a href="assets/NOTICE.md">assets/NOTICE.md</a>.</sub>
