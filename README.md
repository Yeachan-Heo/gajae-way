# gajae-way

**Agent to Employee.**
Drop a work-first coding teammate into Slack, Discord, and Telegram — with plain-Markdown memory, crash-safe turns, and a portable agent backend.

<p align="center">
  <img src="assets/og-social.png" alt="gajae-way — Agent to Employee" width="760">
</p>

<p align="center">
  <a href="https://github.com/Yeachan-Heo/gajae-way/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/Yeachan-Heo/gajae-way/actions/workflows/ci.yml/badge.svg"></a>
  <a href="LICENSE"><img alt="License: AGPL-3.0" src="https://img.shields.io/badge/license-AGPL--3.0-blue.svg"></a>
  <img alt="Bun" src="https://img.shields.io/badge/bun-%3E%3D1.4.0-000000?logo=bun&logoColor=white">
  <img alt="Runtime" src="https://img.shields.io/badge/runtime-TypeScript-3178C6?logo=typescript&logoColor=white">
</p>

<p align="center">
  <strong>English</strong> · <a href="README.ko.md">한국어</a>
</p>

<p align="center"><sub><em>gajae</em> (가재) means crayfish/lobster in Korean 🦞 — turn any coding agent into a resident employee, and swap the runtime underneath without losing their memory or desk.</sub></p>

---

Most chat bots assume one polite user waiting for one reply. Real team chat is messy: five people talk at once, someone fires four follow-up messages mid-turn, real coding work takes ten minutes, and processes crash mid-reply.

**gajae-way** is the durable runtime built for that reality. Drop it into Slack, Discord, or Telegram where your team already works. It reads chaotic channels, knows when to stay quiet, runs real coding work in background git worktrees (`--repo` creates a managed isolated worktree; `--cwd` uses your existing checkout), remembers in plain Markdown, and runs on **pluggable agent backends** (`gjc` or Antigravity CLI `agy`) without locking your agent's identity to a single harness.

```text
Slack / Discord / Telegram  (multi-person channels, threads, DMs)
            │
            ▼
┌────────────────────────────────────────────────────────────────────┐
│                        gajae-way gateway                           │
│  • Durable SQLite turn ledger & crash-safe delivery outbox         │
│  • Conversation context isolation, burst handling & silence rules  │
│  • Background coding work lanes (--repo: isolated worktrees)       │
│  • Plain-Markdown memory ($GAJAEWAY_HOME/memory) + cron monitors   │
└───────────────────────────────┬────────────────────────────────────┘
                                │  Pluggable SessionPort + BrokerAuthority
          ┌─────────────────────┼─────────────────────┐
          ▼                     ▼                     ▼
     GJC Runtime      Antigravity CLI (agy)    Claude Code / Codex
   (engine: "gjc")       (engine: "agy")            (planned)
```

## Why gajae-way

- **Built for busy team chat, not 1:1 demos.** Every DM, channel, and thread gets its own `origin` (`platform/kind/conversationId`) with its own session and epoch, isolating conversation context — not tenants (see the warning below). Rapid-fire messages are serialized without race conditions, duplicate context is skipped, and opened channels let the agent choose **silence over noise**.
- **Work-first, never chat-blocked.** Conversational turns stay responsive while real coding tasks run in dedicated **background `work` lanes** with durable job, attempt, and report provenance. `gajaeway work start --repo` creates a managed isolated git worktree; `--cwd` uses the checkout you supply, so pass an already isolated worktree when isolation is needed. Working status appears quietly as **reaction-gradient presence** on the message — never "Reading file..." narration spam.
- **Memory you can `cat` and `git diff`.** Persona identity files (`SOUL.md`, `USER.md`, `AGENTS.md`) live in plain Markdown under `$GAJAEWAY_HOME/workspace`, and long-term memory lives under `$GAJAEWAY_HOME/memory` — no opaque vector store you have to blindly trust. Built-in **cron and event monitors** let the agent canonicalize and audit its own memory, watch PR backlogs, and speak up only when something actually needs attention.
- **Portable agent backend (`gjc` ↔ `agy`, with Claude Code & Codex planned).** Your employee's soul, memory, channels, monitors, and delivery ledger belong to the gateway — not the underlying CLI harness. Swap engines with `gajaeway-gateway cutover` and keep your resident teammate intact.
- **Crash-safe delivery, not hoped-for webhooks.** Every reply is recorded in SQLite before it goes out. After a crash, a send whose outcome was uncertain is reissued and *visibly labeled a duplicate* instead of quietly pretending nothing happened — but only within the 24-hour delivery freshness window. Rows that expire after a longer outage are reported by expired-delivery status (`gateway.status`), and an operator can requeue eligible rows with `gajaeway ops redeliver`.
- **Single binaries, zero infra stack.** `bun run build` emits 6 standalone executables. One SQLite database, one Markdown directory, `launchd`/`systemd` — no Docker, Redis, or Postgres required.

> **Warning: conversation isolation is not tenant isolation.** Origins separate conversation context, not tenants. Every room shares the persona's workspace, memory, and host authority. `mention-open` is not a per-author allowlist: any participant who can mention or reply to the bot can start a turn. Use gajae-way only with trusted participants, or run separate deployments for distinct trust domains.

## How it compares

| | Personal DM bots | Web coding agents | **gajae-way** |
|---|---|---|---|
| **Where it lives** | 1:1 personal DM | Separate web dashboard | **Team Slack, Discord & Telegram channels/threads** |
| **Multi-user chaos** | Overlapping turns & reply spam | Not chat-native | **Origin-isolated turns, burst serialization & silence rules** |
| **Coding work** | Blocks chat or fills context | Isolated tasks, weak chat continuity | **Chat persona + background git worktree `work` lanes** |
| **Memory** | Ephemeral or opaque vector DB | Task-scoped context | **Plain Markdown (`cat`/`grep`/`git`) + self-audit monitors** |
| **Backend portability** | Locked to one loop/harness | Single-vendor SaaS | **Pluggable runtime (`gjc`, `agy`; Claude Code & Codex planned)** |
| **Operations** | Script stack / external DBs | Hosted only | **Standalone compiled binaries + SQLite** |

## Portable Backend: Swap the Brain, Keep the Agent

Switching an existing agent from `gjc` to **Antigravity CLI (`agy` ≥ 1.6.0)** — or back — keeps its `workspace/` identity files, `memory/`, monitor definitions, and chat bindings intact. Monitor definitions persist, but a cutover to GJC clears stored monitor model overrides incompatible with GJC; `cutover` records the invalidated monitor IDs/counts and creates a pre-cutover backup, so a monitor's model configuration is not always preserved:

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

`agy.executable` is optional and must be an absolute path when set; when omitted, the gateway resolves `agy` from `AGY_EXECUTABLE`, `PATH`, or standard install locations.

```sh
# Offline broker-authority cutover (creates an automatic DB backup + open-work export).
# Stop the gateway first: the command acquires the gateway's exclusive lease.
GAJAEWAY_HOME="$HOME/.gajaeway" ./dist/gajaeway-gateway cutover \
  --agent-dir "$HOME/.gajaeway/broker/agy"
```

`cutover` is an offline procedure, not a live standalone switch: stop the gateway (and disable automatic restart) for the cutover window, because the command acquires the gateway's exclusive lease and fails while the gateway is running. It does not stop or restart the broker. Restart the broker and gateway against the configured target only after cutover succeeds. Follow [Explicit broker-authority cutover](docs/runbooks/gajaeway-v1.md#explicit-broker-authority-cutover) in the operator runbook.

Switch models live in any room with `/model set <model-id>` (or `/model clear` to return to the gateway default). Text commands also accept `/model <choice>` and `/model show`; on Discord, use the native slash commands `/model show`, `/model set <choice>` (required), and `/model clear`. Under `gjc`, `/model clear` requires a configured gateway default model to rebind and cannot clear the override without one; under `agy`, it clears the override to the AGY engine default.

## Quick Start

### 1. Build the standalone binaries

Requires **Bun ≥ 1.4.0**.

```sh
git clone https://github.com/Yeachan-Heo/gajae-way.git
cd gajae-way
bun install
bun run build   # compiles gateway, adapters, admin, and CLI into dist/
```

### 2. Configure your backend and chat platform

<details open>
<summary><strong>Option A: Antigravity CLI (<code>agy</code> ≥ 1.6.0)</strong></summary>

Ensure `agy` is installed and authenticated (`agy models`), run `gajaeway setup` (with 1-click Slack App Manifest via `--slack-manifest --open`, or zero-portal OAuth via `gajaeway connect slack --relay-url <URL>`), then set `"engine": "agy"` (and an optional `"model"`, e.g. `"gemini-4-neon-high"`) in `$GAJAEWAY_HOME/config.json`:

```sh
export GAJAEWAY_HOME="$HOME/.gajaeway"
./dist/gajaeway setup --engine agy --open
# Or zero-portal OAuth login against a hosted gajae-way relay:
# ./dist/gajaeway connect slack --engine agy --relay-url https://<your-relay>
./dist/gajaeway-gateway config check
```

</details>

<details>
<summary><strong>Option B: GJC Runtime (<code>gjc</code>)</strong></summary>

Requires an authenticated GJC profile at `~/.gjc/agent`. Install the private pinned GJC version declared in [`packages/gateway/package.json`](packages/gateway/package.json), run setup, and snapshot the broker agent profile:

```sh
export GAJAEWAY_HOME="$HOME/.gajaeway"
bun -e 'import { installPinnedGjc } from "./packages/cli/src/gjc-install.ts"; const { gjc } = await Bun.file("packages/gateway/package.json").json(); await installPinnedGjc({ home: process.env.GAJAEWAY_HOME!, version: gjc.version });'
./dist/gajaeway setup
./dist/gajaeway setup --broker-agent
./dist/gajaeway-gateway config check
```

</details>

> The default `dmPolicy` is `allowlist`: without owner/allowlist IDs, DMs are declined. Group channels require a mention or native reply unless explicitly configured as `open` or `mention-open`; `mention-open` is not a per-author allowlist. See the [Deployment Guide](docs/deployment.md) for Discord bot token steps (including **Message Content Intent**), Slack Socket Mode setup, and Telegram setup.

### 3. Start broker, gateway, and adapter

Run each component in its own terminal (or install persistent `launchd`/`systemd` definitions with `gajaeway services install --bin-dir <ABSOLUTE_DIR>` — see [Deployment Guide](docs/deployment.md)):

```sh
# Terminal 1: runtime broker (hosts agy server or gjc broker)
GAJAEWAY_HOME="$HOME/.gajaeway" ./dist/gajaeway-gateway broker

# Terminal 2: durable gateway daemon
GAJAEWAY_HOME="$HOME/.gajaeway" ./dist/gajaeway-gateway daemon

# Terminal 3: chat adapter (choose one or run multiple)
GAJAEWAY_HOME="$HOME/.gajaeway" ./dist/gajaeway-slack     # or gajaeway-discord / gajaeway-telegram

# Verify health or test locally over loopback
GAJAEWAY_HOME="$HOME/.gajaeway" ./dist/gajaeway status
GAJAEWAY_HOME="$HOME/.gajaeway" ./dist/gajaeway chat
```

## Make It Yours

Place `SOUL.md`, `USER.md`, and `AGENTS.md` in `$GAJAEWAY_HOME/workspace`:
- **`SOUL.md`** & **`USER.md`** — read on every turn to define identity, tone, team norms, and when to stay quiet.
- **`AGENTS.md`** — project/workspace operational rules.
- **Safety floor** — every turn carries non-configurable ActionGuard guidance forbidding destructive commands (recursive `/` removal, filesystem formatting, raw device writes, fork bombs, recursive deletion of `$HOME` or paths outside `$HOME`/`$GAJAEWAY_HOME`) and directing coding work through `work.start`; monitor script commands are checked before spawn.

Built-in chat behaviors & commands:
- `/new` — start a fresh session in this room without affecting other rooms.
- `/model set <model-id>` — override the model for this conversation on the fly (text commands also accept `/model <choice>` and `/model show`; Discord exposes native `/model show|set|clear` slash commands).
- **Presence** — Discord and Slack show reaction-gradient presence directly on the message being answered (plus native typing on Discord and `assistant.threads.setStatus` on Slack), staying active through mid-work updates without noisy status-message edits.
- **Files & images** — Replies can attach local files via standalone `MEDIA:/abs/path` directives (gated by workspace/allowlisted roots). Static PNG/JPEG attachments on Discord, Slack, and Telegram are prepared and forwarded as native vision model inputs (up to 4 images, 20 MiB / 16 MP source cap, 96 KiB prepared budget).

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
| [`@gajae-gateway/cli`](packages/cli) | Owner & operator CLI (`status`, `chat`, `sessions`, `monitors`, `work`, `ops`, `services`). |
| [`@gajae-gateway/images`](packages/images) | Bounded image downloads, validation, and portable PNG/JPEG preparation. |
| `@gajae-gateway/gateway` | Daemon: config, SQLite state, turn engine, delivery outbox, memory, monitors, work lanes, and `gjc`/`agy` backends. |
| `@gajae-gateway/adapter-slack` | Slack Socket Mode ingress, mrkdwn/file delivery, reaction-gradient presence, and missed-message recovery. |
| `@gajae-gateway/adapter-discord` | Discord ingress/delivery, typing hints, reaction-gradient presence, and voice/media support. |
| `@gajae-gateway/adapter-telegram` | Telegram ingress and HTML-rendered delivery with photo/document uploads. |
| `@gajae-gateway/admin` | Optional local operator web console (`gajaeway-admin serve`). |
| `@gajae-gateway/home` · `log` · `subsession` · `conformance` | Shared home leases, structured logging, runtime boundary, and protocol conformance tests. |

## Development

```sh
bun install
bun run build      # compiles all 6 standalone binaries under dist/
bun test packages  # runs the full package and conformance test suite
```

Production hosts run the compiled binaries under `dist/`, not the source checkout.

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

[`ci.yml`](.github/workflows/ci.yml) covers pushes and pull requests to `main`, `v*` tags, and a daily run. [`dev-ci.yml`](.github/workflows/dev-ci.yml) covers pushes to `dev` and pull requests targeting any branch except `main`, resolving stacked PRs against the current `dev` tip. Both run workflow checks, Biome, `tsc --noEmit`, `bun test packages/`, and the frozen-corpus benchmark gate across macOS arm64, Linux x64, and Linux arm64. A separate Linux x64 job validates Compose, builds its setup image, and exercises `setup --status`; it does not test a live broker-backed chat deployment. For pull requests, `dev-ci.yml` ends in a `Dev integration gate` check when the base is `dev` and an `Advisory stack snapshot` check otherwise.

[`release.yml`](.github/workflows/release.yml) runs on a `v*.*.*` tag push (or manually via `workflow_dispatch`, with an optional `npm_tag` input for a non-`latest` dist-tag). Its `verify` matrix runs Biome, `tsc --noEmit`, and package tests on the same three platforms, but omits the build workflow's benchmark and Docker checks. Only on green does it publish the four packages (`@gajae-gateway/protocol`, `@gajae-gateway/images`, `@gajae-gateway/sdk`, and `@gajae-gateway/cli`) in dependency order via `bun run release:publish`, build and archive the six standalone binaries for each platform, and, for a tag ref, create a GitHub release with the archives attached and auto-generated notes (a manual dispatch on a branch publishes but creates no release). The publish job uses npm trusted publishing (OIDC), not a token: it grants `id-token: write` and installs current npm on Node 24. Each package needs a matching GitHub Actions trusted publisher on npmjs.com for repository `Yeachan-Heo/gajae-way` and workflow `release.yml`, with "Allow npm dist-tag" enabled because the release applies dist-tags over the same OIDC connection; that registry-side configuration is not created by repository code. Configure the `@gajae-gateway/images` trusted publisher before its first release. npm >= 11.5.1 can exchange the job's OIDC token for a short-lived publish credential and attach provenance. No `NPM_TOKEN` secret is used. This workflow uses GitHub-hosted runners; renaming the workflow file requires updating the trusted publisher on all four packages.

</details>

## License

Copyright (C) 2026 Yeachan Heo. Licensed under the [GNU Affero General Public License v3.0](LICENSE).

<sub>Brand artwork created for gajae-way — see <a href="assets/NOTICE.md">assets/NOTICE.md</a>.</sub>
