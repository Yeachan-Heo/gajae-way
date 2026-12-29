# gajae-way

**Put your GJC coding agent in Discord/Slack/Telegram: it answers, remembers, and runs real coding work from chat.**

<p align="center">
  <img src="assets/logo-horizontal.png" alt="gajae-way" width="640">
</p>

<p align="center"><sub>Mascot artwork is a derivative of <a href="https://github.com/Yeachan-Heo/gajae-code">gajae-code</a>'s branding — see <a href="assets/NOTICE.md">assets/NOTICE.md</a> for attribution.</sub></p>

<p align="center">
  <a href="https://github.com/Yeachan-Heo/gajae-way/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/Yeachan-Heo/gajae-way/actions/workflows/ci.yml/badge.svg"></a>
  <a href="LICENSE"><img alt="License: AGPL-3.0" src="https://img.shields.io/badge/license-AGPL--3.0-blue.svg"></a>
  <img alt="Bun" src="https://img.shields.io/badge/bun-%3E%3D1.4.0-000000?logo=bun&logoColor=white">
  <img alt="Runtime" src="https://img.shields.io/badge/runtime-TypeScript-3178C6?logo=typescript&logoColor=white">
</p>

<p align="center"><strong>Your AI shouldn't live in a browser tab. It should live in your DMs.</strong></p>

gajae-way is a runtime that turns an AI coding agent into a *resident persona* — one that sits in your Discord, Telegram, and Slack, remembers you in plain Markdown, wakes itself up on a schedule, and keeps every conversation in its own private head. No new place to check for ordinary conversation — you just talk to it where you already talk. An optional local `gajaeway-admin` console exists for the operator, not for everyday chat.

```text
Discord / Telegram / Slack ──> gajaeway gateway ──> your persona (gjc)
                              │
                    Markdown memory + scheduled/event monitors
```

Chat frontends are easy. What is hard is everything that happens when a real bot has to stay up for months: crashes mid-reply, two messages racing the same conversation, an agent that forgets who you are, an agent that confuses one room for another, an agent that answers a message you never sent. gajae-way is the boring, durable layer that handles those — so the persona on top can be interesting.

## Why this exists

- **One presence, many rooms — never one blur.** Every conversation is a validated origin (`platform/kind/conversationId`) with its own session and epoch. Your DM is not your team channel. `/new` rebinds *that* conversation and leaves the others untouched. This separates conversation context, not tenants: the persona shares its workspace, memory, and host permissions across rooms.
- **Memory you can read with `cat`.** Turns and monitor output land in `$GAJAEWAY_HOME/memory` as Markdown across a small set of canonical axes. It is your filesystem, your git history, your grep — not a vector blob you have to trust.
- **It acts without being asked.** Cron and event monitors give the persona its own turns, so it can canonicalize memory on a schedule or audit itself each morning while you sleep.
- **Delivery is ledgered, not hoped for.** Replies get a durable record before they go out. After a crash, a send whose outcome was uncertain is reissued and *visibly labeled a duplicate* instead of quietly pretending nothing happened.
- **It knows when to shut up.** A `dmPolicy`-accepted DM engages without needing a mention. Group traffic is mention-gated unless you explicitly open a channel — and an opened channel still lets the persona choose silence over noise.
- **Persona guidance and monitor checks.** Every persona turn carries non-configurable ActionGuard guidance forbidding unrecoverable commands (recursive removal of `/`, filesystem formatting, raw device writes, fork bombs) and recursive deletion of `$HOME` itself or absolute paths outside `$HOME` and `$GAJAEWAY_HOME`. It directs personas to use `work.start` instead of launching gjc sessions directly. The gateway does not intercept persona commands. It enforces these checks only on configured monitor script commands, refusing recognized session launches such as `gjc -p` and `gjc sdk session create` before spawn. It does not inspect script contents.
- **Standalone binaries, not a stack.** `bun run build` emits compiled executables. Production hosts run those under launchd/systemd; the source checkout stays on your laptop.

## What it feels like

- Send a DM that your `dmPolicy` accepts (`owner-only`, `allowlist`, or `open`) and talk normally. Your bot responds in that conversation's own ongoing context.
- In a group, it normally waits for a mention or a native reply to the bot. You can explicitly open a configured channel for normal conversation; author and audience policies still apply.
- Send `/new` when you want a fresh start in that conversation. It confirms that a fresh session has started.
- Discord shows reaction-gradient presence for gateway-engaged turns, including unmentioned turns in open channels, plus the platform's native typing indicator. Discord's `statusReactions` can select `static` or `off`. Slack shows reaction-gradient presence for accepted DMs and addressed group turns (including messages in an adapter-configured `open` channel), plus a native assistant status line (`<app> <status>`, via `assistant.threads.setStatus`) anchored to the reply thread root, or to the triggering message in a DM. The gradient uses phase markers, an advancing clock, and an effort digit (tool calls, falling back to output tokens) reacted directly onto the message it is answering — never a posted or edited status message. Presence stays up through mid-work messages while the turn keeps working, with stale-presence cleanup if progress stops.
- Replies are protected by a durable delivery record. After a crash, a send whose outcome was uncertain may be reissued; when it was, it is visibly labeled as a duplicate rather than silently pretending it was not.
- Discord replies can attach local files when the response contains a standalone `MEDIA:/absolute/path/to/file` line outside a code fence. Uploads are disabled unless `mediaDirectories` is configured in `$GAJAEWAY_HOME/adapter-discord.json`; files must resolve inside those directories. The adapter removes the directive from the visible text and sends the file natively with its caption; uploads are limited to 10 files and 25 MiB total per message.
- Slack and Telegram replies upload files through the gateway: each standalone `MEDIA:/absolute/path` line naming a file inside the persona workspace (or a configured `outboundFileRoots` directory) becomes its own durable delivery in the same thread or forum topic as the reply, at most 5 files of 50 MiB each per reply. Telegram sends JPEG/PNG/WebP images up to 10 MB as photos and everything else (including GIFs and photos Telegram refuses) as documents.
- Conversations and useful monitor output are captured under your own `$GAJAEWAY_HOME/memory` directory as readable Markdown, not hidden in a proprietary store.

Discord, Slack, and Telegram forward static PNG/JPEG attachments as native model image inputs. Images are resized and JPEG-compressed; fine text and other detail may be lost. Each message supports up to four images, with a 20 MiB source limit per image, a 16-megapixel limit, and a 96 KiB combined prepared-image budget. Other formats such as GIF and WebP remain attachment descriptions rather than native images, with captions and sibling files preserved. Unsafe downloads are rejected. A supported PNG/JPEG preparation failure never becomes a successful text-only turn: it is recorded in sanitized adapter diagnostics without posting into a conversation whose authorization is unknown. An already-admitted prompt that exceeds the SDK frame limit receives a visible failure notice. Prepared images and platform-neutral metadata are stored with their inbound message; historical markers contain no source URL, and native image data is included only for that message's current turn. Image understanding still requires a vision-capable model. Adapters require the gateway's `chat.images` capability; an older gateway rejects new adapters, including for text traffic, so upgrade the gateway first and verify this capability before updating adapters.

## Packages

The Bun workspace under `packages/` is divided by responsibility:

| Package | Responsibility |
|---|---|
| [`@gajae-gateway/protocol`](packages/protocol) | Versioned NDJSON frames, negotiation, verb/event catalogues, and canonical origins. |
| [`@gajae-gateway/sdk`](packages/sdk) | Client for the gateway's Unix-domain socket or stdio transport. |
| [`@gajae-gateway/cli`](packages/cli) | Owner commands over the gateway socket. |
| `@gajae-gateway/gateway` | Daemon: configuration, SQLite state, sessions, delivery, memory, monitors, and the `gjc` boundary. |
| `@gajae-gateway/adapter-discord` | Discord ingress and outbound delivery, including typing hints and the reaction-gradient presence. |
| `@gajae-gateway/adapter-telegram` | Telegram ingress and outbound delivery (Markdown sent as Telegram HTML, renderer adapted from GJC with local fixes). |
| `@gajae-gateway/adapter-slack` | Slack ingress over Socket Mode, mrkdwn and file delivery, reactions, reaction-gradient working presence, opt-in live replies, and missed-message recovery. |
| `@gajae-gateway/admin` | Local operator web console. |
| `@gajae-gateway/home` | Shared home layout and process ownership leases. |
| [`@gajae-gateway/images`](packages/images) | Bounded image downloads, validation, and portable PNG/JPEG preparation. |
| `@gajae-gateway/log` | Shared structured logging. |
| `@gajae-gateway/subsession` | GJC session boundary. |
| `@gajae-gateway/conformance` | Protocol conformance checks for CI/tests. |

`@gajae-gateway/protocol`, `@gajae-gateway/images`, `@gajae-gateway/sdk`, and `@gajae-gateway/cli` are npm-publishable as standalone packages — see [Publishing packages](#publishing-packages) below for the release workflow. The gateway, adapters, admin console, `home`, `log`, and `subsession` remain private application packages whose runtime code is bundled into the six binaries; `@gajae-gateway/conformance` remains private and CI/test-only.

For how memory, monitors, and the gateway work end to end, see [the documentation](docs/).

## Quick Start

**Local installation from source**

Requirements: Bun ≥1.4.0 and an authenticated GJC source profile at `~/.gjc/agent` (credentials and model configuration). The runtime uses the exact GJC version pinned in [`packages/gateway/package.json`](packages/gateway/package.json), currently 0.24.1, installed privately under `$GAJAEWAY_HOME/gjc`; a `gjc` on your PATH is not sufficient.

```sh
# Clone and enter the repository
git clone https://github.com/Yeachan-Heo/gajae-way.git
cd gajae-way

# Build the binaries
bun install
bun run build

export GAJAEWAY_HOME="$HOME/.gajaeway"

# Bootstrap the private, pinned GJC using the source checkout's installer
bun -e 'import { installPinnedGjc } from "./packages/cli/src/gjc-install.ts"; const { gjc } = await Bun.file("packages/gateway/package.json").json(); await installPinnedGjc({ home: process.env.GAJAEWAY_HOME!, version: gjc.version });'

# Validate platform credentials and write configuration (does not start services)
./dist/gajaeway setup

# Snapshot the authenticated source profile into the private broker agent directory
# Run this before starting the broker; --from DIR selects a different source profile
./dist/gajaeway setup --broker-agent

# Validate configuration before starting processes
./dist/gajaeway-gateway config check
```

Setup asks which adapters to configure and for your platform user ID(s). The default `dmPolicy` is `allowlist`: without any owner/allowlist IDs, all DMs are declined. Discord setup can infer the application owner — for a user-owned app it allows DMs from that owner; for a Team-owned app the members are authorized at runtime by the adapter instead, refreshed every 10 minutes so removing someone from the Team revokes their access without a restart (issue #862); Slack and Telegram users should supply their own IDs. Complete each platform's app installation and permissions before chatting.

Start the broker, gateway, and each configured adapter in separate terminals, in that order. Set the same `GAJAEWAY_HOME` in every terminal and run from the checkout:

```sh
# Terminal 1: keep the broker running
export GAJAEWAY_HOME="$HOME/.gajaeway"
./dist/gajaeway-gateway broker

# Terminal 2: keep the gateway running
export GAJAEWAY_HOME="$HOME/.gajaeway"
./dist/gajaeway-gateway daemon

# Terminal 3: choose the adapter you configured (or use another terminal for each)
export GAJAEWAY_HOME="$HOME/.gajaeway"
./dist/gajaeway-discord    # alternatives: ./dist/gajaeway-slack or ./dist/gajaeway-telegram

# Another terminal: inspect readiness, then test a DM from an allowed user
export GAJAEWAY_HOME="$HOME/.gajaeway"
./dist/gajaeway status
./dist/gajaeway ops cycle --json
```

There is no dispatchable `gajaeway up` command. For persistent deployment, `gajaeway services install --bin-dir DIR` writes launchd/systemd definitions; installation does not load or start them. `DIR` is the release directory — the binaries plus the `package.json` beside them that `update` installs — and must be absolute. Follow the service-manager instructions in the [Deployment Guide](docs/deployment.md).

**Docker Compose: setup helper, not a complete runtime stack**

The checked-in Compose file can build the image and run platform credential setup:

```sh
docker compose build setup
docker compose run --rm -it setup gajaeway setup
docker compose run --rm --no-deps -T setup gajaeway setup --status
```

It is not a ready-to-chat deployment: it has no broker service, private pinned-GJC installation, or broker-agent provisioning step. The image's `/usr/local/bin/gjc` does not replace the private executable required by the runtime. Model credentials must also be provisioned. Adapter services are profile-gated (`discord`, `slack`, `telegram`); setup writes their configuration but does not activate Compose profiles, so plain `docker compose up` starts no adapters. Use the local procedure above unless you supply the missing container orchestration.

### Agent-to-Employee onboarding (`gajaeway spawn`)

`gajaeway spawn` scans primary git repositories read-only and drafts persona files under `$GAJAEWAY_HOME/workspace`:

```sh
./dist/gajaeway spawn --dry-run --lang en
./dist/gajaeway spawn --scan-dir ~/code --name Gajae
```

It never reads `.env` or secret files and never runs repository-local Git config such as `core.fsmonitor`; its Git probes are read-only with bounded time and output, and timeouts terminate the whole child process group. At most 12 repositories are selected by most recent commit after bounded discovery, and any truncation is reported in the output and `--json` result. Repository names, paths, branches, and GitHub slugs are kept exact in the in-memory profile, `--json`, and `spawn-plan.json` (JSON escaping only); commit subjects are omitted. Trusted persona markdown (`SOUL.md`, `USER.md`, `AGENTS.md`) includes a scanned repository value only when the exact value matches a conservative validator (ASCII letters, digits and `. _ / - @ +`, with a length bound), always as a code span in a section labelled as scanned data, not instructions; failing values are omitted with a note that the value is not safe to embed and that `gajaeway spawn --dry-run --json` shows current scan values; `spawn-plan.json` always holds the latest scan and is not loaded into the persona preamble. Human terminal output neutralises control characters. The owner name and email come only from global Git config (not repository-local config), are validated, and appear only in labelled scanned-data fields while instruction prose uses the neutral word owner; ordinary names (including `O'Brien`, spaces, hyphens, and Korean) are accepted, and invalid values fall back as before. An allowed owner name can still contain readable instruction-like words; it appears only as labelled scanned data and never in instruction prose. `--name` is validated with a `SetupError` rather than rewritten. Existing persona files and symlinks (including dangling links and links to empty files) are preserved unless `--force` is passed; `--force` replaces the file entry atomically and never writes through a symlink target. Suggested monitors are suggestions only, not installed; each entry's `spec` is a valid `MonitorSpec` ready for `gajaeway monitors add --json '<spec>'` (local operator CLI). `backlog.watch` suggestions bind the exact repository with `canonicalRepository`, carry a concrete `instruction` naming the repository path and the `[SILENT]`-when-clean rule, use deterministic names unique even for same-basename repositories, and are skipped (and reported) when the path cannot be embedded safely; `memory-canonicalize` and `memory-audit` rely on the gateway's built-in maintenance guidance.

## Getting a Discord Bot Token

When you run `gajaeway setup` and select Discord, you'll see step-by-step guidance for getting your bot token:

1. Go to [Discord Developer Portal](https://discord.com/developers/applications)
2. Click **New Application**, name it (e.g., "My gajae-way agent")
3. Go to **Bot** → **Add Bot**
4. Under **TOKEN**, click **Reset Token** → **Yes, do it!**
5. Click **Copy** to copy your bot token
6. **Important**: Scroll down to **GATEWAY INTENTS** and enable **MESSAGE CONTENT INTENT** (lets the bot read messages, not just user names)
7. Click **Save Changes**
8. Paste the token when prompted

After validation, you'll receive a ready-to-click **invite link** that you can share with others or click yourself to add the bot to your Discord server. The link includes the required permissions automatically.

## Make it yours

Put `SOUL.md`, `AGENTS.md`, and `USER.md` in `$GAJAEWAY_HOME/workspace`. `SOUL.md` and `USER.md` are read for each turn. gjc discovers `AGENTS.md` when a session starts; a later edit or deletion supersedes that project-context copy on the next turn. The workspace is also your persona's working directory. Keep the home directory private: it contains configuration, the gateway database, your workspace, and memory.

- [Deployment guide](docs/deployment.md) — configuration, credentials, and service-manager setup
- [Memory guide](docs/memory.md) — readable memory and search
- [Monitor guide](docs/monitors.md) — scheduled and event-driven work
- [Architecture](docs/architecture.md) — protocol and reliability details
- [Operator runbook](docs/runbooks/gajaeway-v1.md) — recovery and troubleshooting

## Development

This repository is a Bun/TypeScript workspace.

```sh
bun install
bun run build     # compiles gateway, adapters, admin, and CLI into standalone binaries under dist/
bun test packages # runs the full package test suite
```

Production hosts run the compiled binaries, not this source checkout.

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

## License

Copyright (C) 2026 Yeachan Heo. Licensed under the [GNU Affero General Public License v3.0](LICENSE).
