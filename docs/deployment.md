# Deployment

## Quick Start

### Option 1: Docker Compose (recommended for first-time users)

The fastest way to get running: a one-command setup experience with persistent volumes and healthchecks.

```sh
# Clone the repository
git clone https://github.com/Yeachan-Heo/gajae-way.git
cd gajae-way

# Run interactive setup (choose Discord, Slack, or Telegram)
docker compose run --rm -it setup gajaeway setup

# Start the gateway and adapters
docker compose up
```

Then send your bot a DM and start chatting. For details on environment variables and configuration, see [Docker Compose](#docker-compose) below.

### Option 2: Local Installation (Bun)

If you prefer a local installation, build the binaries and use the one-command `up` workflow:

```sh
# Requirements: Bun ≥1.4.0, gjc ≥0.16.0 on PATH
git clone https://github.com/Yeachan-Heo/gajae-way.git
cd gajae-way

bun install
bun run build

# One-command onboarding and detached stack launch
GAJAEWAY_HOME=~/.gajaeway ./dist/gajaeway up
```

The `gajaeway up` command:
- Prompts for credentials if `config.json` doesn't exist, validates tokens against each platform API, and runs `spawn` when `workspace/SOUL.md` is missing
- Starts the broker, gateway daemon, and enabled adapters detached with logs under `$GAJAEWAY_HOME/logs/`, then waits for the gateway socket to report ready
- Tracks the detached stack in `up-pids.json` so `gajaeway down` can stop it; it is not a service manager and does not restart processes after a crash or reboot

For persistent supervision and start-at-boot behavior, stop any `up`-managed stack, write the launchd/systemd definitions with `gajaeway services install --bin-dir "$PWD/dist"` (the build writes `dist/package.json` beside the binaries; use `"$HOME/.local/bin"` for an installed release), and then load and enable those definitions with the OS service manager. `services install` only writes the definitions; it does not start them. On Linux, stop `up` with `gajaeway down`; on macOS `gajaeway down` fails closed because `pidfd` is unavailable, so stop the tracked broker, daemon, and adapters manually first.

```sh
# Linux: stop the up-managed stack (on macOS stop the tracked PIDs manually)
GAJAEWAY_HOME=~/.gajaeway ./dist/gajaeway down
GAJAEWAY_HOME=~/.gajaeway ./dist/gajaeway services install --bin-dir "$PWD/dist"
# Linux: load and enable the written user units
systemctl --user daemon-reload
systemctl --user enable --now gajaeway-broker.service gajaeway-gateway.service
# macOS: load the written LaunchAgents (repeat for enabled adapters/admin)
launchctl bootstrap "gui/$(id -u)" "$HOME/Library/LaunchAgents/dev.gajaeway.broker.plist"
launchctl bootstrap "gui/$(id -u)" "$HOME/Library/LaunchAgents/dev.gajaeway.gateway.plist"
```

After services are enabled, use the OS service manager (and `gajaeway ops restart-stack`) rather than `gajaeway up` against the same home. See [Service manager: leases and broker unit](#service-manager-leases-and-broker-unit) for ownership, lease, and restart behavior.

## Fleet: one isolated machine per gajae

`packages/fleet` issues, signs in, connects, stops, and deletes gajaes from one small window. Each gajae is its own machine: a Lima VM on a Mac, or a single-replica StatefulSet with its own volume on your own server or a Kubernetes cluster. One window manages all of these places at once. Both kinds run the same `provision.sh` and `bootstrap.sh`.

### macOS app (Apple Silicon, macOS 14+)

```sh
curl -fsSL https://raw.githubusercontent.com/Yeachan-Heo/gajae-way/main/scripts/install-app.sh | sh
```

This installs the app from the latest release and opens it; run it again to update. A release built with signing secrets (see below) also has `Gajae-macos-arm64.dmg`: open it and drag the app to Applications. Without them the app is signed ad hoc and only the installer works, because macOS blocks an ad-hoc signed app that was downloaded with a browser. From a checkout, `sh scripts/build-macos-app.sh` writes `dist/Gajae.app`, the zip, and the DMG. Lima is bundled. The first gajae also builds the base VM (`gajaebase`), so it takes longer than later ones, which are clones. Nothing from the Mac is mounted into a VM. Quitting the app leaves the VMs running; they do not start by themselves after the Mac restarts. Delete `gajaebase` with `limactl delete gajaebase` to pick up newer releases for gajaes issued afterwards; existing ones are unaffected. The app lists and deletes only the Lima VMs it recorded creating in `~/.gajaeway-fleet/ownership.json`; any other `gajae-*` VM is left alone and has to be managed with `limactl`.

#### Your own Aside browser

When the [Aside](https://aside.com) CLI is installed on the Mac, every running local gajae is connected to the Aside browser that is already open, without any setup. The app forwards one socket into each VM over ssh and starts `aside mcp` on the Mac for each connection. Claude, Codex, and agy get it as the `aside` MCP server; `gjc` uses its Aside browser mode through an `aside` command in the VM that offers only `repl` and `exec`. Cookies and profiles stay on the Mac.

This gives a gajae your logged-in browser, so anyone who can talk to that gajae can have it act on the web as you. Turn it off with **내 Aside → 끄기** in the window. The connection works only while the app and Aside are open. Gajaes on a server or a cluster are never connected.

### Your own server

Choose **서버 · 저장된 키 → 서버 · 클러스터 추가** and enter `user@host` (or `user@host:port`, or an ssh config alias). The app connects with this computer's ssh keys and installs a single-node [k3s](https://k3s.io) when the server has none. Its ssh host key must already be trusted: connect once with `ssh user@host`, check the printed fingerprint, and accept it before adding the server; the app refuses unknown or changed host keys. The server must run Linux, accept the key without a prompt, and give that user passwordless `sudo`. An existing k3s is used unchanged. k3s listens on port 6443 and other node ports, so keep everything except ssh closed in the server's firewall. Removing the server from the list leaves k3s and its gajaes running.

### Kubernetes

Choose **서버 · 저장된 키 → 서버 · 클러스터 추가**, then a context from this computer's kubeconfig. The app creates the `gajaes` namespace when it is missing and uses the cluster's default storage class. Releases publish the image as `ghcr.io/yeachan-heo/gajae:<version>`; enter another image for a cluster that pulls from its own registry (`docker build -t registry.example.com/gajae packages/fleet`).

The control plane runs on the operator's machine with that machine's kubeconfig and needs `create`, `get`, `list`, `watch`, `patch`, and `delete` on StatefulSets and their scale, `get` on Pods, `get` and `delete` on PersistentVolumeClaims, `create` on `pods/exec`, and `get` on the namespace (`create` if it is missing). Pods run as uid 1001 without capabilities, privilege escalation, or a service account token. Each gajae's volume is named per creation from its attempt marker, so a stale volume from an earlier attempt is never mounted. Deleting a gajae deletes that attempt's volume using the validated StatefulSet and volume uids as API-server delete preconditions, so a same-name replacement is never removed. The app records each StatefulSet's server-assigned uid, its volume's uid, and per-create attempt marker in `~/.gajaeway-fleet/ownership.json` (mode 0600), reconciles a provisional record left by an interrupted create when it next lists or manages the gajae, and only lists, inspects, connects to, or deletes a workload whose identity matches that record, so a matching StatefulSet created by another principal in a shared namespace is never treated as a fleet gajae. Still keep the `gajaes` namespace exclusive to the fleet where your cluster allows it. If `ownership.json` is lost or gajaes were created by an older build without an ownership record, the app treats them as unowned: it will not inspect, connect to, or delete them. Remove such workloads manually with kubectl, or recreate them from the app.

### Credentials

- **Engine logins** (`claude`, `codex`, `agy`, `gjc`) belong to one gajae. Signing in from the window runs the CLI's own login inside the gajae. Copying this computer's login is available for `claude`, `codex`, and `agy`; Claude and Codex rotate refresh tokens, so the copy and the original can sign each other out.
- **`gjc` and custom APIs**: a `gjc` gajae can use a custom API, a ChatGPT (Codex) login, a Claude login, or any mix of them; the **모델** button picks the default model among all connected ones, and `gjc` does not answer until one is chosen. A custom API is an address, a key, and a format: OpenAI-compatible chat completions, OpenAI Responses, or Anthropic-compatible. It is kept in the vault and registered as the `custom` provider, one per gajae. Inside the gajae the key is stored in `broker.env` and `secrets/custom-api-key`, both private to its user.
- **Chat tokens** (Slack, Discord, Telegram) are kept in the vault. Secrets go to the OS keychain; `~/.gajaeway-fleet/vault.json` lists only names. The window links to the prefilled Slack app manifest and builds the Discord invite link. Connecting sends the tokens over stdin, and `gajaeway setup` validates them against the platform before writing them inside the gajae. Removing a vault entry does not revoke tokens already placed in a gajae.

The server listens on `127.0.0.1` only, and every API call needs the random token from the launch URL.

### Releasing the app and image

A release tag builds `Gajae-macos-arm64.zip` and publishes the versioned multi-arch image before the GitHub release and app asset become public. After the first image is pushed, set the `gajae` package to public in its GitHub package settings, or clusters cannot pull it. For a Developer ID signed and notarized app, and the `Gajae-macos-arm64.dmg` that is released only with one, add the repository secrets `MACOS_CERTIFICATE_P12_BASE64`, `MACOS_CERTIFICATE_PASSWORD`, `APPLE_ID`, `APPLE_TEAM_ID`, and `APPLE_APP_PASSWORD`.

## Agent-to-Employee onboarding

`gajaeway spawn` scans primary git repositories read-only and writes starter `SOUL.md`, `USER.md`, `AGENTS.md`, and `spawn-plan.json` under `$GAJAEWAY_HOME/workspace`:

```sh
GAJAEWAY_HOME=~/.gajaeway ./dist/gajaeway spawn --dry-run --lang en
GAJAEWAY_HOME=~/.gajaeway ./dist/gajaeway spawn --scan-dir ~/code --name Gajae
```

It never reads `.env` or secret files and never runs repository-local Git config such as `core.fsmonitor`; Git probes are read-only with bounded time and output, and timeouts terminate the whole child process group. The workspace may be a symlink (for example a deployment pointing `workspace` at another checkout); `spawn` writes through the symlink but never chmods its target, and a dangling link fails with a clear `SetupError`. At most 12 repositories are selected by most recent commit after bounded discovery, and truncation is reported. Repository names, paths, branches, and GitHub slugs are kept exact in the in-memory profile, `--json`, and `spawn-plan.json` (JSON escaping only); commit subjects are omitted. Trusted persona markdown (`SOUL.md`, `USER.md`, `AGENTS.md`) includes a scanned repository value only when the exact value matches a conservative validator (ASCII letters, digits and `. _ / - @ +`, with a length bound), always as a code span in a section labelled as scanned data, not instructions; failing values are omitted with a note that the value is not safe to embed and that `gajaeway spawn --dry-run --json` shows current scan values; `spawn-plan.json` always holds the latest scan and is not loaded into the persona preamble. Human terminal output neutralises control characters. The owner name and email come only from global Git config (not repository-local config), are validated, and appear only in labelled scanned-data fields while instruction prose uses the neutral word owner; ordinary names (including `O'Brien`, spaces, hyphens, and Korean) are accepted, and invalid values fall back as before. An allowed owner name can still contain readable instruction-like words; it appears only as labelled scanned data and never in instruction prose. `--name` is validated with a `SetupError` rather than rewritten. Existing persona entries of any type (including empty files, symlinks, dangling links, directories, and FIFOs) are preserved without being opened unless `--force` is passed; non-force writes write and chmod a sibling temporary file and publish it atomically with a no-clobber hard link, so the final path never exists with incomplete content, a destination that appears concurrently is preserved, and two concurrent runs leave one intact winner with no temp files left behind. If the filesystem does not support hard links (`EPERM`, `ENOTSUP`, `EOPNOTSUPP`), spawn fails with a clear `SetupError` instead of falling back to a non-atomic write. `--force` replaces a file entry atomically via `rename()` and never writes through a symlink target; a directory destination is refused with a clear `SetupError` and left untouched. `spawn-plan.json` is always replaced atomically in the same way (a symlink entry is replaced, not followed; a FIFO is replaced without opening; a directory destination fails with a clear `SetupError`). `spawn` applies `0700` only to directories it creates and never chmods through a symlinked workspace or home; a dangling workspace symlink fails with a clear `SetupError`. Suggested monitors are suggestions only, not installed; each entry's `spec` is a valid `MonitorSpec` ready for `gajaeway monitors add --json '<spec>'` (local operator CLI). `backlog.watch` suggestions bind the exact repository with `canonicalRepository`, carry a concrete `instruction` naming the repository path and the `[SILENT]`-when-clean rule, use deterministic names unique even for same-basename repositories, and are skipped (and reported) when the path cannot be embedded safely; `memory-canonicalize` and `memory-audit` rely on the gateway's built-in maintenance guidance.

## Production unit

Production runs the compiled standalone binaries. Build them on a machine with Bun:

```sh
bun run build
```

The result is:

```text
dist/gajaeway-gateway
dist/gajaeway-discord
dist/gajaeway-telegram
dist/gajaeway-slack
dist/gajaeway-admin
dist/gajaeway
```

On macOS, `bun run build` finishes with `scripts/sign-dist.sh`, which re-signs every binary with a local code-signing identity if one is configured (identifiers: `dev.gajaeway.<gateway|slack|discord|telegram|admin|cli>`). Without macOS code signing, TCC grants (Documents, Desktop, Downloads, Full Disk Access) are pinned to one build's hash, so every rebuild re-prompts; with a stable identity a grant persists. The script reads the signing identity from `GAJAEWAY_CODESIGN_IDENTITY` or `~/.gajaeway/codesign-identity` (first line); if neither is set, ad-hoc signatures remain in place. On non-macOS hosts the script exits early, making it a safe no-op.

Each adapter binary runs in the foreground. Discord and Slack `--help` and `--version` return without connecting. Every adapter acquires its own non-blocking home lease (`adapter-discord`, `adapter-slack`, or `adapter-telegram`) and refuses a second owner for the same `$GAJAEWAY_HOME`; no PID file decides ownership.

The release gateway does not use an arbitrary executable found on `PATH`. It reads the exact GJC version from the package manifest beside the installed binaries; only a source run under Bun falls back to the build-time checkout's manifest, and a compiled release whose adjacent manifest is missing, unreadable, malformed, or pin-less refuses to boot instead of enforcing another manifest's pin. The current pin is `0.24.3`. When installing a release or running `gajaeway update --force`, the updater installs that version under `$GAJAEWAY_HOME/gjc/<version>/bin/gjc`, verifies its reported version, and atomically flips `$GAJAEWAY_HOME/gjc/current` to it. The previous version is retained for rollback. The binaries need no source checkout or Bun to run; installing/updating the pinned GJC package uses Bun on the update host.

The gateway's error contract is verified through GJC 0.24.x. Client preflight admits the package pin or newer, but this is not production runtime selection: the broker host requires exact equality with the package pin before spawning. A newer unverified minor raises `gjc_unverified_version`. Updating a host-global `gjc` does not upgrade the private runtime or an already-running broker. GJC 0.22.0 keeps a supervised foreground broker alive when idle; only detached autostart brokers reap themselves when abandoned. The gateway continues to use the public foreground command and owns shutdown through its service manager. The 0.24.3 pin includes durable session exit receipts; isolated contract checks establish compatibility, not a measured improvement to production broker latency.

GJC lifecycle hosts can detach into their own process groups (also in 0.18.12). Terminating the broker's group is not proof that every session host exited; Linux systemd adds a cgroup fence, while other supervisors need independent host-liveness evidence. Preserve the lifecycle ledger. In 0.19.0 and later, `lifecycle_legacy_history_ambiguous` is an explicit admission fence: retain the original operation, key, target and pending intent for operator reconciliation; never rotate the key or infer no effect from a stopped host or empty transcript.

The gateway and broker host pass `GJC_SDK_BROKER_AUTOSTART=0` to GJC child processes. GJC 0.18.9 and later honor this attach-only contract: a client that finds no live broker fails with `broker_unavailable` instead of spawning, retiring, or restarting one, and `gjc doctor` refuses broker restarts. The gateway refuses any GJC older than 0.18.9. The broker service additionally requires the exact release pin: a runtime whose version differs from the shipped `gjc.version` makes the broker host exit with `broker_host_version_mismatch running=… required=…`, while the gateway's own preflight accepts the pin or a newer minor. The broker service runs the public foreground command `gjc sdk broker run --agent-dir <gjc.agentDir>` as its child; the broker never detaches, a live incumbent makes it exit 1 without being touched, and its exit code propagates to the service manager.

## Upgrades

`gajaeway update` upgrades an installed binary release and serializes its installation with the `update` home lease:

```sh
gajaeway update --check                 # report only; touches nothing
gajaeway update                         # download, replace, and queue the stack restart
gajaeway update --no-restart            # replace binaries; restart later with ops restart-stack
gajaeway update --bin-dir /opt/gajaeway # when driving the update from elsewhere
```

The updater stages the platform release, backs up replaced binaries, reads the staged gateway package's GJC pin, installs and verifies that exact version in the private prefix, then installs service definitions. When a broker manifest exists and restart is enabled, it enables the broker unit on Linux and queues the restart supervisor. The supervisor restarts the broker, gateway, and connected services in order. `--force` reinstalls the current release and its pinned GJC version. `GAJAEWAY_UPDATE_REPO=owner/name` redirects release checks to a fork.

With `--no-restart`, stale service definitions for missing binaries are left alone so a healthy running process is not stopped during the staged update. The later `gajaeway ops restart-stack` stops and removes those stale services before restarting the installed stack.

A source checkout upgrades through `git`, `bun run build`, and `gajaeway services repair --bin-dir "$PWD/dist"` (the build writes `dist/package.json` beside the binaries); when running under Bun, pass `--bin-dir DIR` to update. The release update requires Bun to install the pinned GJC package.

### Gateway and adapter rollout for `chat.images`

For a staged rollout, install and restart the gateway before installing or restarting adapters that require `chat.images`. Verify that the gateway advertises `chat.images` in its negotiated capabilities; for Discord also verify `gateway.status.databaseIdentity`, then start the new adapters. Slack and Telegram require only `chat.images`; Discord requires both. An older gateway rejects a new adapter during negotiation before any messages are accepted, including text-only messages; there is intentionally no text-only fallback.

### macOS upgrade from 0.1.x to 0.2.0

When migrating the broker to its private GJC agent directory, keep the updated gateway stopped until provisioning and the authority cutover are complete:

```sh
export GAJAEWAY_HOME=/absolute/path/to/gajaeway-home
gajaeway update --no-restart
gajaeway setup --broker-agent
gajaeway-gateway migrate
gajaeway-gateway census
gajaeway-gateway cutover --agent-dir CANONICAL
gajaeway ops restart-stack
gajaeway ops restart-stack --status
```

Before census, stop the gateway service and disable managed startup for the entire cutover window; follow [Explicit broker-authority cutover](runbooks/gajaeway-v1.md#explicit-broker-authority-cutover) and retain its census and cutover evidence. The final restart loads a missing macOS LaunchAgent from its plist, including `dev.gajaeway.broker` once its provision manifest exists.

Check `schemaVersion` in the census report before cutover. This procedure requires the current schema 76; cutover refuses older databases. Schema 76 adds `broker_quarantine_lifts.execution_end_unproven` to record local-operator `acceptUnprovenExit` lifts of disowned or cutover-retired work lanes. Schema 75 is a marker-only compatibility fence for opt-in script monitor `trigger.preAuthorCheck` so schema-74 gateways refuse same-database rollback instead of silently submitting every script tick without pre-author skipping. Schema 74 adds nullable `authored_outputs.deliver` and backfills legacy rows from their pre-decision note rule so runtime paths use the stored decision. Schema 73 adds nullable `inbound_messages.history_json` for read-only joined-thread history snapshots. Schema 72 adds nullable `monitors.canonical_repository` for canonical `owner/repo` monitor scope. Schema 71 adds high-scale partial and covering indexes across sessions, inbox, outbox, context, work lanes, monitors, broker operations, and memory intents; Schema 70 adds append-only `broker_quarantine_lifts` provenance for audited operator lifts of work quarantines without rewriting `broker_quarantine`. Schema 69 records a durable adapter handoff fence on `deliveries` (`handed_off`) so a confirmed requester-answer replacement distinguishes never-handed-off deliveries (safe to supersede) from post-handoff expiry (ambiguous, possibly already visible in the channel). Schema 68 records human/bot provenance for conversation context rows. Schema 67 repairs retry-budget columns on base-stamped schema-65 databases. Schema 66 adds durable event-linked first-attempt bind failure observations (`monitor_first_attempt_bind_observations`) and their durable coverage start so census excludes pre-coverage events. Schema 65 retires pre-classification reaction rows and cuts over legacy `/monitor` Slack commands. Schema 64 applies retry budget generation markers to `monitor_events` and `monitor_failures` with legacy shutdown attribution on databases upgrading from schema 63. Schema 63 idempotently promotes eligible legacy reports on schema-62 databases and fences rollback. Schema 62 adds `requester_answers`, their unsettled work links, and delivery coordinator provenance. Schema 61 adds retry budget generation markers to `monitor_events` and `monitor_failures` so operator retries after shutdown cannot be credited to the prior dispatch budget. Schema 60 reconciles pre-fence pending work-lane reports against durable source provenance. Schema 57 is a marker-only compatibility fence so schema-55 gateways that do not record operator-retry provenance refuse startup. Schema 56 records monitor event admission origin and escalation epoch for failure escalation. Schema 55 adds a dedupe key to recall snippets so replayed late-answer callbacks stay idempotent. Run `gajaeway-gateway migrate` while the gateway is stopped before census and cutover. It requires the gateway lease and no restore journal, writes a validated `backups/pre-migrate-schema-*.db` backup, applies migrations without initializing or changing recorded broker authority, and verifies the recorded authority is unchanged. If census reports an older version, stop here, repeat `gajaeway-gateway migrate`, and repeat census. Do not start the gateway against the new private directory or manually alter the recorded authority.
Cutover exports pending queue tasks in `work.queued` and quarantines them by entry ID. Restart and limit changes cannot dispatch them. Review the task, workspace, model, and notification destination under the new authority. Remove the held entry with `work queue remove` and explicitly submit approved work with `work queue add` under a fresh lane name. Removing a FIFO head wakes eligible successors in that conversation.

## Home and configuration

`GAJAEWAY_HOME` selects the state directory; it defaults to `~/.gajaeway`. The gateway makes it private (`0700`). A typical layout is:

```text
$GAJAEWAY_HOME/
  config.json
  adapter-discord.json
  adapter-telegram.json
  adapter-slack.json
  adapters/discord/recovery-cursor.json
  broker.env                 # optional protected environment for the broker service
  adapters/slack/recovery-cursor.json  # Slack missed-message watermarks
  attachments/telegram/<chat>/  # inbound Telegram photos/files (owner-only, pruned after 7 days)
  gateway.sock
  gateway.db                 # live SQLite WAL/SHM sidecars may also be present
  gateway-restarts.json      # bounded recent process generations and exit causes (20 max)
  leases/
    gateway                   # permanent flock files; never unlink them
    broker
    update
    memory
    adapter-discord
    adapter-slack
    adapter-telegram
  broker/
    agent/                    # private pinned-GJC agent directory
    provision/
      manifest.json
      journal.json            # present while generation recovery is needed
      gen-*/                  # staged generation
      prev-*/                 # preserved generation
  gjc/
    current -> <version>
    <version>/bin/gjc
  backups/
    *.db
    *.open-work.json          # cutover evidence alongside its backup
    pre-restore-<id>/         # preserved database and sidecars
  restore.journal.json        # present while a restore is incomplete
  workspace/                 # SOUL.md, AGENTS.md, USER.md; GJC working directory
  memory/                    # Markdown files and private Git repository
  secrets/
    discord-token
    telegram-token
    slack-bot-token          # xoxb-…
    slack-app-token          # xapp-… (Socket Mode)
```

`restore.journal.json` and the broker provision journal are transient recovery records. A live database may have `gateway.db-wal` and `gateway.db-shm`; do not copy those files as a backup. The cutover export is written next to its `.db` backup.

Use `config.json` schema version 1. Every configured secret is a credential-file reference; a credential file may be referenced by only one configured credential.

Outbound secret redaction is always on and is configured only through the gateway's environment, never `config.json`: it indexes secret-named environment variables, `$GAJAEWAY_HOME/secrets/`, the gjc `agent.db` credentials, plus `GAJAEWAY_SECRET_GUARD_FILES` (colon-separated files or directories, e.g. Kubernetes secret mounts) and `GAJAEWAY_SECRET_GUARD_ENV` (comma-separated extra variable names). See the architecture notes for what is matched.

```json
{
  "schemaVersion": 1,
  "logVerbosity": "info",
  "socketPath": "/Users/me/gajaeway/gateway.sock",
  "dbPath": "/Users/me/gajaeway/gateway.db",
  "credentials": {
    "discord": { "credentialFile": "/Users/me/gajaeway/secrets/discord-token" },
    "telegram": { "credentialFile": "/Users/me/gajaeway/secrets/telegram-token" }
  },
  "channels": {
    "discord-channel-id": { "engagement": "open", "audience": "human-only" },
    "slack:C0123456789": { "engagement": "mention-open" }
  },
  "webhook": { "bind": "127.0.0.1", "port": 8080, "exposeNonLoopback": false },
  "watcherRoots": ["/Users/me/automations"],
  "scriptRoot": "/Users/me/automations",
  "stallTimeoutMs": 120000,
  "sessions": { "idleResetMs": 86400000 },
  "monitorCatchUp": { "maxSlots": 24, "maxAgeMs": 86400000 },
  "sqlite": { "journalMode": "WAL" }
}
```

`socketPath`, `dbPath`, `logVerbosity`, credentials, channels, webhook, watcher roots, script root, `monitorCatchUp`, `stallTimeoutMs`, `sessions`, and `sqlite` are optional. Socket and database paths default inside the home directory, `stallTimeoutMs` defaults to 120000 ms, and log verbosity defaults to `info`. `dbPath` must name a durable file: `:memory:` is rejected at config load (and by `config check`), because restore reconciliation identifies the database generation from the file itself and an in-memory database would lose the inbound dedupe ledger on every restart without an identity an adapter could notice.

`ownerTarget` is optional and restart-required: it names the owner conversation (a chat `OriginRef`, usually a Discord DM with `peerId`) that owner-only verbs (`/model`, `/restart`) and the DM policy treat as the owner's. To send owner reports to a channel instead, give the channel origin and name the owner explicitly with `owner`, a user id on that origin's platform; `owner` is valid only on a Discord, Telegram or Slack origin: `{"origin": {"platform": "discord", "kind": "channel", "conversationId": "…"}, "owner": "<user id>"}`. `owner` is rejected on a DM origin, whose `peerId` already is the owner, and on non-chat origins (`loopback`, `monitor`, `work`), which remain valid origin-only targets that configure no owner. Any configured `ownerTarget` replaces adapter-reported owners entirely; a channel `ownerTarget` without `owner` configures no owner, so owner-only verbs are refused (#901). When it is unset, the Discord adapter resolves the application's owners at login (`client.application.fetch()`: the `owner` user of a user-owned app; for a Team-owned application the team owner plus accepted members with an `admin` or `developer` role — `read_only` members are never owners) and reports them over its authenticated gateway hello; the gateway then treats those ids as owners for discord origins only. The adapter re-resolves that set every 10 minutes and after every reconnect and pushes changes over the live connection (`gateway.adapterOwners`), so removing a Team member (or a failed re-resolution, which clears the set) revokes owner access without an adapter restart (#862). An explicit `ownerTarget` fully replaces that application-owner set. If the lookup fails or resolves nobody, owner-only verbs stay closed for everyone outside loopback and the refusal names the fix (`set ownerTarget`); guild ownership is never authority. `gajaeway setup` does not persist application owners into `mentionAllowlist` — that list stays user-managed — and only ever allows DMs from the `owner` user of a user-owned app.

`sessions.idleResetMs` is an optional 60000–2592000000 ms idle window. When set, the 60-second sweep rotates a quiet non-loopback, non-monitor persona session like `/new`; it skips running turns and sessions already unbound after a previous rotation. Unlike `sessions.idleRetireMs`, which ends an idle host but preserves its session history, this deliberately starts the conversation's next turn with fresh context. `sessions.busyStallMs` (60000–86400000 ms, default 300000) bounds a pre-send busy wait on a host whose inspect activity stamp and saved transcript stop moving; past it the host is ended and the session resumed on a new host (#687). `sessions.unresolvedHoldMs` (60000–86400000 ms, default 600000) bounds how long one turn with unknown operation state on a dead host may hold its origin before it moves to a retired hold and newer messages continue on a fresh session (#686). When the broker's GJC runtime supports the session exit receipt operations (`session.exit_receipt` and `session.acknowledge_exit_receipt`), a durable receipt for the held turn's exact host incarnation is matched and acknowledged once the hold escalates, but it does not shorten the bound or replace current-host evidence (prompt submission is not fenced to the dispatch-time host incarnation); the pinned GJC 0.24.3 provides them, while releases through 0.23.4 do not and skip the receipt lookup. `sessions.retiredHoldAbandonMs` (3600000–2592000000 ms, default 86400000) bounds how long such an escalated retired hold is swept every minute once its host is gone: once its escalation notice is confirmed by the origin and its host has read `live=false`, with the same host incarnation and activity stamp, at both ends of that window (loopback holds are excluded) while its operation state stayed unknown or unreadable, and the host process is confirmed gone (a disowned id is not proof of exit, and neither is `live=false` alone), the hold is parked: still tracked, its late answer still delivered, but probed once an hour instead of every sweep, indefinitely until evidence arrives. It is never closed on that evidence, never resent, and no second notice is posted. The `sessions` object is reloadable.

`restartNotice` controls the chat notices around a stack restart. They are on when unset; `{ "enabled": false }` turns them off and writes no restart record. `personaName` (1–80 characters) is the name filled into `{name}`; unset means `Gajaeway`. `workspace/SOUL.md` is never read for the name. The default texts are neutral third person:

| Phase | Default text |
| --- | --- |
| `restarting` | `⚠️ {name} is restarting. Messages sent meanwhile are kept and answered after restart.` |
| `online` | `♻️ {name} is back online.` |
| `cancelled` | `↩️ {name}'s restart was cancelled. Queued messages are being answered now.` |

`messages` replaces any of them per phase, for example a Korean persona:

```json
"restartNotice": {
  "personaName": "카미",
  "messages": {
    "restarting": "⚠️ {name} 재시작 중입니다. 그동안 보낸 메시지는 재시작 후 답변합니다.",
    "online": "♻️ {name} 다시 연결됐습니다.",
    "cancelled": "↩️ {name} 재시작이 취소됐습니다. 대기 중인 메시지에 지금 답변합니다."
  }
}
```

A template is 1–1000 characters, may use `{name}` any number of times, and is rejected if it contains any other `{word}` placeholder or a key other than `restarting`, `online` or `cancelled`. A phase without a template uses its default. When a restart drain starts, every conversation with a turn in flight or a human message in the last 30 minutes gets one "restarting" notice; muted threads and bot-only rooms are skipped, and repeated `gateway.restart.prepare` calls for the same restart id do not resend. The notified origins and the restart id are recorded in the gateway DB. The replacement gateway closes that record with one "back online" notice; a drain released by the same gateway process (cancelled, timed out, or failed before the gateway was restarted) closes it with a "restart cancelled" notice instead, so no false online notice is sent. Notices are ordinary outbox deliveries, redacted and settled like any reply. The object is reloadable.

`sqlite.journalMode` accepts `DELETE`, `TRUNCATE`, `PERSIST`, or `WAL` (default `WAL`); `MEMORY` and `OFF` are rejected to preserve database durability. Use `DELETE` or `TRUNCATE` for a single gateway instance on an NFS volume, and change this setting only while the gateway is stopped.

`turnTimeoutMs` is rejected because persistent-session liveness is alert-only; `settleWindowMs`, `channels.*.settleWindowMs` and `maxInboundAgeMs` are rejected because every message is steered or sent immediately and nothing expires while queued.

`monitorCatchUp` bounds cron replay after downtime: `maxSlots` is the newest due slots to admit (1–1000, default 24), and `maxAgeMs` excludes slots older than the lookback (60000–604800000 ms, default 86400000 / 24 hours). `burstPolicy: dedupe` monitors coalesce catch-up to the newest admitted slot. Refused and coalesced slots advance the durable monitor cursor, are counted and logged, and appear in `gajaeway monitors inspect <id>` as `catchUp`; the setting is restart-required.

Continuous coverage is configured on each persisted monitor, not inferred from `monitorCatchUp` or process uptime. With `continuousCoverage: true`, native cron/script/watcher triggers require `trigger.coverageCheckpoints`: 1–256 `{source, from, to}` string-valued entries predeclared by a trusted local operator, with canonical UTC half-open bounds. Exact sources are the cron slot's UTC ISO timestamp, an exit-0 script's entire trimmed stdout token, or the watcher's emitted absolute path resolved from its real root (a direct child of that root; nested checkpoint paths are rejected because watching is non-recursive). Only matching notifications are admitted; their configured bounds become `payload.coverage`, and sources are deduplicated per monitor. Keep source identities and intervals immutable and never reuse a source, including across restarts or updates. Use read-only scripts and immutable, uniquely named watcher receipts; a successful check is not itself proof of a covered interval. A routine `deliver:false` result waives only its own pending interval without evidence; it never closes a gap or blocks removal. Webhook and manual admissions still require explicit `payload.coverage`. See the [shared contract and read-only script example](monitors.md#continuous-coverage-accounting) before enabling intake.

`memory.seedDefaultMonitors` is an optional boolean (default `true`). Set it to `false` in `config.json` before the first boot to skip creation of the three built-in memory-maintenance monitors and their seed markers. It does not disable or remove existing monitors. Changing it requires restart; switching back to `true` or omitting it uses the normal seed-once behavior, preserving removals and disabled records. See [default memory monitors](monitors.md#default-memory-monitors).

### Private broker runtime

`gjc.agentDir` is optional and must be absolute when set. Its default is `$GAJAEWAY_HOME/broker/agent`, the private directory owned by the broker service. The gateway uses the pinned GJC executable from `$GAJAEWAY_HOME/gjc/current/bin/gjc`; it does not fall back to a system executable or mutate the operator's source profile.

Provision the private directory with `gajaeway setup --broker-agent` while the broker is stopped. By default, the command reads the operator's `~/.gjc/agent` profile; `--from DIR` selects another source. It copies only the source allowlist: required `agent.db` credentials (captured with a read-only SQLite snapshot), optional `models.yml` and `config.yml`, and the supported `model-presets` files (`state.json`, `state.backup.json`, `control.json`). Symlinks and live broker URL settings are refused. Gajaeway reads the source for provisioning and drift checks but does not write it.

Provisioning uses the `broker` lease and journaled generations under `broker/provision/`. A staged `gen-*` generation is swapped into the private agent directory while the old files are held in `prev-*`; a manifest records the generation and entry fingerprints. If provisioning is interrupted, the broker host or next provisioning command recovers the journal under the same lease by finishing the manifest-committed generation or rolling back to the previous files.

Inspect the provision result with `gajaeway-gateway broker-agent status` (or `--json`). Entry states distinguish source changes, private-copy changes, divergence, and missing inputs. `gajaeway ops cycle` projects that drift under `brokerAgent`; it raises `broker_agent_unprovisioned` for an unprovisioned/interrupted state or a missing required `agent.db` copy. Review other drift before forcing a new snapshot, since a changed private copy may contain broker-refreshed state.

### Runtime engines

`engine` selects what runs persona, monitor, and work sessions. It is restart-only and defaults to `"gjc"`; everything above about the private broker applies to `gjc` only.

| `engine` | CLI | Minimum version | Broker process | Credentials |
|---|---|---|---|---|
| `gjc` | pinned GJC | pinned | yes | `gajaeway setup --broker-agent` |
| `agy` | Antigravity CLI | 1.6.0 | yes, unless `agy.serverMode` is `embedded` or `agy.attachExternalServer` is `true` | the CLI's own login |
| `claude` | Claude Code | 2.1.266 | no | the CLI's own login (`claude auth login`) |
| `codex` | Codex CLI | 0.153.4 | no | the CLI's own login (`codex login`) |

`gajaeway setup --engine claude` (or `codex`) verifies the CLI and stores its absolute path as `claude.executable` / `codex.executable`. The gateway runs one CLI process per turn as the gateway's own user and resumes the CLI's saved conversation on the next turn, so the CLI must be logged in for that user. The CLI loads that user's own settings, hooks, and MCP servers; the configured `claude.settingsFile` is also passed via `--settings`.

Claude Code turns always pass `--setting-sources user`. The working directory and `--add-dir` directories cannot contribute repository-provided settings, hooks (`SessionStart` or otherwise), `.mcp.json` servers, plugins, or project rules to an unattended turn. Project `CLAUDE.md`, `CLAUDE.local.md`, and project rules also do not load in these turns; only the operator's user configuration (`~/.claude`, user-scope MCP servers in `~/.claude.json`, and `settingsFile`) applies. Retained user-level hooks still run, and a user hook whose command uses a relative path (for example `./check.sh`) executes relative to the repository worktree used as the turn's working directory, so it can run a repository file; review user hooks before running the gateway in untrusted worktrees. Conversations recorded before this user-only settings policy are not resumed after upgrade; the session starts a clean conversation. The `--setting-sources` flag is documented by Claude Code and exists since CLI 1.0.122; setup and runtime preflight reject any Claude Code below 2.1.266, so an unsupported CLI fails instead of launching without it.

Codex loads project `.codex/` layers — including `.codex/config.toml`, hooks, and project MCP servers — only when the operator has marked that project trusted in their own Codex configuration (`projects.<path>.trust_level = "trusted"`). Unrecorded or untrusted worktrees skip those layers, so a repository cannot supply them on its own; enabled non-managed hooks also require explicit hook trust, and the gateway does not pass `--dangerously-bypass-hook-trust`. User and system Codex configuration still load.

```json
{
  "schemaVersion": 1,
  "engine": "claude",
  "model": "opus:high",
  "claude": { "disallowedTools": ["WebFetch"] }
}
```

| Section | Fields |
|---|---|
| `claude` | `executable`, `disallowedTools`, `effort` (`low`-`max`), `addDirs`, `settingsFile`, `stateDir` |
| `codex` | `executable`, `effort` (`low`-`ultra`), `stateDir` |

Every turn runs without permission checks: Claude Code with `--dangerously-skip-permissions` and Codex with `--dangerously-bypass-approvals-and-sandbox`. Anyone who can talk to the agent can therefore have it run commands, change files, and use the network with all rights of the gateway's user, and there is no setting that turns this off. Restrict who may engage it, and run the gateway as a dedicated user or on a host you would trust the agent with. Text from anyone the agent was not asked to answer (declined messages, quotes of them, thread roots, history, reactions, and button presses) is left out of these engines' prompts; the prompt only says how many were withheld, so the agent does not know what they said. Pages, files, and command output the agent reads itself are not filtered and can still carry injected instructions. Claude Code refuses this mode as root outside a recognized sandbox, so do not run the gateway as root with `engine: "claude"`.

`model` and `/model set` take the CLI's own model id (`opus`, `gpt-6-astra`), that id with the matching provider prefix (`anthropic/`, `openai-codex/`, `openai/`), or a GJC preset whose default selector uses that provider, each with an optional `:low` to `:max` suffix. Other providers and `:off` are refused.

If the gateway stops while a turn is running, the turn may already have acted. A conversation gets a failure notice and nothing is sent again; a monitor event stays held instead of being authored a second time.

These engines differ from `gjc`: a message sent during a turn waits for the next turn instead of steering it, a running turn cannot be aborted conditionally, `serviceTier` accepts only `none`, `auto`, and `default`, and compaction is left to the CLI.

Changing `engine` on an existing home changes the broker authority. Stop the gateway and follow [Explicit broker-authority cutover](runbooks/gajaeway-v1.md#explicit-broker-authority-cutover) with `--agent-dir "$GAJAEWAY_HOME/broker/claude"` (or `broker/codex`, or the configured `stateDir`). Existing conversations start fresh on the new engine.

### GitHub access for work lanes

With the pinned GJC 0.22.0 broker, new and resumed work hosts receive a private
`GH_CONFIG_DIR` under `$GAJAEWAY_HOME/lane-gh/` keyed by the SHA-256 of the lane
name. They do not inherit `GH_TOKEN` or `GITHUB_TOKEN`. Provision a separate bot
identity there for authenticated PR operations. The owning conversation keeps
its normal environment. Drain pre-upgrade live lanes first: an already running
host cannot acquire a new environment by reconnecting to the gateway.

The owning conversation can check a lane with
`gajaeway work status <name> --github-auth`. The `githubAuth` field is
`authenticated`, `unauthenticated`, or `unavailable`. This probes the existing
lane wrapper against github.com; it never returns CLI output or credentials.
An authenticated local operator may use the same command with the existing
`GAJAEWAY_PROGRESS_TOKEN`. A successful login does not establish repository
write permission.

The gateway puts `gh` and `git` wrappers first on the lane's `PATH` to reject
PR merges, auto-merge requests and pushes to `main` or `dev`. Use explicit
feature destinations such as `git push origin HEAD:refs/heads/my-feature`.
Opaque API inputs and ambiguous pushes can be refused even for benign operations.
These checks prevent mistakes, not hostile execution: a same-user process can
change `PATH`, run other clients or use accessible credentials over the network.
Git credential helpers and SSH are not isolated. For enforcement use a separate
OS identity and bot credentials without merge rights, with server-side branch
rules that the bot cannot bypass.

## Docker Compose

The repository includes a `compose.yaml` for containerized deployment with persistent volumes and health checks.

### First-time setup with Docker Compose

```sh
# Interactive setup (choose adapters and enter credentials)
docker compose run --rm -it setup gajaeway setup

# Or with environment variables (non-interactive)
docker compose run --rm -it \
  -e GAJAEWAY_DISCORD_TOKEN=$DISCORD_TOKEN \
  -e GAJAEWAY_OWNER_IDS=$YOUR_ID \
  setup gajaeway setup --from-env --adapters discord
```

### Start the services

```sh
# Start gateway and enabled adapters
docker compose up

# Start specific adapters only
docker compose --profile discord up          # Discord only
docker compose --profile slack up            # Slack only
docker compose --profile discord,slack up    # Discord + Slack
```

### Common commands

```sh
# Check configuration
docker compose exec gajaeway-gateway gajaeway setup --status

# View logs
docker compose logs -f gajaeway-gateway

# Access shell
docker compose exec gajaeway-gateway sh

# Restart adapters
docker compose restart gajaeway-discord
```

Configuration and state are stored in the `gajaeway_home` volume, which persists across container restarts.

### Model Credentials for GJC

The Docker image includes gjc (the AI coding agent) installed at `/usr/local/bin/gjc`. To enable gjc to access AI models (Claude, etc.), you must mount your gjc agent directory with credentials from the host:

**Option 1: Mount gjc agent directory** (recommended)

Edit `compose.yaml` and uncomment the gjc volume mount:

```yaml
services:
  gajaeway-gateway:
    volumes:
      - gajaeway_home:/home/gajaeway/.gajaeway
      # Uncomment to share model credentials with gjc inside container:
      - ${GJC_AGENT_DIR:-~/.gjc}:/home/gajaeway/.gjc:ro
```

Then start with:
```bash
GJC_AGENT_DIR=~/.gjc docker compose up
```

**Option 2: Mount credentials only** (if gjc config is elsewhere)

```yaml
services:
  gajaeway-gateway:
    volumes:
      - gajaeway_home:/home/gajaeway/.gajaeway
      # Mount just the credentials directory:
      - ${GJC_CREDENTIALS_PATH:-~/.gjc/credentials}:/home/gajaeway/.gjc/credentials:ro
```

**Option 3: Separate compose override file**

Create `compose.credentials.yaml`:

```yaml
services:
  gajaeway-gateway:
    volumes:
      - ~/.gjc:/home/gajaeway/.gjc:ro
  gajaeway-discord:
    volumes:
      - ~/.gjc:/home/gajaeway/.gjc:ro
  gajaeway-slack:
    volumes:
      - ~/.gjc:/home/gajaeway/.gjc:ro
  gajaeway-telegram:
    volumes:
      - ~/.gjc:/home/gajaeway/.gjc:ro
```

Then start with:
```bash
docker compose -f compose.yaml -f compose.credentials.yaml up
```

**Without model credentials**

If you do not mount credentials, gjc will fall back to configured models in the Docker container's isolated gjc config at `/home/gajaeway/.gjc`, but most users will want to reuse their host's gjc configuration with authenticated providers (see above).

**Read-only mounts**

All gjc mounts should be read-only (`:ro`) to prevent the container from accidentally modifying your host's credentials.

## Manual Configuration

If you prefer not to use the interactive `gajaeway setup` command, you can manually create the configuration files:

### 1. Create the home directory

```sh
mkdir -p $GAJAEWAY_HOME/secrets
chmod 0700 $GAJAEWAY_HOME
```

### 2. Create credential files

Store each credential in a separate file (0600 permissions):

```sh
# Discord
echo "YOUR_DISCORD_BOT_TOKEN" > $GAJAEWAY_HOME/secrets/discord-token
chmod 0600 $GAJAEWAY_HOME/secrets/discord-token

# Slack
echo "xoxb-YOUR-SLACK-BOT-TOKEN" > $GAJAEWAY_HOME/secrets/slack-bot-token
echo "xapp-YOUR-SLACK-APP-TOKEN" > $GAJAEWAY_HOME/secrets/slack-app-token
chmod 0600 $GAJAEWAY_HOME/secrets/slack-*

# Telegram
echo "123456:YOUR_TELEGRAM_BOT_TOKEN" > $GAJAEWAY_HOME/secrets/telegram-token
chmod 0600 $GAJAEWAY_HOME/secrets/telegram-token
```

### 3. Create config.json

```json
{
  "schemaVersion": 1,
  "logVerbosity": "info",
  "credentials": {
    "discord": { "credentialFile": "$GAJAEWAY_HOME/secrets/discord-token" }
  }
}
```

Save this as `$GAJAEWAY_HOME/config.json`.

### 4. Create adapter configurations

For each enabled adapter, create a configuration file:

**Discord** (`$GAJAEWAY_HOME/adapter-discord.json`):
```json
{
  "tokenFile": "$GAJAEWAY_HOME/secrets/discord-token",
  "intents": ["GUILDS", "GUILD_MESSAGES", "DIRECT_MESSAGES", "MESSAGE_CONTENT"]
}
```

**Slack** (`$GAJAEWAY_HOME/adapter-slack.json`):
```json
{
  "botTokenFile": "$GAJAEWAY_HOME/secrets/slack-bot-token",
  "appTokenFile": "$GAJAEWAY_HOME/secrets/slack-app-token",
  "socketMode": true
}
```

**Telegram** (`$GAJAEWAY_HOME/adapter-telegram.json`):
```json
{
  "tokenFile": "$GAJAEWAY_HOME/secrets/telegram-token",
  "pollingTimeout": 30
}
```

The gateway accepts standalone `MEDIA:<absolute-path>` lines for Telegram replies as well as Slack: the adapter uploads each checked file into the same chat and forum topic as the reply with multipart `sendPhoto` (JPEG/PNG/WebP up to 10 MB) or `sendDocument` (everything else, and any photo Telegram refuses as a photo). The bot needs permission to send photos and documents in the chat.

## Inbound image attachments

Discord, Slack, and Telegram accept up to four native image attachments per message, with a 20 MiB source limit per image, a 16-megapixel limit, and a 96 KiB combined prepared-image limit. Static PNG/JPEG images are normalized for native model input. Other formats such as GIF and WebP remain represented as attachment descriptions; captions and sibling files are preserved. A supported PNG/JPEG preparation failure never becomes a successful text-only turn: it is logged in sanitized adapter diagnostics without posting into a conversation whose authorization is unknown. A prompt already admitted by the gateway that exceeds the SDK frame limit instead receives a visible failure notice.

Slack and Discord additionally bound pre-admission image work across all conversations in each running adapter: at most two preparations may be active, and at most eight may start in a rolling 60-second window. The budget is acquired before downloading and covers all downloads and decoding; exhausted work is rejected immediately, not queued or converted to a text-only turn. Slack recovery shares the live-event budget and retries budget exhaustion. Text-only messages and non-native attachment descriptions do not consume the budget. Caption edits on GIF/WebP attachments remain ordinary text edits; native PNG/JPEG attachment edits are unsupported.

Slack image downloads manually follow only a bounded redirect from `files.slack.com` to `files-edge.slack.com`. The bearer token is sent only to `files.slack.com`, never to the redirected host. HTML responses and every other redirect host are rejected.

When a Telegram file download or gateway request fails transiently, the adapter retries the same update before advancing the polling offset. A terminal gateway `invalid_params` rejection instead persists sanitized rejection evidence together with the update cursor and advances past that update, so one invalid message cannot block other chats or reactions.

### 5. Start the gateway

```sh
dist/gajaeway-gateway daemon
```

Then start your adapters in separate terminals:

```sh
dist/gajaeway-discord
dist/gajaeway-slack
dist/gajaeway-telegram
```

## Profile picture

`gajaeway setup` picks the mascot in one of ten colours at random and saves it as `$GAJAEWAY_HOME/avatar.jpg`. A Discord or Telegram bot without a profile picture gets it automatically; one that has a picture keeps it. Slack does not let an app set its own icon, so setup prints the page where you upload the file (Display Information > App icon). To use your own picture, put it at that path as a JPEG before running setup. Bots connected through a hosted relay (`gajaeway connect`) show the relay app's icon.

## Slack adapter

`gajaeway-slack` connects over **Socket Mode**, so the host needs no public URL and no inbound firewall rule. It reads `$GAJAEWAY_HOME/adapter-slack.json`:

```json
{
  "botTokenFile": "secrets/slack-bot-token",
  "appTokenFile": "secrets/slack-app-token",
  "gatewaySocket": "/Users/me/gajaeway/gateway.sock",
  "channels": { "C0123456789": { "engagement": "open" } },
  "liveReplies": true
}
```

Both token files are credential-file references (relative paths resolve against the config directory) and are validated by prefix: the bot token must start with `xoxb-`, the app-level token with `xapp-`. A wrong prefix is a startup error naming the file, never the value. `gatewaySocket` defaults to `$GAJAEWAY_HOME/gateway.sock`. The adapter's own `channels` map only promotes an `open` channel's messages to a mention before they reach the gateway; the gateway's `config.json` `channels` map, keyed `slack:<channelId>`, remains the authority for mode and audience.

Create the Slack app from a manifest with:

- Socket Mode **enabled**, and an app-level token with the `connections:write` scope (`appTokenFile`).
- **Interactivity & Shortcuts enabled** so ask-user and approval buttons arrive as Socket Mode `interactive` / `block_actions` envelopes; no public request URL is needed in Socket Mode. Button responses retain the panel's original conversation for audit context; the gateway still authorizes responses by panel id and responder.
- Bot token scopes: `app_mentions:read assistant:write bookmarks:read bookmarks:write calls:read calls:write canvases:read canvases:write channels:history channels:join channels:manage channels:read channels:write.invites channels:write.topic chat:write chat:write.public commands dnd:read emoji:read files:read files:write groups:history groups:read groups:write groups:write.invites groups:write.topic im:history im:read im:write im:write.topic lists:read lists:write mpim:history mpim:read mpim:write mpim:write.topic pins:read pins:write reactions:read reactions:write reminders:read reminders:write search:read.files search:read.public search:read.users team:read usergroups:read usergroups:write users.profile:read users:read users:read.email users:write`. These cover what a human teammate can do in the workspace; admin, app-management, and Slack Connect scopes are left out. The scopes grant access only: the adapter does not join channels by itself. To give an existing app the new scopes, update its manifest and reinstall it to the workspace.
- `files:write` is required for outbound persona file attachments; the gateway accepts standalone `MEDIA:<absolute-path>` lines for Slack replies.
- Event subscriptions (bot events): `message.channels message.groups message.im message.mpim reaction_added reaction_removed`.
- Slash commands `/new`, `/reset`, `/restart`, `/model`, and `/monitor` (any request URL; Socket Mode delivers them over the socket). Register `/model` and `/monitor` even if you never plan to type them: Slack delivers a slash command to whichever workspace app registered its name, so if this app does not register `/model` or `/monitor`, typing it anywhere — including this bot's own DM — reaches whichever other app claimed it instead.

Add the bot to every channel it should read; Slack delivers no history or events for channels the bot is not a member of.

Ordinary events and native slash commands are acknowledged before dispatch. Panel `block_actions` are acknowledged and deduplicated after the gateway accepts the response or definitively rejects it; concurrent retries share the same in-flight handoff. Unauthorized, expired, missing-panel, and invalid-option rejections are acknowledged without reconnecting a healthy gateway. Transport failures, local request timeouts, and uncertain coordinator failures stay unacknowledged so Slack can retry after a reconnect. If Slack's retry window expires, click again after reconnecting while the panel is still pending.

Rejected panel attempts are logged operationally, never added to model-visible conversation context. Accepted choices are recorded under the responder identity validated against the panel's trigger author; Slack display names are not copied into those context rows.

Native `/new`, `/reset`, `/model`, `/monitor`, and `/restart` commands have channel/DM scope: Slack's native slash payload does not identify a thread. To target an existing thread session, send a standalone bot-addressed message there, such as `@Bot /new` or `@Bot /model provider/model` (a real Slack bot mention, not literal mention text). These five explicit commands preserve their arguments and invoking user and pass through gateway authorization. At channel top level they target the channel session without creating a mention thread. Quoted text, code, prose, other-user mentions, and attachments are not extracted as commands. Replies to a bot-authored parent use that thread's own session, like any other thread; the root's text is quoted in the reply header (`replyTo.excerpt`) so the thread session knows what the bot posted. The quote is taken only from memory, never fetched before a message is handed to the gateway: roots the adapter posts are remembered as it posts them, and an unknown root (for example after a restart) is fetched in the background, only after the gateway engaged a reply under it and within a budget of 20 HTTP attempts a minute (a lookup is one request with no 429 retry, a 429 pauses all cold lookups for its Retry-After, and a shed lookup is retried by the next engaged reply), so later replies carry it; a message the gateway refuses never triggers a lookup.

Upgrading from an adapter that routed bot-root replies to the channel session: replies in those existing threads open a fresh thread session from the next message on; the context that accumulated in the shared channel session is not carried over. An edit of a reply recorded before the upgrade is still applied to the channel session that recorded it.

Live and recovered messages use the same conversation selection. A bounded in-memory record preserves the original conversation across successive mention edits; when that record is unavailable, edits use Slack's `previous_message` snapshot. An edit lacking that snapshot is not routed by guessing another conversation, and the gateway still requires a matching recorded original message before applying an edit.

Physical Slack thread roots are tracked independently of logical session origins, including bot-root threads. A reaction follows the session its target message was routed to or posted from while the adapter still remembers that message (a bounded in-memory record, which also learns each bot file share from Slack's message event, matched by Slack file id to the upload that reserved it, so the share keeps that delivery's session even when it sits in another session's thread; an unmatched share keeps the channel fallback); otherwise it resolves to the channel session, since Slack reaction events carry no thread. Their later replies remain recoverable after the root leaves channel history. Command confirmations keep the inbound thread reply target; tab-separated command arguments are normalized to the gateway's space-separated grammar without changing the argument itself.

Complete outbound settlements (all text chunks, file/reaction or panel writes, and ledger acknowledgement) are ordered per origin; unrelated origins continue independently and a failed settlement does not stop later deliveries. If a later text chunk fails after an earlier chunk was posted, the delivery is uncertain. Slack `internal_error`, `fatal_error`, and HTTP 5xx responses are also uncertain; replayed visible content, including panels, carries a recovery/possible-duplicate warning. Definitive rejections retain the gateway's existing bounded retry policy. Failed presence cleanup is retried best-effort with a bounded budget, independently of confirmed reply settlement. Local gateway request timeouts hold the recovery cursor and do not consume the three-attempt payload poison budget; definitive `invalid_params` and `payload_too_large` refusals still do.

Only accepted inbound requests with a real gateway `turnId` arm presence. Progress, cleanup, and timers retain that turn's ownership, so delayed output from an older turn cannot clear a newer turn's markers. Native status writes are serialized against retired-turn cleanup, and failed removals are not treated as confirmed success.

Origins are `slack/dm/D…/peer=U…` for direct messages, `slack/channel/C…` for public, private, and multi-person channels, and `slack/thread/C…:<thread_ts>/parent=C…` for messages inside a thread. Platform message ids are `channel:ts` pairs because a Slack `ts` is unique only within its channel. Replies default into threads: a channel mention is answered in a thread rooted at the message that triggered it (the room stays readable and the conversation continues in that thread, which is its own session), a reply inside a thread stays in it, and a DM sent inside a thread is answered in that thread. `[REPLY:<channel:ts>]` overrides the target.

Presence is a reaction gradient on the message the persona is answering, not a posted or edited message: on acceptance the message gets ⏳; as the turn moves it becomes 🔧 (running a tool), 💭 (reading a result), ✍️ (writing); a clock face 🕐…🕛 advances once per minute and a digit 1️⃣ 2️⃣ 3️⃣ 5️⃣ 🔟 💯 tracks tool calls (or tokens when the runtime reports none). Each marker is swapped only when its bucket changes and at most once per 15 seconds, and every marker comes off when the reply lands. The tool's name and stated intent are never rendered in chat; they are shown in the admin console's live-work row. Outbound writes are paced per channel (about one per second; replies take priority over status edits), HTTP 429 is retried up to three times honouring `Retry-After` and then left as an ambiguous delivery for the next redelivery pass rather than recorded as a failure, and a reconnect after a blip shorter than five seconds does not repeat a catch-up pass that finished within the last minute. Reactions are mapped by Slack emoji name (`👍` → `+1`, `🦞` → `lobster`); the whole allowlist is deliverable, and the presence markers are disjoint from it so the two never collide. Inbound text is normalised (`<@U…>` mentions, `<#C…|name>`, links, `&amp;`) before it reaches the persona, and outbound Markdown is converted to Slack mrkdwn. Static PNG/JPEG images are downloaded by the adapter and attached as native prompt input; their metadata descriptions omit private URLs. Other files keep attachment descriptions with their URLs. There is no voice transcription or spoken reply on Slack.
`liveReplies` (optional, default off) folds a turn's streaming output into one message instead of one message per part: the first mid-turn part posts the reply and every later part — including the terminal reply — is edited into it with `chat.update`, so a working persona reads as one growing answer rather than a burst of separate messages. A single-part turn posts exactly as before, and the feature never changes ledger semantics: each part is still its own delivery row, settled from the same outcomes. The edit is a full-text render of the applied parts, so ledger replays are idempotent — an already-applied part re-confirms without a platform call, an unapplied retry renders in its stored position, and only the fallback post path (entry sealed or lost) carries the `[recovered - may be a duplicate]` prefix. Folding degrades to ordinary posting, never loses content: a render past the message limit, a Slack refusal to edit (message deleted, permissions changed), or a turn that already ended seals the entry for the rest of the turn. It needs no extra scope (`chat.update` uses the same `chat:write` as posting).

After every socket connect and gateway reconnect the adapter backfills missed messages from `conversations.history`, keyed by `channel:ts`, so the gateway's durable dedupe makes overlap with live traffic safe. Coverage is bounded on purpose: only channels listed in `adapter-slack.json` `channels`, the 100 most recently active DMs seen live within 30 days, and threads the persona replied in during the last 7 days are revisited; a channel with no watermark is backfilled 24 hours deep, and an oversized gap drains across passes in bounded slices. Channels the bot cannot read are quarantined after three consecutive failures and probed again on the next connect. A message the gateway refuses three times for its own content is dead-lettered into `adapters/slack/recovery-cursor.json` (with a per-channel digest) rather than pinning the channel; a gateway outage never discards anything.

### Slack voice messages

An optional `voice` section in `adapter-slack.json` turns on voice in and out. Without it nothing changes: an audio clip arrives as its `[audio · …]` line and replies stay text. With it, the first audio clip of a message (a Slack recorder clip, `subtype: "slack_audio"`, or any `audio/*` upload) is rendered as `[voice message · 4.3s · id F… · size · url]`, downloaded from `url_private_download` with the bot token (Slack file hosts only, at most 25 MB), transcribed, and the transcript is appended on the next line — the same convention as the Discord adapter. The message is also flagged as a voice turn, so the final reply carries `voiceText`; after the text is posted and confirmed, the adapter synthesizes it and uploads `voice-reply.wav` into the same thread. Any OpenAI-compatible speech endpoint works: transcription posts multipart audio to a `/v1/audio/transcriptions` url with `response_format=json`, spoken replies post JSON to a `/v1/audio/speech` url with `response_format=wav`. Nothing about the provider is defaulted — no endpoint, model or voice — so the adapter only ever talks to what the operator wrote down:

```json
{
  "voice": {
    "endpoint": "https://<provider>/v1/audio/transcriptions",
    "model": "<stt-model>",
    "language": "ko",
    "apiKeyFile": "secrets/speech-api-key",
    "timeoutMs": 20000,
    "speechEndpoint": "https://<provider>/v1/audio/speech",
    "speechModel": "<tts-model>",
    "voice": "<voice>",
    "voices": { "U0123456789": "voice-a", "C0123456789": "voice-b" },
    "speechTimeoutMs": 30000
  }
}
```

- `endpoint` and `model` are required; `language` pins the transcription language (omit to let the model detect it). Slack's `webm` and `m4a` clips are sent as-is with their mime type and container filename, so no transcoding or ffmpeg step is involved; the endpoint must accept those containers, which OpenAI-compatible transcription APIs do.
- The key comes from exactly one of `apiKeyFile` (relative to the config directory) or `apiKeyEnv` (an environment variable name). Errors name the file or variable, never the value.
- `speechEndpoint`, `speechModel` and `voice` turn on spoken replies and must be set together; omit all three for transcription only. `maxSpokenChars` optionally caps the spoken text (default: the whole reply, with urls and code removed). Long replies are split into segments of at most 4,096 characters and uploaded in order as separate WAVs. Speech runs after text confirmation without blocking later text deliveries.
- `voices` optionally overrides the voice per Slack user id (`U…`/`W…`) or conversation id (`C…`/`D…`/`G…`). The speaker of the voice turn wins over the conversation, which wins over `voice`. Any non-empty string is accepted as a voice name — the set of valid voices belongs to the provider, not to the adapter — and an invalid key or a blank value is logged as a warning and ignored, so that speaker gets the default voice.
- Before downloading audio, the adapter checks `chat.preflight` against gateway engagement policy. A denial or unavailable check skips transcription and the voice flag; `chat.send` still applies final policy. Only matching supported audio MIME types are forwarded (WebM, MP4/M4A, MPEG, Ogg, WAV, FLAC). Clips are limited to 25 MiB and, when Slack reports a duration, five minutes.
- Any other malformed configuration field is a startup error. At runtime a failed download or a timeout forwards the clip line alone, a provider rejection appends `[transcription unavailable · <code>]`, and a synthesis or upload failure is logged while the text reply stays delivered. Response limits are 1 MiB for transcription JSON and 25 MiB for speech WAV. Slack file uploads have a 60-second deadline including retries.
- Scopes: `files:read` downloads clips and `files:write` uploads the spoken reply; both are already in the scope list above.
- A voice clip backfilled by recovery is transcribed while it is still recent enough to race a live event (within the live-delivery grace window); an older history backfill arrives as its voice-message line without a transcript, and a reply redelivered after a gateway restart is text only.

## Reloading configuration without a restart

A running gateway re-reads `config.json` on `SIGHUP` (`kill -HUP <pid>`) or on the `gateway.reloadConfig` verb; both run the same implementation, so the console and the signal behave identically.

The reload is fail-safe and reports exactly what it did:

- `changed` — fields applied live: `mentionAllowlist`, `channels`, `stallTimeoutMs`, `model`, `dmPolicy`, `botAudience`, `sessions`, `restartNotice`, `threadSummonMirror`, and `handoffTargets` (alias -> chat `OriginRef` for `[HANDOFF:<alias>] note [HANDOFFDONE]`, `[WAKE:<alias>]`, `[WATCH:<alias>]`, and as a `[POST:<alias>]` target spelling). A new default model applies to new persona sessions, existing persona sessions without a conversation override, and monitor sessions without their own model on their next turn. An inherited persona turn paused after a model refusal is retried. Removing a configured model requires restart because GJC cannot live-reset an existing session to its unspecified default. Verify the next event through the path consuming the changed policy.
- `restartRequired` — fields bound to startup resources: `socketPath`, `dbPath`, `serviceTier`, `credentials`, `webhook`, `watcherRoots`, `scriptRoot`, `runtime`, `ownerTarget`, `monitorContextFailureRollThreshold`, `monitorCatchUp`, `work`, `gjc`, and `sqlite`, as well as removal of a configured `model`. They are reported and deliberately NOT applied; restart to pick them up.
- `ignored` — fields you edited that no code reads at all. `logVerbosity` is currently parsed but unconsumed, so editing it has no effect and no restart would give it one.
- On a parse or validation error, or when `config.json` is missing or unreadable, the reload fails, keeps the previous configuration untouched, and returns a diagnostic. A missing file never publishes defaults over live policy, because that would drop the mention allowlist and open a mention-gated room.

Every reload is logged with the trigger and all three field lists.

The Discord adapter has a separate `$GAJAEWAY_HOME/adapter-discord.json` because it reads its own token:

```json
{
  "tokenFile": "/Users/me/gajaeway/secrets/discord-token",
  "gatewaySocket": "/Users/me/gajaeway/gateway.sock",
  "channels": { "discord-channel-id": { "engagement": "open", "audience": "human-only" } },
  "mediaDirectories": ["/Users/me/gajaeway/shared-files"]
}
```

Outbound `MEDIA:/absolute/path` attachments are disabled unless `mediaDirectories` is configured. Relative entries resolve from the directory containing `adapter-discord.json`; uploads are accepted only when the file's resolved real path remains inside one of those directories. Keep this allowlist limited to files that may be exposed in Discord.

Only standalone `MEDIA:` lines outside fenced code request uploads. Examples inside backtick or tilde code fences remain ordinary reply text.

`engagement` selects how messages become turns: `open` admits them without addressing, `mention-open` requires a real mention or native reply to this bot, and `closed` requires both addressing and owner/allowlist authorization. `audience` independently restricts authors to `all`, `human-only`, or `bot-only`; `closed` ignores it. Omitting `audience` keeps the safe `human-only` default (humans follow the mode; bots stay on the closed gate).

Bot-authored turns admitted by a widened audience are unlimited in sequence by default. Set `botAudience.maxConsecutiveTurns` globally, or `channels.<key>.botAudienceMaxConsecutiveTurns`, to require a human message after N consecutive bot turns. The runaway guard is the rolling-minute rate limit `botAudience.maxTurnsPerWindow` (per-channel override `botAudienceMaxTurnsPerWindow`), default 30 bot admissions per conversation per minute; it is not reset by a human message. Both declines are logged with the origin's current counts and counted in `gateway.status` (`engagement.botAudienceDeclines`, `engagement.botAudienceRateLimited`).

On startup and gateway reconnect, the adapter backfills each configured Discord channel, its active threads, and recent archived threads whose last activity is within 30 days. DMs cannot be enumerated through Discord, so live DM ingress records a bounded recovery set before `chat.send`; the adapter retains at most 100 DM conversations and expires entries after 30 days. Progress is stored atomically in `$GAJAEWAY_HOME/adapters/discord/recovery-cursor.json`. A missing-access or deleted conversation keeps its watermark and is retried twice, then quarantined on the third unreadable result so healthy conversations can finish; a later reconnect probes it and re-admits it when history is readable again. Message-id dedupe in the gateway makes live/recovery races and restart resumes exactly-once.

Native image messages have a second durable journal at `$GAJAEWAY_HOME/adapters/discord/image-outbox.json` (directory `0700`, file `0600`, atomic rename). It stores the intent before any download, then the exact `chat.send` request and finally a completion tombstone. Completed tombstones are retained for the full 30-day replay horizon and watermark compaction removes them only after the durable recovery watermark passes them; without a watermark new admission backs off past 10,000 rows instead of evicting them; an explicitly declined send (`engaged:false`) keeps a tombstone for dedupe and is excluded from that quota; declined tombstones are never evicted by count before the 30-day replay horizon because after a database restore the tombstone is the only fence that stops the message from replaying when policy later allows the sender, so new image admission instead reserves against a separate declined-fence budget scoped per channel and globally (2,000 rows and 512 KiB per channel, 10,000 rows and 1 MiB globally, counting declined tombstones plus unresolved intents that could still become declined) and backs off past it, leaving an overfull restored journal's fences intact while refusing new admission until aged rows compact; a crash between gateway acknowledgement and the tombstone replays the identical request, which the gateway's message-id dedupe absorbs. A terminal image rejection, a definitive 404/unknown message for a deleted source, an invalid source, or an invalid persisted request is dead-lettered in `recovery-cursor.json` and leaves a `terminal`+`audited` outbox record instead of retrying forever; a repairable 403/Missing Access source read keeps retrying until the 24-hour failure deadline. Source-read failures are terminal only on a definitive 404/unknown message, a changed/edited source, or an invalid source; that row is removed only after the channel's recovery watermark passes it and the full 30-day replay horizon elapses. Unresolved non-parked intents have a 1,000-entry admission bound: a new intent is refused loudly past 1,000 rows and dead-lettered so its conversation is released, rather than silently evicting one that may still deliver. Loading or writing the journal never evicts unresolved, terminal, or completed rows. Terminal evidence is not evicted by age alone: it is removed only after the recovery watermark passes it and the 30-day replay horizon elapses, and it binds admission only at a finite per-channel (500) and global (10,000) evidence cap, where new intents are dead-lettered with backpressure instead of evicting a rejected intent and risking a resend. Compaction runs after live completion and after a recovery pass with a durable cursor checkpoint, and removes a row only once the durable recovery watermark has passed it and the 30-day replay horizon has elapsed; when no watermark can be established, completed evidence bounds new admission past 10,000 rows and capacity retries schedule recovery rather than evicting above the watermark. Completed non-DM rows in channels a completed recovery pass proves unreachable are reclaimed separately. The gateway reports its database identity in gateway.status; when it changes, the adapter invalidates completion tombstones and rewinds watermarks so history reconciles through gateway dedupe. The adapter never probes the gateway database. Request-bearing replay is refused past the gateway's 30-day inbound dedupe retention (legacy rows derive their age from the source message id), so a crash window cannot outlive the dedupe that makes replay safe. Transient send/source-fetch failures, repairable 403/Missing Access source reads, and horizon deferrals record the first failure and hold like text recovery (no loss); an image intent that cannot be acknowledged for 24 hours (an expired signed source, a deterministic rejection the classifier cannot prove is per-payload, or an outage that long) is dead-lettered and releases its waiter instead of wedging the channel forever. Recovery resolves pending image intents below a channel watermark before newer history, and later live ingress in the same conversation waits behind an unresolved image. A row parked on local shared image-budget backpressure holds its own bound (250 global, 50 per channel) instead of the unresolved pool, freeing a work slot. When the parked pool is full, an already admitted intent retains its original work slot and holds ordered ingress while retrying under the same 24-hour deadline. The gateway's `chat.send` result is the authoritative authorization decision: `engaged:false` is a declined tombstone, while a local budget park is deferred, not declined. Repair by removing the file only when the adapter is stopped: pending intents are then lost and history recovery still skips only messages the gateway already holds.

Keep token files out of version control and restrict their permissions. Replace a token file and restart the relevant service to rotate it.

## Service manager: leases and broker unit

Keep binaries and state outside macOS TCC-protected directories such as Desktop, Documents, and Downloads. A launchd process can hang when its working directory or GJC executable is under a protected path. The generated definitions use the installed binaries and `$GAJAEWAY_HOME`; configure service secrets through protected environment or credential files as appropriate for the host.

Automatic terminal lane-worktree reclamation requires an OS-enforced writer-containment boundary. On Linux, session cgroups must live in a delegated cgroup v2 subtree outside the gateway unit's own cgroup (either the sibling `gajaeway-broker.service` cgroup or an explicit `GAJAEWAY_SESSION_CGROUP_DIR`) so gateway-only restarts (`KillMode=mixed`) preserve active lane hosts; otherwise `work.doneReclaimGraceMs` and `work.attemptEndedReclaimAfterMs` retain eligible worktrees fail-closed and `ops.cycle` reports `laneDisk.writerContainment` as unavailable. cgroup v2 does not exist on macOS and a process scan is not containment proof, so the native LaunchAgent deployment never reclaims automatically: run the gateway and broker on a Linux host, or on a Linux VM with writable cgroup v2 delegation, when automatic reclamation is required. See [OS writer-containment for lane reclamation](runbooks/gajaeway-v1.md#os-writer-containment-for-lane-reclamation).

`gajaeway services install --bin-dir DIR` writes service definitions for the broker, gateway, adapters, and admin. `DIR` must be a release directory: the binaries plus the `package.json` beside them that `update` installs. The GJC pin installed for the services is read from that manifest, so the broker validates the same version `services install` installed; a `DIR` without a readable pin is refused instead of being served the CLI's own checkout pin. The runtime resolves the pin by the same rule: a compiled release reads only the manifest beside its binary and refuses to boot when that manifest is missing, unreadable, malformed, or pin-less, rather than enforcing the build checkout's pin; only a source run under `bun` falls back to the checkout manifest. Linux systemd user units are named `gajaeway-broker.service` and `gajaeway-gateway.service`; the macOS LaunchAgent labels are `dev.gajaeway.broker` and `dev.gajaeway.gateway`. On Linux, the broker unit runs `gajaeway-gateway broker` and has `ConditionPathExists` for the broker provision manifest. Provision the private agent first with `gajaeway setup --broker-agent`; a systemd unit without a manifest does not start a broker. The broker host takes the `broker` lease for its lifetime, validates the provisioned directory and exact GJC pin, then launches the pinned executable against that private directory.

The gateway takes the `gateway` lease followed by the `memory` lease and holds both for its lifetime. Each adapter takes its own lease. All use the same kernel-backed, non-blocking flock implementation and permanent files under `$GAJAEWAY_HOME/leases`; a diagnostic owner record or service-manager PID is not the ownership authority. Offline census, cutover, and restore also require the `gateway` lease and refuse while the daemon holds it. The `update` lease serializes binary updates and the restart supervisor.

On Linux, the gateway unit has `Wants=` and `After=` for the broker unit; adapters and admin are bound to the gateway unit. The broker uses `KillMode=control-group` and a 30-second stop timeout. The gateway uses `KillMode=mixed` and `TimeoutStopSec=40s` so its own relays and commands stop with it; the broker is a different service and is not in the gateway unit's cgroup. A normal gateway restart does not restart the broker. During orderly shutdown, the gateway blocks new persona admissions and gives accepted turns up to 15 seconds to settle while monitor writers drain; pending inbound rows remain durable for the next boot. An accepted operation that does not settle is not blindly replayed because it may already have produced side effects. A gateway whose main thread stops servicing its event loop for 120 seconds is killed by its own off-thread liveness watchdog after one `gateway_exit cause=event_loop_stalled` line on stderr, so the service manager restarts it instead of leaving a live process that accepts socket connections and never answers. The exit line and the persisted restart-history stop reason include the last tracked main-thread operation and how long it had been running (`last_operation=<name> operation_ms=<duration>`, or `last_operation=none operation_ms=0` when no instrumented operation was active) recorded from shared memory while the main thread was blocked; operation names are static identifiers and never include arguments, message text, or secrets. Shorter blocks are logged to stderr before the exit threshold as rate-limited `event_loop_lag lag_ms=<ms> last_operation=<name> operation_ms=<duration>` lines (first at 5 seconds, at most one per 60 seconds). On macOS, use the service manager definitions and the supervisor below; launchd does not propagate systemd dependencies.

```sh
gajaeway ops restart-stack
gajaeway ops restart-stack --status
gajaeway ops restart-stack --recover --confirm-service-manager-settled
```

The command returns after a detached supervisor is queued. The supervisor restarts the broker, gateway, then connected adapters and admin; on Linux it restarts the broker and gateway units and lets gateway dependencies restart clients, while on macOS it restarts gateway-dependent jobs before the gateway so the old gateway holds the drain through those restarts. It bootstraps a LaunchAgent plist when a job has not been loaded. It verifies process start and deployed binary; lease-backed services additionally require the lease owner's PID to match the service manager's main PID. After the stack verifies, the supervisor polls `ops.cycle` gates for a bounded settle window (default 90 seconds; override with `GAJAEWAY_RESTART_CYCLE_SETTLE_MS`, 0–300000 ms) and records `cycle: healthy|settled|blocked` in the receipt. A degraded first read is waited on, not waived: expiry with gates still blocked fails the receipt and names each gate with its first-observed timestamp and elapsed duration, while a gate that clears during the window is reported as `settled`. The receipt is `$GAJAEWAY_HOME/restart-stack.json`; `--status` is successful only when it reports `ok` and exits 0.

If a service command times out with an indeterminate outcome, the restart receipt records that state and the gateway keeps persona dispatch fenced rather than guessing whether a restart is still in flight. Inspect `--status` and the service manager first. Run `--recover --confirm-service-manager-settled` only after confirming no restart operation remains active; Linux also checks for pending Gajaeway systemd jobs. Recovery requires a connected gateway to acknowledge drain cancellation, or an unlocked gateway lease proving that no gateway process can still hold the drain; an interrupted receipt that already records a confirmed drain release may recover when the gateway reports no active drain. If the socket is unavailable while the lease remains held, leave the receipt untouched and retry after the gateway is ready or stopped. Recovery does not retry the interrupted sequence, so queue a new `ops restart-stack` after checking service health.

An update-triggered restart stops the broker, runs journaled `broker-agent provision --mode update` under the broker lease, then starts the broker. If provisioning is unrecoverable, the restart receipt says to run `gajaeway setup --broker-agent`; inspect the provision status before restarting. On Linux, the service manager names the broker unit `gajaeway-broker.service`; on macOS the supervisor uses `dev.gajaeway.broker`.

`ops cycle` includes the private broker agent's status and source/copy drift. It also reports `broker_respawn_churn`, `broker_index_lock_blocked`, and `gjc_unverified_version` when those gates apply, and `origin_silent` when a user message has gone unanswered for 15 minutes (see the runbook). The current schema is 76: schema 76 adds `broker_quarantine_lifts.execution_end_unproven` to record local-operator `acceptUnprovenExit` lifts of disowned or cutover-retired work lanes; schema 75 is a marker-only compatibility fence for opt-in script monitor `trigger.preAuthorCheck` so schema-74 gateways refuse same-database rollback instead of silently submitting every script tick without pre-author skipping; schema 74 adds nullable `authored_outputs.deliver` and backfills legacy rows from their pre-decision note rule so runtime paths use the stored decision; schema 73 adds nullable `inbound_messages.history_json` for read-only joined-thread history snapshots; schema 72 adds nullable `monitors.canonical_repository` for canonical `owner/repo` monitor scope; schema 71 adds high-scale partial and covering indexes across sessions, inbox, outbox, context, work lanes, monitors, broker operations, and memory intents; schema 70 adds append-only `broker_quarantine_lifts` provenance for audited operator lifts of work quarantines without rewriting `broker_quarantine`; schema 69 records a durable adapter handoff fence on `deliveries` (`handed_off`) so a confirmed requester-answer replacement distinguishes never-handed-off deliveries (safe to supersede) from post-handoff expiry (ambiguous, possibly already visible in the channel); schema 68 records human/bot provenance for conversation context rows; schema 67 repairs retry-budget columns on base-stamped schema-65 databases; schema 66 adds durable event-linked first-attempt bind failure observations (`monitor_first_attempt_bind_observations`) and their durable coverage start so census excludes pre-coverage events; schema 65 retires pre-classification reaction rows and cuts over legacy `/monitor` Slack commands; schema 64 applies retry budget generation markers to `monitor_events` and `monitor_failures` with legacy shutdown attribution on databases upgrading from schema 63; schema 63 idempotently promotes eligible legacy reports on schema-62 databases and fences rollback; schema 62 adds `requester_answers`, their unsettled work links, and delivery coordinator provenance; schema 61 adds retry budget generation markers to `monitor_events` and `monitor_failures` so operator retries after shutdown cannot be credited to the prior dispatch budget; schema 60 reconciles pre-fence pending work-lane reports against durable source provenance; schema 59 adds lane report owner persistence (`owner_json`) so cross-owner resumption can fail closed; schema 57 is a marker-only compatibility fence so schema-55 gateways that do not record operator-retry provenance refuse startup; schema 56 records monitor event admission origin and escalation epoch for failure escalation; schema 55 adds a dedupe key to recall snippets so replayed late-answer callbacks stay idempotent; schema 51 fences older binaries before native continuous-coverage checkpoint admission and adds monitor coverage accounting, explicit publication choice for monitor external delivery, opt-in monitor change-only publication policy with persisted authored facts, outbox fact reservations/confirmations/associations, and origin-scoped platform message aliases for thread roots; schema 52 adds the per-conversation `work_queue`/`work_queue_limit` tables; schema 53 limits queue name uniqueness to queued entries; and schema 54 is a marker-only fence so schema-53 binaries refuse startup before sweeping or replaying `operator_cancelled` receipts they do not understand. `broker_quarantine` and `broker_cutovers` remain part of the broker-authority evidence.
## Speech gate

A persona told in its prompt to answer `[SILENT]` when it will not speak sometimes posts its reasoning instead ("not my lane, only recording this"). The speech gate makes that decision in code. It uses the same gate model as the kev value shadow and is off by default:

- `KEV_SHADOW_URL` (and `KEV_SHADOW_TOKEN` if the model needs one): the gate model. Without it, the gate and the shadow are both no-ops.
- `KEV_GATE_MODE=enforce`: turn the gate on for this gateway. Any other value, or no value, only measures (`kev-shadow` log lines).
- `KEV_GATE_ABSTAIN_UNDER` (default `0.35`): the cut for dropping a reply part as abstention narration.

It applies only to group-channel messages that are not addressed to the persona. DMs, @mentions, replies to the persona, threads it is already talking in, the owner (`ownerTarget` peer), and bot authors always bypass it. For gated messages:

1. A message the value score reads as `would-skip` opens no turn. It is still recorded as context, and the gateway logs `speech-gate skip`.
2. A reply part the gate model reads as not responding to the message is not delivered. The gateway logs `speech-gate drop` with the dropped text, so false drops can be audited.

If the gate model is unreachable, both steps fail open: the turn runs and the reply is delivered.

## Troubleshooting

- **Socket missing:** verify the gateway service, configured socket path, parent permissions, and service log.
- **Status probe timeouts and restart loops:** use `gajaeway healthcheck --timeout-ms N` for liveness timers instead of an unbounded retry loop around `gajaeway status`. While the gateway lease is live but the configured socket is not yet accepting, `gajaeway status` exits 0 with readiness `degraded` and `lifecycle: "starting"` during boot or `lifecycle: "stopping"` during an orderly stop (`gajaeway status --ready` treats those states as failure and is the readiness gate used by the Docker image and Compose healthchecks) (read from `$GAJAEWAY_HOME/gateway.stopping.json`). A stop that stays stuck past the one-minute stopping grace fails the probe instead of remaining healthy indefinitely; a pre-listener boot that stays stuck past the 25-minute startup grace (covering the two bounded broker waits) also fails the probe, and the daemon boot watchdog exits so the supervisor can restart it. For a marker-less older daemon, the head CLI recognizes an orderly drain only after observing the same lease serve, and bounds that drain by the stopping grace so an unseen stalled boot still fails. `gajaeway status --ready` exits non-zero while the lifecycle is starting/stopping or `readiness.ready` is false; the Compose gateway healthcheck uses that readiness gate. Healthcheck serializes overlapping invocations through a kernel-flock lock beside the state file, restarts only on the second consecutive failed probe, applies a cooldown after restarts (5 minutes after the first, 20 minutes after the second), and opens a circuit after 3 restarts in a rolling hour. State is stored under `$XDG_STATE_HOME/gajaeway-healthcheck.json` and can be exercised with `--dry-run` or inspected with `--json`. An absent state file is a fresh ledger; a present but corrupt or unreadable ledger fails closed and refuses restarts until repaired. Automatic restarts require the healthcheck to probe the managed gateway socket derived from config, and an unverified socket override is refused. A permission-denied probe (EPERM/EACCES) is inconclusive: it never restarts, leaves the persisted healthcheck state unchanged, logs the permission denial, and exits 75.
- **Restart history:** `gajaeway status` includes the last 20 gateway process generations from `$GAJAEWAY_HOME/gateway-restarts.json` in `restartHistory`, with each entry's `bootId`, `pid`, `startedAt`, `stoppedAt`, `exitCause` (`signal`, `owner_restart`, `broker_unreachable`, `event_loop_stalled`, `unclean_exit`, and so on), and bounded `stopReason`. A running generation seen at the next boot without a recorded stop is reported as `unclean_exit`; if the liveness watchdog persisted an event-loop-stall marker before SIGKILL, that generation is reported as `event_loop_stalled` instead, with the bounded stop reason naming the last tracked main-thread operation and its duration when available.
- **Every turn fails with an API error:** confirm `gjc` is on the service `PATH` and its model-key environment variables are present. If the log says a model was not found, use an explicit selector (`"model": "provider/model"`) or activate a gjc profile (`"model": { "preset": "profile-name" }`); profile default-role arrays retain gjc's native fallback-chain handling. A poisoned conversation session can be rebound with `/new`.
  Fast/priority processing is independent of the model selector: set `"serviceTier": "priority"` in gateway `config.json`. The gateway applies GJC `service_tier.set` once per persona session before its first prompt (OpenAI `service_tier=priority`; Anthropic fast speed where supported). Use `"model": { "preset": "gpt-heavy" }` to pin the model profile separately.
- **launchd hangs:** move the working directory, state, `gjc`, and symlink targets out of TCC-protected paths; then send `/new` to sessions created under the old location.
- **Webhook or monitor failure:** verify the gateway configuration and use `gajaeway monitors inspect <monitor-id>`.
- **Recovery or restore:** use the [operator runbook](runbooks/gajaeway-v1.md), especially its backup, restore, crash-recovery, and schema guidance.

Read [architecture](architecture.md) for delivery semantics and [memory](memory.md) for the private Markdown repository.
