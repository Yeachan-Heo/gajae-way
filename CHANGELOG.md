# Changelog

## [Unreleased]

## [1.0.0-beta.1] - 2027-01-02

The first beta of 1.0. It adds a macOS app that gives each gajae a virtual machine of its own.

### Known limits of this beta
- Gajaes do not start by themselves after the Mac restarts; open the app and turn them on.
- The app is not signed with an Apple Developer ID. Install it with the one-line installer, and expect macOS to ask for keychain access again after an update.
- The window is in Korean only.
- A base VM that already exists is not updated. Delete `gajaebase` with `limactl delete gajaebase` to have new gajaes run a newer release.

### Features
- **cli**: Add built-in GitHub and Google Workspace integrations: `gajaeway connect github|google` installs the official CLI if needed and runs its login, `gajaeway connect status` shows what is connected, and every persona session is told how to use them
- **fleet**: Add a minimal control plane that issues, signs in, connects, stops, and deletes isolated gajaes, each in its own Lima VM on a Mac, with chat tokens kept in the OS keychain
- **fleet**: Let a `gjc` gajae use a custom OpenAI- or Anthropic-compatible API, a ChatGPT login, a Claude login, or a mix, and choose its model from the window
- **fleet**: Connect gajaes in local VMs to the Aside browser already open on the Mac, without setup and without copying cookies or profiles into the VM; it can be turned off in the window
- **fleet**: Show and control the desktop of a gajae in a local VM from the window, including a browser whose logins stay in that gajae
- **fleet**: Move a gajae to another engine while it keeps its persona, memory and messengers, give each gajae its own colour, and connect Slack, Discord and Telegram with guided steps
- **fleet**: Install the macOS app with one line (`scripts/install-app.sh`), and publish the app and the `ghcr.io/yeachan-heo/gajae` image with every release
- **fleet**: Publish the macOS app as a notarized `Gajae-macos-arm64.dmg` when the release has signing secrets
- **cli,relay**: Give new Slack apps and Discord invites the permissions of a human teammate by default, such as joining and creating channels, starting threads, pinning, and inviting people, without workspace or server administration. Existing Slack apps need a manifest update and reinstall, and existing Discord bots need the new invite link

### Fixes
- **protocol**: Treat a reply whose first content is a leading [SILENT]/[silent] marker followed by prose as silence, without discarding later [BREAK] parts or routed [POST:]/[HANDOFF:] blocks
- **gateway**: End a CLI-engine turn (`agy`, `claude`, `codex`) when its process exits even if a surviving child still holds the output pipes, instead of leaving the conversation busy and failing finished monitor turns with a timeout
- **gateway**: Deliver a follow-up Claude Code reports before its process exits, instead of dropping everything after its first result; background shell commands still end about five seconds after the reply
- **gateway**: Measure an `agy` conversation's context by its last model request instead of the usage total of its whole history, which passed the compaction threshold for good after a while: every turn then resent the persona and repeated ineffective compactions moved the conversation to a fresh session
- **gateway**: Compact `agy` conversations with `/compact`; `agy conversations compact` only shrinks files on disk
- **gateway**: Do not show a message that waits for its own turn to the turn before it, so engines without live steering no longer answer it twice
- **gateway**: Retry a turn `agy` refused before it reached a model, such as `invalid model selection` while offline
- **gateway**: Hold a monitor event whose `agy` turn was stopped by a gateway shutdown instead of authoring it again
- **work**: Stop retrying a directive four times a second against a running lane whose engine cannot be steered; the lane receives it with its next attempt
- **gateway**: Report the context share of Claude Code model variants such as `claude-opus-5[1m]`, which always read 0%
- **gateway**: Do not take a report about background work left by an earlier Claude Code process as the answer to a resumed turn
- **gateway**: Report the background jobs of a running CLI-engine process as unknown instead of none, and log when `holdAwaitedJobs` is not supported
- **gateway**: Size a CLI engine's process pool for conversations and work lanes together, and limit monitor turns to half of it, so they no longer delay replies
- **gateway**: Read Codex's context size from its rollout file, so the persona is resent only when needed instead of on every turn, and monitor `contextRollTokens` works with `codex`
- **cli**: Include View Channel and Attach Files in the Discord invite link; the link requested voice activity detection instead of Attach Files

## [0.7.2] - 2026-12-31

### Upgrade notes
- The database schema moves from 72 to 75. Schema 73 adds nullable `inbound_messages.history_json`, schema 74 adds nullable `authored_outputs.deliver` and backfills legacy rows from their pre-decision note rule, and schema 75 is a compatibility marker for `trigger.preAuthorCheck`. Take a backup before upgrading: 0.7.1 refuses a database that has been opened by 0.7.2.
- The GJC runtime pin moves from 0.24.1 to 0.24.3.
- `gajaeway status` now exits 1 without status JSON when the connection to the gateway socket is denied, for example inside a sandbox (#1089).

### Features
- **monitors**: Record the authoring deliver/don't-deliver decision as a required boolean `deliver` field persisted with `authored_outputs`, reject contradictory `deliver:true` answers, use the stored decision across recovery, reconcile, digests and coverage accounting, and rebalance `MAX_BURST_EVENTS_PER_TURN` for the 16 KiB response ceiling
- **cli**: Setup gives a new Discord or Telegram bot the mascot in one of ten random colours as its profile picture, and saves it as `avatar.jpg` for upload to Slack; a bot that already has a picture keeps it
- **gateway**: Add Claude Code (`engine: "claude"`) and Codex CLI (`engine: "codex"`) as runtime engines on the same session transport as `agy`, always running with permission checks and sandboxing skipped, with conversation resume, crash recovery, `/model`, and `gajaeway setup --engine claude|codex`

- **monitors**: Add an opt-in pre-author change check (`trigger.preAuthorCheck: "json-v1"`) that lets script monitors without `continuousCoverage` skip model authoring when a complete observation is unchanged (#1119)
- **cli**: Show the planned action for each file in `gajaeway spawn --dry-run`, also exposed as `planned` in `--json` output (#1120)
- **work**: Let the local operator dispose a lane whose session the broker disowned without exit proof, with the audited `--accept-unproven-exit` override (#1103)

### Deps
- **gateway**: Pin GJC 0.24.3 (a patch update within the verified 0.24 contract, replacing 0.24.1), which admits Anthropic OAuth tool calls by canonical name (#1078)

### Fixes
- **build**: Compile the standalone binaries with `--no-compile-autoload-dotenv` and `--no-compile-autoload-bunfig`, so a compiled binary no longer reads `.env` or `bunfig.toml` from the current directory and a repository cannot inject `GAJAEWAY_*` or other environment variables into it
- **cli**: Reject project-dotenv `GAJAEWAY_BIN_DIR`, `GAJAEWAY_LAUNCH_AGENTS_DIR`, and `GAJAEWAY_GJC_VERSION_TO_PIN` selectors in restart-stack launch and worker paths, keeping explicit launcher values trusted through the restart receipt
- **docker**: Install the GJC release pinned by the gateway manifest, downloading its binary and checksum directly instead of running the installer from `main`, so the build needs no GitHub API request
- **gateway**: Hold a monitor event whose CLI-engine turn (`agy`, `claude`, `codex`) ended without a result, such as one cut off by a restart, instead of authoring it a second time
- **monitors**: Let a newer finished dedupe slot supersede older persisted slots, and count and log recovery-coalesced skips in the cron skipped total and summary (#1099)
- **relay**: Correct the pairing-session retention comment to state that a failed credential write ends the run instead of being retryable (#1099)
- **cli**: Harden `gajaeway up`/`down`: drop the invocation-cwd `dist/` binary fallback, hold the lifecycle lock through setup/spawn, and send `gateway.shutdown` only to the socket recorded for a verified up-managed daemon (#1097)
- **discord**: Join the existing thread when another bot wins the thread-creation race, instead of answering beside it in the parent channel, and give the turn the thread's earlier messages (#1064)
- **monitors**: Reject authored notes that end in a bare silence token, and keep the chunks of one large cron catch-up from superseding each other (#1118)
- **monitors**: Replay only the newest missed cron slot for `burstPolicy: dedupe` monitors after downtime, and stop sending owner DMs for lost deliveries unchanged for more than seven days (#1090)
- **gateway**: Verify that an `agy` compaction reduced the context, and move the conversation to a fresh session after two consecutive compactions without effect (#1091)
- **gateway**: Keep follow-ups queued during a per-turn `agy` turn without logging a steering error, and log idle observer and recovery sweeps at `debug` (#1092)
- **cli**: Report a denied gateway socket connection as a permission error instead of a stopping gateway (#1089)
- **cli**: Publish `gajaeway spawn` persona files atomically, and describe repository `AGENTS.md`/`CLAUDE.md` files as untrusted content in the generated workspace guidance (#1104)

## [0.7.1] - 2026-12-30

### Features
- **onboarding**: Add one-line standalone binary installer (`scripts/install.sh`) installing `gajaeway`, `gajaeway-gateway`, and channel adapters (`adapter-slack`, `adapter-discord`, `adapter-telegram`) from GitHub Releases (#1095)
- **cli**: Add `gajaeway up` / `gajaeway down` single-command employee launcher & clean shutdown (auto-runs setup, scans the workspace via `gajaeway spawn`, starts broker + daemon + configured channel adapters, persists managed PIDs, and prints live readiness status) (#1095)
- **cli**: Add `gajaeway spawn` deterministic workspace scanner that discovers local git repositories (default roots or `--scan-dir`), inspecting repo stacks/lockfiles, git remote/branch/latest-commit time, `AGENTS.md`/`CLAUDE.md`/`.github/workflows` presence, git owner identity, detected runtimes, and configured adapters to write `workspace/SOUL.md`, `workspace/USER.md`, `workspace/AGENTS.md`, and `workspace/spawn-plan.json` (with suggested proactive monitors) (#1095)
- **docs**: Streamline `README.md` and `README.ko.md` Quick Start around the 2-line `install.sh` + `gajaeway up` onboarding flow (#1095)

## [0.7.0] - 2026-12-29

### Upgrade notes
- The database schema moves from 71 to 72 (adds nullable `monitors.canonical_repository`). Take a backup before upgrading.
- The GJC runtime pin moves from 0.23.3 to 0.24.1. Existing deployments can also cut over to the new Antigravity CLI (`agy` ≥ 1.6.0) backend without losing memory, monitors, or channel bindings via `gajaeway-gateway cutover --agent-dir <agyStateDir>`.

### Features
- **gateway**: Add pluggable Antigravity CLI (`agy` ≥ 1.6.0) runtime engine (`engine: "gjc" | "agy"`) with attached/detached server modes, per-turn stream-json transport, live `/model` switching, broker authority cutover, and full Slack/Discord/Telegram parity (#1009, #1073)
- **onboarding**: Add 1-click Slack App Manifest setup (`gajaeway setup --slack-manifest [--open]`), browser opener helper, and hosted OAuth + WebSocket relay (`gajaeway connect slack`, private `@gajae-gateway/relay`, and `adapter-slack` relay transport) (#1076)
- **docs**: Reposition `README.md` and `README.ko.md` around *Agent to Employee* — work-first team agent, plain-Markdown memory, and portable runtime backends (#1074)
- **gateway**: Add opt-in, duplicate-safe automatic mirroring of a thread-root summon's finished answer to its parent channel root (`threadSummonMirror`), through the ordinary cross-post ledger

### Fixes
- **monitors**: Harden stalled-session recovery across restarts, stop losing slots behind busy sessions, and replace stuck busy sessions on unchanged progress (#1069, #1071, #1072)
- **gateway**: Unify execution-end proof revalidation, route terminal-null persisted end proofs through revalidation, and match broker exit diagnostics to PID (#1068, #1070)

## [0.6.0] - 2026-12-27

### Upgrade notes
- The database schema moves from 64 to 71. Take a backup first: 0.5.x refuses a database that has been opened by 0.6.0. The GJC pin stays at 0.23.3.

### Features
- **work**: Lift work quarantines with an audited, append-only operator record. A lift requires operator authority and proof that execution ended, and a later broker cutover quarantines the lane again (#1022)
- **ops**: Report when each active degraded gate was first and last observed in `ops.cycle` (#867)
- **ops**: Report the 24-hour first-attempt monitor bind failure rate in the census (#748)

### Performance
- **gateway**: Scale the store, secret guard, orchestrator, wire protocol, adapters and memory pipeline toward 1,000 concurrent users and 100,000 sessions. Schema 71 adds the covering and partial indexes this needs (#1053)

### Features
- **gateway**: Add opt-in, duplicate-safe automatic mirroring of a thread-root summon's finished answer to its parent channel root (`threadSummonMirror`), through the ordinary cross-post ledger

### Fixes
- **gateway**: Answer again in conversations idle long enough for GJC to drop their session. The stored session was kept and its credential check refused every message until an operator ran `/new` (#1057)
- **gateway**: Close regressions found while reviewing the high-scale work before release: a cancelled capacity waiter could stall a live conversation, base64 copies of a live session token were not redacted, and a memory intent scheduled twice was committed twice (#1056)
- **memory**: Keep the autolink sweep from blocking the gateway event loop. On a 5,600-note corpus it held the gateway at full CPU until the liveness probe restarted it (#1051)
- **lanes**: Skip settled lane history in recovery passes instead of validating every lane ever run (#1052)
- **memory**: Recover missing capture content and redrive quarantined memory intents (#1013)
- **gateway**: Bound healthcheck restarts, drain monitor work on shutdown, and expose restart history (#998)
- **gateway**: Name the main-thread operation behind watchdog stalls and log event-loop lag (#1047)
- **gateway**: Recover stuck requester-answer deliveries without repeating one that may already be visible (#1028)
- **gateway**: Validate and acknowledge durable broker exit receipts on held turns, on GJC versions that provide them (#970)
- **gateway**: Rebind conversation sessions after trusted runtime-owned rebindable terminal failures such as `managed_append_identity_mismatch`, without replaying the failed turn or rerouting queued messages (#1026)
- **gateway**: Permit only the verified canonical GJC 0.23.1+ `retire_oauth_rejected_refresh_attempt_on_complete` trigger when provisioning the broker agent store, and fail closed for unknown or altered definitions (#728)
- **gateway**: Recover result text from the session transcript before falling back to a placeholder (#924)
- **gateway**: Carry the conversation language into internal prompts, guard replies in the wrong language, and localize handoff notices from the source conversation (#852, #1042)
- **work**: Surface live helper jobs when a work lane resumes (#1027)
- **work**: Accept a broker-deleted session as proof that an attempt ended when disposing a lane (#1023)
- **monitors**: Hold protocol-invalid authoring responses until their side effects are proven (#1016)
- **monitors**: Treat routine silent success as coverage, not failure (#938)
- **monitors**: Apply the retry-budget schema to databases created by 0.5.6 (#1012)
- **cli**: Wait a bounded time for post-restart cycle gates and report blocked ages (#867)
- **discord**: Send a deterministic nonce on message creation so a retry cannot post twice (#1038)

## [0.5.7] - 2026-12-21

### Fixes
- **gateway**: Send authenticated `session.create` and `session.resume` requests via stdin. GJC 0.23.3 rejected the inline session token with `usage` in 0.5.6. The GJC pin and database schema are unchanged from 0.5.6 (#1015).

## [0.5.6] - 2026-12-20

### Features
- **work**: Enforce no-merge with a lane-scoped GitHub credential guard that blocks `gh pr merge`, merge API endpoints, and merge GraphQL mutations in lane shells (#571)
- **work**: Append opt-in related gajae-commons candidates to lane prompts when `work.commons.enabled` is set (#653)
- **work**: Add `gajaeway work queue` for a durable, daemon-owned queue that starts lanes when slots free, with `add`, `list`, `remove`, and `limit` operations (#919)
- **work**: Add a read-only lane progress view from the lane's session transcript (#816)
- **work**: Retain undeliverable no-target lane reports for authorized recovery (`work reports list|recover|resolve`), and emit actionable private owner hold events independently of the report destination (#942, #945)
- **work**: Track explicit `work start --request` answer obligations beyond lane settlement and expose `work answers list|resolve` (#946)
- **work**: Run an optional `work.completionCheck` command for explicitly trusted local worktrees before settling a completed lane (#803)
- **gateway**: Add `ops.cancelInbound` for exact-ID operator cancellation of unbound pending inbound rows (#661)
- **gateway**: Add `/monitor model <name|id> [<model>|default]` to inspect and change a monitor's model from chat with owner authorization, replay receipts, and durable model-clear session resets (#996)
- **gateway**: Localize gateway system notices to the conversation language with English fallback (#841)
- **gateway**: Add platform message ID aliasing for thread roots across Slack, Discord, and Telegram (#894)
- **gateway**: Deliver inline button presses (`callback_query`) from the Telegram adapter (#917)
- **gateway**: Deliver only answers to human steers mid-turn instead of work narration, with durable held-output recovery for suppressed mid-work text (#916)
- **gateway**: Add a bounded idle observer discovery snapshot for persona recovery sweeps (#943)
- **monitors**: Default `reportTo` to the delivery channel unless explicitly configured or opted out, and add explicit publication modes including internal-only `none` (#840, #921)
- **monitors**: Add opt-in change-only publication backed by stable fact keys and revisions (#932)
- **monitors**: Persist explicit native `trigger.coverageCheckpoints` and validate coverage intervals for cron, script, and watcher triggers (#966)
- **adapter-slack**: Support voice clips in and spoken replies out with provider-agnostic per-user voices (#824)
- **cli**: Authenticate GitHub release lookups with `GH_TOKEN` or `GITHUB_TOKEN` and report API rate limits (#984)

### Deps
- **gateway**: Pin GJC 0.23.3 (a patch update within the verified 0.23 contract, replacing 0.23.0)

### Fixes
- **gateway**: Resolve service pin candidates from the wired binaries first, serialize install/repair/restart leases, and resolve one home for CLI sockets, services, and update leases (#762)
- **gateway**: Exclude bot reactions, including the gateway's own presence markers, from unread conversation context and retire unclassifiable pre-migration reaction rows (#986)
- **gateway**: Migrate the database to schema 64, retiring unclassifiable legacy reaction rows and recording the `/monitor` command cutover (#986, #996)
- **gateway**: Give provider-specific remedies in turn-failure chat notices while preserving provider codes and quota evidence (#782)
- **work**: Start `awaiting_checks` only when the lane's HEAD moved past its admission head, and bind a discovered PR only for that exact commit (#727)
- **work**: Scope directives per attempt and reconcile unconfirmed directive delivery after restart (#761)
- **work**: Keep unsaved lane work on plain `work retire`: refuse cleanup when uncommitted files or unpushed commits would be deleted (#997)
- **work**: Queue agent-run notices instead of steering them into a running turn, so later human messages still steer and the notice runs as its own turn (#982)
- **work**: Deliver silent lane reports once and pin per-attempt report parents instead of retrying forever (#925)
- **gateway**: Track and diagnose first-attempt monitor bind timeouts per CLI operation, and rebind a monitor origin after repeated consecutive bind timeouts (#749, #781)
- **gateway**: Pass stale escalated retired holds whose hosts are proven exited through restart drain, diagnose socket reattachment timeouts without extending the deadline, stage update binaries in fresh inodes, and defer replayable terminal replies during drain (#860, #868, #869, #870)
- **gateway**: Retry submission-phase `agent_busy` with bounded backoff and keep update restarts coherent after a post-stop drain timeout (#989, #991)
- **gateway**: Deliver a turn's late-saved answer once to its thread (#922)
- **gateway**: Bind `session.close` to the broker's endpoint authority so lifecycle-ledger rows are evictable (#958)
- **gateway**: Settle awaited-work yields without offering a resend and recognize durable tool-boundary yield markers (#993, #995)
- **gateway**: Do not copy rotating OAuth refresh tokens into the broker agent store during provisioning (#729)
- **monitors**: Bound scheduled prompt waits, coalesce stale queued slots, bound unresolved scheduled readback retries, and capture generic Error cause chains in `authoring_turn_failed` details (#956, #964, #1003)
- **discord**: Dedupe inbound ids before image preparation so recovery re-walks no longer consume the image budget (#1001)

### Tests
- **gateway**: Make guest-policy polling timeouts diagnosable (#988)
- **gateway**: Answer the close-authority lookup in the resume harness fixture (#1002)

### Chores
- **ci/cd**: Align with the branch strategy and support GitHub-native stacked PRs (#693, #1000)

## [0.5.5] - 2026-12-16

### Features
- **console**: TUI core library with ANSI rendering, keyboard and secret input, text and select inputs, progress bar, table, and secret redaction utilities (#683)
- **gateway**: Block direct `gjc` session spawns from gateway sessions through an ActionGuard floor that steers agents to `gajaeway work start`, isolate refused monitors on startup, and block `--tmux` launches (#681)
- **gateway**: Enforce Slack guest account policy at the gateway with `drop`/`allow` decisions from `slack.guestPolicy`, adapter-reported `member`/`guest`/`unverified` trust, owner exemption, and allow/deny lists (#897, #898)
- **monitors**: Opt-in `continuousCoverage` for webhook monitors records explicit producer-declared coverage intervals, persists and reconciles coverage gaps without replaying effects, exposes them through `monitor.inspect.coverage`, and accepts bounded local-operator evidence through `monitor.coverage.resolve`; migrates the database to schema 46 (#938, #950)

### Fixes
- **work**: After a final session bind failure, a repository-backed work lane with no attempts enters a durable `awaiting_operator` hold with the failure cause instead of staying `running`; the worktree and idempotency key are retained, and `work start <name> --resume "<task text>"` records the first real attempt only after binding succeeds (#974, #978)
- **gateway**: Bound sweep CLI reads to one process-wide read slot at background priority and serialize persona and lane reconcile sweeps, so background probes no longer compete with live turns or exhaust the command pool (#812)
- **gateway**: Send the session bootstrap again after a compaction or context shrink instead of only on the first send of an origin epoch (#963)
- **gateway**: Stop retrying a torn relay for status reads after a confirmed `RelayClosedError`, probe replacement handles again, and clear the unavailable state after a successful read; a relay timeout falls back to the CLI without disabling the relay (#969, #979)
- **gateway**: Log routine `work_report`, `work_parent_resolved`, and relay-unavailable fallbacks at info/warn instead of error (#971, #972)
- **gateway**: Treat a missing `origin` remote as not pushed instead of unknown push status, so work lanes without an origin do not sit in `awaiting_checks` (#794, #795)
- **work**: Canonicalize the managed lanes directory with `realpath` after creation and make `managedLaneWorktreePath` symlink-aware so the session bind cwd matches the host canonical path (#975, #977)
- **monitors**: Require the completion projection before authoring a late recovered operation, so cancelled, `max_tokens`, or refusal turns are not authored and delivered (#704, #760)
- **monitors**: Never let a late `[SILENT]` replace an already-authored monitor answer (#809, #842)
- **inbox**: Reconcile aged bound/accepted dispatch-pending inbox items with durable admission receipts, one private owner notice on held items, and fail-closed binding and epoch checks, without blind replay (#935, #951)
- **discord**: Preserve completed inbound message identity across retention so a later duplicate or backfill does not create a fresh recovery turn (#962, #965)
- **memory**: Hold the rules index to the session bootstrap byte ceiling in memory audit and de-bloat (#961)
- **cli**: Add `gajaeway ops cycle --wait SECONDS --json` for post-restart callers to wait for gate recovery without suppressing gates (#867, #960)
- **cli**: Restore the old broker when an update drain fails after the broker was stopped (#929, #931)
- **cli**: Retry silent status handshakes within the existing deadline, cap hello attempts by remaining backoff, and never replay `status` (#865, #967)

### Deps
- **gateway**: Pin GJC 0.23.0 and raise the verified contract ceiling to 0.23; the 0.23.0 pin includes upstream session/broker performance and idle-host release changes (#978)

### Tests
- **discord**: Await gateway negotiation before signaling shutdown in the CLI test fixture (#955)

### Chores
- Back-merge main (0.5.4) into dev (#959)

## [0.5.4] - 2026-12-13

### Features
- **work**: `gajaeway work dispose <name> --op-ref REF --reason TEXT --evidence REF --key KEY [--dry-run]` (and the `work.dispose` RPC) records an audited terminal disposition for an unbound `awaiting_operator` lane with a settled attempt. It is accounting, not task success or report delivery, and never closes a session; an identical retry returns the original disposition. Migrates the database to schema 44 (#941, #944)
- **monitors**: An importable producer recipe for change-driven webhooks (`scripts/change-driven-monitor.ts`): it skips a run only on complete trusted proof that nothing changed since a verified processed checkpoint, and records every skip (#940, #948)

### Fixes
- **gateway**: Reclaim free database pages with incremental vacuum (one-time `VACUUM` on first open, then bounded steps while more than 25% of pages are free), report page and freelist counts in the census, and keep context row ids stable through it, which migrates the database to schema 45; routine retention progress is logged at info level (#678, #680)
- **gateway**: Once an origin's poisoned-create rotation budget is spent, hold `session.create` (`session_create_held`) instead of sending a new create on every retry (#909)
- **gateway**: Judge the broker heartbeat by its observed advance on the monotonic clock, so a stepping wall clock no longer makes a healthy broker look stale (#912, #913)
- **gateway**: Give the dead-session sweep probe its own pool queue budget, so a busy gjc command pool no longer times the probe out before it runs, and keep sweeps from overlapping (#928)
- **gateway**: Tell Discord sessions which directories the adapter uploads `MEDIA:` files from; the adapter reports its `mediaDirectories` in the hello (#731, #923)
- **monitors**: Opt-in `Idempotency-Key` for webhooks with a durable admission receipt: a duplicate returns the original event, a changed payload answers 409, and `GET` on the same route reads the receipt (#947, #952)
- **monitors**: After a binding moved, author a failed turn again only when every member of the original batch has durable no-send evidence for the old session and operation (#910, #918)
- **monitors**: Validate a cron schedule on write, and skip an invalid stored monitor at start instead of exiting (#724, #726)
- **memory**: Capture up to 16,000 code points of user and reply text in the daily log and mark any cut with `[cut: N more characters]` (#906)
- **cli**: `gajaeway work retire <name>` exits 1 when the retirement is refused (#666, #954)

### Docs
- **monitors**: Evaluate the safety and resident cost of reclaiming idle monitor hosts (#953)

## [0.5.3] - 2026-11-29

### Fixes
- **gateway**: Include the thread root in a thread's first turn context (#890, #891), and keep a thread open when its root's mention arrived as an edit (#888)
- **gateway**: Keep confirmed recent replies scoped to their canonical origin when a thread has no root (#900)
- **gateway**: Hold a saved turn whose result is not a completed authoring turn (refusal, `max_tokens`, cancellation, missing receipt) instead of delivering its body, and probe the given-up backlog one operation per sweep behind a durable cursor so it no longer delays open events (#827)
- **gateway**: Keep owner identity independent of a channel's `ownerTarget`, falling back to the adapter-reported owners when the target has no peer (#901, #902), and reject explicit owners on non-chat targets (#904)
- **gateway**: Keep one pre-send compaction barrier per session, and after repeated unresolved runs rotate the epoch to a fresh session with one notice to the origin (#875)
- **gateway**: An uncorrelated end or idle broadcast no longer resets a turn's stall handling (#879) or extends a request's activity lease (#882)
- **gateway**: End a preset model failure that is not transient after a bounded number of attempts instead of retrying forever (#895, #896)
- **gateway**: Retire size-rolled monitor sessions with GJC's idle-fenced `session.close` (`ifIdle: true`); a busy session keeps its retirement record for a later pass. The broker operation journal records the idle-fenced close as its own kind, which migrates the database to schema 43 (#874)
- **gateway**: Pass `GAJAEWAY_HOME` to broker sessions so `gajaeway` inside a session reaches the live home; `broker.env` may no longer set it, and the broker systemd unit no longer imports `broker.env` (#881)
- **cli**: Flip the GJC pin only after the broker restart succeeds (#876, #878), and keep the flip when a manual restart started the new broker but its verification failed (#883, #884)
- **memory**: Index subject-named axes as trees, and report every entry dropped by a cap (#893)
- **release**: Build release binaries with Bun 1.4.4, because Bun 1.4.0 left darwin-arm64 binaries with invalid signatures that macOS killed on launch (0.4.4 through 0.5.2); every darwin binary is now re-signed, verified, and launched before packaging (#889)

## [0.5.2] - 2026-11-23

### Deps
- **gateway**: Pin GJC 0.22.0 and raise `VERIFIED_GJC_THROUGH` to 0.22; the live contract test (`gjc-contract.e2e.test.ts`) passes on 0.22.0

### Fixes
- **gateway**: `gajaeway work status <name>` returns the ledger state when the lane's GJC host is gone instead of throwing `status_unavailable` (#836, #837)
- **gateway**: Store a `/model` choice only after GJC accepts it, and answer permanent failures (#861)
- **gateway**: Default the `/model` owner to the Discord application owner (#871)
- **gateway**: Log routine retention sweep results at info level (#838)
- **adapter-slack**: Give a thread rooted at the bot's own message its own session (#854); keep the legacy mute fallback, attribute file-share reactions to their origin, and bound the root lookup (#858)
- **docs**: Correct the lane cap default, the build binary list and broker signals (#855)

## [0.5.1] - 2026-11-18

### Deps
- **gateway**: Pin GJC 0.21.0 and raise `VERIFIED_GJC_THROUGH` to 0.21 (#835, #839)

### Fixes
- **gateway**: Park an escalated retired hold whose session host stays not live, with its process gone, for `sessions.retiredHoldAbandonMs` (default 24 hours) while its operation state stays unknown: it stays tracked and its late answer is still delivered, but it is probed hourly instead of every minute, so accumulated dead holds no longer saturate the CLI pool and stall live turns on `broker_unavailable`. A parked hold is never closed on that evidence, never resent, and gets no second notice. (#785)
- **gateway**: Rebind sessions to the new default model on config reload (#798, #799)
- **gateway**: Settle deterministic `model.set` failures (#829, #830)
- **gateway**: Detect undelivered sends and fail the attempt on `transport_unavailable` with unknown status (#790, #792)
- **gateway**: Probe the stall cutoff's reply proof before stopping the host (#805)
- **gateway**: Restart drain passes escalated holds whose host has exited, requires a status report for the held operation, bounds host probes by the drain deadline, and treats zombie hosts as exited; a failed inspect invocation is never host-exit evidence (#811)
- **gateway**: Give pre-send compaction GJC's full request budget (#808)
- **gateway**: Emit an operator alert for a broker startup wedge (#800, #801)
- **gateway**: Keep a repeated pending WATCH silent instead of reporting failure (#825)
- **gateway**: Surface missing terminal receipts instead of holding forever; pending lane output reports `final_response_pending` (JJO-2053, #784)
- **gateway**: Allow opting the preboot memory monitor seed out (JJO-1999, #776)
- **gateway**: Name send-path invariant errors so their cause is recorded (#657, #664)
- **gateway, cli**: Atomically retire coalesced batch pointers, persist terminal recovery, and enforce target-release GJC pins (#822, #823)
- **work**: Preserve unresolved execution and authorize isolated successors (#701); preserve authenticated prompt refusal diagnostics (#679)
- **cli**: Explain uncertain work admission after a disconnect (#709)
- **adapter-discord**: Keep replies in their thread and report the exact delivery failure; classify archived-thread refusals and transient reopen failures (#813)
- **adapter-discord**: Gate `/model` and its autocomplete to the owner and defer the slash reply (#796, #807)
- **adapter-slack**: Dedupe inbound ids before paying for image preparation (#819)
- **adapters**: Stop posting the internal image resize/compress notice into chat (#831, #832)
- **release**: Make the npm release resumable by checking the registry before publish, and apply dist-tags to already-published packages on resume (#791, #818)

## [0.5.0] - 2026-11-11

### Deps
- **gateway**: Pin GJC 0.20.0 (#786)

### Fixes
- **gateway**: Allow forced retire of idle open attempts as operator abandonment (#779)
- **gateway**: Don't post failure notice when stall cutoff finds properly concluded reply (#769)
- **gateway**: Keep an accepted authoring turn whose status is unknown (#746)
- **gateway**: Escalate holds on live-but-unresponsive hosts and surface lane-report backlogs (#767)
- **gateway**: Escalate terminal_uncertain/ambiguous holds and dedupe alternating reasons (#773)
- **delivery**: Drop a malformed Discord reply target instead of losing the reply; validate reply targets and handle Discord 50035 errors (#763, #764)
- **adapter-slack**: Keep the native working status on DM turns (#754)

### Features
- **gateway**: Opt-in per-monitor session roll on observed context size; retire size-rolled sessions through the broker's journaled `session.close`, preserving transcripts but aborting active work; retirement records survive monitor removal and restart, and are swept on later fresh dispatches and the gateway's 60-second monitor reconcile (#738)
- **adapters**: Forward static PNG/JPEG attachments from Discord, Slack, and Telegram as durable native model inputs through the `chat.images` capability; persist inbound image rows in schema 42 and keep non-native formats as attachment descriptions (#775)
- **adapter-slack**: Complete command routing, interactions, and delivery lifecycle; route explicitly bot-addressed session commands through gateway authorization without creating a top-level mention thread; dispatch Socket Mode interactive envelopes, preserve panel origin and underscore-containing option ids (#777)
- **adapter-telegram**: Send persona Markdown as Telegram HTML, split without breaking tags or entities; syntax the renderer cannot place exactly stays literal text; a retried multi-chunk reply resumes after chunks already accepted and respects Telegram flood-control (#774)

## [0.4.4] - 2026-11-04

### Fixes
- **gateway**: Pin GJC 0.19.3, which bounds and rotates the session-index rejection audit log, exits a broker wedged on a stalled discovery write, and keeps publication liveness SIGKILL off a full stderr (#752)
- **docs**: Move an oversized pre-0.19.3 `index-audit.jsonl` aside before the first 0.19.3 start, since 0.19.0 re-read the whole log at host startup (#752)
- **cli**: `services install|repair` installs and verifies the pinned GJC from the checkout (or the manifest beside release binaries) before writing service definitions, and fails instead of falling through to another pin (#753)
- **gateway**: A lane started from a monitor turn reports to the monitor's channel target (#739)
- **gateway**: Keep the authoring-turn pointer through a lease-fenced update, retire it in the same transaction as the `dispatched` transition so a stale attempt cannot erase a successor's pointer, and retire it before throwing on an empty response (#743, #744)

## [0.4.3] - 2026-11-03

### Fixes
- **cli**: `gajaeway update` with `SHELL` unset no longer assumes `/bin/zsh`; it tries the passwd shell, `/bin/bash`, then `/bin/sh`, and falls back to the default PATH instead of exiting 1 after the release is installed (#734)
- **adapter-discord**: A reply with a refused `MEDIA:` attachment still sends its text plus a `(file not sent: …)` note, without exposing host paths (#730)
- **gateway**: An uncorrelated `agent_end` is no longer treated as owned terminal evidence (#733)

### CI
- Move darwin-arm64 runners off the retiring macos-14 image (#732)

## [0.4.2] - 2026-10-29

### Features
- **work**: Standing operator directives reach running and later lanes (`gajaeway work directive`) (#604)

### Fixes
- **gateway**: A held restart drain reports not-ready with its restart id; an inherited drain is held and reported at boot instead of silently fencing dispatch (#713)
- **gateway**: Escalate an unresolved hold on a retired epoch too, and bound status polling on escalated retired holds (#705, #715)
- **gateway**: Make `work.start` admission visible and idempotent across a caller timeout (#707)

## [0.4.1] - 2026-10-27

### Fixes
- **gateway**: Gate `ops cycle` and repair-step `monitor_failed` event isolation and require a submitted-turn repair base (#712)
- **gateway**: Suppress `broker_unavailable` when the broker is visible but unreachable and surface what caused the failed endpoint fetch (#714)

## [0.4.0] - 2026-10-26

### Features
- **gateway**: Ledger operator directives (`/directive`) with outcomes and durable routing; directives reach monitors (#694, #695)
- **gateway**: `gajaeway stop` waits for stalled-turn repair and drains turns (#710)
- **gateway**: Deliver a monitor's *inferred* outcome from a still-valid cached result when GJC cannot be reached (#706)

### Fixes
- **gateway**: Pin GJC 0.19.0 (#663)
- **gateway**: Announce stack restarts to active conversations ("restarting", then "back online" or "restart cancelled"), configurable via `restartNotice` (#662)
- **gateway**: Default daily memory de-bloat cron for Markdown memory files over 100KB (#651)
- **gateway**: Suggest gjc-listed models in `/model set` autocomplete (#647)
- **telegram**: Upload `MEDIA:` file deliveries with `sendPhoto`/`sendDocument` (#639)

### Fixes
- **gateway**: Preserve native operation authority across recovery and persist confirmed stalled-host exits (#652)
- **gateway**: Preserve a busy refusal across restart without replay (#644)
- **gateway**: Fence observer settlement and drain relay teardown (#640)
- **gateway**: Skip journaling no-op attempt updates, compact superseded `attempt_updated` rows, and report journal size in census (#648, #649, #650)
- **gateway**: Bound journal retention sweeps to O(batch) so compacting a multi-million-row journal never blocks the gateway (#671)
- **gateway**: Include the top-level error message in failure details (#657, #660)
- **memory**: Bound memory git by a deadline and never wait on Bun reporting its exit (#656)
- **telegram**: Key inbound messages by chat-scoped Telegram ids so reactions resolve (#655)
- **adapter-slack**: Answer an @mention that invited the bot into the channel (#645)
- **adapter-slack**: Do not open an empty thread for a root-message status line (#658)

## [0.3.4] - 2026-10-21

### Fixes
- **gateway**: Report force-ended checks cycles atomically so a parent receives exactly one cycle conclusion (#641)

## [0.3.3] - 2026-10-20

### Features
- **gateway**: `[SHUTUP]` mutes a thread durably until a mention or reply-to unmutes it (#625, #626)
- **gateway**: Ask a UI elicitation through chat with gateway capabilities advertised (#619, #620)

### Fixes
- **gateway**: Bound lane git commands and add an event-loop watchdog (#615, #616)
- **gateway**: Recover repeated monitor prior-run failures (#627, #629)
- **gateway**: Resolve awaiting-checks PRs by pushed head SHA (#628, #630)
- **gateway**: Reconcile missing and saved receipts with runtime evidence; fence native restarts (#635, #637)
- **gateway**: Observe worker activity after relay reconnect (#636)
- **gateway**: Keep Discord channel lane reports at root (#634)
- **gateway**: Replay the work journal on boot and drop caller session-create retries (#567, #568, #586, #597)
- **gateway**: Monitors execute first instead of re-planning (#369, #623)
- **monitors**: Detect paraphrased contract echoes (#632, #633)
- **cli**: Hermetic restart-stack and order-independent gjc-install tests (#621, #622, #638)
- **docs**: Align README with implemented setup and runtime (#631)

## [0.3.2] - 2026-10-18

### Features
- **gateway**: Block-form `HANDOFF`/`SEND` routing tokens anywhere in a reply, many per turn; `SEND`/`REPLY:<channel>` post cross-room (#614)
- **gateway**: Report functional readiness (#608)
- **gateway**: Intent-first broker operation journal and broker readiness wait for `work.start` (#568, #570)

### Fixes
- **gateway**: Pin GJC 0.18.12 (#617)
- **gateway**: Re-prompt the persona after runs the runtime started on its own (#612)
- **gateway**: Roll a monitor session after a wedged prompt submission (#611)
- **gateway**: Terminalize stalled persona turns (#596, #599)
- **gateway**: Drain persona turns before shutdown (#601, #605)
- **gateway**: Recover invalid model creates and drain restarts (#602, #607)
- **gateway**: Diagnose monitor dispatch failures (#600, #606)
- **gateway**: Fix work lane checks lookup and retirement (#595, #598)
- **broker**: Measure the watchdog window in awake time, not wall time (#610)
- **discord**: Keep fenced `MEDIA` examples as text (#613)
- **slack**: Preserve mrkdwn link syntax (#593, #594)

## [0.3.1] - 2026-10-15

### Fixes
- **gateway**: Reap SDK session hosts with the broker on watchdog restart so replacements do not crash-loop (#573, #587)
- **gateway**: Page `ops cycle` session details so large homes stay under the 1 MiB frame limit (#574, #585)
- **gateway**: Use BSD `ps -E` so the boot reaper runs on macOS (#583)
- **gateway**: Settle a removed monitor's waiting events and slots (#576)

### Features
- **gateway**: Name provider policy refusals in the delivered turn failure (#575)

## [0.3.0] - 2026-10-15

### Features
- **gateway**: Redact secrets from every chat-bound frame for enhanced security [sionic-gajae]
- **gateway**: [WAKE:<origin>] token wakes another conversation (#442)
- **gateway**: Auto-wake watched conversations (#442)
- **gateway**: Rotate idle persona sessions on dev
- **telegram**: Forward inbound photos and files so the persona can read them
- **discord**: Send explicit local file attachments
- **monitor**: Inject results into conversation sessions
- **gateway**: Durable work journal for crash recovery (#567) with schema v36
- **cli**: Install release package manifest on update

### Fixes
- **gateway**: Harden awaiting-checks recovery and verify checks against current remote head
- **gateway**: Restore putLaneReport idempotency for awaiting_checks consumption
- **gateway**: Hold lanes until checks settle and settle merged checks + aborted parents
- **gateway**: Prevent collateral quarantine of healthy lanes
- **gateway**: Avoid completion without check evidence
- **gateway**: Include CI log tails in repair retries
- **gateway**: Preserve census diagnostics for quarantined work
- **gateway**: Bound CI log redaction and report observed heads
- **gateway**: Base the cutover exemption on post-cutover admission evidence
- **gateway**: Treat origins unbound by a broker cutover as history in ops.cycle
- **protocol**: Treat a mentioned [SILENT] as prose, not a silence directive
- **cli**: Skip services with missing binaries (#523)
- **cli**: Bootstrap unloaded macOS LaunchAgents (#524)
- **discord**: Restrict outbound media paths
- **gateway**: Log and surface the cause of work lane bind failures (Fixes #379) (#387)

### Merged from main
- **gateway**: Service directory check treats embedded module root correctly (#579 bunfs fix)
- Back-merged v0.2.1-v0.2.3 hotfixes into dev

## [0.2.3] - Previous release
