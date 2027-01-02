# Monitors

A monitor turns an external or scheduled signal into a Gajae-authored event. It has a name, one trigger, a non-empty list of declared event types, an optional burst policy, and at most one external channel-delivery target. A cron is simply a monitor whose trigger is periodic.

## Default memory monitors

By default, boot seeds `memory-canonicalize`, `memory-audit`, and `memory-debloat` once per database. To skip this before the first boot, put the following in `$GAJAEWAY_HOME/config.json`:

```json
{ "schemaVersion": 1, "memory": { "seedDefaultMonitors": false } }
```

This restart-required boolean skips only default creation, not the monitor runtime. It does not disable, delete, or otherwise change existing monitors (including previously seeded defaults and custom monitors). With a fresh database, no default monitors or seed markers are created, including on subsequent boots. Set it to `true` or omit it and restart to seed normally later. Existing seed markers still apply: removed defaults are never resurrected and disabled defaults stay disabled.

## MonitorSpec and triggers

`gajaeway monitors add --json` accepts the `MonitorSpec` shape from `@gajae-gateway/protocol`:

```json
{
  "name": "weekday-review",
  "trigger": { "kind": "cron", "schedule": "30 8 * * 1-5", "timezone": "Asia/Seoul" },
  "eventTypes": ["review.due"],
  "burstPolicy": "dedupe",
  "instruction": "Read the open review queue, pick the oldest item, and post a one-paragraph verdict.",
  "channelTarget": {
    "origin": { "platform": "discord", "kind": "channel", "conversationId": "1470204268933022023" },
    "mentionUserIds": ["1468532331001413743"]
  },
  "reportTo": { "platform": "discord", "kind": "channel", "conversationId": "1470204268933022023" },
  "enabled": true
}
```

`instruction` is the per-monitor execution instruction. The authoring prompt opens by telling the event session to do the work with its tools before replying, then gives the instruction as the `Task:` line, followed by the built-in maintenance guidance for its event types. The JSON `{eventId, note, deliver}` response contract comes last: `deliver` is a required boolean and the note must report what was actually done and found with at least one concrete evidence marker not already in the event contract (a command result, changed-file path, commit SHA, issue/PR number, URL, or numeric result), not restate the task (#369, #632). `deliver:true` sends the note and requires a non-empty note that is not a silence marker (exact, a leading marker followed by prose, or a closing marker); `deliver:false` records the full note in history (`authored_no_delivery`) and never sends it, so silence is data and never encoded as a `[SILENT]` marker anywhere in the note text. The instruction is optional (at most 4000 characters); a monitor without one falls back to the built-in maintenance guidance, and with neither the prompt has no task line and the session only writes a receipt note. Write it as prose sentences, not a tag bundle: it reaches the authoring session verbatim.

For internal-only reporting, set `"publication":{"kind":"none"}` alongside `reportTo` on add or update. This prevents direct outbox admission and adapter delivery even with a configured `ownerTarget`. `reportTo` alone does not prevent publication. Use `{"kind":"owner"}` to select the configured owner or `{"kind":"target","target":{"origin": …}}` to bind a channel and optional `mentionUserIds`. Check `monitor list` for the effective mode. Legacy `channelTarget` selects target mode; clearing it selects owner mode, not none. Use one routing field per update.

Destination and pings are typed fields, never part of the event type or the instruction. `channelTarget.origin` is where authored notes are delivered; `channelTarget.mentionUserIds` (Discord snowflakes or Slack `U…`/`W…` ids; other platforms reject it) are prefixed to every delivered note as `<@id>` by the gateway, so the author never has to remember who to ping. Optional `reportTo` identifies a chat or loopback conversation whose persona session should also receive each reportable authored note as a durable internal report. `deliver:false` notes and contract-only echoes suppressed by channel delivery are not injected. This is context injection, not a chat delivery: it lets the conversation session know what the separate monitor session did, without posting another message to the channel. `reportTo` defaults to a chat or loopback `channelTarget.origin` and follows it as it changes; specify an origin to pin it, or set it to `null` for one-way delivery that never wakes a session. Monitor execution origins are not valid report targets. Keep `eventTypes` short, stable identifiers that are safe to group by.

`procedureFiles` (optional, at most 8) lists the procedure/doctrine files the monitor follows, relative to `$GAJAEWAY_HOME/workspace` (`memory/ops/...` reaches the memory corpus through the workspace link). The event-type session is long-lived and never re-reads files it saw at session start, so these files are re-read from disk at **every** firing and their current content goes into that firing's authoring prompt. A doctrine edit therefore takes effect on the very next firing, without a session roll or restart. Each file is inlined up to 24 KiB; a larger one is versioned and the session is told to read it from disk. Paths must stay inside the workspace (symlinks may resolve into the memory corpus only); a missing or escaping file is reported, not fatal.

Every event authored with declared procedure files records the versions it was given (`path`, `status`, `sha256`, `mtime`) in `monitor_events.procedure_json`, surfaced as `procedure` on `gajaeway monitors inspect` events, so you can tell a stale-procedure firing from a disobeyed rule after the fact.

`contextRollTokens` (optional integer, 10000 to 2000000) is a per-monitor observed-usage roll threshold, not a hard context limit. Usage is sampled after an answered authoring turn; a count at or above the threshold arms a roll for the next fresh dispatch. Unset by default, it never rolls on size. See the session-context trade-off below.

On update only, `contextRollTokens: null` clears the threshold; creating a monitor with `null` is invalid. Omitting the field from an update preserves its current value.

`changeOnlyPolicy` (optional boolean, default `false`) asks the author to include a stable `factKey` and a `revision` together for change-only channel or owner notifications. Notes without the pair follow normal delivery rules. For each monitor and target origin, a pending delivery reserves each included fact and revision. Repeated observations remain in the event history but are omitted from the message. Validated `factKey`/`revision` pairs are persisted atomically with the authored note, so recovery reserves them before delivering. Confirmation records the last revision per fact using the delivery's original admission; expiry releases the reservation without recording success while preserving the delivery's fact association for manual requeue and confirmation. A changed revision, including a return to an earlier value after a confirmed change, is reportable, and a late requeue cannot overwrite a newer confirmed revision.

Each monitor retains up to 4,096 confirmed origin/fact pairs across all targets, ordered by admission rather than acknowledgement time. An evicted fact is reportable again. Pending reservations are not evicted by this limit.

`overlap` decides what a new fire does while an earlier event of the same monitor still owes an authoring turn (stage `admitted`, `batched`, `dispatched`, or `failed` awaiting retry):

- `queue` (default) admits it behind the predecessor. A monitor slower than its cadence then stacks up and its later reports describe old state.
- `skip` records the fire as the terminal stage `skipped`, naming the in-flight predecessor (`skippedBy` in `monitors inspect`). It never authors, never retries, and writes no `monitor_failures` row: losing the slot is a scheduling outcome, not an error. A skipped cron slot stays claimed, so restart catch-up does not replay it. Use `skip` for watchdogs whose report is only worth reading while it is current.

`burstPolicy` is separate: it has no effect on a fire that lands while a previous turn is still running. During ordinary burst admission it only merges fires that arrive within the same 250 ms admission window; dedupe cron catch-up is separate and admits only the newest missed scheduled slot, recording older due slots as skipped.

The four trigger kinds are:

```json
{ "kind": "cron", "schedule": "30 5 * * *", "timezone": "Asia/Seoul" }
```

Cron schedules use five fields (`minute hour day-of-month month day-of-week`) in the trigger's IANA `timezone`. If omitted, the gateway resolves its host-local timezone when the monitor is added and records that effective zone in the trigger. Set `timezone` explicitly when a schedule must keep the same wall-clock meaning across hosts. Schedule data is a separate RPC projection, not a `MonitorRecord` field. `monitor.list` returns `{ "monitors": [...], "schedules": { "<monitorId>": { "effectiveTimezone": "Asia/Seoul", "nextFireAt": { "local": "2026-08-28 08:30:00", "utc": "2026-08-27T23:30:00.000Z" } } }, "invalid": [...] }`; the `invalid` array lists stored monitors with invalid cron schedules or that fail to load (see MonitorInvalidRecord); it is an empty array when there are none, and gateways older than this field omit it. `monitor.inspect` returns `{ "monitor": ..., "schedule": { "effectiveTimezone": "Asia/Seoul", "nextFireAt": { "local": "2026-08-28 08:30:00", "utc": "2026-08-27T23:30:00.000Z" } }, "recentEvents": [...] }`. A schedule with no upcoming cron fire has `nextFireAt: null`; non-cron schedules have `effectiveTimezone: null` and `nextFireAt: null`.

`monitor.add` and a schedule-changing `monitor.update` refuse a schedule that is not exactly five fields, has a part other than `*`, `N` or `N-M` (with optional `/step`) inside the field range, or never fires (no date matches day-of-month, month and day-of-week together). There is no year field: a one-time reminder is `0 12 30 10 *`, removed after it fires. A stored schedule that still cannot start (saved before this check) does not stop the gateway: that monitor alone is skipped with `monitor_invalid id=<monitorId> kind=cron reason=…` on stderr, and can be fixed with `monitors update <id> --schedule` or disabled with `--enabled false`.

The scheduler evaluates absolute UTC minute slots against local wall-clock fields. A nonexistent spring-forward minute is skipped; a repeated fall-back minute fires once for each distinct UTC instant.

```json
{ "kind": "webhook", "route": "incoming" }
```

```json
{ "kind": "watcher", "root": "/absolute/path/to/watch", "debounceMs": 250 }
```

```json
{ "kind": "script", "command": ["/absolute/path/to/check"], "intervalMs": 60000 }
```

Cron slots use the trigger's configured IANA timezone and are claimed exactly once in `monitor_slots` together with their event; `firedAt` is the exact scheduled slot time. On startup and after a suspended tick, the gateway replays every due slot since that monitor's durable cursor (newest claimed or policy-skipped slot, never earlier than creation), not just the last hour and not as one coalesced event. `monitorCatchUp` limits replay to the newest `maxSlots` within `maxAgeMs`; `burstPolicy: dedupe` monitors coalesce catch-up to the newest admitted slot. Older, over-limit, and coalesced slots are durably counted and logged as `monitor_slots_skipped`, and `gajaeway monitors inspect <id>` reports them under `catchUp`. See [deployment](deployment.md) for bounds and defaults.

For webhook monitors, the registry replaces the supplied route with a generated route token. The runtime receives it at `/hook/<token>`. Watcher roots must fall under configured `watcherRoots`; script commands must be inside configured `scriptRoot` and are checked by ActionGuard.

## Callback events from button presses

For Telegram inline buttons in an open adapter chat, declare `"callback"` and bind `channelTarget` to the exact origin and `callbackMessageId` (`chatId:messageId`). For a forum topic, use the topic origin and the parent chat ID in the message ID. This target also routes authored output. Only the Telegram owner may trigger the monitor; open chat engagement does not authorize other members.

```json
{
  "name": "button-watcher",
  "trigger": { "kind": "webhook", "route": "button-watcher" },
  "eventTypes": ["webhook", "callback"],
  "channelTarget": {
    "origin": { "platform": "telegram", "kind": "channel", "conversationId": "-100123" },
    "callbackMessageId": "-100123:555"
  },
  "instruction": "Monitor inbound button presses and log approvals."
}
```

These buttons need not represent pending coordinator questions, so they use `engagement.callback`, not `engagement.panel_response`. An authorized press without a matching enabled subscription is context only. Multiple matches are rejected; admission failures return an error for retry. A callback is admitted idempotently by its stable source event id, so a retried press does not emit duplicate monitor work. Each callback event carries:

- `data` — the button's data payload (platform-specific string, usually a verb or action identifier)
- `messageId` — the platform message id where the button was clicked
- `origin` — the platform-specific chat/channel/topic origin where the press occurred
- `author` — `authorId` and optional `authorName`

The monitor instruction receives this event in the same manner as cron, webhook, watcher, and script triggers: as an event-type session with `{eventId, eventType, ...}` metadata. Callback events use the full propagation path (admitted, batched, authored, delivered), so your instruction can filter, validate, and respond to button presses. For example, an approval workflow might check the data against a whitelist of valid operations before recording the approval.

Callback events do NOT start a chat turn: they are engagement metadata only, similar to reactions. If you want a button press to wake the persona or reply to a user, your monitor can emit an internal report or enqueue work in the same conversation.

## Event sessions and propagation

Event types are declared at monitor creation; they are never inferred. Every session is owned by one monitor: a declared type uses that monitor's session for the type (`monitor/eventtype/<event type>/parent=<monitor id>`), and an undeclared type is routed to that monitor's catch-all session (`monitor/eventtype/catch-all/parent=<monitor id>`), so it cannot mix with a declared workflow. Two monitors that declare the same event type never share a session, its history, its instruction, or its failure domain: a poisoned session fails only the monitor that owns it. Rows keyed by the old event-type-only origin (`monitor/eventtype/<event type>`) are no longer bound after the upgrade. Their history is left unused, not re-keyed, because it already mixes monitors.

The durable propagation path is:

1. **Admitted** — persist the incoming event before work begins and emit its systematic event record.
2. **Batched** — apply the monitor burst policy and assign a batch.
3. **Session selected** — choose the monitor's declared-type session or its catch-all session.
4. **Authored** — ask Gajae for exactly one note and `deliver` decision per event, persist each authored output with that decision, and atomically enqueue it as an internal report to `reportTo` only when `deliver:true` and configured.
5. **Memory queued** — create a durable `monitor-event` memory intent for the authored note.
6. **Delivered** — when publication resolves to a destination, prepare and mark an outbound ledger delivery.
7. **Reconciled** — startup and periodic reconciliation replays unfinished admitted, dispatched, or failed events, and repairs authored events missing their memory intent. A `failed` event is reclaimed on a backoff measured from its last failure — immediately, then after 10 minutes, 1 hour, 4 hours and 12 hours — so the five-attempt budget spans ~17 hours and a slot survives a multi-hour dispatch outage. Only after that does it land on the terminal `failed_no_retry`. A `session_busy`, `session_host_unavailable`, or `gateway_shutdown` failure is not evidence of a dispatch outage, so it is reclaimed on the next sweep without waiting out the backoff. `session_busy` and `session_host_unavailable` still count against the budget; `session_busy_stalled` (the bounded wait saw unchanged session progress) is tracked as its own evidence. It keeps ordinary backoff for manual runs, shared batches, operator resets and past-window slots. A single scheduled slot inside its protected window retries on the next sweep even with prior attempts. A `gateway_shutdown` failure caused by this gateway's own stop refunds its dispatch attempt so repeated supervisor restarts cannot push uninterrupted monitor work to `failed_no_retry` (#998).

A gateway stop suspends new monitor dispatch at the start of shutdown and waits a bounded 10 seconds for in-flight authoring turns. A turn still running past that is failed as `gateway_shutdown` with the bound session id and stop time in `monitor_failures.detail`, its lease is released, and its dispatch attempt is refunded. The event is re-dispatched by the next boot's reconcile rather than retried against a session whose host the stop orphaned, without consuming the retry budget.

The admission log occurs before propagation. Systematic state is held in the gateway database (`monitor_event` stages such as `admitted`, `batched`, `dispatched`, `authored`, `failed`, and the terminal `skipped`); the authored note is separately persisted and fed to the Markdown-memory closure queue. This dual logging preserves both operational history and human-readable memory.

The stale-event reaper only handles events still owing an authoring turn: `admitted`, `batched`, `dispatched`, or `failed`, with no authored output, live lease, or saved authoring-turn pointer. It marks eligible events older than 24 hours (measured from `updated_at`) `failed_no_retry`. Authored events awaiting memory or delivery, including delivery-pending events, are not reaped. Since age is based on `updated_at`, a retry resets the stale-age window; `firedAt` remains the original event/fire time.

The Router readiness deadline counts as a bind timeout even when the new session ID is already stored. Three consecutive bind timeouts on the same origin and epoch trigger replacement, subject to the pending-create limit. A local queue timeout does not count.

Terminal failure escalation uses the origin and epoch captured at admission. On upgrade, legacy events with unknown epochs stay outside these counts, including after replay. Migration queues terminal failures for evaluation only when the recorded failure sessions establish a single initial-epoch origin and no later success could have interrupted the streak.

Keep the entire JSON report for a batch under 16 KiB of UTF-8, including event IDs and JSON syntax. Summarize long results and link to details. The gateway reads the authoring operation's result, not the session's latest message. If the broker truncates the result, the gateway retains the operation for bounded retries rather than repeating completed work; an operation whose result is permanently truncated (`incomplete_body`) is failed terminally as `authoring_result_unreadable`, its saved authoring-turn pointer is released instead of being retained indefinitely, and a held `side_effects_unverified` settlement prevents an operator retry from re-authoring completed work without evidence-backed resolution. Legacy pre-74 harvested answers keep their original base note rule and are bounded only by the 16 KiB response ceiling, not the per-note/per-entry budgets.

When an authoring response is protocol-invalid, the event is never left in the ordinary retryable `failed` stage. The gateway checks the workspace event axis (`memory/events`) for an event file carrying the event ID (or its 8-character prefix) and records a durable `settlement`. A match records `outcome: committed_envelope_unreadable`, `committed: true`, the matching `eventFile`, and the stable `idempotencyKey: monitor-event:<eventId>`, and settles terminally as `failed_no_retry` with code `authoring_response_invalid_committed`. An unmatched id does not prove the turn wrote nothing: tool work runs before the response, and canonicalization can write other axes (tasks, ops) that the scan never reads, so a complete clean scan records `outcome: side_effects_unverified` and code `authoring_response_invalid_side_effects_unverified`. When the bounded scan cannot finish — file or byte limit, unreadable directory, or a stat or read failure — the outcome is `side_effect_scan_incomplete` with code `authoring_response_invalid_scan_incomplete`. All three outcomes are held: reconciliation never re-authors them, and `monitors retry` refuses with `side_effects_committed`, `side_effects_unverified`, or `side_effect_scan_incomplete` respectively. `monitor.inspect` exposes the settlement. `monitors resolve <eventId> --evidence <text>` is the only replay path: it re-scans the events axis, refuses while a matching file or an incomplete scan remains, and otherwise records the operator's evidence (required, at most 1000 characters) in the settlement before retrying. The clean scan is a necessary check, never the proof; the operator's evidence covers the tool surfaces the scan cannot see.

## Session context: native compaction and the safety net

Monitor authoring shares one persistent broker-hosted `gjc` session per event-type origin, so a monitor session accumulates context fast: a 10-minute monitor authors about 144 turns a day.

Keeping that bounded is `gjc`'s job, not the gateway's. Persistent SDK sessions apply native auto-compaction, and the GJC SDK also exposes a `compaction.run` control action for an explicit request. The production incident behind issue #68 was not missing compaction but late compaction: the session overflowed with zero entries left, the authoring turn came back empty, and dispatch settled as `internal_error`. The host now runs gjc 0.15.6 with adaptive compaction (base 70%, floor 45%), which is the first line of defence.

The gateway's job is the second line: detecting that native compaction silently stopped working. A monitor that keeps answering is **never** rolled unless its owner set `contextRollTokens`. Turn count is recorded and reported, and is purely observational.

An armed size roll is persisted with its session epoch and observed token count, so it survives a gateway restart. It is restored only for the same live epoch and still revalidates the current threshold before rolling.

A size roll waits for saved authoring turns on the current session while any batch member remains open for ordinary retry. Retained terminal pointers do not delay a roll; given-up turns can still recover late results from their original session and operation.

After a size roll, retirement uses the broker's journaled idle-fenced `session.close` (`ifIdle: true`, GJC 0.21.0 and later), not a gateway PID signal and never the forced close. It preserves the transcript, and gjc closes the host only if it is idle at that moment: the runtime atomically checks running and pending turns, prompt queues, owned async jobs, foreground bash and side questions, then fences prompt admission until shutdown. A busy host answers `busy` (not applied, retryable) and stays live. The port journals the idle-fenced close as its own operation (`session.close_if_idle`, request `{ sessionId, endpointGeneration, endpointIncarnation, ifIdle: true }` bound to the host the broker lists, key prefix `gw-close-idle-`), separate from the forced `session.close` used by lane retirement, so a replay never changes the kind. No valid saved authoring pointer or live binding may name the session. Every close attempt, including one after a failed close, monitor removal or restart, requires positive idle evidence from three independent probes in this order: `turnRunning === false`, then `queueEmpty === true` when implemented, then an empty `runningJobs` list. Missing turn or job probes, active or unknown evidence, and probe errors hold the record without closing. An unimplemented optional queue probe is skipped. After the last await, one synchronous transaction rechecks ownership of the exact record, live binding and saved pointers, independently of monitor existence. It records `phase: "closing"` and `closeStartedAt` only as diagnostics for the latest issued attempt, never as authority for another close. The port's close is invoked without an intervening await.

Each fresh dispatch attempts at most two retirements for its origin, inside its existing dispatch lock. The gateway's 60-second monitor reconcile also sweeps retirement records across all origins, including removed monitors, attempting at most two records globally per pass. The retirement pass runs in the background without taking an origin lock, so a busy origin delays neither event recovery nor its own dispatch through the sweep. Both paths share the same synchronous final authorization, pointer and idle checks, and an in-process attempt guard prevents concurrent attempts on the same retirement record. They order records by oldest `lastAttemptAt`, then `retiredAt`, and persist each attempt for fairness. Reconcile sweeps do not overlap. After rotation, fresh authoring uses the live binding; harvest reads existing saved turns rather than creating new work on the retired session. Invalid logical counters are repaired and safe-integer saturation rebases their ordering. Retirement errors never fail authoring or reconciliation. Records survive monitor removal and restart. A `busy` refusal keeps the record for a later pass, clears its diagnostic `phase`, and logs `held:busy`; there is no fallback to a forced close. Every other close failure keeps the record for a later pass and logs `error:<code>` (or `error:unknown` without a recognized code); nothing is deleted on inferred absence, including a reported `not_found`. Only a successful `close()` resolution deletes the record, and only if it is unchanged. A port without close support relinquishes the record as unsupported.

A record whose host never answers stays indefinitely, even after monitor removal or if the host independently died. The probes do not atomically reserve an idle host; they only skip a close that would be refused. A background job can finish and wake an autonomous turn between probes, or work can start between the last probe and the broker close, which may wait in the CLI pool. gjc's idle fence ([Yeachan-Heo/gajae-code#7540](https://github.com/Yeachan-Heo/gajae-code/issues/7540)) refuses such a close with `busy` instead of aborting that work. A busy refusal releases its journal intent, so the next attempt uses a new key. A host whose runtime cannot run the idle fence (for example a host started by a runtime older than GJC 0.21.0 that survived an upgrade) refuses the idle-fenced close; the gateway never falls back to the forced close, so that record is held and logs `error:<code>` on each pass until the host exits or is restarted on the pinned runtime. A later dispatch or reconcile retries the close call, not necessarily the shutdown effect. While the port retains an idempotency key, the broker may replay a stored terminal refusal or uncertainty even after the host recovers, and the retirement record remains. A new close operation requires the old intent to be released or pruned, and still requires fresh idle evidence and final authorization. Pending close intents currently become eligible for pruning after 24 hours; cleanup has no bounded completion guarantee.

An operator retry after a size roll checks the tagged saved operation on its original session before authoring fresh: readable results are harvested, and failed, running, unknown, or temporarily unreadable results are kept without resending. The tag enforces this policy through retry exhaustion and late-result recovery too; an unresolved event can reach `authoring_turn_unresolved` while retaining its pointer. Only `output_unavailable` with `definitiveLoss: true` (a matching operation identity, valid terminal timestamps, no content, and explicit `receiptState: "absent"`) or an exact durable busy refusal permits fresh authoring. All other unavailable results hold the pointer during retries: `identity_mismatch`, `invalid_evidence`, `cancelled`, `incomplete_body` (until permanently-truncated recovery below), and `output_unavailable` without definitive loss, including unsupported queries and session errors. A `missing` receipt remains pending, not definitive loss. Pointers from failure rolls retain the existing recovery behavior.

A harvested result counts only when its saved operation finished a completed turn: a `terminal_ok` transition whose canonical projection is `completed`. A refusal, max-token stop, or cancellation never delivers a partial body. With a present receipt, exhausted and given-up recovery retire these non-completed pointers unless they are size-rolled. Size-rolled pointers for incomplete turns stay held even on operator retry because the original turn may already have performed side effects. A completed turn whose result is permanently truncated (`incomplete_body`) instead retires its pointer in given-up recovery as `authoring_result_unreadable` and records a held `side_effects_unverified` settlement, so an automatic path never resends it and an operator retry requires evidence-backed resolution. Missing or unknown receipts always hold the pointer. A raw `failed` report with a missing receipt (including `prompt_deadline_exceeded`) also remains unresolved: neither normal retry nor given-up recovery may forget its operation identity and send another prompt without correlated terminal or definitive no-send evidence. A later completed receipt can still recover the original result. Late-result recovery examines one given-up operation per reconcile sweep, advancing a durable cursor that wraps when it passes the last candidate; coalesced siblings sharing a saved pointer count as one candidate, and restart resumes from the persisted position. Unrelated open work waits behind at most that one status probe, not the entire historical backlog.

The missing/unknown receipt hold also applies to coded failures such as `agent_error`. A replacement session is not execution-end proof for the saved operation. With broker authority established, a retry after rebinding may replace a failed operation if every original batch member has durable no-send evidence matching the original session and operation. An exact authority-scoped busy refusal also proves non-admission. After retry exhaustion, that refusal retires the saved pointer without granting a new retry. Without correlated terminal or definitive no-send evidence, the pointer stays available for late receipt recovery.

For a single scheduled cron event already in retry, reconciliation checks its saved operation at the next scheduled slot, even during backoff. If still unresolved, the event becomes `failed_no_retry` with `authoring_turn_unresolved` and the gateway logs the monitor and event IDs. Late-result recovery can still harvest that operation, never resend it. Accepted or in-flight operations retain overlap protection. An exact durable busy refusal is not unresolved: nothing was sent, so the event is retried. A cron slot refused because its session stayed busy (`session_busy_stalled`, when the bounded wait saw unchanged session progress) also keeps its retry budget until the next slot is due, for at most 24 hours; ordinary `session_busy` refusals do not get that refund. A single scheduled slot inside its protected window also skips ordinary backoff on the next sweep, even when earlier failures spent attempts. Manual runs, shared batches, operator resets and past-window slots keep ordinary backoff. Because a stalled wait is not progress, it neither resets the consecutive busy streak nor counts as an executor failure. Replacement needs stronger evidence: refusals by the same session on the current epoch, with the same unchanged progress fingerprint (running operation/activity state and timestamp plus transcript metadata) for at least 60 minutes from its first observation and continuing past that protected slot window. A refusal without a protected window leaves existing evidence and its window unchanged, and cannot arm replacement by itself. Any changed progress, a new epoch, a successful admission or another failure clears the evidence; missing or unreadable status is never stall evidence. A stale epoch error can never roll its successor. A stalled roll still checks the old session's saved turns: an exact durable no-send refusal permits fresh authoring, while an accepted or in-flight old operation keeps its pointer and holds the event so two sessions cannot run or author the same event. Scheduled prompts tell the model not to wait for CI, reviews or lanes inside the turn, because the next slot cannot start until it ends; manual runs of a cron monitor keep the same no-wait rule without the scheduled-slot wording. Manual events, shared batches and operator resets keep their ordinary retry rules and never get the protected refund or stalled-session replacement.

On first upgrade, outstanding saved turns that could have been reset by an older gateway keep their remaining retry budget. Older gateways did not record resets separately from ordinary retries. Scheduled expiry requires an atomically linked slot claim (schema 12 or later) and never expires a saved pointer marked `manualCron`; unlinked legacy slots do not establish scheduled provenance, so a manual test cannot acquire the deadline by copying a payload.

With `contextRollTokens` set, an answered fresh authoring turn whose observed session context is at or above the current threshold arms `context_budget`. The next fresh dispatch rechecks the current monitor configuration and persisted arm against the live epoch before starting a new session epoch seeded with the monitor digest described below. Clearing the threshold or raising it above the latest observed count disarms the roll, including for a dispatch already queued behind another turn. This is not a hard limit: context is sampled after the turn when the field is set or an unverified compaction is pending verification (which requests sampling even without `contextRollTokens`), and a stale reading can still cause a roll immediately after native compaction reduced the actual context. Harvesting an already accepted turn never samples context or arms a size roll; unavailable context usage leaves the answered turn successful without arming one. `lastContextTokens` is an internal diagnostic, cleared on roll, not an operator API projection. The field is unset by default, preserving native compaction and existing failure-recovery behavior. Lower carried context reduces cost per call, but loses in-session memory beyond the digest. A monitor whose procedure keeps state only in its session should persist that state on disk before opting in.

Busy, prior-run-busy, submission-wedged, and host-unavailable failure rolls take precedence over a pending size roll and do not wait on size-only saved-turn deferral. Failure rolls retain their separate immediate host-termination path. Removing a monitor clears its persisted size arms and digest handoffs for every declared and catch-all origin, but no longer abandons retired sessions: their records remain owned and eligible for reconciliation. Removal does not clear saved authoring pointers or live session bindings, which continue to hold closure when they name the retired session. Removal during an idle probe does not revoke retirement authorization; an already-issued close cannot be undone. Clearing `contextRollTokens` after a roll does not discard its retirement records: fresh dispatches and reconciliation still sweep them to finish cleanup of the earlier roll. Late answers and failures cannot arm rolls, and queued dispatches cannot consume a pending roll or recreate its handoff after removal.

Size-roll lifecycle messages are grep-stable:

```text
monitor session safety net armed for <originKey> (monitor <id>): reason=context_budget context_tokens=<tokens>/<threshold> turns=<turns>
monitor session size roll disarmed for <originKey> (monitor <id>): reason=context_budget context_tokens=<tokens|unknown>/<threshold|unset>
monitor session size roll deferred for <originKey> (monitor <id>): reason=context_budget saved_turns=<n>
monitor session rolled for <originKey> (monitor <id>): reason=context_budget native_compaction=<status> digest=<bytes>B.
monitor retired session close for <originKey>: session=<id> outcome=<closed|held:<reason>|error:<code>|unsupported>
```

For failure recovery, the gateway classifies each authoring failure onto exactly three axes:

- **context** — empty response, a context-length rejection, or a zero-token completion. This is what a compaction failure looks like from outside, and it is the only class the roll decision reads.
- **executor** — the work around the turn failed: a worker timeout, an external tool failure, a lock that made the run skip. The model may never have been asked. Unrecognised runtime errors land here too: without positive evidence the safety net stays holstered.
- **protocol** — the answer arrived but broke the contract: unparseable JSON, wrong shape, missing/duplicate/unknown events. A non-empty answer proves the context still works, so this is the opposite of context evidence.

The executor class carries a sub-kind, reported as `lastExecutorReason`, because the operator action differs:

- `executor_timeout` — the worker hit its cap and nothing was left behind. The aside collection worker's 300s cap is the canonical case, recorded as `aside_timeout`.
- `executor_orphaned_external_work` — the child CLI process was killed on the wrapper's timeout but the external daemon's job kept running, so the next tick stacks a duplicate on top. Measured: aside exec collection took 7–13 minutes, the wrapper killed the child at 300/360s, the Aside daemon task stayed `running`, and 3 sessions and 10 tabs accumulated. Recorded as `orphaned_executor`, and it outranks the timeout match — the same message looks like a timeout, but "external work is still running" is the actionable part. The remedy is reclaiming that external job; the gateway therefore names the reason and leaves the session completely alone, with no streak, no compaction request and no roll.
- `executor_failed` — anything else on the executor side.

Executor and protocol failures are counted for the operator and can never arm a roll, however long they repeat. `lastExecutorReason` deliberately survives a roll: an unreclaimed external executor is not fixed by rolling a session.

The streak is strictly **consecutive** and strictly about the **current** session:

- Any non-empty answer resets it, unless it verifies a pending unverified compaction: a disproved compaction preserves the existing streak (it never adds a synthetic extra failure), and an unsampled answer leaves pending verification and the streak intact. An isolated `context_too_large` followed by a healthy turn is not a roll reason.
- A batch that reconcile replayed (`dispatch_attempts > 0`) carries an old payload, and a failure whose bound epoch is no longer the live epoch belongs to a session that is already gone. Both are recorded as `staleContextFailures` and dropped, so a dead session's failure record can never roll its successor.
- A roll clears the streak and the executor/protocol counters: a new epoch starts with a clean slate.

On a counted context-class failure the gateway asks for native compaction through `CompactionPort`, the single seam where compaction is requested. The default implementation reports `unavailable` and does nothing, because a fake success would disarm the safety net exactly when it is needed; the doc comment names the SDK `compaction.run` delegation as its wiring target. A context-failure roll fires only when consecutive context-class failures reach `monitorContextFailureRollThreshold` (default 2, restart-only) **and** the native-compaction request came back `unavailable`, `failed` or `skipped`, or a `succeeded` result whose effect was unverified was later disproved by a context reading. A `succeeded` unverified result is only pending verification and never arms a roll by itself; when the next context sample (requested even without `contextRollTokens`) still leaves context at or above the pre-compaction baseline after discounting the turn's own estimated growth, it is treated as a failed compaction and feeds this same roll policy without adding another failure to the streak. A missing baseline or unmeasured post-compaction turn growth makes the sample inconclusive rather than a noop, and repeated counted context failures with no readable sample resolve the pending verification as ineffective for the roll policy so it cannot defer forever. The reason is recorded as a structured code (`context_failures_native_compaction_unavailable` / `_failed` / `_skipped`) alongside the native-compaction result; the event row carries the `authoring_context_exhausted` failure code. Raw provider messages are never logged or persisted because they can carry secrets.

A roll bumps the session epoch (fresh gjc session and idempotency key) and injects a compact digest into that session's first authoring prompt: the monitor's standing instruction plus its most recent authored notes, each clipped and the whole digest capped. Notes that ended `contract_unmet`, `deliver:false` notes, and notes that only restate the instruction or event type are left out, so a fresh session never starts from an echo it would copy. The digest is pure text assembly — no model call — so a roll never costs a turn. Continuity is carried by the digest, not by the discarded transcript.

The digest handoff survives bind failure, gateway restart, and later epoch changes until the first answered turn on the live epoch.

The roll happens after the per-origin turn chain is taken and before the session is bound, so a batch can neither be stranded nor authored twice across the boundary; leases and fencing are untouched. All of it lives in one place (`packages/gateway/src/monitors/compaction.ts` plus the single `#rollSessionIfArmed` call site).

Persona sessions likewise do not rotate on a turn count. Native SDK compaction is observed, while `/new` remains the explicit epoch boundary.

## Persistent-session operator signals

Monitor authoring uses the same broker-bound `SessionPort` and its request/response convenience. The daemon emits grep-stable signals: `gjc_version_changed from=… to=…` when the observed runtime version changes, `compaction_event sessionId=… originKey=…` when native compaction is observed, and `stall_alert originKey=… sessionId=… silentMs=…` for an alert-only silent running operation. A held retired batch is logged as `retired_hold originKey=… batchKey=…`; do not resend it manually. Status and tail evidence decide terminal state.

## Burst policies

Burst handling is per monitor and event type. The default is `coalesce`. To keep compact reports within the 16 KiB operation-result limit, bursts larger than 32 events (8 for change-only monitors, whose entries may carry `factKey`/`revision` metadata) are authored in successive turns of at most that many events each. The prompt tells the session how many serialized bytes each entry may use: 16 KiB divided by the batch size, so a single-event report can use nearly all of it. A response over 16 KiB in total is rejected. Legacy pre-74 harvested answers keep their original note rule under the same ceiling.

- `coalesce`: collect a short 250 ms batch and author each event together.
- `dedupe`: retain only distinct JSON payloads in that batch; duplicate arrivals are marked `deduped`.
- `serialize`: dispatch each event immediately, one submission at a time.
- `drop`: within an existing short batch, retain the newest event.

For scheduled cron slots, the gateway waits for a prompt result only until the next scheduled fire after the newest slot in the batch, in the configured timezone. Time spent queued for the origin or relay capacity counts against this deadline. A fresh slot already past its deadline can still submit once on available capacity without waiting for the result. If capacity runs out before submission, reconciliation can retry the unsent slot. A turn holding the origin for a full period logs `monitor_origin_blocked` once. The deadline ends the gateway wait, not the host operation: recovery checks the original operation for a completed result without waiting another period. Manual submissions batch separately and retain their existing waits, as do persona and lane turns.

With `overlap: queue` and `burstPolicy: coalesce`, an unattempted scheduled slot that has aged past its next fire while waiting for the origin yields to the newest queued slot of the same monitor and event type in another batch. The older event remains visible as `skipped` with `skipped_by` pointing to its successor. The successor prompt includes `coalescedSlots` (oldest skipped timestamp and count) for one report covering the window. Same-batch catch-up slots retain their individual identities. Use `serialize` to author every admitted slot separately.

## Webhook ingress security

### Change-driven producer recipe (experimental, #940)

`scripts/change-driven-monitor.ts` is an importable Bun producer utility using the existing webhook trigger; it is **not** a new native monitor option or a shell hook. Keep ordinary scheduled polling for tasks without a complete trusted change signal. An unchanged branch SHA does not cover review comments, checks, deadlines, instructions, or other task inputs.

1. Configure an authenticated webhook monitor with the same instruction, authorized targets, and event type as the polling monitor. Keep its bearer credential in a restricted credential file. Run the producer under one service/process owner with one private SQLite file per monitor, **separate from the gateway database**. Do not open that file from two live producer instances. `run()` serializes concurrent checks within the owner.
2. Import `ChangeDrivenMonitor` and `submitWebhook`, construct the producer with a `bun:sqlite` `Database`, and call `producer.run(check, payload => submitWebhook(url, token, payload))` on source notifications **and periodic reconciliation**. `submitWebhook` requires HTTPS, except that HTTP is permitted for `localhost`, `127.0.0.1`, or `[::1]`. The trusted application-specific `check` callback must query every relevant input, exhaust pagination, validate cursor continuity, and apply a bounded timeout. No generic adapter can certify arbitrary task inputs. Source credentials, raw error bodies, and private infrastructure must not appear in proof references or reason strings.
3. Return `{kind: "complete", revision, proofRef, coverage: "all-inputs", pendingDecision: false, dueFollowUp: false, timeDependent: false, coverageGap: false}` only when each assertion is established. Include task/procedure version changes in the revision. A revision must identify the complete state, not merely the most convenient component. `proofRef` identifies durable evidence available for audit. Compute follow-up eligibility from stored absolute deadlines and explicit state, never time-since-last-message heuristics. Check unresolved gateway coverage gaps and any producer downtime; uncertainty about either must not set `coverageGap: false`.
4. Return `{kind: "unknown", reason: "partial-pages"}` (or another non-sensitive diagnostic code) for incomplete enumeration, source/authentication failure, invalid cursors, unavailable coverage state, or partial signals. Exceptions and malformed proofs also fall through to normal webhook evaluation. A known pending decision, due follow-up, time-dependent rule, or coverage gap prevents an unchanged skip even when the revision matches the processed checkpoint, but does not bypass the unresolved same-revision hold described below. Retain the original authorized evaluation in the monitor instruction; the producer does not authorize new actions.
5. A successful webhook response means **admitted**, not processed. Reconcile the monitor's output and any external action's durable receipt using `producerEventId` and the stable source revision carried in the payload. Only then call `producer.confirmProcessed(id, receiptReference)`. This atomically records the receipt and advances the processed checkpoint. Do not use an HTTP 202, session start, or unverified worker prose as a processing receipt. External actions must themselves reconcile/idempotently key on the revision before taking effect.
6. Export `producer.observations()` and `producer.outbox()` to operator diagnostics. Each observation records its outcome, proof reference, revision, processed checkpoint, and observation time. `unchanged` is distinct from `pending`, `accepted`, and `uncertain`; only `unchanged` is no-work proof. Skips never call the webhook, author, model, or public delivery path. `pending` returns the existing event ID and holds any unresolved item with the same known revision, including uncertain or interrupted sends, even when blockers are present or the revision matches the processed checkpoint. Reconcile that item before another send; this hold is not a successful coverage interval. Distinct known revisions are retained, and unknown (`null`) revisions remain distinct rather than coalescing. Unknown and unresolved outbox items remain visible and block future unchanged skips.

The ledger uses synchronous durable transactions for the observation/outbox pair and for processed receipts/checkpoints. Reopening converts interrupted `sending` records to `uncertain` without sending anything. Never blindly replay these records. Reconcile admission and external effects first. Call `producer.confirmNotAdmitted(id, evidenceReference)` only for an `uncertain` item with verified evidence of non-admission; this releases its hold and permits a fresh check without advancing the processed checkpoint. Otherwise, the same known revision remains pending until reconciled. A new check still runs against the last processed checkpoint; distinct known revisions and unknown (`null`) observations may send separately. **This is not an exactly-once guarantee.** The current webhook has neither a durable idempotency key nor a returned event receipt. Follow-up #947 tracks that required gateway contract. Accepted-but-unprocessed items need periodic receipt reconciliation; repeated notifications alone do not prove progress. An operator must investigate an accepted event that exhausts retries rather than marking it processed.

These records are producer-local audit evidence, not native monitor coverage rows. A producer skip must **not** silently resolve a #938 gateway coverage gap. The adapter must obtain trustworthy current gap state; native gap resolution requires verified bounded coverage or evidence-backed operator resolution.

#### Native opt-in pre-author check for script monitors (`trigger.preAuthorCheck: "json-v1"`)

A `script` monitor without `continuousCoverage` may opt into `trigger.preAuthorCheck: "json-v1"`. The allowlisted executable under `scriptRoot` writes one JSON observation to stdout:

- **Complete observation**: `{"kind":"complete","revision":"<token>","proofRef":"<token>","coverage":"all-inputs","pendingDecision":false,"dueFollowUp":false,"timeDependent":false,"coverageGap":false}`
- **Unknown observation**: `{"kind":"unknown","reason":"<diagnostic-code>"}`

The gateway skips event admission and model authoring **only** when the script exits 0 without timeout or truncation, emits a valid `complete` observation with all four blocker flags `false`, has no open monitor events or unresolved coverage gaps, and matches the last **settled** (`delivered` or `authored_no_delivery`) revision in the current monitor epoch. Any non-zero exit, timeout, truncated output, malformed JSON, `unknown` observation, blocker flag, or failed prior authoring falls back to the normal authoring path without advancing the processed revision. Settlement binds exclusively to gateway-issued per-event proofs; synthetic `monitor.test` payloads cannot include the reserved `preAuthorCheck` field and never advance the checkpoint. Checkpoints are also bound to a durable fingerprint of authoring-relevant monitor config (trigger, instruction, event types, procedure files, publication, channel target, change-only policy, canonical repository, model, service tier, and `reportTo`), so edits from an older build or out of band fail open on restart or evaluation. During staged upgrades, CLI `monitors add`/`update` gates `trigger.preAuthorCheck` on the negotiated `monitor.pre-author-check` capability. Schema 75 adds a marker-only compatibility fence so pre-feature (schema 74 or older) gateways refuse startup instead of silently submitting every script tick on same-database rollback; rolling back to a pre-schema-75 binary requires restoring a pre-upgrade database backup. Operator diagnostics are exposed under `preAuthor` on `monitor.inspect` for operator-authorized readers.

#### Acceptance evidence and benchmark

Run `bun test packages/gateway/test/change-driven-monitor.test.ts` and `bun packages/gateway/bench/change-driven-monitor.bench.ts` from the repository root. The test mapping is:

| #940 criterion | Evidence | Limitation |
| --- | --- | --- |
| 1: repeated unchanged, no author/public output, last observation | `unchanged proof skips only after processed receipt...`; `real webhook admits change once...` checks the actual ingress boundary | No live model or public platform is invoked in tests |
| 2: real change, concurrency, restart and external effects | concurrent identical/distinct revision test; uncertain-handoff test; disk reopen test; out-of-order checkpoint test | End-to-end exactly-once admission awaits #947; action receipt verification is the adapter's responsibility |
| 3: pending decision, deadline, gap, source failures | Four blocker cases; five unknown cases; exception/malformed proof test; authenticated webhook failure test | The adapter must establish these flags from authoritative state |
| 4: CPU, author starts, usage and latency | Reproducible four-case benchmark below includes HTTP ingress and producer SQLite costs | Synthetic source and author; real model input/cache usage and source-fetch cost still require deployment measurement |

One local 100-check run (not a production performance claim):

| Workload | Mode | CPU ms | Wall ms | Synthetic author starts | Mean check-to-action ms |
| --- | --- | ---: | ---: | ---: | ---: |
| Unchanged | Ordinary polling | 198.988 | 150.708 | 100 | n/a |
| Unchanged | Producer | 14.551 | 51.444 | 0 | n/a |
| Changed | Ordinary polling | 192.603 | 142.453 | 100 | 1.424 |
| Changed | Producer | 233.382 | 312.815 | 100 | 3.127 |

The benchmark uses real loopback webhook authentication and a disk-backed FULL-synchronous SQLite ledger; startup/initial checkpoint seeding is outside the measured loop. The source check is synthetic and author work is fixed SHA-256 CPU, so the measured savings are specifically avoided synthetic author work, not provider or token savings. Disk synchronization adds overhead in the all-change case. Every case makes **zero real model calls**; input/cache token usage is **unmeasured**, not zero. Before adopting this recipe, repeat with the real source adapter and normal scheduled author: account for producer CPU/network usage, actual author starts/model calls/input/cache counters, and source-change-to-verified-action latency (including notification/reconciliation delay). No production billing or 190–200k request-size savings are inferred here.

Webhook binding defaults to loopback. A non-loopback bind requires both `webhook.exposeNonLoopback: true` and authentication on **every** webhook monitor. The runtime supports bearer secrets and HMAC secrets read from a credential file. HMAC requests require `x-gajaeway-timestamp`, `x-gajaeway-nonce`, and `x-gajaeway-signature`; timestamps must be within five minutes and nonces cannot be replayed in that window. Bodies are limited to 256 KiB. Put exposed ingress behind your normal authenticated network boundary as well.

### Durable admission receipts

Producers may opt in by sending `Idempotency-Key` on `POST /hook/<token>`. Keys are 1–256 visible ASCII characters without spaces, scoped to the authorized **monitor ID**, not globally. Keyed mode requires configured bearer or HMAC authentication, even on loopback; otherwise ingress returns `401` with an explanation. Requests without a key retain the existing empty `202` response and admit independently.

A keyed POST returns HTTP `202` with `{ "eventId": "...", "state": "admitted" }`. The key, payload hash and event insertion commit atomically. Repeating a key with the same parsed payload and event type returns the original receipt without another fire; a different payload or event type returns `409` without admission. JSON object ordering and whitespace are ignored (including nested objects); array order is significant. Non-JSON bodies are compared as decoded text. Use distinct stable keys for distinct source revisions.

After an ambiguous response, send authenticated `GET /hook/<token>` with the same `Idempotency-Key` header and no body. HTTP `200` returns only the admission receipt; `404` means no receipt exists for that monitor/key. A `503` is uncertainty, not proof of non-admission. No payload or processing result is returned. A lost POST response can be recovered across gateway restarts; retrying the original key and payload cannot admit a second event.

**Admission is not successful execution or exactly-once external effects.** Existing overlap, burst and recovery policies still apply. Reconcile durable action receipts by source revision before repeating an external action. Even after processing ends, lookup reports `state: "admitted"`, not a delivery or completion claim.

Bearer authentication is unchanged. For keyed HMAC requests the signed bytes are UTF-8 `${timestamp}.${nonce}.${JSON.stringify([method, pathname, key])}.` followed by the exact request body bytes (`method` is uppercase, `pathname` is `/hook/<token>`, and GET has an empty body). The signature is the lowercase hex HMAC-SHA256. A retry or lookup needs a fresh nonce and timestamp; the stable idempotency key is **not** the nonce. Keyless HMAC signing remains `${timestamp}.${nonce}.` followed by the body, unchanged.

Receipts persist in the existing SQLite `meta` table in the event admission transaction. There is no schema migration, time-based expiry or automatic pruning, including after event-history retention. Records therefore grow with admitted keys. Explicit audited pruning with a producer retention agreement is a follow-up; deleting keys prematurely would permit duplicate admission. Monitor removal revokes its route and does not transfer receipts to a replacement monitor.

## Model command

A monitor's `model` field can be changed from chat without editing its spec by hand:

```
/monitor model <name-or-id>                       # show the current model and available choices
/monitor model <name-or-id> <preset-or-selector>  # set a model override
/monitor model <name-or-id> default               # clear the override (inherit the gateway default)
```

Bare `default` clears the override. To select a profile literally named `default`, use `preset:default`; the show reply advertises that escape as `preset:default`.

The command uses the same owner gate as `/model` and the same `MonitorRegistry.update` path as `monitor.update` / `gajaeway monitors update --json`. An ambiguous name is not applied and the reply lists the matching monitor ids.

## CLI

### Continuous coverage accounting

Webhook, cron, script and watcher monitors may opt into `continuousCoverage: true`
(default false). They share the same coverage accounting contract: every
admission requires `payload.coverage` with explicit `from` and `to` bounds,
for example `{"coverage":{"from":"2026-12-01T01:00:00.000Z","to":"2026-12-01T02:00:00.000Z"}}`.
Bounds are canonical UTC timestamps and describe a half-open interval `[from,to)`;
malformed, missing or inverted bounds are rejected before admission. They are a
producer's coverage contract, not a range inferred from polling time or prose.

For native cron, script and watcher triggers, a trusted local operator must
predeclare `trigger.coverageCheckpoints` in the persisted monitor configuration:
an array of 1–256 `{source, from, to}` string-valued entries. The runtime copies
the matching entry's bounds into `payload.coverage`; a notification without an
exact source match is ignored, not admitted. Source identity is:

- **Cron:** the scheduled slot's canonical UTC ISO timestamp, such as
  `2026-12-01T02:00:00.000Z`, not its local display time or the time of execution.
  A declared checkpoint slot skipped by cron catch-up policy is persisted as an
  unresolved coverage obligation instead of being forgotten with the cursor.
- **Script:** the entire trimmed stdout token, and only when the script exits 0.
  Configure the source without leading or trailing whitespace.
  Keep diagnostics out of stdout; a failed script does not establish coverage.
- **Watcher:** each declared path is debounced independently. Use the absolute
  path emitted by the watcher, resolved from the real
  watched root and the reported filename. A checkpoint must be a direct child of
  the watched root; nested checkpoint paths are rejected because the watcher does
  not recursively observe subdirectories. Use that exact path, not a relative
  filename or a symlink alias of the root. Checkpoint eligibility is tracked
  durably: a declared path that already existed when the monitor was activated is
  treated as stale and is never admitted. A path created while the gateway was
  stopped has no observed writer provenance at restart recovery, so it is refused
  rather than admitted and its declared interval is persisted as an unresolved
  coverage obligation for verified operator resolution.

Sources are deduplicated per monitor. Treat a source identity and its declared
interval as immutable and never reuse it for new work, even after restart or a
configuration update. In particular, do not overwrite one watched filename for
successive intervals: publish a new immutable checkpoint file at a new path.
Only matching triggers are admitted, and admission is not successful completion.
Slot time, polling time, file modification time and elapsed time are never proof
of coverage. The operator must verify that the declared interval is justified by
the source evidence; matching a configured source does not independently audit it.

For example, persist this script monitor after verifying a complete audit receipt
for the declared interval. The command must be under configured `scriptRoot`:

```json
{
  "name": "bounded-audit",
  "continuousCoverage": true,
  "trigger": {
    "kind": "script",
    "command": ["/srv/monitor-scripts/read-audit-receipt"],
    "intervalMs": 60000,
    "coverageCheckpoints": [
      {
        "source": "audit-2026-12-01-01-v1",
        "from": "2026-12-01T01:00:00.000Z",
        "to": "2026-12-01T02:00:00.000Z"
      }
    ]
  },
  "eventTypes": ["audit.complete"],
  "instruction": "Read the immutable audit receipt, verify its evidence, and persist a non-silent note describing the result.",
  "enabled": true
}
```

The executable below uses `jq` to read an operator-verified immutable receipt.
It performs no writes or external actions, emits only the configured token on
success, and exits nonzero for a missing, malformed or nonmatching receipt:

```sh
#!/bin/sh
exec jq -er 'select(.complete == true
  and .source == "audit-2026-12-01-01-v1"
  and .from == "2026-12-01T01:00:00.000Z"
  and .to == "2026-12-01T02:00:00.000Z") | .source' \
  /srv/audit-receipts/audit-2026-12-01-01-v1.json
```

Repeated successful reads of this token do not admit new work. For the next
verified interval, use a fresh source and predeclare its bounds. Cron and watcher
triggers use the same checkpoint array with their respective source identities.
Manual admission (`monitors test` / `monitor.test`) still requires explicit
`payload.coverage`, including for native monitors; it does not look up a checkpoint
from a manually supplied source. Webhook producers also supply bounds explicitly.

`failed` and `failed_no_retry` retain durable gaps, their original intervals,
failure references, remaining ranges and recovery claims in `monitor.inspect.coverage`.
On startup and each reconciliation sweep, a terminal successful event for the
same monitor and event type subtracts only its explicitly declared range. Partial
coverage splits the remainder. A successful unrelated poll, elapsed time and a
`deliver:false` result (or a legacy `[SILENT]`, including a reply that begins with
the marker, or blank success) alone do not resolve a gap. A routine
`deliver:false` answer or legacy `[SILENT]`/blank success is not a failure and
creates no gap; a bounded poll without a delivery target must record
`deliver:true` with a substantive (nonempty, non-silent) note to count as
coverage evidence. Reconciling a terminal `authored_no_delivery` result with
stored `deliver:false` (or legacy silent/blank output) waives its own pending
interval as routine success without evidence: it removes that entry from
pending (including entries persisted before upgrade), so `monitor.inspect`
shows no obligation for it and `monitor.remove` is not blocked by it. A
`deliver:false`, silent or blank result never closes an existing gap, and a gap
already materialized before upgrade remains an obligation until resolved with
evidence.
No recovery action or external side effect is replayed by coverage accounting.

Previously reconciled successes also count against later gaps of the same type.
Recorded socket evidence applies to current and later gaps across event types
on that monitor, but only within the verified interval.
Overlap skips and unmet contracts leave gaps, not successful evidence.
An unresolved `failed_no_retry`, `skipped` or `contract_unmet` gap queues one metadata-only intervention to the
monitor's configured `reportTo`, atomically with its durable escalation claim.
Backfill is checked first; a fully reconciled gap produces no intervention.
Without `reportTo`, the gap stays discoverable and unclaimed. Disabling a monitor
does not erase already admitted obligations; disabled and non-continuous monitors
do not acquire new obligations. History and claims remain after resolution.

Removal is blocked until pending work succeeds or its gaps are resolved with
evidence, except pending intervals waived by routine silent or blank success as
described above. Disable intake first. For large ledgers pass `coverage.nextOffset`
as `coverageOffset` to `monitor.inspect` until absent; concatenate pending and
claims, and concatenate remaining ranges and claims by gap event ID across pages.
Pages are live, not snapshots. Schema 46 fences older binaries that cannot track
admissions, schema 51 fences older binaries that predate native coverage
checkpoints, schema 54 fences older binaries that cannot honor
`operator_cancelled` receipts, schema 57 fences older binaries that do not record
operator-retry provenance, schema 65 fences older binaries that predate the
`/monitor` command cutover and reaction classification, schema 66 adds durable
event-linked first-attempt bind failure observations, schema 67 repairs
retry-budget columns on base-stamped schema-65 databases, schema 68 records
human/bot provenance for conversation context rows, schema 69 records a durable adapter handoff fence
on `deliveries` (`handed_off`) so a confirmed requester-answer replacement distinguishes never-handed-off
deliveries (safe to supersede) from post-handoff expiry (ambiguous, possibly already visible in the channel),
schema 70 adds nullable `monitors.canonical_repository` for canonical `owner/repo` monitor scope, schema 74 adds nullable `authored_outputs.deliver` and backfills legacy rows from their pre-decision note rule so runtime paths use the stored decision, and rollback requires restoring the corresponding pre-upgrade database.

The socket RPC `monitor.coverage.resolve` accepts `monitorId`, `claimId`,
`from`, `to`, and an `evidence` reference. It journals `actor=socket-peer`, rejects
conflicting reuse of a claim ID and is idempotent on identical retries.
Invalid or conflicting claims, invalid `monitor.test` coverage bounds, and
coverage-blocked `monitor.remove` requests return `invalid_params` with a reason.
Like
`monitor.settle`, its trust boundary is the local socket's filesystem permissions
and hello negotiation, not a separate operator credential. Unlike `monitor.settle`,
it rejects connections that declared adapter metadata in hello with `unauthorized`,
before validating parameters or writing coverage claims. This is a guard against
adapter misuse, not an authenticated operator role: hello metadata is self-reported,
and omitting adapter metadata does not prove operator identity. Socket access must
therefore remain restricted to trusted processes.
The caller is responsible for verifying the referenced
evidence before asserting bounded backfill or supersession.

An external scheduled producer may instead persist its source checkpoint and post
bounded payloads to a webhook monitor. Never derive coverage solely from the wall clock.
A change-driven producer's local skip receipt is not automatically gateway proof;
unresolved gateway gaps must prevent skipping, or be reconciled with bounded
verified evidence through the operator RPC. Native checkpoints supply declared
bounds, not automatic proof for a producer's local skip receipt.

`monitors add` returns the monitor ID and effective `reportTo` when configured. Omit `reportTo` to follow a chat or loopback delivery target as it changes, specify an origin to pin it, or set it to `null` for one-way notifications. The `monitors list` table shows `review` for a delivery target with no report destination (including legacy monitors); an explicit `null` opt-out renders `-`. Legacy monitors keep their existing behavior (no internal report) until you set `reportTo` or update their delivery target.

```sh
gajaeway monitors add --json '{"name":"weekday-review","trigger":{"kind":"cron","schedule":"30 8 * * 1-5","timezone":"Asia/Seoul"},"eventTypes":["review.due"],"burstPolicy":"dedupe","enabled":true}'
gajaeway monitors update <monitor-id> --schedule '0 9 * * 1-5'
gajaeway monitors update <monitor-id> --enabled false
gajaeway monitors update <monitor-id> --schedule '0 9 * * 1-5' --enabled true
gajaeway monitors update <monitor-id> --json '{"instruction":"Review the open queue."}'
gajaeway monitors update <monitor-id> --json '{"contextRollTokens":100000}'
gajaeway monitors update <id> --json '{"contextRollTokens":null}'
gajaeway monitors list
gajaeway monitors list --json
gajaeway monitors list --fields id,name,schedule --limit 20 --offset 20
gajaeway monitors inspect <monitor-id>
gajaeway monitors test <monitor-id> --type review.due --payload '{"source":"manual"}'
gajaeway monitors test <monitor-id> --wait=60
gajaeway monitors settle <event-id>
gajaeway monitors retry <event-id>
gajaeway monitors resolve <event-id> --evidence 'checked the turn left no task, ops, or event write'
```

`settle` marks an event that still owes authoring as `failed_no_retry`; it refuses an event with a live authoring lease and preserves any saved authoring-turn pointer. `retry` requeues a `failed` or `failed_no_retry` event for immediate reconciliation, provided it has no authored output or live lease. It resets the dispatch-attempt count and refreshes `updated_at` without changing `firedAt`, and also retains the saved authoring-turn pointer so an already accepted turn can be recovered safely. `retry` refuses a held protocol-failure settlement (`side_effects_committed`, `side_effects_unverified`, or `side_effect_scan_incomplete`). `resolve` is the evidence-backed path for the non-committed holds: it re-scans the events axis first and refuses a committed match or an incomplete scan, then records `resolution: { evidence, scan: "complete", resolvedAt }` on the settlement and requeues the event. All three commands print JSON with `{ eventId, done, previousStage?, reason? }`; a result with `done: false` exits with status 1. None of them reaps or retries authored output that is waiting on memory closure or delivery settlement.

`update` changes the existing monitor in place, preserving its identity and event history. Its `--json` value is a partial `MonitorSpec`: only supplied fields are merged into the current spec. Use either `--json` or the shorthand flags; `--schedule '<cron>'` and `--enabled true|false` may be used together. The enabled flag requires an explicit `true` or `false`. The command prints the resulting monitor ID as JSON. `list` prints a one-line-per-monitor table (`id`, `name`, `schedule`, `timezone`, `nextFire`, `events`, `target`, `reportTo`, `contextRollTokens`, `enabled`); `--json` emits `{ monitors, schedules, invalid }`, with `schedules` keyed by monitor ID and `invalid` listing stored monitors with invalid cron schedules or that fail to load (an empty array when there are none; older gateways omit it). Each schedule projection contains `effectiveTimezone` and nullable `nextFireAt.local` / `nextFireAt.utc`; those fields are not added to the monitor record. `--fields a,b,c` selects columns (an unknown name errors and lists the valid names) and `--limit N` / `--offset N` page the rows; both apply to `--json` as well. `sessions list` accepts the same flags. `inspect` returns `{ monitor, schedule, recentEvents }`, with the effective zone in `schedule.effectiveTimezone` and next local/UTC times in `schedule.nextFireAt.local` and `schedule.nextFireAt.utc`. `test` submits an event and returns its `eventId`; omit `--type` to use the monitor’s first declared type. Add `--wait` to observe stage events without polling (30-second default), or `--wait=SECONDS` to choose a non-negative timeout up to 24 hours. It exits when delivery, no-delivery, or dispatch failure is observed; on timeout it returns the latest observed stage, such as `batched`, `authored`, `delivered`, or `failed`. See [deployment](deployment.md) for `webhook`, `watcherRoots`, and `scriptRoot` configuration.
