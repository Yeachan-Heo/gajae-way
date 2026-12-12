# Idle monitor host reclamation: evaluation for #939

## Decision

**Do not implement or enable monitor reclamation against the current SDK pin.** Resident cost merits investigation, but a graceful release plus same-history restore contract has not been established. No runtime policy, configuration default, session binding, history, worker, or schema changes are made by this evaluation. Existing behavior remains unchanged.

The SDK prerequisite is [gajae-code#8395](https://github.com/Yeachan-Heo/gajae-code/issues/8395). This document is evidence and a follow-up plan, not proof that #939's deployment acceptance criteria are met.

## Evidence used

Gateway baseline: `bff82462c5` (dev). Gateway pins GJC **0.22.0**, whose source tag resolves to `22d6c082ce454f496b5f2561c307d1786059814b`.

Read-only measurement used one attach-only session-list snapshot and Linux `/proc` PSS/private-memory and CPU counters. No production session was created, inspected individually, released, signalled, resumed, or rebound. Raw session-list data remains local and is not committed. Only anonymous aggregates are published.

The committed sampler takes a caller-supplied snapshot, admits at most 64 unique live snapshot-idle process IDs, checks process start identity around each memory read and against its baseline, and excludes inaccessible/exited/reused processes. It never invokes GJC, signals a process, or reads transcripts. It does not establish runtime idleness, ownership, delivery settlement, or monitor classification. CPU is cumulative process user+system time, not wall time or CPU percentage.

## Resident-cost measurements

**Measured, single host** (one machine; process aggregates). Twenty session processes readable throughout the sampler run were idle in the initial broker snapshot; two snapshot candidates were excluded. These are **not proven continuously idle and not a monitor-only cohort**. No conversation/history-size information was collected. The snapshot can become stale during sampling; this is observational cost evidence, never reclamation authorization.

| Sample window (s) | Host PSS median, min–max (MiB) | Private median, min–max (MiB) | CPU since baseline median, min–max (s) |
| --- | --- | --- | --- |
| 1.444 | 411.12, 371.21–1754.93 | 408.67, 369.05–1752.29 | 0.000, 0.000–0.100 |
| 5.461 | 411.13, 371.17–1741.74 | 408.68, 369.01–1739.11 | 0.015, 0.000–0.560 |
| 15.448 | 411.10, 371.17–1749.98 | 408.64, 369.01–1747.31 | 0.050, 0.030–1.600 |

A separate read-only broker-process sample, also **measured, single host**, observed one broker at **350.65 MiB PSS** (median=min=max) and **0.030 CPU seconds** over **1.015 seconds**. This broker serves other activity; its cost is not attributable to these idle candidates. The broker sample and host windows were not simultaneous.

This supports a material resident-cost concern, not a leak diagnosis. Shared pages, allocator retention, unrelated traffic, stale activity state and the absence of controlled history sizes prevent attributing footprint to context length. Differences between windows are not evidence of a reclamation benefit. Sampling itself adds bounded read overhead; the reported window includes scan time, and per-process reads are not simultaneous.

### Reproduce the host aggregate safely

On Linux, capture one authorized read-only snapshot; do not repeatedly inspect every session:

```sh
gjc sdk session list --scope all --attach-only --json > /tmp/idle-session-snapshot.json
bun scripts/measure-idle-hosts.ts /tmp/idle-session-snapshot.json "$(getconf CLK_TCK)"
```

Keep the raw snapshot private. Output contains aggregates only. A broker-specific measurement needs separately authorized read-only process selection; the script deliberately does not discover or contact brokers. Do not use this script to decide whether a process can be stopped.

## Contract and correctness findings

### Existing lifecycle paths are not interchangeable

1. **Idle-fenced close is not non-escalating unload.** At the pinned SDK, [`lifecycle.ts:7810–7868`](https://github.com/Yeachan-Heo/gajae-code/blob/22d6c082ce454f496b5f2561c307d1786059814b/packages/coding-agent/src/sdk/broker/lifecycle.ts#L7810-L7868) rejects signal fallback when an idle close cannot initially be delivered. However, after a close acknowledgment, lines 7831–7865 can escalate to SIGTERM and SIGKILL on teardown timeout. Reusing it would violate #939's no-forced-close requirement. Do not infer preservation of checkpoint/receipts merely because a close was accepted.
2. **Persona retirement directly signals hosts.** `OriginActor.retireIdleHost` in `packages/gateway/src/orchestrator/persona-session.ts` calls `terminateHost`; `BrokerSessionPort.terminateHost` in `session-port.ts` uses process signals. Its separate background-job probe is not an atomic release fence. Existing persona behavior is left untouched, not adopted for monitors.
3. **Monitor close currently retires an already-replaced binding.** `MonitorPropagator`'s retirement path in `packages/gateway/src/monitors/propagate.ts` requires that the session is no longer the current binding and has no authoring pointer before an idle-fenced close. That is post-roll cleanup, not an unload of a healthy current session. Bypassing the current-binding check would remove a safety condition.
4. **Restore failure can roll history today.** `BrokerSessionPort.bind` (`session-port.ts:775–826`) tries `resume` for saved non-live authority. Broker-unavailable/authority errors propagate, but other resume failures fall through to `rotateEpoch` and bind a replacement. Reclamation needs an explicit durable released-session state whose restore failure retains the same binding and pending events and surfaces a private hold; the existing fallback is not acceptable for intentionally unloaded healthy sessions.
5. **Resume support is necessary, not sufficient.** `BrokerSessionPort.resume` (`session-port.ts:1464–1526`) locates the unique saved transcript, validates ownership, and rechecks live authority after lifecycle resume. That is useful existing machinery. It does not by itself prove checkpoint/receipt continuity through a new release operation, background-job races, or restart during release.

### Normal broker reclamation baseline

The pin's [`watchSessionHostClientAttachment`](https://github.com/Yeachan-Heo/gajae-code/blob/22d6c082ce454f496b5f2561c307d1786059814b/packages/coding-agent/src/commands/sdk.ts#L302-L366) watches attached-client counts and a session-work lease. Attached clients/work leases keep a host alive; detached grace is distinct from the first-attachment grace. Its existing SDK tests cover attachment/lease timing, including uncertainty in endpoint evidence.

This is not proof of the gateway's full release contract: gateway authoring pointers, unconfirmed deliveries, concurrent monitor wakes, same-checkpoint restoration and restart reconciliation were not demonstrated by those timing tests. No natural reap was deliberately triggered in production. A normal-reap cold-resume benchmark therefore remains **unmeasured**, not assumed safe or free.

## Break-even model — synthetic, not measured cold-resume performance

For planning only, let `M` be warm resident MiB, `I` the inter-event idle interval, `D` the configured idle threshold and `L` the cold-start resident duration before the next event. Ignoring active-run cost common to both alternatives, and assuming the host can be released at `D` and restored before the next event, the hypothetical cold policy's mean idle-window residency is `M * min(1, (D + L) / I)`. A positive memory-only saving requires `I > D + L`. This is not a measured break-even or a CPU/latency objective.

**Synthetic assumptions:** M=411.1 MiB (rounded observed median used as a hypothetical constant), D=60 s, L=2 s, additional cold-start CPU=0.5 s/cycle. Neither L nor cold CPU was measured. Checkpoint loading, model input caching, teardown overlap, repeated-cycle drift and broker overhead are excluded.

| Hypothetical interval | Warm MiB | Cold-policy mean MiB | Memory-only saving | Decision in model |
| --- | --- | --- | --- | --- |
| 30 s | 411.1 | 411.1 | 0% | Keep warm: threshold never reached; premature cold starts only add CPU/latency |
| 300 s | 411.1 | 85.0 | 79.3% | Potential saving, conditional on safety and deadline slack |
| 900 s | 411.1 | 28.3 | 93.1% | Potential saving, conditional on safety and deadline slack |

If deadline slack is below L, keeping warm wins even for a long interval. An event-only monitor has no reliable next dispatch time; do not treat missing schedule information as infinite slack. No claim is made that these savings occur in the SDK or that 0.5 CPU seconds is acceptable. **A measured operational break-even, missed-deadline rate, cache-input effect and repeated-cycle benefit remain unknown.**

## Required follow-up before opt-in implementation

1. Land and pin the non-escalating, atomic idle-release contract in gajae-code#8395. Preserve session/checkpoint/operation identity and define refusal and uncertain outcomes. Unknown evidence retains the host; no kill or forced-close fallback.
2. Add a durable release/restore lifecycle record tied to current binding and host incarnation, with a stored last-activity record. Serialize against authoring, pending receipts/deliveries, jobs and wakes. A configured idle threshold is eligibility, never sufficient proof. Use the existing lifecycle/sweep, no permanent polling worker.
3. Preserve pending events across ambiguous release/resume and controller/broker restart. On restore refusal, privately hold with an owned diagnostic and retain the same session, rather than taking bind's replacement fallback.
4. In an isolated unauthenticated fixture, prove same-session/checkpoint restoration and exactly-once next-event handling; test active/unresolved turn, queued prompt/job, unconfirmed delivery, binding changes, concurrent wake, release timeout, restore error and restart at each boundary. Confirm previous side effects are not repeated.
5. Run paired warm / normal-broker-reap / explicit-release trials across several history sizes (including compacted histories) and intervals. Record host+broker time-weighted PSS, CPU/cycle, p50/p95 restore latency, deadline misses, input/cache token accounting and peak simultaneous cold-start cost. Repeat enough cycles to expose retained-memory drift. Keep frequent monitors warm; require configured lead time, bounded concurrent resumes and staggered starts. Decide acceptable latency/CPU budgets with the operator rather than inventing them.
6. Only after that evidence supports it, add a default-off policy and test disabled behavior unchanged. Do not close #939 before the above criteria have evidence.

## Verification scope

New sampler tests are synthetic parser/aggregation tests, **not release/restore tests**. Red: the new test file against dev before the sampler existed produced 0 pass / 1 fail / 1 module-load error. Green: 7 pass / 0 fail, 14 assertions. Focused unchanged-runtime regression suites plus the sampler: **345 pass / 0 fail**, 5 files, 5688 assertions (`persona-host-cap`, `monitor-compaction`, `monitor-recovery`, `monitor-bind-failure`, sampler). These tests do not establish a new reclamation policy's acceptance matrix.

The requested opt-in-off / cold same-history / busy retention / restart / private restore-failure scenarios remain deployment gates for the follow-up. There is no new policy to test yet. No existing tests were weakened and no runtime defaults or guidance were changed, because enabling reclamation is not supported by the current evidence.
