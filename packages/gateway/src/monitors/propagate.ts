import { AsyncLocalStorage } from "node:async_hooks";
import { readdir, readFile, realpath, stat } from "node:fs/promises";
import { join } from "node:path";
import {
	CATCH_ALL_EVENT_ORIGIN,
	type ChatMessagePayload,
	eventTypeOrigin,
	isSilenceToken,
	isSilentOutput,
	type MonitorChannelTarget,
	type MonitorEventOperatorResult,
	type MonitorEventRecord,
	type MonitorEventSettlement,
	type MonitorRecord,
	monitorSessionOrigin,
	type OriginRef,
	originKey,
	type ProtocolFailureReason,
	parseOriginKey,
} from "@gajae-gateway/protocol";
import {
	envelopeErrorCode,
	GjcCliError,
	projectOpState,
	requiresOperatorHold,
	type StatusReport,
	TranscriptIncompleteError,
} from "@gajae-gateway/subsession";
import type { GjcModelSelection, GjcServiceTier } from "../config";
import type { DeliveryService } from "../delivery/delivery";
import { FUNCTIONAL_READINESS_FAILURE_THRESHOLD, FUNCTIONAL_READINESS_WINDOW_MS } from "../functional-readiness";
import type { MemoryClosureQueue } from "../memory/closure";
import { oversizedMemoryFiles } from "../memory/debloat";
import { loadRegistry } from "../memory/registry";
import { isBrokerUnavailable, isCliQueueTimeout } from "../orchestrator/broker";
import { endedWithoutResult } from "../orchestrator/cli-session-port";
import { isRebindableCode, sanitizeDiagnostic, sanitizeDiagnosticDetail } from "../orchestrator/rebind";
import {
	isSessionBusy,
	isSessionUnavailable,
	LastAssistantUnreadableError,
	type SessionBinding,
	SessionBusyStalledError,
	type SessionPort,
	SessionReadinessTimeoutError,
	type SessionRequestResult,
	SessionRequestTimeoutError,
	SessionTerminalError,
	sessionRequestStep,
	type WorkerOutputResult,
} from "../orchestrator/session-port";
import { SweepLimiter } from "../orchestrator/sweep-limiter";
import {
	isRelayTransportFailure,
	RelayClosedError,
	RelayHelloError,
	RelayRefusedError,
} from "../orchestrator/tail-runner";
import { conversationLanguageInstruction } from "../server/conversation-language";
import { LocalizationResolver } from "../server/localization";
import { BrokerAuthorityError, type Store } from "../store";
import { isBrokerPromptBusyRefusal } from "../store/groups/bindings";
import {
	MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS,
	MONITOR_EVENT_MAX_OPEN_AGE_MS,
	MONITOR_EVENT_RETRY_BACKOFF_MS,
	type MonitorEventDbRow,
	RECONCILABLE_STAGES,
	TERMINAL_STAGES,
} from "../store/groups/monitors";
import type { WriteTx } from "../store/tx";
import {
	type AuthoringFailureClass,
	buildMonitorCompactionDigest,
	type CompactionPort,
	classifyAuthoringFailure,
	classifyExecutorFailure,
	classifyProtocolFailure,
	decideSessionRoll,
	type ExecutorFailureReason,
	isAsideTimeoutFailure,
	isAuthoredEchoSuspected,
	isOrphanedExecutorFailure,
	MONITOR_BUSY_FAILURE_ROLL_THRESHOLD,
	MONITOR_CONTEXT_FAILURE_ROLL_THRESHOLD,
	MONITOR_DIGEST_MAX_NOTES,
	MONITOR_PRIOR_RUN_BUSY_FAILURE_ROLL_THRESHOLD,
	MONITOR_PROTOCOL_FAILURE_ROLL_THRESHOLD,
	MONITOR_STALLED_BUSY_REPLACEMENT_EVIDENCE_MS,
	type MonitorDigestNote,
	type NativeCompactionResult,
	type NativeCompactionStatus,
	type SessionRollReason,
	unavailableCompactionPort,
} from "./compaction";
import {
	type PreAuthorEventProof,
	readPreAuthorState,
	recordPreAuthorDispatchProvenance,
	savePreAuthorEventProof,
} from "./pre-author-check";
import { readMonitorProcedure } from "./procedure";
import { MONITOR_PENDING_SESSION_RESET_PREFIX, type MonitorRegistry, monitorPendingSessionResetKey } from "./registry";
import { cronMatches, nextCronFire } from "./triggers/cron";

function cronPeriodMs(monitor: MonitorRecord, firedAt: string): number | undefined {
	const trigger = monitor.trigger;
	if (trigger.kind !== "cron") return undefined;
	const from = new Date(firedAt);
	const next = nextCronFire(
		trigger.schedule,
		from,
		trigger.timezone ?? Intl.DateTimeFormat().resolvedOptions().timeZone,
	);
	return next ? next.getTime() - from.getTime() : undefined;
}

/**
 * Legacy scheduled slots carried exact cron-minute timestamps even after an
 * older retention sweep deleted their monitor_slots row. Manual submissions
 * carry ordinary arrival timestamps. This is only used for pre-marker pointers.
 */
function isCronSlotTimestamp(monitor: MonitorRecord, firedAt: string): boolean {
	const trigger = monitor.trigger;
	if (trigger.kind !== "cron") return false;
	const at = new Date(firedAt);
	if (!Number.isFinite(at.getTime()) || at.getUTCSeconds() !== 0 || at.getUTCMilliseconds() !== 0) return false;
	try {
		return cronMatches(trigger.schedule, at, trigger.timezone ?? Intl.DateTimeFormat().resolvedOptions().timeZone);
	} catch {
		return false;
	}
}

/** Candidate notes read per digest slot, so skipped echo/silent notes do not starve the digest. */
const DIGEST_NOTE_SCAN_FACTOR = 4;
/** turn.result has this UTF-8 byte ceiling and no cursor to page past it. */
export const MONITOR_AUTHORING_RESULT_MAX_BYTES = 16 * 1024;
// Batch sizes guarantee every entry a minimum share of the ceiling. Smaller
// batches leave each entry proportionally more, so a single-event report can use
// nearly all of it. 32 entries: 1 + 32 * (500 + 1) = 16,033 bytes.
export const MIN_AUTHORING_ENTRY_BYTES = 500;
export const MAX_BURST_EVENTS_PER_TURN = Math.floor(
	(MONITOR_AUTHORING_RESULT_MAX_BYTES - 1) / (MIN_AUTHORING_ENTRY_BYTES + 1),
);
// Change-only answers may also carry bounded factKey/revision metadata, so their
// entries get a larger minimum share: 1 + 8 * (2046 + 1) = 16,377 bytes.
export const MIN_CHANGE_ONLY_AUTHORING_ENTRY_BYTES = 2_046;
export const MAX_CHANGE_ONLY_BURST_EVENTS_PER_TURN = Math.floor(
	(MONITOR_AUTHORING_RESULT_MAX_BYTES - 1) / (MIN_CHANGE_ONLY_AUTHORING_ENTRY_BYTES + 1),
);

/** Serialized bytes each entry may use so a batch of this size fits the result ceiling. */
export function authoringEntryBudgetBytes(eventCount: number): number {
	return Math.floor((MONITOR_AUTHORING_RESULT_MAX_BYTES - 1) / Math.max(1, eventCount)) - 1;
}

const BRACKETED_SILENCE_SUFFIX = /\[(?:SILENT|NO[ _]REPLY)\]\s*$/i;
const BRACKETED_SILENCE_PREFIX = /^\[(?:SILENT|NO[ _]REPLY)\]/i;
const BARE_SILENCE_PREFIX = /^(?:SILENT|NO[ _]REPLY)(?=\s|$)/;
const BARE_SILENCE_SUFFIX = /(?:^|\s)(?:SILENT|NO[ _]REPLY)\s*$/;
const MARKDOWN_CODE = /```[\s\S]*?```|(`+)[^\n]*?\1/g;

/**
 * Reject every silence-marker shape the authoring rule forbids, including
 * leading SILENT markers followed by prose and closing NO_REPLY tokens that the
 * shared chat silence grammar leaves as prose.
 */
function hasAuthoringSilenceMarker(note: string): boolean {
	if (isSilentOutput(note)) return true;
	const prose = note.replace(MARKDOWN_CODE, "").trim();
	if (
		BRACKETED_SILENCE_SUFFIX.test(prose) ||
		BRACKETED_SILENCE_PREFIX.test(prose) ||
		BARE_SILENCE_PREFIX.test(prose) ||
		BARE_SILENCE_SUFFIX.test(prose)
	)
		return true;
	const lastLine = prose.split(/\r?\n/).at(-1)?.trim() ?? "";
	return isSilenceToken(lastLine);
}
const DISPATCH_GROUP_META_PREFIX = "monitor_dispatch_group:";
/** Coalesced events admitted within this window belong to one burst. */
const COALESCE_BURST_WINDOW_MS = 250;
function dispatchGroupKey(eventId: string): string {
	return `${DISPATCH_GROUP_META_PREFIX}${eventId}`;
}
const ECHO_FAILURE_CODE = "authored_echo_suspected";
const ECHO_FAILURE_DETAIL = "delivery suppressed: note echoes the monitor contract without new evidence";

export const MONITOR_REPORT_MESSAGE_ID_PREFIX = "monitor-report:";

/** Product-level semantics for the seeded maintenance events (generic, persona-independent). */
const MAINTENANCE_GUIDANCE: Record<string, string | undefined> = {
	"memory.canonicalize":
		"For memory.canonicalize events: read the memory tree's daily/ captures, append the durable facts into their canonical axis files (people/ projects/ decisions/ events/ tasks/ channels/ ops/ reflections/ plus any axis registered in the corpus's axes.json), keep every original byte (never delete or summarize-replace, move stray root files into an axis directory with their raw content preserved), and make new files reachable from MEMORY.md. ops/ holds repeatable operating rules, runtime/session/tool procedure, principles distilled from failure, and state the next executor picks up; it is routable, so write into ops/rules/, ops/distillations/ or ops/handoffs/ and never one growing file, and never put raw transcript, secrets or dated small talk there. reflections/ holds what you learned about your own behaviour as dated append-only entries named reflections/YYYY-MM-DD.md (several entries per day are fine, per-subject files are not); each entry records source/time, the observed failure or drift, the invariant learned, why it matters, the concrete next action, and its promotion target - an operating invariant promotes to ops/rules, a cross-incident learning to ops/distillations, and a project or person correction to that axis. ops constrains what to do before acting; decisions/ records what was chosen at a point in time and why. Metadata for the graph: give each canonical file YAML frontmatter with `aliases:` (Korean AND romanized name pairs - a matcher that only knows one script misses the other) and `tags:` (a few stable topic labels; tags power retrieval boosts and Obsidian tag groups). The mechanical crosslinking itself is deterministic: run `gajaeway memory autolink` at the end of your pass - it wraps the first mention of every aliased canonical file in a relative link without touching any other byte. You may still hand-link where judgment is needed, and you may append `근거:`/`관련:` evidence lines at the END of a file when you personally know the causal source (never fabricate causality from date coincidence; existing wording stays untouched). The gateway commits; you only write files.",
	"memory.audit":
		"For memory.audit events: run the memory validator (gajaeway memory audit) and put a one-line pass report or the failure diagnostics plus your repair attempt into the note.",
	"memory.debloat":
		"For memory.debloat events: the payload lists every memory file larger than thresholdBytes in oversized (path, bytes); an entry with limitBytes must end up under that lower limit, because new sessions load that file only below it; when oversized is empty set deliver to false and record a short note that nothing exceeded the threshold. Otherwise split each listed file into a routable structure under the same axis: a directory whose index.md holds only one-line pointers to topic- or date-sliced children, each under the threshold; an index.md that is itself listed is split the same way into sub-directories with their own index.md, so indexes nest instead of growing flat; preserve every original byte (move, never summarize-replace or delete), repoint every link to the moved content and keep it reachable from MEMORY.md, never hand-edit generated surfaces, then run the memory validator (gajaeway memory audit) and report each split file with its new layout plus the audit result.",
};

/** First line of every monitor authoring prompt: execute before reporting. */
export const MONITOR_AUTHORING_HEADER =
	"Monitor events fired. Do the work they call for now, using your tools, before you reply.";
/** The report rule that precedes the JSON response contract. */
export const MONITOR_AUTHORING_REPORT_RULE =
	"Report only after the work is done. Each note states what you actually did and found: commands run, files changed, commits, links, results. A note that restates the task instead of reporting results is rejected and not delivered. Keep the entire JSON response under 16 KiB (UTF-8), including all events and JSON syntax. Summarize long results and link to details.";

/** Scheduled monitors only: a turn that waits for outside work blocks its own next slots. */
export const MONITOR_AUTHORING_NO_WAIT_RULE =
	"This monitor runs on a schedule, and its next run cannot start until this turn ends. Do not wait or poll for CI, reviews, releases or work lanes to finish: check each once, report what is still pending, and let the next run pick it up.";
/** Manual runs keep the same no-wait rule without claiming a scheduled slot is blocked. */
export const MONITOR_AUTHORING_MANUAL_NO_WAIT_RULE =
	"This is a manual run, not a scheduled slot. Do not wait or poll for CI, reviews, releases or work lanes to finish: check each once, report what is still pending, and let a later run pick it up.";
/** Required per-entry delivery decision; never encode silence in the note text. */
export const MONITOR_AUTHORING_DELIVER_RULE =
	"Every entry must include a boolean `deliver`: true to send the note to the audience, false to record a note that must not be delivered. When deliver is false, still write the full note of what you did or found, and never write a silence marker (such as the SILENT or NO_REPLY token) in the note, alone, at the start followed by prose, or at the end. deliver true requires a non-empty note that is not a silence marker. This deliver rule overrides any monitor instruction that asks for a silence marker: for a clean run, set deliver to false and write the factual note.";

/**
 * The authoring turn prompt. Execution comes first and the JSON report last:
 * when the response format led ("Author monitor events ... Respond ONLY with
 * JSON"), sessions answered the format without doing the work and restated
 * the instruction as the note (#369). The event array stays the final
 * segment of the prompt.
 */
export function buildMonitorAuthoringPrompt(input: {
	readonly guidance?: string;
	readonly procedure?: string;
	readonly digest?: string;
	readonly languageInstruction?: string;
	readonly events: readonly { readonly eventId: string; readonly eventType: string; readonly payload: unknown }[];
	readonly changeOnlyPolicy?: boolean;
	readonly scheduled?: boolean;
	readonly manual?: boolean;
}): string {
	const lines = [MONITOR_AUTHORING_HEADER];
	if (input.guidance) lines.push(`Task: ${input.guidance}`);
	if (input.languageInstruction) lines.push(input.languageInstruction);
	if (input.procedure) lines.push(input.procedure);
	if (input.digest) lines.push(input.digest);
	if (input.scheduled) lines.push(MONITOR_AUTHORING_NO_WAIT_RULE);
	else if (input.manual) lines.push(MONITOR_AUTHORING_MANUAL_NO_WAIT_RULE);
	lines.push(MONITOR_AUTHORING_REPORT_RULE);
	lines.push(MONITOR_AUTHORING_DELIVER_RULE);
	if (input.changeOnlyPolicy) {
		const msg1 = "Include optional `factKey` and `revision` fields for stable facts. ";
		const msg2 = "Use consistent keys (e.g., 'repo-A/pr/42/merge') and distinct revisions ";
		const msg3 = "for each outcome (e.g., 'merged@abc123'). Identical pairs deliver once per ";
		const msg4 = "audience; re-reports are recorded but not sent again.";
		lines.push(msg1 + msg2 + msg3 + msg4);
	}
	const format = input.changeOnlyPolicy
		? `{"eventId","note","deliver","factKey"?,"revision"?}`
		: `{"eventId","note","deliver"}`;
	lines.push(
		`Respond ONLY with a JSON array containing exactly one ${format} object (at most ${authoringEntryBudgetBytes(input.events.length)} bytes of compact UTF-8 JSON, escaping included) as the entry per event: ${JSON.stringify(input.events)}`,
	);
	return lines.join("\n");
}

/** Stable, public-safe dispatch failure codes. */
type DispatchFailureCode =
	| "session_bind_failed"
	| "authoring_turn_failed"
	// The runtime still had a turn running on the authoring session after the
	// bounded busy wait. Nothing was sent; the event is replayed as-is.
	| "session_busy"
	// The host answered busy and its activity/transcript progress evidence stayed
	// unchanged through the whole stall wait. Nothing was sent; unlike an ordinary
	// busy refusal this is not backoff-exempt and does not feed the busy threshold.
	| "session_busy_stalled"
	// Context-class authoring failure: empty response, context-length rejection
	// or a zero-token completion. Distinct from `authoring_response_invalid`
	// because only this class is evidence that compaction did not happen.
	| "authoring_context_exhausted"
	| "authoring_response_invalid"
	// The protocol response was unreadable, but the turn already committed its
	// authored side-effect evidence (event file). Terminal and never re-authored.
	| "authoring_response_invalid_committed"
	// The protocol response was unreadable and the events axis was clean, but that
	// scan covers one tool surface only: an effect committed to another axis is
	// not disproven. Held terminally without replay until an operator resolves it.
	| "authoring_response_invalid_side_effects_unverified"
	// The protocol response was unreadable, but the turn's committed side-effect
	// evidence could not be ruled out (an incomplete committed-file scan).
	// Held terminally without replay.
	| "authoring_response_invalid_scan_incomplete"
	// Executor-class: the aside collection worker hit its 300s cap. Its own code
	// so it can never be read as, or aggregated with, context exhaustion.
	| "aside_timeout"
	// Executor-class: the child process died on the wrapper's timeout while the
	// external daemon's work kept running, so the next tick stacks a duplicate.
	// Its own code because the operator action is "reclaim the external
	// executor", not anything to do with this session.
	| "orphaned_executor"
	// Executor-class: a worker timeout, external tool failure or lock skip that
	// is neither the aside worker nor an orphaned external run.
	| "executor_failed"
	| "delivery_prepare_failed"
	// The gateway stopped while this attempt's authoring turn was still in
	// flight (#225). Recoverable: the lease is released at once so the next boot
	// re-dispatches instead of waiting for the lease to expire, and the failure
	// row names the session whose host may have outlived the gateway.
	| "gateway_shutdown"
	| "session_host_unavailable"
	// The runtime accepted the prompt but no agent run ever started (`phase=submission`
	// with an agent-runtime cause), or gjc returned its exact prior-run-busy terminal
	// failure. Nothing was sent and the event replays cleanly on the fresh session.
	| "session_submission_wedged"
	| "authoring_result_unreadable"
	| "broker_authority_refused"
	| "event_type_invalid"
	| "monitor_invalid"
	| "internal_error";

/**
 * Failures that say nothing about the dispatch path, so the #179 retry backoff
 * does not apply: ordinary `session_busy` and the classified prior-run-busy
 * terminal failure sent nothing (and the roll moves the next attempt to a fresh
 * session), while `gateway_shutdown` was this process's own stop (#225: the next
 * boot re-dispatches at once). `gateway_shutdown` also refunds its dispatch
 * attempt in `#interruptClaims`, so repeated supervisor restarts cannot exhaust
 * the retry budget for monitor work that never failed on its own (#998).
 * `session_busy_stalled` is deliberately absent globally: each stalled attempt already
 * spent its bounded no-progress wait, and without a protected scheduled slot
 * (manual, shared-batch, operator-reset or past-window work) an immediate retry
 * only burns the budget against the same wedged host. The single-slot protected
 * window uses the shared helper below to bypass backoff and refund the attempt
 * together.
 */
const BACKOFF_EXEMPT_FAILURES: ReadonlySet<string> = new Set<DispatchFailureCode>([
	"session_busy",
	"gateway_shutdown",
	"session_host_unavailable",
	"session_submission_wedged",
]);

/**
/** How long shutdown waits for in-flight authoring turns before marking them
 * interrupted. The monitor and persona drains run concurrently; together with
 * the 5s connection settle this keeps an ordered stop inside a 40s
 * `TimeoutStopSec` (#225).
 */
export const MONITOR_SHUTDOWN_DRAIN_MS = 10_000;

/**
 * Consecutive scoped bind failures on the same origin+epoch before triggering
 * a rebind to a fresh epoch. Issue #780: one poisoned session key caused 6
 * consecutive events to drop with no escalation until restarted.
 */
export const MONITOR_BIND_TIMEOUT_REBIND_THRESHOLD = 3;
/** One retired and one active uncertain create scope per monitor origin at most. */
const MAX_PENDING_MONITOR_SESSION_CREATE_SCOPES = 2;

/**
 * Consecutive terminal failed events per origin before emitting an escalation.
 * Issue #780: when K consecutive events fail, escalate once per streak so the
 * operator sees the dark monitor within hours.
 */
export const MONITOR_FAILED_EVENT_ESCALATION_THRESHOLD = 3;

/** A live dispatch claim, so a bounded shutdown can fail and release exactly what this process holds. */
interface LiveClaim {
	readonly leaseId: string;
	readonly batchId: string;
	readonly origin: string;
	readonly attempt: number;
	readonly phase: () => string;
	readonly sessionId: () => string | undefined;
}

function canForgetUnavailableResult(turn: AuthoringTurnPointer, output: WorkerOutputResult): boolean {
	// A capped turn.result proves neither loss nor permission to repeat completed work.
	return (
		output.status === "unavailable" &&
		output.code !== "incomplete_body" &&
		(!turn.sizeRolled || output.definitiveLoss === true)
	);
}

/**
 * A completed operation whose own result is truncated can never become readable
 * through turn.result (the query has no cursor), so terminal/recovery paths can
 * release its pointer as a terminal unreadable result. Active retries still hold
 * it through canForgetUnavailableResult so completed work is never re-authored.
 */
function isPermanentlyTruncatedResult(output: WorkerOutputResult): boolean {
	return output.status === "unavailable" && output.code === "incomplete_body";
}

interface AuthoringTurnPointer {
	readonly sessionId: string;
	readonly opRef: string;
	readonly eventIds: readonly string[];
	readonly manualCron?: boolean;
	readonly sizeRolled?: boolean;
	// Operations sent before schema 74 answer with `{eventId, note}` and no
	// explicit deliver decision. New operations are versioned so only their
	// pre-schema saved results keep the base note/silence rule.
	readonly explicitDeliver?: true;
}

type ExhaustedTurnDisposition =
	| { readonly kind: "terminal"; readonly raw: string | undefined }
	// `running`: the runtime positively reports the turn accepted or in flight; it
	// holds until there is termination evidence. `unresolved`: nothing proves the
	// turn is running or readable, so the hold is bounded by its age (#702).
	| { readonly kind: "hold"; readonly reason: "running" | "unresolved" }
	| { readonly kind: "resume"; readonly turn: AuthoringTurnPointer }
	| { readonly kind: "monitor_invalid"; readonly raw: string };

/**
 * The saved authoring turn's own result (`turn.result` by clientRef) is not
 * readable. Never inferred from the session's latest assistant message, which a
 * later turn in the same session may already have replaced (#702).
 */
class AuthoringResultUnavailableError extends Error {
	readonly code: Exclude<WorkerOutputResult, { status: "proven" }>["code"];
	constructor(code: Exclude<WorkerOutputResult, { status: "proven" }>["code"]) {
		super(`authoring turn result unavailable (${code})`);
		this.name = "AuthoringResultUnavailableError";
		this.code = code;
	}
}

class FirstAttemptBindObservationUnconfirmedError extends Error {}

export interface MonitorDispatchFailure {
	readonly eventId: string;
	readonly code: DispatchFailureCode;
}

/**
 * Consecutive stalled busy refusals evidenced by the SessionPort progress probe.
 * The same session/epoch must refuse with an unchanged readable activity and
 * transcript fingerprint for at least one hour and past the slot's protected
 * retry window before a replacement is armed. Any change clears this record.
 * Refusals without a protected window leave an existing record untouched.
 */
export interface StalledBusyEvidence {
	readonly sessionId: string;
	readonly epoch: number;
	/** Port-generated positive evidence: unchanged activity stamp and transcript metadata. */
	readonly progress: string;
	/** End of the earliest protected scheduled-slot retry window, when one applies. */
	readonly protectedUntil: number | undefined;
	/** When this exact fingerprint was first observed. */
	readonly since: number;
	readonly refusals: number;
}

/**
 * Observable safety-net state for one monitor session origin (issue #68).
 *
 * `turns` is recorded but never a roll trigger — it exists so an operator can
 * see how long a session has been alive next to the failure evidence.
 */
export type PendingCompactionSampleResult = "noop" | "reduced" | "inconclusive";

export interface PendingCompactionVerificationState {
	readonly sessionId: string;
	readonly epoch: number;
	readonly tokensBefore: number | undefined;
}

export interface MonitorSessionSafetyState {
	/** Authoring turns taken in the current epoch. OBSERVATIONAL ONLY. */
	turns: number;
	/**
	 * Consecutive context-class authoring failures attributable to the CURRENT
	 * session, with no answered turn since. Reset by any non-empty answer and by
	 * a roll. This is the only counter the roll decision reads.
	 */
	contextFailures: number;
	/**
	 * Context-class failures that were NOT counted because they came from a
	 * stale or replayed event, or from a dead epoch (diagnostic). A dead
	 * session's failures must never roll its successor.
	 */
	staleContextFailures: number;
	/** Executor-class failures in this epoch — timeouts, tools, locks (diagnostic). */
	executorFailures: number;
	/**
	 * Executor-class failures that left external work running behind a dead
	 * child (diagnostic). Never part of the context streak: the session is fine,
	 * the external executor is not.
	 */
	orphanedExecutorFailures: number;
	/**
	 * Coded reason of the last executor-class failure. Survives a roll on
	 * purpose: an unreclaimed external executor is not fixed by rolling a
	 * session, so the signal must not be wiped by one.
	 */
	lastExecutorReason: ExecutorFailureReason | undefined;
	/** Protocol-class failures in this epoch — malformed or off-contract answers (diagnostic). */
	protocolFailures: number;
	/**
	 * Coded reason of the last protocol-class failure. The offending answer text
	 * is never logged (it can carry secrets), so this coded rule name is the only
	 * diagnosis an operator gets — without it, an off-contract session is
	 * indistinguishable from any other invalid answer (measured: jip-gajae
	 * `sns-threads`, 19 identical failures in one day).
	 */
	lastProtocolReason: ProtocolFailureReason | undefined;
	/**
	 * Consecutive `session_busy` dispatch failures in this epoch: the runtime
	 * never went idle for a whole bounded busy wait. Reset by any other outcome
	 * except a stalled wait, which preserves this streak. A streak is a stalled
	 * session, and the only remedy is a new one (#263).
	 */
	busyFailures: number;
	/** Own evidence for stalled busy waits, not counted in `busyFailures` or executor failures. */
	stalledBusyEvidence: StalledBusyEvidence | undefined;
	/**
	 * Session id captured when a busy roll was armed: the host to end at the
	 * roll boundary. Taken from the bind, not the sessions row, because a
	 * session that never finished a turn has no row yet.
	 */
	stalledSessionId: string | undefined;
	/** Consecutive exact `sdk_prompt_terminal_failed` prior-run-busy failures in this epoch. */
	priorRunBusyFailures: number;
	/** Consecutive first-attempt bind failures for this origin, across session rolls. */
	firstAttemptBindFailures: number;
	/** Result of the last native-compaction attempt, or undefined if never attempted. */
	nativeCompaction: NativeCompactionStatus | undefined;
	/**
	 * A `succeeded` compaction whose effect is pending verification by the next
	 * context sample. It is NOT proof of failure yet, so it never arms a roll alone.
	 */
	pendingCompactionVerification: PendingCompactionVerificationState | undefined;
	/** Last observed context token count in the current session epoch. */
	lastContextTokens: number | undefined;
	/** Armed roll: consumed at the next dispatch boundary. */
	pendingRoll: SessionRollReason | undefined;
	/** Reason of the last roll actually performed. */
	lastRoll: SessionRollReason | undefined;
	/** Consecutive scoped bind failures for the current epoch. Issue #780 rebind. */
	bindTimeoutFailures: number;
	/** Epoch number when bind failures started being tracked. */
	bindTimeoutEpoch: number | undefined;
	/** Whether we've escalated for the current streak of failed events. */
	escalatedForCurrentStreak: boolean;
}

/**
 * Determine the effective external publication target based on the monitor's publication mode.
 * Returns undefined if publication should not happen (kind: "none").
 */
function resolvePublicationTarget(
	{ publication, channelTarget }: MonitorRecord,
	ownerTarget: { readonly origin: OriginRef } | undefined,
): MonitorChannelTarget | undefined {
	if (!publication) return channelTarget ?? ownerTarget;

	switch (publication.kind) {
		case "none":
			return undefined;
		case "owner":
			return ownerTarget;
		case "target":
			return publication.target;
	}
}

export class MonitorPropagator {
	readonly #database: Store;
	readonly #registry: MonitorRegistry;
	readonly #sessionPort: SessionPort;
	readonly #sweep: SweepLimiter;
	/** Marks replay only; controls stay outside sweep scope, and concurrent live dispatch is unaffected. */
	readonly #replaying = new AsyncLocalStorage<boolean>();
	readonly #memory: MemoryClosureQueue;
	readonly #delivery: DeliveryService;
	readonly #emit: (event: MonitorEventRecord) => void;
	readonly #ownerTarget: { readonly origin: OriginRef } | undefined;
	readonly #deliver: ((payload: ChatMessagePayload) => void) | undefined;
	readonly #notifyInbound: ((originKey: string) => Promise<void>) | undefined;
	readonly #onReadinessFailure:
		| ((input: {
				readonly code: string;
				readonly detail: string;
				readonly originKey: string;
				readonly at: number;
		  }) => void)
		| undefined;
	readonly #onReadinessSuccess: ((input: { readonly originKey: string; readonly at: number }) => void) | undefined;
	readonly #onFirstAttemptBindSuccess:
		| ((input: { readonly originKey: string; readonly at: number }) => void)
		| undefined;
	readonly #now: () => number;
	readonly #acquireLease: (eventId: string, owner: string, leaseId: string, ttlMs: number, now: number) => boolean;
	readonly #fencedUpdate: (tx: WriteTx, eventId: string, leaseId: string, batchId: string, now: number) => boolean;
	#batches = new Map<
		string,
		{
			eventIds: string[];
			seenPayloads?: Set<string>;
			dispatchGroup?: string;
			timer: ReturnType<typeof setTimeout>;
		}
	>();
	/** Event ids this process is dispatching right now, so reconcile never double-runs them. */
	#inFlight = new Set<string>();
	/** Re-entrancy guard: only one reconcile sweep may run at a time in this process. */
	#reconciling = false;
	#retiredSweep: Promise<void> | undefined;
	#retiredSweepPending = false;
	#retiredSweepDrain = false;
	/** Shared by inline and background retirement attempts in this process. */
	#retiringKeys = new Set<string>();
	/** In-flight dispatch promises per event, for awaitable submission. */
	#inFlightPromises = new Map<string, Promise<void>>();
	/** Lease/batch identity per event this process is authoring right now. */
	#claims = new Map<string, LiveClaim>();
	#closing = false;
	/** Per-origin serialization lives in SessionPort, shared with all SDK callers. */
	readonly #repo: string;
	readonly #memoryDebloat: { readonly root: string; readonly thresholdBytes: number } | undefined;
	#model: GjcModelSelection | undefined;
	readonly #serviceTier: GjcServiceTier | undefined;
	readonly #localization: LocalizationResolver;
	readonly #appliedModels = new Map<string, string>();
	readonly #appliedServiceTiers = new Map<string, GjcServiceTier>();
	/**
	 * Per-session-origin safety-net state (issue #68). Mostly process-local, but
	 * stalled-busy progress evidence is persisted and revalidated against the
	 * live session/epoch and progress fingerprint on startup before being carried
	 * forward; every other counter remains process-local evidence about the
	 * current live session.
	 */
	readonly #safety = new Map<string, MonitorSessionSafetyState>();
	/** Process-local restore guard: each persisted stalled evidence is revalidated once. */
	readonly #stalledBusyEvidenceRestores = new Map<string, Promise<void>>();
	/** Track origins with monitor_bind_degradation so we only clear when ALL are resolved (#748). */
	readonly #degradedBindOrigins = new Map<
		string,
		{ monitorId: string; eventType: string; at: number; detail: string }
	>();
	/** THE ONE seam that asks for native compaction. */
	readonly #compaction: CompactionPort;
	/** Consecutive context-class authoring failures required before a roll. */
	readonly #contextFailureRollThreshold: number;
	/** Consecutive protocol-class (off-contract) failures required before a roll. */
	readonly #protocolFailureRollThreshold: number;
	constructor(options: {
		database: Store;
		registry: MonitorRegistry;
		sessionPort: SessionPort;
		memory: MemoryClosureQueue;
		delivery: DeliveryService;
		emit: (event: MonitorEventRecord) => void;
		/** Default recipient for monitors without their own channel target. */
		ownerTarget?: { readonly origin: OriginRef };
		/** Broadcasts a prepared chat.message to live adapter connections. */
		deliver?: (payload: ChatMessagePayload) => void;
		/** Wakes the persona actor after a durable monitor report is enqueued. */
		notifyInbound?: (originKey: string) => Promise<void>;
		/** Reports a monitor dispatch failure to process-local functional readiness. */
		onReadinessFailure?: (input: {
			readonly code: string;
			readonly detail: string;
			readonly originKey: string;
			readonly at: number;
		}) => void;
		/** Reports successful monitor dispatches that require no adapter delivery. */
		onReadinessSuccess?: (input: { readonly originKey: string; readonly at: number }) => void;
		/** Clears bind readiness after first-attempt recovery or retirement of the last degraded origin. */
		onFirstAttemptBindSuccess?: (input: { readonly originKey: string; readonly at: number }) => void;
		/** Workspace used for broker-session creation and all SDK queries. */
		repo?: string;
		/** Memory corpus scanned for `memory.debloat` events, and the byte size a file must exceed. */
		memoryDebloat?: { readonly root: string; readonly thresholdBytes: number };
		/** Model/preset and request tier applied to dedicated monitor authoring sessions. */
		model?: GjcModelSelection;
		serviceTier?: GjcServiceTier;
		/** Resolves report-to conversation language for authoring prompt directives. */
		localizationResolver?: LocalizationResolver;
		/** Injectable clock for deterministic lease expiry/renewal in tests. */
		now?: () => number;
		/**
		 * Injectable lease-acquire (test/ops seam): defaults to the durable DB
		 * claim. Tests may wrap it to force deterministic claim outcomes while
		 * keeping the production dispatch path identical.
		 */
		acquireLease?: (eventId: string, owner: string, leaseId: string, ttlMs: number, now: number) => boolean;
		/** Injectable fenced-batching seam (tests): defaults to the durable fenced update. */
		fencedUpdate?: (tx: WriteTx, eventId: string, leaseId: string, batchId: string, now: number) => boolean;
		/** Native-compaction seam. Defaults to the honest `unavailable` port. */
		compaction?: CompactionPort;
		/**
		 * Consecutive context-class authoring failures required before the
		 * safety net rolls a session. Config-supplied
		 * (`monitorContextFailureRollThreshold`); defaults to
		 * MONITOR_CONTEXT_FAILURE_ROLL_THRESHOLD.
		 */
		contextFailureRollThreshold?: number;
		/**
		 * Consecutive protocol-class failures required before the safety net rolls
		 * a session that keeps answering off contract. Defaults to
		 * MONITOR_PROTOCOL_FAILURE_ROLL_THRESHOLD.
		 */
		protocolFailureRollThreshold?: number;
		/** Process-wide sweep read bound shared with the other sweep drivers; a private one when omitted. */
		sweep?: SweepLimiter;
	}) {
		this.#database = options.database;
		this.#sweep = options.sweep ?? new SweepLimiter();
		this.#model = options.model;
		this.#serviceTier = options.serviceTier;
		this.#localization = options.localizationResolver ?? new LocalizationResolver("en");
		this.#registry = options.registry;
		this.#sessionPort = options.sessionPort;
		this.#memory = options.memory;
		this.#delivery = options.delivery;
		this.#emit = options.emit;
		this.#ownerTarget = options.ownerTarget;
		this.#deliver = options.deliver;
		this.#notifyInbound = options.notifyInbound;
		this.#onReadinessFailure = options.onReadinessFailure;
		this.#onReadinessSuccess = options.onReadinessSuccess;
		this.#onFirstAttemptBindSuccess = options.onFirstAttemptBindSuccess;
		this.#now = options.now ?? (() => Date.now());
		this.#acquireLease =
			options.acquireLease ??
			((eventId, owner, leaseId, ttlMs, at) =>
				this.#database.transaction((tx) =>
					this.#database.monitors.eventAcquireLease(tx, eventId, owner, leaseId, ttlMs, at),
				));
		this.#fencedUpdate =
			options.fencedUpdate ??
			((tx, eventId, lease, batch, at) =>
				this.#database.monitors.eventFencedUpdate(tx, eventId, lease, "batched", batch, at));
		this.#compaction = options.compaction ?? unavailableCompactionPort;
		this.#contextFailureRollThreshold = options.contextFailureRollThreshold ?? MONITOR_CONTEXT_FAILURE_ROLL_THRESHOLD;
		this.#protocolFailureRollThreshold =
			options.protocolFailureRollThreshold ?? MONITOR_PROTOCOL_FAILURE_ROLL_THRESHOLD;
		this.#repo = options.repo ?? process.cwd();
		this.#memoryDebloat = options.memoryDebloat;
	}

	/** Future monitor turns inherit the latest gateway default unless explicitly overridden. */
	setDefaultModel(model: GjcModelSelection): void {
		this.#model = model;
	}

	/**
	 * Recreates every bound monitor session origin for this monitor. Used when a
	 * monitor's explicit model override is cleared while no gateway default remains:
	 * `session.setModel` can apply a new model but cannot unset one, so an existing
	 * bound session would otherwise keep running the old model. Rotation is
	 * serialized per origin with dispatch and retires the old host through the
	 * existing idle-fenced cleanup path.
	 */
	async recreateMonitorSessions(
		monitorId: string,
		reason: string,
		options: { readonly requirePending?: boolean } = {},
	): Promise<void> {
		const monitor = this.#registry.get(monitorId);
		if (!monitor) {
			this.#database.core.metaDelete(monitorPendingSessionResetKey(monitorId));
			return;
		}
		const origins = new Map<string, OriginRef>();
		const eventTypes = new Set<string>(monitor.eventTypes);
		eventTypes.add(CATCH_ALL_EVENT_ORIGIN.conversationId);
		for (const eventType of eventTypes) {
			const origin = monitorOriginForEvent(monitor, eventType);
			origins.set(originKey(origin), origin);
		}
		// Also sweep persisted origins for event types removed from the monitor:
		// re-adding a type must not resurrect a session that still holds the old model.
		for (const origin of this.#database.bindings.monitorSessionOrigins(monitor.monitorId)) {
			origins.set(originKey(origin), origin);
		}
		for (const [key, origin] of origins) {
			await this.#sessionPort.runExclusive(key, async () => {
				if (
					options.requirePending &&
					this.#database.core.metaGet(monitorPendingSessionResetKey(monitor.monitorId)) === undefined
				)
					return;
				this.#rotateMonitorSessionLocked(origin, monitor.monitorId, reason);
			});
		}
		// Retain the durable intent until every bound origin has been rotated; a
		// crash mid-loop replays the whole idempotent sweep next boot.
		this.#database.core.metaDelete(monitorPendingSessionResetKey(monitorId));
		this.#startRetiredSessionSweep(true);
	}

	/** Recover durable model-clear session resets before any monitor dispatch. */
	async recoverPendingModelResets(): Promise<void> {
		const keys = this.#database.core.metaKeysInRange(
			MONITOR_PENDING_SESSION_RESET_PREFIX,
			`${MONITOR_PENDING_SESSION_RESET_PREFIX}\uffff`,
		);
		for (const key of keys) {
			const monitorId = key.slice(MONITOR_PENDING_SESSION_RESET_PREFIX.length);
			await this.recreateMonitorSessions(monitorId, "model_default_changed", { requirePending: true });
		}
	}

	#rotateMonitorSessionLocked(origin: OriginRef, monitorId: string, reason: string): void {
		const key = originKey(origin);
		const current = this.#database.bindings.getSessionRecord(key);
		if (!current?.sessionId) return;
		const retired = {
			sessionId: current.sessionId,
			epoch: current.epoch,
			retiredAt: this.#now(),
		};
		this.#database.transaction((tx) => {
			this.#database.core.metaSet(`monitor_retired_session:${key}:${current.sessionId}`, JSON.stringify(retired));
			this.#database.core.metaDelete(monitorContextBudgetArmKey(key));
			this.#database.core.metaDelete(monitorRollHandoffKey(key));
			this.#database.bindings.rotateEpoch(tx, key, JSON.stringify(origin));
		});
		this.#appliedModels.delete(current.sessionId);
		this.#appliedServiceTiers.delete(current.sessionId);
		const state = this.#safetyState(key);
		state.pendingRoll = undefined;
		state.pendingCompactionVerification = undefined;
		state.lastContextTokens = undefined;
		state.stalledSessionId = undefined;
		state.contextFailures = 0;
		state.executorFailures = 0;
		state.orphanedExecutorFailures = 0;
		state.protocolFailures = 0;
		state.busyFailures = 0;
		state.stalledBusyEvidence = undefined;
		this.#persistStalledBusyEvidence(key, undefined);
		state.priorRunBusyFailures = 0;
		state.turns = 0;
		console.info(`monitor session recreated for ${key} (monitor ${monitorId}): reason=${reason}`);
	}

	/**
	 * Event payload as the authoring turn sees it. A `memory.debloat` event is
	 * scanned at dispatch, not at fire, so the list reflects the corpus the turn
	 * will actually edit and the cron tick never blocks on a tree walk.
	 */
	async #authoringPayload(row: { readonly event_type: string; readonly payload_json: string }): Promise<unknown> {
		const payload = JSON.parse(row.payload_json);
		if (row.event_type !== "memory.debloat" || !this.#memoryDebloat) return payload;
		const { root, thresholdBytes } = this.#memoryDebloat;
		return { ...payload, thresholdBytes, oversized: await oversizedMemoryFiles(root, thresholdBytes) };
	}
	/** Cancels pending burst timers so no new dispatch starts during shutdown. */
	dispose(): void {
		this.#closing = true;
		for (const batch of this.#batches.values()) clearTimeout(batch.timer);
		this.#batches.clear();
	}
	/**
	 * Waits for live dispatch and reconcile writers before the database closes,
	 * for at most `timeoutMs`. An authoring turn can legitimately run for many
	 * minutes, and a stop that waits for it is SIGKILLed by the service manager
	 * with nothing recorded (#225). Past the deadline every claim this process
	 * still holds is failed as `gateway_shutdown` and its lease released, so the
	 * event is recoverable state for the next boot's reconcile and the stale
	 * attempt's later writes are fenced out.
	 */
	async drain(timeoutMs = MONITOR_SHUTDOWN_DRAIN_MS): Promise<void> {
		this.dispose();
		const deadline = this.#now() + Math.max(0, timeoutMs);
		while (this.#reconciling || this.#inFlightPromises.size > 0 || this.#retiredSweep) {
			const remaining = deadline - this.#now();
			if (remaining <= 0) {
				this.#interruptClaims();
				return;
			}
			const active = [...new Set(this.#inFlightPromises.values())];
			if (this.#retiredSweep) active.push(this.#retiredSweep);
			await Promise.race([Promise.all(active), Bun.sleep(Math.min(remaining, 50))]);
		}
	}
	#interruptClaims(): void {
		const now = this.#now();
		const stoppedAt = new Date(now).toISOString();
		for (const [eventId, claim] of this.#claims) {
			const sessionId = claim.sessionId();
			const evidence = JSON.stringify({
				phase: claim.phase(),
				sessionId: sessionId ?? null,
				origin: claim.origin,
				attempt: claim.attempt,
				stoppedAt,
			});
			this.#database.transaction((tx) => {
				const failed = this.#database.monitors.eventFencedFail(
					tx,
					eventId,
					claim.leaseId,
					claim.batchId,
					"gateway_shutdown",
					`dispatch interrupted by gateway shutdown (gateway_shutdown): the authoring turn was still in flight when the gateway stopped at ${stoppedAt}; its session host may outlive this process ${evidence}`,
					now,
					false,
					{ preserveExistingFailure: true },
				);
				// A controlled stop is not an authoring failure; keep the event's retry budget
				// intact so repeated healthcheck restarts cannot push it to failed_no_retry.
				// If a normal dispatch failure already committed while this attempt awaited
				// failure handling, shutdown loses: preserve the original diagnostic and the
				// attempt it consumed instead of appending a backoff-exempt row and refunding.
				if (failed) this.#database.monitors.eventRefundShutdownAttempt(tx, eventId);
				this.#database.monitors.eventReleaseLease(tx, eventId, claim.leaseId);
			});
			console.error(`monitor dispatch interrupted by shutdown: event ${eventId} session=${sessionId ?? "unbound"}`);
		}
		this.#claims.clear();
	}
	webhookReceipt(monitorId: string, key: string) {
		return this.#database.monitors.webhookReceipt(monitorId, key);
	}

	submit(
		monitorId: string,
		eventType: string,
		payload: unknown,
		idempotencyKey?: string,
		scope: "webhook" | "native" = "webhook",
	): string {
		return this.#submit(
			monitorId,
			eventType,
			payload,
			idempotencyKey === undefined ? undefined : { scope, key: idempotencyKey },
		);
	}

	submitPreAuthor(
		monitorId: string,
		eventType: string,
		payload: unknown,
		preAuthorProof?: PreAuthorEventProof,
	): string {
		return this.#submit(monitorId, eventType, payload, undefined, preAuthorProof);
	}

	/**
	 * Admits a callback event idempotently by its stable source id and records any
	 * callback context in the same transaction. A retried source event returns the
	 * already-admitted event id without emitting or dispatching a second event.
	 */
	submitCallback(
		monitorId: string,
		eventType: string,
		payload: unknown,
		sourceEventId: string,
		recordContext?: (tx: WriteTx) => void,
	): string {
		return this.#submit(monitorId, eventType, payload, {
			scope: "callback",
			key: sourceEventId,
			...(recordContext ? { recordContext } : {}),
		});
	}

	#submit(
		monitorId: string,
		eventType: string,
		payload: unknown,
		idempotency?:
			| {
					readonly scope: "webhook" | "callback" | "native";
					readonly key: string;
					readonly recordContext?: (tx: WriteTx) => void;
			  }
			| undefined,
		preAuthorProof?: PreAuthorEventProof,
	): string {
		if (this.#closing) throw new Error("monitor propagator is closing");
		const monitor = this.#registry.get(monitorId);
		if (!monitor?.enabled) throw new Error("unknown or disabled monitor");
		if (typeof eventType !== "string" || !eventType) throw new Error("event type is required");
		const eventId = crypto.randomUUID();
		const firedAt = new Date().toISOString();
		const admission = this.#database.transaction((tx) => {
			const row = {
				eventId,
				monitorId,
				eventType,
				sessionOriginKey: sessionOriginKeyForEvent(monitor, eventType),
				payloadJson: JSON.stringify(payload ?? null),
				firedAt,
				overlap: monitor.overlap,
			};
			const admitted = idempotency
				? idempotency.scope === "callback"
					? this.#database.monitors.callbackAdmit(tx, idempotency.key, row)
					: idempotency.scope === "native"
						? this.#database.monitors.nativeAdmit(tx, idempotency.key, row)
						: this.#database.monitors.webhookAdmit(tx, idempotency.key, row)
				: { eventId, created: true, skippedBy: this.#database.monitors.eventCreate(tx, row) };
			if (admitted.created && !admitted.skippedBy && preAuthorProof) {
				const state = readPreAuthorState(this.#database.core, monitorId);
				const binding = this.#database.monitors.preAuthorMonitorBinding(monitorId);
				if (
					preAuthorProof.monitorId === monitorId &&
					preAuthorProof.eventType === eventType &&
					binding !== undefined &&
					binding.eventType === eventType &&
					preAuthorProof.epoch === state.epoch &&
					preAuthorProof.configFingerprint === binding.configFingerprint
				) {
					savePreAuthorEventProof(this.#database.core, admitted.eventId, preAuthorProof);
				}
			}
			idempotency?.recordContext?.(tx);
			return admitted;
		});
		if (!admission.created) return admission.eventId;
		this.deliveryExpired(this.#database.monitors.pendingExpiredEscalations());
		const { skippedBy } = admission;
		if (skippedBy) {
			this.#noteSkipped({ eventId, monitorId, eventType, firedAt }, skippedBy);
			return eventId;
		}
		this.#emit({ eventId, monitorId, eventType, firedAt, stage: "admitted" });
		const key = `${monitorId}\u0000${eventType}\u0000${this.#database.monitors.eventGet(eventId)?.session_origin_key}`;
		if (monitor.burstPolicy === "serialize") {
			void this.#dispatch([eventId]).catch((error: unknown) => this.#reportBackgroundDispatchFailure(error));
			return eventId;
		}
		const previous = this.#batches.get(key);
		if (previous) {
			if (monitor.burstPolicy === "drop") previous.eventIds.splice(0, previous.eventIds.length, eventId);
			else if (monitor.burstPolicy === "dedupe") {
				const serialized = JSON.stringify(payload ?? null);
				if (!previous.seenPayloads) {
					previous.seenPayloads = new Set<string>();
					for (const id of previous.eventIds) {
						const raw = this.#database.monitors.eventGet(id)?.payload_json;
						if (raw !== undefined) previous.seenPayloads.add(raw);
					}
				}
				if (!previous.seenPayloads.has(serialized)) {
					previous.seenPayloads.add(serialized);
					previous.eventIds.push(eventId);
				} else
					this.#database.transaction((tx) => this.#database.monitors.eventUpdate(tx, eventId, "batched", "deduped"));
			} else previous.eventIds.push(eventId);
			this.#markDispatchGroupOnBatch(previous, [eventId], monitor);
			return eventId;
		}
		const batch = {
			eventIds: [eventId],
			...(monitor.burstPolicy === "dedupe" ? { seenPayloads: new Set([JSON.stringify(payload ?? null)]) } : {}),
			timer: setTimeout(() => {
				this.#batches.delete(key);
				void this.#dispatchBurst(batch.eventIds).catch((error: unknown) =>
					this.#reportBackgroundDispatchFailure(error),
				);
			}, COALESCE_BURST_WINDOW_MS),
		};
		this.#batches.set(key, batch);
		return eventId;
	}
	/**
	 * Awaitable submission (bounded test/ops seam): performs the SAME admission
	 * and burst/dispatch semantics as submit(), but resolves when THIS event's
	 * dispatch chain has fully settled — the exact original promise, never a
	 * second dispatch.
	 */
	async submitAwaitable(monitorId: string, eventType: string, payload: unknown): Promise<string> {
		const monitor = this.#registry.get(monitorId);
		if (!monitor?.enabled) throw new Error("unknown or disabled monitor");
		// Honest contract: this seam is only exact for `serialize` monitors, whose
		// dispatch starts immediately — the returned promise is the event's real
		// in-flight chain. For burst policies (coalesce/dedupe/drop) the dispatch
		// is deferred by the burst window, so no in-flight promise exists yet;
		// fail loudly instead of pretending to be awaitable.
		if (monitor.burstPolicy !== "serialize") {
			throw new Error("submitAwaitable only supports burstPolicy 'serialize'");
		}
		const eventId = this.submit(monitorId, eventType, payload);
		const inflight = this.#inFlightPromises.get(eventId);
		if (!inflight) throw new Error("dispatch promise missing for serialize event");
		await inflight;
		return eventId;
	}
	/**
	 * Cron slot admission (red-team blockers 2+3): the slot claim and the event
	 * row are created in ONE transaction, and the event's `fired_at` IS the
	 * exact scheduled slot timestamp — the durable record carries the scheduled
	 * identity, not just the payload. Returns the eventId, or null when the
	 * slot was already claimed (duplicate tick / restart catch-up overlap).
	 */
	submitSlot(monitorId: string, eventType: string, payload: unknown, slotAt: Date): string | null {
		const monitor = this.#registry.get(monitorId);
		if (!monitor?.enabled) throw new Error("unknown or disabled monitor");
		// Round-4 blocker 4: a monitor must never backfill slots scheduled before
		// it existed — catch-up admission is clamped to monitor.createdAt.
		if (slotAt.getTime() < Date.parse(monitor.createdAt)) return null;
		const eventId = crypto.randomUUID();
		const sessionOriginKey = sessionOriginKeyForEvent(monitor, eventType);
		const key = `slot:${monitorId}\u0000${eventType}\u0000${sessionOriginKey}`;
		const previous = monitor.burstPolicy === "serialize" ? undefined : this.#batches.get(key);
		// Persist burst membership in the same transaction as the slot row so a
		// crash cannot leave an oversized catch-up admitted without its group.
		let atomicGroup: { group: string; eventIds: string[] } | undefined;
		if (previous && monitor.burstPolicy !== "drop") {
			if (previous.dispatchGroup) {
				atomicGroup = { group: previous.dispatchGroup, eventIds: [eventId] };
			} else if (previous.eventIds.length + 1 > this.#burstLimitForMonitor(monitor)) {
				atomicGroup = { group: crypto.randomUUID(), eventIds: [...previous.eventIds, eventId] };
			}
		}
		const claim = this.#database.transaction((tx) => {
			const claimed = this.#database.monitors.slotClaimWithEvent(tx, {
				monitorId,
				slotAt: slotAt.toISOString(),
				eventId,
				eventType,
				sessionOriginKey,
				payloadJson: JSON.stringify(payload ?? null),
				overlap: monitor.overlap,
			});
			if (claimed.admitted && claimed.skippedBy === undefined && atomicGroup)
				for (const id of atomicGroup.eventIds) this.#database.core.metaSet(dispatchGroupKey(id), atomicGroup.group);
			return claimed;
		});
		if (!claim.admitted) return null;
		this.deliveryExpired(this.#database.monitors.pendingExpiredEscalations());
		if (claim.skippedBy) {
			this.#noteSkipped({ eventId, monitorId, eventType, firedAt: slotAt.toISOString() }, claim.skippedBy);
			return eventId;
		}
		this.#emit({ eventId, monitorId, eventType, firedAt: slotAt.toISOString(), stage: "admitted" });
		// Manual monitor.test submissions must never inherit a slot deadline.
		if (monitor.burstPolicy === "serialize") {
			void this.#dispatch([eventId]).catch((error: unknown) => this.#reportBackgroundDispatchFailure(error));
			return eventId;
		}
		if (previous) {
			if (monitor.burstPolicy === "drop") previous.eventIds.splice(0, previous.eventIds.length, eventId);
			else previous.eventIds.push(eventId);
			if (atomicGroup) previous.dispatchGroup = atomicGroup.group;
			return eventId;
		}
		const batch = {
			eventIds: [eventId],
			timer: setTimeout(() => {
				this.#batches.delete(key);
				void this.#dispatchBurst(batch.eventIds).catch((error: unknown) =>
					this.#reportBackgroundDispatchFailure(error),
				);
			}, COALESCE_BURST_WINDOW_MS),
		};
		this.#batches.set(key, batch);
		return eventId;
	}
	/**
	 * Overlap policy `skip` (issue #83): the fire lost its slot to a predecessor
	 * that still owes an authoring turn. It is recorded terminal `skipped` and
	 * never dispatched. It is a scheduling outcome, not a dispatch failure, so it
	 * writes no monitor_failures row.
	 */
	#noteSkipped(
		event: { eventId: string; monitorId: string; eventType: string; firedAt: string },
		skippedBy: string,
	): void {
		this.#emit({ ...event, stage: "skipped" });
		console.error(
			`monitor event skipped (overlap=skip): event ${event.eventId} of monitor ${event.monitorId}; event ${skippedBy} is still in flight`,
		);
	}
	/**
	 * Recovery sweep. Oldest-first, at-most-one concurrent sweep per process:
	 * - `batched` rows not in this process's in-flight set are orphans of a dead
	 *   dispatch and are reclaimed exactly like `admitted`/`dispatched`/`failed`
	 *   (the fix for issue #29's stranded canonicalize events).
	 * - events with an authored output but no memory intent get their memory
	 *   closure re-enqueued (a crash between authoring and enqueue).
	 * - terminal rows are skipped.
	 * The reclaim budget (MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS) bounds retries:
	 * an event that keeps failing lands on `failed_no_retry` — operator-visible,
	 * never an infinite dispatch loop. `failed` rows are reclaimed on the
	 * MONITOR_EVENT_RETRY_BACKOFF_MS schedule, so the budget spans hours rather
	 * than five consecutive sweeps (#179); BACKOFF_EXEMPT_FAILURES retry at once.
	 */
	async reconcile(): Promise<void> {
		this.refreshBindReadiness();
		this.reconcileCoverage();
		this.reapStale();
		this.#startRetiredSessionSweep();
		await this.#restorePersistedStalledBusyEvidence();
		await this.recoverPendingModelResets();
		if (this.#reconciling) {
			// Yield once so a caller racing the first sweep observes its claimed work
			// rather than an artificial pre-bind microtask gap in the shared port.
			await Bun.sleep(0);
			return;
		}
		this.#reconciling = true;
		try {
			this.#coalesceDedupeRecoverySlots();
			this.#reconstructUnmarkedCatchUpDispatchGroups();
			// Legacy split-state repair: a crash between ledger confirm and batch
			// settlement (pre-atomic path) can leave confirmed deliveries with
			// authored events. Repair them deterministically on startup.
			// Driven from the stranded `authored` rows, so the pass costs the size of
			// the stranded set rather than the whole delivery history.
			for (const delivery of this.#database.outbox.terminalForTurns(this.#database.monitors.authoredBatchIds())) {
				// Events stranded `authored` behind a delivery that expired before #94
				// settle terminally with evidence.
				if (delivery.state === "expired") {
					this.#database.transaction((tx) => {
						const current = this.#database.outbox.get(delivery.delivery_id);
						if (current?.state !== "expired") return;
						this.#database.monitors.eventsFailExpiredDelivery(
							tx,
							current.turnId,
							current.deliveryId,
							current.attempts,
							"expired_before_settlement",
						);
					});
					continue;
				}
				const batch = this.#database.monitors.eventsByBatch(delivery.turn_id);
				if (!batch.some((row) => row.stage === "authored")) continue;
				this.#database.transaction((tx) => {
					for (const row of batch)
						if (row.stage === "authored") this.#database.monitors.eventUpdate(tx, row.event_id, "delivered");
				});
				this.deliveryConfirmed(delivery.turn_id);
			}
			this.deliveryExpired(this.#database.monitors.pendingExpiredEscalations());
			// The late-result scan only reads: its status/output reads share the sweep read bound.
			await this.#sweep.run(() => this.#recoverUnresolvedTurns());
			// Replay oldest-first: recovery must re-author events in the order they fired.
			const resumedAuthoringEvents = new Set<string>();
			// Startup catch-up is already admitted but still inside its burst window.
			// Leave these events to their timer instead of replaying them as singletons.
			for (const batch of this.#batches.values()) for (const id of batch.eventIds) resumedAuthoringEvents.add(id);
			// Terminal legacy rows are skipped by eventsOpen(); classify any retained protocol
			// failure history before an operator retry can reopen them.
			for (const terminal of this.#database.monitors.terminalProtocolFailureEvents()) {
				if (this.#closing) break;
				await this.#settleLegacyProtocolFailure(terminal);
			}
			for (const candidate of this.#database.monitors.eventsOpen()) {
				if (resumedAuthoringEvents.has(candidate.event_id)) continue;
				const loaded = this.#database.monitors.eventGet(candidate.event_id);
				if (!loaded) continue;
				let row = loaded;
				// A closing propagator starts no new dispatch: the rows stay recoverable
				// for the next boot's sweep instead of being claimed by a dying process.
				if (this.#closing) break;
				if ((TERMINAL_STAGES as readonly string[]).includes(row.stage)) continue;
				const output = this.#database.monitors.authoredOutput(row.event_id);
				// A row that already holds persisted output is NEVER re-authored: the
				// stored answer is authoritative and immutable (snowykr on #842).
				// Route it through the same stored-answer repair as every reconcile
				// path, so a stage regression (authored -> failed via eventFencedFail,
				// then a reclaim) cannot strand the note at `failed` while a fresh
				// dispatch answers [SILENT] over it. #author repairs the stage to
				// `authored` (or `authored_no_delivery` when no outbox delivery is due),
				// restores the memory intent from the STORED answer, and re-enqueues
				// it for delivery — no fresh authoring turn is sent. Lease-guarded: a
				// row whose dispatch lease another attempt holds is left alone, so a
				// live authoring turn still completes and fences on its own lease.
				if (output !== undefined) {
					if (this.#database.monitors.eventLiveLeaseOwner(row.event_id, this.#now())) continue;
					const deliver = this.#database.monitors.authoredDeliver(row.event_id) === true && !isSilentOutput(output);
					const settleNoDelivery = row.stage === "authored_no_delivery" || !deliver;
					this.#author(row.event_id, output, deliver, row);
					if (settleNoDelivery) this.deliveryExpired([row.event_id]);
					continue;
				}
				// A silent note is never delivered, so `authored` would wait forever for a
				// confirmation that cannot come (#94): settle it as authored_no_delivery.
				// The stored output is gone but the memory intent may still name a
				// silent reply (a pre-#842 row whose authored_outputs was swept):
				// terminalize those the same way instead of authored-forever.
				if (row.stage === "authored" && this.#sweptIntentWasSilent(row.event_id)) {
					this.#database.transaction((tx) =>
						this.#database.monitors.eventUpdate(tx, row.event_id, "authored_no_delivery"),
					);
					console.info(`monitor note suppressed event=${row.event_id} monitor=${row.monitor_id} reason=silent`);
					this.#emitStage(row, "authored_no_delivery");
					this.deliveryExpired([row.event_id]);
				}
				if (this.#recoverable(row)) {
					// Red-team blocker 1: a live dispatch lease owned by ANOTHER attempt
					// means the authoring turn may still complete elsewhere; a new
					// process must not re-author concurrently. Only unclaimed events
					// are reclaimed here (the dispatcher acquires its own lease).
					if (this.#database.monitors.eventLiveLeaseOwner(row.event_id, this.#now())) continue;
					// A row left by a crash or by base-version dispatch after its authoring
					// pointer was retired has no settlement. Settle it on the committed-event
					// evidence, or hold it: a clean events-axis scan is not proof that the
					// turn left no effect on another tool surface.
					if (await this.#settleLegacyProtocolFailure(row)) continue;
					const legacyCompensated =
						row.stage === "failed" &&
						// Legacy (pre-#998) gateway_shutdown rows consumed dispatch attempts without
						// refunding. Compensate unmarked shutdown rows from the current retry
						// budget before cap terminalization so pre-pointer interruptions recover;
						// pointer-bearing rows keep their saved-operation path.
						this.#database.transaction((tx) =>
							this.#database.monitors.eventCompensateLegacyShutdownAttempt(tx, row.event_id),
						);
					if (legacyCompensated) {
						const refreshed = this.#database.monitors.eventGet(row.event_id);
						if (!refreshed) continue;
						row = refreshed;
					}
					const expiredPointer = this.#expiredScheduledRetry(row);
					const exhausted = row.dispatch_attempts >= MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS;
					const disposition =
						exhausted || expiredPointer !== undefined
							? await this.#sweep.run(() => this.#exhaustedTurnDisposition(row))
							: undefined;
					// An expired readback gets one status probe before backoff. Positive
					// failure evidence still permits ordinary retry within the attempt budget.
					if (disposition && (exhausted || disposition.kind === "hold" || disposition.kind === "resume")) {
						// Exhausting dispatch attempts does not settle the turn they may have started.
						if (disposition.kind === "hold") {
							// Bound the unresolved hold (#702). The authoring-turn pointer exempts this
							// event from supersession and from the stale reaper, and overlap=skip counts
							// it in flight, so a status nobody can resolve (unknown, a throwing read, a
							// pointer that no longer matches, an unreadable result) would silence the
							// monitor forever. Past MONITOR_EVENT_MAX_OPEN_AGE_MS it is given up: settled
							// failed_no_retry with evidence, never redispatched or resent. The pointer is
							// kept: #recoverUnresolvedTurns reopens the whole batch once that operation's
							// own result becomes readable. A turn the runtime reports accepted or in
							// flight is never aged out: it keeps its overlap protection until it ends.
							if (
								disposition.reason === "unresolved" &&
								(expiredPointer !== undefined ||
									this.#now() - Date.parse(row.updated_at) > MONITOR_EVENT_MAX_OPEN_AGE_MS)
							) {
								const settled = this.#database.transaction((tx) => {
									const current = this.#database.monitors.eventGet(row.event_id);
									if (
										!current ||
										(TERMINAL_STAGES as readonly string[]).includes(current.stage) ||
										current.dispatch_attempts !== row.dispatch_attempts ||
										current.updated_at !== row.updated_at ||
										(expiredPointer !== undefined &&
											this.#database.core.metaGet(authoringTurnKey(row.event_id)) !== expiredPointer) ||
										this.#database.monitors.authoredOutput(row.event_id) !== undefined ||
										this.#database.core.metaGet(authoringTurnKey(row.event_id)) === undefined ||
										this.#database.monitors.eventLiveLeaseOwner(row.event_id, this.#now())
									)
										return undefined;
									if (
										!this.#database.monitors.eventTerminalFail(
											tx,
											row.event_id,
											AUTHORING_TURN_UNRESOLVED,
											`authoring turn unresolved ${expiredPointer ? "at next scheduled slot (#910)" : `after ${Math.round((this.#now() - Date.parse(row.updated_at)) / 1000)}s`}; pointer kept, the batch reopens if its own result becomes readable (#702)`,
										)
									)
										return undefined;
									return current;
								});
								if (settled) {
									this.#emitStage(settled, "failed_no_retry");
									if (expiredPointer)
										console.error(
											`monitor ${row.monitor_id} event ${row.event_id}: authoring_turn_unresolved at next scheduled slot; late result recovery retained`,
										);
									this.deliveryExpired([settled.event_id]);
								}
							}
							continue;
						}
						if (disposition.kind === "resume") {
							for (const eventId of disposition.turn.eventIds) resumedAuthoringEvents.add(eventId);
							await this.#replaying.run(true, () => this.#dispatch([...disposition.turn.eventIds], disposition.turn));
							continue;
						}
						if (disposition.kind === "monitor_invalid") {
							const failedRow = this.#database.transaction((tx) => {
								const current = this.#database.monitors.eventGet(row.event_id);
								if (
									!current ||
									this.#database.core.metaGet(authoringTurnKey(row.event_id)) !== disposition.raw ||
									current.dispatch_attempts !== row.dispatch_attempts ||
									current.dispatch_attempts < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS ||
									(TERMINAL_STAGES as readonly string[]).includes(current.stage) ||
									this.#database.monitors.authoredOutput(row.event_id) !== undefined ||
									this.#database.monitors.eventLiveLeaseOwner(row.event_id, this.#now())
								)
									return undefined;
								if (
									!this.#database.monitors.eventTerminalFail(
										tx,
										row.event_id,
										"monitor_invalid",
										"dispatch setup failed (monitor_invalid)",
									)
								)
									return undefined;
								return current;
							});
							if (failedRow) {
								this.#emitStage(failedRow, "failed_no_retry");
								this.deliveryExpired([failedRow.event_id]);
							}
							continue;
						}
						const expectedRaw = disposition.kind === "terminal" ? disposition.raw : undefined;
						const failedRow = this.#database.transaction((tx) => {
							const current = this.#database.monitors.eventGet(row.event_id);
							if (
								!current ||
								this.#database.core.metaGet(authoringTurnKey(row.event_id)) !== expectedRaw ||
								current.dispatch_attempts !== row.dispatch_attempts ||
								current.dispatch_attempts < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS ||
								(TERMINAL_STAGES as readonly string[]).includes(current.stage) ||
								this.#database.monitors.authoredOutput(row.event_id) !== undefined ||
								this.#database.monitors.eventLiveLeaseOwner(row.event_id, this.#now())
							)
								return undefined;
							this.#database.monitors.eventExhaustRetries(tx, row.event_id);
							this.#forgetAuthoringTurn(tx, [row.event_id], expectedRaw);
							return current;
						});
						if (failedRow) {
							this.#emitStage(failedRow, "failed_no_retry");
							this.deliveryExpired([failedRow.event_id]);
						}
						continue;
					}
					const failureBackoff = this.#database.monitors.failureBackoffCode(row.event_id) ?? "";
					let protectedStalledRetry = false;
					if (
						row.stage === "failed" &&
						failureBackoff === "session_busy_stalled" &&
						this.#now() - Date.parse(row.updated_at) < (MONITOR_EVENT_RETRY_BACKOFF_MS[row.dispatch_attempts] ?? 0)
					) {
						const rawPointer = this.#database.core.metaGet(authoringTurnKey(row.event_id));
						const pointer = rawPointer === undefined ? undefined : parseAuthoringTurnPointer(rawPointer);
						const batchSize = pointer
							? pointer.eventIds.length
							: row.batch_id
								? this.#database.monitors.eventsByBatch(row.batch_id).length
								: 1;
						const protectedUntil = this.#stalledBusyProtectedUntil(row, batchSize);
						protectedStalledRetry = protectedUntil !== undefined && this.#now() < protectedUntil;
					}
					if (
						row.stage === "failed" &&
						this.#now() - Date.parse(row.updated_at) < (MONITOR_EVENT_RETRY_BACKOFF_MS[row.dispatch_attempts] ?? 0) &&
						!BACKOFF_EXEMPT_FAILURES.has(failureBackoff) &&
						!protectedStalledRetry
					)
						continue;
					const eventIds = this.#savedBatch(row, resumedAuthoringEvents) ?? [row.event_id];
					if (!eventIds.length) continue;
					for (const eventId of eventIds) resumedAuthoringEvents.add(eventId);
					this.#database.transaction((tx) => {
						for (const eventId of eventIds) this.#database.monitors.eventIncrementAttempts(tx, eventId);
					});
					await this.#replaying.run(true, () => this.#dispatch(eventIds));
				}
			}
		} finally {
			this.#pruneDispatchGroupKeys();
			this.#reconciling = false;
		}
	}

	/** Remove burst-group markers for events whose rows are terminal or gone. */
	#clearTerminalDispatchGroupKeys(eventIds: readonly string[]): void {
		const removable = eventIds.filter((id) => {
			const row = this.#database.monitors.eventGet(id);
			return !row || (TERMINAL_STAGES as readonly string[]).includes(row.stage);
		});
		if (!removable.length) return;
		this.#database.transaction(() => {
			for (const id of removable) this.#database.core.metaDelete(dispatchGroupKey(id));
		});
	}

	/** Drop persisted burst-group markers for rows that are terminal or gone. */
	#pruneDispatchGroupKeys(): void {
		const prefix = DISPATCH_GROUP_META_PREFIX;
		const stale: string[] = [];
		for (const key of this.#database.core.metaKeysInRange(prefix, `${prefix}\uffff`)) {
			const row = this.#database.monitors.eventGet(key.slice(prefix.length));
			if (row && !(TERMINAL_STAGES as readonly string[]).includes(row.stage)) continue;
			stale.push(key);
		}
		if (!stale.length) return;
		this.#database.transaction(() => {
			for (const key of stale) this.#database.core.metaDelete(key);
		});
	}

	/**
	 * Legacy base rows (and crashes inside head's former admission/marker gap)
	 * can leave an oversized catch-up burst admitted or partially batched with no
	 * durable dispatch-group marker. Before stale-slot supersession runs, cluster
	 * unattempted scheduled slot rows into their interrupted bursts and give each
	 * markerless burst one shared group so its chunks cannot supersede one another.
	 * Distinct bursts keep distinct groups and still supersede each other.
	 *
	 * Clustering never splits markerless rows by elapsed wall time between
	 * admissions: a slow synchronous catch-up can take arbitrarily long while all
	 * of its slots were still scheduled at or before the tick's date, hence at or
	 * before every member's admission time. A slot whose `fired_at` is after the
	 * earlier admission (and consistent with its own admission) proves a later
	 * independent admission and starts a new burst cluster; ambiguous legacy
	 * admissions stay together. Admission time comes from `monitor_slots.created_at`
	 * (immutable) with a fallback to `updated_at` only when base retention already
	 * pruned the slot link.
	 */
	#reconstructUnmarkedCatchUpDispatchGroups(): void {
		const now = this.#now();
		type ReconstructedEntry = { row: MonitorEventDbRow; admittedAt: number; firedAt: number };
		const groups = new Map<string, ReconstructedEntry[]>();
		for (const row of this.#database.monitors.eventsOpen()) {
			if (row.stage !== "admitted" && row.stage !== "batched") continue;
			if (row.stage === "admitted") {
				if (row.batch_id !== null) continue;
			} else {
				const batchId = row.batch_id;
				if (!batchId) continue;
				// A lone batched row is a distinct interrupted batch (covered by
				// monitor-burst restart supersession), not an admitted catch-up chunk.
				if (this.#database.monitors.eventsByBatch(batchId).length < 2) continue;
			}
			const monitor = this.#registry.get(row.monitor_id);
			if (
				!monitor ||
				monitor.trigger.kind !== "cron" ||
				monitor.burstPolicy !== "coalesce" ||
				monitor.overlap !== "queue"
			)
				continue;
			if (!this.#database.monitors.isScheduledSlot(row) && !isCronSlotTimestamp(monitor, row.fired_at)) continue;
			if (this.#database.core.metaGet(authoringTurnKey(row.event_id)) !== undefined) continue;
			if (this.#database.monitors.authoredOutput(row.event_id) !== undefined) continue;
			if (this.#database.monitors.eventSettlement(row.event_id) !== undefined) continue;
			if (this.#database.monitors.failure(row.event_id) !== undefined) continue;
			if (this.#database.monitors.eventLiveLeaseOwner(row.event_id, now)) continue;
			const slotCreatedAt = this.#database.monitors.scheduledSlotCreatedAt(row);
			const slotAdmittedAt = slotCreatedAt === undefined ? Number.NaN : Date.parse(slotCreatedAt);
			const admittedAt = Number.isFinite(slotAdmittedAt) ? slotAdmittedAt : Date.parse(row.updated_at);
			const key = `${row.monitor_id}\u0000${row.event_type}\u0000${row.session_origin_key ?? ""}`;
			const entry = { row, admittedAt, firedAt: Date.parse(row.fired_at) };
			const group = groups.get(key);
			if (group) group.push(entry);
			else groups.set(key, [entry]);
		}
		for (const entries of groups.values()) {
			entries.sort((a, b) => {
				if (Number.isFinite(a.firedAt) && Number.isFinite(b.firedAt) && a.firedAt !== b.firedAt)
					return a.firedAt - b.firedAt;
				if (Number.isFinite(a.admittedAt) && Number.isFinite(b.admittedAt) && a.admittedAt !== b.admittedAt)
					return a.admittedAt - b.admittedAt;
				return a.row.event_id.localeCompare(b.row.event_id);
			});
			const clusters: ReconstructedEntry[][] = [];
			const scheduledByAdmission = (entry: ReconstructedEntry): boolean =>
				Number.isFinite(entry.firedAt) && Number.isFinite(entry.admittedAt) && entry.firedAt <= entry.admittedAt;
			let current: ReconstructedEntry[] = [];
			let anchorAdmission: number | undefined;
			for (const entry of entries) {
				if (
					current.length > 0 &&
					anchorAdmission !== undefined &&
					Number.isFinite(anchorAdmission) &&
					scheduledByAdmission(entry) &&
					entry.firedAt > anchorAdmission
				) {
					clusters.push(current);
					current = [];
					anchorAdmission = undefined;
				}
				current.push(entry);
				anchorAdmission ??= entry.admittedAt;
			}
			if (current.length > 0) clusters.push(current);
			// A persisted batch_id is a reliable identity: never leave members of one
			// fenced batch in separate reconstructed clusters.
			const clusterOwner = new Map<string, number>();
			const parent = clusters.map((_, index) => index);
			const find = (index: number): number => {
				let root = index;
				while (parent[root] !== root) root = parent[root]!;
				while (parent[index] !== root) {
					const next = parent[index]!;
					parent[index] = root;
					index = next;
				}
				return root;
			};
			for (const [index, cluster] of clusters.entries()) {
				for (const entry of cluster) {
					const batchId = entry.row.batch_id;
					if (batchId === null) continue;
					const owner = clusterOwner.get(batchId);
					if (owner === undefined) clusterOwner.set(batchId, index);
					else parent[find(index)] = find(owner);
				}
			}
			const merged = new Map<number, ReconstructedEntry[]>();
			for (const [index, cluster] of clusters.entries()) {
				const root = find(index);
				const existing = merged.get(root);
				if (existing) existing.push(...cluster);
				else merged.set(root, [...cluster]);
			}
			for (const cluster of merged.values()) {
				const rows = cluster.map((entry) => entry.row);
				const marked = new Map<string, MonitorEventDbRow[]>();
				const unmarked: MonitorEventDbRow[] = [];
				for (const row of rows) {
					const group = this.#database.core.metaGet(dispatchGroupKey(row.event_id));
					if (group === undefined) unmarked.push(row);
					else {
						const existing = marked.get(group);
						if (existing) existing.push(row);
						else marked.set(group, [row]);
					}
				}
				if (!unmarked.length) continue;
				const first = rows[0];
				if (!first) continue;
				const monitor = this.#registry.get(first.monitor_id);
				if (!monitor || monitor.trigger.kind !== "cron") continue;
				const assign = (target: string, targets: readonly MonitorEventDbRow[]): void => {
					if (!targets.length) return;
					this.#database.transaction(() => {
						for (const row of targets) this.#database.core.metaSet(dispatchGroupKey(row.event_id), target);
					});
				};
				const attached = new Set<string>();
				if (marked.size === 1) {
					const existing = [...marked.entries()][0];
					if (existing) {
						const [existingGroup, existingRows] = existing;
						// A lone marked row with no other group evidence is an independent
						// burst marker (cross-group supersession must remain intact). Only
						// attach unmarked trailing slots that continue the marked cron slot
						// sequence; earlier unmarked rows stay a separate reconstructed burst.
						const latestMarked = existingRows.reduce((latest, row) =>
							Date.parse(row.fired_at) > Date.parse(latest.fired_at) ? row : latest,
						);
						const latestMarkedAt = Date.parse(latestMarked.fired_at);
						const ordered = [...unmarked].sort((a, b) => Date.parse(a.fired_at) - Date.parse(b.fired_at));
						const trailing: MonitorEventDbRow[] = [];
						if (Number.isFinite(latestMarkedAt)) {
							const trigger = monitor.trigger;
							const timezone = trigger.timezone ?? Intl.DateTimeFormat().resolvedOptions().timeZone;
							let next = nextCronFire(trigger.schedule, new Date(latestMarkedAt), timezone);
							for (const row of ordered) {
								if (!next || Date.parse(row.fired_at) !== next.getTime()) continue;
								trailing.push(row);
								next = nextCronFire(trigger.schedule, next, timezone);
							}
						}
						if (trailing.length) {
							assign(existingGroup, trailing);
							for (const row of trailing) attached.add(row.event_id);
						}
					}
				}
				const remaining = unmarked.filter((row) => !attached.has(row.event_id));
				if (remaining.length >= 2) assign(crypto.randomUUID(), remaining);
			}
		}
	}

	/**
	 * Dedupe monitors inspect state rather than count ticks. A restart can recover
	 * multiple unattempted scheduled slots that base admitted before its burst
	 * timer ran; coalesce those persisted rows onto the newest scheduled slot for
	 * that monitor and event type (open or already terminal, never a skipped slot)
	 * before recovery dispatches any of them. Rows with pointer, lease, output,
	 * settlement, failure, attempt, batch, or non-admitted stage evidence are
	 * preserved by the store transition and still follow their normal recovery path.
	 */
	#coalesceDedupeRecoverySlots(): void {
		const now = this.#now();
		const buffered = new Set<string>();
		for (const batch of this.#batches.values()) for (const eventId of batch.eventIds) buffered.add(eventId);
		const groups = new Map<string, MonitorEventDbRow[]>();
		for (const row of this.#database.monitors.eventsOpen()) {
			const monitor = this.#registry.get(row.monitor_id);
			if (monitor?.trigger.kind !== "cron" || monitor.burstPolicy !== "dedupe") continue;
			if (!this.#database.monitors.isScheduledSlot(row)) continue;
			const key = `${row.monitor_id}\u0000${row.event_type}`;
			const group = groups.get(key);
			if (group) group.push(row);
			else groups.set(key, [row]);
		}
		const { skippedRows, recoveredSkips } = this.#database.transaction((tx) => {
			const rows: MonitorEventDbRow[] = [];
			const skips = new Map<string, { readonly monitorId: string; count: number; oldest: string; newest: string }>();
			for (const group of groups.values()) {
				const first = group[0];
				if (!first) continue;
				const newest = this.#database.monitors.newestScheduledSlot(first.monitor_id, first.event_type);
				if (!newest) continue;
				for (const row of group) {
					if (row.event_id === newest.event_id) continue;
					if (buffered.has(row.event_id) || this.#inFlight.has(row.event_id)) continue;
					if (!this.#database.monitors.eventSkipAdmittedForNewerSlot(tx, row.event_id, newest.event_id, now)) continue;
					const updated = this.#database.monitors.eventGet(row.event_id);
					if (updated) rows.push(updated);
					const skip = skips.get(row.monitor_id);
					if (!skip)
						skips.set(row.monitor_id, {
							monitorId: row.monitor_id,
							count: 1,
							oldest: row.fired_at,
							newest: row.fired_at,
						});
					else {
						skip.count += 1;
						if (Date.parse(row.fired_at) < Date.parse(skip.oldest)) skip.oldest = row.fired_at;
						if (Date.parse(row.fired_at) > Date.parse(skip.newest)) skip.newest = row.fired_at;
					}
				}
			}
			const recordedAt = new Date(now).toISOString();
			for (const [monitorId, { count, oldest, newest }] of skips)
				this.#registry.recordCronSkipInTransaction(tx, monitorId, { count, oldest, newest }, recordedAt);
			return { skippedRows: rows, recoveredSkips: skips };
		});
		for (const row of skippedRows) this.#emitStage(row, "skipped");
		for (const [, skip] of recoveredSkips) {
			console.error(
				`monitor_slots_skipped monitor=${skip.monitorId} count=${skip.count} oldest=${skip.oldest} newest=${skip.newest}`,
			);
		}
	}

	/**
	 * One protected-window calculation shared by the stalled-busy attempt refund
	 * and the backoff exemption. Only a single linked scheduled slot without a
	 * manual-cron pointer, shared batch or operator reset has this window.
	 */
	#stalledBusyProtectedUntil(row: MonitorEventDbRow, batchSize: number): number | undefined {
		if (batchSize !== 1) return undefined;
		const slot = this.#database.monitors.scheduledRetrySlot(row);
		if (!slot) return undefined;
		const raw = this.#database.core.metaGet(authoringTurnKey(row.event_id));
		const turn = raw === undefined ? undefined : parseAuthoringTurnPointer(raw);
		if (turn && (turn.manualCron === true || turn.eventIds.length !== 1 || turn.eventIds[0] !== row.event_id))
			return undefined;
		const monitor = this.#registry.get(row.monitor_id);
		if (!monitor || monitor.trigger.kind !== "cron") return undefined;
		const period = cronPeriodMs(monitor, slot);
		if (!period) return undefined;
		return Date.parse(slot) + Math.min(period, MONITOR_EVENT_MAX_OPEN_AGE_MS);
	}

	// Do not split shared turns, expire manual events on a cron monitor, infer
	// scheduled provenance from an unlinked legacy slot, or override an
	// operator's explicit reset of the dispatch budget.
	#expiredScheduledRetry(row: MonitorEventDbRow): string | undefined {
		if (row.stage !== "failed" || !row.dispatch_attempts) return;
		const raw = this.#database.core.metaGet(authoringTurnKey(row.event_id));
		const turn = raw && parseAuthoringTurnPointer(raw);
		if (!turn || turn.eventIds.length !== 1 || turn.eventIds[0] !== row.event_id) return;
		if (turn.manualCron === true) return;
		const trigger = this.#registry.get(row.monitor_id)?.trigger;
		if (trigger?.kind !== "cron") return;
		const slot = this.#database.monitors.scheduledRetrySlot(row);
		if (!slot) return;
		const next = nextCronFire(
			trigger.schedule,
			new Date(slot),
			trigger.timezone ?? Intl.DateTimeFormat().resolvedOptions().timeZone,
		);
		return next && next.getTime() <= this.#now() ? raw : undefined;
	}

	/** End one recoverable event without discarding its saved authoring-turn pointer. */
	settle(eventId: string): MonitorEventOperatorResult {
		const result = this.#database.transaction((tx) =>
			this.#database.monitors.eventOperatorSettle(tx, eventId, this.#now()),
		);
		if (!result.settled) return { eventId, done: false, reason: result.reason };
		const row = this.#database.monitors.eventGet(eventId);
		if (row) {
			this.#emitStage(row, "failed_no_retry");
			this.deliveryExpired([eventId]);
		}
		return { eventId, done: true, previousStage: result.previousStage };
	}

	/**
	 * Reset a failed event's reclaim budget and immediately run reconciliation.
	 * Batch-aware: the other failed events of its saved authoring turn are reset
	 * with it, so the retry can harvest that turn's result instead of authoring a
	 * lone event afresh.
	 */
	retry(eventId: string): MonitorEventOperatorResult {
		const { result, siblings } = this.#database.transaction((tx) => {
			const result = this.#database.monitors.eventOperatorRetry(tx, eventId, this.#now());
			const siblings: string[] = [];
			if (!result.retried) return { result, siblings };
			const raw = this.#database.core.metaGet(authoringTurnKey(eventId));
			const turn = raw === undefined ? undefined : parseAuthoringTurnPointer(raw);
			for (const sibling of turn?.eventIds ?? []) {
				if (sibling === eventId || this.#database.core.metaGet(authoringTurnKey(sibling)) !== raw) continue;
				if (this.#database.monitors.eventOperatorRetry(tx, sibling, this.#now()).retried) siblings.push(sibling);
			}
			return { result, siblings };
		});
		if (!result.retried) return { eventId, done: false, reason: result.reason };
		for (const id of [eventId, ...siblings]) {
			const row = this.#database.monitors.eventGet(id);
			if (row) this.#emitStage(row, "failed");
		}
		void this.reconcile().catch(() => console.error(`monitor retry reconcile failed: event ${eventId}`));
		return { eventId, done: true, previousStage: result.previousStage };
	}

	/**
	 * Resolve a held protocol-failure settlement after the operator verified that
	 * the authoring turn left no committed effect. The events axis is re-scanned
	 * now: a match or an incomplete scan keeps the hold. Only a complete, clean
	 * rescan plus recorded operator evidence permits the normal retry path.
	 */
	async resolve(eventId: string, evidence: string): Promise<MonitorEventOperatorResult> {
		if (!evidence.trim()) return { eventId, done: false, reason: "evidence_required" };
		if (evidence.trim().length > 1000) return { eventId, done: false, reason: "evidence_too_long" };
		const settlement = this.#database.monitors.eventSettlement(eventId);
		if (!settlement) return { eventId, done: false, reason: "no_settlement" };
		if (settlement.committed) return { eventId, done: false, reason: "side_effects_committed" };
		if (settlement.resolution) return { eventId, done: false, reason: "already_resolved" };
		const scan = await findCommittedMonitorEventFiles(this.#repo, [eventId]);
		if (scan.matches.has(eventId)) return { eventId, done: false, reason: "side_effects_committed" };
		if (!scan.complete) return { eventId, done: false, reason: "side_effect_scan_incomplete" };
		const resolved = this.#database.transaction((tx) =>
			this.#database.monitors.eventOperatorResolve(tx, eventId, evidence, this.#now()),
		);
		if (!resolved.resolved) return { eventId, done: false, reason: resolved.reason };
		return this.retry(eventId);
	}

	/** Reap stale open events while retaining any #508 authoring-turn pointer for recovery. */
	reapStale(): number {
		const now = this.#now();
		const cutoff = new Date(now - MONITOR_EVENT_MAX_OPEN_AGE_MS).toISOString();
		const rows = this.#database.transaction((tx) => this.#database.monitors.eventReapStale(tx, cutoff, now));
		for (const row of rows) {
			this.#emitStage(row, "failed_no_retry");
			this.deliveryExpired([row.event_id]);
		}
		return rows.length;
	}

	/**
	 * A canonically failed operation retains its terminal disposition. A raw
	 * `failed` report whose receipt is missing/unknown is not a proven failure
	 * (#827): it keeps the saved operation for a late receipt. A size-retired
	 * pointer needs definitive output loss or its exact durable busy refusal before
	 * retirement; its tag applies even after retry exhaustion.
	 */
	async #exhaustedTurnDisposition(row: MonitorEventDbRow, ownedLeaseId?: string): Promise<ExhaustedTurnDisposition> {
		const raw = this.#database.core.metaGet(authoringTurnKey(row.event_id));
		if (raw === undefined) return { kind: "terminal", raw };
		const turn = parseAuthoringTurnPointer(raw);
		if (!turn?.eventIds.includes(row.event_id)) return { kind: "hold", reason: "unresolved" };
		if (turn.sizeRolled && this.#promptBusyRefused(turn)) return { kind: "terminal", raw };
		const monitor = this.#registry.get(row.monitor_id);
		// The per-event pointer owns the original session/op-ref. Do not infer the
		// session from row.event_type (including catch-all) or the current binding.
		let report: StatusReport;
		try {
			report = await this.#authoringStatus({ sessionId: turn.sessionId, repo: this.#repo, opRef: turn.opRef });
		} catch {
			// An exact durable busy refusal proves the prompt was never admitted even
			// when the status read itself fails. Every other unreadable status holds.
			if (this.#promptBusyRefused(turn)) return { kind: "terminal", raw };
			return { kind: "hold", reason: "unresolved" };
		}
		const state = report.status?.status;
		const projected = projectOpState(report.status);
		// A failed report without a receipt is not execution-end proof, regardless
		// of its error code. Retain the identity until correlated terminal or
		// definitive no-send evidence resolves it (#827, #918).
		if (!turn.sizeRolled && (isResolvedFailure(report.status) || (state === "failed" && this.#promptBusyRefused(turn))))
			return { kind: "terminal", raw };
		if (state === "accepted" || state === "in_flight") return { kind: "hold", reason: "running" };
		if (state === "terminal_ok" && projected !== "completed") {
			// An incomplete turn may have performed side effects before the size roll.
			// Dropping its identity would allow a fresh prompt on the replacement session.
			if (turn.sizeRolled || requiresOperatorHold(projected)) return { kind: "hold", reason: "unresolved" };
			// Retire a definitively incomplete turn in the event settlement transaction.
			return { kind: "terminal", raw };
		}
		if (state !== "terminal_ok" && !(state === "failed" && turn.sizeRolled)) {
			// Durable no-send failures (busy-refused, submission-wedged, host-unavailable)
			// are explicit evidence the operation was never sent. Forget the pointer and recover.
			// HOWEVER: verify the failure belongs to this pointer's operation (#742).
			const failure = this.#database.monitors.failure(row.event_id);
			// An exact busy refusal is the same proof: a prompt that was never admitted
			// has no operation, so its status can only ever read `unknown`.
			if (isDurableNoSendFailureForOperation(failure, turn.sessionId, turn.opRef) || this.#promptBusyRefused(turn)) {
				return { kind: "terminal", raw };
			}
			return { kind: "hold", reason: "unresolved" };
		}
		// The turn has ended. If the monitor is gone, the events are now unrecoverable.
		if (!monitor) return { kind: "monitor_invalid", raw };
		const related: MonitorEventDbRow[] = [];
		for (const eventId of turn.eventIds) {
			const current = this.#database.monitors.eventGet(eventId);
			const liveLeaseId = this.#database.monitors.eventLiveLeaseOwner(eventId, this.#now());
			if (
				!current ||
				current.monitor_id !== row.monitor_id ||
				current.event_type !== row.event_type ||
				(TERMINAL_STAGES as readonly string[]).includes(current.stage) ||
				this.#database.core.metaGet(authoringTurnKey(eventId)) !== raw ||
				(liveLeaseId !== undefined && liveLeaseId !== ownedLeaseId)
			)
				return { kind: "hold", reason: "unresolved" };
			related.push(current);
		}
		// Resume only on the operation's own result. A pending or transport-failed
		// read is an unresolved hold (age-bounded); a definitively unreadable one is
		// terminal: retrying could only resend the prompt.
		const output = await this.#readAuthoringResult(turn, related, report);
		if (canForgetUnavailableResult(turn, output)) return { kind: "terminal", raw };
		if (output.status !== "proven") return { kind: "hold", reason: "unresolved" };
		return { kind: "resume", turn };
	}

	/** Replay marks only these leaf reads as sweep work, never bind/request or other controls. */
	#authoringStatus(input: Parameters<SessionPort["status"]>[0]): Promise<StatusReport> {
		const read = () => this.#sessionPort.status(input);
		return this.#replaying.getStore() ? this.#sweep.run(read) : read();
	}

	/**
	 * The saved operation's own original output (`turn.result` by clientRef), never
	 * the session's latest assistant message. The floor is the operation's reported
	 * start, else the earliest fire of its events: the prompt cannot predate either.
	 */
	async #readAuthoringResult(
		turn: AuthoringTurnPointer,
		rows: readonly MonitorEventDbRow[],
		report: StatusReport,
	): Promise<WorkerOutputResult> {
		const startedAt = report.status.startedAt;
		const notBeforeMs =
			typeof startedAt === "number" && Number.isFinite(startedAt)
				? startedAt
				: Math.min(...rows.map((row) => Date.parse(row.fired_at)));
		try {
			const read = () =>
				this.#sessionPort.fetchWorkerOutput({
					sessionId: turn.sessionId,
					repo: this.#repo,
					opRef: turn.opRef,
					notBeforeMs,
					terminalIdentity: report.status,
				});
			return await (this.#replaying.getStore() ? this.#sweep.run(read) : read());
		} catch {
			return { status: "absent", code: "transport_error" };
		}
	}

	/**
	 * Late-result recovery for batches given up as `authoring_turn_unresolved`
	 * (#702). Giving up only released the overlap blocker; the pointer stays. Once
	 * the original operation is terminal_ok AND its own result is readable, every
	 * event of that batch is reopened together with its exhausted budget kept, so
	 * the exhausted-turn path resumes the saved session/op-ref and harvests that
	 * result; it can never send a fresh prompt. A resolved failure or a definitively
	 * unreadable operation's pointer is dropped: there is nothing left to recover.
	 * A raw `failed` report whose receipt is still missing keeps its identity, so a
	 * late completed receipt can still recover the original result (#827).
	 */
	async #recoverUnresolvedTurns(): Promise<void> {
		if (this.#closing) return;
		const cursor = this.#database.core.metaGet(AUTHORING_RECOVERY_CURSOR) ?? "";
		const candidates = this.#database.monitors.eventsGivenUp(AUTHORING_TURN_UNRESOLVED, cursor);
		if (!candidates.length) {
			// Nothing left after the cursor: wrap so the next sweep starts over instead
			// of abandoning candidates that were running when they were last probed.
			if (cursor !== "") this.#database.core.metaSet(AUTHORING_RECOVERY_CURSOR, "");
			return;
		}
		for (const candidate of candidates) {
			// Advance before probing. One saved operation per sweep bounds what unrelated
			// open work waits behind, and a slow or unreadable read never pins the scan.
			this.#database.core.metaSet(AUTHORING_RECOVERY_CURSOR, candidate.event_id);
			const raw = this.#database.core.metaGet(authoringTurnKey(candidate.event_id));
			const turn = raw === undefined ? undefined : parseAuthoringTurnPointer(raw);
			if (!raw || !turn?.eventIds.includes(candidate.event_id)) continue;
			const members = this.#database.monitors.eventsByIds([...turn.eventIds]);
			const reopenable = (rows: readonly MonitorEventDbRow[]) =>
				rows.length === turn.eventIds.length &&
				rows.every(
					(row) =>
						row.stage === "failed_no_retry" &&
						row.monitor_id === candidate.monitor_id &&
						row.event_type === candidate.event_type &&
						this.#database.monitors.failure(row.event_id)?.code === AUTHORING_TURN_UNRESOLVED &&
						this.#database.core.metaGet(authoringTurnKey(row.event_id)) === raw &&
						this.#database.monitors.authoredOutput(row.event_id) === undefined &&
						!this.#database.monitors.eventLiveLeaseOwner(row.event_id, this.#now()),
				);
			if (!reopenable(members)) continue;
			if (turn.sizeRolled && this.#promptBusyRefused(turn)) {
				this.#database.transaction((tx) => this.#forgetAuthoringTurn(tx, turn.eventIds, raw));
				continue;
			}
			let report: StatusReport;
			try {
				report = await this.#authoringStatus({ sessionId: turn.sessionId, repo: this.#repo, opRef: turn.opRef });
			} catch {
				if (this.#promptBusyRefused(turn)) {
					this.#database.transaction((tx) => this.#forgetAuthoringTurn(tx, turn.eventIds, raw));
				}
				continue;
			}
			const state = report.status?.status;
			// Check status first: a completed result takes precedence over a busy marker.
			// Without independent proof of non-admission, preserve the late receipt path.
			if (isResolvedFailure(report.status) || (state === "failed" && this.#promptBusyRefused(turn))) {
				if (!turn.sizeRolled) this.#database.transaction((tx) => this.#forgetAuthoringTurn(tx, turn.eventIds, raw));
				continue;
			}
			if (state !== "terminal_ok" || isUnaccountedTerminal(report.status)) continue;
			if (!completedAuthoringTurn(report.status)) {
				if (!turn.sizeRolled) this.#database.transaction((tx) => this.#forgetAuthoringTurn(tx, turn.eventIds, raw));
				continue;
			}
			const output = await this.#readAuthoringResult(turn, members, report);
			if (isPermanentlyTruncatedResult(output)) {
				const detectedAt = new Date(this.#now()).toISOString();
				this.#database.transaction((tx) => {
					for (const row of members) {
						if (this.#database.monitors.eventSettlement(row.event_id) === undefined)
							this.#database.monitors.eventSettlementSet(row.event_id, {
								outcome: "side_effects_unverified",
								committed: false,
								idempotencyKey: `monitor-event:${row.event_id}`,
								protocolReason: "protocol_off_contract",
								detectedAt,
							});
						this.#database.monitors.failureRecord(
							tx,
							row.event_id,
							"authoring_result_unreadable",
							"authoring turn completed but its turn.result is permanently truncated (incomplete_body); saved pointer released, retry held for side-effect verification",
							{ sessionId: turn.sessionId, opRef: turn.opRef },
						);
					}
					this.#forgetAuthoringTurn(tx, turn.eventIds, raw);
				});
				continue;
			}
			if (canForgetUnavailableResult(turn, output)) {
				this.#database.transaction((tx) => this.#forgetAuthoringTurn(tx, turn.eventIds, raw));
				continue;
			}
			if (output.status !== "proven") continue;
			const reopened = this.#database.transaction((tx) => {
				const current = this.#database.monitors.eventsByIds([...turn.eventIds]);
				if (!reopenable(current)) return [];
				for (const row of current)
					if (!this.#database.monitors.eventReopenGivenUp(tx, row.event_id, this.#now()))
						throw new Error(`monitor late-result reopen raced for event ${row.event_id}`);
				return current;
			});
			for (const row of reopened) this.#emitStage(row, "failed");
			if (reopened.length)
				console.error(
					`monitor late authoring result readable: reopened events ${reopened.map((row) => row.event_id).join(",")} for op ${turn.opRef}`,
				);
		}
	}

	/**
	 * Recover a saved turn together so its op-ref still matches its batch.
	 * Before the first pointer is saved, restore catch-up siblings together
	 * so a fresh dispatch batch ID doesn't make them supersede one another.
	 */
	#savedBatch(row: MonitorEventDbRow, skip: ReadonlySet<string>): string[] | undefined {
		const raw = this.#database.core.metaGet(authoringTurnKey(row.event_id));
		const turn = raw === undefined ? undefined : parseAuthoringTurnPointer(raw);
		const monitor = this.#registry.get(row.monitor_id);
		const isScheduledMember = (member: MonitorEventDbRow): boolean =>
			this.#database.monitors.isScheduledSlot(member) ||
			(monitor !== undefined && monitor.trigger.kind === "cron" && isCronSlotTimestamp(monitor, member.fired_at));
		let rows: MonitorEventDbRow[];
		if (raw === undefined && row.stage === "batched" && row.batch_id && isScheduledMember(row)) {
			// Legacy batches could also contain manual submissions. Recover those separately.
			rows = this.#database.monitors
				.eventsByBatch(row.batch_id)
				.filter((member) => member.stage === "batched" && isScheduledMember(member));
			if (rows.length < 2 || !rows.some((member) => member.event_id === row.event_id)) return undefined;
			// Per-event leases can expire between sweeps. Defer instead of falling
			// back to a singleton that its still-leased sibling could supersede.
			const now = this.#now();
			if (rows.some((member) => this.#database.monitors.eventLiveLeaseOwner(member.event_id, now))) return [];
		} else {
			if (!turn || turn.eventIds.length < 2 || !turn.eventIds.includes(row.event_id)) return undefined;
			rows = this.#database.monitors.eventsByIds([...turn.eventIds]);
			if (rows.length !== turn.eventIds.length) return undefined;
		}
		if (
			!rows.every(
				(member) =>
					!skip.has(member.event_id) &&
					member.monitor_id === row.monitor_id &&
					member.event_type === row.event_type &&
					this.#recoverable(member) &&
					member.dispatch_attempts < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS &&
					this.#database.core.metaGet(authoringTurnKey(member.event_id)) === raw &&
					this.#database.monitors.authoredOutput(member.event_id) === undefined &&
					!this.#database.monitors.eventLiveLeaseOwner(member.event_id, this.#now()),
			)
		)
			return undefined;
		return rows.map((member) => member.event_id);
	}

	/**
	 * Settle a protocol-invalid event whose authoring pointer was already retired
	 * before committed evidence was classified (a base-version row after upgrade,
	 * or an intermediate head that retired the pointer at the fence). A recorded
	 * protocol failure (including retained history masked by a later failure) is
	 * terminal even when the events axis is clean, because an unmatched id is NEVER
	 * proof that no effect landed on another axis; both non-committed outcomes hold
	 * the row until an operator resolves it. A pointerless legacy `dispatched` row
	 * without an event file is held the same way: the base retired the pointer before
	 * recording a protocol failure, so absence cannot prove replay is safe.
	 * Returns true when settled here.
	 */
	async #settleLegacyProtocolFailure(row: MonitorEventDbRow): Promise<boolean> {
		if (this.#database.monitors.eventSettlement(row.event_id) !== undefined) return false;
		if (this.#database.core.metaGet(authoringTurnKey(row.event_id)) !== undefined) return false;
		const failure = this.#database.monitors.failure(row.event_id);
		const protocolFailureReason = this.#database.monitors.protocolFailureReason(row.event_id);
		const recordedProtocolFailure =
			protocolFailureReason !== undefined ||
			this.#database.monitors.legacyProtocolHistoryMayBePruned(row.event_id) ||
			((row.stage === "failed" || row.stage === "failed_no_retry") && failure?.code === "authoring_response_invalid");
		const legacyDispatched = row.stage === "dispatched";
		if (!recordedProtocolFailure && !legacyDispatched) return false;
		if (!["failed", "failed_no_retry", "dispatched"].includes(row.stage)) return false;
		const scan = await findCommittedMonitorEventFiles(this.#repo, [row.event_id]);
		const eventFile = scan.matches.get(row.event_id);
		const settlement: MonitorEventSettlement = {
			outcome: eventFile
				? "committed_envelope_unreadable"
				: scan.complete
					? "side_effects_unverified"
					: "side_effect_scan_incomplete",
			committed: eventFile !== undefined,
			idempotencyKey: `monitor-event:${row.event_id}`,
			...(eventFile ? { eventFile } : {}),
			protocolReason: (protocolFailureReason ??
				failure?.protocol_reason ??
				"protocol_off_contract") as MonitorEventSettlement["protocolReason"],
			detectedAt: new Date(this.#now()).toISOString(),
		};
		const code: DispatchFailureCode = eventFile
			? "authoring_response_invalid_committed"
			: scan.complete
				? "authoring_response_invalid_side_effects_unverified"
				: "authoring_response_invalid_scan_incomplete";
		const detail = eventFile
			? `dispatch failed (${code}): committed_side_effects eventFile=${eventFile} idempotencyKey=${settlement.idempotencyKey}`
			: `dispatch failed (${code}): ${settlement.outcome} idempotencyKey=${settlement.idempotencyKey}`;
		const settled = this.#database.transaction((tx) => {
			const current = this.#database.monitors.eventGet(row.event_id);
			if (
				!current ||
				!["dispatched", "failed", "failed_no_retry"].includes(current.stage) ||
				this.#database.monitors.eventSettlement(row.event_id) !== undefined ||
				this.#database.core.metaGet(authoringTurnKey(row.event_id)) !== undefined ||
				this.#database.monitors.authoredOutput(row.event_id) !== undefined ||
				this.#database.monitors.eventLiveLeaseOwner(row.event_id, this.#now())
			)
				return undefined;
			if (current.stage === "failed_no_retry") {
				this.#database.monitors.failureRecord(tx, row.event_id, code, detail);
				this.#database.monitors.eventSettlementSet(row.event_id, settlement);
				return current;
			}
			if (!this.#database.monitors.eventTerminalFail(tx, row.event_id, code, detail)) return undefined;
			this.#database.monitors.eventSettlementSet(row.event_id, settlement);
			return current;
		});
		if (!settled) return false;
		this.#emitStage(settled, "failed_no_retry");
		this.deliveryExpired([row.event_id]);
		return true;
	}

	/**
	 * `batched` is a live stage: a dispatch that is still awaiting its authoring turn sits there
	 * for minutes. It is also where an event is stranded forever if the process dies mid-dispatch,
	 * and reconcile used to skip it, so a restart during canonicalization silently killed that run
	 * (observed: two `memory.canonicalize` events stuck at `batched`, one for six hours).
	 * The in-flight set tells the two apart exactly — anything batched that this process is not
	 * currently dispatching is an orphan, including every batched row after a restart.
	 */
	#recoverable(row: { stage: string; event_id: string }): boolean {
		if ((TERMINAL_STAGES as readonly string[]).includes(row.stage)) return false;
		// A committed or unresolved side-effect settlement is held at any stage;
		// only an evidence-backed operator resolution makes the row retryable.
		const settlement = this.#database.monitors.eventSettlement(row.event_id);
		if (settlement !== undefined && settlement.resolution === undefined) return false;
		if (!RECONCILABLE_STAGES.includes(row.stage as never) && row.stage !== "authored_no_delivery") return false;
		if (row.stage === "authored_no_delivery") return false;
		if (row.stage === "batched" || row.stage === "admitted") return !this.#inFlight.has(row.event_id);
		return ["dispatched", "failed"].includes(row.stage);
	}
	// Split only new bursts, never the membership of a saved operation.
	// Reserve queued rows against local reconciliation while earlier turns run.
	#burstLimitForMonitor(monitor: MonitorRecord | undefined): number {
		return monitor?.changeOnlyPolicy ? MAX_CHANGE_ONLY_BURST_EVENTS_PER_TURN : MAX_BURST_EVENTS_PER_TURN;
	}
	#burstLimit(eventIds: readonly string[]): number {
		const first = eventIds[0] ? this.#database.monitors.eventGet(eventIds[0]) : undefined;
		const monitor = first ? this.#registry.get(first.monitor_id) : undefined;
		return this.#burstLimitForMonitor(monitor);
	}
	/**
	 * Once a coalescing batch crosses its per-turn cap it will be split into
	 * chunks; give its members a durable dispatch group before the burst timer
	 * fires so a restart in the window keeps them one original burst.
	 */
	#markDispatchGroupOnBatch(
		batch: { eventIds: string[]; dispatchGroup?: string },
		added: readonly string[],
		monitor: MonitorRecord,
	): void {
		if (batch.eventIds.length <= this.#burstLimitForMonitor(monitor)) return;
		if (!batch.dispatchGroup) {
			const group = crypto.randomUUID();
			batch.dispatchGroup = group;
			const eventIds = [...batch.eventIds];
			this.#database.transaction(() => {
				for (const id of eventIds) this.#database.core.metaSet(dispatchGroupKey(id), group);
			});
			return;
		}
		const group = batch.dispatchGroup;
		const eventIds = added.filter((id) => batch.eventIds.includes(id));
		if (!eventIds.length) return;
		this.#database.transaction(() => {
			for (const id of eventIds) this.#database.core.metaSet(dispatchGroupKey(id), group);
		});
	}
	async #dispatchBurst(eventIds: string[]): Promise<void> {
		const limit = this.#burstLimit(eventIds);
		if (eventIds.length <= limit) {
			try {
				return await this.#dispatch(eventIds);
			} finally {
				this.#clearTerminalDispatchGroupKeys(eventIds);
			}
		}
		// Chunks are one original burst, not independent batches: share a dispatch
		// group so a later admitted chunk cannot supersede an earlier chunk as a
		// cross-batch stale slot. Prefer the group persisted at batch formation so a
		// crash before the burst timer or between chunks keeps the same identity.
		const persistedGroup = eventIds[0] ? this.#database.core.metaGet(dispatchGroupKey(eventIds[0])) : undefined;
		const dispatchGroup = persistedGroup ?? crypto.randomUUID();
		this.#database.transaction(() => {
			for (const id of eventIds) this.#database.core.metaSet(dispatchGroupKey(id), dispatchGroup);
		});
		for (const id of eventIds) this.#inFlight.add(id);
		let offset = 0;
		try {
			while (offset < eventIds.length && !this.#closing) {
				const chunk = eventIds.slice(offset, offset + limit);
				offset += chunk.length;
				await this.#dispatch(chunk);
			}
		} finally {
			for (const id of eventIds.slice(offset)) this.#inFlight.delete(id);
			this.#clearTerminalDispatchGroupKeys(eventIds);
		}
	}
	async #dispatch(eventIds: string[], resumeTurn?: AuthoringTurnPointer): Promise<void> {
		for (const id of eventIds) this.#inFlight.add(id);
		// Track the exact in-flight promise per event so awaitable submission can
		// await the ORIGINAL chain (no second dispatch, no double authoring).
		const promise = this.#dispatchBatch(eventIds, resumeTurn).finally(() => {
			for (const id of eventIds) {
				this.#inFlight.delete(id);
				if (this.#inFlightPromises.get(id) === promise) this.#inFlightPromises.delete(id);
			}
		});
		for (const id of eventIds) this.#inFlightPromises.set(id, promise);
		await promise;
	}
	async #dispatchBatch(eventIds: string[], resumeTurn?: AuthoringTurnPointer): Promise<void> {
		if (
			resumeTurn &&
			(resumeTurn.eventIds.length !== eventIds.length || !resumeTurn.eventIds.every((id) => eventIds.includes(id)))
		)
			return;
		const savedTurnMatches = () => {
			const turn = resumeTurn;
			if (!turn) return true;
			return turn.eventIds.every((eventId) => {
				const raw = this.#database.core.metaGet(authoringTurnKey(eventId));
				const saved = raw === undefined ? undefined : parseAuthoringTurnPointer(raw);
				return saved !== undefined && sameAuthoringTurn(saved, turn);
			});
		};
		const resumeRowsSafe = (candidateRows: readonly MonitorEventDbRow[]) => {
			if (!resumeTurn) return true;
			const first = candidateRows[0];
			return (
				candidateRows.length === eventIds.length &&
				first !== undefined &&
				candidateRows.every(
					(row) =>
						row.monitor_id === first.monitor_id &&
						row.event_type === first.event_type &&
						!(TERMINAL_STAGES as readonly string[]).includes(row.stage) &&
						this.#database.monitors.authoredOutput(row.event_id) === undefined,
				)
			);
		};
		if (!savedTurnMatches()) return;
		const rows = this.#database.monitors.eventsByIds(eventIds);
		if (!rows.length || !resumeRowsSafe(rows)) return;
		const monitor = this.#registry.get(rows[0]?.monitor_id);
		if (!monitor) {
			if (resumeTurn) return;
			let transitionedFailure = false;
			for (const row of rows) {
				const failed = this.#database.transaction((tx) =>
					this.#database.monitors.eventTerminalFail(
						tx,
						row.event_id,
						"monitor_invalid",
						"dispatch setup failed (monitor_invalid)",
					),
				);
				if (failed) {
					transitionedFailure = true;
					this.#emitStage(row, "failed_no_retry");
				}
			}
			if (transitionedFailure)
				this.#recordReadinessFailure({
					code: "monitor_invalid",
					detail: "monitor dispatch failed during setup",
					originKey: monitorReadinessOriginKey(rows[0]?.monitor_id ?? "unknown"),
					at: this.#now(),
				});
			console.error(
				`monitor dispatch rejected missing or invalid monitor: events ${rows.map((row) => row.event_id).join(",")}`,
			);
			return;
		}
		// A durable model-clear reset runs before any dispatch for this monitor,
		// even if startup reconciliation has not reached it yet.
		if (this.#database.core.metaGet(monitorPendingSessionResetKey(monitor.monitorId)) !== undefined)
			await this.recreateMonitorSessions(monitor.monitorId, "model_default_changed", { requirePending: true });
		// A second interruption between per-event fences must not split a
		// recovered catch-up batch. The lease ID still identifies this attempt.
		const priorBatch = rows[0]?.batch_id;
		const recoveringBatch =
			monitor.trigger.kind === "cron" &&
			rows.length > 1 &&
			priorBatch != null &&
			rows.every((row) => row.stage === "batched" && row.batch_id === priorBatch);
		const batchId = recoveringBatch ? priorBatch : crypto.randomUUID();
		const requireWholeBatch = resumeTurn !== undefined || recoveringBatch;
		// Red-team blocker 1: acquire a durable lease per event BEFORE claiming the
		// batch. The lease survives this process (owner token + expiry), so a new
		// gateway process whose reconcile sees the stranded `batched` rows will NOT
		// re-author while this attempt is live. Events whose lease is held by a
		// live claim from another attempt are skipped here.
		const now = this.#now;
		const owner = `gateway:${process.pid}`;
		const leaseId = crypto.randomUUID();
		const leaseTtlMs = 10 * 60_000;
		const leased: typeof rows = [];
		for (const row of rows) {
			// The atomic claim is the ONLY gate: acquireLease fails when a live
			// lease exists (check-to-claim race impossible inside one statement).
			if (this.#acquireLease(row.event_id, owner, leaseId, leaseTtlMs, now())) {
				leased.push(row);
			}
		}
		if (!leased.length || (requireWholeBatch && leased.length !== rows.length)) {
			for (const row of leased)
				this.#database.transaction((tx) => this.#database.monitors.eventReleaseLease(tx, row.event_id, leaseId));
			return;
		}
		const currentRows = this.#database.monitors.eventsByIds(eventIds);
		if (resumeTurn && (!savedTurnMatches() || !resumeRowsSafe(currentRows))) {
			for (const row of leased)
				this.#database.transaction((tx) => this.#database.monitors.eventReleaseLease(tx, row.event_id, leaseId));
			return;
		}
		const releaseOwnedLeases = () => {
			this.#database.transaction((tx) => {
				for (const row of leased) this.#database.monitors.eventReleaseLease(tx, row.event_id, leaseId);
			});
		};
		try {
			// Snowykr on #842 (claim-time recheck): a row this attempt just leased may
			// already hold persisted authored output — an earlier attempt authored it,
			// then its dispatch failed and the row regressed. The stored answer is
			// authoritative and immutable, so a fresh authoring turn could answer
			// [SILENT] over a persisted spoken answer. Under the lease THIS attempt
			// holds, route such rows through the same stored-answer recovery as
			// reconcile (#author's refusal branch repairs the stage and re-enqueues
			// the STORED answer) and never claim them for fresh authoring.
			const staleAuthoredRows: Array<{ row: MonitorEventDbRow; output: string; deliver: boolean }> = [];
			for (const row of leased) {
				const output = this.#database.monitors.authoredOutput(row.event_id);
				if (output !== undefined)
					staleAuthoredRows.push({
						row,
						output,
						deliver: this.#database.monitors.authoredDeliver(row.event_id) === true,
					});
			}
			for (const stale of staleAuthoredRows) {
				this.#author(stale.row.event_id, stale.output, stale.deliver, stale.row);
				// A failure of the fresh batch must not replace the recovered delivery's batch id.
				this.#database.transaction((tx) => this.#database.monitors.eventReleaseLease(tx, stale.row.event_id, leaseId));
			}
			const recovered = new Set(staleAuthoredRows.map((stale) => stale.row.event_id));
			// Publish membership in one commit: a crash between fences must not
			// leave a catch-up sibling looking like a separate, newer batch.
			const claimed = this.#database.transaction((tx) =>
				leased.filter((row) => {
					if (recovered.has(row.event_id)) return false;
					return this.#fencedUpdate(tx, row.event_id, leaseId, batchId, now());
				}),
			);
			const expectedClaimCount = leased.length - recovered.size;
			if (!claimed.length || (requireWholeBatch && claimed.length !== expectedClaimCount)) {
				// Ownership changed during the claim: release every acquired lease and
				// let a later sweep reclaim any rows already moved to `batched`.
				for (const row of leased)
					this.#database.transaction((tx) => this.#database.monitors.eventReleaseLease(tx, row.event_id, leaseId));
				return;
			}
			for (const row of claimed) this.#emitStage(row, "batched");
			const claimedEventType = claimed[0]?.event_type;
			let sessionOrigin: OriginRef;
			let sessionOriginKey: string;
			try {
				if (!claimedEventType) throw new Error("missing event type");
				const claimedOrigins = claimed.map((row) => {
					// Validate the actual event type before mapping undeclared types to catch-all.
					originKey(eventTypeOrigin(row.event_type));
					const key = row.session_origin_key ?? sessionOriginKeyForEvent(monitor, row.event_type);
					if (!key) throw new Error("missing monitor event session origin");
					return key;
				});
				const claimedOrigin = claimedOrigins[0];
				if (!claimedOrigin || claimedOrigins.some((key) => key !== claimedOrigin))
					throw new Error("monitor batch spans multiple session origins");
				sessionOrigin = parseOriginKey(claimedOrigin);
				sessionOriginKey = originKey(sessionOrigin);
				if (sessionOriginKey !== claimedOrigin) throw new Error("monitor event session origin is not canonical");
				const originsRecorded = this.#database.transaction((tx) =>
					claimed.every((row) => this.#database.monitors.eventSetSessionOrigin(tx, row.event_id, sessionOriginKey)),
				);
				if (!originsRecorded) throw new Error("monitor event session origin changed during dispatch");
			} catch {
				const transitionedFailure = this.#database.transaction((tx) => {
					let transitioned = false;
					for (const row of claimed) {
						const failed = this.#database.monitors.eventFencedFail(
							tx,
							row.event_id,
							leaseId,
							batchId,
							"event_type_invalid",
							"dispatch setup failed (event_type_invalid)",
							now(),
							true,
						);
						if (failed) {
							transitioned = true;
							this.#emitStage(row, "failed_no_retry");
						}
					}
					for (const row of leased) this.#database.monitors.eventReleaseLease(tx, row.event_id, leaseId);
					return transitioned;
				});
				if (transitionedFailure)
					this.#recordReadinessFailure({
						code: "event_type_invalid",
						detail: "monitor dispatch failed during event setup",
						originKey: monitorReadinessOriginKey(monitor.monitorId),
						at: now(),
					});
				console.error(
					`monitor dispatch rejected invalid event type: events ${claimed.map((row) => row.event_id).join(",")}`,
				);
				return;
			}
			// Heartbeat: renew the lease while the authoring turn is in flight so long
			// turns (observed 14m+ canonicalizations) never expire mid-flight, while a
			// dead owner's lease still times out (bounded expiry = TTL after the last
			// heartbeat).
			const stopHeartbeat = this.#startLeaseHeartbeat(
				claimed.map((row) => row.event_id),
				leaseId,
				leaseTtlMs,
			);
			// Bound outside the try so the failure handler can ask the compaction port
			// to act on the very session that failed, and can tell whether that
			// session is still the live one.
			let boundSessionId: string | undefined;
			let boundSessionEpoch: number | undefined;
			let sampledContextUsage: SessionRequestResult["contextUsage"];
			let dispatchPhase = "bind";
			let dispatchOperation: string | undefined;
			let dispatchOperationArgs: Record<string, unknown> | undefined;
			let bindAttemptCounts: Map<string, number> | undefined;
			// Registered before the per-origin queue: an event still waiting for its
			// turn is just as interrupted by a shutdown as one mid-request.
			for (const row of claimed)
				this.#claims.set(row.event_id, {
					leaseId,
					batchId,
					origin: sessionOriginKey,
					attempt: row.dispatch_attempts + 1,
					phase: () => dispatchPhase,
					sessionId: () => boundSessionId,
				});
			// One generic port owns all same-origin authoring serialization; monitor
			// leases remain active while a prior call is awaiting a terminal receipt.
			await this.#sessionPort.runExclusive(sessionOriginKey, async () => {
				// Close the race where a reset was committed while this dispatch was
				// waiting behind the origin lock.
				if (this.#database.core.metaGet(monitorPendingSessionResetKey(monitor.monitorId)) !== undefined)
					this.#rotateMonitorSessionLocked(sessionOrigin, monitor.monitorId, "model_default_changed");
				await this.#ensureStalledBusyEvidenceRestored(sessionOriginKey);
				// The pre-claim stage records prior dispatch. Reconcile spends retry
				// budget even for admitted rows that have never reached a session.
				const replayedBatch = claimed.some((row) => row.stage !== "admitted");
				let periodAlarm: ReturnType<typeof setTimeout> | undefined;
				let protocolResponseByteLength: number | undefined;
				let protocolResponseEntryCount: number | null = null;
				let protocolValidationActive = false;
				let readinessFailure: { readonly code: string; readonly detail: string; readonly at?: number } | undefined;
				let firstBindFailed = false;
				let firstAttemptBindFailureRecorded = false;
				const recordFirstAttemptBindFailure = () => {
					if (firstAttemptBindFailureRecorded) return;
					firstAttemptBindFailureRecorded = true;
					const state = this.#safetyState(sessionOriginKey);
					state.firstAttemptBindFailures += 1;
					if (state.firstAttemptBindFailures >= FUNCTIONAL_READINESS_FAILURE_THRESHOLD) {
						const at = this.#now();
						readinessFailure = {
							at,
							code: "monitor_bind_degraded",
							detail: `monitor first-attempt bind failed ${state.firstAttemptBindFailures} times consecutively; binding may be slow or queue-saturated (#748)`,
						};
						this.#degradedBindOrigins.set(sessionOriginKey, {
							monitorId: monitor.monitorId,
							eventType: claimedEventType ?? "unknown",
							at,
							detail: readinessFailure.detail,
						});
					}
				};
				let opRef: string | undefined;
				// Raw pointer written for this attempt. The failure path needs it to
				// retire the pointer only after a protocol-failure settlement is durable.
				let authoringTurn: string | undefined;
				const flushReadinessFailure = () => {
					if (!readinessFailure) return;
					this.#recordReadinessFailure({
						...readinessFailure,
						originKey: sessionOriginKey,
						at: readinessFailure.at ?? this.#now(),
					});
					readinessFailure = undefined;
				};
				try {
					// Recover legacy scheduled provenance from the durable slot or the
					// event's exact cron timestamp when the slot row and pointer were both
					// lost to base retention. Explicit manual turns stay manual.
					const isScheduled = (row: MonitorEventDbRow): boolean => {
						if (this.#database.monitors.isScheduledSlot(row)) return true;
						if (monitor.trigger.kind !== "cron") return false;
						if (resumeTurn?.manualCron === true) return false;
						const raw = this.#database.core.metaGet(authoringTurnKey(row.event_id));
						if (raw !== undefined) {
							const saved = parseAuthoringTurnPointer(raw);
							if (!saved || saved.manualCron === true) return false;
						}
						return isCronSlotTimestamp(monitor, row.fired_at);
					};
					const dispatchGroupOf = (eventId: string): string | undefined =>
						this.#database.core.metaGet(dispatchGroupKey(eventId));
					const newerScheduledSuccessor = (
						row: MonitorEventDbRow,
						dispatchGroup: string | undefined,
					): string | undefined => {
						for (const candidate of this.#database.monitors.newerOpenEvents(
							row.monitor_id,
							row.event_type,
							row.fired_at,
							batchId,
						)) {
							if (dispatchGroup !== undefined && dispatchGroupOf(candidate.event_id) === dispatchGroup) continue;
							if (this.#database.core.metaGet(authoringTurnKey(candidate.event_id)) !== undefined) continue;
							if (isScheduled(candidate)) return candidate.event_id;
						}
						return undefined;
					};
					// Recheck after waiting for the origin, not just at admission. Only
					// the durable turn pointer proves possible submission: reconcile
					// increments dispatch_attempts even before the first prompt.
					if (
						monitor.trigger.kind === "cron" &&
						!resumeTurn &&
						monitor.burstPolicy === "coalesce" &&
						monitor.overlap === "queue"
					) {
						for (const row of [...claimed]) {
							if (!isScheduled(row)) continue;
							const rowPeriod = cronPeriodMs(monitor, row.fired_at);
							if (!rowPeriod || now() < Date.parse(row.fired_at) + rowPeriod) continue;
							const dispatchGroup = dispatchGroupOf(row.event_id);
							// A saved pointer may come from a pre-send attach timeout. Resolve
							// the exact operation before fencing: only authoritative no-send
							// evidence retires the pointer and lets the stale slot be skipped;
							// otherwise keep the pointer and recovery identity.
							const priorRaw = this.#database.core.metaGet(authoringTurnKey(row.event_id));
							const prior = priorRaw === undefined ? undefined : parseAuthoringTurnPointer(priorRaw);
							if (prior) {
								if (!this.#promptBusyRefused(prior) && !this.#batchNeverSent(prior)) {
									// Without exact no-send proof the saved operation stays authoritative;
									// do not let this obsolete slot overwrite or resend it behind a successor.
									if (newerScheduledSuccessor(row, dispatchGroup))
										throw new AuthoringResultUnavailableError("output_pending");
									continue;
								}
								this.#database.transaction((tx) => this.#forgetAuthoringTurn(tx, [row.event_id], priorRaw));
							}
							const successorEventId = newerScheduledSuccessor(row, dispatchGroup);
							// A burst chunk has no cross-batch successor outside its dispatch group;
							// the SQL fallback below must not pick a same-burst sibling either.
							if (!successorEventId && dispatchGroup !== undefined) continue;
							const successor = this.#database.transaction((tx) =>
								this.#database.monitors.eventSkipForNewerSlot(
									tx,
									row.event_id,
									leaseId,
									batchId,
									now(),
									successorEventId,
								),
							);
							if (!successor) continue;
							claimed.splice(claimed.indexOf(row), 1);
							this.#emitStage(row, "skipped");
						}
						if (!claimed.length) return;
					}
					// A catch-up batch covers the window through its newest scheduled member.
					// A saved mixed turn is indivisible; its scheduled members still bound the wait.
					const scheduled = monitor.trigger.kind === "cron" ? claimed.filter(isScheduled) : [];
					const slot = scheduled.length
						? scheduled.reduce((latest, row) => (row.fired_at > latest.fired_at ? row : latest))
						: undefined;
					const period = slot && cronPeriodMs(monitor, slot.fired_at);
					const deadline = slot && period ? Date.parse(slot.fired_at) + period : undefined;
					if (period) {
						let remaining = period;
						const armPeriodAlarm = () => {
							const delay = Math.min(remaining, 2_147_483_647);
							periodAlarm = setTimeout(() => {
								remaining -= delay;
								if (remaining > 0) {
									if (!this.#closing) armPeriodAlarm();
									return;
								}
								console.warn(
									`monitor_origin_blocked origin=${sessionOriginKey} monitor=${monitor.monitorId} periodMs=${period} phase=${dispatchPhase}`,
								);
							}, delay);
							periodAlarm.unref();
						};
						armPeriodAlarm();
					}
					if (!resumeTurn) {
						const liveSessionId = this.#database.bindings.getSessionRecord(sessionOriginKey)?.sessionId;
						for (const row of claimed) {
							const raw = this.#database.core.metaGet(authoringTurnKey(row.event_id));
							const saved = raw === undefined ? undefined : parseAuthoringTurnPointer(raw);
							// Only size-retired pointers need strict original-session evidence.
							// Failure rotations retain the ordinary reuse path (#187).
							if (!saved?.sizeRolled || saved.sessionId === liveSessionId) continue;
							dispatchPhase = "request";
							if (
								saved.eventIds.length !== claimed.length ||
								!claimed.every((member) => saved.eventIds.includes(member.event_id))
							)
								throw new AuthoringResultUnavailableError("output_pending");
							if (this.#promptBusyRefused(saved)) {
								this.#database.transaction((tx) => this.#forgetAuthoringTurn(tx, saved.eventIds, raw));
								break;
							}
							const disposition = await this.#exhaustedTurnDisposition(row, leaseId);
							if (disposition.kind === "resume") resumeTurn = disposition.turn;
							else if (disposition.kind === "terminal")
								this.#database.transaction((tx) => this.#forgetAuthoringTurn(tx, saved.eventIds, disposition.raw));
							else throw new AuthoringResultUnavailableError("output_pending");
							break;
						}
					}
					// A completed saved turn must be harvested before a pending roll changes
					// its session ID. Fresh dispatches still roll at this boundary (#68).
					if (!resumeTurn) await this.#retireRolledSessions(sessionOriginKey);
					const digest = resumeTurn
						? undefined
						: this.#rollSessionIfArmed(sessionOriginKey, JSON.stringify(sessionOrigin), monitor);
					const effectiveModel = (monitor.model as GjcModelSelection | undefined) ?? this.#model;
					const effectiveServiceTier = (monitor.serviceTier as GjcServiceTier | undefined) ?? this.#serviceTier;
					let sessionId: string;
					if (resumeTurn) {
						sessionId = resumeTurn.sessionId;
						const current = this.#database.bindings.getSessionRecord(sessionOriginKey);
						boundSessionEpoch = current?.sessionId === sessionId ? current.epoch : undefined;
						dispatchOperation = "request";
						dispatchOperationArgs = { opRef: resumeTurn.opRef };
						dispatchPhase = "procedure";
					} else {
						let boundEpoch = this.#database.bindings.getSessionRecord(sessionOriginKey)?.epoch ?? 0;
						let binding: SessionBinding | undefined;
						let lastBindError: unknown;

						// Try bind, potentially rebinding on consecutive timeouts (issue #780).
						for (let rebindAttempts = 0; rebindAttempts < 3 && !binding; rebindAttempts++) {
							try {
								dispatchOperation = "bind";
								dispatchOperationArgs = {
									epoch: boundEpoch,
									hasModel: effectiveModel !== undefined,
								};
								// Reserve durable attempt counts first, then commit the invocation marker
								// at the bind call boundary. A crash between the two leaves a stale
								// reservation that restart reconciliation discards instead of hiding the
								// first physical bind failure behind attempt count 2.
								bindAttemptCounts = this.#database.transaction(() => {
									const counts = new Map<string, number>();
									for (const row of claimed)
										counts.set(row.event_id, this.#database.monitors.eventRecordBindAttempt(row.event_id));
									return counts;
								});
								this.#database.transaction(() => {
									for (const row of claimed) this.#database.monitors.eventMarkBindAttemptInvoked(row.event_id);
								});
								binding = await this.#sessionPort.bind({
									originKey: sessionOriginKey,
									epoch: boundEpoch,
									repo: this.#repo,
									...(effectiveModel ? { model: effectiveModel } : {}),
								});
								// Bind succeeded: reset timeout counter for this epoch and persist (issue #780, P2 #2)
								const safety = this.#safetyState(sessionOriginKey);
								safety.bindTimeoutFailures = 0;
								safety.bindTimeoutEpoch = undefined;
								this.#persistBindTimeoutCounter(sessionOriginKey, 0, boundEpoch);
							} catch (bindError) {
								if (rebindAttempts === 0) firstBindFailed = true;
								lastBindError = bindError;
								// A request that never left the local queue says nothing about the session key.
								if (isCliQueueTimeout(bindError)) throw bindError;
								const safety = this.#safetyState(sessionOriginKey);
								const pendingCreate = this.#hasPendingCreateIntent(sessionOriginKey, boundEpoch);
								const currentSession = this.#database.bindings.getSessionRecord(sessionOriginKey);
								const sessionExists = currentSession?.epoch === boundEpoch && Boolean(currentSession.sessionId);
								// Issue #780 P2 #1: Only count bind failures that are:
								// 1. Timeout errors (poison key detection)
								// 2. Session-gone codes (endpoint_stale, session_unavailable, not_found)
								// 3. Pending creates without an existing session
								// Non-timeout errors on an existing valid session should not trigger rotation:
								// they're transient inspection failures, not evidence of a poisoned key.
								// Broker-unavailable and authority/ownership errors must NOT count, except timeouts
								// which may come wrapped as GjcCliUnavailableError with a timeout message.
								const isTimeout = isBindTimeoutError(bindError);
								const isSessionGone = isSessionUnavailable(bindError);
								const isPendingWithoutSession = pendingCreate && !sessionExists;
								// The create journal stays pending through Router indexing. Once the
								// session ID is persisted, a broker outage is not a torn create.
								const isPureBrokerUnavailable = !isTimeout && isBrokerUnavailable(bindError);
								const countBindFailure =
									(isTimeout || isSessionGone || isPendingWithoutSession) &&
									!(
										bindError instanceof GjcCliError &&
										bindError.diagnostics.includes("lifecycle_legacy_history_ambiguous")
									) &&
									!(bindError instanceof BrokerAuthorityError || (isPureBrokerUnavailable && !isPendingWithoutSession));
								if (countBindFailure) {
									if (safety.bindTimeoutEpoch !== boundEpoch) {
										safety.bindTimeoutFailures = 0;
										safety.bindTimeoutEpoch = boundEpoch;
									}
									safety.bindTimeoutFailures++;
									this.#safety.set(sessionOriginKey, safety);
									this.#persistBindTimeoutCounter(sessionOriginKey, safety.bindTimeoutFailures, boundEpoch);
									console.error(
										`monitor bind failure for ${sessionOriginKey}: count=${safety.bindTimeoutFailures}/${MONITOR_BIND_TIMEOUT_REBIND_THRESHOLD} epoch=${boundEpoch} pending_create=${pendingCreate} existing_session=${sessionExists}`,
									);

									if (safety.bindTimeoutFailures >= MONITOR_BIND_TIMEOUT_REBIND_THRESHOLD) {
										// A successful inline rebind is still a retry, not a first-attempt success.
										const firstPhysicalBindRows = claimed.filter((row) => bindAttemptCounts?.get(row.event_id) === 1);
										const recordFirstAttemptObservation =
											firstPhysicalBindRows.length > 0 &&
											failureCode(bindError, classifyAuthoringFailure(bindError), "bind") === "session_bind_failed";
										const bindDiagnostic = recordFirstAttemptObservation ? cliFailureDiagnostic(bindError) : undefined;
										const bindOperation = bindDiagnostic?.operation ?? dispatchOperation ?? "unknown";
										const bindSubcommand = bindDiagnostic?.cliSubcommand ?? "unknown";
										let rotation:
											| { readonly rotated: false; readonly pendingCreateScopeCount: number }
											| { readonly rotated: true; readonly pendingCreateScopeCount: number; readonly epoch: number };
										try {
											rotation = this.#database.transaction((tx) => {
												const transitionAt = now();
												const pendingCreateScopeCount = this.#database.bindings.pendingSessionCreateCount(
													sessionOriginKey,
													MAX_PENDING_MONITOR_SESSION_CREATE_SCOPES,
													tx,
												);
												if (pendingCreateScopeCount >= MAX_PENDING_MONITOR_SESSION_CREATE_SCOPES)
													return { rotated: false as const, pendingCreateScopeCount };
												// Confirm the first-attempt observation before rotating, using one
												// timestamp for the lease fence and insert. A fenced insert that
												// cannot confirm durable evidence must defer the transition.
												if (recordFirstAttemptObservation) {
													for (const row of firstPhysicalBindRows) {
														const recorded = this.#database.monitors.eventFencedFirstAttemptBindObservation(
															tx,
															row.event_id,
															leaseId,
															bindOperation,
															bindSubcommand,
															transitionAt,
														);
														if (!recorded) throw new FirstAttemptBindObservationUnconfirmedError();
													}
												}
												const retired = this.#database.bindings.getSessionRecord(sessionOriginKey);
												if (retired?.sessionId) {
													this.#database.core.metaSet(
														`monitor_retired_session:${sessionOriginKey}:${retired.sessionId}`,
														JSON.stringify({
															sessionId: retired.sessionId,
															epoch: retired.epoch,
															retiredAt: transitionAt,
														}),
													);
												}
												const epoch = this.#database.bindings.rotateEpoch(tx, sessionOriginKey);
												return { rotated: true as const, pendingCreateScopeCount, epoch };
											});
										} catch (error) {
											if (!(error instanceof FirstAttemptBindObservationUnconfirmedError)) throw error;
											console.error(
												`monitor bind recovery deferred for ${sessionOriginKey}: first-attempt observation could not be confirmed under the live lease`,
											);
											throw bindError;
										}
										if (!rotation.rotated) {
											console.error(
												`monitor bind recovery held for ${sessionOriginKey}: pending session.create scopes=${rotation.pendingCreateScopeCount}/${MAX_PENDING_MONITOR_SESSION_CREATE_SCOPES}; retrying the current epoch`,
											);
											throw bindError;
										}
										if (pendingCreate)
											console.error(
												`monitor bind failure with pending session.create for ${sessionOriginKey} epoch=${boundEpoch}; retaining old journal row while rotating`,
											);
										console.error(
											`monitor bind recovery triggered for ${sessionOriginKey}: epoch=${boundEpoch} -> ${rotation.epoch} pending_create=${pendingCreate} existing_session=${sessionExists}`,
										);
										boundEpoch = rotation.epoch;
										this.#persistBindTimeoutCounter(sessionOriginKey, 0, boundEpoch);
										safety.bindTimeoutFailures = 0;
										safety.bindTimeoutEpoch = boundEpoch;
										safety.pendingCompactionVerification = undefined;
										safety.contextFailures = 0;
										safety.lastContextTokens = undefined;
										// Issue #780 P2 #2: Clear escalation streaks when epoch rotates to prevent
										// cross-epoch escalation duplicates. Each new epoch starts with a fresh streak.
										safety.escalatedForCurrentStreak = false;
										this.#safety.set(sessionOriginKey, safety);
										if (recordFirstAttemptObservation) recordFirstAttemptBindFailure();
										continue;
									}
								}
								throw bindError;
							}
						}

						if (!binding) throw lastBindError ?? new Error("bind failed");
						sessionId = binding.sessionId;
						boundSessionId = sessionId;
						boundSessionEpoch = binding.epoch;
						dispatchPhase = "configure";
						const modelKey = selectIdentity(effectiveModel);
						if (effectiveModel && !binding.startupModelApplied && this.#appliedModels.get(sessionId) !== modelKey) {
							dispatchOperation = "setModel";
							dispatchOperationArgs = {
								model: modelSelector(effectiveModel),
							};
							await this.#sessionPort.setModel({ sessionId, repo: this.#repo, selection: effectiveModel });
							this.#appliedModels.set(sessionId, modelKey!);
						} else if (effectiveModel && binding.startupModelApplied) {
							this.#appliedModels.set(sessionId, modelKey!);
						}
						if (effectiveServiceTier && this.#appliedServiceTiers.get(sessionId) !== effectiveServiceTier) {
							dispatchOperation = "setServiceTier";
							dispatchOperationArgs = {
								tier: effectiveServiceTier,
							};
							await this.#sessionPort.setServiceTier({ sessionId, repo: this.#repo, tier: effectiveServiceTier });
							this.#appliedServiceTiers.set(sessionId, effectiveServiceTier);
						}
						// Binding and configuration have recovered even if procedure or payload preparation fails.
						if (!replayedBatch && !firstBindFailed) {
							this.#safetyState(sessionOriginKey).firstAttemptBindFailures = 0;
							this.refreshBindReadiness(sessionOriginKey);
						}
					}
					boundSessionId = sessionId;
					// Guidance order: the monitor's own instruction first (it is what the
					// owner actually asked this monitor to do), then any built-in
					// maintenance semantics for the claimed event types. Without either,
					// the authoring turn only gets the receipt-note contract.
					const maintenance = claimed
						.map((row) => MAINTENANCE_GUIDANCE[row.event_type])
						.filter((entry, index, all) => entry && all.indexOf(entry) === index);
					const guidance = [monitor.instruction?.trim() || undefined, ...maintenance].filter(Boolean).join(" ");
					// Issue #82: the session is long-lived, so declared procedure files are
					// re-read at every firing and travel with this prompt, and the version
					// each event was authored under is recorded on the event row.
					dispatchPhase = "procedure";
					const procedure = await readMonitorProcedure(this.#repo, monitor.procedureFiles ?? []);
					if (procedure.versions.length) {
						const versionsJson = JSON.stringify(procedure.versions);
						this.#database.transaction((tx) => {
							for (const row of claimed)
								this.#database.monitors.eventFencedSetProcedure(tx, row.event_id, leaseId, versionsJson, now());
						});
					}
					// A published note is written for its publication audience, not for an
					// independently pinned internal reportTo conversation. Only a monitor
					// with no external publication falls back to reportTo for language.
					const publicationTarget = resolvePublicationTarget(monitor, this.#ownerTarget)?.origin;
					const languageTarget = publicationTarget ?? monitor.reportTo;
					const languageSample = languageTarget
						? this.#database.inbox.latestHumanBody(originKey(languageTarget))
						: undefined;
					const sampledLanguage = languageTarget ? this.#localization.resolveLocale(languageSample) : undefined;
					const languageInstruction = sampledLanguage ? conversationLanguageInstruction(sampledLanguage) : undefined;
					const dispatchConfigFingerprint = this.#database.monitors.preAuthorConfigFingerprint(monitor.monitorId);
					const prompt = buildMonitorAuthoringPrompt({
						guidance,
						languageInstruction,
						procedure: procedure.prompt,
						digest,
						changeOnlyPolicy: monitor.changeOnlyPolicy,
						scheduled: monitor.trigger.kind === "cron" && slot !== undefined,
						manual: monitor.trigger.kind === "cron" && slot === undefined,
						events: await Promise.all(
							claimed.map(async (row) => ({
								eventId: row.event_id,
								eventType: row.event_type,
								payload: await this.#authoringPayload(row),
								coalescedSlots: period ? this.#database.monitors.skippedSlotWindow(row.event_id) : undefined,
							})),
						),
					});
					// #187: a request-phase failure does not mean the prompt was refused —
					// the turn it started may still be running. Reuse its op-ref on retry.
					const authoringEventIds = resumeTurn?.eventIds ?? claimed.map((row) => row.event_id);
					const reusedOpRef = resumeTurn?.opRef ?? (await this.#reusableAuthoringTurn(authoringEventIds, sessionId));
					opRef = reusedOpRef ?? `gw-m-${batchId.replaceAll("-", "")}`;
					// #742: Check if we should hold the pointer instead of overwriting it with a fresh opRef
					let shouldThrowOutputPending = false;
					const authority = this.#database.bindings.brokerAuthority();
					if (reusedOpRef === undefined && !resumeTurn && authority) {
						for (const row of claimed) {
							const priorRaw = this.#database.core.metaGet(authoringTurnKey(row.event_id));
							const prior = priorRaw === undefined ? undefined : parseAuthoringTurnPointer(priorRaw);
							if (prior && prior.sessionId === sessionId && prior.opRef !== opRef) {
								// Check if we have positive evidence the prior opRef was never admitted
								if (!this.#promptBusyRefused(prior)) {
									// No positive never-admitted evidence: check actual status.
									// A proven failure permits fresh authoring; every unresolved end holds
									// the pointer instead of resending a prompt (#742, #827).
									try {
										const report = await this.#authoringStatus({
											sessionId,
											repo: this.#repo,
											opRef: prior.opRef,
										});
										if (isResolvedFailure(report.status)) {
											// A proven failure or an ended attempt permits fresh authoring
										} else {
											// Durable no-send failures (busy-refused, submission-wedged, host-unavailable)
											// are explicit evidence the operation was never sent. Permit fresh authoring.
											// HOWEVER: verify the failure belongs to this pointer's operation (#742).
											const failure = this.#database.monitors.failure(row.event_id);
											if (isDurableNoSendFailureForOperation(failure, prior.sessionId, prior.opRef)) {
												// Durable failure: permit fresh authoring
											} else if (this.#promptBusyRefused(prior)) {
												// Exact durable busy refusal arrived concurrently: never admitted.
											} else {
												// Unknown status, throwing, or other states: hold the pointer (#742)
												shouldThrowOutputPending = true;
												break;
											}
										}
									} catch {
										if (this.#promptBusyRefused(prior)) continue;
										// Unable to check status: hold the pointer instead
										shouldThrowOutputPending = true;
										break;
									}
								}
							}
						}
					}
					if (shouldThrowOutputPending) {
						throw new AuthoringResultUnavailableError("output_pending");
					}
					// #742: Check pointers with different sessionId before transaction.
					// Resolve them against their own sessionId to decide whether to hold, forget, or harvest.
					const eventIdsToForget: string[] = [];
					if (reusedOpRef === undefined && !resumeTurn) {
						for (const row of claimed) {
							const priorRaw = this.#database.core.metaGet(authoringTurnKey(row.event_id));
							const prior = priorRaw === undefined ? undefined : parseAuthoringTurnPointer(priorRaw);
							if (prior && prior.sessionId !== sessionId) {
								// Binding moved after this pointer was created. A durable busy refusal for
								// the exact old op proves it was never admitted, so it needs no status read
								// from the old session, which may be unreachable after a roll.
								if (this.#promptBusyRefused(prior)) {
									eventIdsToForget.push(row.event_id);
									continue;
								}
								// Otherwise resolve the old op against its own session.
								// A terminal-but-unaccounted report (missing/unknown receipt or a
								// terminal turn that did not complete) keeps its identity even across a
								// failure roll; a completed turn whose result cannot be harvested
								// cross-session still follows the documented failure-roll path.
								let heldUnresolvedStatus = false;
								try {
									const report = await this.#authoringStatus({
										sessionId: prior.sessionId,
										repo: this.#repo,
										opRef: prior.opRef,
									});
									const state = report.status?.status;
									// A roll never makes an unaccounted terminal outcome safe to replay.
									// Only an accounted failure or exact durable no-send evidence permits
									// retrying the event on the fresh session (#827/#918/#1026).
									const resolvedFailure =
										isResolvedFailure(report.status) ||
										(state === "failed" && prior.eventIds.includes(row.event_id) && this.#batchNeverSent(prior));
									heldUnresolvedStatus =
										state === "terminal_ok"
											? !completedAuthoringTurn(report.status)
											: state === "failed" && !resolvedFailure;
									if (state === "accepted" || state === "in_flight") {
										// Old turn still running: hold this dispatch, keep the pointer,
										// even after an explicit failure roll (the old session may still
										// finish this very event on a successor).
										heldUnresolvedStatus = true;
										throw new AuthoringResultUnavailableError("output_pending");
									}
									if (state === "terminal_ok") {
										// Old turn finished: would harvest, but session context differs.
										// For safety, hold instead of attempting cross-session harvest.
										throw new AuthoringResultUnavailableError("output_pending");
									} else if (resolvedFailure) {
										// A proven failure or an ended attempt permits a fresh prompt.
										eventIdsToForget.push(row.event_id);
									} else if (state === "unknown" || typeof state === "undefined") {
										// Unknown status: hold pointer for operator judgement (#742).
										// Exception: pre-send explicit failure rolls invalidate old session context and allow fresh authoring.
										// A restored roll reason starts as undefined and cannot authorize forgetting.
										const lastRoll = this.#safetyState(sessionOriginKey).lastRoll;
										const stalledRollNeedsProof =
											lastRoll === "session_busy_stalled" &&
											!this.#durableNoSendEvidenceForTurnEvent(row.event_id, prior);
										if (isExplicitFailureRoll(lastRoll) && !stalledRollNeedsProof) {
											// Explicit failure roll: old context is invalid, forget the pointer
											eventIdsToForget.push(row.event_id);
										} else {
											// Size roll, stalled roll without no-send proof, or other reasons: hold pointer
											throw new AuthoringResultUnavailableError("output_pending");
										}
									} else {
										// Other inconclusive status: hold pointer
										throw new AuthoringResultUnavailableError("output_pending");
									}
								} catch (error) {
									if (this.#promptBusyRefused(prior)) {
										eventIdsToForget.push(row.event_id);
										continue;
									}
									// A terminal-but-unaccounted report is never overridden by a failure
									// roll: a missing/unknown receipt, or a terminal turn that did not
									// complete, says nothing about whether the turn was sent or produced
									// an authoring result, so the saved identity must survive the roll
									// (#827). Exact durable no-send evidence was already checked before
									// the status read. A completed turn whose cross-session result is
									// unreadable still keeps origin/dev's failure-roll fresh-authoring path.
									if (error instanceof AuthoringResultUnavailableError && heldUnresolvedStatus) throw error;
									// Unreadable status in old session after an in-process explicit failure roll:
									// forget the pointer (#742/#738). A restored roll reason cannot authorize it,
									// and a session_busy_stalled roll holds unresolved/unreadable operations
									// unless correlated durable no-send evidence proves they were never sent.
									const lastRoll = this.#safetyState(sessionOriginKey).lastRoll;
									const stalledRollNeedsProof =
										lastRoll === "session_busy_stalled" &&
										!this.#durableNoSendEvidenceForTurnEvent(row.event_id, prior);
									if (isExplicitFailureRoll(lastRoll) && !stalledRollNeedsProof) {
										// Explicit failure roll: forget the old pointer
										eventIdsToForget.push(row.event_id);
									} else {
										// Other errors (size roll, unknown reason): hold the pointer
										if (!(error instanceof AuthoringResultUnavailableError)) {
											throw new AuthoringResultUnavailableError("output_pending");
										}
										throw error;
									}
								}
							}
						}
					}
					// Build turn with sizeRolled tracking from #738
					const savedRaw = this.#database.core.metaGet(authoringTurnKey(authoringEventIds[0] ?? ""));
					const savedTurn = savedRaw === undefined ? undefined : parseAuthoringTurnPointer(savedRaw);
					const priorManualCron = (resumeTurn ?? savedTurn)?.manualCron;
					const priorExplicitDeliver = (resumeTurn ?? savedTurn)?.explicitDeliver === true;
					// A fresh operation always asks for an explicit deliver decision. A reused
					// pre-74 operation carries its unversioned pointer forward so its harvested
					// `{eventId, note}` result keeps the base rule.
					const explicitDeliver = reusedOpRef === undefined || priorExplicitDeliver;
					const legacyHarvest = reusedOpRef !== undefined && !priorExplicitDeliver;
					const turn: AuthoringTurnPointer = {
						sessionId,
						opRef,
						eventIds: authoringEventIds,
						...(monitor.trigger.kind === "cron"
							? { manualCron: reusedOpRef === undefined || slot ? !slot : priorManualCron }
							: {}),
						...(resumeTurn?.sizeRolled || (reusedOpRef !== undefined && savedTurn?.sizeRolled)
							? { sizeRolled: true }
							: {}),
						...(explicitDeliver ? { explicitDeliver: true as const } : {}),
					};
					const pendingTurn = JSON.stringify(turn);
					authoringTurn = pendingTurn;
					this.#database.transaction((tx) => {
						for (const row of claimed) {
							const priorRaw = this.#database.core.metaGet(authoringTurnKey(row.event_id));
							const prior = priorRaw === undefined ? undefined : parseAuthoringTurnPointer(priorRaw);
							// Forget the prior pointer when same-session busy-refused OR in eventIdsToForget.
							if (
								eventIdsToForget.includes(row.event_id) ||
								(prior && prior.sessionId === sessionId && prior.opRef !== opRef)
							) {
								this.#forgetAuthoringTurn(tx, [row.event_id], priorRaw);
							}
							if (reusedOpRef === undefined && !resumeTurn) {
								recordPreAuthorDispatchProvenance(
									this.#database.core,
									monitor.monitorId,
									row.event_id,
									dispatchConfigFingerprint,
								);
							}
							this.#database.core.metaSet(authoringTurnKey(row.event_id), pendingTurn);
						}
					});
					dispatchPhase = "request";
					dispatchOperation = "request";
					dispatchOperationArgs = {
						opRef,
					};
					const requestInput = {
						sessionId,
						repo: this.#repo,
						originKey: sessionOriginKey,
						text: prompt,
						opRef,
						...(deadline !== undefined
							? { maxWaitMs: Math.max(0, deadline - now()) }
							: monitor.trigger.kind === "cron" &&
									turn.manualCron === false &&
									(resumeTurn || replayedBatch || reusedOpRef !== undefined)
								? { maxWaitMs: 0 } // Scheduled turns after slot retention are probe-only.
								: {}),
						// Bind the answer to this operation (#809): request() reads the
						// op-owned turn.result over its own relay before closing it.
						fetchWorkerOutput: true,
						...(reusedOpRef === undefined &&
						(this.#registry.get(monitor.monitorId)?.contextRollTokens !== undefined ||
							this.#safety.get(sessionOriginKey)?.pendingCompactionVerification !== undefined)
							? { sampleContext: true }
							: {}),
					};
					const requestResult = reusedOpRef === undefined ? await this.#sessionPort.request(requestInput) : undefined;
					sampledContextUsage = requestResult?.contextUsage;
					const response =
						requestResult !== undefined
							? await this.#responseFromTurn(requestResult, turn, claimed)
							: await this.#harvestAuthoringTurn(requestInput, turn, claimed, pendingTurn);
					if (boundSessionEpoch !== undefined) {
						// Successful admission is a recovery boundary: the session is not
						// stalled and any previous stalled-busy evidence is stale.
						const safety = this.#safety.get(sessionOriginKey);
						if (safety) safety.stalledBusyEvidence = undefined;
						this.#persistStalledBusyEvidence(sessionOriginKey, undefined);
					}
					protocolResponseByteLength = Buffer.byteLength(response, "utf8");
					dispatchPhase = "validate";
					// The authoring turn is now part of the session transcript whatever its
					// content, so it is counted here rather than after the response is
					// validated. The count is OBSERVATIONAL: it is reported, and it never
					// rolls a session on its own. Native compaction owns context bounds;
					// an owner may separately opt in to a context-size roll.
					if (boundSessionEpoch !== undefined) {
						const answeredEpoch = boundSessionEpoch;
						const turns = this.#database.transaction((tx) => {
							const turns = this.#database.bindings.incrementTurnCount(
								tx,
								sessionOriginKey,
								JSON.stringify(sessionOrigin),
							);
							const handoffKey = monitorRollHandoffKey(sessionOriginKey);
							const handoffEpoch = parseRollHandoff(this.#database.core.metaGet(handoffKey));
							if (
								response.trim() &&
								this.#database.bindings.getSessionRecord(sessionOriginKey)?.epoch === answeredEpoch &&
								handoffEpoch !== undefined &&
								handoffEpoch <= answeredEpoch
							)
								this.#database.core.metaDelete(handoffKey);
							return turns;
						});
						const safety = this.#safetyState(sessionOriginKey);
						safety.turns = turns;
						if (this.#database.bindings.getSessionRecord(sessionOriginKey)?.epoch === boundSessionEpoch)
							safety.priorRunBusyFailures = 0;
					}
					// A non-empty answer is proof the session still has usable context, so
					// it clears the context-failure streak. A malformed answer is still an
					// answer: it is not evidence of context exhaustion. An empty answer
					// does not clear the context-failure streak here and never samples
					// context or arms a size roll; it fails after the lease fence below.
					const responseLeaseOwned =
						boundSessionEpoch !== undefined &&
						response.trim().length > 0 &&
						claimed.every((row) => this.#database.monitors.eventLiveLeaseOwner(row.event_id, this.#now()) === leaseId);
					if (responseLeaseOwned && boundSessionEpoch !== undefined) {
						const safety = this.#safetyState(sessionOriginKey);
						// The runtime accepted and finished a turn, so it is not stalled.
						safety.busyFailures = 0;
						const currentAnswer =
							this.#database.bindings.getSessionRecord(sessionOriginKey)?.epoch === boundSessionEpoch;
						let verification: PendingCompactionSampleResult | undefined;
						if (currentAnswer) {
							const pending = safety.pendingCompactionVerification;
							if (
								pending !== undefined &&
								(pending.sessionId !== boundSessionId || pending.epoch !== boundSessionEpoch)
							)
								safety.pendingCompactionVerification = undefined;
						}
						// Sampled inside request(); #responseFromTurn reads the op-owned
						// turn.result and does not carry context data.
						const contextUsage = sampledContextUsage;
						if (contextUsage !== undefined && currentAnswer) {
							safety.lastContextTokens = contextUsage.tokens;
							verification = this.#resolvePendingCompactionSample(
								safety,
								contextUsage,
								sessionOriginKey,
								boundSessionId,
								boundSessionEpoch,
							);
							const currentMonitor = this.#registry.get(monitor.monitorId);
							const contextRollTokens = currentMonitor?.contextRollTokens;
							if (contextRollTokens !== undefined && !safety.pendingRoll && contextUsage.tokens >= contextRollTokens) {
								this.#database.transaction(() =>
									this.#database.core.metaSet(
										monitorContextBudgetArmKey(sessionOriginKey),
										JSON.stringify({ epoch: boundSessionEpoch, tokens: contextUsage.tokens }),
									),
								);
								safety.pendingRoll = "context_budget";
								console.error(
									`monitor session safety net armed for ${sessionOriginKey} (monitor ${monitor.monitorId}): reason=context_budget context_tokens=${contextUsage.tokens}/${contextRollTokens} turns=${safety.turns}`,
								);
							} else if (currentMonitor && safety.pendingRoll === "context_budget") {
								this.#database.transaction(() =>
									this.#database.core.metaSet(
										monitorContextBudgetArmKey(sessionOriginKey),
										JSON.stringify({ epoch: boundSessionEpoch, tokens: contextUsage.tokens }),
									),
								);
							}
						}
						if (verification === "noop") {
							// A disproved compaction is a reason the existing failure streak
							// may roll, not a fresh failure: never increment the streak.
							const reason = decideSessionRoll({
								consecutiveContextFailures: safety.contextFailures,
								threshold: this.#contextFailureRollThreshold,
								nativeCompaction: "failed",
							});
							if (
								reason &&
								(!safety.pendingRoll || safety.pendingRoll === "context_budget") &&
								this.#registry.get(monitor.monitorId)
							) {
								safety.pendingRoll = reason;
								console.warn(
									`monitor session safety net armed for ${sessionOriginKey} (monitor ${monitor.monitorId}): reason=${reason} context_failures=${safety.contextFailures}/${this.#contextFailureRollThreshold} native_compaction=noop turns=${safety.turns}`,
								);
							}
							// Keep the streak across the verifying sample. If it was below the
							// threshold it still counts toward a later context failure.
						} else if (currentAnswer && safety.pendingCompactionVerification === undefined) {
							safety.contextFailures = 0;
						}
					}
					// Lease fencing: after an await, this attempt may no longer own the
					// claim (expired + stolen). Every write below is conditional on the
					// live lease; a stale attempt's completion becomes a no-op.
					// Every stage write carries its live-lease check in the same UPDATE, so
					// a stolen lease cannot be exploited (TOCTOU-free). `fenced` = rows
					// whose write landed.
					// The whole batch fences in ONE transaction. Per-row transactions let a
					// crash mid-batch commit the fence for some events but not others; recovery
					// then sees a pointer that no longer covers the batch, rejects it, and
					// re-authors work that already ran (duplicate monitor side effects).
					// The authoring pointer stays durable until the response has been
					// classified: if the process dies after this fence but before a protocol
					// failure is settled, recovery reuses the completed turn instead of
					// issuing a fresh request after committed side effects. A stale attempt
					// that loses the fenced transition is not included, so it can never erase
					// a successor's reused pointer (#743).
					const fenced = this.#database.transaction((tx) =>
						claimed.filter((row) =>
							this.#database.monitors.eventFencedUpdate(tx, row.event_id, leaseId, "dispatched", batchId),
						),
					);
					if (!fenced.length) return;
					// An empty answer carries no authoring result, so retire the pointer for
					// rows this attempt still owns before throwing; otherwise recovery would
					// re-harvest the same empty answer on every attempt (#743).
					if (!response.trim()) {
						this.#database.transaction((tx) =>
							this.#forgetAuthoringTurn(
								tx,
								fenced.map((row) => row.event_id),
								authoringTurn,
							),
						);
						throw new Error("authoring response is empty");
					}
					for (const row of fenced) this.#emitStage(row, "dispatched");
					protocolValidationActive = true;
					if (Buffer.byteLength(response, "utf8") > MONITOR_AUTHORING_RESULT_MAX_BYTES)
						throw new Error(`authoring response exceeds ${MONITOR_AUTHORING_RESULT_MAX_BYTES} UTF-8 bytes`);
					const authored = parseAuthoredArray(response) as Array<{
						eventId?: unknown;
						note?: unknown;
						deliver?: unknown;
						factKey?: unknown;
						revision?: unknown;
					}>;
					const facts = new Map<string, { factKey: string; revision: string }>();
					const invalidEntryErrors = new Map<string, Error>();
					protocolResponseEntryCount = authored.length;
					if (!Array.isArray(authored)) throw new Error("authoring response is not an array");
					// Strict response contract: exactly one entry per claimed event — a
					// partial/missing/duplicate/extra response is a whole-response failure.
					// Entry-level semantic contradictions are collected separately below so
					// one bad entry fails only its own event instead of every sibling.
					const claimedIds = new Set(claimed.map((row) => row.event_id));
					const seenIds = new Set<string>();
					for (const entry of authored) {
						if (entry === null || typeof entry !== "object" || typeof entry.eventId !== "string")
							throw new Error("authoring response entry missing eventId or note");
					}
					for (const entry of authored) {
						const eventId = entry.eventId as string;
						if (!claimedIds.has(eventId)) {
							throw new Error(`authoring response contains unknown event ${eventId}`);
						}
						if (seenIds.has(eventId)) {
							throw new Error(`authoring response duplicates event ${eventId}`);
						}
						seenIds.add(eventId);
					}
					for (const id of claimedIds) {
						if (!seenIds.has(id)) throw new Error(`authoring response omits event ${id}`);
					}
					for (const entry of authored) {
						const eventId = entry.eventId as string;
						if (typeof entry.note !== "string") {
							invalidEntryErrors.set(eventId, new Error("authoring response entry missing eventId or note"));
							continue;
						}
						if (legacyHarvest) {
							// A pre-74 operation never carried `deliver`; ignore any extra property
							// in its harvested answer and keep the exact base note/silence rule.
							entry.deliver = entry.note.trim() !== "" && !isSilentOutput(entry.note);
						} else {
							if (typeof entry.deliver !== "boolean") {
								invalidEntryErrors.set(eventId, new Error("authoring response entry missing boolean deliver"));
								continue;
							}
							if (entry.note.trim() === "") {
								invalidEntryErrors.set(
									eventId,
									new Error(
										`authoring response entry missing non-empty note for deliver ${entry.deliver ? "true" : "false"}`,
									),
								);
								continue;
							}
							if (hasAuthoringSilenceMarker(entry.note)) {
								invalidEntryErrors.set(
									eventId,
									new Error(
										`authoring response entry is invalid: deliver ${entry.deliver ? "true" : "false"} with a silence marker note`,
									),
								);
								continue;
							}
						}
						if (monitor.changeOnlyPolicy && (entry.factKey !== undefined || entry.revision !== undefined)) {
							const { factKey, revision } = entry;
							if (typeof factKey !== "string" || !/^[\p{L}\p{N}\-._:/@+]{1,1024}$/u.test(factKey)) {
								invalidEntryErrors.set(eventId, new Error("authoring response factKey is invalid"));
								continue;
							}
							if (typeof revision !== "string" || !/^[\p{L}\p{N}\-._@+]{1,512}$/u.test(revision)) {
								invalidEntryErrors.set(eventId, new Error("authoring response revision is invalid"));
								continue;
							}
							facts.set(eventId, { factKey, revision });
						}
					}
					protocolValidationActive = false;
					const successfullyAuthoredIds = new Set<string>();
					for (const entry of authored)
						if (
							typeof entry.eventId === "string" &&
							fenced.some((row) => row.event_id === entry.eventId) &&
							typeof entry.note === "string" &&
							typeof entry.deliver === "boolean" &&
							!invalidEntryErrors.has(entry.eventId)
						) {
							const row = this.#database.monitors.eventGet(entry.eventId);
							if (!row) continue;
							const intentId = `monitor-event-intent:${entry.eventId}`;
							const reportable = Boolean(
								entry.deliver && monitor.reportTo && this.#isReportableResult(monitor, row, entry.note, entry.deliver),
							);
							const fact = facts.get(entry.eventId);
							let reportInserted = false;
							const authoredOk = this.#database.transaction((tx) => {
								const authored = this.#database.monitors.authorFenced(
									tx,
									entry.eventId as string,
									leaseId,
									entry.note as string,
									entry.deliver as boolean,
									Date.now(),
									fact,
									reusedOpRef === undefined && !resumeTurn ? dispatchConfigFingerprint : undefined,
								);
								if (!authored) return false;
								if (!this.#database.memory.get(intentId))
									this.#database.memory.createIntent(tx, {
										id: intentId,
										kind: "monitor-event",
										payloadJson: JSON.stringify({
											kind: "monitor-event",
											identity: `monitor-event:${entry.eventId}`,
											originRefJson: JSON.stringify(eventTypeOrigin(row.event_type)),
											userText: `Monitor event ${entry.eventId}: ${row.event_type}`,
											replyText: entry.note,
											deliver: entry.deliver,
										}),
									});
								if (reportable) reportInserted = this.#enqueueMonitorReport(tx, monitor, row, entry.note as string);
								return true;
							});
							if (!authoredOk) {
								// Persistence was rejected: a stored answer this attempt never produced
								// already holds the row (the owning dispatch failed and the row
								// regressed before this reclaim). Nothing of this fresh response is
								// delivered or reported. Under the lease this attempt still holds,
								// route the row through #author stored-answer recovery: it repairs
								// the stage, restores the memory intent from the STORED answer, and
								// re-enqueues it via the deterministic monitor-report:<eventId> id.
								const storedNote = this.#database.monitors.authoredOutput(entry.eventId);
								if (storedNote !== undefined) {
									// Recovery can commit its own delivery turn before a callback throws.
									// The fresh batch must no longer fail this row under its batch id.
									recovered.add(entry.eventId);
									this.#author(
										entry.eventId,
										storedNote,
										this.#database.monitors.authoredDeliver(entry.eventId) === true,
										row,
									);
								}
								continue;
							}
							successfullyAuthoredIds.add(entry.eventId);
							// Wake the closure queue so the atomically admitted intent is
							// processed in the same run (no restart needed).
							this.#memory.enqueueExistingId(intentId);
							if (reportInserted && monitor.reportTo) this.#notifyMonitorReport(monitor.reportTo);
							if (!entry.deliver)
								console.info(
									`monitor note suppressed event=${entry.eventId} monitor=${monitor.monitorId} reason=silent`,
								);
							this.#emit({
								eventId: entry.eventId,
								monitorId: monitor.monitorId,
								eventType: row.event_type,
								firedAt: row.fired_at,
								stage: entry.deliver ? "authored" : "authored_no_delivery",
							});
						}
					// Semantic entry errors fail only their own event through the same lease-fenced
					// protocol-failure settlement path as a whole invalid response; valid siblings
					// above are persisted and continue to delivery.
					if (invalidEntryErrors.size > 0) {
						const invalidRows = fenced.filter((row) => invalidEntryErrors.has(row.event_id));
						const firstInvalidError = invalidEntryErrors.values().next().value as Error;
						const committedFiles = await findCommittedMonitorEventFiles(
							this.#repo,
							invalidRows.map((row) => row.event_id),
						);
						let transitionedFailure = false;
						let committedAny = false;
						let scanIncompleteAny = false;
						let unverifiedAny = false;
						this.#database.transaction((tx) => {
							for (const row of invalidRows) {
								const rowError = invalidEntryErrors.get(row.event_id) as Error;
								const eventFile = committedFiles.matches.get(row.event_id);
								const outcome: MonitorEventSettlement["outcome"] = eventFile
									? "committed_envelope_unreadable"
									: committedFiles.complete
										? "side_effects_unverified"
										: "side_effect_scan_incomplete";
								const protocolReason = classifyProtocolFailure(rowError);
								const settlement: MonitorEventSettlement = {
									outcome,
									committed: eventFile !== undefined,
									idempotencyKey: `monitor-event:${row.event_id}`,
									...(eventFile ? { eventFile } : {}),
									protocolReason,
									detectedAt: new Date().toISOString(),
								};
								const committed = settlement.committed === true;
								const scanIncomplete = settlement.outcome === "side_effect_scan_incomplete";
								const unverified = !committed && !scanIncomplete;
								const rowCode: DispatchFailureCode = committed
									? "authoring_response_invalid_committed"
									: scanIncomplete
										? "authoring_response_invalid_scan_incomplete"
										: "authoring_response_invalid_side_effects_unverified";
								const failed = this.#database.monitors.eventFencedFail(
									tx,
									row.event_id,
									leaseId,
									batchId,
									rowCode,
									`dispatch phase failed (${rowCode}): ${failureDetail(rowError)}${committed ? ` committed_side_effects eventFile=${settlement.eventFile} idempotencyKey=${settlement.idempotencyKey}` : ""}${scanIncomplete ? ` side_effect_scan_incomplete idempotencyKey=${settlement.idempotencyKey}` : ""}${unverified ? ` side_effects_unverified (the events-axis scan cannot prove another axis is clean) idempotencyKey=${settlement.idempotencyKey}` : ""} ${JSON.stringify(
										{
											phase: dispatchPhase,
											operation: dispatchOperation,
											operation_args: dispatchOperationArgs,
											sessionId: boundSessionId ?? null,
											origin: sessionOriginKey,
											attempt: row.dispatch_attempts + 1,
											...(committed
												? {
														committed_side_effects: true,
														event_file: settlement.eventFile,
														idempotency_key: settlement.idempotencyKey,
													}
												: {}),
											...(scanIncomplete
												? { side_effect_scan_incomplete: true, idempotency_key: settlement.idempotencyKey }
												: {}),
											...(unverified
												? { side_effects_unverified: true, idempotency_key: settlement.idempotencyKey }
												: {}),
										},
									)}`,
									now(),
									true,
									{
										protocolFailure: {
											reason: protocolReason,
											responseByteLength: protocolResponseByteLength ?? Buffer.byteLength(response, "utf8"),
											responseEntryCount: protocolResponseEntryCount,
										},
										sessionId: boundSessionId,
										opRef,
									},
								);
								if (failed) {
									this.#database.monitors.eventSettlementSet(row.event_id, settlement);
									this.#forgetAuthoringTurn(tx, [row.event_id], authoringTurn);
									if (committed) committedAny = true;
									if (scanIncomplete) scanIncompleteAny = true;
									if (unverified) unverifiedAny = true;
									transitionedFailure = true;
									this.#emitStage(row, "failed_no_retry");
								}
							}
						});
						const reportedCode: DispatchFailureCode = committedAny
							? "authoring_response_invalid_committed"
							: scanIncompleteAny
								? "authoring_response_invalid_scan_incomplete"
								: unverifiedAny
									? "authoring_response_invalid_side_effects_unverified"
									: "authoring_response_invalid";
						if (transitionedFailure && !readinessFailure) {
							readinessFailure = {
								code: reportedCode,
								detail: `monitor dispatch failed during ${dispatchPhase}`,
							};
						}
						console.error(
							`monitor dispatch failed (${reportedCode}): events ${invalidRows.map((row) => row.event_id).join(",")}`,
						);
						this.deliveryExpired(invalidRows.map((row) => row.event_id));
						await this.#recordAuthoringFailure({
							sessionOriginKey,
							failureClass: "protocol",
							error: firstInvalidError,
							sessionId: boundSessionId,
							boundEpoch: boundSessionEpoch,
							replayed: replayedBatch,
							monitor,
						});
					}
					// The response is validated and every fenced row has persisted output (or
					// was recovered from stored output), so the saved operation is no longer
					// needed for recovery. Retiring it here, after the authoring writes rather
					// than before validation, keeps a crash from re-authoring completed work.
					this.#database.transaction((tx) =>
						this.#forgetAuthoringTurn(
							tx,
							fenced.map((row) => row.event_id),
							authoringTurn,
						),
					);
					dispatchPhase = "delivery";
					// Resolve the external publication target based on the monitor's publication mode.
					// publication: "none" -> no external delivery (but internal reportTo still fires)
					// publication: "owner" -> deliver to the configured owner target when one exists
					// publication: "target" -> deliver to the explicitly named channel target
					// Legacy monitors without publication migrate deterministically:
					// channelTarget present -> { kind: "target" }, channelTarget null -> { kind: "owner" }
					const target = resolvePublicationTarget(monitor, this.#ownerTarget);
					if (!target) {
						let noDeliveryRecorded = false;
						const settledNoDelivery: string[] = [];
						for (const row of fenced) {
							if (!successfullyAuthoredIds.has(row.event_id)) {
								// Skip rows whose persistence was rejected: they were not authored by this dispatch
								continue;
							}
							if (this.#database.monitors.authoredOutput(row.event_id) === undefined) continue;
							if (this.#database.monitors.authoredDeliver(row.event_id) !== true) {
								// deliver:false already settled at authored_no_delivery with its stored decision.
								noDeliveryRecorded = true;
								settledNoDelivery.push(row.event_id);
								continue;
							}
							const updated = this.#database.transaction((tx) =>
								this.#database.monitors.eventFencedUpdate(tx, row.event_id, leaseId, "authored_no_delivery", batchId),
							);
							if (updated) {
								noDeliveryRecorded = true;
								settledNoDelivery.push(row.event_id);
								this.#emitStage(row, "authored_no_delivery");
							}
						}
						if (noDeliveryRecorded) {
							if (!readinessFailure) {
								this.#recordReadinessSuccess(sessionOriginKey);
								// Issue #4: clear escalation state on successful targetless dispatch
								this.#clearConsecutiveFailedEventCount(sessionOriginKey, monitor.monitorId);
							}
							this.deliveryExpired(settledNoDelivery);
						}
						return;
					}
					// Fenced delivery admission: the ledger insert is conditional on every
					// fenced event still holding its lease (same transaction). A stale
					// attempt therefore cannot emit a second delivery.
					const deliveryId = crypto.randomUUID();
					// Honor the persisted deliver decision PER ENTRY BEFORE joining: a deliver:false
					// entry in a batch must not leak, and a deliver:true entry must not be
					// swallowed by a neighbour's decision. Only process entries whose
					// persistence was accepted.
					const authoredEntries = authored.filter(
						(entry): entry is { eventId: string; note: string; deliver: boolean } =>
							typeof entry.eventId === "string" &&
							typeof entry.note === "string" &&
							typeof entry.deliver === "boolean" &&
							successfullyAuthoredIds.has(entry.eventId) &&
							fenced.some((row) => row.event_id === entry.eventId) &&
							this.#database.monitors.authoredDeliver(entry.eventId) === entry.deliver,
					);
					const deliveryEntries = authoredEntries.filter((entry) => entry.deliver);
					const noDeliveryEntries = authoredEntries.filter((entry) => !entry.deliver);
					const noDeliveryRecorded = noDeliveryEntries.length > 0;
					const settledSilent: string[] = noDeliveryEntries.map((entry) => entry.eventId);
					const validDeliveryEntries: Array<{ eventId: string; note: string }> = [];
					const contractFailures = new Map<number | null, [MonitorEventDbRow, ...MonitorEventDbRow[]]>();
					for (const entry of deliveryEntries) {
						const eventRow = fenced.find((row) => row.event_id === entry.eventId);
						const isEcho = eventRow ? this.#isContractEcho(monitor, eventRow, entry.note) : false;
						if (!isEcho) {
							validDeliveryEntries.push(entry);
							continue;
						}
						const updated = this.#database.transaction((tx) =>
							this.#database.monitors.eventFencedContractUnmet(
								tx,
								entry.eventId,
								leaseId,
								batchId,
								ECHO_FAILURE_CODE,
								ECHO_FAILURE_DETAIL,
								this.#now(),
							),
						);
						if (updated) {
							readinessFailure ??= {
								code: ECHO_FAILURE_CODE,
								detail: "monitor authoring result echoed its contract",
							};
							if (eventRow) {
								this.#emitStage(eventRow, "contract_unmet");
								const group = contractFailures.get(eventRow.escalation_epoch);
								if (group) group.push(eventRow);
								else contractFailures.set(eventRow.escalation_epoch, [eventRow]);
							}
						}
					}
					// Deliver only deliver:true notes that contain information beyond the contract.
					if (validDeliveryEntries.length > 0) {
						const origin = target.origin;
						const audience = originKey(origin);
						const suppressed = new Set<string>();
						const preparedAt = this.#now();
						const payload = this.#database.transaction((tx) => {
							for (const { event_id: eventId } of fenced) {
								this.#database.core.assertNotQuarantined("monitor", eventId);
								if (this.#database.monitors.eventLiveLeaseOwner(eventId, preparedAt) !== leaseId) return;
							}
							const safeNotes: string[] = [];
							for (const { eventId, note } of validDeliveryEntries) {
								const fact = facts.get(eventId);
								if (
									!fact ||
									this.#database.outbox.reserveMonitorFact(
										tx,
										deliveryId,
										monitor.monitorId,
										audience,
										fact.factKey,
										fact.revision,
									)
								) {
									safeNotes.push(note);
								} else if (
									this.#database.monitors.eventFencedUpdate(tx, eventId, leaseId, "authored_no_delivery", batchId)
								) {
									suppressed.add(eventId);
								}
							}
							if (!safeNotes.length) return;
							const message = monitorDelivery(target, origin, batchId, deliveryId, safeNotes.join("\n"));
							const admitted = this.#database.outbox.enqueue(
								tx,
								{
									deliveryId,
									turnId: batchId,
									originKey: audience,
									payloadJson: JSON.stringify(message),
								},
								preparedAt,
							);
							if (!admitted) throw new Error("monitor delivery already exists");
							return message;
						});
						for (const row of fenced) if (suppressed.has(row.event_id)) this.#emitStage(row, "authored_no_delivery");
						for (const eventId of suppressed) settledSilent.push(eventId);
						if (payload) {
							this.#delivery.markInflight(deliveryId);
							// Push to live adapters NOW: without this the note sat in the ledger
							// until the next adapter reconnect flushed redeliveries (live finding:
							// owner-DM canonicalize note stuck inflight for minutes).
							this.#deliver?.(payload);
						} else if (suppressed.size && !readinessFailure) this.#recordReadinessSuccess(sessionOriginKey);
					} else if (noDeliveryRecorded && !readinessFailure) this.#recordReadinessSuccess(sessionOriginKey);
					// Issue #4: contract_unmet outcomes on success path must also feed failure-streak check
					// After a successful dispatch (even mixed with contract_unmet), clear escalation marker
					// as the successful outcome creates a recovery boundary (issue #780, Codex P2 #3)
					if (validDeliveryEntries.length > 0) {
						// Success creates a recovery boundary, so clear the escalation marker
						this.#clearConsecutiveFailedEventCount(sessionOriginKey, monitor.monitorId);
					}
					if (contractFailures.size > 0) {
						for (const rows of contractFailures.values()) {
							if (!this.#trackTerminalFailure(rows[0])) continue;
							for (const row of rows) this.#database.monitors.clearExpiredEscalation(row.event_id);
						}
					} else if (validDeliveryEntries.length === 0) {
						// Dispatch succeeded with no failures and no contract_unmet: clear the failed event streak (issue #780)
						this.#clearConsecutiveFailedEventCount(sessionOriginKey, monitor.monitorId);
					}
					if (settledSilent.length > 0) this.deliveryExpired(settledSilent);
				} catch (error) {
					// Public-safe structured evidence only: a stable phase code and event ids.
					// The raw error body can carry secrets and is never persisted or logged.
					const failureClass: AuthoringFailureClass = protocolValidationActive
						? "protocol"
						: error instanceof LastAssistantUnreadableError ||
								error instanceof AuthoringResultUnavailableError ||
								error instanceof TranscriptIncompleteError ||
								sessionRequestStep(error) === "last_assistant" ||
								(isRelayTransportFailure(error) && sessionRequestStep(error) === undefined)
							? "executor"
							: classifyAuthoringFailure(error);
					const protocolFailure =
						protocolValidationActive && failureClass === "protocol" && protocolResponseByteLength !== undefined
							? {
									protocolFailure: {
										reason: classifyProtocolFailure(error),
										responseByteLength: protocolResponseByteLength,
										responseEntryCount: protocolResponseEntryCount,
									},
								}
							: undefined;
					const code: DispatchFailureCode = failureCode(error, failureClass, dispatchPhase);
					const stalledProtectedUntil =
						error instanceof SessionBusyStalledError && leased.length === 1 && leased[0]
							? this.#stalledBusyProtectedUntil(leased[0], leased.length)
							: undefined;
					const cliDiagnostic = cliFailureDiagnostic(error);
					const terminalRebind = terminalRebindCause(error);
					const terminalSessionCurrent =
						boundSessionEpoch !== undefined &&
						boundSessionEpoch === (this.#database.bindings.getSessionRecord(sessionOriginKey)?.epoch ?? 0);
					const terminalReport = error instanceof SessionTerminalError ? error.status.status : undefined;
					const terminalAccountedFailure = terminalReport !== undefined && isResolvedFailure(terminalReport);
					const safety = this.#safetyState(sessionOriginKey);
					const armTerminalRebind =
						terminalRebind !== undefined &&
						terminalSessionCurrent &&
						boundSessionId !== undefined &&
						boundSessionEpoch !== undefined &&
						(!safety.pendingRoll || safety.pendingRoll === "context_budget");
					const terminalForget = new Map<string, string>();
					if (terminalRebind && terminalSessionCurrent && boundSessionId && opRef) {
						for (const row of leased) {
							if (recovered.has(row.event_id)) continue;
							const savedRaw = this.#database.core.metaGet(authoringTurnKey(row.event_id));
							const saved = savedRaw === undefined ? undefined : parseAuthoringTurnPointer(savedRaw);
							if (savedRaw === undefined || saved?.sessionId !== boundSessionId || saved.opRef !== opRef) continue;
							// The roll replaces a condemned session, but only proof that this
							// operation ended accounted (or was never sent) makes its identity
							// safe to forget. Cancellation and unaccounted terminal outcomes
							// may already have produced external effects (#827/#918/#1026).
							if (terminalAccountedFailure || this.#promptBusyRefused(saved) || this.#batchNeverSent(saved))
								terminalForget.set(row.event_id, savedRaw);
						}
					}
					const settlements = new Map<string, MonitorEventSettlement>();
					if (protocolFailure) {
						const committedFiles = await findCommittedMonitorEventFiles(
							this.#repo,
							leased.filter((row) => !recovered.has(row.event_id)).map((row) => row.event_id),
						);
						for (const row of leased) {
							if (recovered.has(row.event_id)) continue;
							const eventFile = committedFiles.matches.get(row.event_id);
							// A clean events-axis scan is not proof that the turn wrote nothing: the
							// authoring prompt directs tool work first, and a write to another axis
							// (tasks, ops) would be missed here. Only an event file proves a commit;
							// everything else stays held until an operator resolves it.
							const outcome: MonitorEventSettlement["outcome"] = eventFile
								? "committed_envelope_unreadable"
								: committedFiles.complete
									? "side_effects_unverified"
									: "side_effect_scan_incomplete";
							settlements.set(row.event_id, {
								outcome,
								committed: eventFile !== undefined,
								idempotencyKey: `monitor-event:${row.event_id}`,
								...(eventFile ? { eventFile } : {}),
								protocolReason: protocolFailure.protocolFailure.reason,
								detectedAt: new Date().toISOString(),
							});
						}
					}
					let transitionedFailure = false;
					let committedAny = false;
					let scanIncompleteAny = false;
					let unverifiedAny = false;
					this.#database.transaction((tx) => {
						for (const row of leased) {
							if (recovered.has(row.event_id)) continue;
							const bindAttempt = dispatchPhase === "bind" ? bindAttemptCounts?.get(row.event_id) : undefined;
							const dispatchAttempt = row.dispatch_attempts + 1;
							const attempt = bindAttempt ?? dispatchAttempt;
							const settlement = settlements.get(row.event_id);
							const committed = settlement?.committed === true;
							const scanIncomplete = settlement?.outcome === "side_effect_scan_incomplete";
							const unverified = settlement !== undefined && !committed && !scanIncomplete;
							// Every protocol-invalid response is held: an events-axis scan covers one
							// tool surface, so none of these outcomes authorizes replay.
							const held = settlement !== undefined;
							const rowCode: DispatchFailureCode = committed
								? "authoring_response_invalid_committed"
								: scanIncomplete
									? "authoring_response_invalid_scan_incomplete"
									: unverified
										? "authoring_response_invalid_side_effects_unverified"
										: code;
							const failed = this.#database.monitors.eventFencedFail(
								tx,
								row.event_id,
								leaseId,
								batchId,
								rowCode,
								`dispatch phase failed (${rowCode}): ${failureDetail(error)}${committed && settlement ? ` committed_side_effects eventFile=${settlement.eventFile} idempotencyKey=${settlement.idempotencyKey}` : ""}${scanIncomplete && settlement ? ` side_effect_scan_incomplete idempotencyKey=${settlement.idempotencyKey}` : ""}${unverified && settlement ? ` side_effects_unverified (the events-axis scan cannot prove another axis is clean) idempotencyKey=${settlement.idempotencyKey}` : ""} ${JSON.stringify(
									{
										phase: dispatchPhase,
										...cliDiagnostic,
										operation: cliDiagnostic.operation ?? dispatchOperation,
										...(cliDiagnostic.operation && cliDiagnostic.operation !== dispatchOperation
											? { dispatch_operation: dispatchOperation }
											: {}),
										...(Object.keys(cliDiagnostic).length === 0 ? { operation_args: dispatchOperationArgs } : {}),
										sessionId: boundSessionId ?? null,
										origin: sessionOriginKey,
										attempt,
										...(dispatchPhase === "bind" ? { dispatch_attempt: dispatchAttempt } : {}),
										...(committed && settlement
											? {
													committed_side_effects: true,
													event_file: settlement.eventFile,
													idempotency_key: settlement.idempotencyKey,
												}
											: {}),
										...(scanIncomplete && settlement
											? { side_effect_scan_incomplete: true, idempotency_key: settlement.idempotencyKey }
											: {}),
										...(unverified && settlement
											? { side_effects_unverified: true, idempotency_key: settlement.idempotencyKey }
											: {}),
									},
								)}`,
								now(),
								held,
								{
									...(protocolFailure ?? {}),
									sessionId: boundSessionId,
									opRef,
								},
							);
							if (failed) {
								// The session was busy with other work and nothing was sent, so the
								// single scheduled slot keeps its retry budget until the next one is
								// due. After that the budget applies again (and replacement needs
								// unchanged progress evidence through that protected window). Manual
								// events, shared batches and operator resets keep the ordinary rules.
								if (stalledProtectedUntil !== undefined && now() < stalledProtectedUntil) {
									this.#database.monitors.eventRefundAttempt(tx, row.event_id);
								}
								// The settlement write and pointer retirement share this transaction:
								// recovery never sees one without the other.
								if (settlement) {
									this.#database.monitors.eventSettlementSet(row.event_id, settlement);
									this.#forgetAuthoringTurn(tx, [row.event_id], authoringTurn);
								}
								if (committed) committedAny = true;
								if (scanIncomplete) scanIncompleteAny = true;
								if (unverified) unverifiedAny = true;
								transitionedFailure = true;
								this.#emitStage(row, held ? "failed_no_retry" : "failed");
								const savedRaw = terminalForget.get(row.event_id);
								if (savedRaw !== undefined) this.#forgetAuthoringTurn(tx, [row.event_id], savedRaw);
							}
						}
						if (armTerminalRebind && boundSessionId !== undefined && boundSessionEpoch !== undefined)
							this.#database.core.metaSet(
								monitorTerminalRebindArmKey(sessionOriginKey),
								JSON.stringify({
									retiredSessionId: boundSessionId,
									epoch: boundSessionEpoch,
									reason: "session_terminal_rebindable",
								}),
							);
					});
					const reportedCode: DispatchFailureCode = committedAny
						? "authoring_response_invalid_committed"
						: scanIncompleteAny
							? "authoring_response_invalid_scan_incomplete"
							: unverifiedAny
								? "authoring_response_invalid_side_effects_unverified"
								: code;
					// Track consecutive first-attempt bind failures per monitor origin (#748)
					if (
						transitionedFailure &&
						reportedCode === "session_bind_failed" &&
						claimed.some((row) => bindAttemptCounts?.get(row.event_id) === 1) &&
						!firstAttemptBindFailureRecorded
					)
						recordFirstAttemptBindFailure();
					if (transitionedFailure && !readinessFailure)
						readinessFailure = { code: reportedCode, detail: `monitor dispatch failed during ${dispatchPhase}` };
					flushReadinessFailure();
					console.error(
						`monitor dispatch failed (${reportedCode}): events ${claimed.map((row) => row.event_id).join(",")}`,
					);
					const failureLeaseOwned = () =>
						claimed.length > 0 &&
						claimed.every((row) => this.#database.monitors.eventLiveLeaseOwner(row.event_id, this.#now()) === leaseId);
					if (failureLeaseOwned())
						await this.#recordAuthoringFailure({
							sessionOriginKey,
							failureClass,
							// Passed for PURE classification only (executor sub-kind). The message
							// is never logged or persisted from here.
							error,
							sessionId: boundSessionId,
							boundEpoch: boundSessionEpoch,
							replayed: replayedBatch,
							monitor,
							stalledProtectedUntil,
							contextUsage: sampledContextUsage,
							leaseOwned: failureLeaseOwned,
						});
				} finally {
					clearTimeout(periodAlarm);
					flushReadinessFailure();
					stopHeartbeat();
					for (const row of leased) this.#claims.delete(row.event_id);
					// Release the leases this attempt holds. Lease-guarded: if this attempt
					// expired and another process stole the claim, this release is a no-op,
					// and a stale attempt's completion can never overwrite the newer claim.
					this.#database.transaction((tx) => {
						for (const row of leased) this.#database.monitors.eventReleaseLease(tx, row.event_id, leaseId);
					});
				}
			});
		} finally {
			// Any error before the session cleanup scope owns the lease (claim-time
			// recovery callback, setup check) must still release every batch lease.
			releaseOwnedLeases();
		}
	}
	/**
	 * Report a rejected fire-and-forget dispatch without allowing the gateway's
	 * unhandled-rejection handler to exit. Lease cleanup and durable output were
	 * already handled inside #dispatchBatch.
	 */
	#reportBackgroundDispatchFailure(error: unknown): void {
		console.error(`monitor background dispatch rejected: ${sanitizeDiagnosticDetail(failureDetail(error), 200)}`);
	}
	/**
	 * The fresh authoring turn's own response text. The response is read from the
	 * operation's own `turn.result` via opRef, binding the selection to this
	 * specific operation (#809). A late `[SILENT]` from an async-result wake-up
	 * appended to the session's transcript can never become the monitor's answer,
	 * and a prior event's response can never be mistaken for this operation's.
	 * A failed or unreadable operation-scoped read is a durable failure that keeps
	 * the authoring pointer for retry: the failure is logged with its sanitized
	 * detail, and the retry re-attempts the same read path rather than falling
	 * back to a heuristic that cannot prove the row belongs to this operation.
	 */
	async #responseFromTurn(
		requestResult: SessionRequestResult,
		turn: AuthoringTurnPointer,
		rows: readonly MonitorEventDbRow[],
	): Promise<string> {
		// Only a proven relay result can bypass the same opRef-scoped read used
		// for saved turns. Never substitute the session's last assistant (#809).
		if (requestResult.workerOutput?.status === "proven") return requestResult.workerOutput.text;
		const output = await this.#readAuthoringResult(turn, rows, requestResult.status);
		if (output.status === "proven") return output.text;
		console.error(
			`monitor response unavailable for turn ${turn.opRef} session=${turn.sessionId} (${output.code}); the authoring op's own result is recovered on retry`,
		);
		throw new AuthoringResultUnavailableError(output.code);
	}

	/**
	 * The result of a saved authoring turn this dispatch reuses (#187, #702). A
	 * turn still running is awaited under its own clientRef (a duplicate send is
	 * refused and observed, never a second prompt); the answer is then read from
	 * that operation's own `turn.result`, never from the session's latest assistant
	 * message, which a later turn may have replaced. A pending or unreachable result
	 * keeps the pointer for a later attempt; a definitively unreadable one drops it.
	 * Tagged turns are observed without a duplicate request, including failed ops.
	 */
	async #harvestAuthoringTurn(
		requestInput: Parameters<SessionPort["request"]>[0],
		turn: AuthoringTurnPointer,
		rows: readonly MonitorEventDbRow[],
		pendingTurn: string,
	): Promise<string> {
		if (turn.sizeRolled && this.#promptBusyRefused(turn)) {
			this.#database.transaction((tx) => this.#forgetAuthoringTurn(tx, turn.eventIds, pendingTurn));
			throw new AuthoringResultUnavailableError("output_unavailable");
		}
		const readStatus = async () => {
			try {
				return await this.#authoringStatus({ sessionId: turn.sessionId, repo: this.#repo, opRef: turn.opRef });
			} catch {
				if (this.#promptBusyRefused(turn)) {
					this.#database.transaction((tx) => this.#forgetAuthoringTurn(tx, turn.eventIds, pendingTurn));
					throw new AuthoringResultUnavailableError("output_unavailable");
				}
				// An unreadable status says nothing about the operation: the pointer stays.
				throw new AuthoringResultUnavailableError("transport_error");
			}
		};
		let report = await readStatus();
		if (turn.sizeRolled && report.status.status !== "terminal_ok")
			throw new AuthoringResultUnavailableError("output_pending");
		if (report.status.status === "accepted" || report.status.status === "in_flight") {
			// A saved scheduled prompt must not reacquire a full period on every sweep.
			if (requestInput.maxWaitMs !== undefined) throw new AuthoringResultUnavailableError("output_pending");
			await this.#sessionPort.request(requestInput);
			report = await readStatus();
		}
		if (report.status.status !== "terminal_ok") throw new SessionTerminalError(report);
		// The turn ended, but not necessarily successfully: a refusal, max_tokens stop,
		// cancellation, or a missing/unknown receipt carries no completed authoring
		// result. Hold the saved operation instead of delivering its partial body.
		if (!completedAuthoringTurn(report.status)) throw new AuthoringResultUnavailableError("output_pending");
		const output = await this.#readAuthoringResult(turn, rows, report);
		if (output.status === "proven") return output.text;
		if (canForgetUnavailableResult(turn, output))
			this.#database.transaction((tx) =>
				this.#forgetAuthoringTurn(
					tx,
					rows.map((row) => row.event_id),
					pendingTurn,
				),
			);
		throw new AuthoringResultUnavailableError(output.code);
	}
	/**
	 * The op-ref of a previous attempt's authoring turn for exactly these events
	 * on this session, when that turn is still running or finished successfully.
	 * A resolved failure is forgotten so the retry sends a fresh prompt. An unknown
	 * or unreadable prior turn is held without resending, and so is an unaccounted
	 * terminal transition (missing/unknown receipt) without exact no-send evidence:
	 * that identity may still produce a late completed receipt (#827). An exact
	 * authority-scoped busy refusal or operation-correlated durable no-send failure
	 * proves the prompt was never admitted and releases the pointer for one send.
	 */
	async #reusableAuthoringTurn(eventIds: readonly string[], sessionId: string): Promise<string | undefined> {
		const raw = this.#database.core.metaGet(authoringTurnKey(eventIds[0] ?? ""));
		if (raw === undefined) return undefined;
		const prior = parseAuthoringTurnPointer(raw);
		if (!prior) return undefined;
		const forget = () => {
			this.#database.transaction((tx) => this.#forgetAuthoringTurn(tx, eventIds, raw));
		};
		if (prior.sizeRolled) {
			if (this.#promptBusyRefused(prior)) {
				forget();
				return undefined;
			}
			if (prior.eventIds.length !== eventIds.length || !eventIds.every((id) => prior.eventIds.includes(id)))
				throw new AuthoringResultUnavailableError("output_pending");
			let report: StatusReport;
			try {
				report = await this.#authoringStatus({ sessionId: prior.sessionId, repo: this.#repo, opRef: prior.opRef });
			} catch {
				if (this.#promptBusyRefused(prior)) {
					forget();
					return undefined;
				}
				throw new AuthoringResultUnavailableError("transport_error");
			}
			if (report.status.status !== "terminal_ok") throw new AuthoringResultUnavailableError("output_pending");
			const output = await this.#readAuthoringResult(
				prior,
				this.#database.monitors.eventsByIds([...prior.eventIds]),
				report,
			);
			if (output.status === "unavailable" && output.definitiveLoss) {
				forget();
				return undefined;
			}
			if (output.status !== "proven") throw new AuthoringResultUnavailableError(output.code);
			if (prior.sessionId !== sessionId) throw new AuthoringResultUnavailableError("output_pending");
			return prior.opRef;
		}
		if (prior.sessionId !== sessionId) {
			// A rebinding does not prove that the turn in the old session was never
			// admitted. Leave it for the dispatch path to resolve against that session.
			return undefined;
		}
		if (prior.eventIds.length !== eventIds.length || !eventIds.every((id) => prior.eventIds.includes(id))) {
			forget();
			return undefined;
		}
		try {
			const report = await this.#authoringStatus({ sessionId, repo: this.#repo, opRef: prior.opRef });
			const state = report.status.status;
			if (state === "accepted" || state === "in_flight" || state === "terminal_ok") return prior.opRef;
			if (state === "failed") {
				// A `failed` report without a receipt is not proof execution ended.
				// Hold the saved operation instead of resending a prompt that
				// may duplicate work the unaccounted turn already did (#827) — unless an
				// exact authority-scoped busy refusal, or a durable no-send failure on
				// every member event of this exact session/op, proves it was never admitted.
				if (!isResolvedFailure(report.status) && !this.#promptBusyRefused(prior) && !this.#batchNeverSent(prior))
					throw new AuthoringResultUnavailableError("output_pending");
				forget();
				return undefined;
			}
			// Unknown status: hold for operator judgement, do not forget or reuse (#742).
			return undefined;
		} catch (error) {
			if (error instanceof AuthoringResultUnavailableError) throw error;
			if (this.#promptBusyRefused(prior)) {
				forget();
				return undefined;
			}
			// Unreadable status is not evidence of a live turn. Hold on throwing status.
		}
		return undefined;
	}
	/** A moved binding needs the same complete no-send evidence as an in-place retry. */
	#batchNeverSent(turn: AuthoringTurnPointer): boolean {
		return (
			this.#database.bindings.brokerAuthority() !== null &&
			turn.eventIds.length > 0 &&
			turn.eventIds.every((eventId) =>
				isDurableNoSendFailureForOperation(this.#database.monitors.failure(eventId), turn.sessionId, turn.opRef),
			)
		);
	}

	/** Correlated durable no-send evidence for this event and exact old operation. */
	#durableNoSendEvidenceForTurnEvent(eventId: string, turn: AuthoringTurnPointer): boolean {
		return (
			isDurableNoSendFailureForOperation(this.#database.monitors.failure(eventId), turn.sessionId, turn.opRef) ||
			this.#batchNeverSent(turn)
		);
	}

	/** Exact authority-scoped no-send evidence for this session and prompt. */
	#promptBusyRefused(turn: AuthoringTurnPointer): boolean {
		const authority = this.#database.bindings.brokerAuthority();
		if (authority === null) return false;
		const record = this.#database.bindings.brokerOperation(
			authority,
			"turn.prompt",
			JSON.stringify([turn.sessionId, turn.opRef]),
		);
		return record?.operationRef === turn.opRef && isBrokerPromptBusyRefusal(record);
	}

	/** Abandon only captured pointers; sibling owners and replacement pointers remain authoritative. */
	#forgetAuthoringTurn(tx: WriteTx, eventIds: readonly string[], raw: string | undefined): void {
		if (raw === undefined) return;
		const prior = parseAuthoringTurnPointer(raw);
		if (!prior) return;
		const authority = this.#database.bindings.brokerAuthority();
		const ownedRepo = this.#database.bindings.workLaneRepoBySessionId(prior.sessionId);
		let owner: ReturnType<Store["bindings"]["assertOwnedSession"]> | undefined;
		if (authority && ownedRepo) {
			try {
				owner = this.#database.bindings.assertOwnedSession(prior.sessionId, ownedRepo, authority);
			} catch (error) {
				if (!(error instanceof BrokerAuthorityError)) throw error;
			}
		}
		let forgotten = false;
		for (const eventId of eventIds) {
			if (!prior.eventIds.includes(eventId) || this.#database.core.metaGet(authoringTurnKey(eventId)) !== raw) continue;
			this.#database.core.metaDelete(authoringTurnKey(eventId));
			forgotten = true;
		}
		if (forgotten && owner)
			this.#database.bindings.abandonBrokerPromptBusyRefusal(tx, {
				sessionId: prior.sessionId,
				opRef: prior.opRef,
				originKey: owner.originKey,
				epoch: owner.epoch,
				repo: owner.repo,
			});
	}
	/** Read-only safety-net evidence for one session origin (ops/tests). */
	sessionSafetyState(sessionOriginKey: string): MonitorSessionSafetyState {
		const state = this.#safetyState(sessionOriginKey);
		const liveEpoch = this.#database.bindings.getSessionRecord(sessionOriginKey)?.epoch ?? 0;
		if (state.stalledBusyEvidence && state.stalledBusyEvidence.epoch !== liveEpoch)
			this.#setStalledBusyEvidence(sessionOriginKey, undefined);
		return { ...state };
	}

	/** Recheck failures that arrived before the adapter confirmed recovery. */
	deliveryConfirmed(turnId: string): void {
		for (const row of this.#database.monitors.eventsByBatch(turnId)) {
			if (row.stage !== "delivered") continue;
			if (!row.session_origin_key || row.escalation_epoch === null) continue;
			this.#clearConsecutiveFailedEventCount(row.session_origin_key, row.monitor_id, row.escalation_epoch);
			if (this.#trackTerminalFailure(row)) this.#database.monitors.clearExpiredEscalation(row.event_id);
		}
	}

	/** Process queued terminal transitions after commit; failed checks are retried by reconcile. */
	deliveryExpired(eventIds: readonly string[]): void {
		for (const eventId of eventIds) {
			try {
				const row = this.#database.monitors.eventGet(eventId);
				if (row?.stage === "authored_no_delivery" && row.session_origin_key && row.escalation_epoch !== null)
					this.#clearConsecutiveFailedEventCount(row.session_origin_key, row.monitor_id, row.escalation_epoch);
				if (
					(row?.stage === "failed_no_retry" ||
						row?.stage === "contract_unmet" ||
						row?.stage === "delivered" ||
						row?.stage === "authored_no_delivery") &&
					!this.#trackTerminalFailure(row)
				)
					continue;
				this.#database.monitors.clearExpiredEscalation(eventId);
			} catch {
				console.error(`monitor escalation check failed for terminal event ${eventId}`);
			}
		}
	}
	/** Persist or clear the stalled-busy evidence keyed to one monitor session origin. */
	#persistStalledBusyEvidence(sessionOriginKey: string, evidence: StalledBusyEvidence | undefined): void {
		const key = monitorStalledBusyEvidenceKey(sessionOriginKey);
		try {
			if (evidence === undefined) this.#database.core.metaDelete(key);
			else this.#database.core.metaSet(key, JSON.stringify(evidence));
		} catch (error) {
			console.error(`failed to persist stalled busy evidence for ${sessionOriginKey}:`, error);
		}
	}

	#setStalledBusyEvidence(sessionOriginKey: string, evidence: StalledBusyEvidence | undefined): void {
		this.#safetyState(sessionOriginKey).stalledBusyEvidence = evidence;
		this.#persistStalledBusyEvidence(sessionOriginKey, evidence);
	}

	#ensureStalledBusyEvidenceRestored(sessionOriginKey: string): Promise<void> {
		const existing = this.#stalledBusyEvidenceRestores.get(sessionOriginKey);
		if (existing) return existing;
		const pending = this.#restoreStalledBusyEvidence(sessionOriginKey).catch((error: unknown) => {
			console.error(`failed to restore stalled busy evidence for ${sessionOriginKey}:`, error);
			try {
				this.#database.core.metaDelete(monitorStalledBusyEvidenceKey(sessionOriginKey));
			} catch {}
		});
		this.#stalledBusyEvidenceRestores.set(sessionOriginKey, pending);
		return pending;
	}

	async #restorePersistedStalledBusyEvidence(): Promise<void> {
		const keys = this.#database.core.metaKeysInRange(
			STALLED_BUSY_EVIDENCE_PREFIX,
			`${STALLED_BUSY_EVIDENCE_PREFIX}\uffff`,
		);
		for (const key of keys)
			await this.#ensureStalledBusyEvidenceRestored(key.slice(STALLED_BUSY_EVIDENCE_PREFIX.length));
	}

	/**
	 * Revalidate persisted stalled evidence at startup. Elapsed time may only carry
	 * forward when the live binding still names the same session/epoch and the
	 * port's current progress fingerprint matches the persisted one; otherwise reset.
	 */
	async #restoreStalledBusyEvidence(sessionOriginKey: string): Promise<void> {
		const key = monitorStalledBusyEvidenceKey(sessionOriginKey);
		const raw = this.#database.core.metaGet(key);
		if (raw === undefined) return;
		const discard = () => {
			try {
				this.#database.transaction(() => {
					if (this.#database.core.metaGet(key) === raw) this.#database.core.metaDelete(key);
				});
			} catch (error) {
				console.error(`failed to discard stalled busy evidence for ${sessionOriginKey}:`, error);
			}
		};
		const persisted = parseStalledBusyEvidence(raw);
		const binding = this.#database.bindings.getSessionRecord(sessionOriginKey);
		if (
			!persisted ||
			!binding?.sessionId ||
			binding.sessionId !== persisted.sessionId ||
			binding.epoch !== persisted.epoch
		) {
			discard();
			return;
		}
		let current: string | undefined;
		try {
			current = await this.#sessionPort.busyProgress?.({
				sessionId: persisted.sessionId,
				repo: this.#repo,
			});
		} catch {
			current = undefined;
		}
		const live = this.#database.bindings.getSessionRecord(sessionOriginKey);
		if (
			current === undefined ||
			current.trim() !== persisted.progress ||
			!live?.sessionId ||
			live.sessionId !== persisted.sessionId ||
			live.epoch !== persisted.epoch
		) {
			discard();
			return;
		}
		const state = this.#safetyState(sessionOriginKey);
		if (state.stalledBusyEvidence === undefined && this.#database.core.metaGet(key) === raw)
			state.stalledBusyEvidence = persisted;
	}

	#safetyState(sessionOriginKey: string): MonitorSessionSafetyState {
		const existing = this.#safety.get(sessionOriginKey);
		if (existing) return existing;
		// Load persisted bind timeout counter for this origin (issue #780, P2 #2)
		const currentBinding = this.#database.bindings.getSessionRecord(sessionOriginKey);
		const currentEpoch = currentBinding?.epoch ?? 0;
		const persistedCount = this.#loadBindTimeoutCounter(sessionOriginKey, currentEpoch);
		const armingTerminalRebind = this.#terminalRebindArmSession(
			sessionOriginKey,
			currentBinding?.sessionId,
			currentEpoch,
		);
		const fresh: MonitorSessionSafetyState = {
			turns: 0,
			contextFailures: 0,
			staleContextFailures: 0,
			firstAttemptBindFailures: 0,
			orphanedExecutorFailures: 0,
			lastExecutorReason: undefined,
			executorFailures: 0,
			protocolFailures: 0,
			lastProtocolReason: undefined,
			busyFailures: 0,
			stalledBusyEvidence: undefined,
			stalledSessionId: armingTerminalRebind,
			priorRunBusyFailures: 0,
			nativeCompaction: undefined,
			pendingCompactionVerification: undefined,
			lastContextTokens: undefined,
			pendingRoll: armingTerminalRebind ? "session_terminal_rebindable" : undefined,
			lastRoll: undefined,
			bindTimeoutFailures: persistedCount, // Restore from durable storage
			bindTimeoutEpoch: currentEpoch,
			escalatedForCurrentStreak: false,
		};
		this.#safety.set(sessionOriginKey, fresh);
		// Note: escalatedForCurrentStreak is checked from durable storage in #trackConsecutiveFailedEvent,
		// so in-memory state is just for tracking within a single boot cycle.
		return fresh;
	}

	/**
	 * Restore a durable terminal-rebind arm when the condemned session is still the
	 * bound one. The arm must only survive a restart while it still describes the
	 * live epoch/session, so a stale record cannot rotate a successor.
	 */
	#terminalRebindArmSession(
		sessionOriginKey: string,
		sessionId: string | undefined,
		currentEpoch: number,
	): string | undefined {
		const key = monitorTerminalRebindArmKey(sessionOriginKey);
		const raw = this.#database.core.metaGet(key);
		if (raw === undefined) return undefined;
		const marker = parseTerminalRebindRecovery(raw);
		if (
			!marker ||
			marker.epoch !== currentEpoch ||
			(sessionId !== undefined && marker.retiredSessionId !== sessionId)
		) {
			this.#database.core.metaDelete(key);
			return undefined;
		}
		return marker.retiredSessionId;
	}

	/** Query the SessionPort-owned create journal for the exact origin and epoch. */
	#hasPendingCreateIntent(sessionOriginKey: string, epoch: number): boolean {
		return this.#sessionPort.hasPendingSessionCreate?.({ originKey: sessionOriginKey, epoch }) ?? false;
	}

	/**
	 * Persist the scoped bind-failure counter for this origin to survive gateway restarts.
	 * Issue #780: the counter must be durable, not just in memory.
	 */
	#persistBindTimeoutCounter(sessionOriginKey: string, count: number, epoch: number): void {
		const key = `monitor_bind_timeout:${sessionOriginKey}`;
		try {
			this.#database.core.metaSet(key, JSON.stringify({ count, epoch, timestamp: this.#now() }));
		} catch (error) {
			console.error(`failed to persist bind timeout counter for ${sessionOriginKey}:`, error);
		}
	}

	/**
	 * Load the persisted bind-failure counter from durable storage.
	 * Returns the count if it's still valid for the current epoch, 0 otherwise.
	 */
	#loadBindTimeoutCounter(sessionOriginKey: string, currentEpoch: number): number {
		const key = `monitor_bind_timeout:${sessionOriginKey}`;
		try {
			const raw = this.#database.core.metaGet(key);
			if (!raw) return 0;
			const data = JSON.parse(raw);
			// Only return the count if we're still on the same epoch
			if (data.epoch === currentEpoch) {
				return data.count ?? 0;
			}
			return 0; // Epoch changed, reset the counter
		} catch {
			return 0; // Ignore parse errors
		}
	}

	/**
	 * Count consecutive failed monitor events from the database per session origin.
	 * Issue #780: derive from durable failure rows to survive gateway restarts.
	 * Issue #3: count per session origin, not per monitor across all event types.
	 * Issue #5: skip unfinished (batched/queued) events.
	 * Issue #6: bound the query with database parameters instead of selecting all rows.
	 * Codex P2 #1: exclude overlap-skipped events from failure-streak boundaries.
	 * Codex P2 #2: page through rows so interleaved other-origin events cannot hide a same-origin streak.
	 * Issue #780 P2 #2 (snowykr): scope the streak itself to the epoch captured on each
	 * event row at admission, not just the escalation marker key. A rotation therefore
	 * starts a fresh streak: N-1 failures in epoch E plus 1 failure in epoch E+1 must
	 * NOT escalate, because the rotation replaced the poisoned session and is a
	 * recovery boundary.
	 */
	#countConsecutiveFailures(
		monitorId: string,
		sessionOriginKey: string,
		epoch: number,
	): { count: number; latestFailureEventId?: string; sawSuccess?: boolean } {
		const monitor = this.#registry.get(monitorId);
		if (!monitor?.enabled) return { count: 0 };

		// Count consecutive recent failures on this monitor, filtered by session origin
		// AND the epoch live when each event was admitted. Other origins' and other
		// epochs' rows are skipped, so read newest-first in pages until the streak ends,
		// reaches the threshold, or the history runs out: interleaved events never hide
		// a streak and a rotation always splits one.
		const pageSize = MONITOR_FAILED_EVENT_ESCALATION_THRESHOLD * 4;
		let count = 0;
		let latestFailureEventId: string | undefined;
		for (let offset = 0; ; offset += pageSize) {
			const page = this.#database.monitors.eventRows(monitorId, "newest", false, pageSize, offset);
			for (const row of page) {
				// Issue #3: only count failures for this specific session origin
				if (row.session_origin_key !== sessionOriginKey) continue;
				// Issue #780 P2 #2: only count failures admitted under this epoch. The epoch
				// is stamped on the row at admission time, so a rotation splits the streak
				// even when the failure rows themselves survive the rotation.
				if (row.escalation_epoch !== epoch) continue;
				// Codex P2 #1: overlap-skipped events are scheduling outcomes, not failures
				if (row.stage === "skipped") continue;
				if (row.stage === "failed_no_retry" || row.stage === "contract_unmet") {
					latestFailureEventId ??= row.event_id;
					count++;
					if (count >= MONITOR_FAILED_EVENT_ESCALATION_THRESHOLD) return { count, latestFailureEventId };
					continue;
				}
				// Only a terminal success closes a streak. Retryable `failed` and every
				// other nonterminal stage remain undecided until a later transition.
				if (row.stage === "delivered" || row.stage === "authored_no_delivery")
					return { count, latestFailureEventId, sawSuccess: true };
			}
			if (page.length < pageSize) return { count, latestFailureEventId };
		}
	}

	/**
	 * Track a failed monitor event and check if escalation is needed.
	 * Issue #780: when K consecutive events fail, escalate once per streak.
	 */
	/** Feed a terminal failure into the escalation streak; a removed monitor has no origin left to escalate. */
	#trackTerminalFailure(
		row: Pick<MonitorEventDbRow, "monitor_id" | "session_origin_key" | "escalation_epoch">,
	): boolean {
		const monitor = this.#registry.get(row.monitor_id);
		if (!monitor || !row.session_origin_key || row.escalation_epoch === null) return true;
		// Issue #780 P2 #2: use the epoch captured on the event row at admission, not
		// the binding's current epoch — by the time a failure settles, the binding may
		// already have rotated to a new epoch, and that failure belongs to the old one.
		return this.#trackConsecutiveFailedEvent(row.session_origin_key, row.monitor_id, row.escalation_epoch);
	}

	#trackConsecutiveFailedEvent(sessionOriginKey: string, monitorId: string, epoch: number): boolean {
		const state = this.#safetyState(sessionOriginKey);
		const { count: consecutiveCount, latestFailureEventId } = this.#countConsecutiveFailures(
			monitorId,
			sessionOriginKey,
			epoch,
		);

		// Delivery confirmations also recheck the streak, including during journal replay.
		if (consecutiveCount === 0) return true;
		console.error(
			`monitor failure streak for ${sessionOriginKey} (monitor ${monitorId}): consecutive_failures=${consecutiveCount}/${MONITOR_FAILED_EVENT_ESCALATION_THRESHOLD}`,
		);

		if (consecutiveCount < MONITOR_FAILED_EVENT_ESCALATION_THRESHOLD || !latestFailureEventId) return true;
		const escalationKey = this.#database.monitors.escalationKey(sessionOriginKey, monitorId, epoch);
		const prior = this.#database.core.metaGet(escalationKey);
		if (prior !== undefined) {
			if (!this.#database.monitors.escalationRecovered(prior, monitorId, sessionOriginKey, epoch)) {
				state.escalatedForCurrentStreak = true;
				return true;
			}
			// Keep the old marker until the replacement notice and marker commit atomically.
			state.escalatedForCurrentStreak = false;
		}
		if (
			!this.#emitMonitorEscalation(
				prior,
				monitorId,
				consecutiveCount,
				escalationKey,
				latestFailureEventId,
				sessionOriginKey,
				epoch,
			)
		)
			return false;
		console.error(
			`monitor escalation triggered for ${sessionOriginKey} (monitor ${monitorId}): consecutive_failures=${consecutiveCount}`,
		);
		state.escalatedForCurrentStreak = true;
		return true;
	}

	/**
	 * Emit an operator escalation for consecutive monitor failures.
	 * Issue #780: wire to the existing operator escalation path.
	 * Returns true if escalation was durably persisted, false otherwise.
	 */
	#emitMonitorEscalation(
		expectedMarker: string | undefined,
		monitorId: string,
		failureCount: number,
		escalationKey: string,
		eventId: string,
		sessionOriginKey: string,
		epoch: number,
	): boolean {
		const monitor = this.#registry.get(monitorId);
		if (!monitor) return false;

		const target = monitor.channelTarget ?? this.#ownerTarget;
		if (!target) return false;

		const message = `[monitor escalation] The monitor "${monitor.name}" (${monitorId}) has failed ${failureCount} consecutive times. Please investigate and consider rolling the session.`;
		// Generate deliveryId first so it's included in both live delivery and outbox persistence
		const deliveryId = crypto.randomUUID();
		const payload: ChatMessagePayload = {
			turnId: crypto.randomUUID(),
			origin: target.origin,
			role: "assistant",
			text: message,
			final: true,
			deliveryId,
		};

		// Issue #780, P2 #4: Persist escalation BEFORE calling live delivery callback.
		// This ensures that if a crash/failure occurs between persistence and delivery,
		// the durable outbox will still have the message for retry, guaranteeing one-per-streak delivery.
		try {
			const admitted = this.#database.transaction((tx) => {
				// Another reconciler may have claimed or reset this streak since the history read.
				if (this.#database.core.metaGet(escalationKey) !== expectedMarker) return false;
				// A delayed confirmation can split the streak without changing an absent marker.
				// Leave the check journaled for replay rather than enqueue a stale alert.
				const current = this.#countConsecutiveFailures(monitorId, sessionOriginKey, epoch);
				if (current.count !== failureCount || current.latestFailureEventId !== eventId) return false;
				const enqueued = this.#database.outbox.enqueue(
					tx,
					{
						deliveryId,
						turnId: payload.turnId,
						originKey: originKey(target.origin),
						payloadJson: JSON.stringify(payload),
					},
					this.#now(),
				);
				// Mark escalation as sent durably only after outbox enqueue succeeds
				if (enqueued) {
					const boundary = this.#database.monitors.escalationBoundary(eventId);
					this.#database.core.metaSet(
						escalationKey,
						JSON.stringify({ escalatedAt: this.#now(), monitorId, eventId, ...boundary }),
					);
				}
				return enqueued;
			});

			// Only deliver to live adapters if persistence succeeded
			if (!admitted) {
				return false;
			}

			// Persistence succeeded; now deliver to live adapters
			this.#delivery.markInflight(deliveryId);
			try {
				this.#deliver?.(payload);
			} catch (error) {
				this.#recordReadinessFailure({
					code: "monitor_escalation_delivery_failed",
					detail: `escalation delivery failed: ${failureDetail(error)}`,
					originKey: originKey(target.origin),
					at: this.#now(),
				});
				// Delivery to live clients failed, but it's persisted in the outbox for retry
			}
			return true; // Persistence succeeded, even if live delivery had issues
		} catch (error) {
			this.#recordReadinessFailure({
				code: "monitor_escalation_persistence_failed",
				detail: `escalation persistence failed: ${failureDetail(error)}`,
				originKey: originKey(target.origin),
				at: this.#now(),
			});
			return false;
		}
	}

	/**
	 * Reset the failed event counter when a successful dispatch happens.
	 * Issue #780: a success clears the failure streak and the escalation flag.
	 * Issue #780 P2 #2: use epoch-scoped escalation keys so clearing only affects the current epoch.
	 */
	#clearConsecutiveFailedEventCount(sessionOriginKey: string, monitorId: string, capturedEpoch?: number): void {
		const state = this.#safetyState(sessionOriginKey);
		const currentBinding = this.#database.bindings.getSessionRecord(sessionOriginKey);
		const epoch = capturedEpoch ?? currentBinding?.epoch ?? 0;
		const { count, sawSuccess } = this.#countConsecutiveFailures(monitorId, sessionOriginKey, epoch);

		// An empty history after retention is not evidence of recovery.
		if (count === 0 && sawSuccess) {
			const escalationKey = this.#database.monitors.escalationKey(sessionOriginKey, monitorId, epoch);
			this.#database.core.metaDelete(escalationKey);
			state.escalatedForCurrentStreak = false;
		}
	}

	#resolvePendingCompactionSample(
		state: MonitorSessionSafetyState,
		contextUsage: NonNullable<SessionRequestResult["contextUsage"]>,
		origin: string,
		sessionId: string | undefined,
		boundEpoch: number | undefined,
	): PendingCompactionSampleResult | undefined {
		const pending = state.pendingCompactionVerification;
		if (pending === undefined) return undefined;
		if (sessionId === undefined || boundEpoch === undefined) return undefined;
		if (pending.sessionId !== sessionId || pending.epoch !== boundEpoch) {
			state.pendingCompactionVerification = undefined;
			return undefined;
		}
		state.pendingCompactionVerification = undefined;
		if (contextUsage.turnGrowthUnmeasured === true) {
			console.warn(
				`monitor native compaction verification inconclusive for ${origin}: session=${pending.sessionId} turn growth was not fully measured`,
			);
			return "inconclusive";
		}
		if (pending.tokensBefore === undefined) {
			console.warn(
				`monitor native compaction verification inconclusive for ${origin}: session=${pending.sessionId} no baseline token count`,
			);
			return "inconclusive";
		}
		const comparedTokens = contextUsage.tokens - (contextUsage.turnTokensAdded ?? 0);
		if (comparedTokens >= pending.tokensBefore) {
			state.nativeCompaction = "failed";
			console.warn(
				`monitor native compaction verified noop for ${origin}: session=${pending.sessionId} tokens_before=${pending.tokensBefore} tokens_after=${contextUsage.tokens} turn_tokens_added=${contextUsage.turnTokensAdded ?? 0}`,
			);
			return "noop";
		}
		return "reduced";
	}

	/**
	 * THE ONE monitor-session failure classifier and native-compaction request
	 * point (issue #68).
	 *
	 * It keeps independent evidence separate:
	 * - only context-class failures of the CURRENT session's own fresh work feed
	 *   the context streak and can request native compaction;
	 * - `session_busy` and the exact prior-run-busy terminal failure use bounded
	 *   stuck-session streaks, while positive host/submission evidence can arm a
	 *   roll directly. None of these is context evidence;
	 * - other executor-class failures (aside worker timeout, orphaned external
	 *   run, tool failure, lock skip) and protocol-class failures are recorded
	 *   without a context roll. The executor sub-kind is named for the operator
	 *   (`lastExecutorReason`), and orphaned work is counted separately because
	 *   its remedy is reclaiming an external daemon job, not touching this session.
	 * - a replayed batch (reconcile revived it) carries an old payload and may
	 *   have failed against a session that is already gone.
	 * - a bound epoch that is no longer current means the failure belongs to a
	 *   dead session; its record must never roll the successor.
	 *
	 * When it does count, native compaction is requested first and the safety net
	 * arms only if that did not succeed AND the streak has reached
	 * `contextFailureRollThreshold` consecutive failures.
	 */
	async #recordAuthoringFailure(input: {
		sessionOriginKey: string;
		failureClass: AuthoringFailureClass;
		/** Inspected by pure classifiers only; never logged, never persisted. */
		error: unknown;
		sessionId: string | undefined;
		boundEpoch: number | undefined;
		replayed: boolean;
		monitor: MonitorRecord;
		/** Absolute end of this single scheduled slot's protected retry window, when one applies. */
		stalledProtectedUntil?: number;
		/** Context sample carried by the failed turn, when its port produced one. */
		contextUsage?: SessionRequestResult["contextUsage"];
		/** Live dispatch lease ownership predicate; checked again after awaited side effects. */
		leaseOwned?: () => boolean;
	}): Promise<void> {
		const { sessionOriginKey, failureClass, error, sessionId, boundEpoch, replayed, monitor } = input;
		if (!this.#registry.get(monitor.monitorId)) return;
		const leaseOwned = input.leaseOwned ?? (() => true);
		if (!leaseOwned()) return;
		const state = this.#safetyState(sessionOriginKey);
		const stateSnapshot = { ...state };
		const liveEpoch = this.#database.bindings.getSessionRecord(sessionOriginKey)?.epoch ?? 0;
		const currentEpoch = boundEpoch !== undefined && boundEpoch === liveEpoch;
		const liveBinding = !replayed && currentEpoch;
		const priorRunBusyFailure = isPriorRunBusyTerminalFailure(error);
		if (state.stalledBusyEvidence && state.stalledBusyEvidence.epoch !== liveEpoch)
			this.#setStalledBusyEvidence(sessionOriginKey, undefined);
		if (currentEpoch && !priorRunBusyFailure) state.priorRunBusyFailures = 0;
		if (error instanceof SessionBusyStalledError) {
			// The bounded wait found the host busy and its progress evidence unchanged.
			// That is neither an executor failure nor a second ordinary busy refusal:
			// keep `busyFailures` untouched and track positive no-progress evidence on
			// its own. Replacement needs the same session/epoch and unchanged progress
			// through the single scheduled slot's protected retry window.
			if (!currentEpoch || sessionId === undefined) return;
			const progress = error.evidence.trim();
			if (!progress) {
				// Missing/unreadable status is not positive stall evidence.
				this.#setStalledBusyEvidence(sessionOriginKey, undefined);
				console.error(
					`monitor session busy stalled for ${sessionOriginKey} (monitor ${monitor.monitorId}): evidence=missing (not stall evidence) session=${sessionId} replayed=${replayed}`,
				);
				return;
			}
			const observedAt = this.#now();
			const existing = state.stalledBusyEvidence;
			const sameEvidence =
				existing !== undefined &&
				existing.sessionId === sessionId &&
				existing.epoch === liveEpoch &&
				existing.progress === progress;
			const currentWindow = input.stalledProtectedUntil;
			if (!sameEvidence) {
				// Progress, a different session/operation snapshot, or a fresh epoch
				// clears the previous evidence instead of accumulating it.
				const protectedUntil = currentWindow !== undefined && observedAt < currentWindow ? currentWindow : undefined;
				this.#setStalledBusyEvidence(sessionOriginKey, {
					sessionId,
					epoch: liveEpoch,
					progress,
					protectedUntil,
					since: observedAt,
					refusals: 1,
				});
				console.error(
					`monitor session busy stalled for ${sessionOriginKey} (monitor ${monitor.monitorId}): stalled_refusals=1 progress=changed protected=${protectedUntil !== undefined} replayed=${replayed} (not executor/busy evidence)`,
				);
				return;
			}
			if (currentWindow === undefined) {
				// Manual runs, shared batches, operator resets and other non-slot
				// refusals must preserve the existing evidence window untouched and
				// cannot arm replacement on their own.
				console.error(
					`monitor session busy stalled for ${sessionOriginKey} (monitor ${monitor.monitorId}): stalled_refusals=${existing.refusals} progress=unchanged protected_until=${existing.protectedUntil ?? "none"} no_window=true replayed=${replayed} (not executor/busy evidence)`,
				);
				return;
			}
			const protectedUntil =
				existing.protectedUntil !== undefined
					? Math.min(existing.protectedUntil, currentWindow)
					: observedAt < currentWindow
						? currentWindow
						: undefined;
			const nextEvidence: StalledBusyEvidence = {
				...existing,
				protectedUntil,
				refusals: existing.refusals + 1,
			};
			this.#setStalledBusyEvidence(sessionOriginKey, nextEvidence);
			console.error(
				`monitor session busy stalled for ${sessionOriginKey} (monitor ${monitor.monitorId}): stalled_refusals=${nextEvidence.refusals} progress=unchanged protected_until=${protectedUntil ?? "none"} replayed=${replayed} (not executor/busy evidence)`,
			);
			if (
				protectedUntil !== undefined &&
				observedAt >= protectedUntil &&
				observedAt - nextEvidence.since >= MONITOR_STALLED_BUSY_REPLACEMENT_EVIDENCE_MS &&
				(!state.pendingRoll || state.pendingRoll === "context_budget")
			) {
				state.pendingRoll = "session_busy_stalled";
				state.stalledSessionId = sessionId;
				console.error(
					`monitor session safety net armed for ${sessionOriginKey} (monitor ${monitor.monitorId}): reason=session_busy_stalled stalled_refusals=${nextEvidence.refusals} session=${sessionId} turns=${state.turns}`,
				);
			}
			return;
		}
		// Any other non-stalled failure is progress or admission evidence: clear the
		// stalled streak for the current epoch before the ordinary classifiers run.
		if (currentEpoch && state.stalledBusyEvidence) this.#setStalledBusyEvidence(sessionOriginKey, undefined);
		if (isSessionBusy(error)) {
			// A busy refusal is not evidence about context or contract: the prompt
			// was never accepted. It IS evidence that the session is wedged on a turn
			// it will not finish once it has outlasted a whole bounded wait twice.
			// Before this the busy bit was filed as `executor_failed`-class noise with
			// no remedy, the slot burned its reclaim budget into `failed_no_retry`,
			// and the next slot aimed at the same dead session (#263: 24/24 slots
			// lost on one event type while every other type delivered).
			state.busyFailures += 1;
			console.error(
				`monitor session busy for ${sessionOriginKey} (monitor ${monitor.monitorId}): busy_failures=${state.busyFailures}/${MONITOR_BUSY_FAILURE_ROLL_THRESHOLD} replayed=${replayed} context_failures=${state.contextFailures} (unchanged)`,
			);
			// Replayed events still count: a busy refusal says nothing about the
			// payload, only about the session that refused it. The epoch check
			// still applies so a dead session's refusals never roll its successor.
			if (
				currentEpoch &&
				(!state.pendingRoll || state.pendingRoll === "context_budget") &&
				state.busyFailures >= MONITOR_BUSY_FAILURE_ROLL_THRESHOLD
			) {
				state.pendingRoll = "session_busy_stalled";
				state.stalledSessionId = sessionId;
				console.error(
					`monitor session safety net armed for ${sessionOriginKey} (monitor ${monitor.monitorId}): reason=session_busy_stalled busy_failures=${state.busyFailures}/${MONITOR_BUSY_FAILURE_ROLL_THRESHOLD} session=${sessionId ?? "none"} turns=${state.turns}`,
				);
			}
			return;
		}
		if (priorRunBusyFailure) {
			// Count only failures on the current epoch. A stale session's terminal
			// result must not roll (or contribute to the streak of) its successor.
			if (!currentEpoch) return;
			state.busyFailures = 0;
			state.priorRunBusyFailures = Math.min(
				MONITOR_PRIOR_RUN_BUSY_FAILURE_ROLL_THRESHOLD,
				state.priorRunBusyFailures + 1,
			);
			console.error(
				`monitor prior run still busy for ${sessionOriginKey} (monitor ${monitor.monitorId}): prior_run_busy_failures=${state.priorRunBusyFailures}/${MONITOR_PRIOR_RUN_BUSY_FAILURE_ROLL_THRESHOLD} replayed=${replayed} context_failures=${state.contextFailures} (unchanged)`,
			);
			if (
				(!state.pendingRoll || state.pendingRoll === "context_budget") &&
				state.priorRunBusyFailures >= MONITOR_PRIOR_RUN_BUSY_FAILURE_ROLL_THRESHOLD
			) {
				state.pendingRoll = "session_prior_run_busy_stalled";
				state.stalledSessionId = sessionId;
				console.error(
					`monitor session safety net armed for ${sessionOriginKey} (monitor ${monitor.monitorId}): reason=session_prior_run_busy_stalled prior_run_busy_failures=${state.priorRunBusyFailures}/${MONITOR_PRIOR_RUN_BUSY_FAILURE_ROLL_THRESHOLD} session=${sessionId ?? "none"} turns=${state.turns}`,
				);
			}
			return;
		}
		if (isSessionHostUnavailable(error)) {
			state.busyFailures = 0;
			if (currentEpoch && (!state.pendingRoll || state.pendingRoll === "context_budget")) {
				state.pendingRoll = "session_host_unavailable";
				console.error(
					`monitor session safety net armed for ${sessionOriginKey} (monitor ${monitor.monitorId}): reason=session_host_unavailable session=${sessionId ?? "none"} turns=${state.turns}`,
				);
			}
			return;
		}
		if (isWedgedSubmissionError(error)) {
			// Positive pre-start evidence: the runtime took the prompt but no run ever
			// began, and the rate-limiting cause is the session itself (a prior run or
			// its pre-prompt compaction still holding the agent), so every later prompt
			// fails identically. Before this the shape fell through to the executor
			// branch below — a counter with no remedy — and one wedged session lost
			// every slot forever: memory.canonicalize, 9 consecutive slots from
			// 2026-10-13T21:30Z, `Timed out waiting for prior agent run to finish
			// before prompting.` (the persona path already resets this shape: see
			// `isWedgedSubmission` in orchestrator/persona-session.ts).
			state.busyFailures = 0;
			if (currentEpoch && (!state.pendingRoll || state.pendingRoll === "context_budget")) {
				state.pendingRoll = "session_submission_wedged";
				state.stalledSessionId = sessionId;
				console.error(
					`monitor session safety net armed for ${sessionOriginKey} (monitor ${monitor.monitorId}): reason=session_submission_wedged session=${sessionId ?? "none"} turns=${state.turns}`,
				);
			}
			return;
		}
		const terminalRebind = terminalRebindCause(error);
		if (terminalRebind) {
			// A trusted runtime-owned terminal diagnosis that condemns the bound
			// session (`managed_append_identity_mismatch`) cannot recover by
			// retrying the same key/session. Arm one roll at the next dispatch boundary.
			state.busyFailures = 0;
			if (currentEpoch && (!state.pendingRoll || state.pendingRoll === "context_budget")) {
				state.pendingRoll = "session_terminal_rebindable";
				state.stalledSessionId = sessionId;
				if (sessionId !== undefined && boundEpoch !== undefined)
					this.#database.core.metaSet(
						monitorTerminalRebindArmKey(sessionOriginKey),
						JSON.stringify({
							retiredSessionId: sessionId,
							epoch: boundEpoch,
							reason: "session_terminal_rebindable",
						}),
					);
				console.error(
					`monitor session safety net armed for ${sessionOriginKey} (monitor ${monitor.monitorId}): reason=session_terminal_rebindable cause=${terminalRebind} session=${sessionId ?? "none"} turns=${state.turns}`,
				);
			}
			return;
		}
		// Any other outcome means the runtime accepted a prompt: not stalled.
		state.busyFailures = 0;
		if (failureClass === "executor") {
			state.executorFailures += 1;
			const reason = classifyExecutorFailure(error);
			state.lastExecutorReason = reason;
			if (reason === "executor_orphaned_external_work") {
				state.orphanedExecutorFailures += 1;
				// Name it and stop. The session answered nothing wrong; an external
				// daemon job outlived its child process and the next tick will stack
				// another one. Rolling the session would hide that, not fix it.
				console.error(
					`monitor executor orphaned for ${sessionOriginKey} (monitor ${monitor.monitorId}): reason=${reason} orphaned_failures=${state.orphanedExecutorFailures} context_failures=${state.contextFailures} (unchanged) — external executor work was not reclaimed; the session is left untouched.`,
				);
			}
			return;
		}
		if (failureClass === "protocol") {
			state.protocolFailures += 1;
			const protocolReason = classifyProtocolFailure(error);
			state.lastProtocolReason = protocolReason;
			// The answer itself may never be logged, so name the violated rule and
			// the streak instead: that is the whole diagnosis an operator gets.
			console.error(
				`monitor answer off contract for ${sessionOriginKey} (monitor ${monitor.monitorId}): reason=${protocolReason} protocol_failures=${state.protocolFailures}/${this.#protocolFailureRollThreshold} context_failures=${state.contextFailures} (unchanged)`,
			);
			// A protocol failure says nothing about context size, so it never feeds
			// the context streak and never requests compaction. It does get its own
			// remedy: an epoch's worth of identical off-contract answers is a session
			// that cannot follow its own contract any more, and before this the
			// gateway retried it forever with no remediation at all (measured:
			// jip-gajae `sns-threads`, 19/19 ticks in one day).
			if (liveBinding && state.protocolFailures >= this.#protocolFailureRollThreshold) {
				state.pendingRoll = "protocol_failures_off_contract";
				console.warn(
					`monitor session safety net armed for ${sessionOriginKey} (monitor ${monitor.monitorId}): reason=protocol_failures_off_contract protocol_failures=${state.protocolFailures}/${this.#protocolFailureRollThreshold} last_reason=${protocolReason} turns=${state.turns}`,
				);
			}
			return;
		}
		if (!liveBinding) {
			state.staleContextFailures += 1;
			console.info(
				`monitor context failure not counted for ${sessionOriginKey} (monitor ${monitor.monitorId}): replayed=${replayed} current_epoch=${currentEpoch}`,
			);
			return;
		}
		const priorPending = state.pendingCompactionVerification;
		const priorPendingMatches =
			priorPending !== undefined && priorPending.sessionId === sessionId && priorPending.epoch === boundEpoch;
		const priorPendingBaseline = priorPendingMatches ? priorPending.tokensBefore : undefined;
		if (priorPending !== undefined && !priorPendingMatches) state.pendingCompactionVerification = undefined;
		let verification: PendingCompactionSampleResult | undefined;
		if (input.contextUsage !== undefined && liveBinding) {
			state.lastContextTokens = input.contextUsage.tokens;
			verification = this.#resolvePendingCompactionSample(
				state,
				input.contextUsage,
				sessionOriginKey,
				sessionId,
				boundEpoch,
			);
		} else if (priorPendingMatches) {
			// Repeated context failures with no readable sample cannot keep deferring
			// forever: the pending verification was not disproved by evidence, so it
			// must not silently disarm the roll policy any longer.
			verification = "noop";
			state.pendingCompactionVerification = undefined;
			console.warn(
				`monitor native compaction verification inconclusive for ${sessionOriginKey}: session=${priorPending.sessionId} no readable sample followed another context failure`,
			);
		}
		// Count the current turn's context failure once; a disproved prior compaction
		// consults that same streak but never adds a synthetic extra failure.
		state.contextFailures += 1;
		const compaction = sessionId ? await this.#requestNativeCompaction(sessionId) : { status: "unavailable" as const };
		if (!leaseOwned()) {
			Object.assign(state, stateSnapshot);
			return;
		}
		const status = compaction.status;
		state.nativeCompaction = status;
		if (status === "succeeded" && compaction.effectUnverified === true) {
			const tokensBefore = compaction.contextTokensBefore ?? state.lastContextTokens ?? priorPendingBaseline;
			state.pendingCompactionVerification =
				sessionId !== undefined && boundEpoch !== undefined
					? { sessionId, epoch: boundEpoch, tokensBefore }
					: undefined;
			if (state.pendingCompactionVerification !== undefined) {
				// Pending verification is not proof of failure; wait for a context sample
				// unless a prior sample already proved the earlier compaction ineffective.
				if (verification !== "noop") return;
			}
		} else {
			state.pendingCompactionVerification = undefined;
		}
		const effectiveStatus =
			status === "succeeded" && compaction.effectUnverified === true && verification === "noop" ? "failed" : status;
		if (effectiveStatus !== status) state.nativeCompaction = effectiveStatus;
		const reason = decideSessionRoll({
			consecutiveContextFailures: state.contextFailures,
			threshold: this.#contextFailureRollThreshold,
			nativeCompaction: effectiveStatus,
		});
		if (!reason || !this.#registry.get(monitor.monitorId)) return;
		// Arm, do not roll here: the roll must happen at the dispatch boundary
		// where no batch is in flight.
		state.pendingRoll = reason;
		console.warn(
			`monitor session safety net armed for ${sessionOriginKey} (monitor ${monitor.monitorId}): reason=${reason} context_failures=${state.contextFailures}/${this.#contextFailureRollThreshold} native_compaction=${effectiveStatus} turns=${state.turns}`,
		);
	}
	/**
	 * Asks the runtime to compact this session natively — the first line of
	 * defence, and the ONLY place the gateway requests it. A port that throws did
	 * not compact, so it reports `failed`; the thrown message never escapes.
	 */
	async #requestNativeCompaction(sessionId: string): Promise<NativeCompactionResult> {
		try {
			return await this.#compaction.run(sessionId);
		} catch {
			return { status: "failed" };
		}
	}
	/** Resolves when the current background retired-session sweep finishes (for tests and diagnostics). */
	retiredSessionSweepSettled(): Promise<void> {
		return this.#retiredSweep ?? Promise.resolve();
	}
	#startRetiredSessionSweep(drain = false): void {
		if (this.#closing) return;
		if (drain) {
			this.#retiredSweepDrain = true;
			this.#retiredSweepPending = true;
		} else if (this.#retiredSweep) {
			return;
		} else {
			this.#retiredSweepPending = true;
		}
		if (this.#retiredSweep) return;
		this.#retiredSweep = this.#sweepRetiredSessions()
			.catch(() => console.error("monitor retired session sweep failed"))
			.finally(() => {
				this.#retiredSweep = undefined;
				if (this.#retiredSweepPending) this.#startRetiredSessionSweep();
			});
	}
	/** Removed monitors have no future dispatch, but their retired hosts still need cleanup. */
	async #sweepRetiredSessions(): Promise<void> {
		let followingPass = false;
		while (!this.#closing) {
			const drain = this.#retiredSweepDrain;
			this.#retiredSweepPending = false;
			const more = await this.#retireRolledSessions(undefined, drain && followingPass);
			if (this.#closing) return;
			if (this.#retiredSweepPending || (drain && more)) {
				followingPass = true;
				continue;
			}
			this.#retiredSweepDrain = false;
			return;
		}
	}
	/**
	 * Bound each sweep path to two attempts, with shared fair ordering and counter repair.
	 * Returns whether another pass should try still-unattempted retired records; follow-up
	 * passes only take unattempted records so held hosts do not spin inside one sweep.
	 */
	async #retireRolledSessions(sessionOriginKey?: string, unattemptedOnly = false): Promise<boolean> {
		try {
			const prefix = sessionOriginKey ? `monitor_retired_session:${sessionOriginKey}:` : "monitor_retired_session:";
			const records = this.#database.core.metaKeysInRange(prefix, `${prefix}\uffff`).flatMap((key) => {
				const raw = this.#database.core.metaGet(key);
				if (raw === undefined) return [];
				let record = parseRetiredSession(raw);
				// Repair an invalid logical counter without granting authority to any other invalid fields.
				if (!record) {
					try {
						const value = JSON.parse(raw);
						if (value && typeof value === "object" && "lastAttemptAt" in value) {
							delete value.lastAttemptAt;
							record = parseRetiredSession(JSON.stringify(value));
						}
					} catch {}
				}
				if (!record) return [];
				const suffix = `:${record.sessionId}`;
				if (!key.endsWith(suffix)) return [];
				const recordOriginKey = key.slice("monitor_retired_session:".length, -suffix.length);
				if (!recordOriginKey || (sessionOriginKey && recordOriginKey !== sessionOriginKey)) return [];
				try {
					if (parseOriginKey(recordOriginKey).platform !== "monitor") return [];
				} catch {
					return [];
				}
				return [{ key, raw, record, sessionOriginKey: recordOriginKey }];
			});
			records.sort(
				(a, b) =>
					(a.record.lastAttemptAt ?? 0) - (b.record.lastAttemptAt ?? 0) || a.record.retiredAt - b.record.retiredAt,
			);
			// A logical millisecond keeps retries fair even if the clock stalls or moves backwards.
			let lastAttemptAt = records.reduce((latest, { record }) => Math.max(latest, record.lastAttemptAt ?? 0), 0);
			// Rebase at saturation so safe but extreme counters cannot starve newer records.
			if (lastAttemptAt >= Number.MAX_SAFE_INTEGER - 2) {
				this.#database.transaction(() => {
					for (const [index, pending] of records.entries()) {
						if (this.#database.core.metaGet(pending.key) !== pending.raw) continue;
						pending.record = { ...pending.record, lastAttemptAt: index + 1 };
						pending.raw = JSON.stringify(pending.record);
						this.#database.core.metaSet(pending.key, pending.raw);
					}
				});
				lastAttemptAt = records.length;
			}
			const eligible = records.filter(
				({ key, record }) => !this.#retiringKeys.has(key) && (!unattemptedOnly || record.lastAttemptAt === undefined),
			);
			for (const pending of eligible.slice(0, 2)) {
				if (this.#closing) break;
				lastAttemptAt = Math.min(Number.MAX_SAFE_INTEGER, Math.max(this.#now(), lastAttemptAt + 1));
				await this.#attemptRetiredSession(pending, lastAttemptAt);
			}
			if (this.#closing) return false;
			return eligible.slice(2).some(({ record }) => record.lastAttemptAt === undefined);
		} catch {
			// Retirement availability must never prevent authoring or monitor recovery.
			console.error(`monitor retired session sweep for ${sessionOriginKey ?? "all origins"}: outcome=error`);
			return false;
		}
	}
	/** Final synchronous authorization protects close without taking a dispatch lock. */
	async #attemptRetiredSession(pending: PendingRetiredSession, lastAttemptAt: number): Promise<void> {
		const { key, sessionOriginKey } = pending;
		if (this.#retiringKeys.has(key)) return;
		this.#retiringKeys.add(key);
		let { record, raw } = pending;
		const { sessionId } = record;
		let outcome = "held:authorization";
		try {
			if (this.#closing || this.#database.core.metaGet(key) !== raw) return;
			record = { ...record, lastAttemptAt };
			raw = JSON.stringify(record);
			this.#database.transaction(() => this.#database.core.metaSet(key, raw));
			const mayClose = () => {
				if (
					this.#closing ||
					this.#database.core.metaGet(key) !== raw ||
					this.#database.bindings.getSessionRecord(sessionOriginKey)?.sessionId === sessionId
				)
					return false;
				for (const pointerKey of this.#database.core.metaKeysInRange(
					"monitor_authoring_turn:",
					"monitor_authoring_turn;",
				)) {
					const pointer = this.#database.core.metaGet(pointerKey);
					if (pointer !== undefined && parseAuthoringTurnPointer(pointer)?.sessionId === sessionId) return false;
				}
				return true;
			};
			if (!mayClose()) return;
			if (!this.#sessionPort.close) {
				this.#database.transaction(() => this.#database.core.metaDelete(key));
				outcome = "unsupported";
				return;
			}
			let held: string | undefined;
			// Independent observations in turn, queue, jobs order do not reserve an idle host;
			// they only skip a close that would be refused. gjc's idle-fenced close below is
			// the authority: it checks idleness and fences prompt admission atomically.
			for (const probe of ["turnRunning", "queueEmpty", "runningJobs"] as const) {
				if (probe === "queueEmpty" && !this.#sessionPort.queueEmpty) continue;
				try {
					const result = await this.#sweep.run(
						async () => await this.#sessionPort[probe]?.({ sessionId, repo: this.#repo }),
					);
					const busy =
						probe === "turnRunning"
							? result === true
							: probe === "queueEmpty"
								? result === false
								: Array.isArray(result) && result.length > 0;
					const idle =
						probe === "turnRunning"
							? result === false
							: probe === "queueEmpty"
								? result === true
								: Array.isArray(result) && result.length === 0;
					if (!idle) held ??= `${probe}_${busy ? "busy" : "unknown"}`;
				} catch {
					held ??= `${probe}_unavailable`;
				}
			}
			if (held) {
				outcome = `held:${held}`;
				return;
			}
			// No await between final local authorization, durable intent, and issuing close.
			const authorized = this.#database.transaction(() => {
				if (!mayClose()) return false;
				// Diagnostic only: prior close attempts never authorize another close.
				record = { ...record, phase: "closing", closeStartedAt: this.#now() };
				raw = JSON.stringify(record);
				this.#database.core.metaSet(key, raw);
				return true;
			});
			if (!authorized) return;
			try {
				// Never forced: work that started after the last probe makes gjc refuse with
				// `busy` instead of being aborted.
				await this.#sessionPort.close({ sessionId, repo: this.#repo, ifIdle: true });
				outcome = "closed";
			} catch (error) {
				if (isSessionBusy(error)) {
					// Not applied and retryable: the host stays live and the record stays for a
					// later pass, with the diagnostic closing phase cleared. No forced fallback.
					const { phase: _phase, closeStartedAt: _closeStartedAt, ...idle } = record;
					const idleRaw = JSON.stringify(idle);
					this.#database.transaction(() => {
						if (this.#database.core.metaGet(key) === raw) this.#database.core.metaSet(key, idleRaw);
					});
					outcome = "held:busy";
					return;
				}
				const brokerCode =
					error instanceof GjcCliError && error.exitCode === 0 ? envelopeErrorCode(error.details) : undefined;
				const code =
					typeof brokerCode === "string" && /^[a-z][a-z0-9_]{0,63}$/.test(brokerCode) ? brokerCode : undefined;
				outcome = `error:${code ?? "unknown"}`;
				return;
			}
			this.#database.transaction(() => {
				if (this.#database.core.metaGet(key) === raw) this.#database.core.metaDelete(key);
			});
		} catch {
			outcome = "error:unknown";
		} finally {
			this.#retiringKeys.delete(key);
			console.info(`monitor retired session close for ${sessionOriginKey}: session=${sessionId} outcome=${outcome}`);
		}
	}
	/**
	 * THE ONE monitor-session roll choke point (issue #68). It consumes an armed
	 * failure-recovery or owner-opted-in context-size roll, never a turn count.
	 *
	 * Returns the digest for a new roll or an unanswered durable handoff on the
	 * live epoch. The handoff survives failures until a non-empty answer. Digest
	 * assembly costs no model turn.
	 */
	#rollSessionIfArmed(sessionOriginKey: string, originRefJson: string, monitor: MonitorRecord): string | undefined {
		const state = this.#safetyState(sessionOriginKey);
		const armKey = monitorContextBudgetArmKey(sessionOriginKey);
		const handoffKey = monitorRollHandoffKey(sessionOriginKey);
		if (!this.#registry.get(monitor.monitorId)) {
			state.pendingRoll = undefined;
			state.pendingCompactionVerification = undefined;
			state.stalledSessionId = undefined;
			state.lastContextTokens = undefined;
			this.#database.transaction(() => {
				this.#database.core.metaDelete(armKey);
				this.#database.core.metaDelete(handoffKey);
				this.#database.core.metaDelete(monitorTerminalRebindArmKey(sessionOriginKey));
			});
			return undefined;
		}
		if (!state.pendingRoll || state.pendingRoll === "context_budget") {
			const rawArm = this.#database.core.metaGet(armKey);
			if (rawArm !== undefined || state.pendingRoll === "context_budget") {
				const arm = rawArm === undefined ? undefined : parseContextBudgetArm(rawArm);
				const liveEpoch = this.#database.bindings.getSessionRecord(sessionOriginKey)?.epoch ?? 0;
				if (arm && arm.epoch === liveEpoch) {
					state.pendingRoll = "context_budget";
					state.lastContextTokens = arm.tokens;
				} else {
					this.#database.transaction(() => this.#database.core.metaDelete(armKey));
					if (state.pendingRoll === "context_budget") {
						state.pendingRoll = undefined;
						state.lastContextTokens = undefined;
						const threshold = this.#registry.get(monitor.monitorId)?.contextRollTokens;
						console.info(
							`monitor session size roll disarmed for ${sessionOriginKey} (monitor ${monitor.monitorId}): reason=context_budget context_tokens=${arm?.tokens ?? "unknown"}/${threshold ?? "unset"}`,
						);
					}
				}
			}
		}
		const reason = state.pendingRoll;
		if (!reason) {
			const handoff = this.#database.core.metaGet(handoffKey);
			if (handoff === undefined) return undefined;
			const epoch = parseRollHandoff(handoff);
			const liveEpoch = this.#database.bindings.getSessionRecord(sessionOriginKey)?.epoch ?? 0;
			if (epoch === undefined || epoch > liveEpoch) {
				this.#database.transaction(() => this.#database.core.metaDelete(handoffKey));
				return undefined;
			}
			const current = this.#registry.get(monitor.monitorId);
			if (!current) return undefined;
			return buildMonitorCompactionDigest({
				monitorName: current.name,
				instruction: current.instruction,
				notes: this.#recentAuthoredNotes(current),
			});
		}
		if (reason === "context_budget") {
			const contextRollTokens = this.#registry.get(monitor.monitorId)?.contextRollTokens;
			if (
				contextRollTokens === undefined ||
				state.lastContextTokens === undefined ||
				state.lastContextTokens < contextRollTokens
			) {
				this.#database.transaction(() => this.#database.core.metaDelete(armKey));
				state.pendingRoll = undefined;
				console.info(
					`monitor session size roll disarmed for ${sessionOriginKey} (monitor ${monitor.monitorId}): reason=context_budget context_tokens=${state.lastContextTokens ?? "unknown"}/${contextRollTokens ?? "unset"}`,
				);
				return undefined;
			}
			// Only open work can be redispatched through the live binding. Retained
			// terminal pointers recover by their own session and must not block a roll.
			const sessionId = this.#database.bindings.getSessionRecord(sessionOriginKey)?.sessionId;
			const savedTurns = new Set<string>();
			if (sessionId) {
				const openEventIds = new Set(this.#database.monitors.eventsOpen().map((row) => row.event_id));
				for (const key of this.#database.core.metaKeysInRange("monitor_authoring_turn:", "monitor_authoring_turn;")) {
					const raw = this.#database.core.metaGet(key);
					const turn = raw === undefined ? undefined : parseAuthoringTurnPointer(raw);
					if (turn?.sessionId === sessionId && turn.eventIds.some((eventId) => openEventIds.has(eventId)))
						savedTurns.add(turn.opRef);
				}
			}
			if (savedTurns.size) {
				console.info(
					`monitor session size roll deferred for ${sessionOriginKey} (monitor ${monitor.monitorId}): reason=context_budget saved_turns=${savedTurns.size}`,
				);
				return undefined;
			}
		}
		// Keep a still-starting create on its current scope, but don't let a create
		// that exceeded the same readiness budget used by SessionPort block recovery.
		const boundEpoch = this.#database.bindings.getSessionRecord(sessionOriginKey)?.epoch ?? 0;
		const pendingCreate = this.#hasPendingCreateIntent(sessionOriginKey, boundEpoch);
		const pendingCreateExceededReadiness =
			pendingCreate &&
			(this.#sessionPort.pendingSessionCreateExceededReadiness?.({ originKey: sessionOriginKey, epoch: boundEpoch }) ??
				false);
		if (pendingCreate && !pendingCreateExceededReadiness) {
			console.error(
				`monitor session roll blocked for ${sessionOriginKey} (monitor ${monitor.monitorId}): reason=${reason} pending_create=true epoch=${boundEpoch}`,
			);
			// A create still within its readiness budget may resolve under this scope.
			return undefined;
		}
		if (pendingCreateExceededReadiness)
			console.warn(
				`monitor session roll proceeding for ${sessionOriginKey} (monitor ${monitor.monitorId}): reason=${reason} pending_create=readiness_exceeded epoch=${boundEpoch}`,
			);

		// Build the digest BEFORE the roll: it reads durable authored notes, which
		// the roll does not touch, but reading first keeps the ordering obvious.
		const digest = buildMonitorCompactionDigest({
			monitorName: monitor.name,
			instruction: monitor.instruction,
			notes: this.#recentAuthoredNotes(monitor),
		});
		// bumpEpoch is the existing rotation primitive: epoch + 1 and turn_count 0.
		// The next broker-backed SessionPort bind mints a fresh session and
		// idempotency key for this monitor origin.
		const stalledSessionId =
			reason === "session_busy_stalled" ||
			reason === "session_prior_run_busy_stalled" ||
			reason === "session_submission_wedged" ||
			reason === "session_terminal_rebindable"
				? state.stalledSessionId
				: undefined;
		const savedAuthoringPointerForStalledSession =
			stalledSessionId !== undefined &&
			this.#database.core.metaKeysInRange("monitor_authoring_turn:", "monitor_authoring_turn;").some((key) => {
				const raw = this.#database.core.metaGet(key);
				return raw !== undefined && parseAuthoringTurnPointer(raw)?.sessionId === stalledSessionId;
			});
		if (reason === "session_terminal_rebindable" && savedAuthoringPointerForStalledSession) {
			// An unresolved authoring pointer may still have unaccounted effects in
			// the same worktree. Hold the roll and its pointer until the operation is
			// accounted (or proven never sent) before admitting successor work on a
			// fresh session binding.
			console.info(
				`monitor session roll blocked for ${sessionOriginKey} (monitor ${monitor.monitorId}): reason=${reason} saved_authoring_pointer=true epoch=${boundEpoch}`,
			);
			return undefined;
		}
		const rolledFromEpoch = boundEpoch;
		state.stalledSessionId = undefined;
		let rolledToEpoch = boundEpoch;
		this.#database.transaction((tx) => {
			if (reason === "context_budget") {
				const retired = this.#database.bindings.getSessionRecord(sessionOriginKey);
				if (retired?.sessionId) {
					const retiredSessionId = retired.sessionId;
					this.#database.core.metaSet(
						`monitor_retired_session:${sessionOriginKey}:${retiredSessionId}`,
						JSON.stringify({ sessionId: retiredSessionId, epoch: retired.epoch, retiredAt: this.#now() }),
					);
					for (const key of this.#database.core.metaKeysInRange("monitor_authoring_turn:", "monitor_authoring_turn;")) {
						const raw = this.#database.core.metaGet(key);
						const turn = raw === undefined ? undefined : parseAuthoringTurnPointer(raw);
						if (turn?.sessionId === retiredSessionId)
							this.#database.core.metaSet(key, JSON.stringify({ ...turn, sizeRolled: true }));
					}
				}
			}
			const epoch = this.#database.bindings.rotateEpoch(tx, sessionOriginKey, originRefJson);
			rolledToEpoch = epoch;
			this.#database.core.metaSet(handoffKey, JSON.stringify({ epoch, reason }));
			this.#database.core.metaDelete(monitorTerminalRebindArmKey(sessionOriginKey));
			this.#database.core.metaDelete(armKey);
			this.#database.core.metaDelete(monitorStalledBusyEvidenceKey(sessionOriginKey));
		});
		// A stalled session is still holding its wedged turn; nothing will prompt
		// it again now that the origin is bound to a new epoch, so end its host
		// rather than leave it occupying the runtime forever. Best-effort: the
		// roll already happened, and a refused kill only costs one idle host.
		if (stalledSessionId && this.#sessionPort.terminateHost) {
			void this.#sessionPort.terminateHost({ sessionId: stalledSessionId, repo: this.#repo }).then(
				(result) =>
					console.error(
						`monitor stalled session host for ${sessionOriginKey}: session=${stalledSessionId} outcome=${result.outcome}`,
					),
				() =>
					console.error(
						`monitor stalled session host for ${sessionOriginKey}: session=${stalledSessionId} outcome=error`,
					),
			);
		}
		state.pendingRoll = undefined;
		state.pendingCompactionVerification = undefined;
		state.lastRoll = reason;
		// The new epoch starts with a clean slate: the previous session's failure
		// evidence is about a session that no longer exists.
		state.contextFailures = 0;
		state.executorFailures = 0;
		state.orphanedExecutorFailures = 0;
		state.protocolFailures = 0;
		state.busyFailures = 0;
		state.stalledBusyEvidence = undefined;
		this.#persistStalledBusyEvidence(sessionOriginKey, undefined);
		state.priorRunBusyFailures = 0;
		// Rotation alone is not evidence that the next bind will succeed.
		state.turns = 0;
		state.lastContextTokens = undefined;
		console.info(
			`monitor session rolled for ${sessionOriginKey} (monitor ${monitor.monitorId}): reason=${reason} epoch=${rolledFromEpoch} -> ${rolledToEpoch} native_compaction=${state.nativeCompaction ?? "not_attempted"} digest=${digest.length}B.`,
		);
		return digest;
	}
	/**
	 * Newest authored notes for one monitor, newest first; the digest builder
	 * applies the note cap. Silent markers and contract restatements are skipped: the no-target
	 * path never classifies echoes, and an echo in the digest is exactly the
	 * example a fresh session would copy (#369).
	 */
	#recentAuthoredNotes(monitor: MonitorRecord): MonitorDigestNote[] {
		const notes: MonitorDigestNote[] = [];
		for (const row of this.#database.monitors.recentAuthoredNotes(
			monitor.monitorId,
			MONITOR_DIGEST_MAX_NOTES * DIGEST_NOTE_SCAN_FACTOR,
		)) {
			if (!row.deliver || this.#isContractEcho(monitor, row, row.note)) continue;
			notes.push({ eventType: row.event_type, firedAt: row.fired_at, note: row.note });
		}
		return notes;
	}
	/**
	 * Renews every held lease on an interval (TTL/3) so the claim stays live for
	 * the duration of a long authoring turn without extending unboundedly after
	 * owner death. Returns a stop function.
	 */
	#startLeaseHeartbeat(eventIds: string[], leaseId: string, ttlMs: number): () => void {
		const timer = setInterval(
			() => {
				const now = this.#now();
				this.#database.transaction((tx) => {
					for (const eventId of eventIds) this.#database.monitors.eventRenewLease(tx, eventId, leaseId, ttlMs, now);
				});
			},
			Math.max(1000, Math.floor(ttlMs / 3)),
		);
		timer.unref?.();
		return () => clearInterval(timer);
	}
	#author(
		eventId: string,
		note: string,
		deliver: boolean,
		row?: Pick<MonitorEventDbRow, "event_id" | "monitor_id" | "event_type" | "payload_json" | "fired_at">,
	): void {
		const eventRow = row ?? this.#database.monitors.eventGet(eventId);
		if (!eventRow) return;
		// Recovered persisted output predates the current leading-marker rule;
		// reclassify it before this recovery route can admit a delivery.
		deliver &&= !isSilentOutput(note);
		const monitor = this.#registry.get(eventRow.monitor_id);
		const reportable = Boolean(monitor?.reportTo && this.#isReportableResult(monitor, eventRow, note, deliver));
		const intentId = `monitor-event-intent:${eventId}`;
		let recovered: ChatMessagePayload | undefined;
		let terminalStage: "contract_unmet" | "failed_no_retry" | "authored_no_delivery" | undefined;
		let intentInserted = false;
		let reportInserted = false;
		const result = this.#database.transaction((tx) => {
			const updated = this.#database.monitors.authorFenced(tx, eventId, "", note, deliver);
			if (updated) {
				// Row was successfully updated: create/update intent with new note and enqueue report.
				if (!this.#database.memory.get(intentId)) {
					this.#database.memory.createIntent(tx, {
						id: intentId,
						kind: "monitor-event",
						payloadJson: JSON.stringify({
							kind: "monitor-event",
							identity: `monitor-event:${eventId}`,
							originRefJson: JSON.stringify(eventTypeOrigin(eventRow.event_type)),
							userText: `Monitor event ${eventId}: ${eventRow.event_type}`,
							replyText: note,
							deliver,
						}),
					});
					intentInserted = true;
				}
				if (reportable && monitor) reportInserted = this.#enqueueMonitorReport(tx, monitor, eventRow, note);
			} else {
				// Row update failed (authorFenced returned false): persisted output
				// already exists and is immutable (snowykr on #842). The STORED
				// answer is authoritative — never the fresh note. Restore a missing
				// memory intent from the stored answer, re-enqueue the STORED answer
				// for its reportTo delivery (the report message id is deterministic,
				// so a duplicate enqueue is a no-op), and repair the stage
				// regression: a failed/dispatched row that already holds output
				// settles immediately for silence or report-only delivery.
				const storedOutput = this.#database.monitors.authoredOutput(eventId);
				if (storedOutput === undefined) return false;
				const storedDeliver =
					this.#database.monitors.authoredDeliver(eventId) === true && !isSilentOutput(storedOutput);
				// The stored output is authoritative and immutable, so this event no
				// longer needs its authoring-turn pointer for recovery. Retire only this
				// event's captured pointer; unfinished batch siblings keep theirs (and
				// any shared busy-refusal proof) until they recover.
				const savedPointer = this.#database.core.metaGet(authoringTurnKey(eventId));
				if (savedPointer !== undefined) this.#forgetAuthoringTurn(tx, [eventId], savedPointer);
				if (!this.#database.memory.coversEvent(eventId)) {
					this.#database.memory.createIntent(tx, {
						id: intentId,
						kind: "monitor-event",
						payloadJson: JSON.stringify({
							kind: "monitor-event",
							identity: `monitor-event:${eventId}`,
							originRefJson: JSON.stringify(eventTypeOrigin(eventRow.event_type)),
							userText: `Monitor event ${eventId}: ${eventRow.event_type}`,
							replyText: storedOutput,
							deliver: storedDeliver,
						}),
					});
					intentInserted = true;
				}
				const current = this.#database.monitors.eventGet(eventId);
				if (!current) return false;
				const regressed = ["admitted", "batched", "dispatched", "failed"].includes(current.stage);
				if (!regressed && current.stage !== "authored") return false;
				if (!storedDeliver) {
					terminalStage = "authored_no_delivery";
					console.info(`monitor note suppressed event=${eventId} monitor=${eventRow.monitor_id} reason=silent`);
					this.#database.monitors.eventUpdate(tx, eventId, terminalStage);
					return false;
				}
				const target = monitor ? resolvePublicationTarget(monitor, this.#ownerTarget) : this.#ownerTarget;
				let batchId = current.batch_id;
				const needsDelivery = !batchId || !this.#database.outbox.hasForTurn(batchId);
				const storedFact = this.#database.monitors.authoredFact(eventId);
				// An admitted delivery can still settle after its monitor disappears.
				if (!monitor && needsDelivery) {
					if (
						this.#database.monitors.eventTerminalFail(
							tx,
							eventId,
							"monitor_invalid",
							"dispatch setup failed (monitor_invalid)",
						)
					)
						terminalStage = "failed_no_retry";
					return false;
				}
				// A crash can leave an answer persisted before live echo classification.
				// Don't reclassify a delivery already admitted under an earlier contract.
				if (monitor && target && this.#isContractEcho(monitor, eventRow, storedOutput)) {
					if (needsDelivery) {
						this.#database.monitors.eventUpdate(tx, eventId, "contract_unmet");
						this.#database.monitors.failureRecord(tx, eventId, ECHO_FAILURE_CODE, ECHO_FAILURE_DETAIL);
						terminalStage = "contract_unmet";
						return false;
					}
				} else if (monitor?.reportTo) {
					reportInserted = this.#enqueueMonitorReport(tx, monitor, eventRow, storedOutput);
				}
				// Match live dispatch even without a report. A removed target
				// must not supersede an already queued delivery.
				if (monitor && !target && needsDelivery) {
					terminalStage = "authored_no_delivery";
					this.#database.monitors.eventUpdate(tx, eventId, terminalStage);
					return false;
				}
				if (monitor && target && needsDelivery) {
					// Give each repaired event its own turn so an acknowledgement
					// cannot settle siblings still missing their delivery.
					batchId = crypto.randomUUID();
					const deliveryId = crypto.randomUUID();
					const audience = originKey(target.origin);
					if (
						storedFact &&
						!this.#database.outbox.reserveMonitorFact(
							tx,
							deliveryId,
							monitor.monitorId,
							audience,
							storedFact.factKey,
							storedFact.revision,
						)
					) {
						terminalStage = "authored_no_delivery";
						this.#database.monitors.eventUpdate(tx, eventId, terminalStage);
						return false;
					}
					recovered = monitorDelivery(target, target.origin, batchId, deliveryId, storedOutput);
					this.#database.outbox.enqueue(
						tx,
						{
							deliveryId,
							turnId: batchId,
							originKey: audience,
							payloadJson: JSON.stringify(recovered),
						},
						this.#now(),
					);
				}
				if (regressed || recovered) this.#database.monitors.eventUpdate(tx, eventId, "authored", batchId);
			}
			return updated;
		});
		if (recovered?.deliveryId) {
			this.#delivery.markInflight(recovered.deliveryId);
			this.#deliver?.(recovered);
		}
		// Pending delivery can span many sweeps. Wake each queue only on admission.
		if (intentInserted) this.#memory.enqueueExistingId(intentId);
		if (reportInserted && monitor?.reportTo) this.#notifyMonitorReport(monitor.reportTo);
		if (terminalStage) this.#emitStage(eventRow, terminalStage);
		if (result) {
			if (!deliver)
				console.info(`monitor note suppressed event=${eventId} monitor=${eventRow.monitor_id} reason=silent`);
			this.#emitStage(eventRow, deliver ? "authored" : "authored_no_delivery");
		}
	}
	/**
	 * A legacy intent without a stored `deliver` decision keeps the exact pre-decision
	 * silence rule: structured `replyText` is silent when blank or `isSilentOutput(replyText)`,
	 * while a bare string payload counts only when it is itself a silence token. New intents
	 * carry the explicit decision and never re-derive it from note text.
	 */
	#sweptIntentWasSilent(eventId: string): boolean {
		const intent = this.#database.memory.get(`monitor-event-intent:${eventId}`);
		if (!intent) return false;
		try {
			const parsed: unknown = JSON.parse(intent.payload_json);
			if (parsed !== null && typeof parsed === "object" && !Array.isArray(parsed)) {
				if (Object.hasOwn(parsed, "deliver")) {
					const deliver = (parsed as { deliver?: unknown }).deliver;
					return deliver === false;
				}
				const replyText = (parsed as { replyText?: unknown }).replyText;
				if (typeof replyText === "string") return replyText.trim() === "" || isSilentOutput(replyText);
				return false;
			}
			return typeof parsed === "string" && isSilentOutput(parsed);
		} catch {
			// A non-JSON payload says nothing about the note; never invent silence.
			return false;
		}
	}

	#recordReadinessSuccess(originKey: string): void {
		try {
			this.#onReadinessSuccess?.({ originKey, at: this.#now() });
		} catch {
			console.error("monitor readiness observer failed");
		}
	}
	/** Keep the category's latest observation tied to a live monitor session, without renewing its TTL. */
	refreshBindReadiness(recoveredOrigin?: string): void {
		const now = this.#now();
		let removed: string | undefined;
		let latest: { originKey: string; at: number; detail: string } | undefined;
		for (const [key, evidence] of this.#degradedBindOrigins) {
			const monitor = this.#registry.get(evidence.monitorId);
			if (
				key === recoveredOrigin ||
				now < evidence.at ||
				now - evidence.at >= FUNCTIONAL_READINESS_WINDOW_MS ||
				!monitor?.enabled ||
				originKey(monitorOriginForEvent(monitor, evidence.eventType)) !== key
			) {
				this.#degradedBindOrigins.delete(key);
				removed = key;
			} else if (!latest || evidence.at >= latest.at) {
				latest = { originKey: key, at: evidence.at, detail: evidence.detail };
			}
		}
		if (latest) {
			if (removed) this.#recordReadinessFailure({ ...latest, code: "monitor_bind_degraded" });
			return;
		}
		const cleared = recoveredOrigin ?? removed;
		if (!cleared) return;
		try {
			this.#onFirstAttemptBindSuccess?.({ originKey: cleared, at: now });
		} catch {
			console.error("monitor readiness observer failed");
		}
	}
	#recordReadinessFailure(input: {
		readonly code: string;
		readonly detail: string;
		readonly originKey: string;
		readonly at: number;
	}): void {
		try {
			this.#onReadinessFailure?.(input);
		} catch {
			console.error("monitor readiness observer failed");
		}
	}
	#isReportableResult(
		monitor: MonitorRecord,
		event: Pick<MonitorEventDbRow, "event_id" | "event_type" | "payload_json" | "fired_at">,
		note: string,
		deliver: boolean,
	): boolean {
		if (!deliver) return false;
		if (!resolvePublicationTarget(monitor, this.#ownerTarget)) return true;
		return !this.#isContractEcho(monitor, event, note);
	}
	#isContractEcho(
		monitor: MonitorRecord,
		event: Pick<MonitorEventDbRow, "event_id" | "event_type" | "payload_json" | "fired_at">,
		note: string,
	): boolean {
		return isAuthoredEchoSuspected(monitor.instruction, note, {
			eventId: event.event_id,
			eventType: event.event_type,
			payload: event.payload_json,
			firedAt: event.fired_at,
		});
	}
	/** Reconcile before escalation; enqueue and claim share one transaction across restart. */
	reconcileCoverage(): void {
		for (const monitor of this.#registry.list()) {
			let notify = false;
			this.#database.transaction((tx) => {
				this.#database.monitors.reconcileCoverage(tx, monitor.monitorId);
				if (!monitor.reportTo) return;
				for (const gap of this.#database.monitors.coverage(monitor.monitorId).gaps) {
					if (!gap.remaining.length || gap.escalated) continue;
					if (!this.#database.monitors.claimCoverageEscalation(tx, monitor.monitorId, gap.eventId)) continue;
					this.#database.inbox.enqueue(tx, {
						messageId: `monitor-coverage:${gap.eventId}`,
						originKey: originKey(monitor.reportTo),
						originRefJson: JSON.stringify(monitor.reportTo),
						body: `Unresolved monitor coverage. Metadata only; not authority to replay effects. Monitor: ${monitor.monitorId}. Failure event: ${gap.eventId}. Intervals: ${JSON.stringify(gap.remaining)}. Inspect monitor coverage and reconcile with evidence.`,
						source: "lane_report",
					});
					notify = true;
				}
			});
			if (notify && monitor.reportTo) this.#notifyMonitorReport(monitor.reportTo);
		}
	}
	#enqueueMonitorReport(
		tx: WriteTx,
		monitor: MonitorRecord,
		event: { readonly event_id: string; readonly event_type: string },
		note: string,
	): boolean {
		const target = monitor.reportTo;
		if (!target) return false;
		return this.#database.inbox.enqueue(tx, {
			messageId: `${MONITOR_REPORT_MESSAGE_ID_PREFIX}${event.event_id}`,
			originKey: originKey(target),
			originRefJson: JSON.stringify(target),
			body: `Monitor ${JSON.stringify(monitor.name)} result for ${event.event_type} (${event.event_id}):\n\n${note}`,
			source: "lane_report",
		});
	}
	#notifyMonitorReport(target: OriginRef): void {
		if (!this.#notifyInbound) return;
		const key = originKey(target);
		try {
			void this.#notifyInbound(key).catch(() => {
				console.error(`monitor report notify failed origin=${key}`);
			});
		} catch {
			console.error(`monitor report notify failed origin=${key}`);
		}
	}
	#emitStage(row: { event_id: string; monitor_id: string; event_type: string; fired_at: string }, stage: string): void {
		this.#emit({
			eventId: row.event_id,
			monitorId: row.monitor_id,
			eventType: row.event_type,
			firedAt: row.fired_at,
			stage,
		});
	}
}

/**
 * A terminal transition that actually completed the turn. A refusal, max_tokens
 * stop, cancellation, or missing/unknown receipt is terminal for the operation
 * but produced no completed authoring result, and must never be delivered as
 * one. Shared by every recovery path that harvests a saved operation.
 */
function completedAuthoringTurn(status: StatusReport["status"]): boolean {
	return status.status === "terminal_ok" && projectOpState(status) === "completed";
}

/**
 * A terminal-but-unaccounted operation (#827): the runtime reported a terminal
 * transition while its receipt is missing or unknown, so the canonical projection
 * is `terminal_missing_receipt`/`terminal_uncertain` — an operator hold, never a
 * proven failure. A saved operation in this state keeps its identity until a
 * correlated receipt or durable no-send evidence resolves it. A CLI engine's turn
 * that ended without a result is held for the same reason.
 */
function isUnaccountedTerminal(status: StatusReport["status"]): boolean {
	return requiresOperatorHold(projectOpState(status)) || endedWithoutResult(status);
}

/**
 * Resolve only accounted failures. An error code describes the failure, not
 * whether execution ended; missing/unknown receipts retain the operator hold.
 * Replacing the session cannot supply end proof for the old operation (#918).
 */
function isResolvedFailure(status: StatusReport["status"]): boolean {
	return status.status === "failed" && !isUnaccountedTerminal(status);
}

/**
 * Verify that a failure is a durable no-send failure belonging to the specified operation (#742).
 * Checks both the code AND that the operation reference matches (sessionId + opRef).
 */
function isDurableNoSendFailureForOperation(
	failure: { readonly code: string; readonly session_id?: string | null; readonly op_ref?: string | null } | undefined,
	sessionId: string,
	opRef: string,
): boolean {
	if (!failure) return false;
	if (
		failure.code !== "session_busy" &&
		failure.code !== "session_busy_stalled" &&
		failure.code !== "session_submission_wedged" &&
		failure.code !== "session_host_unavailable"
	)
		return false;
	return failure.session_id === sessionId && failure.op_ref === opRef;
}

/**
 * True when the error is a bind-phase timeout or broker unavailability.
 * Issue #780: detect poisoned session keys where every bind for an epoch
 * times out and never recovers without a rebind.
 */
function isBindTimeoutError(error: unknown): boolean {
	if (error instanceof SessionReadinessTimeoutError) return true;
	const message = error instanceof Error ? error.message : String(error);
	return (
		(message.includes("timeout") || message.includes("timed out")) &&
		(message.includes("broker_unavailable") || message.includes("GjcCliUnavailableError"))
	);
}

function failureCode(error: unknown, failureClass: AuthoringFailureClass, phase: string): DispatchFailureCode {
	const step = phase === "request" ? sessionRequestStep(error) : undefined;
	if (
		error instanceof LastAssistantUnreadableError ||
		error instanceof AuthoringResultUnavailableError ||
		error instanceof TranscriptIncompleteError ||
		step === "last_assistant" ||
		(isRelayTransportFailure(error) && step === undefined)
	)
		return "authoring_result_unreadable";
	// Capacity expired before send() could create an intent. Only this step
	// proves non-admission; later timeouts must preserve the operation.
	if (step === "attach" && error instanceof SessionRequestTimeoutError) return "session_busy";
	if (isSessionHostUnavailable(error)) return "session_host_unavailable";
	if (isWedgedSubmissionError(error) || isPriorRunBusyTerminalFailure(error)) return "session_submission_wedged";
	if (error instanceof BrokerAuthorityError) return "broker_authority_refused";
	if (error instanceof SessionTerminalError || error instanceof SessionRequestTimeoutError)
		return "authoring_turn_failed";
	// Context exhaustion outranks the phase codes: it is the one class the safety
	// net acts on, and an operator must be able to see it in the event row.
	if (failureClass === "context") return "authoring_context_exhausted";
	// A malformed or off-contract body is a response-contract failure, not a
	// mystery internal error.
	if (failureClass === "protocol") return "authoring_response_invalid";
	// Executor class from here down, most specific first. An orphaned external
	// run outranks the aside timeout: the same message usually looks like a
	// timeout, but "external work is still running" is the actionable part. Both
	// get their own code so neither can ever be aggregated with context
	// exhaustion.
	if (isOrphanedExecutorFailure(error)) return "orphaned_executor";
	if (isAsideTimeoutFailure(error)) return "aside_timeout";
	// The session port waited for the runtime to go idle and it never did.
	// Nothing was sent, so the event replays cleanly on the next reconcile.
	if (isSessionBusy(error)) return "session_busy";
	// The busy wait ended on unchanged activity/transcript progress evidence.
	// Nothing was sent; its own code keeps it out of the busy instinct threshold
	// and out of the backoff-exempt ordinary busy path.
	if (error instanceof SessionBusyStalledError) return "session_busy_stalled";
	// Some SDK prompt-terminal failures arrive wrapped in an ordinary Error,
	// losing the top-level GjcCliError class while preserving the terminal code
	// in `cause`. Keep these on the authoring-failure path instead of collapsing
	// them into an opaque internal_error.
	if (phase === "request" && hasSdkPromptTerminalFailure(error)) return "authoring_turn_failed";
	// A structured SDK refusal is classified by the phase it interrupted: the
	// sanitized message no longer carries the verb name, and "internal_error"
	// hid every configure/request refusal (live: 169 rows in one day, all
	// GjcCliError exitCode 0 at #dispatchBatch, none actionable).
	if (error instanceof GjcCliError) {
		if (phase === "bind" || phase === "configure") return "session_bind_failed";
		if (phase === "request") return "authoring_turn_failed";
	}
	// Local queue congestion is a bind/configuration failure, not evidence of a poisoned session.
	if (isCliQueueTimeout(error) || isBrokerUnavailable(error)) {
		if (phase === "bind" || phase === "configure") return "session_bind_failed";
		if (phase === "request") return "authoring_turn_failed";
	}
	const message = error instanceof Error ? error.message : String(error);
	if (message.includes("session send") || message.includes("SessionPort")) return "authoring_turn_failed";
	if (message.includes("session bind")) return "session_bind_failed";
	// A bind-phase error with executor evidence in its message (the classifier's
	// timeout/tool markers) stays an executor failure: #recordAuthoringFailure
	// keeps feeding the executor bucket that deliberately never touches the
	// session. Everything else bind/configure is a bind failure, not an opaque
	// internal_error.
	if (failureClass === "executor" && /timeout|timed out|tool failed|external tool|lock/i.test(message))
		return "executor_failed";
	if (step !== undefined) return "authoring_turn_failed";
	if (phase === "bind" || phase === "configure") return "session_bind_failed";
	return "internal_error";
}

const PRIOR_RUN_BUSY_TERMINAL_REASON = "Timed out waiting for prior agent run to finish before prompting.";

function findSdkPromptTerminalFailure(
	error: unknown,
	matches: (fields: Record<string, unknown>) => boolean = () => true,
): Record<string, unknown> | undefined {
	const visit = (value: unknown, depth: number, seen: Set<object>): Record<string, unknown> | undefined => {
		if (depth > 4 || value === null || typeof value !== "object" || seen.has(value)) return undefined;
		seen.add(value);
		const fields = value as Record<string, unknown>;
		if (fields.code === "sdk_prompt_terminal_failed" && matches(fields)) return fields;
		for (const key of ["cause", "details", "error", "detail", "status"]) {
			const found = visit(fields[key], depth + 1, seen);
			if (found) return found;
		}
		return undefined;
	};
	return visit(error, 0, new Set());
}

function hasSdkPromptTerminalFailure(error: unknown): boolean {
	return findSdkPromptTerminalFailure(error) !== undefined;
}

/** Exact gjc terminal reason that means a previous agent run still owns the prompt queue. */
function isPriorRunBusyTerminalFailure(error: unknown): boolean {
	return (
		findSdkPromptTerminalFailure(error, (terminalFailure) =>
			[terminalFailure.reason, terminalFailure.message].some(
				(value) => typeof value === "string" && value.includes(PRIOR_RUN_BUSY_TERMINAL_REASON),
			),
		) !== undefined
	);
}

/**
 * A terminal failure at the submission phase whose cause is the agent runtime
 * itself: the runtime took the prompt but never got it into an agent
 * (`phase=submission`, category `agent_runtime`, provenance `agent_failed`).
 * Mirrors `isWedgedSubmission` in orchestrator/persona-session.ts, whose comment
 * records the measured shape: `Timed out waiting for prior agent run to finish
 * before prompting.` repeats on every later prompt to that session.
 *
 * Like a relay hello failure, this is positive pre-send evidence (nothing
 * started, nothing ran), so it is the one class of turn failure that justifies
 * rolling the session. Provider, transport and cancellation failures stay on
 * their session.
 */
function isWedgedSubmissionError(error: unknown): boolean {
	if (!(error instanceof SessionTerminalError)) return false;
	const status = error.status.status;
	const outcome = status.outcome;
	if (outcome?.phase !== "submission" || outcome.provenance !== "agent_failed" || outcome.category !== "agent_runtime")
		return false;
	return ![status.error?.code, outcome.code, outcome.providerCode].includes("aborted");
}

/**
 * Terminal turn errors whose remedy is a fresh session key rather than retrying
 * the bound session (issue #1026, regression of #13). Only trusted runtime-owned
 * session diagnostics count: `managed_append_identity_mismatch` (and other
 * rebindable runtime codes) means the session identity is condemned. A
 * provider-supplied code is not a session-health diagnosis, and a generic
 * post-start cancellation is a normal terminal outcome that proves nothing about
 * session poisoning, so neither can arm a roll.
 */
function terminalRebindCause(error: unknown): string | undefined {
	if (!(error instanceof SessionTerminalError)) return undefined;
	const status = error.status.status;
	if (status.status !== "failed" && status.status !== "terminal_ok") return undefined;
	// A missing or unknown receipt is not proof the operation ended. Rolling the
	// session would rotate the epoch while the prior operation's effects remain
	// unaccounted, admitting successor work in the same worktree (#827/#918/#1026).
	if (isUnaccountedTerminal(status)) return undefined;
	for (const code of [status.error?.code, status.outcome?.code]) if (isRebindableCode(code)) return code;
	return undefined;
}

/** Explicit pre-send failure rolls invalidate the old session's saved op context (#742). */
function isExplicitFailureRoll(reason: SessionRollReason | undefined): boolean {
	return (
		reason === "session_submission_wedged" ||
		reason === "session_busy_stalled" ||
		reason === "session_prior_run_busy_stalled" ||
		reason === "session_host_unavailable"
	);
}

/** Only positive evidence that the prompt was not sent can justify rolling a session. */
function isSessionHostUnavailable(error: unknown): boolean {
	if (error instanceof RelayHelloError) return true;
	const step = sessionRequestStep(error);
	if (error instanceof RelayRefusedError) return step === "attach" && error.code === "session_unavailable";
	return error instanceof RelayClosedError && step === "attach";
}

/**
 * The authoring turn frequently does real work (posts, files, tool calls) and
 * then answers in prose or a fenced ```json block around the array. A strict
 * JSON.parse of the whole reply marked those events failed even though the
 * side effect had happened (live: sns-x-v7 / sns-threads-v7 "failed_no_retry"
 * while the posts were up). Accept the whole reply as JSON, a fenced block, or
 * the last top-level [...] array in the text; anything else is still invalid.
 */
const COMMITTED_EVENT_FILE_SCAN_MAX_FILES = 4_000;
const COMMITTED_EVENT_FILE_SCAN_MAX_BYTES = 4 * 1024 * 1024;
const COMMITTED_EVENT_FILE_MAX_BYTES = 512 * 1024;

/**
 * Outcome of the committed-event-file scan. `complete: false` means the scan
 * stopped (file/byte limit, unreadable directory or file) before it could
 * prove absence, so an unmatched event is unknown, never "no side effect".
 */
export interface CommittedMonitorEventFileScan {
	readonly matches: ReadonlyMap<string, string>;
	readonly complete: boolean;
}

/** A path that no longer exists holds no committed event file, so absence stays proven. */
function isMissingPath(error: unknown): boolean {
	const code = (error as NodeJS.ErrnoException | undefined)?.code;
	return code === "ENOENT" || code === "ENOTDIR";
}

/**
 * Finds evidence under the workspace event axis that an authoring turn already
 * committed its outcome for any of these events. The axis root comes from the
 * memory registry, so a deployment that re-roots the built-in `events` axis is
 * scanned where it actually writes. A filename match requires the full event
 * id; an 8-character prefix is only a candidate (two UUIDs can share one) and
 * is held as ambiguous unless file content corroborates the full id. Directory
 * symlinks beneath the axis are followed the way memory traversal follows them,
 * with resolved-path bookkeeping so a link cycle cannot loop. Bounded so an
 * unreadable or huge memory corpus cannot stall failure settlement; a bounded
 * scan that could not finish reports `complete: false` instead of an empty map
 * that would read as proof of no committed side effect.
 */
export async function findCommittedMonitorEventFiles(
	repo: string,
	eventIds: readonly string[],
): Promise<CommittedMonitorEventFileScan> {
	const matches = new Map<string, string>();
	const targets = eventIds
		.filter((eventId) => eventId.length > 0)
		.map((eventId) => ({ eventId, id: eventId.toLowerCase(), prefix: eventId.slice(0, 8).toLowerCase() }));
	if (!targets.length) return { matches, complete: true };
	const unmatched = () => targets.filter((target) => !matches.has(target.eventId));
	let files = 0;
	let bytes = 0;
	let incomplete = false;
	// The built-in `events` axis can be re-rooted by `memory/axes.json`; scanning
	// the default path would then prove nothing. A registry that cannot be read
	// or resolved leaves absence unproven.
	let eventsAxisRoot: string;
	try {
		const registry = await loadRegistry(join(repo, "memory"));
		const eventsAxis = registry.byId("events");
		if (!eventsAxis) return { matches, complete: false };
		eventsAxisRoot = eventsAxis.root;
	} catch {
		return { matches, complete: false };
	}
	const pending = [`memory/${eventsAxisRoot}`];
	// Prefix-only filenames are candidates, never proof: two distinct UUIDs can
	// share the first eight characters, so an older event's file must not settle
	// the current one as committed. Content scanning is the corroboration.
	const prefixCandidates = new Set<string>();
	// Keyed by resolved path, not the logical one: a directory symlink is walked
	// like a real directory (memory traversal follows them too), and a link cycle
	// stops at the directory already scanned instead of recursing forever.
	const visited = new Set<string>();
	scan: while (pending.length > 0) {
		if (unmatched().length === 0) break;
		if (files >= COMMITTED_EVENT_FILE_SCAN_MAX_FILES || bytes >= COMMITTED_EVENT_FILE_SCAN_MAX_BYTES) {
			incomplete = true;
			break;
		}
		const relativeDir = pending.pop();
		if (!relativeDir) break;
		const absoluteDir = join(repo, ...relativeDir.split("/"));
		let canonicalDir: string;
		try {
			canonicalDir = await realpath(absoluteDir);
		} catch (resolveError) {
			// A vanished path holds no committed event file, so absence stays proven.
			if (!isMissingPath(resolveError)) incomplete = true;
			continue;
		}
		if (visited.has(canonicalDir)) continue;
		visited.add(canonicalDir);
		const entries = await readdir(absoluteDir, { withFileTypes: true }).catch((error: unknown) => {
			if (!isMissingPath(error)) incomplete = true;
			return undefined;
		});
		if (!entries) continue;
		for (const entry of entries) {
			if (files >= COMMITTED_EVENT_FILE_SCAN_MAX_FILES) {
				incomplete = true;
				break scan;
			}
			files++;
			const relative = `${relativeDir}/${entry.name}`;
			const absolute = join(absoluteDir, entry.name);
			// `Dirent` reports a symlink as neither file nor directory, so resolve
			// its target instead of silently skipping whatever the link holds.
			let directoryEntry = entry.isDirectory();
			let fileEntry = entry.isFile();
			if (!directoryEntry && !fileEntry && entry.isSymbolicLink()) {
				try {
					const target = await stat(absolute);
					directoryEntry = target.isDirectory();
					fileEntry = target.isFile();
				} catch (linkError) {
					// A broken link holds nothing to walk into or scan. Any other failure
					// means the link's contents stay unproven.
					if (!isMissingPath(linkError)) incomplete = true;
					continue;
				}
			}
			if (directoryEntry) {
				pending.push(relative);
				continue;
			}
			if (!fileEntry) continue;
			const lowerName = entry.name.toLowerCase();
			for (const target of unmatched()) {
				if (lowerName.includes(target.id)) matches.set(target.eventId, relative);
				else if (target.prefix.length === 8 && lowerName.includes(target.prefix) && lowerName.includes("event"))
					prefixCandidates.add(target.eventId);
			}
			if (unmatched().length === 0) break scan;
			let size = 0;
			try {
				size = (await stat(absolute)).size;
			} catch (statError) {
				// Without a size the content cannot be searched for a generic filename.
				if (!isMissingPath(statError)) incomplete = true;
				continue;
			}
			if (size > COMMITTED_EVENT_FILE_MAX_BYTES) {
				incomplete = true;
				continue;
			}
			if (bytes + size > COMMITTED_EVENT_FILE_SCAN_MAX_BYTES) {
				// Scanning on for name matches is fine, but this file's content, and
				// any later content, stays unsearched.
				incomplete = true;
				continue;
			}
			try {
				const text = await readFile(absolute, "utf8");
				bytes += size;
				const lowerText = text.toLowerCase();
				for (const target of unmatched()) {
					if (lowerText.includes(target.id)) matches.set(target.eventId, relative);
				}
			} catch (readError) {
				// Unreadable files are not evidence of committed output, but they are
				// also not evidence that the turn wrote nothing.
				if (!isMissingPath(readError)) incomplete = true;
			}
		}
	}
	// A prefix candidate that no content corroborated is ambiguous. Treat it as
	// an incomplete scan so the event is held instead of terminally settled or
	// re-authored on the strength of another event's filename.
	for (const eventId of prefixCandidates) if (!matches.has(eventId)) incomplete = true;
	return { matches, complete: unmatched().length === 0 || !incomplete };
}

export function parseAuthoredArray(response: string): unknown {
	const text = response.trim();
	const attempts: string[] = [text];
	const fenced = [...text.matchAll(/```(?:json)?\s*([\s\S]*?)```/g)].map((m) => m[1]?.trim() ?? "");
	attempts.push(...fenced.reverse());
	// Every balanced top-level [...] span in the text, last first (the array
	// usually closes the reply); string contents are skipped so notes with
	// brackets do not split the span.
	const spans: string[] = [];
	for (let start = text.indexOf("["); start >= 0; start = text.indexOf("[", start + 1)) {
		let depth = 0;
		let inString = false;
		for (let i = start; i < text.length; i++) {
			const ch = text[i];
			if (inString) {
				if (ch === "\\") i++;
				else if (ch === '"') inString = false;
				continue;
			}
			if (ch === '"') inString = true;
			else if (ch === "[") depth++;
			else if (ch === "]" && --depth === 0) {
				spans.push(text.slice(start, i + 1));
				break;
			}
		}
	}
	attempts.push(...spans.reverse());
	let parsedNonArray = false;
	for (const candidate of attempts) {
		if (!candidate) continue;
		try {
			const parsed = JSON.parse(candidate) as unknown;
			if (Array.isArray(parsed)) return parsed;
			parsedNonArray = true;
		} catch {
			// Raw parser errors can echo attacker-controlled response text.
		}
	}
	if (parsedNonArray) throw new Error("authoring response is not a JSON array");
	throw new Error("authoring response JSON is unparseable");
}

/** Failure code of an exhausted event given up on an unresolvable authoring turn (#702). */
const AUTHORING_TURN_UNRESOLVED = "authoring_turn_unresolved";
/**
 * Restart-fair scan position for historical late-result recovery. One saved
 * operation is probed per sweep, so the scan advances a durable cursor instead
 * of holding every later candidate behind the first slow status read.
 */
const AUTHORING_RECOVERY_CURSOR = "monitor_authoring_recovery_cursor";
const STALLED_BUSY_EVIDENCE_PREFIX = "monitor_stalled_busy:";

/** Durable pointer from an event to the authoring turn its last dispatch started (#187). */
function authoringTurnKey(eventId: string): string {
	return `monitor_authoring_turn:${eventId}`;
}

function monitorRollHandoffKey(sessionOriginKey: string): string {
	return `monitor_roll_handoff:${sessionOriginKey}`;
}

function monitorTerminalRebindArmKey(sessionOriginKey: string): string {
	return `monitor_terminal_rebind_arm:${sessionOriginKey}`;
}

function monitorContextBudgetArmKey(sessionOriginKey: string): string {
	return `monitor_context_budget_arm:${sessionOriginKey}`;
}

function monitorStalledBusyEvidenceKey(sessionOriginKey: string): string {
	return `${STALLED_BUSY_EVIDENCE_PREFIX}${sessionOriginKey}`;
}

interface RetiredSession {
	sessionId: string;
	epoch: number;
	retiredAt: number;
	lastAttemptAt?: number;
	phase?: "closing";
	closeStartedAt?: number;
}

interface PendingRetiredSession {
	key: string;
	raw: string;
	record: RetiredSession;
	sessionOriginKey: string;
}

function parseRetiredSession(raw: string): RetiredSession | undefined {
	try {
		const value: unknown = JSON.parse(raw);
		if (!value || typeof value !== "object") return undefined;
		const { sessionId, epoch, retiredAt, lastAttemptAt, phase, closeStartedAt } = value as Record<string, unknown>;
		if (typeof sessionId !== "string" || !sessionId) return undefined;
		if (typeof epoch !== "number" || !Number.isSafeInteger(epoch) || epoch < 0) return undefined;
		if (typeof retiredAt !== "number" || !Number.isFinite(retiredAt) || retiredAt < 0) return undefined;
		if (
			lastAttemptAt !== undefined &&
			(typeof lastAttemptAt !== "number" || !Number.isSafeInteger(lastAttemptAt) || lastAttemptAt < 0)
		)
			return undefined;
		if (phase !== undefined && phase !== "closing") return undefined;
		if (
			phase === "closing" &&
			(typeof closeStartedAt !== "number" || !Number.isFinite(closeStartedAt) || closeStartedAt < 0)
		)
			return undefined;
		return {
			sessionId,
			epoch,
			retiredAt,
			lastAttemptAt,
			phase,
			...(phase === "closing" ? { closeStartedAt: closeStartedAt as number } : {}),
		};
	} catch {
		return undefined;
	}
}

function parseContextBudgetArm(raw: string): { epoch: number; tokens: number } | undefined {
	try {
		const value: unknown = JSON.parse(raw);
		if (!value || typeof value !== "object") return undefined;
		const { epoch, tokens } = value as Record<string, unknown>;
		if (typeof epoch !== "number" || !Number.isSafeInteger(epoch) || epoch < 0) return undefined;
		if (typeof tokens !== "number" || !Number.isFinite(tokens) || tokens < 0) return undefined;
		return { epoch, tokens };
	} catch {
		return undefined;
	}
}

function parseStalledBusyEvidence(raw: string): StalledBusyEvidence | undefined {
	try {
		const value: unknown = JSON.parse(raw);
		if (!value || typeof value !== "object") return undefined;
		const { sessionId, epoch, progress, protectedUntil, since, refusals } = value as Record<string, unknown>;
		if (typeof sessionId !== "string" || !sessionId) return undefined;
		if (typeof epoch !== "number" || !Number.isSafeInteger(epoch) || epoch < 0) return undefined;
		if (typeof progress !== "string" || !progress.trim()) return undefined;
		if (
			protectedUntil !== undefined &&
			(typeof protectedUntil !== "number" || !Number.isFinite(protectedUntil) || protectedUntil < 0)
		)
			return undefined;
		if (typeof since !== "number" || !Number.isFinite(since) || since < 0) return undefined;
		if (typeof refusals !== "number" || !Number.isSafeInteger(refusals) || refusals < 1) return undefined;
		return {
			sessionId,
			epoch,
			progress,
			protectedUntil: protectedUntil as number | undefined,
			since,
			refusals,
		};
	} catch {
		return undefined;
	}
}

function parseRollHandoff(raw: string | undefined): number | undefined {
	if (raw === undefined) return undefined;
	try {
		const value: unknown = JSON.parse(raw);
		if (!value || typeof value !== "object") return undefined;
		const epoch = (value as Record<string, unknown>).epoch;
		return typeof epoch === "number" && Number.isInteger(epoch) && epoch >= 0 ? epoch : undefined;
	} catch {
		return undefined;
	}
}

function parseTerminalRebindRecovery(
	raw: string,
):
	| { readonly retiredSessionId: string; readonly epoch: number; readonly reason: "session_terminal_rebindable" }
	| undefined {
	try {
		const value: unknown = JSON.parse(raw);
		if (!value || typeof value !== "object") return undefined;
		const record = value as Record<string, unknown>;
		if (
			record.reason !== "session_terminal_rebindable" ||
			typeof record.retiredSessionId !== "string" ||
			!record.retiredSessionId ||
			typeof record.epoch !== "number" ||
			!Number.isInteger(record.epoch) ||
			record.epoch < 0
		)
			return undefined;
		return { retiredSessionId: record.retiredSessionId, epoch: record.epoch, reason: "session_terminal_rebindable" };
	} catch {
		return undefined;
	}
}

function parseAuthoringTurnPointer(raw: string): AuthoringTurnPointer | undefined {
	let value: unknown;
	try {
		value = JSON.parse(raw);
	} catch {
		return undefined;
	}
	if (!value || typeof value !== "object") return undefined;
	const record = value as Record<string, unknown>;
	const eventIds = record.eventIds;
	if (
		typeof record.sessionId !== "string" ||
		!record.sessionId ||
		typeof record.opRef !== "string" ||
		!record.opRef ||
		!Array.isArray(eventIds) ||
		eventIds.length === 0 ||
		!eventIds.every((eventId): eventId is string => typeof eventId === "string" && eventId.length > 0) ||
		new Set(eventIds).size !== eventIds.length
	)
		return undefined;
	return {
		sessionId: record.sessionId,
		opRef: record.opRef,
		eventIds,
		...(typeof record.manualCron === "boolean" ? { manualCron: record.manualCron } : {}),
		...(record.sizeRolled === true ? { sizeRolled: true } : {}),
		...(record.explicitDeliver === true ? { explicitDeliver: true as const } : {}),
	};
}

function sameAuthoringTurn(left: AuthoringTurnPointer, right: AuthoringTurnPointer): boolean {
	return (
		left.sessionId === right.sessionId &&
		left.opRef === right.opRef &&
		left.eventIds.length === right.eventIds.length &&
		left.eventIds.every((eventId) => right.eventIds.includes(eventId))
	);
}

function monitorDelivery(
	target: MonitorChannelTarget,
	origin: OriginRef,
	turnId: string,
	deliveryId: string,
	text: string,
): ChatMessagePayload {
	const mentions = (target.mentionUserIds ?? []).map((id) => `<@${id}>`).join(" ");
	return { turnId, origin, role: "assistant", text: mentions ? `${mentions} ${text}` : text, final: true, deliveryId };
}

function monitorOriginForEvent(monitor: MonitorRecord, eventType: string): OriginRef {
	return monitorSessionOrigin(
		monitor.monitorId,
		monitor.eventTypes.includes(eventType) ? eventType : CATCH_ALL_EVENT_ORIGIN.conversationId,
	);
}

function sessionOriginKeyForEvent(monitor: MonitorRecord, eventType: string): string | undefined {
	try {
		return originKey(monitorOriginForEvent(monitor, eventType));
	} catch {
		return undefined;
	}
}

function monitorReadinessOriginKey(monitorId: string): string {
	return originKey(monitorSessionOrigin(monitorId, CATCH_ALL_EVENT_ORIGIN.conversationId));
}

function cliFailureDiagnostic(error: unknown): {
	operation?: string;
	cliSubcommand?: string;
	queueWaitMs?: number;
	queueLength?: number;
	poolOccupancy?: number;
	poolSize?: number;
} {
	const fields = error !== null && typeof error === "object" ? (error as Record<string, unknown>) : {};
	const message = error instanceof Error ? error.message : "";
	const numberValue = (value: unknown): number | undefined => {
		const number = typeof value === "number" ? value : typeof value === "string" ? Number(value) : Number.NaN;
		return Number.isSafeInteger(number) && number >= 0 ? number : undefined;
	};
	const numberFromMessage = (pattern: RegExp): number | undefined => numberValue(message.match(pattern)?.[1]);
	const operation =
		typeof fields.operation === "string"
			? fields.operation
			: message.match(/\boperation=([a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)*)\b/)?.[1];
	const cliSubcommand = message.match(/\bcliSubcommand="([a-z][a-z0-9_]*(?: [a-z][a-z0-9_]*)?)"/)?.[1];
	const occupancy = message.match(/\boccupancy=(\d+)(?:\/(\d+))?/);
	const queueWaitMs = numberValue(fields.queueWaitMs) ?? numberFromMessage(/\bqueueWaitMs=(\d+)\b/);
	const queueLength = numberValue(fields.queueLength) ?? numberFromMessage(/\bqueue=(\d+)\b/);
	const poolOccupancy = numberValue(fields.poolOccupancy) ?? numberValue(occupancy?.[1]);
	const poolSize = numberValue(fields.poolSize) ?? numberValue(occupancy?.[2]);
	return {
		...(operation && /^[a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)*$/.test(operation) ? { operation } : {}),
		...(cliSubcommand ? { cliSubcommand } : {}),
		...(queueWaitMs !== undefined ? { queueWaitMs } : {}),
		...(queueLength !== undefined ? { queueLength } : {}),
		...(poolOccupancy !== undefined ? { poolOccupancy } : {}),
		...(poolSize !== undefined ? { poolSize } : {}),
	};
}

/** Extract a bounded, sanitized lower-level diagnosis without persisting raw error payloads. */
export function failureDetail(error: unknown): string {
	const object = (value: unknown): Record<string, unknown> =>
		value !== null && typeof value === "object" ? (value as Record<string, unknown>) : {};
	const fields = object(error);
	const report = object(fields.status);
	const terminal = object(report.status);
	const terminalError = object(terminal.error);
	const allowedClasses = new Set([
		"Error",
		"TypeError",
		"RangeError",
		"AggregateError",
		"TimeoutError",
		"GjcCliError",
		"GjcRuntimeError",
		"SessionTerminalError",
		"SessionRequestTimeoutError",
		"RebindCapExceededError",
		"RelayHelloError",
		"RelayRefusedError",
		"RelayClosedError",
		"RelayRequestTimeoutError",
		"TailCapacityError",
		"TranscriptIncompleteError",
		"OpRefError",
		"OpRefRejectedError",
		"GjcCliUnavailableError",
		"LastAssistantUnreadableError",
		"AuthoringResultUnavailableError",
		"BrokerAuthorityError",
		"ModelNotSelectedError",
		"SessionContractError",
	]);
	const allowedCodes = new Set([
		"broker_unavailable",
		"session_not_found",
		"session_closed",
		"session_expired",
		"session_terminal",
		"session_unavailable",
		"operation_not_found",
		"timeout",
		"deadline_exceeded",
		"internal_error",
		"context_length_exceeded",
		"rebind_cap_exceeded",
		"busy",
		"client_ref_conflict",
		"terminal_uncertain",
		"uncertain_after_send",
		"spawn_failed",
		"invalid_request",
		"resource_gone",
		"usage",
		"relay_hello_missing",
		"relay_closed",
		"relay_timeout",
		"cutover_required",
		"authority_mismatch",
		"unowned_session",
		"old_work_open",
		"quarantined",
		"invalid_authority",
		"last_assistant_not_json",
		"last_assistant_no_page",
		"last_assistant_no_items",
		"last_assistant_null_item",
		"last_assistant_non_text_item",
		"model_not_selected",
		"output_pending",
		"transport_error",
		"output_unavailable",
		"invalid_evidence",
		"identity_mismatch",
		"incomplete_body",
		"managed_append_identity_mismatch",
		"resume_unusable",
		"idempotency_conflict",
	]);
	const rawName = error instanceof Error ? error.constructor.name : typeof error;
	const name = allowedClasses.has(rawName) ? rawName : error instanceof Error ? "Error" : "unknown";
	// An unlisted Error subclass (for example a launcher's policy refusal) is still
	// named, as a bare identifier: without it the row says only `Error` (#702).
	const foreignClass =
		name === "Error" && rawName !== "Error" && /^[A-Z][A-Za-z0-9]{0,63}$/.test(rawName) ? rawName : undefined;
	// Codes and classifiers the SDK itself produced (envelope error code, terminal
	// error code, outcome classifiers) are bounded machine tokens. A top-level
	// `code` on a listed class stays on the explicit allowlist; an unlisted
	// subclass keeps its code only as a sanitized snake_case token. Nested cause
	// codes and their redacted, length-bounded message are surfaced separately.
	const sdkToken = (value: unknown): string | undefined =>
		typeof value === "string" && /^[a-z][a-z0-9_]{0,63}$/.test(value) ? value : undefined;
	const nestedCauses = (value: unknown): Record<string, unknown>[] => {
		const found: Record<string, unknown>[] = [];
		const seen = new Set<object>();
		const visit = (candidate: unknown, depth: number, inCause: boolean): void => {
			if (depth > 4) return;
			if (typeof candidate === "string") {
				if (inCause) found.push({ message: candidate });
				return;
			}
			if (candidate === null || typeof candidate !== "object" || seen.has(candidate)) return;
			seen.add(candidate);
			const fields = object(candidate);
			if (inCause) found.push(fields);
			for (const key of ["details", "error", "detail", "status", "outcome", "cause"])
				visit(fields[key], depth + 1, inCause || key === "cause");
		};
		visit(value, 0, false);
		return found;
	};
	const causes = nestedCauses(error);
	// Untrusted cause/detail codes and messages must not leak credential or
	// env-shaped tokens (#657), whether at the top level or inside a cause chain.
	const unsafeGenericMessage =
		/(?:^|[^A-Za-z0-9])(?:[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+|[A-Z]{6,}|[A-Za-z0-9_-]{32,})(?=$|[^A-Za-z0-9])/;
	const safeCode = (value: unknown): string | undefined => {
		const token = sdkToken(value);
		return token !== undefined && sanitizeDiagnostic(token) === token && !unsafeGenericMessage.test(token)
			? token
			: undefined;
	};
	const causeCode = causes
		.slice()
		.reverse()
		.map((fields) => safeCode(fields.code))
		.find((candidate) => candidate !== undefined);
	const safeMessage = (value: unknown): string | undefined => {
		if (typeof value !== "string") return undefined;
		const cleaned = sanitizeDiagnosticDetail(value, 128);
		if (!cleaned || cleaned === causeCode) return undefined;
		return cleaned;
	};
	// A plain Error's top-level message is only a fallback when a cause chain
	// exists without a message. Fixed-text classes keep their messages
	// unconditionally; a cause-less plain Error stays body-free (public-safe).
	const genericMessage = (value: unknown): string | undefined => {
		const cleaned = safeMessage(value);
		if (!cleaned || unsafeGenericMessage.test(cleaned)) return undefined;
		return cleaned;
	};
	// Named classes that build their message from fixed text and numbers are
	// safe to record directly. Other classes can carry operation ids or remote
	// text (SessionTerminalError, RelayRefusedError, unlisted subclasses).
	const messageSourceClasses = new Set(["RelayHelloError", "ModelNotSelectedError", "SessionContractError"]);
	const topLevelMessage = (): string | undefined => {
		if (!(error instanceof Error)) return undefined;
		if (messageSourceClasses.has(name)) return safeMessage(error.message);
		return rawName === "Error" && causes.length > 0 ? genericMessage(error.message) : undefined;
	};
	const message =
		causes
			.slice()
			.reverse()
			.flatMap((fields) => [fields.runtimeMessage, fields.message, fields.reason, fields.detail])
			.map(genericMessage)
			.find((candidate) => candidate !== undefined) ?? topLevelMessage();
	const outcomeBody = object(terminal.outcome);
	// #178: a GjcCliError carries the SDK envelope code in `details`, and a
	// terminal status carries it in `error.code` or `outcome.code`. Those are the
	// only facts that tell a deadline kill from a provider refusal.
	const code =
		(typeof fields.code === "string" && allowedCodes.has(fields.code) ? fields.code : undefined) ??
		(foreignClass ? safeCode(fields.code) : undefined) ??
		sdkToken(terminalError.code) ??
		sdkToken(outcomeBody.code) ??
		(error instanceof GjcCliError ? sdkToken(envelopeErrorCode(error.details)) : undefined);
	// A GjcCliError with exit status 0 is a structured `{ok:false}` envelope
	// refusal (or an unparseable success print), not a process failure; recording
	// `exitCode: 0` on a failure row reads as "the CLI succeeded" (#178).
	const transport =
		error instanceof GjcCliError && error.exitCode === 0
			? error.details !== null && typeof error.details === "object"
				? "envelope"
				: "malformed_envelope"
			: undefined;
	const exitCode = transport ? undefined : fields.exitCode;
	const outcome: Record<string, string> = {};
	for (const key of ["kind", "reason", "providerCode", "phase", "category", "provenance"]) {
		const value = sdkToken(outcomeBody[key]);
		if (value) outcome[key] = value;
	}
	// A request-wait timeout says where the operation was when the wait gave up.
	const lastStatus = sdkToken(object(object(fields.lastStatus).status).status);
	const signal = fields.signal;
	const status = terminal.status;
	const outerMessage = error instanceof Error ? error.message : "";
	const cause = /Database has closed|closed database/i.test(outerMessage)
		? "database_closed"
		: /SQLITE_BUSY|database is locked/i.test(outerMessage)
			? "database_busy"
			: /timed out|timeout/i.test(outerMessage)
				? "timeout"
				: undefined;
	const frameNames = ["withTransaction", "#dispatchBatch", "monitorEventFencedFail", "request", "bind"];
	const frame =
		error instanceof Error && error.stack
			? frameNames.find((candidate) => error.stack?.split("\n").some((line) => line.includes(candidate)))
			: undefined;
	const step = sessionRequestStep(error);
	return JSON.stringify({
		class: name,
		...(foreignClass ? { foreignClass } : {}),
		...(step ? { step } : {}),
		...(code ? { code } : {}),
		...(transport ? { transport } : {}),
		...(typeof exitCode === "number" && Number.isInteger(exitCode) && exitCode >= 0 && exitCode <= 255
			? { exitCode }
			: {}),
		...(typeof signal === "string" && ["SIGTERM", "SIGKILL", "SIGABRT", "SIGSEGV", "SIGINT"].includes(signal)
			? { signal }
			: {}),
		...(typeof status === "string" && ["failed", "cancelled", "completed", "aborted"].includes(status)
			? { terminal: status }
			: {}),
		...(Object.keys(outcome).length ? { outcome } : {}),
		...(lastStatus ? { lastStatus } : {}),
		...(cause ? { cause } : {}),
		...(frame ? { frame } : {}),
		...(causeCode && causeCode !== code ? { causeCode } : {}),
		...(message ? { message } : {}),
	});
}

/** Generates a type-tagged unique identity for a model selection to avoid cache collisions. */
function selectIdentity(selection: GjcModelSelection | undefined): string {
	if (selection === undefined) return "undefined";
	if (typeof selection === "string") return `string:${selection}`;
	return `object:preset:${selection.preset}`;
}

/** Converts a model selection to its user-visible selector format. */
function modelSelector(selection: GjcModelSelection | undefined): string {
	if (selection === undefined) return "undefined";
	if (typeof selection === "string") return selection;
	return `preset:${selection.preset}`;
}
