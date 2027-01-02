import { createHash, randomUUID } from "node:crypto";
import type { LogLevel } from "@gajae-gateway/log";
import {
	type GatewayHoldReport,
	type PendingLegacyThreadRoot,
	type PromptImage,
	SILENCE_TOKENS,
} from "@gajae-gateway/protocol";
import {
	assertControlAllowed,
	assertValidOpRef,
	type BrokerSession,
	CLIENT_REF_CONFLICT_CODE,
	decideRecovery,
	GjcCliError,
	type HoldKind,
	isOpRefRejection,
	isTerminalStatus,
	OpRefRejectedError,
	type PromptStatus,
	projectOpState,
	type StatusReport,
} from "@gajae-gateway/subsession";
import {
	DEFAULT_SESSIONS_BUSY_STALL_MS,
	DEFAULT_SESSIONS_IDLE_RETIRE_MS,
	DEFAULT_SESSIONS_MAX_LIVE_HOSTS,
	DEFAULT_SESSIONS_RETIRED_HOLD_ABANDON_MS,
	DEFAULT_SESSIONS_UNRESOLVED_HOLD_MS,
	type GjcModelSelection,
	type GjcServiceTier,
	type SessionHostConfig,
} from "../config";
import { conversationLanguageInstruction } from "../server/conversation-language";
import {
	EN_CATALOG,
	isLegacyTerminalFallbackNotice,
	LocalizationResolver,
	type SupportedLocale,
} from "../server/localization";
import { BrokerAuthorityError, type Store } from "../store";
import {
	editedOriginalId,
	type InboundMessageRow,
	type InboundTurn,
	type InboxReconciliationReceipt,
	inboxReconciliationKey,
	SUMMON_MIRROR_CLAIM_KEY,
	type TerminalUnlinkedReason,
	terminalDeliveryIds,
} from "../store/groups/inbox";
import type { WriteTx } from "../store/tx";
import { type BrokerLivenessProbe, type BrokerLivenessVerdict, describeBindHold } from "./broker-liveness";
import type { FailedTurnEvidence } from "./failed-turn-evidence";
import { isSessionGoneCode } from "./gjc-contract";
import {
	type LimitResume,
	limitResumeAttempt,
	limitResumeDueAt,
	limitResumeKey,
	limitResumeMessageId,
	limitResumeOrigins,
	MAX_LIMIT_RESUMES,
	parseLimitResume,
} from "./limit-resume";
import { OBSERVER_SNAPSHOT_TIMEOUT_MS } from "./observer-snapshot";
import {
	failureFingerprint,
	GjcRuntimeError,
	isRebindableCode,
	sanitizeDiagnostic,
	sanitizeDiagnosticDetail,
} from "./rebind";
import {
	isDeliverableReply,
	isPermanentBindFailure,
	isPermanentRefusal,
	isSpeechGatedDeliverableReply,
	ModelNotSelectedError,
	ModelPartiallyAppliedError,
	modelRefusalCode,
	type SessionBinding,
	SessionBusyStalledError,
	type SessionContextUsage,
	type SessionExitReceipt,
	type SessionPort,
	type StopTurnOutcome,
	type TerminateHostOutcome,
} from "./session-port";
import {
	currentSweep,
	outsideSweep,
	SWEEP_MAILBOX_WAIT_MS,
	SWEEP_UNIT_SLOW_MS,
	SweepLimiter,
	type SweepTurn,
	SweepTurns,
	sweepControl,
} from "./sweep-limiter";
import {
	deterministicInterimDeliveryId,
	deterministicTerminalDeliveryId,
	isRelayTransportFailure,
	MAX_RELAY_REQUEST_FRAME_BYTES,
	RelayClosedError,
	TailCapacityError,
	type TailFrame,
	type TailHandle,
} from "./tail-runner";

export const DEFAULT_STALL_TIMEOUT_MS = 120_000;
/** Bound on waiting for a Discord adapter's startup recovery before admitting legacy roots anyway. */
const LEGACY_DISCORD_ROOT_ADAPTER_WAIT_MS = 30_000;

/**
 * A base-version Discord adapter could queue a channel mention under the parent
 * channel even though its thread existed. Only numeric Discord snowflakes can
 * be thread starters, and only an unbound pending mention root is eligible for
 * startup reconciliation coordination.
 */
function parseOriginObject(json: string): Record<string, unknown> | undefined {
	try {
		const parsed: unknown = JSON.parse(json);
		return typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)
			? (parsed as Record<string, unknown>)
			: undefined;
	} catch {
		return undefined;
	}
}

function legacyDiscordThreadRootChannelId(row: InboundMessageRow): string | undefined {
	const origin = parseOriginObject(row.origin_ref_json);
	if (origin?.platform !== "discord" || origin.kind !== "channel") return undefined;
	return typeof origin.conversationId === "string" && origin.conversationId.length > 0
		? origin.conversationId
		: undefined;
}

function isLegacyDiscordThreadRoot(row: InboundMessageRow): boolean {
	if (row.source !== "platform" || row.state !== "pending") return false;
	if (
		row.turn_role !== null ||
		row.turn_epoch !== null ||
		row.turn_state !== null ||
		row.turn_op_ref !== null ||
		row.bound_session_id !== null ||
		row.dispatched_at !== null
	)
		return false;
	if (!/^\d+$/.test(row.message_id)) return false;
	let origin: unknown;
	try {
		origin = JSON.parse(row.origin_ref_json);
	} catch {
		return false;
	}
	if (typeof origin !== "object" || origin === null) return false;
	const parsedOrigin = origin as { readonly platform?: unknown; readonly kind?: unknown };
	if (parsedOrigin.platform !== "discord" || parsedOrigin.kind !== "channel") return false;
	if (row.engagement_json === null) return false;
	let engagement: unknown;
	try {
		engagement = JSON.parse(row.engagement_json);
	} catch {
		return false;
	}
	return (
		typeof engagement === "object" &&
		engagement !== null &&
		(engagement as { readonly mentioned?: unknown }).mentioned === true
	);
}

/** True when intake marked this trigger as speech-gated (#260). */
function isSpeechGated(row: { readonly engagement_json: string | null } | null | undefined): boolean {
	if (!row?.engagement_json) return false;
	try {
		return (JSON.parse(row.engagement_json) as { readonly speechGated?: unknown } | null)?.speechGated === true;
	} catch {
		return false;
	}
}

/**
 * What gjc answered a `/model` selection. Only `applied` is recorded. `refused`
 * left the live model untouched; `partial` changed the model but refused its
 * thinking level; `unbound` could not open the session and `unavailable`
 * found the bound session gone, so in both the selection was never applied.
 * Each carries gjc's stable error code.
 */
export type ModelApplyResult =
	| { readonly kind: "applied" }
	| { readonly kind: "refused" | "partial" | "unbound" | "unavailable"; readonly code: string };
/**
 * Applies a selection to the origin's live session and runs `commit` once the
 * session accepted it. `undefined` clears the session model binding so the
 * engine's native default applies.
 */
export type ModelApply = (selection: GjcModelSelection | undefined, commit: () => void) => Promise<ModelApplyResult>;
/** Graceful shutdown gives accepted persona turns time to finish before their relays close. */
const PERSONA_SHUTDOWN_DRAIN_MS = 15_000;
/** Maximum silence after a tail stall before a still-nonterminal operation is cut off. */
export const STALLED_TURN_TERMINAL_TIMEOUT_MS = 10 * 60_000;
/**
 * How many times a turn may replace its session after the Router disowns it.
 * Each attempt binds a NEW session (bootstrapped with the last 24h of channel
 * context), so this is bounded work, not a resend of an accepted operation.
 */
const MAX_SEND_REBIND_ATTEMPTS = 3;
const RETIRED_REATTACH_DELAY_MS = 25;
const RETIRED_REATTACH_MAX_ATTEMPTS = 3;
/**
 * Grace before a decidable-terminal status may complete a turn whose tail has
 * not produced terminal evidence. One bounded hold keeps the tail the live
 * authority; after the grace the evidence is treated as genuinely unavailable
 * (post-crash ring loss) and status — the subsession reconcile authority —
 * completes with an explicit corroboration log.
 */
const STATUS_TERMINAL_GRACE_MS = 250;
/** `turn.result` recheck cadence for a running turn whose end no relay will announce: 250 ms doubling to 5 s. */
const STATUS_RECHECK_MIN_MS = 250;
const STATUS_RECHECK_MAX_MS = 5_000;
/**
 * A decidable-terminal turn whose text neither the owned relay nor the original
 * result produced must not hold its origin: probe briefly for a late receipt,
 * then settle the trigger. A result that is still pending is then awaited in
 * the background (see {@link TERMINAL_TEXT_LATE_DEADLINE_MS}); a definitively
 * lost one settles with the unrecoverable notice right away.
 */
const TERMINAL_TEXT_RECOVERY_WINDOW_MS = 60_000;
const TERMINAL_TEXT_RECOVERY_MAX_ATTEMPTS = 12;
/**
 * How long a settled turn's pending result is still looked for, measured from
 * its first miss. Probes back off from the minimum to the maximum delay; the
 * recovery sweep that runs them ticks every 60 s.
 */
export const TERMINAL_TEXT_LATE_DEADLINE_MS = 30 * 60_000;
const TERMINAL_TEXT_LATE_PROBE_MIN_MS = 60_000;
const TERMINAL_TEXT_LATE_PROBE_MAX_MS = 8 * 60_000;
/** Bind-hold reason of the notice that a finished turn's answer is still being looked for. */
export const TERMINAL_TEXT_PENDING = "terminal_text_pending";
/** Bind-hold reason of the notice that a pending answer was never found before the deadline. */
export const TERMINAL_TEXT_LOST = "terminal_text_lost";
export const TERMINAL_TEXT_PENDING_NOTICE = EN_CATALOG["turn.completed.text_pending"];
export const TERMINAL_TEXT_LOST_NOTICE = EN_CATALOG["turn.completed.text_lost"];
export const TERMINAL_TEXT_UNRECOVERABLE_NOTICE =
	"[turn completed] The session finished but its result text was not recoverable. Send the request again if you need the answer.";
/**
 * Settles an operation that yielded to background work without writing a reply.
 * The runtime ends a run that launched `await: true` jobs (or folded a tool into
 * the background) right after the tool results, with no final assistant message:
 * that operation owes no text. Its continuation is a separate agent-owned run
 * that the agent-run observer reports, so this turn posts nothing (#993).
 */
const YIELDED_TURN_TEXT = SILENCE_TOKENS[0];
const HOST_TERMINATION_RECHECK_MS = 1_000;
/**
 * A transcript row is judged against the turn's dispatch floor with this much
 * slack: the host stamps rows and the gateway stamps dispatched_at on two
 * clocks. Same tolerance as SessionPort.fetchAssistantSince.
 */
/** Tolerated clock skew between the host's startedAt and the gateway's dispatch stamp. */
const TURN_FLOOR_SKEW_MS = 2_000;
const DISPATCH_FAILURE_RETRY_MS = 2_000;
/**
 * A prompt the host rejected in its submission phase never ran (gjc's
 * AgentBusy wait expired, #424). Re-send with bounded exponential backoff while
 * the deadline holds, giving a still-finishing prior run time to go idle (#968).
 */
const SUBMISSION_RETRY_DELAY_MS = 3_000;
const SUBMISSION_RETRY_DEADLINE_MS = 60_000;
const SUBMISSION_RETRY_MAX_DELAY_MS = 30_000;
const MAX_SUBMISSION_RETRY_ATTEMPTS = 4;
/** Torn steer transports are replayed on the same clientRef this many times before the row is held. */
const STEER_REPLAY_ATTEMPTS = 2;
/** Bind failures back off exponentially from DISPATCH_FAILURE_RETRY_MS up to this ceiling. */
const DISPATCH_FAILURE_RETRY_MAX_MS = 60_000;
/**
 * Consecutive identical terminal failures inside this window signal an upstream
 * outage (DNS, model-catalog lookup), not independent bad messages. Once the
 * threshold is reached, the origin holds its next dispatch for an exponential
 * backoff so queued triggers are not turned into permanent per-message errors
 * one after another.
 */
export const IDENTICAL_TURN_FAILURE_WINDOW_MS = 10_000;
export const IDENTICAL_TURN_FAILURE_THRESHOLD = 3;
export const TURN_FAILURE_BREAKER_BASE_MS = 5_000;
export const TURN_FAILURE_BREAKER_MAX_MS = 60_000;
const LOCAL_PREFLIGHT_REJECTION_PREFIX = "persona-local-preflight-rejection:";
const LOCAL_PREFLIGHT_MODEL_PREFIX = "persona-local-preflight-model:";
const LOCAL_PREFLIGHT_PRESET_FAILURE_PREFIX = "persona-local-preflight-preset-failure:";
const PROMPT_TOO_LARGE_CODE = "prompt_too_large";
const MODEL_NOT_FOUND_REJECTION_CODE = "model_not_found";
const PRESET_FAILURE_REJECTION_CODE = "invalid_preset";
/** Maximum attempts for a preset failure before terminating. Bounds identical non-transient failures. */
const MAX_PRESET_FAILURE_ATTEMPTS = 3;

class SendTurnNoLongerBoundError extends Error {}

/** A scheduled usage-limit resume was cancelled because human input arrived before send. */
class ScheduledResumeCancelledError extends Error {}

/** The steer row or its source lane was fenced before the transport write. */
class SteerEffectFencedError extends Error {}

/** The pre-send compaction may still be running on the host; the send must wait for evidence it is over. */
class CompactionUnresolvedError extends Error {
	constructor(
		code: string | undefined,
		/** Unresolved retries so far, this one included. */
		readonly attempts: number,
		/** The bound is reached: the origin leaves the session instead of retrying on it. */
		readonly escalate: boolean,
	) {
		super(`compaction may still be running${code ? ` (${code})` : ""}`);
		this.name = "CompactionUnresolvedError";
	}
}

function localPreflightRejectionKey(opRef: string): string {
	return `${LOCAL_PREFLIGHT_REJECTION_PREFIX}${opRef}`;
}

/** A compaction that succeeded without reducing context repeated past the bound; the origin rotates. */
class CompactionNoopError extends Error {
	readonly escalate = true;
	constructor(readonly attempts: number) {
		super(`compaction did not reduce session context after ${attempts} attempts`);
		this.name = "CompactionNoopError";
	}
}

function localPreflightModelKey(opRef: string): string {
	return `${LOCAL_PREFLIGHT_MODEL_PREFIX}${opRef}`;
}

function localPreflightRejection(store: Store, opRef: string): string | undefined {
	const code = store.core.metaGet(localPreflightRejectionKey(opRef));
	return code === PROMPT_TOO_LARGE_CODE ||
		code === MODEL_NOT_FOUND_REJECTION_CODE ||
		code === PRESET_FAILURE_REJECTION_CODE
		? code
		: undefined;
}

function localPreflightPresetFailureKey(originKey: string, triggerMessageId: string, preset: string): string {
	return `${LOCAL_PREFLIGHT_PRESET_FAILURE_PREFIX}${originKey}:${triggerMessageId}:${preset}`;
}

function localPreflightPresetFailureAttempts(
	store: Store,
	originKey: string,
	triggerMessageId: string,
	preset: string,
): number {
	const key = localPreflightPresetFailureKey(originKey, triggerMessageId, preset);
	const value = store.core.metaGet(key);
	return typeof value === "string" ? parseInt(value, 10) || 0 : 0;
}

function incrementPresetFailureAttempts(
	database: Store,
	originKey: string,
	triggerMessageId: string,
	preset: string,
): number {
	const key = localPreflightPresetFailureKey(originKey, triggerMessageId, preset);
	const attempts = localPreflightPresetFailureAttempts(database, originKey, triggerMessageId, preset);
	const next = attempts + 1;
	database.core.metaSet(key, String(next));
	return next;
}

function freshTurnMetaKey(originKey: string, epoch: number, triggerMessageId: string): string {
	return `fresh_turn_attempt:${originKey}:${epoch}:${triggerMessageId}`;
}

/**
 * Marks a fresh-turn counter written by this version. Base versions incremented
 * only the shared epoch-scoped counter, so an unmarked counter cannot prove a
 * submission retry and must not be migrated into submission-retry provenance.
 */
function freshTurnProvenanceKey(originKey: string, epoch: number, triggerMessageId: string): string {
	return `fresh_turn_attempt_provenance:${originKey}:${epoch}:${triggerMessageId}`;
}

function providerTransportRetryMetaKey(originKey: string, epoch: number, triggerMessageId: string): string {
	return `provider_transport_retry_attempt:${originKey}:${epoch}:${triggerMessageId}`;
}

function freshTurnAttemptTotalKey(originKey: string, triggerMessageId: string): string {
	return `fresh_turn_attempt_total:${originKey}:${triggerMessageId}`;
}

function submissionRetryAttemptKey(originKey: string, triggerMessageId: string): string {
	return `submission_retry_attempt:${originKey}:${triggerMessageId}`;
}

function submissionRetryStartedKey(originKey: string, triggerMessageId: string): string {
	return `submission_retry_started_at:${originKey}:${triggerMessageId}`;
}

function submissionRetryNextKey(originKey: string, triggerMessageId: string): string {
	return `submission_retry_next_at:${originKey}:${triggerMessageId}`;
}

function clearSubmissionRetryMeta(store: Store, originKey: string, triggerMessageId: string): void {
	store.core.metaDelete(submissionRetryAttemptKey(originKey, triggerMessageId));
	store.core.metaDelete(submissionRetryStartedKey(originKey, triggerMessageId));
	store.core.metaDelete(submissionRetryNextKey(originKey, triggerMessageId));
	store.core.metaDelete(freshTurnAttemptTotalKey(originKey, triggerMessageId));
}

function failedTurnKeyPrefix(originKey: string): string {
	return `turn-failed:${originKey}:`;
}

function pendingHostRetirePrefix(originKey: string): string {
	return `pending-host-retire:${originKey}:`;
}

function failedTurnResetCapKey(originKey: string): string {
	return `failed-turn-reset-cap:${createHash("sha256")
		.update(JSON.stringify([originKey]))
		.digest("hex")}`;
}

export function freshTurnAttempt(store: Store, originKey: string, epoch: number, triggerMessageId: string): number {
	const value = Number.parseInt(store.core.metaGet(freshTurnMetaKey(originKey, epoch, triggerMessageId)) ?? "0", 10);
	return Number.isSafeInteger(value) && value >= 0 ? value : 0;
}

interface LegacySubmissionRetryEvidence {
	readonly attempts: number;
	readonly startedAt?: number;
	readonly nextEligibleAt?: number;
	readonly migratedKeys: readonly string[];
}

function parseEpochScopedTriggerKey(key: string, prefix: string, triggerMessageId: string): number | undefined {
	const rest = key.slice(prefix.length);
	const separator = rest.indexOf(":");
	if (separator <= 0 || rest.slice(separator + 1) !== triggerMessageId) return undefined;
	const epochPart = rest.slice(0, separator);
	if (!/^(0|[1-9]\d*)$/.test(epochPart)) return undefined;
	const epoch = Number(epochPart);
	return Number.isSafeInteger(epoch) ? epoch : undefined;
}

/**
 * Sums the pre-trigger-scoped shared retry counters across epochs. Older
 * versions wrote only these epoch-scoped keys, so recovery must account for
 * them until a trigger-scoped total is durably written.
 */
function legacyEpochScopedFreshTurnAttempts(store: Store, originKey: string, triggerMessageId: string): number {
	const prefix = `fresh_turn_attempt:${originKey}:`;
	let attempts = 0;
	for (const key of store.core.metaKeysInRange(prefix, `${prefix}\uffff`)) {
		const epoch = parseEpochScopedTriggerKey(key, prefix, triggerMessageId);
		if (epoch === undefined) continue;
		const value = Number.parseInt(store.core.metaGet(key) ?? "", 10);
		if (Number.isSafeInteger(value) && value > 0) attempts += value;
	}
	return attempts;
}

function freshTurnAttemptTotal(store: Store, originKey: string, triggerMessageId: string): number {
	const raw = store.core.metaGet(freshTurnAttemptTotalKey(originKey, triggerMessageId));
	if (raw !== undefined) {
		const value = Number.parseInt(raw, 10);
		if (Number.isSafeInteger(value) && value >= 0) return value;
	}
	return legacyEpochScopedFreshTurnAttempts(store, originKey, triggerMessageId);
}

function recoverLegacyFreshTurnAttemptTotal(store: Store, originKey: string, triggerMessageId: string): void {
	const key = freshTurnAttemptTotalKey(originKey, triggerMessageId);
	const raw = store.core.metaGet(key);
	if (raw !== undefined) {
		const value = Number.parseInt(raw, 10);
		if (Number.isSafeInteger(value) && value >= 0) return;
	}
	const legacy = legacyEpochScopedFreshTurnAttempts(store, originKey, triggerMessageId);
	if (legacy === 0) return;
	store.transaction((tx) => {
		store.core.assertActive(tx);
		const current = store.core.metaGet(key);
		if (current !== undefined) {
			const value = Number.parseInt(current, 10);
			if (Number.isSafeInteger(value) && value >= 0) return;
		}
		store.core.metaSet(key, String(legacy));
	});
}

/**
 * Submission retries written before the trigger-scoped metadata key format are
 * durable proof of a prior submission attempt. Migrate them without guessing
 * from the shared fresh-turn counter, which also counts pre-send and other
 * retries.
 */
function epochScopedSubmissionRetryEvidence(
	store: Store,
	originKey: string,
	triggerMessageId: string,
): LegacySubmissionRetryEvidence | undefined {
	const attemptPrefix = `submission_retry_attempt:${originKey}:`;
	let attempts = 0;
	const epochs: number[] = [];
	for (const key of store.core.metaKeysInRange(attemptPrefix, `${attemptPrefix}\uffff`)) {
		const epoch = parseEpochScopedTriggerKey(key, attemptPrefix, triggerMessageId);
		if (epoch === undefined) continue;
		const value = Number.parseInt(store.core.metaGet(key) ?? "", 10);
		if (!Number.isSafeInteger(value) || value <= 0) continue;
		attempts += value;
		epochs.push(epoch);
	}
	if (attempts === 0) return undefined;
	const migratedKeys: string[] = [];
	let startedAt: number | undefined;
	let nextEligibleAt: number | undefined;
	for (const epoch of epochs) {
		const attemptKey = `submission_retry_attempt:${originKey}:${epoch}:${triggerMessageId}`;
		const startedKey = `submission_retry_started_at:${originKey}:${epoch}:${triggerMessageId}`;
		const nextKey = `submission_retry_next_at:${originKey}:${epoch}:${triggerMessageId}`;
		migratedKeys.push(attemptKey, startedKey, nextKey);
		const started = Number.parseInt(store.core.metaGet(startedKey) ?? "", 10);
		if (Number.isSafeInteger(started) && started >= 0)
			startedAt = startedAt === undefined ? started : Math.min(startedAt, started);
		const next = Number.parseInt(store.core.metaGet(nextKey) ?? "", 10);
		if (Number.isSafeInteger(next) && next >= 0)
			nextEligibleAt = nextEligibleAt === undefined ? next : Math.max(nextEligibleAt, next);
	}
	return {
		attempts,
		...(startedAt === undefined ? {} : { startedAt }),
		...(nextEligibleAt === undefined ? {} : { nextEligibleAt }),
		migratedKeys,
	};
}

/** Only an explicit head-created submission marker is durable provenance; unmarked counters are ambiguous. */
function markedSubmissionFreshRetryEvidence(
	store: Store,
	originKey: string,
	triggerMessageId: string,
): LegacySubmissionRetryEvidence | undefined {
	const prefix = `fresh_turn_attempt:${originKey}:`;
	let attempts = 0;
	for (const key of store.core.metaKeysInRange(prefix, `${prefix}\uffff`)) {
		const epoch = parseEpochScopedTriggerKey(key, prefix, triggerMessageId);
		if (epoch === undefined) continue;
		if (store.core.metaGet(freshTurnProvenanceKey(originKey, epoch, triggerMessageId)) !== "submission") continue;
		const value = Number.parseInt(store.core.metaGet(key) ?? "", 10);
		if (Number.isSafeInteger(value) && value > 0) attempts += value;
	}
	return attempts === 0 ? undefined : { attempts, migratedKeys: [] };
}

function recoverLegacySubmissionRetry(
	store: Store,
	originKey: string,
	triggerMessageId: string,
	now: number,
): number | undefined {
	if (submissionRetryAttemptCount(store, originKey, triggerMessageId) > 0) return undefined;
	const evidence =
		epochScopedSubmissionRetryEvidence(store, originKey, triggerMessageId) ??
		markedSubmissionFreshRetryEvidence(store, originKey, triggerMessageId);
	if (evidence === undefined) return undefined;
	return store.transaction(() => {
		if (submissionRetryAttemptCount(store, originKey, triggerMessageId) > 0) return undefined;
		store.core.metaSet(submissionRetryAttemptKey(originKey, triggerMessageId), String(evidence.attempts));
		if (submissionRetryStartedAt(store, originKey, triggerMessageId) === undefined)
			store.core.metaSet(submissionRetryStartedKey(originKey, triggerMessageId), String(evidence.startedAt ?? now));
		if (
			evidence.nextEligibleAt !== undefined &&
			submissionRetryNextEligibleAt(store, originKey, triggerMessageId) === undefined
		)
			store.core.metaSet(submissionRetryNextKey(originKey, triggerMessageId), String(evidence.nextEligibleAt));
		for (const key of evidence.migratedKeys) store.core.metaDelete(key);
		return evidence.attempts;
	});
}

function submissionRetryAttemptCount(store: Store, originKey: string, triggerMessageId: string): number {
	const value = Number.parseInt(store.core.metaGet(submissionRetryAttemptKey(originKey, triggerMessageId)) ?? "0", 10);
	return Number.isSafeInteger(value) && value >= 0 ? value : 0;
}

function submissionRetryStartedAt(store: Store, originKey: string, triggerMessageId: string): number | undefined {
	const raw = store.core.metaGet(submissionRetryStartedKey(originKey, triggerMessageId));
	if (raw === undefined) return undefined;
	const value = Number.parseInt(raw, 10);
	return Number.isSafeInteger(value) && value >= 0 ? value : undefined;
}

function submissionRetryNextEligibleAt(store: Store, originKey: string, triggerMessageId: string): number | undefined {
	const raw = store.core.metaGet(submissionRetryNextKey(originKey, triggerMessageId));
	if (raw === undefined) return undefined;
	const value = Number.parseInt(raw, 10);
	return Number.isSafeInteger(value) && value >= 0 ? value : undefined;
}

function submissionRetryDeadlineAt(store: Store, originKey: string, triggerMessageId: string): number | undefined {
	if (submissionRetryAttemptCount(store, originKey, triggerMessageId) === 0) return undefined;
	const startedAt = submissionRetryStartedAt(store, originKey, triggerMessageId);
	return startedAt === undefined ? undefined : startedAt + SUBMISSION_RETRY_DEADLINE_MS;
}

function submissionRetryDelayMs(baseDelayMs: number, attempt: number): number {
	return Math.min(SUBMISSION_RETRY_MAX_DELAY_MS, baseDelayMs * 2 ** Math.max(0, attempt - 1));
}

function providerTransportRetryAttempt(
	store: Store,
	originKey: string,
	epoch: number,
	triggerMessageId: string,
): number {
	const value = Number.parseInt(
		store.core.metaGet(providerTransportRetryMetaKey(originKey, epoch, triggerMessageId)) ?? "0",
		10,
	);
	return Number.isSafeInteger(value) && value >= 0 ? value : 0;
}

/** `work`'s result, or undefined when it is still running at `deadlineMs` (epoch ms). */
async function beforeDeadline<T>(work: Promise<T>, deadlineMs: number): Promise<T | undefined> {
	if (!Number.isFinite(deadlineMs)) return await work;
	let timer: ReturnType<typeof setTimeout> | undefined;
	try {
		return await Promise.race([
			work,
			new Promise<undefined>((resolve) => {
				timer = setTimeout(() => resolve(undefined), Math.max(0, deadlineMs - Date.now()));
			}),
		]);
	} finally {
		if (timer !== undefined) clearTimeout(timer);
	}
}

/** An escalated hold (#686) whose late answer is still wanted; restored on adoption after a restart. */
function escalatedHoldKey(opRef: string): string {
	return `escalated-hold:${opRef}`;
}

function holdRequiresExitKey(opRef: string): string {
	return `retired-hold-requires-exit:${opRef}`;
}

/** Written when this version bound the turn, so the aged exemption excludes legacy rows. */
function holdActivityProvenanceKey(opRef: string): string {
	return `retired-hold-activity-provenance:${opRef}`;
}

/**
 * When a hold was first durably observed (epoch ms, decimal string). The
 * restart drain's bounded exemption and `ops holds` read it: a hold whose
 * operator bound long elapsed while its status stayed unreadable is recoverable
 * after a restart - recovery re-adopts it from this marker, the escalated-hold
 * marker and the pending trigger - so it must not refuse every restart forever.
 * Written once at escalation or adoption; never rewritten, so a restarted
 * actor inherits the original window.
 */
function retiredHoldFirstSeenKey(opRef: string): string {
	return `retired-hold-first-seen:${opRef}`;
}

/** Parses a first-seen stamp; garbage never exempts anything. */
function parseRetiredHoldFirstSeen(value: string | undefined): number | undefined {
	if (value === undefined) return undefined;
	const parsed = Number.parseInt(value, 10);
	return Number.isSafeInteger(parsed) && parsed > 0 ? parsed : undefined;
}

export type { GatewayHoldReport };

/**
 * When an escalated retired hold was first seen with its host provably not live,
 * and which host identity it saw then (a {@link DeadHostMark}). Cleared when the
 * host is seen live or the op reports a status other than unknown.
 */
function retiredHoldDeadSinceKey(opRef: string): string {
	return `retired-hold-dead-since:${opRef}`;
}

/**
 * Set once the origin confirmed the escalation notice of a hold. Kept apart from
 * the delivery ledger, which prunes confirmed rows after a week.
 */
function escalationNoticeConfirmedKey(opRef: string): string {
	return `escalation-notice-confirmed:${opRef}`;
}

/**
 * Set when a hold's escalation notice was reissued because its delivery row was
 * gone (pruned before the retention link existed). At most one reissue per hold:
 * a second missing row is a ledger anomaly, not a reason to notify again.
 */
function escalationNoticeReissuedKey(opRef: string): string {
	return `escalation-notice-reissued:${opRef}`;
}

/**
 * What the delivery ledger knows about a hold's escalation notice. `missing`
 * is a row that does not exist at all (never queued, or pruned); it is never
 * read as confirmed.
 */
export type EscalationNoticeReceipt = "confirmed" | "unconfirmed" | "missing";

/**
 * Links an escalation notice's delivery row to its open hold. Outbox retention
 * keeps a confirmed row while this key exists, so the proof that the user was
 * told outlives a gateway that stayed down past the confirmed-row retention.
 * Deleted when the hold's turn completes.
 */
/** The retention link of a trigger's escalation notice; see escalationNoticeDeliveryKey. */
function escalationNoticeLinkKey(trigger: InboundMessageRow): string {
	return escalationNoticeDeliveryKey(
		deterministicBindHoldDeliveryId(trigger.origin_key, trigger.message_id, UNRESOLVED_HOLD_ESCALATED),
	);
}

function escalationNoticeDeliveryKey(deliveryId: string): string {
	return `escalation-notice-delivery:${deliveryId}`;
}

/** Deterministic delivery id of a bind-hold or escalation notice, so a replayed notice posts once. */
export function deterministicBindHoldDeliveryId(originKey: string, triggerMessageId: string, reason: string): string {
	const kind =
		reason === UNRESOLVED_HOLD_ESCALATED ||
		reason === COMPACTION_HOLD_ESCALATED ||
		reason === TERMINAL_TEXT_PENDING ||
		reason === TERMINAL_TEXT_LOST
			? reason
			: "bind_hold";
	return `gw-h-${createHash("sha256").update(`${originKey}|${triggerMessageId}|${kind}`).digest("hex").slice(0, 32)}`;
}

/** A trigger whose turn is still open: the only kind whose escalation notice row must outlive retention. */
function openHoldTrigger(trigger: InboundMessageRow): boolean {
	return trigger.state === "pending" && (trigger.turn_state === "accepted" || trigger.turn_state === "bound");
}

/**
 * Links the escalation notice of every open escalated hold to its delivery row,
 * for holds escalated before the link existed. Runs at boot before the first
 * outbox prune: persona recovery would link them too, but asynchronously, and a
 * retention sweep that ran first would already have pruned a confirmed notice
 * near the cutoff, leaving the hold without the proof it needs to ever close.
 * Returns how many links were added. Already pruned rows are not inferred.
 */
export function linkOpenEscalatedHoldNotices(store: Store): number {
	const links = escalationNoticeDeliveryKey("");
	for (const key of store.core.metaKeysInRange(links, `${links}\uffff`)) {
		const opRef = store.core.metaGet(key);
		const trigger = opRef ? store.inbox.turnRow(opRef) : undefined;
		if (!trigger || !openHoldTrigger(trigger)) store.core.metaDelete(key);
	}
	const prefix = escalatedHoldKey("");
	let linked = 0;
	for (const key of store.core.metaKeysInRange(prefix, `${prefix}\uffff`)) {
		const opRef = key.slice(prefix.length);
		const trigger = store.inbox.turnRow(opRef);
		if (!trigger || !openHoldTrigger(trigger)) continue;
		// Once the confirmation is durable the row is ordinary history again.
		if (store.core.metaGet(escalationNoticeConfirmedKey(opRef)) !== undefined) continue;
		const linkKey = escalationNoticeLinkKey(trigger);
		if (store.core.metaGet(linkKey) !== undefined) continue;
		store.core.metaSet(linkKey, trigger.turn_op_ref ?? "");
		linked++;
	}
	return linked;
}

/**
 * A dead retired hold that is parked: still tracked, its late answer still
 * wanted, but probed once per {@link RETIRED_HOLD_PARKED_PROBE_MS} instead of
 * every sweep. Cleared by any evidence that clears the dead-since mark.
 */
function retiredHoldParkedKey(opRef: string): string {
	return `retired-hold-parked:${opRef}`;
}

interface ParkedMark {
	readonly at: number;
	readonly probedAt: number;
}

function parseParkedMark(value: string | undefined): ParkedMark | undefined {
	if (value === undefined) return undefined;
	try {
		const mark = JSON.parse(value) as Partial<ParkedMark>;
		if (typeof mark.at !== "number" || !Number.isFinite(mark.at)) return undefined;
		if (typeof mark.probedAt !== "number" || !Number.isFinite(mark.probedAt)) return undefined;
		return { at: mark.at, probedAt: mark.probedAt };
	} catch {
		return undefined;
	}
}

/** The not-live host a dead retired hold's abandonment window opened on. */
interface DeadHostMark {
	readonly at: number;
	readonly hostIncarnation: string;
	readonly activityAt: number;
}

function parseDeadHostMark(value: string | undefined): DeadHostMark | undefined {
	if (value === undefined) return undefined;
	try {
		const mark = JSON.parse(value) as Partial<DeadHostMark>;
		if (typeof mark.at !== "number" || !Number.isFinite(mark.at)) return undefined;
		if (typeof mark.hostIncarnation !== "string" || mark.hostIncarnation === "") return undefined;
		if (typeof mark.activityAt !== "number" || !Number.isFinite(mark.activityAt)) return undefined;
		return { at: mark.at, hostIncarnation: mark.hostIncarnation, activityAt: mark.activityAt };
	} catch {
		return undefined;
	}
}

/** Session of an origin whose last pre-send compaction may still be running. */
function unresolvedCompactionKey(originKey: string): string {
	return `compaction-unresolved:${originKey}`;
}

/**
 * Pre-send attempts (the first run included) that may end with a compaction
 * still unresolved on one session before the origin moves to a fresh one. With the 5 min run budget
 * and the retry backoff this is about 11 minutes of a host that keeps its
 * relay up but answers neither run.
 */
export const COMPACTION_UNRESOLVED_ATTEMPTS = 6;

/** The durable `compaction-unresolved:<origin>` record. */
interface UnresolvedCompaction {
	readonly sessionId: string;
	/** Pre-send attempts on this session that ended with a run still unresolved, the first run included. */
	readonly attempts: number;
	/** A barrier run was written behind the unresolved one and has no answer yet. */
	readonly barrier: boolean;
}

/**
 * Consecutive compactions on one session that did not reduce its context before
 * the origin stops retrying there and moves to a fresh session.
 */
export const COMPACTION_NOOP_ATTEMPTS = 2;

/** Durable compaction effect state for one origin's session. */
interface CompactionEffectState {
	readonly sessionId: string;
	/** Consecutive confirmed non-reducing compactions on this session. */
	readonly noops: number;
	/** Tokens before an unverified run, cleared once the next context reading is compared. */
	readonly pendingTokensBefore?: number;
}

function compactionEffectKey(originKey: string): string {
	return `compaction-effect:${originKey}`;
}

function parseCompactionEffectState(value: string | undefined): CompactionEffectState | undefined {
	if (value === undefined) return undefined;
	try {
		const record = JSON.parse(value) as Partial<CompactionEffectState>;
		if (
			record === null ||
			typeof record !== "object" ||
			typeof record.sessionId !== "string" ||
			record.sessionId === "" ||
			!Number.isSafeInteger(record.noops) ||
			(record.noops as number) < 0 ||
			(record.pendingTokensBefore !== undefined &&
				(typeof record.pendingTokensBefore !== "number" ||
					!Number.isFinite(record.pendingTokensBefore) ||
					record.pendingTokensBefore < 0))
		)
			return undefined;
		return {
			sessionId: record.sessionId,
			noops: record.noops as number,
			...(record.pendingTokensBefore === undefined ? {} : { pendingTokensBefore: record.pendingTokensBefore }),
		};
	} catch {}
	return undefined;
}

/** A value that is not a record (a bare session id) holds that session with nothing counted yet. */
function parseUnresolvedCompaction(value: string | undefined): UnresolvedCompaction | undefined {
	if (value === undefined) return undefined;
	try {
		const record = JSON.parse(value) as Partial<UnresolvedCompaction>;
		if (
			typeof record === "object" &&
			record !== null &&
			typeof record.sessionId === "string" &&
			Number.isSafeInteger(record.attempts) &&
			typeof record.barrier === "boolean"
		)
			return { sessionId: record.sessionId, attempts: Math.max(0, record.attempts!), barrier: record.barrier };
	} catch {}
	return { sessionId: value, attempts: 0, barrier: false };
}

/** Bind-hold reason for a turn whose pre-send compaction stayed unresolved past the bound. */
export const COMPACTION_HOLD_ESCALATED = "compaction_unresolved_escalated";
const COMPACTION_HOLD_NOTICE =
	"[turn held] I could not confirm that compacting this conversation's session finished, so I did not send your message into it. It continues in a fresh session.";

const COMPACTION_NOTICE_PREFIX = "compaction-escalation-notice:";

/**
 * Durable intent to post a compaction escalation notice (the value is the
 * trigger's message id), written with the epoch rotation and deleted once the
 * notice hook accepted it, so a crash or a failed hook still tells the origin
 * why it moved to a fresh session.
 */
function compactionNoticeKey(originKey: string, opRef: string): string {
	return `${COMPACTION_NOTICE_PREFIX}${originKey}#${opRef}`;
}

/** Origins holding an unposted compaction escalation notice; op-refs never contain `#`. */
function compactionNoticeOrigins(store: Store): string[] {
	return store.core
		.metaKeysInRange(COMPACTION_NOTICE_PREFIX, `${COMPACTION_NOTICE_PREFIX}\uffff`)
		.map((key) => key.slice(COMPACTION_NOTICE_PREFIX.length, key.lastIndexOf("#")));
}

/** Track relay unavailable events for a turn to detect unresponsive relays even on live hosts (#766). */
function relayUnavailableTrackerKey(opRef: string): string {
	return `relay_unavailable:${opRef}`;
}

/** Host incarnation observed for this turn, matched against a broker exit receipt when the bounded hold escalates. */
function turnHostIncarnationKey(opRef: string): string {
	return `turn-host-incarnation:${opRef}`;
}

/** Receipt acknowledgement still owed after escalating a hold (#970); deleted only once acknowledged. */
interface PendingExitReceiptAck {
	readonly sessionId: string;
	readonly receiptId: string;
	readonly originKey?: string;
}

const PENDING_EXIT_RECEIPT_ACK_PREFIX = "session-exit-receipt-ack:";

function pendingExitReceiptAckKey(opRef: string): string {
	return `${PENDING_EXIT_RECEIPT_ACK_PREFIX}${opRef}`;
}

function parsePendingExitReceiptAck(value: string | undefined): PendingExitReceiptAck | undefined {
	if (value === undefined) return undefined;
	try {
		const record = JSON.parse(value) as Partial<PendingExitReceiptAck>;
		if (typeof record.sessionId !== "string" || record.sessionId.length === 0 || record.sessionId.length > 512)
			return undefined;
		if (typeof record.receiptId !== "string" || record.receiptId.length === 0 || record.receiptId.length > 512)
			return undefined;
		if (
			record.originKey !== undefined &&
			(typeof record.originKey !== "string" || record.originKey.length === 0 || record.originKey.length > 1024)
		)
			return undefined;
		return {
			sessionId: record.sessionId,
			receiptId: record.receiptId,
			...(record.originKey === undefined ? {} : { originKey: record.originKey }),
		};
	} catch {
		return undefined;
	}
}

/** Origins still owing a broker exit-receipt acknowledgement, including settled turns. */
function pendingExitReceiptAckOrigins(store: Store): string[] {
	const origins: string[] = [];
	for (const key of store.core.metaKeysInRange(
		PENDING_EXIT_RECEIPT_ACK_PREFIX,
		`${PENDING_EXIT_RECEIPT_ACK_PREFIX}\uffff`,
	)) {
		const opRef = key.slice(PENDING_EXIT_RECEIPT_ACK_PREFIX.length);
		const pending = parsePendingExitReceiptAck(store.core.metaGet(key));
		if (!pending) continue;
		const originKey = pending.originKey ?? store.inbox.turnRow(opRef)?.origin_key;
		if (originKey !== undefined) origins.push(originKey);
	}
	return origins;
}

/**
 * First miss of a terminal operation's result text. Durable so the bounded
 * recovery window still expires after a gateway restart instead of restarting.
 */
function heldOutputKey(opRef: string): string {
	return `held-output:${opRef}`;
}

function terminalTextMissKey(opRef: string): string {
	return `terminal_text_miss:${opRef}`;
}

const TERMINAL_TEXT_LATE_PREFIX = "terminal-text-late:";

/**
 * Durable watch for a settled turn whose result was still pending: written in
 * the same transaction that settles the trigger and deleted once the late
 * answer was handed to the turn's terminal delivery or the deadline notice was
 * accepted. The answer's terminal slot and deterministic delivery id make a
 * replay after a crash post nothing twice.
 */
function terminalTextLateKey(originKey: string, opRef: string): string {
	return `${TERMINAL_TEXT_LATE_PREFIX}${originKey}#${opRef}`;
}

/** Origins holding a late-result watch; op-refs never contain `#`. */
function terminalTextLateOrigins(store: Store): string[] {
	return store.core
		.metaKeysInRange(TERMINAL_TEXT_LATE_PREFIX, `${TERMINAL_TEXT_LATE_PREFIX}\uffff`)
		.map((key) => key.slice(TERMINAL_TEXT_LATE_PREFIX.length, key.lastIndexOf("#")));
}

interface TerminalTextLateWatch {
	/** First terminal-text miss; the deadline is measured from here. */
	readonly since: number;
	readonly probes: number;
	readonly nextProbeAt: number;
	/** The pending notice was accepted by the delivery hook. */
	readonly noticed: boolean;
	readonly legacyNotice?: boolean;
}

function parseTerminalTextLateWatch(value: string | undefined): TerminalTextLateWatch | undefined {
	if (value === undefined) return undefined;
	try {
		const watch = JSON.parse(value) as Partial<TerminalTextLateWatch>;
		if (typeof watch.since !== "number" || !Number.isFinite(watch.since)) return undefined;
		if (!Number.isSafeInteger(watch.probes) || (watch.probes ?? -1) < 0) return undefined;
		if (typeof watch.nextProbeAt !== "number" || !Number.isFinite(watch.nextProbeAt)) return undefined;
		if (typeof watch.noticed !== "boolean") return undefined;
		return {
			since: watch.since,
			probes: watch.probes!,
			nextProbeAt: watch.nextProbeAt,
			noticed: watch.noticed,
			legacyNotice: watch.legacyNotice === true,
		};
	} catch {
		return undefined;
	}
}

/**
 * The owned relay saw this operation end on a tool result with no reply after
 * it: provisional evidence of a yield, durable before settlement can await so
 * a restart still recognises the yield (#993). Per operation, so it never
 * displaces another yield's owed report.
 */
function toolBoundaryEndKey(opRef: string): string {
	return `tool_boundary_end:${opRef}`;
}

/**
 * A turn of this origin yielded to background work, so the runtime's own
 * continuation still owes the conversation a report. Durable so a restart can
 * both re-derive the yield of a turn it has not settled yet and report a
 * continuation that finished while the gateway was down, once (#993).
 */
function agentRunOwedKey(originKey: string): string {
	return `agent_run_owed:${originKey}`;
}

function agentRunOwedValue(sessionId: string, epoch: number, opRef: string): string {
	return JSON.stringify([sessionId, epoch, opRef]);
}

function pendingAutonomousCompletionKey(originKey: string): string {
	return `agent_run_pending:${originKey}`;
}

function pendingAutonomousCompletionValue(completion: PendingAutonomousCompletion): string {
	return JSON.stringify([completion.sessionId, completion.epoch, completion.batchId, completion.observedAt]);
}

function parsePendingAutonomousCompletion(value: string | undefined): PendingAutonomousCompletion | undefined {
	if (value === undefined) return undefined;
	try {
		const parsed: unknown = JSON.parse(value);
		if (
			Array.isArray(parsed) &&
			parsed.length === 4 &&
			typeof parsed[0] === "string" &&
			parsed[0].length > 0 &&
			typeof parsed[1] === "number" &&
			Number.isSafeInteger(parsed[1]) &&
			typeof parsed[2] === "string" &&
			parsed[2].length > 0 &&
			typeof parsed[3] === "number" &&
			Number.isFinite(parsed[3])
		)
			return { sessionId: parsed[0], epoch: parsed[1], batchId: parsed[2], observedAt: parsed[3] };
	} catch {
		/* malformed provenance is ignored */
	}
	return undefined;
}

/** The yielded turn's op-ref when `value` is owed by this session and epoch. */
function agentRunOwedOpRef(value: string | undefined, sessionId: string, epoch: number): string | undefined {
	if (value === undefined) return undefined;
	try {
		const parsed: unknown = JSON.parse(value);
		return Array.isArray(parsed) &&
			parsed.length === 3 &&
			parsed[0] === sessionId &&
			parsed[1] === epoch &&
			typeof parsed[2] === "string"
			? parsed[2]
			: undefined;
	} catch {
		return undefined;
	}
}

const ESCALATION_NOTICE_PREFIX = "escalation-notice:";

/**
 * Durable intent to post an escalation notice, deleted once the delivery ledger
 * owns it. Inbox retention keeps the trigger row while this key exists.
 */
/**
 * Intent value of a notice posted again after its ledger row was pruned. Unlike
 * the original (#686), which is still owed after the turn settles because the
 * user was never told, a reissue repeats what was already said, so it is dropped
 * once the hold is settled.
 */
const ESCALATION_NOTICE_REISSUE = "reissue";

function escalationNoticeKey(originKey: string, opRef: string): string {
	return `${ESCALATION_NOTICE_PREFIX}${originKey}#${opRef}`;
}

/** Origins holding an undelivered escalation notice; op-refs never contain `#`, origin keys may. */
function escalationNoticeOrigins(store: Store): string[] {
	return store.core
		.metaKeysInRange(ESCALATION_NOTICE_PREFIX, `${ESCALATION_NOTICE_PREFIX}\uffff`)
		.map((key) => key.slice(ESCALATION_NOTICE_PREFIX.length, key.lastIndexOf("#")));
}

function stalledExitProofKey(opRef: string): string {
	return `stalled-turn-exit:${createHash("sha256")
		.update(JSON.stringify([opRef]))
		.digest("hex")}`;
}

type StalledExitOwner = {
	readonly opRef: string;
	readonly originKey: string;
	readonly sessionId: string;
	readonly epoch: number;
	readonly repo: string;
};

/** The durable turn and current broker must still own the exact original producer. */
function stalledExitOwner(store: Store, owner: StalledExitOwner) {
	const row = store.inbox.turnRow(owner.opRef);
	const authority = store.bindings.authority;
	if (
		!authority ||
		!row ||
		row.state !== "pending" ||
		(row.turn_state !== "accepted" && row.turn_state !== "bound") ||
		row.origin_key !== owner.originKey ||
		row.bound_session_id !== owner.sessionId ||
		row.turn_epoch !== owner.epoch ||
		store.bindings.isQuarantined("inbound", row.message_id)
	)
		return undefined;
	try {
		const binding = store.bindings.assertOwnedSession(owner.sessionId, owner.repo, authority);
		if (binding.originKey !== owner.originKey || binding.epoch !== owner.epoch || binding.repo !== owner.repo)
			return undefined;
		return { ...owner, authority };
	} catch (error) {
		if (error instanceof BrokerAuthorityError) return undefined;
		throw error;
	}
}

function stalledAnswerKey(opRef: string): string {
	return `${stalledExitProofKey(opRef)}:answer`;
}

type ExitOwner = NonNullable<ReturnType<typeof stalledExitOwner>>;

function matchesExitOwner(row: ExitOwner, current: ExitOwner): boolean {
	return (
		row.opRef === current.opRef &&
		row.originKey === current.originKey &&
		row.sessionId === current.sessionId &&
		row.epoch === current.epoch &&
		row.repo === current.repo &&
		row.authority?.identity === current.authority.identity &&
		row.authority?.canonicalAgentDir === current.authority.canonicalAgentDir
	);
}

// Transcript evidence cannot authorize closure. Only read it after independently
// confirming producer exit for the same operation and broker.
function stalledAnswer(store: Store, owner: StalledExitOwner): string | undefined {
	const current = stalledExitOwner(store, owner);
	const raw = store.core.metaGet(stalledAnswerKey(owner.opRef));
	if (!current || !raw) return undefined;
	try {
		const row = JSON.parse(raw);
		if (row?.stopReason === "stop" && typeof row.text === "string" && row.text.trim() && matchesExitOwner(row, current))
			return row.text;
	} catch {
		// Unreadable evidence keeps the failure notice.
	}
	return undefined;
}

function confirmedStalledExit(store: Store, owner: StalledExitOwner): boolean {
	const current = stalledExitOwner(store, owner);
	const raw = store.core.metaGet(stalledExitProofKey(owner.opRef));
	if (!current || raw === undefined) return false;
	try {
		const proof = JSON.parse(raw);
		return (
			proof !== null &&
			proof.version === 1 &&
			(proof.outcome === "terminated" || proof.outcome === "already_gone") &&
			matchesExitOwner(proof, current)
		);
	} catch {
		return false;
	}
}

function persistStalledExit(
	store: Store,
	owner: ReturnType<typeof stalledExitOwner>,
	outcome: "terminated" | "already_gone",
): boolean {
	if (!owner) return false;
	return store.transaction(() => {
		const current = stalledExitOwner(store, owner);
		if (
			!current ||
			current.authority.identity !== owner.authority.identity ||
			current.authority.canonicalAgentDir !== owner.authority.canonicalAgentDir
		)
			return false;
		const key = stalledExitProofKey(owner.opRef);
		// Never repair or overwrite a foreign/malformed proof into authority.
		if (store.core.metaGet(key) !== undefined) return confirmedStalledExit(store, owner);
		store.core.metaSet(key, JSON.stringify({ ...current, version: 1, outcome }));
		return true;
	});
}

function ownedTurnPrompt(store: Store, opRef: string) {
	const trigger = store.inbox.turnRow(opRef);
	if (!trigger?.bound_session_id || trigger.turn_epoch === null) return undefined;
	const authority = store.bindings.authority;
	const repo = store.bindings.workLaneRepoBySessionId(trigger.bound_session_id);
	if (!authority || !repo) return undefined;
	try {
		const owned = store.bindings.assertOwnedSession(trigger.bound_session_id, repo, authority);
		if (owned.originKey !== trigger.origin_key || owned.epoch !== trigger.turn_epoch) return undefined;
		return { sessionId: owned.sessionId, opRef, originKey: owned.originKey, epoch: owned.epoch, repo: owned.repo };
	} catch (error) {
		if (error instanceof BrokerAuthorityError) return undefined;
		throw error;
	}
}

function terminalPlanKey(opRef: string): string {
	return `terminal-plan-complete:${opRef}`;
}

/** Seal the exact claim map only after the entire terminal callback returned. */
export function sealTerminalPlan(store: Store, opRef: string): void {
	const trigger = store.inbox.turnRow(opRef);
	if (trigger?.state === "pending" && trigger.terminal_delivery_id)
		store.core.metaSet(terminalPlanKey(opRef), trigger.terminal_delivery_id);
}

export function terminalPlanMatches(store: Store, opRef: string, claims: string): boolean {
	return store.core.metaGet(terminalPlanKey(opRef)) === claims;
}

function sealedTerminalPlan(store: Store, row: InboundMessageRow, ids: readonly string[]): boolean {
	if (
		row.turn_role !== "trigger" ||
		!row.turn_op_ref ||
		!row.terminal_delivery_id ||
		!ids.length ||
		!terminalPlanMatches(store, row.turn_op_ref, row.terminal_delivery_id)
	)
		return false;
	try {
		const claims: unknown = JSON.parse(row.terminal_delivery_id);
		if (!claims || typeof claims !== "object" || Array.isArray(claims)) return false;
		const entries = Object.entries(claims);
		const numeric = entries.filter(([key]) => /^\d+$/.test(key));
		const auxiliary = entries.filter(([key]) => !/^\d+$/.test(key));
		if (
			numeric.length !== ids.length ||
			new Set(ids).size !== ids.length ||
			auxiliary.some(
				([key, value]) => key !== SUMMON_MIRROR_CLAIM_KEY || typeof value !== "string" || value.length === 0,
			) ||
			!ids.every((_, index) => Object.hasOwn(claims, index))
		)
			return false;
	} catch {
		return false;
	}
	return true;
}

/** Only a sealed, contiguous plan with every part confirmed proves delivery. */
export function confirmedTerminalPlan(store: Store, row: InboundMessageRow, ids: readonly string[]): boolean {
	return (
		sealedTerminalPlan(store, row, ids) &&
		ids.every((id) => {
			const delivery = store.outbox.get(id);
			return delivery?.state === "confirmed" && delivery.originKey === row.origin_key;
		})
	);
}

/** A sweep may have held legacy claims before recovery finished the terminal callback. */
function resolveHeldReconciliation(store: Store, tx: WriteTx, row: InboundMessageRow, opRef: string): void {
	if (row.turn_epoch === null || !row.terminal_delivery_id) return;
	for (const key of [
		inboxReconciliationKey(row.message_id, row.turn_epoch),
		inboxReconciliationKey(row.message_id, row.turn_epoch, opRef),
	]) {
		const raw = store.core.metaGet(key);
		if (!raw) continue;
		const receipt = JSON.parse(raw) as InboxReconciliationReceipt;
		if (receipt.opRef !== opRef || receipt.outcome !== "held") continue;
		const ids = terminalDeliveryIds(row.terminal_delivery_id);
		if (!sealedTerminalPlan(store, row, ids) || receipt.originKey !== row.origin_key) return;
		store.trackHeldDeliveries(tx, key, {
			...receipt,
			evidence: { ...receipt.evidence, turnState: "done", terminalDeliveryIds: ids },
		});
		return;
	}
}

/** Release refusal evidence only after this captured owner completes durably. */
export function completeInboundTurn(
	store: Store,
	tx: WriteTx,
	opRef: string,
	unlinkedReason: TerminalUnlinkedReason = "no_delivery",
): number {
	const prompt = ownedTurnPrompt(store, opRef);
	const consumeExit = prompt !== undefined && confirmedStalledExit(store, prompt);
	const trigger = store.inbox.turnRow(opRef);
	const changed = store.inbox.turnComplete(tx, opRef, unlinkedReason);
	if (changed === 1 && trigger) resolveHeldReconciliation(store, tx, trigger, opRef);
	if (changed === 1) store.core.metaDelete(terminalPlanKey(opRef));
	if (changed === 1) store.core.metaDelete(turnHostIncarnationKey(opRef));
	if (changed === 1 && prompt) store.bindings.abandonBrokerPromptBusyRefusal(tx, prompt);
	if (changed === 1 && consumeExit) store.core.metaDelete(stalledExitProofKey(opRef));
	if (changed === 1) store.core.metaDelete(stalledAnswerKey(opRef));
	if (changed === 1) store.core.metaDelete(escalatedHoldKey(opRef));
	if (changed === 1) store.core.metaDelete(holdRequiresExitKey(opRef));
	if (changed === 1) store.core.metaDelete(holdActivityProvenanceKey(opRef));
	// Clean up relay unavailability tracker when turn completes (#766)
	if (changed === 1) store.core.metaDelete(relayUnavailableTrackerKey(opRef));
	if (changed === 1) store.core.metaDelete(retiredHoldDeadSinceKey(opRef));
	if (changed === 1) store.core.metaDelete(retiredHoldParkedKey(opRef));
	if (changed === 1) store.core.metaDelete(retiredHoldFirstSeenKey(opRef));
	if (changed === 1) store.core.metaDelete(escalationNoticeConfirmedKey(opRef));
	if (changed === 1) store.core.metaDelete(escalationNoticeReissuedKey(opRef));
	if (changed === 1 && trigger) {
		store.core.metaDelete(escalationNoticeLinkKey(trigger));
		// A reissue left unposted by a failed retry must not repeat after the answer.
		const intentKey = escalationNoticeKey(trigger.origin_key, opRef);
		if (store.core.metaGet(intentKey) === ESCALATION_NOTICE_REISSUE) store.core.metaDelete(intentKey);
	}
	if (trigger && (changed === 1 || store.inbox.turnRow(opRef)?.state === "done")) {
		clearSubmissionRetryMeta(store, trigger.origin_key, trigger.message_id);
	}
	if (changed === 1) store.core.metaDelete(terminalTextMissKey(opRef));
	if (changed === 1) store.core.metaDelete(toolBoundaryEndKey(opRef));
	if (changed === 1) store.core.metaDelete(heldOutputKey(opRef));
	return changed;
}

export function retryInboundTurn(
	store: Store,
	tx: WriteTx,
	opRef: string,
	options: { readonly provenance?: "submission" | "other" } = {},
): number {
	store.core.assertActive(tx);
	const trigger = store.inbox.turnRow(opRef);
	if (!trigger || trigger.turn_epoch === null) throw new Error(`turn ${opRef} has no retryable trigger`);
	if (store.bindings.isQuarantined("inbound", trigger.message_id)) throw new BrokerAuthorityError("quarantined");
	if (!trigger.state || trigger.state !== "pending" || !["bound", "accepted"].includes(trigger.turn_state ?? ""))
		throw new Error(`turn ${opRef} cannot be requeued from its current lifecycle state`);
	const key = freshTurnMetaKey(trigger.origin_key, trigger.turn_epoch, trigger.message_id);
	const prior = Number.parseInt(store.core.metaGet(key) ?? "0", 10);
	const attempt = Number.isSafeInteger(prior) && prior >= 0 ? prior + 1 : 1;
	const prompt = ownedTurnPrompt(store, opRef);
	const consumeExit = prompt !== undefined && confirmedStalledExit(store, prompt);
	// Every requeue consumes the trigger's shared retry budget, across epoch
	// rotations and regardless of provenance. Read before writing this epoch's
	// counter so a legacy epoch-scoped total is not counted twice.
	const sharedAttempt = freshTurnAttemptTotal(store, trigger.origin_key, trigger.message_id) + 1;
	store.core.metaSet(key, String(attempt));
	store.core.metaSet(freshTurnAttemptTotalKey(trigger.origin_key, trigger.message_id), String(sharedAttempt));
	if (options.provenance !== undefined)
		store.core.metaSet(
			freshTurnProvenanceKey(trigger.origin_key, trigger.turn_epoch, trigger.message_id),
			options.provenance,
		);
	const changed = store.inbox.turnRequeue(tx, opRef);
	if (changed > 0 && prompt) store.bindings.abandonBrokerPromptBusyRefusal(tx, prompt);
	if (changed > 0 && consumeExit) store.core.metaDelete(stalledExitProofKey(opRef));
	if (changed > 0) store.core.metaDelete(stalledAnswerKey(opRef));
	if (changed > 0) store.core.metaDelete(heldOutputKey(opRef));
	if (changed > 0) store.core.metaDelete(turnHostIncarnationKey(opRef));
	// The requeued turn gets a fresh opRef, so nothing else would clear this one's outage evidence.
	if (changed > 0) store.core.metaDelete(relayUnavailableTrackerKey(opRef));
	return attempt;
}

function retryProviderTransportTurn(store: Store, tx: WriteTx, opRef: string): number {
	store.core.assertActive(tx);
	const trigger = store.inbox.turnRow(opRef);
	if (!trigger || trigger.turn_epoch === null) throw new Error(`turn ${opRef} has no retryable trigger`);
	const retryKey = providerTransportRetryMetaKey(trigger.origin_key, trigger.turn_epoch, trigger.message_id);
	const previous = providerTransportRetryAttempt(store, trigger.origin_key, trigger.turn_epoch, trigger.message_id);
	retryInboundTurn(store, tx, opRef, { provenance: "other" });
	const attempt = previous + 1;
	store.core.metaSet(retryKey, String(attempt));
	return attempt;
}

export function setContextFloor(
	store: Store,
	tx: WriteTx,
	originKey: string,
	floorAt = new Date().toISOString(),
): void {
	store.core.assertActive(tx);
	const prefix = failedTurnKeyPrefix(originKey);
	const end = `${prefix}\uffff`;
	const failedOps = new Set(store.core.metaKeysInRange(prefix, end).map((key) => key.slice(prefix.length)));
	store.inbox.contextSetFloor(tx, originKey, floorAt, failedOps);
	store.core.metaDeleteRange(tx, prefix, end);
}

function clearFailedTurnResetCap(store: Store, tx: WriteTx, originKey: string): void {
	store.core.assertActive(tx);
	store.core.metaSet(failedTurnResetCapKey(originKey), "0");
}

function failedTurnResetCapped(store: Store, originKey: string): boolean {
	const cap = store.core.metaGet(failedTurnResetCapKey(originKey));
	return cap !== undefined && cap !== "0";
}

export function resetFailedTurn(
	store: Store,
	tx: WriteTx,
	input: {
		readonly originKey: string;
		readonly epoch: number;
		readonly sessionId: string;
		readonly opRef: string;
		readonly triggerMessageId: string;
		readonly bypassCap?: boolean;
	},
): number | undefined {
	store.core.assertActive(tx);
	const trigger = store.inbox.turnRow(input.opRef);
	const session = store.bindings.getSessionRecord(input.originKey);
	const dedupeKey = `failed-turn-reset:${createHash("sha256")
		.update(JSON.stringify([input.originKey, input.triggerMessageId]))
		.digest("hex")}`;
	const capKey = failedTurnResetCapKey(input.originKey);
	const cap = store.core.metaGet(capKey);
	if (
		!trigger ||
		trigger.origin_key !== input.originKey ||
		trigger.message_id !== input.triggerMessageId ||
		trigger.turn_epoch !== input.epoch ||
		trigger.bound_session_id !== input.sessionId ||
		trigger.state !== "pending" ||
		trigger.turn_state !== "accepted" ||
		session?.epoch !== input.epoch ||
		session.sessionId !== input.sessionId ||
		store.core.metaGet(dedupeKey) !== undefined ||
		(cap !== undefined && cap !== "0" && !input.bypassCap)
	)
		return undefined;
	if (completeInboundTurn(store, tx, input.opRef, "turn_failed") !== 1)
		throw new Error("failed turn completion lost its fence");
	store.core.metaSet(dedupeKey, "1");
	store.core.metaSet(capKey, "1");
	store.inbox.contextConsume(tx, [input.triggerMessageId]);
	return store.bindings.rotateEpoch(tx, input.originKey);
}
export const BIND_WEDGE_PROBE_STRIKES = 5;
/** A turn held for host capacity re-checks at this cadence even if no host frees in between. */
const HOST_CAPACITY_RETRY_MS = 5_000;
export type HostRetireReason = "host_capacity" | "host_idle";
export type HostAdmission = { readonly admitted: true } | { readonly admitted: false; readonly live: number };
/**
 * Sends between full persona preambles on one session when nothing proved the
 * context lost it. A compaction that both starts and regrows inside one turn
 * leaves no drop in the context percentage sampled before each send; this
 * bounds how long such a session can run without its persona.
 */
export const PERSONA_PREAMBLE_REFRESH_SENDS = 25;
/**
 * Context size at which the persona actor compacts a session itself before the
 * next send. gjc compacts at 300K tokens by default, and a prompt that pushes a
 * session over that line makes gjc compact before accepting it, inside a 30s
 * wait it cannot meet at that size: #회의실 failed eight turns in a row that way
 * (2026-09-30). Compacting here, between turns with the origin's queue held,
 * leaves a whole turn (preamble, message, tool output) of room below gjc's line.
 */
export const PERSONA_COMPACTION_TOKENS = 200_000;

/** What the actor last put into one session's context: the persona preamble and the usage seen since. */
type PersonaPreambleState = {
	readonly signature: string;
	readonly contextPercent: number;
	readonly sendsSince: number;
};

/** A session's context right before a send: its usage when readable, and whether the actor just compacted it. */
type PreparedContext = { readonly usage?: SessionContextUsage; readonly compacted: boolean };
/** Maximum number of retries for retryable agent errors (transient provider failures). */
const MAX_AGENT_ERROR_RETRY_ATTEMPTS = 2;
/** Initial delay before retrying a failed agent error, backs off exponentially. */
const AGENT_ERROR_RETRY_INITIAL_MS = 1_000;
/** Maximum delay before retrying a failed agent error. */
const AGENT_ERROR_RETRY_MAX_MS = 10_000;

export type PersonaActorState = "idle" | "turn-running";

export type PersonaRestartDrainOutcome = "drained" | "timed_out" | "stopped";
export const PERSONA_RESTART_DRAIN_WAIT_MS = 120_000;
export const PERSONA_RESTART_DRAIN_MAX_WAIT_MS = 300_000;

/**
 * Server-owned chat behavior attached to one durable persona turn. The actor
 * owns session/recovery ordering; this lifecycle owns only presentation,
 * bootstrap, context/memory, and delivery side effects.
 */
export interface PersonaTurnLifecycle {
	readonly text: string;
	/** Image inputs associated with the trigger; image rows cannot be consumed as text-only steers. */
	readonly images?: readonly PromptImage[];
	/**
	 * Stable persona preamble. The actor puts it into a session's context on the
	 * first send, after it changes, after the context shrank (compaction) or a
	 * failed turn, and every PERSONA_PREAMBLE_REFRESH_SENDS sends; other sends
	 * rely on the copy already in the context.
	 */
	readonly systemPreamble?: string;
	/** One-shot trusted context for this send only (the per-epoch session bootstrap). */
	readonly sessionBootstrap?: string;
	/** A changed AGENTS.md rides this send independently of the epoch bootstrap. */
	readonly agentsMdSection?: string;
	/**
	 * Rebuilds the per-epoch session bootstrap for a send whose session just lost
	 * history (a compaction, or a context reading lower than at the previous
	 * send). The one-shot copy rode the epoch's first send and a summary need not
	 * keep it, so the origin's channel record and rules index would be gone for
	 * the rest of the epoch. Absent, failing or resolving to nothing, the send
	 * retains its other trusted context.
	 */
	readonly rebuildSessionBootstrap?: () => Promise<string | undefined>;
	/** The selection applied by `model.set` before this session's first send. */
	readonly effectiveModel?: GjcModelSelection;
	/** GJC request tier; `priority` enables provider fast mode where supported. */
	readonly effectiveServiceTier?: GjcServiceTier;
	/** Legacy/send-time fallback only; persistent persona turns leave this unset. */
	readonly sendModelFallback?: GjcModelSelection;
	/**
	 * Message IDs that are included in this turn's unread context.
	 * Used to prevent double-delivery when a message in context is also steered.
	 */
	readonly contextMessageIds?: ReadonlySet<string>;
	/**
	 * Renders a message that arrives while this turn runs into the steer text.
	 * Owns the same speaker/place/reply header as the trigger so the model can
	 * tell who spoke; the actor wraps the result with the steer framing.
	 */
	renderSteer?(row: InboundMessageRow): string;
	/**
	 * The platform message a steer row carries, when the unread context window
	 * must be told it was read (undefined for loopback). Consumed in the SAME
	 * transaction as the steer acceptance, so a crash cannot separate them.
	 */
	steerContextMessageId?(row: InboundMessageRow): string | undefined;
	/** The steer landed in the session (durably, context consumed): release transient ownership. */
	onSteerAccepted?(input: PersonaSteerInput): void | Promise<void>;
	onFrame?(input: PersonaTailFrameInput): boolean | void | "held" | Promise<boolean | void | "held">;
	onTerminal?(input: PersonaTerminalInput): unknown;
	/**
	 * The operation finished but its answer is still pending: the trigger settles
	 * without one and a later lifecycle delivers it through `onTerminal`. Commit
	 * the turn's bookkeeping and end its presentation, but claim no terminal slot.
	 */
	onAnswerPending?(input: PersonaTurnIdentity): void | Promise<void>;
	onFailure?(input: PersonaFailureInput): void | Promise<void>;
	/** Persists one safe notice for an authenticated prompt refusal after its trigger is requeued. */
	onModelRefusal?(input: PersonaFailureInput): void | Promise<void>;
	onSettled?(input: PersonaTurnSettledInput): void | Promise<void>;
	onRetired?(input: PersonaTurnIdentity): void | Promise<void>;
	/**
	 * The turn was dropped WITHOUT a terminal: its send provably never landed
	 * (or its session is provably dead) and the trigger went back to plain
	 * pending for a fresh dispatch. Nothing will ever call onTerminal/onFailure
	 * for this lifecycle; a heartbeat left running here outlives the turn.
	 */
	onReleased?(input: PersonaTurnIdentity): void | Promise<void>;
	onStall?(input: PersonaTurnIdentity & { elapsedMs: number }): void | Promise<void>;
}

export interface PersonaTurnIdentity {
	readonly originKey: string;
	readonly epoch: number;
	readonly sessionId: string;
	readonly turn: InboundTurn;
}

export interface PersonaTurnStartInput extends PersonaTurnIdentity {
	/** The trigger row; the one prompt body of this turn. */
	readonly trigger: InboundMessageRow;
	/**
	 * Present only for a settlement lifecycle: the context an already sent prompt
	 * durably claimed, or only the failed trigger for a local preflight rejection.
	 * No new context window is prepared or committed for it (#686).
	 */
	readonly sentContextIds?: readonly string[];
}

export interface PersonaTailFrameInput extends PersonaTurnIdentity {
	readonly frame: TailFrame;
}

export interface PersonaSteerInput extends PersonaTurnIdentity {
	readonly row: InboundMessageRow;
}

export interface PersonaTerminalInput extends PersonaTurnIdentity {
	readonly text: string;
	readonly status: StatusReport;
	/**
	 * `text` is this turn's answer but was already posted to the origin (under
	 * another turn's delivery): record it and settle presentation, never post it again.
	 */
	readonly alreadyPosted?: boolean;
	/**
	 * The trigger's existing terminal claim map matched a sealed plan before this
	 * recovery callback cleared the marker for sweep safety.
	 */
	readonly priorTerminalPlanSealed?: boolean;
}

export interface PersonaFailureInput extends PersonaTurnIdentity {
	readonly error: Error;
	readonly status?: StatusReport;
	/** The gateway must show the cutoff notice even when an earlier interim was delivered. */
	readonly forceFailureNotice?: boolean;
	/** Set when the turn hit a usage limit and will be continued by itself at this time. */
	readonly resumesAtMs?: number;
	/**
	 * The answer this turn wrote before it failed, read from the transcript
	 * because no relay showed it (#210). A written reply must not die with the
	 * turn that produced it.
	 */
	readonly recoveredText?: string;
	/** The trigger's existing terminal claim map matched a sealed plan before recovery cleared it. */
	readonly priorTerminalPlanSealed?: boolean;
}

export interface PersonaTurnSettledInput extends PersonaTurnIdentity {
	/** JSON terminal-slot claims after the trigger row reached `done`; NULL means no slot claimed yet. */
	readonly terminalDeliveryId: string | null;
}

export interface PersonaBindHoldInput {
	readonly originKey: string;
	readonly trigger: InboundMessageRow;
	readonly reason: string;
	readonly notice: string;
	readonly verdict: BrokerLivenessVerdict | undefined;
}

/** Bind-hold reason for a turn whose unresolved hold was escalated to a retired hold (#686). */
export const UNRESOLVED_HOLD_ESCALATED = "unresolved_hold_escalated";
/** How often a parked dead retired hold is still probed for a late terminal, instead of every sweep. */
export const RETIRED_HOLD_PARKED_PROBE_MS = 60 * 60_000;

export const AGENT_RUN_GRACE_MS = 120_000;
export const AGENT_RUN_MAX_MS = 6 * 60 * 60_000;
const AGENT_RUN_NOTICE_DELAY_MS = 3_000;

type AgentRunObserver = {
	readonly sessionId: string;
	readonly epoch: number;
	readonly generation: number;
	settledAt: number;
	until: number;
	tail?: TailHandle;
	firstEndAt?: number;
	batchId?: string;
	active?: boolean;
	lost?: boolean;
	noticeTimer?: unknown;
	/** The pending end was inferred from host state, not observed; an owed report confirms it first (#993). */
	inferredEnd?: boolean;
	/** Attached before the global discovery snapshot only to observe lifecycle ends during its wait. */
	discovery?: boolean;
};

/** Snapshot idle observation retained across a deferred discovery retry. */
type ObserverDiscoveryCompletion = {
	readonly sessionId: string;
	readonly epoch: number;
	readonly generation: number;
	readonly idleAt: number;
};

/** Run-specific active evidence for an autonomous completion during discovery. */
type ObserverDiscoveryActive = {
	readonly sessionId: string;
	readonly epoch: number;
	readonly generation: number;
	readonly turnSerial: number;
	readonly activeAt: number;
	readonly hostIncarnation?: string;
};

/** Durable provenance of an observed autonomous end, replayed after a restart. */
type PendingAutonomousCompletion = {
	readonly sessionId: string;
	readonly epoch: number;
	readonly batchId: string;
	readonly observedAt: number;
};

export interface PersonaSessionManagerOptions {
	readonly database: Store;
	readonly port: SessionPort;
	readonly instanceId: string;
	readonly repo: string;
	/** GJC agent directory, used to read broker exit information. */
	readonly brokerAgentDir?: string;
	/** Startup model/preset passed to session.create; conversation overrides may replace it later. */
	readonly sessionModel?: GjcModelSelection;
	readonly stallTimeoutMs?: number;
	readonly brokerGeneration?: () => number;
	/** Current broker health; an idle host cannot consume capacity while its broker is unavailable. */
	readonly brokerAvailable?: () => boolean;
	readonly now?: () => number;
	readonly setTimeout?: (work: () => void, delayMs: number) => unknown;
	readonly clearTimeout?: (timer: unknown) => void;
	/** Process-wide sweep admission shared with the other sweep drivers; a private one when omitted. */
	readonly sweep?: SweepLimiter;
	/** Pause before the single re-send of a turn that failed in its submission phase. */
	readonly submissionRetryDelayMs?: number;
	/** Builds the server delivery/bootstrap lifecycle before an accepted SDK send. */
	readonly onTurnStart?: (input: PersonaTurnStartInput) => PersonaTurnLifecycle | Promise<PersonaTurnLifecycle>;
	/** Removes ephemeral request ownership after /new discarded not-yet-dispatched rows. */
	readonly onInboundDiscard?: (messageIds: readonly string[]) => void | Promise<void>;
	/** Compatibility observer for direct actor tests; product delivery belongs in onTurnStart. */
	readonly onAssistantText?: (input: {
		originKey: string;
		sessionId: string;
		eventId: string;
		deliveryId: string;
		text: string;
	}) => void | Promise<void>;
	readonly onSteerAccepted?: (input: { originKey: string; messageId: string; opRef: string }) => void | Promise<void>;
	/**
	 * Lifecycle-less counterpart of `steerContextMessageId` for a hold resolved
	 * after its turn ended or after a restart.
	 */
	readonly heldSteerContextMessageId?: (row: InboundMessageRow) => string | undefined;
	/**
	 * Lifecycle-less counterpart of `onSteerAccepted`: release transient
	 * ownership of a steer whose outcome was learnt after the turn's lifecycle
	 * was gone. Context is already consumed durably by then. `abandoned` marks a
	 * steer closed because its session is gone (the model may never have seen
	 * it), as opposed to one the runtime recorded as accepted.
	 */
	readonly onHeldSteerAccepted?: (input: {
		originKey: string;
		row: InboundMessageRow;
		opRef: string;
		abandoned?: boolean;
	}) => void | Promise<void>;
	/** Judges the SDK daemon from its discovery file after an identical bind-failure streak. */
	readonly brokerLiveness?: BrokerLivenessProbe;
	/** Emits a cause-bearing hold notice while the inbound trigger remains pending. */
	readonly onBindHold?: (input: PersonaBindHoldInput) => void | Promise<void>;
	/** Whether the transport can still address the recipient after settlement. */
	readonly canDeliverLate?: (originKey: string) => boolean;
	/** Continue a turn that hit Claude's 5-hour usage limit once it resets. Off by default. */
	readonly resumeAfterLimit?: boolean;
	/** Records a failed persona bind in the durable SLO journal. */
	readonly onSloEvent?: (code: "persona_bind_failed", at: number) => void;
	/** Readiness observers receive bind outcomes separately from the durable SLO event stream. */
	readonly onBindFailure?: (input: {
		readonly originKey: string;
		readonly detail: string;
		readonly at: number;
	}) => void;
	/** Reports a session failure before an inbound turn is accepted. */
	readonly onSessionCreateFailure?: (input: {
		readonly originKey: string;
		readonly code: string;
		readonly detail: string;
		readonly at: number;
	}) => void;
	/** Reports failures applying model or service-tier settings before a turn is sent. */
	readonly onPreSendFailure?: (input: {
		readonly originKey: string;
		readonly detail: string;
		readonly at: number;
	}) => void;
	/** Reports a session as ready after it accepts an inbound turn. */
	readonly onSessionReady?: (input: { readonly originKey: string; readonly at: number }) => void;
	/** Fires once when a restart drain id first takes the dispatch hold; repeated drain calls for it do not. */
	readonly onRestartDrainStarted?: (restartId: string) => void;
	/** Fires when a restart drain is cancelled and dispatch resumes without this process exiting for it. */
	readonly onRestartDrainCancelled?: (restartId: string) => void;
	/** Fires when a supervisor's dispatch hold is handed to an owner restart. */
	readonly onRestartDrainTransferred?: (restartId: string, nextRestartId: string) => void;
	/** Cap on concurrently live persona session hosts; default DEFAULT_SESSIONS_MAX_LIVE_HOSTS. */
	readonly maxLiveHosts?: number;
	/** Idle persona hosts older than this are ended by sweepIdleHosts; default DEFAULT_SESSIONS_IDLE_RETIRE_MS. */
	readonly hostIdleRetireMs?: number;
	/** Busy host without progress for this long is ended and rebound; default DEFAULT_SESSIONS_BUSY_STALL_MS (#687). */
	readonly busyStallMs?: number;
	/** Unknown-state turn on a dead host holds its origin at most this long; default DEFAULT_SESSIONS_UNRESOLVED_HOLD_MS (#686). */
	readonly unresolvedHoldMs?: number;
	/** Escalated retired hold on a host not live this long is parked; default DEFAULT_SESSIONS_RETIRED_HOLD_ABANDON_MS. */
	readonly retiredHoldAbandonMs?: number;
	/**
	 * Whether the origin confirmed the escalation notice posted for this trigger.
	 * A retired hold is abandoned only after it did. Unset means there is no
	 * delivery ledger (the notice hook itself is final), which counts as confirmed.
	 */
	readonly escalationNoticeReceipt?: (input: {
		originKey: string;
		trigger: InboundMessageRow;
	}) => EscalationNoticeReceipt;
	/** Called when a reverse request from the SDK host arrives. */
	readonly onReverseRequest?: (input: {
		originKey: string;
		sessionId: string;
		triggerAuthorId?: string;
		tail: TailHandle;
		input: {
			id: string;
			connectionId: string;
			capability: string;
			leaseId: string;
			payload: { method: string; payload: unknown };
		};
	}) => void | Promise<void>;
	/** Default locale for gateway system notices. */
	readonly defaultLocale?: SupportedLocale;
	/** Gateway runtime enables adapter coordination for legacy Discord thread roots. */
	readonly deferLegacyDiscordThreadRoots?: boolean;
	readonly legacyDiscordThreadRootAdapterWaitMs?: number;
	readonly log?: (line: string, level?: LogLevel) => void;
}

/**
 * One durable mailbox per origin. Every inbound admission, tail event, broker
 * generation change, and reset is ordered by one actor whose binding is fenced
 * by origin, epoch, session, and generation.
 */
export class PersonaSessionManager {
	readonly #database: Store;
	readonly #port: SessionPort;
	readonly #instanceId: string;
	readonly #repo: string;
	readonly #brokerAgentDir: string | undefined;
	#sessionModel: GjcModelSelection | undefined;
	#stallTimeoutMs: number;
	readonly #brokerGeneration: () => number;
	readonly #brokerAvailable: (() => boolean) | undefined;
	readonly #now: () => number;
	readonly #setTimeout: (work: () => void, delayMs: number) => unknown;
	readonly #clearTimeout: (timer: unknown) => void;
	readonly #sweep: SweepLimiter;
	readonly #sweepTurns = new SweepTurns();
	/** The one in-flight recovery sweep; a second caller joins it instead of fanning out again. */
	#recovering: Promise<void> | undefined;
	readonly #submissionRetryDelayMs: number;
	readonly #onTurnStart: PersonaSessionManagerOptions["onTurnStart"];
	readonly #onInboundDiscard: PersonaSessionManagerOptions["onInboundDiscard"];
	readonly #onAssistantText: PersonaSessionManagerOptions["onAssistantText"];
	readonly #onSteerAccepted: PersonaSessionManagerOptions["onSteerAccepted"];
	readonly #onHeldSteerAccepted: PersonaSessionManagerOptions["onHeldSteerAccepted"];
	readonly #heldSteerContextMessageId: PersonaSessionManagerOptions["heldSteerContextMessageId"];
	readonly #brokerLiveness: BrokerLivenessProbe | undefined;
	readonly #onBindHold: PersonaSessionManagerOptions["onBindHold"];
	readonly canDeliverLate: (originKey: string) => boolean;
	readonly resumeAfterLimit: boolean;
	readonly #escalationNoticeReceipt: PersonaSessionManagerOptions["escalationNoticeReceipt"];
	readonly #onReverseRequest: PersonaSessionManagerOptions["onReverseRequest"];
	readonly #onSloEvent: PersonaSessionManagerOptions["onSloEvent"];
	readonly #onBindFailure: PersonaSessionManagerOptions["onBindFailure"];
	readonly #onSessionCreateFailure: PersonaSessionManagerOptions["onSessionCreateFailure"];
	readonly #onPreSendFailure: PersonaSessionManagerOptions["onPreSendFailure"];
	readonly #onSessionReady: PersonaSessionManagerOptions["onSessionReady"];
	readonly #onRestartDrainStarted: PersonaSessionManagerOptions["onRestartDrainStarted"];
	readonly #onRestartDrainCancelled: PersonaSessionManagerOptions["onRestartDrainCancelled"];
	readonly #onRestartDrainTransferred: PersonaSessionManagerOptions["onRestartDrainTransferred"];
	readonly #deferLegacyDiscordThreadRoots: boolean;
	readonly #legacyDiscordRootAdapterWaitMs: number;
	/** Pending legacy roots that already existed when this gateway started. */
	readonly #legacyDiscordRootStartupRowIds: ReadonlySet<string>;
	/** Startup legacy root message id -> its parent-channel origin key. */
	readonly #legacyDiscordRootStartupOriginKeys: ReadonlyMap<string, string>;
	/** Startup thread origins paired with a pending legacy root (thread id = root message id). */
	readonly #legacyDiscordRootThreadOrigins: ReadonlyMap<
		string,
		{ readonly rootId: string; readonly rootOriginKey: string }
	>;
	#legacyDiscordRootRecoveryReleased = false;
	readonly #legacyDiscordRootWaiters = new Set<string>();
	#legacyDiscordRootAdapterTimer: unknown;
	#legacyDiscordRootCapableAdapterConnected = false;
	readonly #log: (line: string, level?: LogLevel) => void;
	readonly #localizationResolver: LocalizationResolver;
	readonly #actors = new Map<string, OriginActor>();
	/** Actors currently waiting on host capacity (avoids scanning all 100k actors on hostFreed). */
	readonly #heldActors = new Set<OriginActor>();
	/** Host slots claimed by bind attempts that have not yet become live actors. */
	readonly #hostAdmissionReservations = new Map<OriginActor, "free" | "replacement">();
	/** At most one reserved admission may concurrently retire an idle host to make room. */
	#hostReplacementAdmissionOwner: OriginActor | undefined;
	#maxLiveHosts: number;
	#hostIdleRetireMs: number;
	#busyStallMs: number;
	#unresolvedHoldMs: number;
	#retiredHoldAbandonMs: number;
	#draining = false;
	#restartDrainId: string | undefined;
	#restartDrainDrained = false;
	#stopped = false;

	constructor(options: PersonaSessionManagerOptions) {
		this.#database = options.database;
		this.#port = options.port;
		this.#instanceId = options.instanceId;
		this.#repo = options.repo;
		this.#brokerAgentDir = options.brokerAgentDir;
		this.#sessionModel = options.sessionModel;
		this.#stallTimeoutMs = positiveInteger(options.stallTimeoutMs, DEFAULT_STALL_TIMEOUT_MS, "stallTimeoutMs");
		this.#brokerGeneration = options.brokerGeneration ?? (() => 0);
		this.#brokerAvailable = options.brokerAvailable;
		this.#now = options.now ?? (() => Date.now());
		this.#setTimeout = options.setTimeout ?? ((work: () => void, delayMs: number) => setTimeout(work, delayMs));
		this.#clearTimeout =
			options.clearTimeout ?? ((timer: unknown) => clearTimeout(timer as ReturnType<typeof setTimeout>));
		this.#sweep = options.sweep ?? new SweepLimiter();
		this.#submissionRetryDelayMs = options.submissionRetryDelayMs ?? SUBMISSION_RETRY_DELAY_MS;
		this.#deferLegacyDiscordThreadRoots = options.deferLegacyDiscordThreadRoots === true;
		this.#legacyDiscordRootAdapterWaitMs = positiveInteger(
			options.legacyDiscordThreadRootAdapterWaitMs,
			LEGACY_DISCORD_ROOT_ADAPTER_WAIT_MS,
			"legacyDiscordThreadRootAdapterWaitMs",
		);
		const startupPendingRows = this.#deferLegacyDiscordThreadRoots ? this.#database.inbox.pendingRows() : [];
		const rootById = new Map<string, { readonly originKey: string; readonly channelId: string }>();
		for (const row of startupPendingRows) {
			if (!isLegacyDiscordThreadRoot(row)) continue;
			const channelId = legacyDiscordThreadRootChannelId(row);
			if (channelId === undefined) continue;
			rootById.set(row.message_id, { originKey: row.origin_key, channelId });
		}
		this.#legacyDiscordRootStartupRowIds = new Set(rootById.keys());
		this.#legacyDiscordRootStartupOriginKeys = new Map(
			[...rootById.entries()].map(([messageId, root]) => [messageId, root.originKey]),
		);
		const pairedThreadOrigins = new Map<string, { readonly rootId: string; readonly rootOriginKey: string }>();
		for (const row of startupPendingRows) {
			if (row.source !== "platform" || row.state !== "pending" || row.turn_state !== null) continue;
			const origin = parseOriginObject(row.origin_ref_json);
			if (origin?.platform !== "discord" || origin.kind !== "thread") continue;
			const rootId = origin.conversationId;
			const parentId = origin.parentId;
			if (typeof rootId !== "string" || typeof parentId !== "string") continue;
			const root = rootById.get(rootId);
			if (root === undefined || parentId !== root.channelId) continue;
			pairedThreadOrigins.set(row.origin_key, { rootId, rootOriginKey: root.originKey });
		}
		this.#legacyDiscordRootThreadOrigins = pairedThreadOrigins;
		this.#onTurnStart = options.onTurnStart;
		this.#onInboundDiscard = options.onInboundDiscard;
		this.#onAssistantText = options.onAssistantText;
		this.#onSteerAccepted = options.onSteerAccepted;
		this.#onHeldSteerAccepted = options.onHeldSteerAccepted;
		this.#heldSteerContextMessageId = options.heldSteerContextMessageId;
		this.#brokerLiveness = options.brokerLiveness;
		this.#onBindHold = options.onBindHold;
		this.canDeliverLate = options.canDeliverLate ?? (() => true);
		this.resumeAfterLimit = options.resumeAfterLimit === true;
		this.#escalationNoticeReceipt = options.escalationNoticeReceipt;
		this.#onReverseRequest = options.onReverseRequest;
		this.#maxLiveHosts = positiveInteger(options.maxLiveHosts, DEFAULT_SESSIONS_MAX_LIVE_HOSTS, "maxLiveHosts");
		this.#hostIdleRetireMs = positiveInteger(
			options.hostIdleRetireMs,
			DEFAULT_SESSIONS_IDLE_RETIRE_MS,
			"hostIdleRetireMs",
		);
		this.#busyStallMs = positiveInteger(options.busyStallMs, DEFAULT_SESSIONS_BUSY_STALL_MS, "busyStallMs");
		this.#unresolvedHoldMs = positiveInteger(
			options.unresolvedHoldMs,
			DEFAULT_SESSIONS_UNRESOLVED_HOLD_MS,
			"unresolvedHoldMs",
		);
		this.#retiredHoldAbandonMs = positiveInteger(
			options.retiredHoldAbandonMs,
			DEFAULT_SESSIONS_RETIRED_HOLD_ABANDON_MS,
			"retiredHoldAbandonMs",
		);
		this.#log = options.log ?? ((line: string, level?: LogLevel) => console[level ?? "info"](line));
		this.#onSloEvent = options.onSloEvent;
		this.#onBindFailure = options.onBindFailure;
		this.#onSessionCreateFailure = options.onSessionCreateFailure;
		this.#onPreSendFailure = options.onPreSendFailure;
		this.#onSessionReady = options.onSessionReady;
		this.#onRestartDrainStarted = options.onRestartDrainStarted;
		this.#onRestartDrainCancelled = options.onRestartDrainCancelled;
		this.#onRestartDrainTransferred = options.onRestartDrainTransferred;
		this.#localizationResolver = new LocalizationResolver(options.defaultLocale ?? "en");
	}

	#observeRestartDrain(event: string, notify: () => void): void {
		try {
			notify();
		} catch (error) {
			this.#log(`persona restart drain ${event} observer failed: ${safeDiagnostic(error)}`, "error");
		}
	}

	/**
	 * Tracks whether a Discord adapter that negotiated thread-root reconciliation
	 * is currently connected. A capable adapter keeps startup legacy roots held
	 * across failed or late recovery queries; an absent or older adapter must not
	 * stall admission forever.
	 */
	noteLegacyDiscordRootAdapterCapability(capable: boolean): void {
		this.#legacyDiscordRootCapableAdapterConnected = capable;
		if (capable) return;
		this.#scheduleLegacyDiscordRootAdapterWait();
	}

	#scheduleLegacyDiscordRootAdapterWait(): void {
		if (
			this.#stopped ||
			!this.#deferLegacyDiscordThreadRoots ||
			this.#legacyDiscordRootRecoveryReleased ||
			this.#legacyDiscordRootAdapterTimer !== undefined ||
			this.#legacyDiscordRootWaiters.size === 0
		)
			return;
		this.#legacyDiscordRootAdapterTimer = this.schedule(() => {
			this.#legacyDiscordRootAdapterTimer = undefined;
			this.#log(
				`legacy_discord_thread_root_adapter_wait_expired origins=${this.#legacyDiscordRootWaiters.size}`,
				"warn",
			);
			if (this.#legacyDiscordRootCapableAdapterConnected) {
				this.#log(
					`legacy_discord_thread_root_adapter_wait_held origins=${this.#legacyDiscordRootWaiters.size} reason=capable_adapter_connected`,
					"warn",
				);
				return;
			}
			void this.releaseLegacyDiscordRootAdmissions();
		}, this.#legacyDiscordRootAdapterWaitMs);
	}

	/**
	 * Startup recovery holds an eligible legacy Discord parent-channel root until
	 * the adapter's recovery pass had a chance to submit its thread origin. The
	 * paired thread origin is held too: a child reply persisted under the thread
	 * while the root stayed in the parent channel must not overtake the root. The
	 * actor mailbox remains unbound, so the no-move-after-bind fence is intact.
	 */
	deferLegacyDiscordRootAdmission(originKey: string): boolean {
		if (!this.#deferLegacyDiscordThreadRoots || this.#legacyDiscordRootRecoveryReleased) return false;
		const trigger = this.#database.inbox.pendingOldest(originKey);
		if (trigger === undefined) return false;
		let held = isLegacyDiscordThreadRoot(trigger) && this.#legacyDiscordRootStartupRowIds.has(trigger.message_id);
		if (!held) {
			const relation = this.#legacyDiscordRootThreadOrigins.get(originKey);
			if (relation !== undefined) {
				// Release once the root moved to this thread origin (the thread starter
				// row sorts first there) or was classified/discarded in the channel.
				const root = this.#database.inbox.messageRow(relation.rootId, relation.rootOriginKey);
				held = root !== undefined && isLegacyDiscordThreadRoot(root);
			}
		}
		if (!held) return false;
		// Only rows already pending before this gateway started are startup
		// recovery work. A mention that arrived after startup is processed
		// immediately even if no adapter recovery signal has arrived yet.
		this.#legacyDiscordRootWaiters.add(originKey);
		this.#scheduleLegacyDiscordRootAdapterWait();
		return true;
	}

	/**
	 * Startup legacy Discord roots still pending under their parent-channel origin,
	 * ordered by message id after `cursor`. Message-id paging never skips a root
	 * when earlier pages are processed or reconciled between queries.
	 */
	pendingLegacyDiscordRoots(cursor?: string): readonly PendingLegacyThreadRoot[] {
		if (!this.#deferLegacyDiscordThreadRoots || this.#legacyDiscordRootRecoveryReleased) return [];
		const roots: PendingLegacyThreadRoot[] = [];
		for (const row of this.#database.inbox.pendingRows()) {
			if (cursor !== undefined && row.message_id <= cursor) continue;
			if (!this.#legacyDiscordRootStartupRowIds.has(row.message_id)) continue;
			if (!isLegacyDiscordThreadRoot(row)) continue;
			let origin: unknown;
			try {
				origin = JSON.parse(row.origin_ref_json);
			} catch {
				continue;
			}
			const conversationId =
				typeof origin === "object" && origin !== null
					? (origin as { readonly conversationId?: unknown }).conversationId
					: undefined;
			if (typeof conversationId !== "string" || conversationId.length === 0) continue;
			roots.push({ messageId: row.message_id, channelId: conversationId });
		}
		roots.sort((left, right) => (left.messageId < right.messageId ? -1 : left.messageId > right.messageId ? 1 : 0));
		return roots;
	}

	#wakeLegacyDiscordRootWaiters(originKeys: readonly string[]): void {
		if (this.#stopped || originKeys.length === 0) return;
		for (const originKey of originKeys) {
			this.#legacyDiscordRootWaiters.delete(originKey);
			const actor = this.#actors.get(originKey);
			if (!actor) continue;
			void actor
				.enqueue(async () => await actor.admit())
				.catch((error: unknown) =>
					this.#log(`legacy discord thread root wake failed origin=${originKey}: ${safeDiagnostic(error)}`, "error"),
				);
		}
	}

	/** Re-evaluate held roots and paired children after a root was discarded. */
	#refreshLegacyDiscordRootWaiters(messageIds: readonly string[]): void {
		if (!this.#deferLegacyDiscordThreadRoots || this.#legacyDiscordRootRecoveryReleased) return;
		const affected = new Set<string>();
		for (const messageId of messageIds) {
			const originKey = this.#legacyDiscordRootStartupOriginKeys.get(messageId);
			if (originKey !== undefined) affected.add(originKey);
			for (const [threadKey, relation] of this.#legacyDiscordRootThreadOrigins) {
				if (relation.rootId === messageId) affected.add(threadKey);
			}
		}
		if (affected.size === 0) return;
		this.#wakeLegacyDiscordRootWaiters(
			[...affected].filter((originKey) => this.#legacyDiscordRootWaiters.has(originKey)),
		);
	}

	/** Adapter recovery completed (or an older adapter cannot reconcile): admit held roots and children. */
	async releaseLegacyDiscordRootAdmissions(): Promise<void> {
		if (!this.#deferLegacyDiscordThreadRoots) return;
		this.#legacyDiscordRootRecoveryReleased = true;
		if (this.#legacyDiscordRootAdapterTimer !== undefined) {
			this.cancel(this.#legacyDiscordRootAdapterTimer);
			this.#legacyDiscordRootAdapterTimer = undefined;
		}
		const waiters = [...this.#legacyDiscordRootWaiters];
		this.#legacyDiscordRootWaiters.clear();
		if (waiters.length === 0 || this.#stopped) return;
		await Promise.all(
			waiters.map(async (originKey) => {
				const actor = this.#actors.get(originKey);
				if (!actor) return;
				await actor.enqueue(async () => await actor.admit());
			}),
		);
	}

	/** Call only after inboundEnqueue's durable acceptance boundary. */
	notifyInbound(originKey: string): Promise<void> {
		if (this.#stopped || this.#draining) return Promise.resolve();
		return this.#actor(originKey).enqueue(async () => await this.#actor(originKey).admit());
	}

	/** Current durable/in-memory admission hold for lane-report decisions. */
	admissionHold(originKey: string): string | undefined {
		return this.#actor(originKey).admissionHold();
	}

	/** Synchronous sweep fence: live actor work must finish before durable recovery can requeue its turn. */
	ownsTurn(originKey: string, opRef: string): boolean {
		return this.#actors.get(originKey)?.ownsTurn(opRef) ?? false;
	}

	/** Running-server heartbeat for tail-stall detection and bounded status reconciliation. */
	checkStalls(): void {
		if (this.#stopped) return;
		this.#port.checkStalls(this.#now());
	}

	get stopped(): boolean {
		return this.#stopped;
	}

	get sweepLimiter(): SweepLimiter {
		return this.#sweep;
	}

	get draining(): boolean {
		return this.#draining;
	}

	get restartDrainActive(): boolean {
		return this.#restartDrainId !== undefined;
	}

	get restartDrainId(): string | undefined {
		return this.#restartDrainId;
	}

	/** True once the current restart drain completed its active-turn wait. */
	get restartDrainDrained(): boolean {
		return this.#restartDrainId !== undefined && this.#restartDrainDrained;
	}

	get onReverseRequest(): PersonaSessionManagerOptions["onReverseRequest"] {
		return this.#onReverseRequest;
	}

	/** Presentation/recovery tick; the port's stall check never sends an abort. */
	tick(originKey?: string): Promise<void> {
		if (this.#stopped) return Promise.resolve();
		this.#port.checkStalls(this.#now());
		const actors = originKey ? [this.#actor(originKey)] : [...this.#actors.values()];
		return this.#sweepActors("tick", actors, async (actor) => await actor.tick()).then(() => undefined);
	}

	/**
	 * Runs one sweep unit per actor, one origin at a time: each unit holds the
	 * driver's sweep turn (taken outside the mailboxes), so the next origin
	 * starts only when the current unit finished or is inside a control
	 * operation. A unit whose busy mailbox does not start it within
	 * SWEEP_MAILBOX_WAIT_MS is deferred: it reads and applies nothing, and the
	 * next sweep visits the origin again. Resolves with the actors whose unit
	 * ran once every started unit finished; rejects like the former fan-out
	 * when a unit fails.
	 */
	async #sweepActors(
		driver: string,
		actors: readonly OriginActor[],
		work: (actor: OriginActor) => Promise<void>,
	): Promise<OriginActor[]> {
		const startedAt = this.#now();
		const turns: SweepTurn[] = [];
		let deferred = 0;
		const started: Array<Promise<OriginActor>> = [];
		for (const actor of actors) {
			if (this.#stopped) {
				break;
			}
			const turn = this.#sweepTurns.tryTake() ?? (await this.#sweepTurns.take());
			turns.push(turn);
			// An idle mailbox starts the unit on its next turn; only a busy one can defer it.
			const unit = actor.mailboxBusy
				? await this.#startBusySweepUnit(driver, actor, turn, work)
				: {
						done: actor.enqueueSweep(
							turn,
							() => true,
							async () => await work(actor),
						),
					};
			if (!unit) {
				deferred++;
				continue;
			}
			const finished = unit.done.then(() => actor);
			// Observed by Promise.all below; the loop keeps starting other units meanwhile.
			finished.catch(() => {});
			started.push(finished);
		}
		try {
			const results = await Promise.allSettled(started);
			const failure = results.find((result) => result.status === "rejected");
			if (failure?.status === "rejected") throw failure.reason;
			return results.flatMap((result) => (result.status === "fulfilled" ? [result.value] : []));
		} finally {
			if (actors.length > 0) {
				const probes = turns.reduce((sum, turn) => sum + turn.readCount, 0);
				const handedOn = turns.filter((turn) => turn.handedOn).length;
				this.#log(
					`persona_recovery_sweep driver=${driver} origins=${actors.length} started=${started.length} deferred=${deferred} probes=${probes} handed_on=${handedOn} duration_ms=${this.#now() - startedAt}`,
					probes === 0 && deferred === 0 ? "debug" : "info",
				);
			}
		}
	}

	/**
	 * A busy mailbox gets SWEEP_MAILBOX_WAIT_MS to reach the unit; otherwise the
	 * origin is deferred and the turn goes to the next origin. Returns the
	 * started unit (wrapped: awaiting it must not wait for the unit to finish),
	 * or undefined when deferred.
	 */
	async #startBusySweepUnit(
		driver: string,
		actor: OriginActor,
		turn: SweepTurn,
		work: (actor: OriginActor) => Promise<void>,
	): Promise<{ readonly done: Promise<unknown> } | undefined> {
		let abandoned = false;
		let started = false;
		let signal!: () => void;
		const decided = new Promise<void>((resolve) => {
			signal = resolve;
		});
		const timer = this.#setTimeout(signal, SWEEP_MAILBOX_WAIT_MS);
		const unit = actor.enqueueSweep(
			turn,
			() => {
				if (abandoned) return false;
				started = true;
				signal();
				return true;
			},
			async () => await work(actor),
		);
		// A stopped actor never runs the task: its settled promise decides too.
		void unit.then(signal, signal);
		await decided;
		this.#clearTimeout(timer);
		if (started) return { done: unit };
		abandoned = true;
		turn.release();
		if (!this.#stopped && !actor.stopped)
			this.#log(
				`sweep_origin_deferred origin=${actor.originKey} driver=${driver} reason=mailbox_busy wait_ms=${SWEEP_MAILBOX_WAIT_MS}`,
				"warn",
			);
		void unit.catch(() => {});
		return undefined;
	}

	setStallTimeoutMs(timeoutMs: number | undefined): void {
		if (this.#stopped) return;
		this.#stallTimeoutMs = positiveInteger(timeoutMs, DEFAULT_STALL_TIMEOUT_MS, "stallTimeoutMs");
		this.#port.setStallTimeoutMs(this.#stallTimeoutMs);
	}

	/** Live-reloaded `sessions` policy; a lowered cap takes effect at the next bind and sweep, never by killing busy hosts. */
	setHostLimits(config: SessionHostConfig | undefined): void {
		if (this.#stopped) return;
		this.#maxLiveHosts = positiveInteger(config?.maxLiveHosts, DEFAULT_SESSIONS_MAX_LIVE_HOSTS, "maxLiveHosts");
		this.#hostIdleRetireMs = positiveInteger(config?.idleRetireMs, DEFAULT_SESSIONS_IDLE_RETIRE_MS, "hostIdleRetireMs");
		this.#busyStallMs = positiveInteger(config?.busyStallMs, DEFAULT_SESSIONS_BUSY_STALL_MS, "busyStallMs");
		this.#unresolvedHoldMs = positiveInteger(
			config?.unresolvedHoldMs,
			DEFAULT_SESSIONS_UNRESOLVED_HOLD_MS,
			"unresolvedHoldMs",
		);
		this.#retiredHoldAbandonMs = positiveInteger(
			config?.retiredHoldAbandonMs,
			DEFAULT_SESSIONS_RETIRED_HOLD_ABANDON_MS,
			"retiredHoldAbandonMs",
		);
	}

	get busyStallMs(): number {
		return this.#busyStallMs;
	}

	get unresolvedHoldMs(): number {
		return this.#unresolvedHoldMs;
	}

	get retiredHoldAbandonMs(): number {
		return this.#retiredHoldAbandonMs;
	}

	get maxLiveHosts(): number {
		return this.#maxLiveHosts;
	}

	get hostIdleRetireMs(): number {
		return this.#hostIdleRetireMs;
	}

	/** Origins this gateway counts as holding a live session host; idle IDs do not count while the broker is unavailable. */
	liveHostCount(): number {
		let live = 0;
		for (const actor of this.#actors.values()) if (actor.hostLive) live++;
		return live;
	}

	/**
	 * Admission for an origin about to bind a host. Under the cap it proceeds;
	 * at the cap the least-recently-active idle host is retired first (its
	 * session resumes with history on its next turn); with every host busy the
	 * caller holds its trigger instead of spawning a process the machine
	 * cannot afford.
	 */
	admitHost(requester: OriginActor): Promise<HostAdmission> {
		// Retiring a candidate waits on another origin's mailbox: never with a sweep slot held.
		return sweepControl(() => this.#admitHost(requester));
	}

	async #admitHost(requester: OriginActor): Promise<HostAdmission> {
		const reservation = this.#hostAdmissionReservations.get(requester);
		if (reservation === "free") return { admitted: true };
		const live = [...this.#actors.values()].filter((actor) => actor !== requester && actor.hostLive);
		const otherReservations = this.#hostAdmissionReservations.size - (this.#hostReplacementAdmissionOwner ? 1 : 0);
		if (reservation === undefined && live.length + otherReservations < this.#maxLiveHosts) {
			this.#hostAdmissionReservations.set(requester, "free");
			return { admitted: true };
		}
		if (this.#hostReplacementAdmissionOwner !== undefined && this.#hostReplacementAdmissionOwner !== requester)
			return { admitted: false, live: live.length };
		const idle = live
			.filter((actor) => actor.hostIdleCandidate)
			.sort((a, b) => a.hostLastActiveAt - b.hostLastActiveAt);
		if (reservation === undefined && idle.length > 0) {
			this.#hostAdmissionReservations.set(requester, "replacement");
			this.#hostReplacementAdmissionOwner = requester;
		}
		if (this.#hostReplacementAdmissionOwner !== requester) return { admitted: false, live: live.length };
		for (const candidate of idle) {
			// Retirement runs on the candidate's own mailbox so it cannot race a
			// turn that is being dispatched there at the same moment. The waiter
			// already owns the freed slot, so do not wake a second actor here.
			const retired = await candidate.enqueue(async () => await candidate.retireIdleHost("host_capacity", false));
			if (retired) {
				this.#hostReplacementAdmissionOwner = undefined;
				this.#hostAdmissionReservations.set(requester, "free");
				return { admitted: true };
			}
		}
		this.releaseHostAdmission(requester, false);
		return { admitted: false, live: live.length };
	}

	/** A reserved bind either became a live host or failed before binding. */
	releaseHostAdmission(actor: OriginActor, wakeWaiter = true): void {
		if (!this.#hostAdmissionReservations.delete(actor)) return;
		if (this.#hostReplacementAdmissionOwner === actor) this.#hostReplacementAdmissionOwner = undefined;
		if (wakeWaiter) this.hostFreed();
	}

	/** Track or untrack an actor waiting for a host capacity slot. */
	markActorHostHeld(actor: OriginActor, held: boolean): void {
		if (held) this.#heldActors.add(actor);
		else this.#heldActors.delete(actor);
	}

	/** A host slot opened: wake the longest-waiting capacity hold, if any. */
	hostFreed(): void {
		if (this.#stopped) return;
		let oldest: OriginActor | undefined;
		for (const actor of this.#heldActors) {
			if (actor.hostHeldSince === undefined) {
				this.#heldActors.delete(actor);
				continue;
			}
			if (oldest === undefined || actor.hostHeldSince < (oldest.hostHeldSince ?? Number.POSITIVE_INFINITY))
				oldest = actor;
		}
		if (!oldest || this.#hostAdmissionReservations.has(oldest)) return;
		const reserved = this.#hostAdmissionReservations.size - (this.#hostReplacementAdmissionOwner ? 1 : 0);
		const reservation =
			this.liveHostCount() + reserved < this.#maxLiveHosts
				? "free"
				: this.#hostReplacementAdmissionOwner === undefined
					? "replacement"
					: undefined;
		if (!reservation) return;
		this.#hostAdmissionReservations.set(oldest, reservation);
		if (reservation === "replacement") this.#hostReplacementAdmissionOwner = oldest;
		if (!oldest.releaseHostHold()) this.releaseHostAdmission(oldest, false);
	}

	/** Ends hosts that have sat idle past `hostIdleRetireMs`; returns how many were ended. */
	async sweepIdleHosts(now = this.#now()): Promise<number> {
		if (this.#stopped) return 0;
		await this.#sweepActors("observer", [...this.#actors.values()], async (actor) => await actor.sweepObserver(now));
		const stale = [...this.#actors.values()].filter(
			(actor) => actor.hostIdleCandidate && now - actor.hostLastActiveAt >= this.#hostIdleRetireMs,
		);
		// Idle retirement reads the host's running jobs before ending it: sweep reads too.
		let retired = 0;
		await this.#sweepActors("host_idle", stale, async (actor) => {
			if (await actor.retireIdleHost("host_idle")) retired++;
		});
		return retired;
	}

	/**
	 * `/new` is a mailbox transition: idle work bumps immediately; a running turn
	 * is first accepted, then retired and permanently fenced. The new epoch
	 * returns to idle while the old turn remains a terminal-only hold.
	 */
	reset(originKey: string, originRefJson: string, floorAt = new Date(this.#now()).toISOString()): Promise<void> {
		if (this.#stopped) return Promise.resolve();
		const sweep = currentSweep();
		return this.#actor(originKey).enqueue(
			async () => await this.#actor(originKey).reset(originRefJson, floorAt, sweep),
		);
	}

	/** True while this origin waits for a usage limit to reset; its session must be kept for that. */
	limitResumePending(originKey: string): boolean {
		return (
			this.resumeAfterLimit &&
			(this.#database.core.metaGet(limitResumeKey(originKey)) !== undefined ||
				this.#database.inbox.queuedLimitResumes(originKey).length > 0)
		);
	}

	/**
	 * `/stop`: ends what this origin is running and keeps its session. The turn
	 * settles through the ordinary failure path, which then dispatches whatever
	 * was waiting behind it.
	 */
	async stopTurn(originKey: string): Promise<StopTurnOutcome | "unsupported" | "dropped" | "resume_cancelled"> {
		if (this.#stopped) return "not_running";
		if (!this.port.stopTurn) return "unsupported";
		const actor = this.#actor(originKey);
		// Taken now, not when the mailbox gets to it: a message sent after `/stop` is not what it stops.
		// Rowid is strictly ordered ingress; a wall-clock timestamp can collide with a later message.
		const ingressBoundary = this.#database.inbox.ingressPosition(originKey);
		return (await actor.enqueue(async () => await actor.stopTurn(ingressBoundary))) ?? "not_running";
	}

	/** Publish the default for future binds and resume inherited model-refusal holds. */
	setSessionModel(selection: GjcModelSelection): void {
		this.#sessionModel = selection;
		for (const actor of this.#actors.values())
			void actor
				.enqueue(async () => await actor.defaultModelChanged())
				.catch((error: unknown) =>
					this.#log(`persona model reload failed origin=${actor.originKey}: ${safeDiagnostic(error)}`, "error"),
				);
	}

	/**
	 * Runs one `/model` command inside this origin's mailbox, so reading the
	 * stored override, applying the selection, and recording it happen in one
	 * serialized step that no other `/model` or turn dispatch can interleave.
	 * Idle binds and controls the existing epoch immediately; running waits
	 * behind its accepted send and never aborts, retires, or changes that
	 * in-flight operation. Resolves undefined when the manager is stopped.
	 */
	runModelCommand<T>(originKey: string, command: (apply: ModelApply) => Promise<T>): Promise<T | undefined> {
		if (this.#stopped) return Promise.resolve(undefined);
		const actor = this.#actor(originKey);
		return actor.enqueue(
			async () => await command(async (selection, commit) => await actor.applyModel(selection, commit)),
		);
	}

	#checkedLegacyNotices = false;

	// Scan once on startup, anchoring the deadline to the original notice, not
	// the restart. The probe still requires the exact bound op's terminal proof.
	#adoptRecentNotices(): void {
		const now = this.now();
		const candidates = this.#database.inbox.recentTerminalNotices(
			new Date(now - TERMINAL_TEXT_LATE_DEADLINE_MS).toISOString(),
			new Date(now).toISOString(),
		);
		for (const row of candidates) {
			const key = terminalTextLateKey(row.origin_key, row.turn_op_ref);
			if (
				!isLegacyTerminalFallbackNotice(row.text) ||
				!this.canDeliverLate(row.origin_key) ||
				this.#database.core.metaGet(key) !== undefined ||
				row.delivery_id !== deterministicTerminalDeliveryId(row.origin_key, row.message_id, 0)
			)
				continue;
			// An adopted fallback is only a notice once its ledger receipt confirms it.
			// An expired or still-unconfirmed row may never reach the recipient, so the
			// watch keeps the pending/lost notice obligation alive.
			const receipt = this.#database.outbox.get(row.delivery_id);
			const watch: TerminalTextLateWatch = {
				since: Date.parse(row.created_at),
				probes: 0,
				nextProbeAt: 0,
				noticed: receipt?.state === "confirmed",
				legacyNotice: true,
			};
			this.#database.core.metaSet(key, JSON.stringify(watch));
		}
		this.#checkedLegacyNotices = true;
	}

	/**
	 * Recovers nonterminal turns, pending inputs, terminal turns' unresolved held
	 * steers and undelivered escalation notices after restart. A notice intent is
	 * its own discovery source: its turn may have settled and its binding been
	 * cleared, leaving nothing else that would ever visit the origin.
	 */
	recover(): Promise<void> {
		if (this.#stopped) return Promise.resolve();
		if (this.#recovering) return this.#recovering;
		const recovery = this.#recoverOrigins().finally(() => {
			if (this.#recovering === recovery) this.#recovering = undefined;
		});
		this.#recovering = recovery;
		return recovery;
	}

	async #recoverOrigins(): Promise<void> {
		if (!this.#checkedLegacyNotices) this.#adoptRecentNotices();
		// Run global lane-report reconciliation once per recovery pass instead of once per origin.
		this.#database.reconcileLaneReportSources();
		const origins = new Set<string>([
			...escalationNoticeOrigins(this.#database),
			...pendingExitReceiptAckOrigins(this.#database),
			...compactionNoticeOrigins(this.#database),
			...terminalTextLateOrigins(this.#database),
			...limitResumeOrigins(this.#database),
			...this.#database.inbox.nonterminalOrigins(),
			...this.#database.inbox.pendingOrigins(),
			...this.#database.inbox.heldSteerOrigins(),
			...this.#database.bindings
				.sessionIdentityRows()
				.filter(
					(row) =>
						row.gjc_session_id &&
						row.origin_ref_json &&
						!row.origin_key.startsWith("work/") &&
						!row.origin_key.startsWith("monitor/"),
				)
				.map((row) => row.origin_key),
		]);
		const actors: OriginActor[] = [];
		const candidates = [...origins].map((originKey) => this.#actor(originKey));
		for (const actor of candidates) actor.markObserverDiscoveryPending();
		// Attach inactive discovery observers before the recovery cohort wait: an
		// autonomous run that ends while another origin is still recovering must
		// leave durable lifecycle-end provenance rather than disappear before an
		// observer exists. Prearming is passive: it only consumes free tail slots,
		// never evicts an existing observer. If every eligible binding cannot be
		// prearmed without eviction, fall back to exact per-actor recovery for this
		// pass instead of delaying probes behind a snapshot.
		const prearmed = new Map<OriginActor, string>();
		let snapshotEnabled = true;
		const bindingKey = (binding: { readonly sessionId: string; readonly epoch: number }): string =>
			`${binding.sessionId}\0${binding.epoch}`;
		const prearm = (list: readonly OriginActor[], skipPending: boolean): Promise<void> | undefined => {
			const pending: Array<{ readonly actor: OriginActor; readonly key: string }> = [];
			for (const actor of list) {
				// A pending trigger is about to own a turn; its recovery attach is not
				// a passive discovery observation.
				if (skipPending && this.#database.inbox.pendingOldest(actor.originKey)) continue;
				const binding = actor.observerDiscoveryBinding();
				if (!binding) continue;
				const key = bindingKey(binding);
				if (prearmed.get(actor) === key) continue;
				pending.push({ actor, key });
			}
			if (pending.length === 0) return undefined;
			const available = this.#port.availableTailSlots?.();
			if (available !== undefined && pending.length > available) {
				snapshotEnabled = false;
				return undefined;
			}
			return (async () => {
				for (const { actor, key } of pending) {
					if (prearmed.has(actor)) {
						await actor.enqueue(async () => await actor.closePassiveDiscoveryObserver("binding_changed"));
					}
					prearmed.set(actor, key);
					const outcome = await actor.enqueue(async () => await actor.armObserverDiscovery());
					if (outcome === "capacity" || outcome === "failed") {
						snapshotEnabled = false;
						break;
					}
				}
			})();
		};
		const initialPrearm = prearm(candidates, true);
		if (initialPrearm) await initialPrearm;
		let recoveryFailure: { readonly error: unknown } | undefined;
		try {
			await this.#sweepActors("recover", candidates, async (actor) => {
				await actor.recover(true);
				await actor.reconcile();
				// Admission is ordinary mailbox work and must proceed even if another origin fails.
				await sweepControl(async () => await actor.admit());
				actors.push(actor);
			});
		} catch (error) {
			recoveryFailure = { error };
		}
		// Recovery and inbox admission never wait for a full-index discovery read.
		// Capture bindings before the read; an epoch or broker change makes the hint
		// unusable. This local snapshot is discarded at the end of this pass.
		const bindings = new Map(actors.map((actor) => [actor.originKey, actor.observerDiscoveryBinding()]));
		const eligible = actors.filter((actor) => bindings.get(actor.originKey) !== undefined);
		// An origin that became eligible during recovery (for example a just-settled
		// turn) is armed before the snapshot wait as well.
		if (snapshotEnabled) {
			const remainingPrearm = prearm(eligible, false);
			if (remainingPrearm) await remainingPrearm;
		}
		snapshotEnabled = snapshotEnabled && eligible.length > 0;
		if (eligible.length > 0 && !snapshotEnabled) {
			for (const actor of actors) {
				await actor.enqueue(async () => await actor.closePassiveDiscoveryObserver("discovery_deferred"));
			}
		}
		const generation = this.brokerGeneration;
		let discoveryFailure: { readonly error: unknown } | undefined;
		try {
			const inactive = snapshotEnabled
				? await this.#sweep.run(async () => await this.#port.observerSnapshot?.(), {
						slotAcquireTimeoutMs: OBSERVER_SNAPSHOT_TIMEOUT_MS,
					})
				: undefined;
			// Record snapshot completion evidence before the discovery sweep can defer
			// an actor: the snapshot is local to this pass, while the host may disappear.
			if (inactive) {
				for (const actor of actors) {
					if (generation !== this.brokerGeneration) break;
					const before = bindings.get(actor.originKey);
					if (!before) continue;
					const current = actor.observerDiscoveryIdentity();
					if (current?.sessionId !== before.sessionId || current.epoch !== before.epoch) continue;
					const idleAt = inactive.get(before.sessionId);
					if (idleAt !== undefined) actor.recordObserverDiscoverySnapshot(before, idleAt);
				}
			}
			await this.#sweepActors("observer_discovery", actors, async (actor) => {
				const before = bindings.get(actor.originKey);
				const current = actor.observerDiscoveryBinding();
				const skipDiscovery =
					generation === this.brokerGeneration &&
					before !== undefined &&
					current?.sessionId === before.sessionId &&
					current?.epoch === before.epoch &&
					inactive?.has(before.sessionId) === true;
				if (await actor.recoverObserver(skipDiscovery)) actor.clearObserverDiscoveryPending();
			});
		} catch (error) {
			discoveryFailure = { error };
		}
		// Observer discovery is best effort for the actors that did recover; the
		// recovery failure remains the caller-visible failure for this pass.
		if (recoveryFailure) throw recoveryFailure.error;
		if (discoveryFailure) throw discoveryFailure.error;
		// Deferred origins are admitted by their next inbound message or the next sweep.
	}

	/** Tail gaps and broker replacements reconcile status; tail is never terminal authority. */
	reconcile(originKey: string): Promise<void> {
		if (this.#stopped) return Promise.resolve();
		return this.#actor(originKey).enqueue(async () => await this.#actor(originKey).reconcile());
	}

	onBrokerGeneration(generation: number): Promise<void> {
		if (this.#stopped) return Promise.resolve();
		const actors = [...this.#actors.values()];
		// The fence is local (no CLI child) and never deferred; only the status
		// reconciliation that follows it takes the sweep slot. A deferred origin's
		// fenced turns are reconciled by the next recovery sweep.
		const fences = actors.map((actor) => actor.enqueue(async () => await actor.fenceBrokerGeneration(generation)));
		return this.#sweepActors("broker_generation", actors, async (actor) => await actor.reconcileFenced(generation))
			.then(async () => await Promise.all(fences))
			.then(() => undefined);
	}

	state(originKey: string): PersonaActorState {
		return this.#actors.get(originKey)?.state ?? "idle";
	}

	async stop(): Promise<void> {
		this.#stopped = true;
		if (this.#legacyDiscordRootAdapterTimer !== undefined) {
			this.cancel(this.#legacyDiscordRootAdapterTimer);
			this.#legacyDiscordRootAdapterTimer = undefined;
		}
		await Promise.all([...this.#actors.values()].map((actor) => actor.stop()));
	}

	/** Block new persona triggers and steers before shutdown starts stopping their producers. */
	beginDrain(): void {
		if (!this.#stopped) this.#draining = true;
	}

	/**
	 * Stop admitting persona work and reconcile accepted turns for a bounded
	 * shutdown window. Unsettled operations stay durable rather than being
	 * aborted or replayed with potentially duplicated side effects.
	 */
	async drain(timeoutMs = PERSONA_SHUTDOWN_DRAIN_MS): Promise<void> {
		if (this.#stopped) return;
		this.beginDrain();
		const deadline = this.#now() + Math.max(0, timeoutMs);
		let pendingActors = [...this.#actors.values()];
		for (;;) {
			const unresolvedFlags = await Promise.all(
				pendingActors.map((actor) => actor.enqueue(async () => await actor.drain())),
			);
			const nextPending: OriginActor[] = [];
			for (let i = 0; i < pendingActors.length; i++) {
				if (unresolvedFlags[i]) nextPending.push(pendingActors[i]!);
			}
			if (nextPending.length === 0) return;
			pendingActors = nextPending;
			if (this.#now() >= deadline) {
				await Promise.all(pendingActors.map((actor) => actor.enqueue(async () => await actor.logShutdownHold())));
				return;
			}
			await Bun.sleep(10);
		}
	}

	/** Durable rows precede actor recovery; absent or busy actors fail closed. */
	async listHoldPage(offset: number, limit: number) {
		const deadline = Date.now() + 2000;
		const rows = this.database.inbox.openHoldPage(escalatedHoldKey(""), offset, limit + 1);
		const holds: GatewayHoldReport[] = [];
		let bytes = 0;
		for (const row of rows.slice(0, limit)) {
			const actor = this.#actors.get(row.origin_key);
			const probeDeadline = Math.min(deadline, Date.now() + STATUS_RECHECK_MIN_MS);
			const report = this.holdReport(row.origin_key, row.turn_op_ref, row.bound_session_id, true);
			// Reserve ample space for the response envelope and separators.
			bytes += Buffer.byteLength(JSON.stringify(report)) + 2;
			if (bytes > 512 * 1024) {
				if (!holds.length) throw new Error("hold exceeds response budget");
				break;
			}
			const blocked =
				actor && Date.now() < probeDeadline
					? await beforeDeadline(
							actor.enqueue(() => actor.holdBlocksDrain(row.turn_epoch, row.turn_op_ref, probeDeadline)),
							probeDeadline,
						)
					: true;
			holds.push({ ...report, wouldBlockDrain: blocked !== false });
		}
		return { holds, ...(rows.length > holds.length ? { nextOffset: offset + holds.length } : {}) };
	}

	holdReport(originKey: string, opRef: string, sessionId: string | null, wouldBlockDrain: boolean): GatewayHoldReport {
		const database = this.database;
		const trigger = database.inbox.turnRow(opRef);
		const now = this.now();
		const heldForMs = parseRetiredHoldFirstSeen(database.core.metaGet(retiredHoldFirstSeenKey(opRef)));
		const deadMark = parseDeadHostMark(database.core.metaGet(retiredHoldDeadSinceKey(opRef)));
		const parked = parseParkedMark(database.core.metaGet(retiredHoldParkedKey(opRef))) !== undefined;
		return {
			wouldBlockDrain,
			originKey,
			opRef,
			sessionId,
			triggerState: (trigger?.state ?? "other") as GatewayHoldReport["triggerState"],
			turnState: trigger?.turn_state ?? null,
			...(heldForMs === undefined ? {} : { heldForMs: now - heldForMs }),
			escalated: true,
			parked,
			...(deadMark === undefined ? {} : { deadForMs: now - deadMark.at }),
			noticeConfirmed: database.core.metaGet(escalationNoticeConfirmedKey(opRef)) !== undefined,
		};
	}

	/** Blocking holds recorded by the last timed-out drainForRestart (#859). */
	#lastDrainBlockers: GatewayHoldReport[] = [];

	#describeBlockers(): string {
		return (
			this.#lastDrainBlockers
				.map(
					(hold) =>
						`origin=${hold.originKey} opRef=${hold.opRef} session=${hold.sessionId ?? "none"} reason=${hold.escalated ? "stale_escalated_retired_hold" : "unsettled_turn"} heldMs=${hold.heldForMs ?? "unknown"} parked=${hold.parked}`,
				)
				.join("; ") || "unsettled_turns"
		);
	}

	/** Pause new dispatches and wait a bounded interval for accepted turns to deliver. */
	/** Blocking holds recorded by the last timed-out drainForRestart (#859). */
	get lastDrainBlockers(): GatewayHoldReport[] {
		return [...this.#lastDrainBlockers];
	}

	async drainForRestart(
		restartId: string,
		waitMs = PERSONA_RESTART_DRAIN_WAIT_MS,
	): Promise<PersonaRestartDrainOutcome> {
		if (!/^[A-Za-z0-9_-]{1,128}$/.test(restartId)) throw new Error("invalid restart id");
		if (!Number.isSafeInteger(waitMs) || waitMs < 0 || waitMs > PERSONA_RESTART_DRAIN_MAX_WAIT_MS)
			throw new Error("restart drain wait must be an integer within the allowed range");
		if (this.#stopped) return "stopped";
		if (this.#restartDrainId !== undefined && this.#restartDrainId !== restartId)
			throw new Error(`restart drain already owned by ${this.#restartDrainId}`);
		const firstEntry = this.#restartDrainId === undefined;
		this.#restartDrainId = restartId;
		this.#restartDrainDrained = false;
		const deadline = Date.now() + waitMs;
		this.#lastDrainBlockers = [];
		this.#log(`persona_restart_drain_started id=${restartId} waitMs=${waitMs}`);
		if (firstEntry) this.#observeRestartDrain("start", () => this.#onRestartDrainStarted?.(restartId));
		let activeActors = [...this.#actors.values()];
		let knownActorCount = this.#actors.size;
		for (;;) {
			if (this.#stopped || this.#restartDrainId !== restartId) return "stopped";
			// If new actors appeared while draining, include them in the next pass.
			if (this.#actors.size !== knownActorCount) {
				activeActors = [...this.#actors.values()];
				knownActorCount = this.#actors.size;
			}
			const actors = activeActors;
			const snapshots: { blocker?: GatewayHoldReport }[] = actors.map(() => ({}));
			const checks = Promise.all(
				actors.map((actor, index) => actor.enqueue(() => actor.hasUnsettledTurns(deadline, snapshots[index]!))),
			);
			let timer: ReturnType<typeof setTimeout> | undefined;
			const timedOut = Symbol("restart drain timed out");
			let unsettled: (boolean | undefined)[] | typeof timedOut;
			try {
				unsettled = await Promise.race([
					checks,
					new Promise<typeof timedOut>((resolve) => {
						const remainingMs = Math.max(0, deadline - Date.now());
						timer = setTimeout(() => resolve(timedOut), remainingMs);
					}),
				]);
			} finally {
				if (timer !== undefined) clearTimeout(timer);
			}
			if (this.#stopped || this.#restartDrainId !== restartId) return "stopped";
			if (unsettled !== timedOut) {
				const stillUnsettled: OriginActor[] = [];
				for (let i = 0; i < actors.length; i++) {
					if (unsettled[i]) stillUnsettled.push(actors[i]!);
				}
				if (stillUnsettled.length === 0) {
					this.#restartDrainDrained = true;
					this.#log(`persona_restart_drain_ready id=${restartId}`);
					return "drained";
				}
				activeActors = stillUnsettled;
			}
			if (unsettled === timedOut || Date.now() >= deadline) {
				this.#lastDrainBlockers = snapshots.flatMap(({ blocker }) => (blocker ? [blocker] : []));
				this.#log(
					`persona_restart_drain_timed_out id=${restartId} waitMs=${waitMs} blockers=${this.#describeBlockers()}`,
					"warn",
				);
				return "timed_out";
			}
			await Bun.sleep(10);
		}
	}

	/** Resume pending admissions if the detached restart supervisor fails before restarting the gateway. */
	async cancelRestartDrain(restartId: string): Promise<boolean> {
		if (this.#restartDrainId !== restartId) return false;
		this.#restartDrainId = undefined;
		this.#restartDrainDrained = false;
		this.#log(`persona_restart_drain_cancelled id=${restartId}`);
		this.#observeRestartDrain("cancel", () => this.#onRestartDrainCancelled?.(restartId));
		for (const actor of this.#actors.values())
			void actor
				.enqueue(async () => await actor.admit())
				.catch((error: unknown) =>
					this.#log(`persona restart resume failed origin=${actor.originKey}: ${safeDiagnostic(error)}`, "error"),
				);
		return true;
	}

	/** Transfer a failed supervisor's dispatch hold to an accepted owner restart. */
	transferRestartDrain(restartId: string, nextRestartId: string): boolean {
		if (!/^[A-Za-z0-9_-]{1,128}$/.test(nextRestartId)) throw new Error("invalid restart id");
		if (this.#restartDrainId !== restartId) return false;
		this.#restartDrainId = nextRestartId;
		this.#restartDrainDrained = false;
		this.#log(`persona_restart_drain_transferred from=${restartId} to=${nextRestartId}`);
		this.#observeRestartDrain("transfer", () => this.#onRestartDrainTransferred?.(restartId, nextRestartId));
		return true;
	}

	recordBindFailure(originKey: string, detail: string): void {
		const at = this.#now();
		try {
			this.#onSloEvent?.("persona_bind_failed", at);
		} finally {
			try {
				this.#onBindFailure?.({ originKey, detail, at });
			} catch (error) {
				this.#log(`persona bind readiness observer failed: ${safeDiagnostic(error)}`, "error");
			}
		}
	}

	recordSessionReady(originKey: string): void {
		try {
			this.#onSessionReady?.({ originKey, at: this.#now() });
		} catch (error) {
			this.#log(`persona session-create readiness observer failed: ${safeDiagnostic(error)}`, "error");
		}
	}

	recordSessionCreateFailure(originKey: string, code: string, detail: string): void {
		try {
			this.#onSessionCreateFailure?.({ originKey, code, detail, at: this.#now() });
		} catch (error) {
			this.#log(`persona session-create readiness observer failed: ${safeDiagnostic(error)}`, "error");
		}
	}

	recordPreSendFailure(originKey: string, detail: string): void {
		try {
			this.#onPreSendFailure?.({ originKey, detail, at: this.#now() });
		} catch (error) {
			this.#log(`persona pre-send readiness observer failed: ${safeDiagnostic(error)}`, "error");
		}
	}

	#actor(originKey: string): OriginActor {
		let actor = this.#actors.get(originKey);
		if (!actor) {
			actor = new OriginActor(this, originKey);
			this.#actors.set(originKey, actor);
		}
		return actor;
	}

	get database(): Store {
		return this.#database;
	}

	get port(): SessionPort {
		return this.#port;
	}

	get instanceId(): string {
		return this.#instanceId;
	}

	get repo(): string {
		return this.#repo;
	}

	get stallTimeoutMs(): number {
		return this.#stallTimeoutMs;
	}

	get sessionModel(): GjcModelSelection | undefined {
		return this.#sessionModel;
	}

	get brokerGeneration(): number {
		return this.#brokerGeneration();
	}

	get brokerAvailable(): boolean {
		return this.#brokerAvailable?.() ?? true;
	}

	get brokerAgentDir(): string | undefined {
		return this.#brokerAgentDir;
	}

	now(): number {
		return this.#now();
	}

	get submissionRetryDelayMs(): number {
		return this.#submissionRetryDelayMs;
	}

	schedule(work: () => void, delayMs: number): unknown {
		return this.#setTimeout(work, delayMs);
	}

	cancel(timer: unknown): void {
		this.#clearTimeout(timer);
	}

	async startTurn(input: PersonaTurnStartInput): Promise<PersonaTurnLifecycle> {
		if (this.#onTurnStart) return await this.#onTurnStart(input);
		return { text: input.trigger.body };
	}

	async discardInbound(messageIds: readonly string[]): Promise<void> {
		await this.#onInboundDiscard?.(messageIds);
		this.#refreshLegacyDiscordRootWaiters(messageIds);
	}

	async emitAssistant(
		input: Parameters<NonNullable<PersonaSessionManagerOptions["onAssistantText"]>>[0],
	): Promise<void> {
		await this.#onAssistantText?.(input);
	}

	async emitSteer(input: Parameters<NonNullable<PersonaSessionManagerOptions["onSteerAccepted"]>>[0]): Promise<void> {
		await this.#onSteerAccepted?.(input);
	}

	heldSteerContextMessageId(row: InboundMessageRow): string | undefined {
		return this.#heldSteerContextMessageId?.(row);
	}

	async emitHeldSteerAccepted(
		input: Parameters<NonNullable<PersonaSessionManagerOptions["onHeldSteerAccepted"]>>[0],
	): Promise<void> {
		await this.#onHeldSteerAccepted?.(input);
	}

	/** The ledger's receipt for this trigger's escalation notice; confirmed without a delivery ledger. */
	escalationNoticeReceipt(originKey: string, trigger: InboundMessageRow): EscalationNoticeReceipt {
		if (!this.#escalationNoticeReceipt) return "confirmed";
		try {
			return this.#escalationNoticeReceipt({ originKey, trigger });
		} catch (error) {
			this.#log(`escalation_notice_confirm_failed origin=${originKey} detail=${safeDiagnostic(error)}`, "error");
			return "unconfirmed";
		}
	}

	/** Render a localized system notice based on the trigger's detected language or provided message text. */
	renderLocalizedNotice(
		messageId: string,
		vars?: Record<string, string>,
		trigger?: InboundMessageRow,
		originKey = trigger?.origin_key,
	): string {
		try {
			// A report, relayed handoff/wake/watch prompt, or bot prompt can be in a
			// different language from the conversation's human speakers.
			const engagement = trigger?.engagement_json
				? (JSON.parse(trigger.engagement_json) as { readonly authorIsBot?: boolean; readonly handoff?: unknown })
				: undefined;
			const humanTrigger =
				trigger?.source === "platform" && engagement?.authorIsBot !== true && engagement?.handoff === undefined;
			const lastHumanMessage = humanTrigger
				? trigger.body
				: originKey && this.database.inbox.latestHumanBody(originKey);
			return this.#localizationResolver.render(messageId, vars, lastHumanMessage);
		} catch (error) {
			this.#log(`localized_notice_render_failed messageId=${messageId} detail=${safeDiagnostic(error)}`, "error");
			// Fall back to the live configured locale.
			return this.#localizationResolver.render(messageId, vars);
		}
	}

	/** Effective conversation locale from the latest human message, falling back to configured default. */
	conversationLocale(originKey: string): SupportedLocale {
		try {
			return this.#localizationResolver.resolveLocale(this.database.inbox.latestHumanBody(originKey));
		} catch (error) {
			this.#log(`conversation_locale_failed originKey=${originKey} detail=${safeDiagnostic(error)}`, "error");
			return this.#localizationResolver.resolveLocale(undefined);
		}
	}

	/** Render a notice with the same latest-human locale used for prompt language guidance. */
	renderConversationNotice(messageId: string, vars: Record<string, string> | undefined, originKey: string): string {
		try {
			return this.#localizationResolver.render(messageId, vars, this.database.inbox.latestHumanBody(originKey));
		} catch (error) {
			this.#log(`localized_notice_render_failed messageId=${messageId} detail=${safeDiagnostic(error)}`, "error");
			return this.#localizationResolver.render(messageId, vars);
		}
	}

	/** Update the default locale when config reloads. */
	setDefaultLocale(locale: SupportedLocale): void {
		this.#localizationResolver.setDefaultLocale(locale);
	}

	/** Get the localization resolver for rendering localized notices outside persona sessions. */
	get localizationResolver(): LocalizationResolver {
		return this.#localizationResolver;
	}

	/** False when the notice hook failed; a durable notice intent is then retried. */
	async emitBindHold(input: PersonaBindHoldInput): Promise<boolean> {
		try {
			await this.#onBindHold?.(input);
			return true;
		} catch (error) {
			this.#log(`persona_bind_hold_notice_failed origin=${input.originKey} detail=${safeDiagnostic(error)}`, "error");
			return false;
		}
	}

	get brokerLiveness(): BrokerLivenessProbe | undefined {
		return this.#brokerLiveness;
	}

	log(line: string, level: LogLevel = "info"): void {
		this.#log(line, level);
	}
}

type BoundTurn = PersonaTurnIdentity & {
	/** Someone asked to end this turn, whatever it ends up reporting. */
	stopRequested?: true | undefined;
	brokerGeneration: number;
	tail?: TailHandle;
	lifecycle: PersonaTurnLifecycle;
	/**
	 * Exact texts of human messages steered into this turn (#914). Only a user
	 * row echoing one of them arms mid-work delivery; tool results, the turn's
	 * own prompt, watch wakes and lane reports never do. Keyed by clientRef to
	 * preserve identical occurrences without rearming a consumed transport replay.
	 * Undefined values retain the identity of already-consumed occurrences.
	 */
	humanSteerTexts: Map<string, string | undefined>;
	/** A replayed host user row cannot consume another identical pending steer. */
	seenUserEventIds: Set<string>;
	retired: boolean;
	detached: boolean;
	/** Relay handle and connection epoch confirmed closed on a status read; status skips that relay until it reconnects (#969). */
	relayDown?: { readonly tail: TailHandle; readonly epoch: number };
	/** The owned relay delivered this turn's agent_end/agent_failed. */
	tailTerminalObserved: boolean;
	/** A consumer-visible reply closed this turn's steer window, even if terminal settlement is still arriving. */
	replyVisible: boolean;
	/**
	 * A retired turn whose answer the user still wants: the session was replaced
	 * under it (steer failure), not reset by the user (`/new`). Its output is
	 * delivered and its terminal completes the turn like a current one.
	 */
	answerWanted: boolean;
	/** Only blocked restart probes are shared across the drain loop's short polling interval. */
	restartDrainVerdict?: { checkedAtMs: number; blocked: true };
	pendingRestartReads?: number;
	activeUntilTerminal?: boolean;
	/**
	 * The relay that owned this turn is gone (died mid-turn, or the turn was
	 * adopted after a restart): its content will never arrive on a stream, so
	 * terminal settlement reads status and the original result instead of
	 * waiting on tail evidence.
	 */
	tailEvidenceUnavailable: boolean;
	/** Reconcile passes that saw decidable-terminal status while tail terminal evidence was still absent. */
	statusTerminalHolds: number;
	/** Status rechecks scheduled for a turn whose end no relay will announce (backoff ordinal). */
	statusRechecks: number;
	/** A live tail stalled; keep reconciling status until it emits another frame or reaches terminal state. */
	statusRecheckAfterStall: boolean;
	/** Terminal status is decidable, but neither the tail nor the original result produced text. */
	terminalTextMisses: number;
	/** First terminal-text miss for this turn; bounds how long a late receipt is awaited. */
	terminalTextFirstMissAtMs?: number;
	/** The last miss left the result pending (absent or unreadable), not definitively lost. */
	terminalTextPending?: boolean;
	/** First live-tail stall timestamp; only a nonterminal operation can expire against this deadline. */
	stallStartedAtMs?: number;
	/** Tail activity version captured when the current stall began. */
	stallActivityVersion?: number;
	/** A refused/unavailable host termination has already been logged for this stall. */
	stallTerminationWarningLogged?: boolean;
	/** The host was stopped by the terminal-event cutoff; retry durable failure closure if needed. */
	stallHostTerminated?: boolean;
	/** SIGTERM was accepted, but the host process has not yet been confirmed exited. */
	stallHostTerminating?: boolean;
	/** Original authority captured before signalling; never refreshed into a new broker's proof. */
	stallExitOwner?: NonNullable<ReturnType<typeof stalledExitOwner>>;
	/** A stalled retired hold already attempted its one allowed host termination. */
	retiredHostTerminationAttempted?: boolean;
	/** Repeated output discarded from a retired turn is summarized once per discard interval. */
	staleOutput?: { count: number; firstAt: number; lastAt: number };
	/** Last assistant message the owned relay delivered for THIS turn (correlation-fenced by the handle). */
	lastAssistantText?: string;
	/**
	 * The newest content the owned relay delivered for this turn was a tool
	 * result, with no assistant message after it. A run only ends there when it
	 * yields to background work instead of answering (#993).
	 */
	endedAtToolBoundary?: boolean;
	/** Uncorrelated (agent-owned) lifecycle boundaries that arrived before this turn armed its successor observer. */
	earlyAgentRunLifecycle?: Array<"agent_start" | "agent_end" | "agent_failed">;
	/** The latest assistant frame contained local speech withheld until settlement. */
	lastAssistantHeld?: boolean;
	/** A tool ran during this turn; replaying its trigger could repeat external side effects. */
	hadToolActivity: boolean;
	/** A permission request may already have displayed an approval panel for this turn. */
	permissionRequestObserved: boolean;
	/** A tool the tail saw start and not end: the prime suspect when the turn then fails (#210). */
	openTool?: { readonly name: string; readonly startedAtMs: number };
	/** `dispatched_at` of the turn: stamped at bind, before the send. Absent only for a corrupt row. */
	dispatchedAtMs?: number;
	/** Number of provider-transport retries already used for this trigger, independent of other requeues. */
	providerRetryAttempt: number;
	/** A bounded provider retry is already scheduled for this failed turn. */
	agentErrorRetryScheduled: boolean;
	/** Bootstrap baseline committed only after the provider operation reaches terminal_ok. */
	bootstrapBaseline?: { readonly key: string; readonly value: string };
};

class OriginActor {
	readonly #manager: PersonaSessionManager;
	readonly originKey: string;
	#queue: Promise<void> = Promise.resolve();
	#state: PersonaActorState = "idle";
	#current: BoundTurn | undefined;
	/** A rejected steer closes this turn's steer window, not its session. */
	#deferredSteerOpRef: string | undefined;
	/** A dispatch retry timer is armed; admissions wait for it instead of re-binding at once. */
	#dispatchRetry: unknown;
	readonly #retired = new Map<string, BoundTurn>();
	#observer: AgentRunObserver | undefined;
	readonly #retiredReattachTimers = new Map<string, unknown>();
	/** Updated before the frame's actor-mailbox callback so cutoff guards see concurrent activity. */
	readonly #tailActivityVersions = new WeakMap<TailHandle, { version: number }>();
	readonly #graceTimers = new Set<unknown>();
	readonly #appliedModel = new Map<string, string>();
	readonly #appliedServiceTier = new Map<string, GjcServiceTier>();
	/** Consecutive submission-phase failures for each session still bound to this origin. */
	readonly #submissionFailures = new Map<string, number>();
	/** Prevents repeating the capped-reset warning for the same bound session. */
	readonly #loggedCappedFailedTurnSessions = new Set<string>();
	readonly #personaPreamble = new Map<string, PersonaPreambleState>();
	#stopped = false;
	readonly #deliveredEvents = new Set<string>();
	#recoveryScanned = false;
	/** Set during recovery until observer discovery runs, so dispatch cannot outrun it. */
	#observerDiscoveryPending = false;
	/** Snapshot membership deferred exact observer discovery; retirement may demand that read. */
	#observerDiscoverySnapshotSkipped = false;
	/**
	 * Observation start for an origin that was idle when recovery began. A host
	 * that becomes idle at or after this stamp completed an autonomous run while
	 * the global snapshot delayed discovery, so its end is replayable evidence.
	 */
	#observerDiscoverySince: number | undefined;
	/** Gateway-owned turn generation; any turn change invalidates idle-stamp evidence. */
	#observerDiscoveryTurnSerial = 0;
	/** Snapshot observation retained while discovery is deferred or the host is unreachable. */
	#observerDiscoveryCompleted: ObserverDiscoveryCompletion | undefined;
	/** Same-host active observation that can turn a later idle read into completion provenance. */
	#observerDiscoveryActive: ObserverDiscoveryActive | undefined;
	#turnSerial = 0;
	/** The session whose host this origin counts as holding; cleared when that host is ended. */
	#hostSessionId: string | undefined;
	/** A signalled host remains counted but cannot be reused until its process exits. */
	#hostTerminatingSessionId: string | undefined;
	#hostLastActiveAt = 0;
	/** Set while the oldest pending trigger waits for a host slot. */
	#hostHeldSince: number | undefined;
	/** A proven refusal waits for an explicit model change or /new; process restart clears it. */
	#modelRefusalPaused = false;
	/** Last fully-failed turn fingerprint, for the identical-failure circuit breaker. */
	#turnFailureStreak:
		| { readonly fingerprint: string; readonly consecutive: number; readonly lastFailureAtMs: number }
		| undefined;
	/** While set and in the future, this origin holds its next dispatch after repeated identical failures. */
	#turnFailureBreakerUntilMs: number | undefined;
	/** Retry timer armed by the identical-failure breaker; remediation cancels it with the pause. */
	#turnFailureBreakerRetry: unknown;

	constructor(manager: PersonaSessionManager, originKey: string) {
		this.#manager = manager;
		this.originKey = originKey;
	}

	ownsTurn(opRef: string): boolean {
		if (this.#current?.turn.opRef === opRef) return true;
		for (const bound of this.#retired.values()) if (bound.turn.opRef === opRef) return true;
		// Dispatch binds durably before startTurn, attach and context preparation await.
		// Startup recovery can also settle accepted legacy turns before #current
		// exists. Fence queued and active work, but not idle crash leftovers.
		if (!this.mailboxBusy) return false;
		const row = this.#manager.database.inbox.turnRow(opRef);
		return (
			row?.origin_key === this.originKey &&
			row.state === "pending" &&
			(row.turn_state === "bound" || row.turn_state === "accepted")
		);
	}

	/** Active turns count; idle session IDs count only while the broker can manage them. */
	get hostLive(): boolean {
		return (
			(this.#current !== undefined && !this.#current.stallHostTerminated) ||
			this.#retired.size > 0 ||
			this.#hostTerminatingSessionId !== undefined ||
			(this.#manager.brokerAvailable && this.#hostSessionId !== undefined)
		);
	}

	/**
	 * An available idle host with no turn in flight, nothing retired, and nothing
	 * about to dispatch, before the pending-discovery gate is applied.
	 */
	#hostIdleBase(): boolean {
		return (
			this.#manager.brokerAvailable &&
			this.#hostSessionId !== undefined &&
			this.#hostTerminatingSessionId === undefined &&
			this.#state === "idle" &&
			this.#current === undefined &&
			this.#retired.size === 0 &&
			!this.#observer?.active &&
			this.#observer?.firstEndAt === undefined &&
			!this.#stopped &&
			!this.#hostOwesReport()
		);
	}

	/**
	 * An available idle host with no turn in flight, nothing retired, no pending
	 * observer discovery, and nothing about to dispatch. Pending discovery can
	 * still hide an autonomous run on an otherwise idle host, so that host is not
	 * eligible for capacity replacement or idle retirement.
	 */
	get hostIdle(): boolean {
		return this.#hostIdleBase() && !this.#observerDiscoveryPending;
	}

	/**
	 * Otherwise idle, with exact verification deferred only by a completed
	 * snapshot pass. Retirement calls exact discovery before treating it as idle
	 * or signaling its host, so a same-session resume is observed first.
	 */
	get hostIdleCandidate(): boolean {
		return this.#hostIdleBase() && (!this.#observerDiscoveryPending || this.#observerDiscoverySnapshotSkipped);
	}

	/**
	 * A yield on this host still owes its continuation's report. The host may be
	 * running that continuation unseen, so it is never idle until the report is
	 * enqueued, whatever the observer's transient state (#993).
	 */
	#hostOwesReport(): boolean {
		const sessionId = this.#hostSessionId;
		return (
			sessionId !== undefined &&
			agentRunOwedOpRef(
				this.#manager.database.core.metaGet(agentRunOwedKey(this.originKey)),
				sessionId,
				this.#epoch(),
			) !== undefined
		);
	}

	get hostLastActiveAt(): number {
		return this.#hostLastActiveAt;
	}

	get hostHeldSince(): number | undefined {
		return this.#hostHeldSince;
	}

	#touchHost(sessionId?: string): void {
		if (sessionId !== undefined) this.#hostSessionId = sessionId;
		this.#hostLastActiveAt = this.#manager.now();
		if (this.hostLive) this.#manager.releaseHostAdmission(this);
	}

	/**
	 * Ends this origin's idle host process. The durable binding is kept: the
	 * next dispatch finds the session saved-but-dead and takes #ensureSession's
	 * `session.resume` branch, so conversation history survives. A host with
	 * background jobs is left alone; ending it would lose them.
	 */
	async retireIdleHost(reason: HostRetireReason, wakeWaiter = true): Promise<boolean> {
		if (!this.hostIdleCandidate || this.#manager.stopped) return false;
		if (this.#observerDiscoveryPending) {
			if (!this.#observerDiscoverySnapshotSkipped) return false;
			// Snapshot membership is only a discovery hint: a separate client can
			// resume this same session after the list was captured. Verify exact
			// liveness/activity before treating the host as idle or signaling it.
			const verified = await this.recoverObserver();
			if (!verified) return false;
			this.clearObserverDiscoveryPending();
		}
		if (!this.hostIdle) return false;
		const sessionId = this.#hostSessionId;
		if (sessionId === undefined) return false;
		if (this.#sessionHasHeldSteers(sessionId)) return false;
		if (this.#manager.database.inbox.pendingOldest(this.originKey)) return false;
		const port = this.#manager.port;
		if (!port.terminateHost) return false;
		if (port.runningJobs) {
			try {
				const running = await port.runningJobs({ sessionId, repo: this.#manager.repo });
				if (running.length > 0) {
					this.#manager.log(
						`persona_host_retire_skipped origin=${this.originKey} session=${sessionId} reason=${reason} jobs=${running.length}`,
					);
					return false;
				}
			} catch {
				// An unanswerable host is not proof of work in progress; terminateHost re-proves liveness itself.
			}
		}
		// Recovery can mark discovery pending while the job read awaited; revalidate
		// idle state before signaling and again immediately before the signal.
		if (!this.hostIdle) return false;
		let result: TerminateHostOutcome;
		try {
			result = await port.terminateHost({
				sessionId,
				repo: this.#manager.repo,
				shouldTerminate: () => this.#hostSessionId === sessionId && this.hostIdle,
			});
		} catch (error) {
			this.#manager.log(
				`persona_host_retired origin=${this.originKey} session=${sessionId} reason=${reason} outcome=error detail=${safeDiagnostic(error)}`,
				"error",
			);
			return false;
		}
		const ended = result.outcome === "terminated" || result.outcome === "already_gone";
		this.#manager.log(
			`persona_host_retired origin=${this.originKey} session=${sessionId} reason=${reason} outcome=${result.outcome}${
				"pid" in result ? ` pid=${result.pid}` : ""
			}${result.outcome === "refused" ? ` detail=${result.reason}` : ""}`,
			ended ? "info" : "warn",
		);
		if (!ended) {
			if (result.outcome === "terminating") {
				this.#hostTerminatingSessionId = sessionId;
				this.#manager.log(
					`persona_host_terminating origin=${this.originKey} session=${sessionId} reason=${reason} pid=${result.pid}`,
					"warn",
				);
				this.#scheduleHostTerminationRecheck(sessionId);
			}
			return false;
		}
		await this.#closeObserver("host_terminated");
		this.#hostSessionId = undefined;
		if (wakeWaiter) this.#manager.hostFreed();
		return true;
	}

	/** A slot opened while this origin's trigger was held: dispatch now instead of at the next retry tick. */
	releaseHostHold(): boolean {
		if (this.#hostHeldSince === undefined || this.#stopped || this.#manager.stopped) return false;
		this.#hostHeldSince = undefined;
		this.#manager.markActorHostHeld(this, false);
		if (this.#dispatchRetry) this.#cancelDispatchRetry(this.#dispatchRetry);
		void this.enqueue(async () => await this.#dispatchNext()).catch(() => {});
		return true;
	}

	async #holdForHostCapacity(trigger: InboundMessageRow, epoch: number, live: number): Promise<void> {
		const max = this.#manager.maxLiveHosts;
		this.#manager.log(
			`persona_bind_hold origin=${this.originKey} epoch=${epoch} message=${trigger.message_id} reason=host_capacity live=${live} max=${max}`,
			"warn",
		);
		this.#hostHeldSince ??= this.#manager.now();
		this.#manager.markActorHostHeld(this, true);
		if (this.#lastBindHoldReason !== "host_capacity") {
			this.#lastBindHoldReason = "host_capacity";
			const notice = this.#manager.renderLocalizedNotice(
				"turn.held.capacity",
				{ live: String(live), max: String(max) },
				trigger,
			);
			await this.#manager.emitBindHold({
				originKey: this.originKey,
				trigger,
				reason: "host_capacity",
				notice,
				verdict: undefined,
			});
		}
		this.#scheduleDispatchRetry(HOST_CAPACITY_RETRY_MS);
	}

	admissionHold(): string | undefined {
		if (this.#bindWedged) return "broker_wedged";
		if (this.#lastBindHoldReason) return this.#lastBindHoldReason;
		if (this.#manager.database.inbox.hasQuarantinedNonterminalTurn(this.originKey)) return "quarantined_turn";
		return undefined;
	}

	get state(): PersonaActorState {
		return this.#state;
	}

	/** Record the candidate before awaiting its probe: the manager deadline
	 * can win the race while the actor queue is still occupied. */
	async hasUnsettledTurns(deadlineMs: number, snapshot: { blocker?: GatewayHoldReport }): Promise<boolean> {
		if (this.#state !== "idle" || this.#current !== undefined) {
			snapshot.blocker = this.#blocker(this.#current);
			return true;
		}
		for (const bound of this.#retired.values()) {
			snapshot.blocker = this.#blocker(bound);
			if (!snapshot.blocker.escalated || (await this.#blocksDrain(bound, deadlineMs))) return true;
			snapshot.blocker = undefined;
		}
		// Recovery can leave a durable nonterminal turn unadopted (operator_hold
		// without escalation). Its persisted producer fence still blocks restart
		// until a matching terminal report removes it.
		for (const turn of this.#manager.database.inbox.nonterminalTurns(this.originKey)) {
			if (this.#retired.has(retiredKey({ epoch: turn.epoch, turn }))) continue;
			if (await this.#durableActiveTurnBlocksDrain(turn, deadlineMs)) {
				snapshot.blocker = {
					...this.#blocker(undefined),
					opRef: turn.opRef,
					sessionId: turn.sessionId,
					turnState: turn.state,
				};
				return true;
			}
		}
		return false;
	}

	async #durableActiveTurnBlocksDrain(turn: InboundTurn, deadlineMs: number): Promise<boolean> {
		const core = this.#manager.database.core;
		const fence = core.metaGet(holdRequiresExitKey(turn.opRef));
		const legacyActive =
			fence === undefined &&
			(turn.state === "accepted" ||
				(turn.state === "bound" && core.metaGet(holdActivityProvenanceKey(turn.opRef)) === undefined));
		if (fence !== "active" && !legacyActive) return false;
		if (!turn.sessionId) return true;
		const report = await beforeDeadline(
			this.#statusForRecovery(turn.sessionId, turn.opRef).then((result) => {
				if (!this.#stopped && !this.#manager.stopped) this.#recordProducerEvidence(turn.opRef, result);
				return result;
			}),
			deadlineMs,
		);
		if (!report) return true;
		return core.metaGet(holdRequiresExitKey(turn.opRef)) !== "terminal";
	}

	#blocker(bound?: BoundTurn): GatewayHoldReport {
		if (bound && this.#manager.database.core.metaGet(escalatedHoldKey(bound.turn.opRef)) !== undefined)
			return this.#manager.holdReport(this.originKey, bound.turn.opRef, bound.sessionId, true);
		return {
			originKey: this.originKey,
			opRef: bound?.turn.opRef ?? "current",
			sessionId: bound?.sessionId ?? null,
			triggerState: "other",
			turnState: bound?.retired ? "retired" : "running",
			escalated: false,
			parked: false,
			noticeConfirmed: false,
			wouldBlockDrain: true,
		};
	}

	/**
	 * Only detached escalated holds qualify, and only with a matching operation
	 * status plus host-exit proof: the age bound never substitutes for proof
	 * that the producer cannot still run. Recheck exemptions on every poll.
	 */
	async #blocksDrain(bound: BoundTurn, deadlineMs: number, observeOnly = false): Promise<boolean> {
		if (!bound.retired || !bound.answerWanted || !bound.detached) return true;
		const opRef = bound.turn.opRef;
		const firstSeen = parseRetiredHoldFirstSeen(this.#manager.database.core.metaGet(retiredHoldFirstSeenKey(opRef)));
		const aged = firstSeen !== undefined && this.#manager.now() - firstSeen >= this.#manager.retiredHoldAbandonMs;
		// An aged hold re-probes on every poll: its status or host exit may be
		// observed after the age bound without waiting out a cached verdict.
		if (aged) {
			const blocked = await beforeDeadline(this.#restartDrainProbe(bound, observeOnly), deadlineMs);
			return blocked !== false || this.#stopped || this.#manager.stopped;
		}
		const verdict = bound.restartDrainVerdict;
		if (!observeOnly && verdict && this.#manager.now() - verdict.checkedAtMs < STATUS_RECHECK_MIN_MS) return true;
		const blocked = await beforeDeadline(this.#restartDrainProbe(bound, observeOnly), deadlineMs);
		if (blocked === undefined || this.#stopped || this.#manager.stopped) return true;
		if (!observeOnly)
			bound.restartDrainVerdict = blocked ? { checkedAtMs: this.#manager.now(), blocked: true } : undefined;
		return blocked;
	}

	/** `ops.holds` is diagnostic: its probe must not persist producer evidence. */
	async holdBlocksDrain(epoch: number, opRef: string, deadline: number): Promise<boolean> {
		const bound = this.#retired.get(`${epoch}:${opRef}`);
		return !bound || Date.now() >= deadline || (await this.#blocksDrain(bound, deadline, true));
	}

	/**
	 * Neither losing the endpoint nor restarting turns positive evidence into
	 * a never-confirmed send. Persist the matching producer state for legacy
	 * holds and unadopted recovery probes: `active` keeps blocking until a
	 * matching terminal report, which records `terminal` (#860).
	 */
	#recordProducerEvidence(opRef: string, report: StatusReport): void {
		if (report.operationRef !== opRef) return;
		const status = report.status.status;
		const core = this.#manager.database.core;
		const key = holdRequiresExitKey(opRef);
		if (status === "accepted" || status === "in_flight") core.metaSet(key, "active");
		else if (isTerminalStatus(status)) core.metaSet(key, "terminal");
	}

	/** Age and inconclusive reads cannot erase evidence of a running producer. */
	#recordActivity(bound: BoundTurn, report: StatusReport): void {
		if (report.operationRef !== bound.turn.opRef) return;
		const status = report.status.status;
		if (status === "accepted" || status === "in_flight") bound.activeUntilTerminal = true;
		else if (isTerminalStatus(status)) bound.activeUntilTerminal = false;
		else return;
		this.#recordProducerEvidence(bound.turn.opRef, report);
	}

	/** The deadline bounds waiting, not recording evidence that arrives after a timeout. */
	async #restartDrainStatus(bound: BoundTurn, observeOnly = false): Promise<StatusReport> {
		bound.pendingRestartReads = (bound.pendingRestartReads ?? 0) + 1;
		try {
			const report = await this.#statusForRecovery(bound.sessionId, bound.turn.opRef);
			if (!this.#stopped && !this.#manager.stopped) {
				// A diagnostic probe must not discard the only matching active-status
				// observation: preserve active evidence in the durable fence so a later
				// unknown status cannot be exempted by host exit alone. Terminal evidence
				// remains observational and is not persisted by ops.holds.
				const active =
					report.operationRef === bound.turn.opRef &&
					(report.status.status === "accepted" || report.status.status === "in_flight");
				if (!observeOnly || active) this.#recordActivity(bound, report);
			}
			return report;
		} finally {
			bound.pendingRestartReads--;
		}
	}

	async #restartDrainProbe(bound: BoundTurn, observeOnly = false): Promise<boolean> {
		try {
			// Do not start another probe behind one that can still record active evidence.
			if ((bound.pendingRestartReads ?? 0) > 0) return true;
			const report = await this.#restartDrainStatus(bound, observeOnly);
			if (this.#stopped || this.#manager.stopped) return true;
			const port = this.#manager.port;
			// A diagnostic probe that outlived its caller can still observe and persist
			// active producer evidence. Keep restart readiness fenced until every
			// matching status read has quiesced.
			if ((bound.pendingRestartReads ?? 0) > 0) return true;
			// A report for another (or no) operation says nothing about this one, as in recovery.
			const persistedFence = this.#manager.database.core.metaGet(holdRequiresExitKey(bound.turn.opRef));
			const matchingTerminal = report.operationRef === bound.turn.opRef && isTerminalStatus(report.status.status);
			// A matching terminal observation overrides an active fence for this
			// decision even when ops.holds is observational and does not persist it.
			if (
				report.operationRef !== bound.turn.opRef ||
				((bound.activeUntilTerminal === true || persistedFence === "active") && !matchingTerminal)
			)
				return true;
			if (report.status.status === "accepted" || report.status.status === "in_flight") return true;
			if (!port.hostExited) return true;
			return (await port.hostExited({ sessionId: bound.sessionId, repo: this.#manager.repo })) !== true;
		} catch {
			// Unreadable host evidence keeps the producer fence.
			return true;
		}
	}

	/**
	 * Mailbox work never inherits a sweep scope: a task a sweep unit merely
	 * schedules (a timer, a tail callback, a later admit) is ordinary work.
	 */
	enqueue<T>(work: () => Promise<T>): Promise<T | undefined> {
		return this.#enqueueTask(() => outsideSweep(work));
	}

	/**
	 * One sweep unit: `begin` runs when the mailbox reaches the task and returns
	 * false when the driver already gave up (the unit then reads and applies
	 * nothing). Otherwise `work` runs in sweep scope holding the driver's turn,
	 * which is released when it ends.
	 */
	enqueueSweep(turn: SweepTurn, begin: () => boolean, work: () => Promise<void>): Promise<unknown> {
		const unit = this.#enqueueTask(async () => {
			if (!begin() || !turn.held) {
				this.#manager.log(`sweep_closure_abandoned origin=${this.originKey}`, "warn");
				return;
			}
			const startedAt = this.#manager.now();
			await this.#manager.sweepLimiter.runTurn(turn, work);
			const heldMs = this.#manager.now() - startedAt;
			if (heldMs >= SWEEP_UNIT_SLOW_MS)
				this.#manager.log(`sweep_unit_slow origin=${this.originKey} held_ms=${heldMs}`, "warn");
		});
		// A unit that never runs (a stopped actor or manager) must not keep the turn.
		return unit.finally(() => turn.release());
	}

	get stopped(): boolean {
		return this.#stopped || this.#manager.stopped;
	}

	/** True while earlier mailbox tasks are queued or running. */
	get mailboxBusy(): boolean {
		return this.#queuedTasks > 0;
	}

	#queuedTasks = 0;

	#enqueueTask<T>(work: () => Promise<T>): Promise<T | undefined> {
		if (this.#stopped || this.#manager.stopped) return Promise.resolve(undefined);
		this.#queuedTasks++;
		const task = this.#queue.then(() => {
			if (this.#stopped || this.#manager.stopped) return undefined;
			return work();
		});
		this.#queue = task.then(
			() => {
				this.#queuedTasks--;
			},
			(error) => {
				this.#queuedTasks--;
				this.#manager.log(`persona actor ${this.originKey} failed: ${safeDiagnostic(error)}`, "error");
			},
		);
		return task;
	}

	/**
	 * The canonical rule: a running turn takes the message as a steer; an idle
	 * origin sends it as the next turn. No window, no coalescing.
	 */
	async admit(): Promise<void> {
		if (this.#manager.draining || this.#manager.restartDrainActive) return;
		if (this.#manager.deferLegacyDiscordRootAdmission(this.originKey)) return;
		if (!this.#recoveryScanned) await this.recover();
		if (this.#state === "turn-running") {
			await this.#steerPending();
			return;
		}
		await this.#dispatchNext();
	}

	async tick(): Promise<void> {
		// A steer held on a turn that has already ended is only ever resolved
		// by a clientRef replay; the periodic tick is that retry when nothing
		// else is admitted.
		await this.#resolveStaleHolds();
		if (this.#current) await this.#reconcileBound(this.#current);
		for (const retired of [...this.#retired.values()]) await this.#reconcileBound(retired);
	}

	async stopTurn(ingressBoundary: number): Promise<StopTurnOutcome | "dropped" | "resume_cancelled"> {
		const resumeCancelled = this.#cancelLimitResume("stop");
		let outcome: StopTurnOutcome = "not_running";
		// A turn `/new` retired can still be working, and it is just as much what the person means.
		for (const bound of [this.#current, ...this.#retired.values()]) {
			if (!bound) continue;
			const previous = bound.stopRequested;
			bound.stopRequested = true;
			let result: StopTurnOutcome;
			try {
				result =
					(await this.#manager.port.stopTurn?.({
						sessionId: bound.sessionId,
						repo: this.#manager.repo,
						opRef: bound.turn.opRef,
					})) ?? "not_running";
			} catch (error) {
				// The person is told that the stop failed, so the turn keeps its ordinary handling.
				bound.stopRequested = previous;
				throw error;
			}
			this.#manager.log(
				`turn_stop_requested origin=${this.originKey} epoch=${bound.epoch} opRef=${bound.turn.opRef} outcome=${result}`,
			);
			if (result === "stopping" || (result === "stopped" && outcome === "not_running")) outcome = result;
		}
		if (outcome !== "not_running") return outcome;
		if (!this.#current && (await this.#dropWaiting(ingressBoundary))) return "dropped";
		return resumeCancelled ? "resume_cancelled" : outcome;
	}

	/**
	 * With no turn of its own, a message can still be waiting for a retry, a host
	 * slot or a breaker pause. It would start after the person was told that
	 * nothing is running, so it is discarded as `/new` would discard it.
	 */
	async #dropWaiting(ingressBoundary: number): Promise<boolean> {
		const { database } = this.#manager;
		const dropped = database.transaction((tx) => {
			const ids = database.inbox.discardBeforeIngress(tx, this.originKey, ingressBoundary);
			for (const messageId of ids) clearSubmissionRetryMeta(database, this.originKey, messageId);
			// Consumed, so the next prompt does not offer the stopped request as unread.
			database.inbox.contextConsume(tx, ids);
			return ids;
		});
		if (dropped.length === 0) return false;
		await this.#manager.discardInbound(dropped);
		this.#manager.log(`turn_stop_dropped_waiting origin=${this.originKey} count=${dropped.length}`);
		return true;
	}

	/**
	 * Records that a turn a usage limit cut off continues by itself, and when.
	 * Only work a person asked for qualifies, or an earlier resume of it. Runs
	 * before the turn settles, so a crash in between repeats it with the same result.
	 */
	#scheduleLimitResume(bound: BoundTurn, report: StatusReport): number | undefined {
		const manager = this.#manager;
		const dueAtMs = limitResumeDueAt(report.usageLimit, manager.now());
		if (!manager.resumeAfterLimit || dueAtMs === undefined) return undefined;
		// The limit may have ended the turn just before someone stopped it.
		if (bound.stopRequested) return undefined;
		if (bound.retired || this.#current !== bound || bound.epoch !== this.#epoch()) return undefined;
		const trigger = manager.database.inbox.turnRow(bound.turn.opRef);
		if (!trigger || !manager.canDeliverLate(this.originKey)) return undefined;
		const resumes = limitResumeAttempt(trigger.message_id);
		if (resumes >= MAX_LIMIT_RESUMES) return undefined;
		if (resumes === 0 && !isHumanSteer(trigger)) return undefined;
		const resume: LimitResume = {
			originRefJson: trigger.origin_ref_json,
			sessionId: bound.sessionId,
			epoch: bound.epoch,
			opRef: bound.turn.opRef,
			attempt: resumes + 1,
			dueAtMs,
		};
		manager.database.core.metaSet(limitResumeKey(this.originKey), JSON.stringify(resume));
		manager.log(
			`limit_resume_scheduled origin=${this.originKey} opRef=${resume.opRef} attempt=${resume.attempt}/${MAX_LIMIT_RESUMES} dueAt=${new Date(dueAtMs).toISOString()}`,
		);
		return dueAtMs;
	}

	/**
	 * Cancels a queued due resume when the opt-in is disabled. The row can exist
	 * after a crash between converting the schedule and sending it, when no
	 * schedule metadata remains for the disabled check to find.
	 */
	#cancelDisabledLimitResumes(): void {
		if (this.#manager.resumeAfterLimit) return;
		const { database } = this.#manager;
		const key = limitResumeKey(this.originKey);
		if (database.core.metaGet(key) !== undefined) {
			this.#cancelLimitResume("disabled");
			return;
		}
		if (database.inbox.queuedLimitResumes(this.originKey).length === 0) return;
		const ids = database.transaction((tx) => {
			const queued = database.inbox.discardQueuedLimitResumes(tx, this.originKey);
			for (const messageId of queued) clearSubmissionRetryMeta(database, this.originKey, messageId);
			return queued;
		});
		if (ids.length === 0) return;
		this.#manager.log(`limit_resume_cancelled origin=${this.originKey} reason=disabled queued=${ids.length}`);
		void this.#manager.discardInbound(ids).catch(() => {});
	}

	/** Cancels a resume that is scheduled, or due and queued but not started. */
	#cancelLimitResume(reason: string): boolean {
		const { database } = this.#manager;
		const key = limitResumeKey(this.originKey);
		const scheduled = database.core.metaGet(key) !== undefined;
		const queued = database.transaction((tx) => {
			if (scheduled) database.core.metaDelete(key);
			const ids = database.inbox.discardQueuedLimitResumes(tx, this.originKey);
			for (const messageId of ids) clearSubmissionRetryMeta(database, this.originKey, messageId);
			return ids;
		});
		if (!scheduled && queued.length === 0) return false;
		this.#manager.log(`limit_resume_cancelled origin=${this.originKey} reason=${reason}`);
		return true;
	}

	/** Turns a due resume into a queued follow-up turn of the same session. */
	#queueDueLimitResume(): void {
		const { database } = this.#manager;
		const key = limitResumeKey(this.originKey);
		const raw = database.core.metaGet(key);
		if (raw === undefined) return;
		const resume = parseLimitResume(raw);
		if (!resume || !this.#manager.resumeAfterLimit) {
			this.#cancelLimitResume(resume ? "disabled" : "invalid");
			return;
		}
		if (this.#manager.now() < resume.dueAtMs || this.#manager.draining || this.#manager.restartDrainActive) return;
		const binding = database.bindings.getSessionRecord(this.originKey);
		if (binding?.sessionId !== resume.sessionId || binding.epoch !== resume.epoch) {
			// The conversation this would continue is gone.
			this.#cancelLimitResume("session_changed");
			return;
		}
		database.transaction((tx) => {
			database.core.metaDelete(key);
			database.inbox.enqueue(tx, {
				messageId: limitResumeMessageId(resume),
				originKey: this.originKey,
				originRefJson: resume.originRefJson,
				body: this.#manager.renderLocalizedNotice("notice.limit_resume", undefined, undefined, this.originKey),
				source: "lane_report",
				receivedAt: new Date(this.#manager.now()).toISOString(),
			});
		});
		this.#manager.log(`limit_resume_queued origin=${this.originKey} opRef=${resume.opRef} attempt=${resume.attempt}`);
	}

	async reset(originRefJson: string, floorAt: string, sweep?: SweepLimiter): Promise<void> {
		this.#cancelLimitResume("reset");
		await this.#closeObserver("reset");
		const previous = this.#current;
		// The binding being rotated away from. Read before bumpEpoch clears it: if
		// no turn is in flight nothing will ever reconcile this session, so its host
		// would live on idle forever unless ended here.
		const previousSessionId =
			previous?.sessionId ?? this.#manager.database.bindings.getSessionRecord(this.originKey)?.sessionId;
		let nextEpoch = 0;
		let discarded: string[] = [];
		this.#manager.database.transaction((tx) => {
			nextEpoch = this.#manager.database.bindings.rotateEpoch(tx, this.originKey, originRefJson);
			setContextFloor(this.#manager.database, tx, this.originKey, floorAt);
			discarded = this.#manager.database.inbox.discardBefore(tx, this.originKey, floorAt);
			for (const messageId of discarded) clearSubmissionRetryMeta(this.#manager.database, this.originKey, messageId);
			clearFailedTurnResetCap(this.#manager.database, tx, this.originKey);
		});
		this.#modelRefusalPaused = false;
		this.#clearTurnFailureBreaker();
		await this.#manager.discardInbound(discarded);
		if (previous) {
			previous.retired = true;
			this.#clearStallReconciliation(previous);
			previous.tail?.setTurnRunning(false);
			await previous.tail?.close();
			previous.detached = true;
			this.#retired.set(retiredKey(previous), previous);
			this.#current = undefined;
			await previous.lifecycle.onRetired?.(previous);
			this.#manager.log(
				`retired_hold originKey=${this.originKey} epoch=${previous.epoch} opRef=${previous.turn.opRef} reason=/new`,
				"warn",
			);
			this.#scheduleRetiredReattach(previous);
		}
		for (const turn of this.#manager.database.inbox.nonterminalTurns(this.originKey)) {
			if (turn.epoch < nextEpoch && !this.#retired.has(`${turn.epoch}:${turn.opRef}`)) {
				this.#manager.log(
					`retired_hold originKey=${this.originKey} epoch=${turn.epoch} opRef=${turn.opRef} reason=/new`,
					"warn",
				);
			}
		}
		this.#state = "idle";
		this.#manager.log(`persona_new origin=${this.originKey} epoch=${nextEpoch} discarded_pending=${discarded.length}`);
		// With a retired turn still pending, its reconcile ends the host once the
		// answer is settled; #terminateRetiredSession sees it in #retired and waits.
		// With nothing in flight, this is the only place that will ever do it.
		if (previousSessionId) {
			const terminate = async () => await this.#terminateRetiredSession(previousSessionId, "reset");
			if (sweep) await sweep.run(terminate);
			else await terminate();
		}
		await this.#dispatchNext();
	}

	/**
	 * Mailbox-serialized live rebind. `commit` records the selection and runs
	 * only after gjc accepted it, so a selection gjc refuses is never stored. A
	 * condition replaying the command cannot fix (refused selection, partially
	 * applied selection, session that cannot be opened, bound session the
	 * broker no longer hosts) is returned, not thrown, so the platform message
	 * is answered instead of replayed. Any failure that may have changed the
	 * live model drops the applied cache so the next turn re-applies the stored
	 * or default selection.
	 */
	async applyModel(selection: GjcModelSelection | undefined, commit: () => void): Promise<ModelApplyResult> {
		const selectionLabel = sanitizeDiagnosticDetail(
			selection === undefined ? "engine-default" : describeModel(selection),
			120,
		);
		let binding: SessionBinding;
		try {
			binding = await this.#ensureSession(this.#epoch());
		} catch (error) {
			if (!isPermanentBindFailure(error)) throw error;
			const code = modelRefusalCode(error);
			this.#manager.log(
				`persona_model_unbound origin=${this.originKey} selection=${selectionLabel} code=${code} source=/model`,
				"error",
			);
			return { kind: "unbound", code };
		}
		this.#touchHost(binding.sessionId);
		let receipt: { readonly changed: boolean };
		try {
			if (selection === undefined) {
				const clearModel = this.#manager.port.clearModel;
				if (!clearModel)
					throw new GjcCliError("session port cannot clear the model selection to an unspecified default", 0, "", {
						code: "model_clear_unsupported",
						outcomeCertainty: "not-applied",
						retryability: "no",
					});
				receipt = await clearModel.call(this.#manager.port, {
					sessionId: binding.sessionId,
					repo: this.#manager.repo,
				});
			} else {
				receipt = await this.#manager.port.setModel({
					sessionId: binding.sessionId,
					repo: this.#manager.repo,
					selection,
				});
			}
		} catch (error) {
			const outcome = this.#modelControlFailure(error, binding, selectionLabel);
			if (outcome) return outcome;
			throw error;
		}
		try {
			commit();
		} catch (error) {
			this.#appliedModel.delete(binding.sessionId);
			throw error;
		}
		if (selection === undefined) this.#appliedModel.delete(binding.sessionId);
		else this.#appliedModel.set(binding.sessionId, selectIdentity(selection));
		this.#clearTurnFailureBreaker();
		this.#manager.log(
			`persona_model origin=${this.originKey} epoch=${binding.epoch} session=${binding.sessionId} effective=${selection === undefined ? "engine-default" : describeModel(selection)} changed=${receipt.changed} source=/model`,
		);
		// The change is recorded; resuming a refused or breaker-held turn is that
		// turn's own work, queued behind this command so its failure is never
		// reported as a failure of `/model`.
		if (this.#modelRefusalPaused) {
			this.#modelRefusalPaused = false;
			void this.enqueue(async () => await this.#dispatchNext()).catch((error: unknown) =>
				this.#manager.log(`persona model resume failed origin=${this.originKey}: ${safeDiagnostic(error)}`, "error"),
			);
		}
		return { kind: "applied" };
	}

	/** A permanent answer to a `/model` control, or undefined when the failure must be retried. */
	#modelControlFailure(error: unknown, binding: SessionBinding, selectionLabel: string): ModelApplyResult | undefined {
		if (error instanceof ModelPartiallyAppliedError) {
			this.#appliedModel.delete(binding.sessionId);
			this.#manager.log(
				`persona_model_partial origin=${this.originKey} epoch=${binding.epoch} session=${binding.sessionId} selection=${selectionLabel} code=${error.code} source=/model`,
				"error",
			);
			return { kind: "partial", code: error.code };
		}
		if (isPermanentRefusal(error)) {
			const code = modelRefusalCode(error);
			this.#manager.log(
				`persona_model_refused origin=${this.originKey} epoch=${binding.epoch} session=${binding.sessionId} selection=${selectionLabel} code=${code} source=/model`,
				"error",
			);
			return { kind: "refused", code };
		}
		// Anything else may have changed the live model: re-verify before the next turn.
		this.#appliedModel.delete(binding.sessionId);
		// The bound session is gone. Rebinding belongs to the turn path, which
		// fences it against in-flight work, pending creates and host admission;
		// `/model` only answers, so the platform does not replay it forever.
		if (sdkStatusErrorCode(error) === "session_unavailable") {
			this.#manager.log(
				`persona_model_unbound origin=${this.originKey} epoch=${binding.epoch} session=${binding.sessionId} selection=${selectionLabel} code=session_unavailable source=/model`,
				"error",
			);
			return { kind: "unavailable", code: "session_unavailable" };
		}
		return undefined;
	}

	/** Retry an inherited, proven refusal using the newly published default. */
	async defaultModelChanged(): Promise<void> {
		if (!this.#modelRefusalPaused || this.#manager.database.bindings.modelGet(this.originKey)) return;
		this.#modelRefusalPaused = false;
		this.#clearTurnFailureBreaker();
		await this.#dispatchNext();
	}

	async reconcile(): Promise<void> {
		await this.#retryPendingExitReceiptAcks();
		if (this.#current) await this.#reconcileBound(this.#current);
		for (const retired of [...this.#retired.values()]) await this.#reconcileBound(retired);
	}

	async recover(sourcesAlreadyReconciled = false): Promise<void> {
		this.#recoveryScanned = true;
		if (!sourcesAlreadyReconciled) this.#manager.database.reconcileLaneReportSources();
		this.#cancelDisabledLimitResumes();
		await this.#replayPendingAutonomousCompletion();
		await this.#emitEscalationNotices();
		await this.#emitCompactionNotices();
		await this.#probeLateTerminalTexts();
		const turns = this.#manager.database.inbox.nonterminalTurns(this.originKey);
		const open = new Set(turns.map((turn) => turn.opRef));
		for (const key of this.#loggedRecoveryHolds) {
			const opRef = key.split(":")[0];
			if (opRef && !open.has(opRef)) this.#loggedRecoveryHolds.delete(key);
		}
		for (const turn of turns) {
			if (this.#current?.turn.opRef === turn.opRef || this.#retired.has(retiredKey({ epoch: turn.epoch, turn })))
				continue;
			try {
				await this.#recoverTurn(turn);
			} catch (error) {
				// A lost ACK or unavailable tail does not prove non-admission.
				// Leave the durable operation/session/epoch intact for later recovery.
				// One unrecoverable turn must not abort recovery of the others.
				this.#manager.log(
					`recovery_turn_failed origin=${this.originKey} epoch=${turn.epoch} opRef=${turn.opRef} detail=${safeDiagnostic(error)}`,
					"error",
				);
			}
		}
		if (!this.#current) {
			this.#queueDueLimitResume();
			await this.#dispatchNext();
		}
	}

	#quarantinedTurn(opRef: string): boolean {
		const row = this.#manager.database.inbox.turnRow(opRef);
		if (!row || !this.#manager.database.bindings.isQuarantined("inbound", row.message_id)) return false;
		this.#manager.log(
			`recovery_hold origin=${this.originKey} opRef=${opRef} reason=broker_authority_quarantined`,
			"warn",
		);
		return true;
	}

	async #settleLocalPreflightRejection(bound: BoundTurn, code: string): Promise<void> {
		if (
			code !== PROMPT_TOO_LARGE_CODE &&
			code !== MODEL_NOT_FOUND_REJECTION_CODE &&
			code !== PRESET_FAILURE_REJECTION_CODE
		)
			return;
		const opRef = bound.turn.opRef;
		const key = localPreflightRejectionKey(opRef);
		if (localPreflightRejection(this.#manager.database, opRef) !== code) return;
		const selectionKey = localPreflightModelKey(opRef);
		const modelSelection =
			code === MODEL_NOT_FOUND_REJECTION_CODE || code === PRESET_FAILURE_REJECTION_CODE
				? (this.#manager.database.core.metaGet(selectionKey) ?? describeModel(bound.lifecycle.effectiveModel))
				: undefined;
		const errorCode =
			code === MODEL_NOT_FOUND_REJECTION_CODE
				? "invalid_input"
				: code === PRESET_FAILURE_REJECTION_CODE
					? "invalid_preset"
					: code;
		// Generic message for the shared conversation notice.
		// Preset names are excluded to prevent non-owner participants from learning about
		// preset identifiers (#895); the exact preset name is kept only in operator-facing diagnostics.
		// Model names are included for MODEL_NOT_FOUND since users explicitly chose them.
		const conversationMessage =
			code === PROMPT_TOO_LARGE_CODE
				? `the prompt exceeded the ${MAX_RELAY_REQUEST_FRAME_BYTES}-byte request limit before it was sent; reduce the text or number of images and send again`
				: code === MODEL_NOT_FOUND_REJECTION_CODE
					? `the selected model "${modelSelection}" was not found; choose a valid model with /model and send again`
					: code === PRESET_FAILURE_REJECTION_CODE
						? `the configured model preset could not be applied; choose a valid preset and send again`
						: "an unexpected error occurred; please try again";
		const error = new GjcRuntimeError(`${errorCode}: ${conversationMessage}`, {
			code: errorCode,
			message: conversationMessage,
		});
		this.#manager.log(
			`persona_send_preflight_rejected origin=${this.originKey} epoch=${bound.epoch} session=${bound.sessionId} opRef=${opRef} reason=${code}${modelSelection ? ` selection=${modelSelection}` : ""}`,
			"warn",
		);
		bound.tail?.setTurnRunning(false);
		try {
			await bound.tail?.close();
		} catch (closeError) {
			this.#manager.log(
				`send_preflight_tail_close_failed origin=${this.originKey} opRef=${opRef} detail=${safeDiagnostic(closeError)}`,
				"warn",
			);
		}
		bound.tail = undefined;
		if (!bound.retired || bound.answerWanted) {
			this.#expirePendingTerminalNotice(bound.turn.triggerMessageId);
			try {
				await bound.lifecycle.onFailure?.({ ...bound, error, forceFailureNotice: true });
			} catch (noticeError) {
				this.#manager.log(
					`send_preflight_failure_notice_failed origin=${this.originKey} opRef=${opRef} detail=${safeDiagnostic(noticeError)}`,
					"error",
				);
				this.#scheduleStatusRecheck(bound);
				throw noticeError;
			}
		}
		const unlinkedReason: TerminalUnlinkedReason = bound.retired && !bound.answerWanted ? "retired" : "turn_failed";
		const completed = this.#manager.database.transaction((tx) => {
			const prompt = ownedTurnPrompt(this.#manager.database, opRef);
			const authority = this.#manager.database.bindings.authority;
			const changed = completeInboundTurn(this.#manager.database, tx, opRef, unlinkedReason);
			if (changed === 1 && prompt && authority)
				this.#manager.database.bindings.releaseBrokerOperation(
					tx,
					authority,
					"turn.prompt",
					JSON.stringify([prompt.sessionId, opRef]),
					opRef,
				);
			if (changed === 1 || this.#manager.database.inbox.turnRow(opRef)?.turn_state === "done")
				this.#manager.database.core.metaDelete(key);
			if (changed === 1 || this.#manager.database.inbox.turnRow(opRef)?.turn_state === "done")
				this.#manager.database.core.metaDelete(selectionKey);
			return changed;
		});
		await this.#notifySettled(bound);
		if (completed > 0 || this.#manager.database.inbox.turnRow(opRef)?.turn_state === "done")
			await this.#settleAfterTerminal(bound);
	}

	/**
	 * Why a bound trigger provably never reached the host (#685): no durable send
	 * intent was stamped before the relay stream write, or the port holds an authenticated
	 * `busy` refusal for its op-ref. Undefined means the prompt may have landed.
	 */
	#unadmittedReason(opRef: string, sessionId: string | null): "send_not_attempted" | "prompt_busy_refused" | undefined {
		if (!this.#manager.database.inbox.sendAttempted(opRef)) return "send_not_attempted";
		if (!sessionId || !this.#manager.port.promptRefusal) return undefined;
		try {
			return this.#manager.port.promptRefusal({ sessionId, repo: this.#manager.repo, opRef }) === "busy"
				? "prompt_busy_refused"
				: undefined;
		} catch (error) {
			if (error instanceof BrokerAuthorityError) throw error;
			// No refusal evidence is readable: the turn keeps the conservative hold.
			this.#manager.log(
				`send_unadmitted_probe_failed origin=${this.originKey} session=${sessionId} opRef=${opRef} detail=${safeDiagnostic(error)}`,
				"warn",
			);
			return undefined;
		}
	}

	/**
	 * Returns a bound trigger that was provably never admitted to pending so it is
	 * answered by a fresh op-ref. A retired epoch's trigger is closed instead: the
	 * origin was reset after it, so it must not resurface in the new conversation.
	 * A turn whose prompt may have landed is left for reconcile; it is never resent.
	 */
	#releaseUnadmittedTurn(turn: InboundTurn, retired: boolean, source: "recovery" | "dispatch"): boolean {
		if (localPreflightRejection(this.#manager.database, turn.opRef)) return false;
		const reason = this.#unadmittedReason(turn.opRef, turn.sessionId);
		if (!reason) return false;
		const attempt = this.#manager.database.transaction((tx) => {
			if (!retired) return retryInboundTurn(this.#manager.database, tx, turn.opRef, { provenance: "other" });
			completeInboundTurn(this.#manager.database, tx, turn.opRef, "retired");
			return undefined;
		});
		this.#manager.log(
			`recovery_requeue_unsent origin=${this.originKey} epoch=${turn.epoch} opRef=${turn.opRef} reason=${reason} source=${source} action=${retired ? "close_retired" : `requeue attempt=${attempt}`}`,
			"warn",
		);
		return true;
	}

	/**
	 * Bounds how long one unresolved turn may silence its origin (#686). Once its
	 * operation state has stayed unknown past `unresolvedHoldMs` since the send
	 * and its host is provably not live, the turn moves to a retired hold - the
	 * same hold `/new` leaves behind: it keeps reconciling, a late result is still
	 * delivered, and the op is never resent - the epoch rotates so pending
	 * messages continue on a fresh session, and the origin gets one notice.
	 * Pending messages are kept; nothing is discarded.
	 *
	 * A turn whose epoch was already retired (a restart or `/new` moved the origin
	 * on while it was unresolved) is bounded the same way (#705): it gets the same
	 * input fence, retired hold and one notice, without rotating an epoch the
	 * origin has already left. The escalation marker makes it exactly once.
	 */
	async #escalateUnresolvedHold(
		turn: InboundTurn,
		bound: BoundTurn | undefined,
		evidence: {
			readonly status?: PromptStatus | "unavailable";
			readonly holdKind?: HoldKind;
			readonly recoveryReport?: StatusReport;
		} = {},
	): Promise<boolean> {
		if (this.#stopped || this.#manager.stopped || bound?.retired) return false;
		if (bound && this.#current !== bound) return false;
		const retiredEpoch = turn.epoch !== this.#epoch();
		// A live BoundTurn is always on the current epoch; only a recovered row can be retired.
		if (retiredEpoch && bound) return false;
		const database = this.#manager.database;
		if (database.core.metaGet(escalatedHoldKey(turn.opRef)) !== undefined) {
			// Already escalated: a crash between the durable escalation and its adoption
			// leaves the held op unobserved, so a recovered row is adopted again here.
			if (!bound) await this.#retryPendingExitReceiptAck(turn);
			const heldSession = turn.sessionId;
			if (bound || !heldSession) return false;
			if (this.#current?.turn.opRef === turn.opRef || this.#retired.has(retiredKey({ epoch: turn.epoch, turn })))
				return false;
			if (!(await this.#adoptEscalatedHold(turn, heldSession, evidence.recoveryReport))) return false;
			this.#manager.log(
				`retired_hold originKey=${this.originKey} epoch=${turn.epoch} opRef=${turn.opRef} reason=unresolved_hold_readopted`,
				"warn",
			);
			return true;
		}
		const sessionId = bound?.sessionId ?? turn.sessionId;
		if (!sessionId) return false;
		// The hold starts at the send. A row stamped by the schema 39 backfill
		// ('pre-migration-39') or bound before dispatch was recorded falls back to
		// its bind and then its arrival, so an old stranded row is still bounded (#705).
		const sinceMs = [
			database.inbox.sendAttemptedAt(turn.opRef),
			database.inbox.turnDispatchedAt(turn.opRef),
			database.inbox.turnRow(turn.opRef)?.received_at,
		]
			// Only an ISO timestamp counts: Date.parse reads the marker as the year 2039.
			.map((at) => (typeof at === "string" && /^\d{4}-\d{2}-\d{2}T/.test(at) ? Date.parse(at) : Number.NaN))
			.find((ms) => Number.isFinite(ms));
		if (sinceMs === undefined) return false;
		const heldMs = this.#manager.now() - sinceMs;
		// The broker does not fence prompt submission to a host incarnation: the
		// dispatch-time identity is only the host observed before the send, and the
		// same session may resume on another host after that one exits. Without
		// proof of the actual producer, retain the bounded hold and current-host
		// evidence; a matching receipt is still acknowledged once the bounded hold
		// escalates so the broker can retire it.
		if (heldMs < this.#manager.unresolvedHoldMs) return false;
		// Check for relay unavailable evidence even if the host is live (#766).
		// A live host whose relay is unresponsive should escalate if the evidence spans long enough.
		const relayTrackerTs = database.core.metaGet(relayUnavailableTrackerKey(turn.opRef));
		const hasRelayUnavailableEvidence =
			relayTrackerTs !== undefined &&
			this.#manager.now() - Number.parseInt(relayTrackerTs, 10) >= this.#manager.unresolvedHoldMs;
		// A dead host is always evidence; a live unresponsive relay is if evidence spans long enough.
		const host = await this.#bindingState(sessionId);
		if (!hasRelayUnavailableEvidence && host.live !== false && host.disowned !== true) return false;
		let status = evidence.status;
		if (!bound) {
			// A turn recovery never adopted carries no status verdict yet: read it fresh.
			const report = await this.#statusForRecovery(sessionId, turn.opRef);
			this.#recordProducerEvidence(turn.opRef, report);
			status = report.status.status;
			// An accepted or in-flight op may still be mutating the workspace; no hold
			// kind lifts that fence, whatever the broker liveness says (#772).
			if (status === "accepted" || status === "in_flight") return false;
			// Terminal-uncertain and ambiguous-authority holds escalate on a settled
			// (terminal) status too; every other hold needs an unknown one (#772).
			const settledEscalates =
				evidence.holdKind === "operation_uncertain" || evidence.holdKind === "ambiguous_authority";
			if (status !== "unknown" && !settledEscalates) return false;
			// A settled status only speaks for the held op when the report names it:
			// a mismatched or missing identity is an authority shift, never evidence (#772).
			if (status !== "unknown" && report.operationRef !== turn.opRef) return false;
		}
		const trigger = database.inbox.turnRow(turn.opRef);
		if (!trigger) return false;
		const exitReceipt = await this.#sessionExitProof(turn, sessionId);
		// The receipt lookup (and the status read above) are async: recheck authoritative
		// host liveness and incarnation immediately before the rotation so a replacement
		// host that resumed during the await cannot release new work under a stale verdict.
		const refreshedHost = await this.#bindingState(sessionId);
		if (
			(!hasRelayUnavailableEvidence && refreshedHost.live !== false && refreshedHost.disowned !== true) ||
			refreshedHost.live !== host.live ||
			refreshedHost.disowned !== host.disowned ||
			refreshedHost.hostIncarnation !== host.hostIncarnation
		)
			return false;
		// One transaction: the fresh epoch, the held op's answer-wanted
		// disposition, its replayable notice, and a fence over every input its
		// prompt may have carried (trigger, claimed context, steers) so the fresh
		// session never sees the possibly accepted request as unread. Messages
		// that arrived after the send keep their unread context.
		const { nextEpoch, closedInputs } = database.transaction((tx) => {
			const epoch = retiredEpoch ? this.#epoch() : database.bindings.rotateEpoch(tx, this.originKey);
			database.core.metaSet(escalatedHoldKey(turn.opRef), "1");
			if (exitReceipt)
				database.core.metaSet(
					pendingExitReceiptAckKey(turn.opRef),
					JSON.stringify({
						sessionId: exitReceipt.sessionId,
						receiptId: exitReceipt.receiptId,
						originKey: this.originKey,
					}),
				);
			// A lost ACK can leave a confirmed producer bound. Persist its evidence
			// before adoption: the endpoint may never answer another probe.
			if (bound?.activeUntilTerminal === true) database.core.metaSet(holdRequiresExitKey(turn.opRef), "active");
			else if (bound?.activeUntilTerminal === false) database.core.metaSet(holdRequiresExitKey(turn.opRef), "terminal");
			database.core.metaSet(retiredHoldFirstSeenKey(turn.opRef), String(this.#manager.now()));
			database.core.metaSet(escalationNoticeKey(this.originKey, turn.opRef), "1");
			const claimed = database.inbox.sentContextIds(turn.opRef);
			database.inbox.contextConsume(tx, claimed);
			// A queued message the held prompt already carried is that op's input,
			// never a fresh trigger: resending it could repeat its action.
			const closed = database.inbox.closeClaimedPending(tx, {
				originKey: this.originKey,
				epoch: turn.epoch,
				opRef: turn.opRef,
				messageIds: claimed,
			});
			return { nextEpoch: epoch, closedInputs: closed };
		});
		this.#holdSweeps.delete(turn.opRef);
		if (exitReceipt) await this.#acknowledgeSessionExit(turn.opRef, exitReceipt);
		// Clean up logged holds for this opRef when it's escalated
		for (const key of this.#loggedRecoveryHolds) {
			if (key.startsWith(`${turn.opRef}:`)) this.#loggedRecoveryHolds.delete(key);
		}
		for (const row of closedInputs) {
			// Whether the model read it is unknown: release its ownership without a 👀.
			await this.#manager.emitHeldSteerAccepted({ originKey: this.originKey, row, opRef: turn.opRef, abandoned: true });
			this.#manager.log(
				`escalation_claimed_input_closed origin=${this.originKey} opRef=${turn.opRef} message=${row.message_id}`,
				"warn",
			);
		}
		this.#manager.log(
			`recovery_hold_escalated origin=${this.originKey} epoch=${turn.epoch} nextEpoch=${nextEpoch} opRef=${turn.opRef} session=${sessionId} heldMs=${heldMs} evidence="status=${status ?? "unknown"} holdKind=${evidence.holdKind ?? "none"} live=${host.live ?? "unknown"} disowned=${host.disowned ?? false}"`,
			"warn",
		);
		if (bound) {
			bound.retired = true;
			bound.answerWanted = true;
			// The user was told; only the bounded retired-reattach schedule and the
			// periodic sweep read its status from here on (#715).
			bound.tailEvidenceUnavailable = false;
			bound.statusRecheckAfterStall = false;
			this.#clearStallReconciliation(bound);
			bound.tail?.setTurnRunning(false);
			await bound.tail?.close();
			bound.detached = true;
			this.#retired.set(retiredKey(bound), bound);
			this.#current = undefined;
			this.#state = "idle";
			await bound.lifecycle.onRetired?.(bound);
			this.#scheduleRetiredReattach(bound);
		} else {
			// On failure the escalation marker stays durable: the next recovery scan re-adopts it.
			await this.#adoptEscalatedHold(turn, sessionId, evidence.recoveryReport);
		}
		this.#manager.log(
			`retired_hold originKey=${this.originKey} epoch=${turn.epoch} opRef=${turn.opRef} reason=unresolved_hold_escalated`,
			"warn",
		);
		await this.#emitEscalationNotices();
		return true;
	}

	/**
	 * Adopts an escalated hold's recovered row as a detached retired turn so the
	 * periodic sweep reads its status and a late answer is still delivered. Used
	 * by the escalation itself and by recovery after a restart that lost it.
	 */
	async #adoptEscalatedHold(turn: InboundTurn, sessionId: string, recoveryReport?: StatusReport): Promise<boolean> {
		try {
			// Adopted without a relay: the host is gone. Periodic reconcile reads
			// its status; a reattach is tried on the bounded retired schedule.
			const adopted = await this.#adoptRecoveredTurn(turn, sessionId, true, true);
			// Ambiguous broker authority does not negate matching producer activity.
			if (recoveryReport) this.#recordActivity(adopted, recoveryReport);
			// No bounded-cadence rechecks for an escalated hold: the sweep reads it (#715).
			adopted.tailEvidenceUnavailable = false;
			this.#clearStallReconciliation(adopted);
			adopted.detached = true;
			this.#scheduleRetiredReattach(adopted);
			return true;
		} catch (error) {
			this.#manager.log(
				`retired_hold_adopt_failed origin=${this.originKey} epoch=${turn.epoch} opRef=${turn.opRef} detail=${safeDiagnostic(error)}`,
				"warn",
			);
			return false;
		}
	}

	/**
	 * Posts every escalation notice whose intent is durable but not yet handed to
	 * the delivery ledger. Delivery ids are deterministic per trigger, so a notice
	 * replayed after a crash or a failed hook is posted once.
	 */
	async #emitEscalationNotices(): Promise<void> {
		const database = this.#manager.database;
		const prefix = escalationNoticeKey(this.originKey, "");
		for (const key of database.core.metaKeysInRange(prefix, `${prefix}\uffff`)) {
			const opRef = key.slice(prefix.length);
			const trigger = database.inbox.turnRow(opRef);
			if (!trigger) {
				// Kept as evidence: without its trigger the notice has no origin to post to.
				this.#manager.log(`escalation_notice_unresolvable origin=${this.originKey} opRef=${opRef}`, "error");
				continue;
			}
			if (!openHoldTrigger(trigger) && database.core.metaGet(key) === ESCALATION_NOTICE_REISSUE) {
				// The hold settled while its reissue was still unposted: the user was
				// told once at escalation and now has the outcome; repeating the
				// notice would be noise. (An unposted original is still owed, #686.)
				database.core.metaDelete(key);
				this.#manager.log(
					`escalation_notice_discarded origin=${this.originKey} opRef=${opRef} reason=trigger_settled`,
					"warn",
				);
				continue;
			}
			this.#linkEscalationNotice(trigger);
			const notice = this.#manager.renderLocalizedNotice("turn.held.unresolved", undefined, trigger);
			const delivered = await this.#manager.emitBindHold({
				originKey: this.originKey,
				trigger,
				reason: UNRESOLVED_HOLD_ESCALATED,
				notice,
				verdict: undefined,
			});
			if (delivered) database.core.metaDelete(key);
		}
	}

	/** Posts every compaction escalation notice whose intent is durable; replayed by recovery. */
	async #emitCompactionNotices(): Promise<void> {
		const database = this.#manager.database;
		const prefix = compactionNoticeKey(this.originKey, "");
		for (const key of database.core.metaKeysInRange(prefix, `${prefix}\uffff`)) {
			const opRef = key.slice(prefix.length);
			const triggerId = database.core.metaGet(key);
			const trigger = triggerId === undefined ? undefined : database.inbox.messageRow(triggerId, this.originKey);
			if (!trigger) {
				// Without its trigger the notice has no message to answer.
				database.core.metaDelete(key);
				this.#manager.log(`compaction_notice_unresolvable origin=${this.originKey} opRef=${opRef}`, "warn");
				continue;
			}
			const delivered = await this.#manager.emitBindHold({
				originKey: this.originKey,
				trigger,
				reason: COMPACTION_HOLD_ESCALATED,
				notice: COMPACTION_HOLD_NOTICE,
				verdict: undefined,
			});
			if (delivered) database.core.metaDelete(key);
		}
	}

	/**
	 * Probes every settled turn of this origin whose result was still pending at
	 * settlement. A found answer goes through a fresh settlement lifecycle's
	 * `onTerminal`, i.e. the trigger's own terminal slot and deterministic
	 * delivery ids, so a probe replayed after a crash or restart posts nothing
	 * twice. Past the deadline one final notice ends the watch.
	 */
	async #probeLateTerminalTexts(): Promise<void> {
		const database = this.#manager.database;
		const prefix = terminalTextLateKey(this.originKey, "");
		for (const key of database.core.metaKeysInRange(prefix, `${prefix}\uffff`)) {
			if (this.#stopped || this.#manager.stopped) return;
			const opRef = key.slice(prefix.length);
			try {
				await this.#probeLateTerminalText(key, opRef);
			} catch (error) {
				// The watch stays durable; the next sweep tries again.
				this.#manager.log(
					`terminal_text_late_probe_failed origin=${this.originKey} opRef=${opRef} detail=${safeDiagnostic(error)}`,
					"error",
				);
			}
		}
	}

	/** Stop a retryable pending notice once this trigger has a final outcome. */
	#expirePendingTerminalNotice(triggerMessageId: string): void {
		const pendingNoticeId = deterministicBindHoldDeliveryId(this.originKey, triggerMessageId, TERMINAL_TEXT_PENDING);
		this.#manager.database.transaction((tx) => this.#manager.database.outbox.expireSuperseded(tx, pendingNoticeId));
	}

	/** Supersede an unacknowledged pending notice before retiring its watch. */
	#resolveLateWatch(key: string, trigger: InboundMessageRow | undefined): void {
		if (trigger) this.#expirePendingTerminalNotice(trigger.message_id);
		this.#manager.database.core.metaDelete(key);
	}

	async #probeLateTerminalText(key: string, opRef: string): Promise<void> {
		const database = this.#manager.database;
		const watch = parseTerminalTextLateWatch(database.core.metaGet(key));
		const trigger = database.inbox.turnRow(opRef);
		const sessionId = trigger?.bound_session_id;
		if (
			!watch ||
			!trigger ||
			!sessionId ||
			trigger.turn_epoch === null ||
			!this.#manager.canDeliverLate(this.originKey)
		) {
			this.#resolveLateWatch(key, trigger);
			this.#manager.log(`terminal_text_late_unresolvable origin=${this.originKey} opRef=${opRef}`, "error");
			return;
		}
		// Only a settled trigger is watched; an open one is still its turn's to answer.
		if (trigger.turn_state !== "done" || this.#quarantinedTurn(opRef)) return;
		let current = watch;
		if (!current.noticed) {
			if (current.legacyNotice) {
				const receipt = database.outbox.get(deterministicTerminalDeliveryId(this.originKey, trigger.message_id, 0));
				if (receipt?.state === "confirmed") {
					// A base-version fallback that was retried and confirmed already told the user.
					current = { ...current, noticed: true };
					database.core.metaSet(key, JSON.stringify(current));
				}
			} else {
				const noticed = await this.#manager.emitBindHold({
					originKey: this.originKey,
					trigger,
					reason: TERMINAL_TEXT_PENDING,
					notice: this.#manager.renderLocalizedNotice(
						"turn.completed.text_pending",
						undefined,
						trigger,
						this.originKey,
					),
					verdict: undefined,
				});
				if (noticed) {
					current = { ...current, noticed };
					database.core.metaSet(key, JSON.stringify(current));
				}
			}
		}
		const now = this.#manager.now();
		const expired = now - current.since >= TERMINAL_TEXT_LATE_DEADLINE_MS;
		// Backoff can cross the deadline. Always give the bound op one final read.
		if (!expired && now < current.nextProbeAt) return;
		const turn: InboundTurn = {
			originKey: this.originKey,
			epoch: trigger.turn_epoch,
			state: "accepted",
			opRef,
			sessionId,
			triggerMessageId: trigger.message_id,
		};
		let found = await this.#readLateTerminalText(turn, sessionId, expired);
		if (this.#stopped || this.#manager.stopped) return;
		if (current.legacyNotice && found !== "lost" && isLegacyTerminalFallbackNotice(found?.text)) {
			const receipt = database.outbox.get(deterministicTerminalDeliveryId(this.originKey, trigger.message_id, 0));
			if (receipt?.state === "confirmed") {
				this.#resolveLateWatch(key, trigger);
				return;
			}
			// Let the outbox retry an unsettled row; keep probing in case it expires.
			if (receipt && receipt.state !== "expired") found = undefined;
		}
		if (found && found !== "lost") {
			const lifecycle = await this.#manager.startTurn({
				originKey: this.originKey,
				epoch: turn.epoch,
				sessionId,
				turn,
				trigger,
				sentContextIds: database.inbox.sentContextIds(opRef),
			});
			this.#expirePendingTerminalNotice(trigger.message_id);
			const delivered = await lifecycle.onTerminal?.({
				originKey: this.originKey,
				epoch: turn.epoch,
				sessionId,
				turn,
				text: found.text,
				status: found.report,
			});
			if (delivered === false) {
				const probes = current.probes + 1;
				const delayMs = Math.min(TERMINAL_TEXT_LATE_PROBE_MAX_MS, TERMINAL_TEXT_LATE_PROBE_MIN_MS * 2 ** probes);
				database.core.metaSet(key, JSON.stringify({ ...current, probes, nextProbeAt: now + delayMs }));
				this.#manager.log(
					`terminal_text_late_delivery_pending origin=${this.originKey} epoch=${turn.epoch} opRef=${opRef} probes=${probes}`,
					"warn",
				);
				return;
			}
			this.#resolveLateWatch(key, trigger);
			this.#manager.log(
				`terminal_text_late_delivered origin=${this.originKey} epoch=${turn.epoch} opRef=${opRef} probes=${current.probes + 1} lateMs=${now - current.since}`,
				"warn",
			);
			return;
		}
		if (expired || found === "lost") {
			const legacyReceipt = current.legacyNotice
				? database.outbox.get(deterministicTerminalDeliveryId(this.originKey, trigger.message_id, 0))
				: undefined;
			if (current.legacyNotice && legacyReceipt?.state === "confirmed") {
				// The recipient already received the older fallback notice.
				this.#resolveLateWatch(key, trigger);
				return;
			}
			if (current.legacyNotice && legacyReceipt && legacyReceipt.state !== "expired") {
				// The final loss notice supersedes a fallback that never confirmed.
				this.#manager.database.transaction((tx) => database.outbox.expireSuperseded(tx, legacyReceipt.deliveryId));
			}
			this.#expirePendingTerminalNotice(trigger.message_id);
			const delivered = await this.#manager.emitBindHold({
				originKey: this.originKey,
				trigger,
				reason: TERMINAL_TEXT_LOST,
				notice: this.#manager.renderLocalizedNotice("turn.completed.text_lost", undefined, trigger, this.originKey),
				verdict: undefined,
			});
			if (delivered) this.#resolveLateWatch(key, trigger);
			this.#manager.log(
				`terminal_text_late_expired origin=${this.originKey} epoch=${turn.epoch} opRef=${opRef} probes=${current.probes + 1} heldMs=${now - current.since} reason=${found === "lost" ? "result_lost" : "deadline"} noticeAccepted=${delivered}`,
				"warn",
			);
			return;
		}
		const probes = current.probes + 1;
		const delayMs = Math.min(TERMINAL_TEXT_LATE_PROBE_MAX_MS, TERMINAL_TEXT_LATE_PROBE_MIN_MS * 2 ** probes);
		database.core.metaSet(key, JSON.stringify({ ...current, probes, nextProbeAt: now + delayMs }));
	}

	/**
	 * The settled op's exact original output once its receipt has been saved;
	 * `lost` when the runtime proved it will never be readable; undefined while
	 * it may still arrive.
	 */
	async #readLateTerminalText(
		turn: InboundTurn,
		sessionId: string,
		recoverTranscript = false,
	): Promise<{ readonly text: string; readonly report: StatusReport } | "lost" | undefined> {
		const port = this.#manager.port;
		const repo = this.#manager.repo;
		try {
			const report = await port.status({ sessionId, repo, opRef: turn.opRef });
			if (report.status.status !== "terminal_ok") return undefined;
			const startedAt = report.status.startedAt;
			const notBeforeMs =
				typeof startedAt === "number" && Number.isFinite(startedAt) ? startedAt : this.#dispatchFloorMs(turn.opRef);
			if (notBeforeMs === undefined) return undefined;
			const output = await port.fetchWorkerOutput({
				sessionId,
				repo,
				opRef: turn.opRef,
				notBeforeMs,
				terminalIdentity: report.status,
				isCurrent: () => !this.#stopped && !this.#manager.stopped,
			});
			if (output.status === "proven") return { text: output.text, report };
			const definitiveLoss = output.status === "unavailable" && output.definitiveLoss === true;
			if (recoverTranscript || definitiveLoss) {
				const recovered = await this.#recoverTerminalTextFromTranscript({
					sessionId,
					opRef: turn.opRef,
					epoch: turn.epoch,
					notBeforeMs,
					notAfterMs: report.status.terminalAt,
				});
				if (recovered !== undefined) return { text: recovered, report };
			}
			if (definitiveLoss) return "lost";
			this.#manager.log(
				`terminal_text_late_miss origin=${this.originKey} opRef=${turn.opRef} reason=${output.code}`,
				"info",
			);
		} catch (error) {
			this.#manager.log(
				`terminal_text_late_miss origin=${this.originKey} opRef=${turn.opRef} reason=read_failed detail=${safeDiagnostic(error)}`,
				"info",
			);
		}
		return undefined;
	}

	async #recoverTurn(turn: InboundTurn): Promise<void> {
		if (this.#quarantinedTurn(turn.opRef)) return;
		const currentEpoch = this.#epoch();
		const retired = turn.epoch < currentEpoch;
		const localRejection = localPreflightRejection(this.#manager.database, turn.opRef);
		if (localRejection) {
			const sessionId = turn.sessionId;
			if (!sessionId) {
				this.#manager.log(
					`recovery_hold origin=${this.originKey} epoch=${turn.epoch} opRef=${turn.opRef} reason=local_preflight_session_unavailable`,
					"warn",
				);
				return;
			}
			// The durable gateway-side rejection is authoritative for this op-ref;
			// recovery must not ask the broker about a prompt that was never issued.
			const bound = await this.#adoptRecoveredTurn(turn, sessionId, retired, true);
			await this.#settleLocalPreflightRejection(bound, localRejection);
			return;
		}
		if (turn.state === "bound" && this.#releaseUnadmittedTurn(turn, retired, "recovery")) return;
		const sessionId = turn.sessionId;
		if (!sessionId) {
			// A turn is bound with its session in one statement; a null session
			// can only be a hand-edited or corrupt row. Hold it for the operator.
			this.#manager.log(
				`recovery_hold origin=${this.originKey} epoch=${turn.epoch} opRef=${turn.opRef} reason=${retired ? "retired_session_binding_unavailable" : "session_binding_unavailable"}`,
				"warn",
			);
			return;
		}
		// Confirmed producer exit survives registry loss. Read the original native
		// operation first, without inspect/liveness/resume or opening a new relay.
		if (
			confirmedStalledExit(this.#manager.database, {
				opRef: turn.opRef,
				originKey: this.originKey,
				sessionId,
				epoch: turn.epoch,
				repo: this.#manager.repo,
			})
		) {
			const status = await this.#statusForRecovery(sessionId, turn.opRef);
			this.#recordProducerEvidence(turn.opRef, status);
			const bound = await this.#adoptRecoveredTurn(turn, sessionId, retired, true);
			bound.stallHostTerminated = true;
			await this.#reconcileBound(bound, status);
			return;
		}
		// The table's authority decision is deliberately inspect -> status -> inspect.
		// A broker replacement between either inspect is an authority shift, never a
		// reason to resend an accepted operation.
		const first = await this.#inspectForRecovery(sessionId);
		const status = await this.#statusForRecovery(sessionId, turn.opRef);
		this.#recordProducerEvidence(turn.opRef, status);
		const second = await this.#inspectForRecovery(sessionId);
		// Registry liveness describes broker ownership, not producer-process exit.
		// Unavailable status cannot close or replay an accepted operation.
		const raw = this.#manager.port.liveness
			? await this.#manager.port.liveness({ sessionId, repo: this.#manager.repo })
			: undefined;
		this.#recordTurnHostIncarnation(turn.opRef, raw?.hostIncarnation);
		if (turn.state === "bound" && status.status.status === "unknown") {
			if (await this.#escalateUnresolvedHold(turn, undefined)) return;
			this.#logRecoveryHoldOnce(turn, "operation_state_unknown");
			return;
		}
		const recordedYield =
			status.status.status === "terminal_ok" &&
			status.status.outcome?.reason === "end_turn" &&
			status.status.receiptState === "missing" &&
			this.#yieldRecorded(sessionId, turn.epoch, turn.opRef);
		const authorityShifted =
			first.failed ||
			second.failed ||
			status.operationRef !== turn.opRef ||
			!sameRecoveryAuthority(first.session, second.session);
		const session = second.session;

		// Raw liveness remains independent evidence when inspect did not return
		// a normalizable record; a normalized locator also checks workspace identity.
		const rawLive = raw?.live;
		const knownById = rawLive !== undefined && raw?.disowned !== true;
		const recoveryInput = {
			session: {
				live: session?.live ?? rawLive ?? false,
				deleted: session?.deleted ?? false,
				...(authorityShifted ? { ambiguous: true } : {}),
				savedAuthorityValid:
					(session !== undefined &&
						session.sessionId === sessionId &&
						!session.deleted &&
						session.repo === this.#manager.repo) ||
					(session === undefined && knownById),
				locatorMatches: session?.repo === undefined || session.repo === this.#manager.repo,
				// The instance-scoped op-ref namespace and broker lock leave this actor as
				// the only mutation owner for a persona origin.
				duplicateOwner: false,
			},
			operation: {
				status: status.status.status,
				...(status.status.receiptState ? { receiptState: status.status.receiptState } : {}),
				// A recorded yield ended without a receipt by design, so its terminal
				// status is decidable: settle it instead of holding the trigger (#993).
				supervisorState: recordedYield ? "completed" : projectOpState(status.status),
			},
			lane: {
				// Persona side effects are durable ledger deliveries keyed by tail event;
				// replay is idempotent, so completed operation evidence is safe to observe.
				sideEffectsVerified: true,
				// This actor owns one origin key; no independent worktree owner exists.
				ownershipUnchanged: true,
			},
		};
		const decision = decideRecovery(recoveryInput);
		const knownTerminal =
			!authorityShifted &&
			status.operationRef === turn.opRef &&
			(status.status.status === "terminal_ok" || status.status.status === "failed");
		switch (decision.action) {
			case "observe": {
				if (turn.state === "bound")
					this.#manager.database.transaction((tx) => this.#manager.database.inbox.turnAccept(tx, turn.opRef));
				const bound = await this.#adoptRecoveredTurn(turn, sessionId, retired, knownTerminal);
				this.#recordActivity(bound, status);
				await this.#reconcileBound(bound);
				if (!bound.retired && this.#current === bound) await this.#steerPending();
				return;
			}
			case "fresh_turn": {
				if (turn.state === "bound")
					this.#manager.database.transaction((tx) => this.#manager.database.inbox.turnAccept(tx, turn.opRef));
				const bound = await this.#adoptRecoveredTurn(turn, sessionId, retired, knownTerminal);
				// Recovered failures use the same exact evidence and reset-next cap.
				// The original trigger is completed, never dispatched again.
				await this.#reconcileBound(bound);
				return;
			}
			case "session_resume": {
				try {
					await this.#manager.port.resume({
						sessionId,
						repo: this.#manager.repo,
						originKey: this.originKey,
						epoch: turn.epoch,
					});
					await this.#recoverTurn(turn);
				} catch (error) {
					const afterResumeFailure = decideRecovery({
						...recoveryInput,
						lane: { ...recoveryInput.lane, resumeImpossible: true },
					});
					if (afterResumeFailure.action === "recreate") await this.#recreateAfterResumeFailure(turn, retired);
					else
						this.#manager.log(
							`recovery_hold origin=${this.originKey} epoch=${turn.epoch} opRef=${turn.opRef} reason=session_resume_failed detail=${safeDiagnostic(error)}`,
							"warn",
						);
				}
				return;
			}
			case "recreate":
				await this.#recreateAfterResumeFailure(turn, retired);
				return;
			case "operator_hold": {
				// Unknown status and an empty queue do not authenticate non-admission.
				// Also escalate terminal_uncertain and ambiguous authority holds after unresolvedHoldMs (#772).
				if (
					await this.#escalateUnresolvedHold(turn, undefined, { holdKind: decision.holdKind, recoveryReport: status })
				)
					return;
				this.#recordProducerEvidence(turn.opRef, status);
				this.#logRecoveryHoldOnce(turn, decision.reason);
				return;
			}
		}
	}

	/**
	 * Recovery scans run every minute; an unchanged hold is logged once per
	 * (op-ref, reason) and again only when its reason changes (#705).
	 */
	/** Logs a hold once per reason; alternating reasons log once each per op-ref (#772, #705). */
	#logRecoveryHoldOnce(turn: InboundTurn, reason: string, extra?: string): void {
		const key = `${turn.opRef}:${reason}`;
		if (this.#loggedRecoveryHolds.has(key)) return;
		this.#loggedRecoveryHolds.add(key);
		this.#manager.log(
			`recovery_hold origin=${this.originKey} epoch=${turn.epoch} opRef=${turn.opRef} reason=${reason}${extra ? ` ${extra}` : ""}`,
			"warn",
		);
	}

	async #adoptRecoveredTurn(
		turn: InboundTurn,
		sessionId: string,
		retired: boolean,
		knownTerminal: boolean,
	): Promise<BoundTurn> {
		const trigger = this.#manager.database.inbox.turnRow(turn.opRef);
		if (!trigger) throw new Error(`turn ${turn.opRef} disappeared during recovery`);
		if (this.#quarantinedTurn(turn.opRef)) throw new Error("broker_authority_quarantined");
		const lifecycle = await this.#manager.startTurn({
			originKey: this.originKey,
			epoch: turn.epoch,
			sessionId,
			turn,
			trigger,
			// A locally rejected, unfenced prompt never acquired a send-context claim.
			// Settle its trigger without selecting or consuming other unread context.
			sentContextIds:
				localPreflightRejection(this.#manager.database, turn.opRef) &&
				!this.#manager.database.inbox.sendAttempted(turn.opRef)
					? [editedOriginalId(trigger.message_id) ?? trigger.message_id]
					: this.#manager.database.inbox.sentContextIds(turn.opRef),
		});
		let tail: TailHandle | undefined;
		let detached = false;
		try {
			// A recovered turn was submitted by a connection this process no longer
			// holds, so the host will not stream its content here. The relay is
			// opened for commands (status, steer) and for the stall alarm only;
			// terminal settlement reads status and the original result.
			if (!knownTerminal) tail = await this.#attachTail(sessionId, turn.epoch, retired);
		} catch (error) {
			if (!retired || !(error instanceof TailCapacityError)) throw error;
			detached = true;
			this.#manager.log(
				`retired_hold originKey=${this.originKey} epoch=${turn.epoch} opRef=${turn.opRef} reason=tail_capacity`,
				"warn",
			);
		}
		const dispatchedAtMs = this.#dispatchFloorMs(turn.opRef);
		const providerRetryAttempt = providerTransportRetryAttempt(
			this.#manager.database,
			this.originKey,
			turn.epoch,
			turn.triggerMessageId,
		);
		const bound: BoundTurn = {
			originKey: this.originKey,
			epoch: turn.epoch,
			sessionId,
			brokerGeneration: this.#manager.brokerGeneration,
			turn,
			...(tail ? { tail } : {}),
			lifecycle,
			humanSteerTexts: new Map(),
			seenUserEventIds: new Set(),
			retired,
			detached,
			tailTerminalObserved: false,
			replyVisible: false,
			...(this.#manager.database.core.metaGet(heldOutputKey(turn.opRef)) === undefined
				? {}
				: { lastAssistantHeld: true }),
			hadToolActivity: true,
			permissionRequestObserved: false,
			agentErrorRetryScheduled: false,
			answerWanted: this.#manager.database.core.metaGet(escalatedHoldKey(turn.opRef)) !== undefined,
			tailEvidenceUnavailable: true,
			statusTerminalHolds: 0,
			statusRechecks: 0,
			statusRecheckAfterStall: false,
			terminalTextMisses: 0,
			stallStartedAtMs: undefined,
			providerRetryAttempt,
			...(dispatchedAtMs === undefined ? {} : { dispatchedAtMs }),
		};
		// Restore the durable producer fence before any recovery drain can consume
		// the hold; unknown or mismatched status cannot clear an active fence.
		const persistedFence = this.#manager.database.core.metaGet(holdRequiresExitKey(turn.opRef));
		if (persistedFence === "active") bound.activeUntilTerminal = true;
		else if (persistedFence === "terminal") bound.activeUntilTerminal = false;
		else if (
			trigger.turn_state === "accepted" ||
			(trigger.turn_state === "bound" &&
				this.#manager.database.core.metaGet(holdActivityProvenanceKey(turn.opRef)) === undefined)
		) {
			// Legacy recovery could persist turn_state=bound or accepted after
			// observing a nonterminal producer status without recording a fence.
			// Conservatively restore the active fence; only a matching terminal
			// report clears it.
			bound.activeUntilTerminal = true;
			this.#manager.database.core.metaSet(holdRequiresExitKey(turn.opRef), "active");
		}
		// Both ordinary active recovery and detached adoption can restore legacy holds.
		if (bound.answerWanted) {
			const key = retiredHoldFirstSeenKey(turn.opRef);
			this.#manager.database.transaction(() => {
				const core = this.#manager.database.core;
				if (core.metaGet(key) === undefined) core.metaSet(key, String(this.#manager.now()));
			});
		}
		tail?.beginTurn(turn.opRef);
		tail?.setTurnRunning(true);
		if (retired) {
			this.#retired.set(retiredKey(bound), bound);
			if (detached) this.#scheduleRetiredReattach(bound);
		} else {
			this.#fenceObserverDiscovery();
			this.#current = bound;
			this.#turnSerial++;
			this.#state = "turn-running";
		}
		return bound;
	}

	async #recreateAfterResumeFailure(turn: InboundTurn, retired: boolean): Promise<void> {
		const reason = retired ? "resume_impossible" : "tail_terminal_evidence_unavailable";
		this.#manager.log(
			`recovery_hold origin=${this.originKey} epoch=${turn.epoch} opRef=${turn.opRef} reason=${reason}`,
			"warn",
		);
		if (retired)
			this.#manager.log(
				`retired_hold originKey=${this.originKey} epoch=${turn.epoch} opRef=${turn.opRef} reason=resume_impossible`,
				"warn",
			);
	}

	/** A refused steer waits for terminal evidence; it never authorizes replacement. */
	async #recoverFromSteerFailure(current: BoundTurn): Promise<void> {
		if (this.#quarantinedTurn(current.turn.opRef)) return;
		await this.#reconcileBound(current);
	}

	readonly #holdSweeps = new Map<string, number>();
	/** Logged recovery hold reasons to dedupe alternating reasons; keyed by "opRef:reason" (#772). */
	readonly #loggedRecoveryHolds = new Set<string>();
	/** Dead retired holds whose window closed while their producer process was still present, logged once. */
	readonly #producerPresentLogged = new Set<string>();

	/** Liveness of a binding from the raw broker envelope; the normalized inspect where the port has no raw read. */
	async #bindingState(sessionId: string): Promise<{
		readonly live: boolean | undefined;
		readonly deleted?: boolean;
		readonly workspace?: string;
		readonly disowned?: boolean;
		readonly hostIncarnation?: string;
		readonly activity?: { readonly state: string; readonly at: number };
	}> {
		const port = this.#manager.port;
		if (port.liveness) {
			try {
				return await port.liveness({ sessionId, repo: this.#manager.repo });
			} catch (error) {
				if (error instanceof BrokerAuthorityError) throw error;
				return { live: undefined };
			}
		}
		const { session } = await this.#inspectForRecovery(sessionId);
		return session === undefined
			? { live: undefined }
			: { live: session.live, deleted: session.deleted, workspace: session.repo };
	}

	#recordTurnHostIncarnation(opRef: string, hostIncarnation: string | undefined): void {
		if (hostIncarnation === undefined || !/^[A-Za-z0-9:._-]{1,128}$/.test(hostIncarnation)) return;
		const key = turnHostIncarnationKey(opRef);
		const core = this.#manager.database.core;
		if (core.metaGet(key) !== undefined) return;
		core.metaSet(key, hostIncarnation);
	}

	/**
	 * A durable broker exit receipt for this exact session host incarnation. The
	 * receipt's session and host incarnation must both match the held turn; a
	 * broker restart, negative heartbeat or receipt for another incarnation is
	 * not proof of producer exit. Matching identifies the receipt to acknowledge
	 * only after the bounded hold and current-host evidence authorize escalation.
	 */
	async #sessionExitProof(turn: InboundTurn, sessionId: string): Promise<SessionExitReceipt | undefined> {
		const port = this.#manager.port;
		if (!port.exitReceipt) return undefined;
		const database = this.#manager.database;
		const key = turnHostIncarnationKey(turn.opRef);
		const stored = database.core.metaGet(key);
		try {
			const receipt = await port.exitReceipt({
				sessionId,
				repo: this.#manager.repo,
				...(stored === undefined ? {} : { hostIncarnation: stored }),
			});
			if (!receipt || receipt.sessionId !== sessionId) return undefined;
			let expected = stored;
			if (expected === undefined) {
				const host = await this.#bindingState(sessionId);
				expected = host.hostIncarnation;
				if (expected !== undefined) this.#recordTurnHostIncarnation(turn.opRef, expected);
			}
			if (expected === undefined || receipt.hostIncarnation !== expected) return undefined;
			return receipt;
		} catch (error) {
			if (error instanceof BrokerAuthorityError) throw error;
			return undefined;
		}
	}

	async #acknowledgeSessionExit(opRef: string, receipt: SessionExitReceipt): Promise<void> {
		await this.#acknowledgePendingExitReceipt(opRef, {
			sessionId: receipt.sessionId,
			receiptId: receipt.receiptId,
		});
	}

	/** Retries durable acknowledgements left by settled or requeued turns. */
	async #retryPendingExitReceiptAcks(): Promise<void> {
		const database = this.#manager.database;
		for (const key of database.core.metaKeysInRange(
			PENDING_EXIT_RECEIPT_ACK_PREFIX,
			`${PENDING_EXIT_RECEIPT_ACK_PREFIX}\uffff`,
		)) {
			if (this.#stopped || this.#manager.stopped) return;
			const opRef = key.slice(PENDING_EXIT_RECEIPT_ACK_PREFIX.length);
			const pending = parsePendingExitReceiptAck(database.core.metaGet(key));
			if (!pending) continue;
			const owner = pending.originKey ?? database.inbox.turnRow(opRef)?.origin_key;
			if (owner !== this.originKey) continue;
			if (this.#current?.turn.opRef === opRef) continue;
			if ([...this.#retired.values()].some((bound) => bound.turn.opRef === opRef)) continue;
			await this.#acknowledgePendingExitReceipt(opRef, pending);
		}
	}

	async #retryPendingExitReceiptAck(turn: InboundTurn): Promise<void> {
		const pending = parsePendingExitReceiptAck(
			this.#manager.database.core.metaGet(pendingExitReceiptAckKey(turn.opRef)),
		);
		if (!pending) return;
		await this.#acknowledgePendingExitReceipt(turn.opRef, pending);
	}

	#retirePendingExitReceiptAck(opRef: string, pending: PendingExitReceiptAck, reason: string): void {
		this.#clearPendingExitReceiptAck(opRef, pending.receiptId);
		this.#manager.log(
			`session_exit_receipt_ack_retired origin=${this.originKey} session=${pending.sessionId} receipt=${pending.receiptId} reason=${reason}`,
			"warn",
		);
	}

	async #acknowledgePendingExitReceipt(opRef: string, pending: PendingExitReceiptAck): Promise<void> {
		const database = this.#manager.database;
		// A quarantine cutover retires every session it resets. The broker cannot
		// acknowledge an old-authority session under the new authority, so retire
		// its stale marker without recording a false acknowledgement.
		if (database.bindings.isRetiredSession(pending.sessionId)) {
			this.#retirePendingExitReceiptAck(opRef, pending, "cutover_retired_session");
			return;
		}
		const port = this.#manager.port;
		// No port support means no confirmed acknowledgement; keep the marker so a
		// later capable runtime can retry it.
		if (!port.acknowledgeExitReceipt) return;
		try {
			const acknowledged = await port.acknowledgeExitReceipt({
				sessionId: pending.sessionId,
				repo: this.#manager.repo,
				receiptId: pending.receiptId,
			});
			if (acknowledged) this.#clearPendingExitReceiptAck(opRef, pending.receiptId);
		} catch (error) {
			if (error instanceof BrokerAuthorityError) {
				// Isolation per marker: an unowned session cannot be acknowledged under
				// the current authority, and must not abort its origin's reconciliation.
				if (error.code === "unowned_session") {
					this.#retirePendingExitReceiptAck(opRef, pending, "unowned_session");
					return;
				}
				throw error;
			}
			this.#manager.log(
				`session_exit_receipt_ack_failed origin=${this.originKey} session=${pending.sessionId} receipt=${pending.receiptId} detail=${safeDiagnostic(error)}`,
				"warn",
			);
		}
	}

	#clearPendingExitReceiptAck(opRef: string, receiptId: string): void {
		const database = this.#manager.database;
		const key = pendingExitReceiptAckKey(opRef);
		if (parsePendingExitReceiptAck(database.core.metaGet(key))?.receiptId !== receiptId) return;
		database.core.metaDelete(key);
	}

	async #inspectForRecovery(
		sessionId: string,
	): Promise<{ readonly session: BrokerSession | undefined; readonly failed: boolean }> {
		try {
			return { session: await this.#manager.port.inspect({ sessionId, repo: this.#manager.repo }), failed: false };
		} catch {
			return { session: undefined, failed: true };
		}
	}

	async #statusForRecovery(sessionId: string, opRef: string): Promise<StatusReport> {
		try {
			return await this.#manager.port.status({ sessionId, repo: this.#manager.repo, opRef });
		} catch {
			// Endpoint loss is unknown operation state, not producer-exit evidence.
			return {
				operationRef: opRef,
				status: { status: "unknown" },
				summaryCompleted: false,
			};
		}
	}

	/**
	 * Local half of a broker replacement: closes the observer and every relay of
	 * an older generation and marks those turns detached. It spawns no CLI child
	 * and never waits for the sweep slot. `bound.brokerGeneration` is left as is:
	 * it changes only on reattach, and the settlement gates rely on that.
	 */
	async fenceBrokerGeneration(generation: number): Promise<void> {
		await this.#closeObserver("broker_generation");
		this.#recoveryScanned = false;
		for (const bound of [this.#current, ...this.#retired.values()]) {
			if (!bound || bound.brokerGeneration === generation) continue;
			await bound.tail?.close();
			if (this.#stopped || this.#manager.stopped) return;
			bound.detached = true;
			// Lifecycle buffered from the fenced tail belongs to a broker that is gone.
			bound.earlyAgentRunLifecycle = undefined;
			this.#manager.log(
				`broker_generation_fenced originKey=${this.originKey} epoch=${bound.epoch} oldGeneration=${bound.brokerGeneration} generation=${generation}`,
				"warn",
			);
		}
	}

	/** Status reconciliation of the turns a broker replacement fenced and nothing has reattached yet. */
	async reconcileFenced(generation: number): Promise<void> {
		for (const bound of [this.#current, ...this.#retired.values()]) {
			if (!bound || bound.brokerGeneration === generation || !bound.detached) continue;
			if (this.#stopped || this.#manager.stopped) return;
			await this.#reconcileBound(bound);
		}
	}

	async stop(): Promise<void> {
		this.#stopped = true;
		this.#manager.releaseHostAdmission(this, false);
		// Stop is called outside the mailbox: wait for admitted work, never enqueue
		// a shutdown task that would await its own queue entry.
		await this.#queue;
		await this.#closeObserver("shutdown");
		for (const timer of this.#retiredReattachTimers.values()) this.#manager.cancel(timer);
		this.#retiredReattachTimers.clear();
		for (const timer of this.#graceTimers) this.#manager.cancel(timer);
		this.#graceTimers.clear();
		this.#dispatchRetry = undefined;
		this.#turnFailureBreakerRetry = undefined;
		if (this.#current) this.#flushStaleOutput(this.#current, "shutdown");
		for (const retired of this.#retired.values()) this.#flushStaleOutput(retired, "shutdown");
		await Promise.all([
			...(this.#current?.tail ? [this.#current.tail.close()] : []),
			...[...this.#retired.values()].flatMap((bound) => (bound.tail ? [bound.tail.close()] : [])),
		]);
	}

	/** Shutdown reconciliation covers the current turn AND retired holds; both stay durable if unresolved. */
	async drain(): Promise<boolean> {
		if (this.#current) await this.#reconcileBound(this.#current);
		for (const retired of [...this.#retired.values()]) await this.#reconcileBound(retired);
		return this.#current !== undefined || this.#retired.size > 0;
	}

	async logShutdownHold(): Promise<void> {
		if (this.#current)
			this.#manager.log(
				`shutdown_hold origin=${this.originKey} epoch=${this.#current.epoch} opRef=${this.#current.turn.opRef}`,
				"warn",
			);
	}

	/**
	 * Sends the oldest pending row as the next turn, immediately. A dispatch
	 * that cannot even bind a session is retried with exponential backoff
	 * (bounded by DISPATCH_FAILURE_RETRY_MAX_MS, never abandoned); while a retry
	 * is armed, new admissions wait for it instead of hammering the broker. The
	 * row stays pending throughout and is never expired.
	 */
	/**
	 * A bound trigger failed after `bindTurn` but before `port.send` journaled a
	 * `turn.prompt` intent, so no prompt can have landed. Leaving it bound would
	 * fence the origin forever (recovery only proves state for issued prompts), so
	 * it always returns to pending. Positive proof that the session is gone
	 * rotates the epoch and rebinds inline; any other failure (a transient
	 * broker_unavailable, a queue timeout) keeps the session and retries with
	 * backoff, because a generic failure is no authority to replace it.
	 */
	async #requeuePreSend(
		stage: "start_turn" | "attach" | "prepare_context",
		sessionId: string,
		epoch: number,
		opRef: string,
		error: unknown,
	): Promise<void> {
		// A compaction left unresolved past the bound, or one that repeatedly
		// succeeds without reducing context, moves the origin to a fresh session:
		// the turn was never sent into it, so it goes there, and the old host and
		// its stuck controls are ended.
		const escalatedUnresolved = error instanceof CompactionUnresolvedError && error.escalate ? error : undefined;
		const escalatedNoop = error instanceof CompactionNoopError && error.escalate ? error : undefined;
		const escalate = escalatedUnresolved !== undefined || escalatedNoop !== undefined;
		const attempts = escalatedUnresolved?.attempts ?? escalatedNoop?.attempts ?? 0;
		const sessionGone = escalate || (await this.#sessionProvablyGone(sessionId, error));
		// Read before the requeue, which unlinks the trigger from its op-ref.
		const triggerId = escalatedUnresolved ? this.#manager.database.inbox.turnRow(opRef)?.message_id : undefined;
		const { attempt, nextEpoch } = this.#manager.database.transaction((tx) => {
			if (escalate) {
				this.#manager.database.core.metaDelete(unresolvedCompactionKey(this.originKey));
				this.#manager.database.core.metaDelete(compactionEffectKey(this.originKey));
				if (triggerId !== undefined)
					this.#manager.database.core.metaSet(compactionNoticeKey(this.originKey, opRef), triggerId);
			}
			return {
				attempt: retryInboundTurn(this.#manager.database, tx, opRef, { provenance: "other" }),
				nextEpoch: sessionGone ? this.#manager.database.bindings.rotateEpoch(tx, this.originKey) : undefined,
			};
		});
		if (escalate) {
			this.#manager.log(
				`persona_compaction_escalated origin=${this.originKey} epoch=${epoch} nextEpoch=${nextEpoch} opRef=${opRef} session=${sessionId} attempts=${attempts}${escalatedNoop ? " reason=noop" : ""} action=fresh_session`,
				"warn",
			);
			if (escalatedUnresolved) {
				// The notice goes first: ending the host can take seconds.
				await this.#emitCompactionNotices();
			}
			await this.#terminateRetiredSession(sessionId, escalatedNoop ? "compaction_noop" : "compaction_unresolved");
			await this.#dispatchNext();
			return;
		}
		if (sessionGone) {
			this.#bindFailures += 1;
			const attempts = this.#bindFailures;
			this.#manager.log(
				`send_session_disowned action=inline_rebind stage=${stage} origin=${this.originKey} epoch=${epoch} nextEpoch=${nextEpoch} opRef=${opRef} session=${sessionId} attempt=${attempts} detail=${safeDiagnostic(error)}`,
				"warn",
			);
			await this.#terminateRetiredSession(sessionId, "session_gone");
			if (attempts < MAX_SEND_REBIND_ATTEMPTS) await this.#dispatchNext();
			else {
				this.#scheduleDispatchRetry(
					Math.min(DISPATCH_FAILURE_RETRY_MAX_MS, DISPATCH_FAILURE_RETRY_MS * 2 ** Math.min(attempts - 1, 10)),
				);
				this.#manager.releaseHostAdmission(this);
			}
			return;
		}
		this.#manager.releaseHostAdmission(this);
		this.#preSendFailures += 1;
		const failures = this.#preSendFailures;
		// The attach caller already degraded session-create readiness.
		if (stage !== "attach") this.#manager.recordPreSendFailure(this.originKey, safeDiagnostic(error));
		this.#manager.log(
			`send_pre_send_requeue stage=${stage} origin=${this.originKey} epoch=${epoch} opRef=${opRef} session=${sessionId} attempt=${attempt} failures=${failures} detail=${safeDiagnostic(error)}`,
			"warn",
		);
		this.#scheduleDispatchRetry(
			Math.min(DISPATCH_FAILURE_RETRY_MAX_MS, DISPATCH_FAILURE_RETRY_MS * 2 ** Math.min(failures - 1, 10)),
		);
	}

	/**
	 * `port.send` failed with positive proof the prompt was never admitted (a
	 * durable `busy` refusal), so the trigger returns to pending under a fresh
	 * op-ref. A busy wait that saw no host progress (#687) first ends the wedged
	 * host; the next dispatch then resumes the stored binding on a new host.
	 */
	async #releaseUnadmittedSend(current: BoundTurn, error: unknown, reason: string): Promise<void> {
		const { opRef } = current.turn;
		const attempt = this.#manager.database.transaction((tx) =>
			retryInboundTurn(this.#manager.database, tx, opRef, { provenance: "other" }),
		);
		this.#current = undefined;
		this.#state = "idle";
		try {
			await current.tail?.close();
		} catch (closeError) {
			this.#manager.log(
				`send_pre_send_tail_close_failed origin=${this.originKey} opRef=${opRef} detail=${safeDiagnostic(closeError)}`,
				"warn",
			);
		}
		await this.#notifyReleased(current);
		if (error instanceof SessionBusyStalledError) {
			this.#manager.log(
				`session_busy_stalled origin=${this.originKey} epoch=${current.epoch} session=${current.sessionId} opRef=${opRef} attempt=${attempt} silentMs=${error.silentMs} evidence="${error.evidence}"`,
				"warn",
			);
			if (await this.#endBusyStalledHost(current.sessionId)) {
				await this.#dispatchNext();
				return;
			}
		} else
			this.#manager.log(
				`send_unadmitted_requeue origin=${this.originKey} epoch=${current.epoch} session=${current.sessionId} opRef=${opRef} attempt=${attempt} reason=${reason} detail=${safeDiagnostic(error)}`,
				"warn",
			);
		this.#preSendFailures += 1;
		this.#scheduleDispatchRetry(
			Math.min(DISPATCH_FAILURE_RETRY_MAX_MS, DISPATCH_FAILURE_RETRY_MS * 2 ** Math.min(this.#preSendFailures - 1, 10)),
		);
	}

	/**
	 * Ends a host that refused prompts as busy without progress. No operation of
	 * this origin is admitted on it (the refusal is durable), so there is no
	 * accepted op whose exit must be proven; the stored binding is kept and the
	 * next dispatch takes the `session.resume` branch with history intact.
	 */
	async #endBusyStalledHost(sessionId: string): Promise<boolean> {
		const port = this.#manager.port;
		if (!port.terminateHost) return false;
		let result: TerminateHostOutcome;
		try {
			result = await port.terminateHost({ sessionId, repo: this.#manager.repo });
		} catch (error) {
			if (error instanceof BrokerAuthorityError) throw error;
			this.#manager.log(
				`session_busy_host_terminate_failed origin=${this.originKey} session=${sessionId} detail=${safeDiagnostic(error)}`,
				"error",
			);
			return false;
		}
		const ended = result.outcome === "terminated" || result.outcome === "already_gone";
		this.#manager.log(
			`session_busy_host_terminated origin=${this.originKey} session=${sessionId} outcome=${result.outcome}${
				"pid" in result ? ` pid=${result.pid}` : ""
			}${result.outcome === "refused" ? ` detail=${result.reason}` : ""}`,
			ended ? "warn" : "error",
		);
		if (!ended) {
			if (result.outcome === "terminating") {
				this.#hostTerminatingSessionId = sessionId;
				this.#scheduleHostTerminationRecheck(sessionId);
			}
			return false;
		}
		this.#reportOwedOnHostExit(sessionId, "gateway_exit");
		if (this.#observer?.sessionId === sessionId) await this.#closeObserver("host_terminated");
		if (this.#hostSessionId === sessionId) this.#hostSessionId = undefined;
		this.#manager.hostFreed();
		return true;
	}

	async #dispatchNext(): Promise<void> {
		if (
			this.#manager.draining ||
			this.#manager.restartDrainActive ||
			this.#state !== "idle" ||
			this.#current ||
			this.#dispatchRetry
		)
			return;
		if (this.#manager.deferLegacyDiscordRootAdmission(this.originKey)) return;
		this.#cancelDisabledLimitResumes();
		if (this.#modelRefusalPaused) {
			const pending = this.#manager.database.inbox.pendingOldest(this.originKey);
			if (pending) {
				this.#manager.log(
					`persona_dispatch_blocked origin=${this.originKey} message=${pending.message_id} reason=model_not_selected`,
				);
			}
			return;
		}
		let epoch = this.#epoch();
		const unresolved = this.#manager.database.inbox
			.nonterminalTurns(this.originKey)
			.find((turn) => turn.epoch === epoch);
		if (unresolved && localPreflightRejection(this.#manager.database, unresolved.opRef)) {
			await this.#recoverTurn(unresolved);
			return;
		}
		if (
			unresolved &&
			!(
				unresolved.state === "bound" &&
				!this.#quarantinedTurn(unresolved.opRef) &&
				this.#releaseUnadmittedTurn(unresolved, false, "dispatch")
			)
		) {
			// Recovery may hold without adopting an actor-local current turn. Its
			// durable ownership still fences new admission and session mutation,
			// but only up to the unresolved-hold bound (#686).
			if (await this.#escalateUnresolvedHold(unresolved, undefined)) {
				await this.#dispatchNext();
				return;
			}
			this.#manager.log(
				`recovery_hold origin=${this.originKey} epoch=${epoch} opRef=${unresolved.opRef} reason=nonterminal_turn_owns_epoch`,
				"warn",
			);
			return;
		}
		await this.#resolveStaleHolds();
		// Before choosing the trigger: a due resume may be queued ahead of the new message.
		if (this.#manager.database.inbox.pendingPlatform(this.originKey).some(isHumanSteer))
			this.#cancelLimitResume("new_message");
		let trigger = this.#manager.database.inbox.pendingOldest(this.originKey);
		if (!trigger) return;
		if (trigger.source === "lane_report") {
			// A legacy lane report may be reclassified before it is rendered into
			// the turn prompt; cancellation removes it and advances the queue.
			this.#manager.database.reconcileLaneReportSources();
			const refreshed = this.#manager.database.inbox.pendingOldest(this.originKey);
			if (!refreshed) return;
			trigger = refreshed;
		}
		const scheduledLimitResume = trigger.source === "lane_report" && limitResumeAttempt(trigger.message_id) > 0;
		let cancelledResumeIds: readonly string[] = [];
		const breakerUntil = this.#turnFailureBreakerUntilMs;
		if (breakerUntil !== undefined) {
			const remaining = breakerUntil - this.#manager.now();
			if (remaining > 0) {
				const retry = this.#scheduleDispatchRetry(remaining);
				if (retry !== undefined) this.#turnFailureBreakerRetry = retry;
				return;
			}
		}
		const recoveredLegacyAttempts = recoverLegacySubmissionRetry(
			this.#manager.database,
			this.originKey,
			trigger.message_id,
			this.#manager.now(),
		);
		if (recoveredLegacyAttempts !== undefined)
			this.#manager.log(
				`submission_retry_recovered origin=${this.originKey} epoch=${epoch} message=${trigger.message_id} attempts=${recoveredLegacyAttempts}`,
				"warn",
			);
		recoverLegacyFreshTurnAttemptTotal(this.#manager.database, this.originKey, trigger.message_id);
		const pendingSubmissionRetry = this.#pendingSubmissionRetryTiming(trigger.message_id);
		if (pendingSubmissionRetry !== undefined) {
			const now = this.#manager.now();
			if (pendingSubmissionRetry.deadlineAtMs !== undefined && now < pendingSubmissionRetry.deadlineAtMs) {
				const nextAt = pendingSubmissionRetry.nextEligibleAtMs ?? now;
				const delayMs = Math.max(0, Math.min(nextAt - now, pendingSubmissionRetry.deadlineAtMs - now));
				if (delayMs > 0) {
					this.#scheduleDispatchRetry(delayMs);
					return;
				}
			}
		}
		if (this.#hostTerminatingSessionId !== undefined) {
			await this.#holdForHostCapacity(trigger, epoch, this.#manager.liveHostCount());
			return;
		}
		if (!this.hostLive) {
			const admission = await this.#manager.admitHost(this);
			if (!admission.admitted) {
				await this.#holdForHostCapacity(trigger, epoch, admission.live);
				return;
			}
		}
		let binding: SessionBinding;
		// Outside the bind retry: the stored binding's liveness probe throws only
		// on lost broker authority, which fails closed as on the attach-failure probe.
		const stored = await this.#reuseStoredBinding(epoch);
		if (stored) {
			try {
				await this.#requireSessionPrincipal(stored);
			} catch (error) {
				if (error instanceof BrokerAuthorityError) throw error;
				try {
					await this.#noteBindFailure(trigger, epoch, error);
				} finally {
					this.#manager.releaseHostAdmission(this);
				}
				return;
			}
		}
		try {
			binding = stored ?? (await this.#bindSession(epoch));
			this.#clearBindWedgeProbe();
			this.#hostHeldSince = undefined;
			this.#touchHost(binding.sessionId);
		} catch (error) {
			try {
				await this.#noteBindFailure(trigger, epoch, error);
			} finally {
				this.#manager.releaseHostAdmission(this);
			}
			return;
		}
		// bind may replace a stored session and rotate the durable epoch. Adopt
		// the effective binding epoch before deriving the operation identity or
		// persisting/starting the turn, or recovery later retires this turn.
		if (binding.epoch !== epoch) {
			this.#manager.log(
				`persona_dispatch_epoch_adopted origin=${this.originKey} epoch=${epoch} effectiveEpoch=${binding.epoch} session=${binding.sessionId} message=${trigger.message_id}`,
			);
			epoch = binding.epoch;
		}
		const turnAttempt = freshTurnAttempt(this.#manager.database, this.originKey, epoch, trigger.message_id);
		const providerRetryAttempt = providerTransportRetryAttempt(
			this.#manager.database,
			this.originKey,
			epoch,
			trigger.message_id,
		);
		const opRef = personaTurnOpRef(this.#manager.instanceId, this.originKey, epoch, trigger.message_id, turnAttempt);
		// A live host may already be running an autonomous run when recovery's
		// global snapshot is still pending. Observe it before dispatch takes the
		// origin's mailbox forward, or its end event would reach the current tail
		// with no observer and the current-turn guard would hide the later probe.
		// Dispatch is interactive work: keep this probe in the current scope
		// (usually outside sweep) instead of queueing behind a sweep read slot.
		if (
			stored &&
			this.#observerDiscoveryPending &&
			!this.#current &&
			(!this.#observer || this.#observer.discovery === true)
		) {
			const settled = await this.recoverObserver();
			if (settled) this.clearObserverDiscoveryPending();
		}
		// Persist the host incarnation observed before dispatch atomically with its
		// bound row and before the send can reach it. The broker does not fence prompt
		// delivery to this incarnation, so it is not proof of the producer: it only
		// lets a matching durable exit receipt stay matchable for acknowledgement if
		// the host's registry row is gone after the bounded hold escalates. Read after
		// the principal requirement so a relaunch names the host live at bind time,
		// never the closed incarnation. Writing inside the bind transaction leaves no
		// orphan row if the bind fails or the process is interrupted before the turn
		// is bound.
		const hostIncarnation = (await this.#bindingState(binding.sessionId)).hostIncarnation;
		let bound: InboundMessageRow;
		try {
			bound = this.#manager.database.transaction((tx) => {
				const row = this.#manager.database.inbox.bindTurn(tx, {
					messageId: trigger.message_id,
					originKey: this.originKey,
					epoch,
					opRef,
					sessionId: binding.sessionId,
				});
				this.#recordTurnHostIncarnation(opRef, hostIncarnation);
				this.#manager.database.core.metaSet(holdActivityProvenanceKey(opRef), "1");
				return row;
			});
		} catch (error) {
			this.#manager.releaseHostAdmission(this);
			throw error;
		}
		const turn: InboundTurn = {
			originKey: this.originKey,
			epoch,
			state: "bound",
			opRef,
			sessionId: binding.sessionId,
			triggerMessageId: trigger.message_id,
		};
		let lifecycle: PersonaTurnLifecycle;
		try {
			lifecycle = await this.#manager.startTurn({
				originKey: this.originKey,
				epoch,
				sessionId: binding.sessionId,
				turn,
				trigger: bound,
			});
		} catch (error) {
			await this.#requeuePreSend("start_turn", binding.sessionId, epoch, opRef, error);
			return;
		}
		let tail: TailHandle;
		try {
			tail = await this.#attachTail(binding.sessionId, epoch, false);
		} catch (error) {
			await this.#releaseLifecycle(lifecycle, {
				originKey: this.originKey,
				epoch,
				sessionId: binding.sessionId,
				turn,
			});
			this.#manager.recordSessionCreateFailure(this.originKey, "session_attach_failed", safeDiagnostic(error));
			await this.#requeuePreSend("attach", binding.sessionId, epoch, opRef, error);
			return;
		}
		// Before the turn starts: the stall clock is not running yet and the
		// actor queue holds every steer and later send until the context is ready.
		let context: PreparedContext;
		const checkpointKey = `bootstrap-context:${this.originKey}`;
		const scope = `${epoch}:${binding.sessionId}:`;
		let resend = false;
		let pendingUnknownUsage = false;
		try {
			context = await this.#prepareContext(binding.sessionId, epoch, opRef, tail);
			// Keep the unresolved fence until the resend intent is durable. A
			// crash before this handoff still recovers via the below-line read.
			const core = this.#manager.database.core;
			if (lifecycle.rebuildSessionBootstrap || lifecycle.sessionBootstrap) {
				const saved = core.metaGet(checkpointKey);
				const baseline = saved?.startsWith(scope) ? saved.slice(scope.length) : undefined;
				const pendingUsage = baseline === "pending-usage";
				const missingBaseline =
					baseline === undefined && !lifecycle.sessionBootstrap && lifecycle.rebuildSessionBootstrap !== undefined;
				const numericBaseline =
					baseline !== undefined &&
					baseline !== "pending" &&
					baseline !== "pending-usage" &&
					baseline !== "sent-unknown"
						? Number(baseline)
						: undefined;
				resend =
					context.compacted ||
					baseline === "pending" ||
					pendingUsage ||
					missingBaseline ||
					(numericBaseline !== undefined && context.usage !== undefined && context.usage.percent < numericBaseline);
				pendingUnknownUsage = (context.compacted || pendingUsage || missingBaseline) && context.usage === undefined;
				if (resend) core.metaSet(checkpointKey, `${scope}${pendingUnknownUsage ? "pending-usage" : "pending"}`);
			}
			if (context.compacted) core.metaDelete(unresolvedCompactionKey(this.originKey));
		} catch (error) {
			try {
				await tail.close();
			} catch (closeError) {
				this.#manager.log(
					`send_pre_send_tail_close_failed origin=${this.originKey} opRef=${opRef} detail=${safeDiagnostic(closeError)}`,
					"warn",
				);
			}
			await this.#releaseLifecycle(lifecycle, {
				originKey: this.originKey,
				epoch,
				sessionId: binding.sessionId,
				turn,
			});
			await this.#requeuePreSend("prepare_context", binding.sessionId, epoch, opRef, error);
			return;
		}
		const dispatchedAtMs = this.#dispatchFloorMs(opRef);
		const current: BoundTurn = {
			originKey: this.originKey,
			epoch,
			sessionId: binding.sessionId,
			brokerGeneration: this.#manager.brokerGeneration,
			turn,
			tail,
			lifecycle,
			humanSteerTexts: new Map(),
			seenUserEventIds: new Set(),
			retired: false,
			detached: false,
			tailTerminalObserved: false,
			replyVisible: false,
			hadToolActivity: false,
			permissionRequestObserved: false,
			answerWanted: false,
			tailEvidenceUnavailable: false,
			statusTerminalHolds: 0,
			statusRechecks: 0,
			statusRecheckAfterStall: false,
			terminalTextMisses: 0,
			stallStartedAtMs: undefined,
			providerRetryAttempt,
			agentErrorRetryScheduled: false,
			...(dispatchedAtMs === undefined ? {} : { dispatchedAtMs }),
		};
		this.#fenceObserverDiscovery();
		tail.beginTurn(opRef);
		this.#current = current;
		this.#turnSerial++;
		this.#state = "turn-running";
		this.#manager.releaseHostAdmission(this);
		tail.setTurnRunning(true);
		if (this.#submissionRetryExpired(trigger.message_id)) {
			await this.#settleExpiredSubmissionRetry(current);
			return;
		}
		// Session state, rather than a per-send selector, is authoritative for
		// persona turns. Model selection happens BEFORE send; if it fails, no
		// prompt can have landed, so holding the BOUND row as an ambiguous send
		// would brick the origin. Release it to plain pending and retry with
		// backoff instead.
		const modelKey = selectIdentity(lifecycle.effectiveModel);
		let modelReceipt: { readonly changed: boolean } | undefined;
		let applyingModel = false;
		try {
			if (lifecycle.effectiveModel && this.#appliedModel.get(binding.sessionId) !== modelKey) {
				applyingModel = true;
				modelReceipt = await this.#manager.port.setModel({
					sessionId: binding.sessionId,
					repo: this.#manager.repo,
					selection: lifecycle.effectiveModel,
					relay: tail,
				});
				applyingModel = false;
				// Clear preset failure tracking when model set succeeds
				if (
					typeof lifecycle.effectiveModel === "object" &&
					lifecycle.effectiveModel !== null &&
					"preset" in lifecycle.effectiveModel
				) {
					const preset = lifecycle.effectiveModel.preset;
					this.#manager.database.core.metaDelete(
						localPreflightPresetFailureKey(this.originKey, trigger.message_id, preset),
					);
				}
			} else {
				modelReceipt = undefined;
			}
			if (lifecycle.effectiveModel) this.#appliedModel.set(binding.sessionId, modelKey);
			if (
				lifecycle.effectiveServiceTier &&
				this.#appliedServiceTier.get(binding.sessionId) !== lifecycle.effectiveServiceTier
			) {
				await this.#manager.port.setServiceTier({
					sessionId: binding.sessionId,
					repo: this.#manager.repo,
					tier: lifecycle.effectiveServiceTier,
					relay: tail,
				});
				this.#appliedServiceTier.set(binding.sessionId, lifecycle.effectiveServiceTier);
			}
			this.#preSendFailures = 0;
			this.#manager.log(
				`persona_model origin=${this.originKey} epoch=${epoch} session=${binding.sessionId} effective=${modelKey} changed=${modelReceipt?.changed ?? false} source=turn`,
			);
			if (lifecycle.effectiveServiceTier)
				this.#manager.log(
					`persona_service_tier origin=${this.originKey} epoch=${epoch} session=${binding.sessionId} tier=${lifecycle.effectiveServiceTier} source=turn`,
				);
		} catch (error) {
			if (applyingModel && typeof lifecycle.effectiveModel === "string" && isStructuredModelNotFoundFailure(error)) {
				this.#manager.database.transaction(() => {
					this.#manager.database.core.metaSet(localPreflightModelKey(opRef), lifecycle.effectiveModel as string);
					this.#manager.database.core.metaSet(localPreflightRejectionKey(opRef), MODEL_NOT_FOUND_REJECTION_CODE);
				});
				this.#preSendFailures = 0;
				this.#manager.recordPreSendFailure(this.originKey, safeDiagnostic(error));
				this.#manager.log(
					`persona_model_failed origin=${this.originKey} epoch=${epoch} session=${binding.sessionId} message=${trigger.message_id} terminal=true selection=${modelKey} detail=${safeDiagnostic(error)}`,
					"error",
				);
				await this.#settleLocalPreflightRejection(current, MODEL_NOT_FOUND_REJECTION_CODE);
				return;
			}
			// Preset (model.profile.set) failures: terminate on non-transient errors after bounding attempts.
			if (
				applyingModel &&
				typeof lifecycle.effectiveModel === "object" &&
				lifecycle.effectiveModel !== null &&
				"preset" in lifecycle.effectiveModel &&
				isNonTransientPresetFailure(error)
			) {
				const preset = (lifecycle.effectiveModel as { preset?: string }).preset || "unknown";
				const presetAttempts = incrementPresetFailureAttempts(
					this.#manager.database,
					this.originKey,
					trigger.message_id,
					preset,
				);
				// After MAX_PRESET_FAILURE_ATTEMPTS of identical non-transient failures, terminate.
				if (presetAttempts >= MAX_PRESET_FAILURE_ATTEMPTS) {
					this.#manager.database.transaction(() => {
						this.#manager.database.core.metaSet(localPreflightModelKey(opRef), preset);
						this.#manager.database.core.metaSet(localPreflightRejectionKey(opRef), PRESET_FAILURE_REJECTION_CODE);
						// Clear preset failure tracking when turning terminal
						this.#manager.database.core.metaDelete(
							localPreflightPresetFailureKey(this.originKey, trigger.message_id, preset),
						);
					});
					this.#preSendFailures = 0;
					this.#manager.recordPreSendFailure(this.originKey, safeDiagnostic(error));
					this.#manager.log(
						`persona_model_failed origin=${this.originKey} epoch=${epoch} session=${binding.sessionId} message=${trigger.message_id} terminal=true selection=${modelKey} preset=${preset} attempts=${presetAttempts} detail=${safeDiagnostic(error)}`,
						"error",
					);
					await this.#settleLocalPreflightRejection(current, PRESET_FAILURE_REJECTION_CODE);
					return;
				}
			}
			// The control may have changed the live model before failing; re-verify on the next attempt.
			if (applyingModel) this.#appliedModel.delete(binding.sessionId);
			await tail.close();
			const sessionGone = sdkStatusErrorCode(error) === "session_unavailable";
			const { attempt, nextEpoch } = this.#manager.database.transaction((tx) => {
				const attempt = retryInboundTurn(this.#manager.database, tx, opRef, { provenance: "other" });
				const nextEpoch = sessionGone ? this.#manager.database.bindings.rotateEpoch(tx, this.originKey) : undefined;
				return { attempt, nextEpoch };
			});
			this.#current = undefined;
			this.#state = "idle";
			await this.#notifyReleased(current);
			this.#preSendFailures += 1;
			const failures = this.#preSendFailures;
			this.#manager.recordPreSendFailure(this.originKey, safeDiagnostic(error));
			this.#manager.log(
				`persona_model_failed origin=${this.originKey} epoch=${epoch}${nextEpoch === undefined ? "" : ` nextEpoch=${nextEpoch}`} session=${binding.sessionId} message=${trigger.message_id} attempt=${attempt} failures=${failures} selection=${modelKey} detail=${safeDiagnostic(error)}`,
				"error",
			);
			if (sessionGone) this.#preSendFailures = 0;
			this.#scheduleDispatchRetry(
				sessionGone
					? DISPATCH_FAILURE_RETRY_MS
					: Math.min(DISPATCH_FAILURE_RETRY_MAX_MS, DISPATCH_FAILURE_RETRY_MS * 2 ** Math.min(failures - 1, 10)),
			);
			return;
		}
		const base = this.#preambleForSend(binding.sessionId, epoch, lifecycle, context, resend);
		const preamble = await this.#withRebuiltBootstrap(base, binding.sessionId, epoch, lifecycle);
		const systemPreamble = [preamble.text, lifecycle.agentsMdSection].filter(Boolean).join("\n\n");
		let carriesBootstrap = !!lifecycle.sessionBootstrap || base.text !== preamble.text;
		const expectedRebuild =
			base.contextLoss !== undefined && !lifecycle.sessionBootstrap && !!lifecycle.rebuildSessionBootstrap;
		try {
			const submissionDeadlineAtMs = submissionRetryDeadlineAt(
				this.#manager.database,
				this.originKey,
				trigger.message_id,
			);
			const receipt = await this.#manager.port.send({
				sessionId: binding.sessionId,
				repo: this.#manager.repo,
				text: lifecycle.text,
				...(lifecycle.images ? { images: lifecycle.images } : {}),
				opRef,
				relay: tail,
				busyStallMs: this.#manager.busyStallMs,
				...(submissionDeadlineAtMs === undefined ? {} : { sendDeadlineAtMs: submissionDeadlineAtMs }),
				...(systemPreamble ? { systemPreamble } : {}),
				...(base.text !== preamble.text
					? {
							systemPreambleWithoutRebuild: [base.text, lifecycle.agentsMdSection].filter(Boolean).join("\n\n"),
							onRebuildOmitted: () => {
								carriesBootstrap = false;
							},
						}
					: {}),
				...(lifecycle.sendModelFallback ? { model: lifecycle.sendModelFallback } : {}),
				beforeWrite: () => {
					// The exact frame is already validated; persist intent and context before it can land.
					const contextMessageIds = [...(lifecycle.contextMessageIds ?? [])];
					if (scheduledLimitResume) {
						const outcome = this.#manager.database.transaction((tx) => {
							// Human input committed before this boundary cancels the unsubmitted resume.
							if (this.#manager.database.inbox.pendingPlatform(this.originKey).some(isHumanSteer)) {
								this.#manager.database.inbox.turnRequeue(tx, opRef);
								const ids = this.#manager.database.inbox.discardQueuedLimitResumes(tx, this.originKey);
								for (const messageId of ids)
									clearSubmissionRetryMeta(this.#manager.database, this.originKey, messageId);
								this.#manager.database.core.metaDelete(limitResumeKey(this.originKey));
								return { kind: "human" as const, ids };
							}
							return this.#manager.database.markSendAttempted(tx, opRef, contextMessageIds)
								? { kind: "sent" as const }
								: { kind: "unbound" as const };
						});
						if (outcome.kind === "unbound") throw new SendTurnNoLongerBoundError();
						if (outcome.kind === "human") {
							cancelledResumeIds = outcome.ids;
							throw new ScheduledResumeCancelledError();
						}
						return;
					}
					if (
						!this.#manager.database.transaction((tx) =>
							this.#manager.database.markSendAttempted(tx, opRef, contextMessageIds),
						)
					)
						throw new SendTurnNoLongerBoundError();
				},
				onPayloadTooLarge: () => {
					this.#manager.database.core.metaSet(localPreflightRejectionKey(opRef), PROMPT_TOO_LARGE_CODE);
				},
			});
			tail.correlate(opRef, receipt);
			// An accepted fallback that omitted the rebuilt bootstrap must keep the
			// resend pending and must not consume the refresh retry state.
			const omittedRebuild = expectedRebuild && !carriesBootstrap;
			this.#manager.database.transaction((tx) => {
				if (!this.#manager.database.inbox.turnAccept(tx, opRef)) return;
				if (omittedRebuild) {
					this.#manager.database.core.metaSet(checkpointKey, `${scope}pending`);
					return;
				}
				if (carriesBootstrap) {
					// The provider may still fail before committing a bootstrap-bearing
					// prompt. Keep the pending checkpoint until terminal_ok, then consume
					// it even when usage is unavailable.
					current.bootstrapBaseline = {
						key: checkpointKey,
						value: `${scope}${context.usage !== undefined ? context.usage.percent : "sent-unknown"}`,
					};
				} else if (context.usage !== undefined && !resend && lifecycle.rebuildSessionBootstrap) {
					this.#manager.database.core.metaSet(checkpointKey, `${scope}${context.usage.percent}`);
				}
			});
			this.#manager.recordSessionReady(this.originKey);
			if (preamble.next && !omittedRebuild) this.#personaPreamble.set(binding.sessionId, preamble.next);
			this.#bindFailures = 0;
			this.#bindEpochPoisoned = false;
			this.#clearBindWedgeProbe();
		} catch (error) {
			if (error instanceof ScheduledResumeCancelledError) {
				this.#current = undefined;
				this.#state = "idle";
				await tail.close();
				if (cancelledResumeIds.length > 0) await this.#manager.discardInbound(cancelledResumeIds);
				await this.#notifyReleased(current);
				this.#manager.log(`limit_resume_cancelled origin=${this.originKey} opRef=${opRef} reason=new_message`);
				await this.#dispatchNext();
				return;
			}
			if (error instanceof SendTurnNoLongerBoundError) {
				this.#current = undefined;
				this.#state = "idle";
				await tail.close();
				await this.#notifyReleased(current);
				this.#manager.log(`persona_send_skipped origin=${this.originKey} opRef=${opRef} reason=turn_not_bound`, "warn");
				return;
			}
			if (localPreflightRejection(this.#manager.database, opRef)) {
				await this.#settleLocalPreflightRejection(current, PROMPT_TOO_LARGE_CODE);
				return;
			}
			if (error instanceof ModelNotSelectedError && error.opRef === opRef) {
				const refusal = new GjcRuntimeError(
					"model_not_selected: request was not admitted because no model is selected",
					{
						code: "model_not_selected",
						message: "request was not admitted because no model is selected",
					},
				);
				const attempt = this.#manager.database.transaction((tx) =>
					retryInboundTurn(this.#manager.database, tx, opRef, { provenance: "other" }),
				);
				this.#modelRefusalPaused = true;
				this.#current = undefined;
				this.#state = "idle";
				let cleanupFailure: unknown;
				try {
					await tail.close();
				} catch (closeError) {
					cleanupFailure = closeError;
				}
				try {
					await current.lifecycle.onModelRefusal?.({ ...current, error: refusal });
				} catch (noticeError) {
					cleanupFailure ??= noticeError;
				}
				await this.#notifyReleased(current);
				this.#manager.log(
					`persona_send_refused origin=${this.originKey} epoch=${epoch} session=${binding.sessionId} opRef=${opRef} message=${trigger.message_id} attempt=${attempt} reason=model_not_selected`,
				);
				if (cleanupFailure) throw cleanupFailure;
				return;
			}
			const unadmitted = this.#unadmittedReason(opRef, binding.sessionId);
			if (unadmitted || error instanceof SessionBusyStalledError) {
				await this.#releaseUnadmittedSend(current, error, unadmitted ?? "prompt_busy_refused");
				return;
			}
			// A command failure can occur after broker acceptance. Reconcile its exact
			// durable op-ref; an unknown status is an operator hold that the periodic
			// reconcile keeps sweeping, and it is never resent.
			if ((error instanceof OpRefRejectedError && error.code === CLIENT_REF_CONFLICT_CODE) || isOpRefRejection(error))
				this.#manager.log(
					`recovery_client_ref_conflict origin=${this.originKey} epoch=${epoch} opRef=${opRef}`,
					"error",
				);
			else
				this.#manager.log(
					`persona_send_ambiguous origin=${this.originKey} opRef=${opRef} detail=${safeDiagnostic(error)}`,
					"error",
				);
			await this.#reconcileBound(current);
			return;
		}
		await this.#steerPending();
	}

	/**
	 * The ONE place a recorded steer acceptance is finalized: durable state
	 * (steer done AND its platform message consumed from the unread window, in
	 * one transaction - a crash cannot leave the message unread), then the
	 * lifecycle's ownership release - or, when the turn's lifecycle is gone
	 * (resolved after terminal or after a restart), the manager-level
	 * equivalent - then the external observer. Every path that learns of an
	 * acceptance (live, replay, terminal, stale hold) goes through here.
	 */
	async #finalizeSteerAcceptance(
		row: InboundMessageRow,
		epoch: number,
		opRef: string,
		bound: BoundTurn | undefined,
	): Promise<boolean> {
		const contextMessageId = bound
			? bound.lifecycle.steerContextMessageId?.(row)
			: this.#manager.heldSteerContextMessageId(row);
		const accepted = this.#manager.database.transaction((tx) =>
			this.#manager.database.inbox.steerAccepted(tx, { messageId: row.message_id, epoch, opRef, contextMessageId }),
		);
		if (!accepted) return false;
		if (bound) await bound.lifecycle.onSteerAccepted?.({ ...bound, row });
		else await this.#manager.emitHeldSteerAccepted({ originKey: this.originKey, row, opRef });
		await this.#manager.emitSteer({ originKey: this.originKey, messageId: row.message_id, opRef });
		this.#manager.log(`steer_delivered originKey=${this.originKey} opRef=${opRef} messageId=${row.message_id}`);
		return true;
	}

	/**
	 * Closes a held steer whose turn is over and whose session is gone: done input
	 * of that turn (never re-dispatched) with its platform message consumed from
	 * the unread window in the same transaction, then transient ownership
	 * released - the same shape as an accepted steer, minus the delivery claim.
	 */
	async #abandonHeldSteer(row: InboundMessageRow, opRef: string, bound: BoundTurn | undefined): Promise<void> {
		const contextMessageId = bound
			? bound.lifecycle.steerContextMessageId?.(row)
			: this.#manager.heldSteerContextMessageId(row);
		const closed = this.#manager.database.transaction((tx) =>
			this.#manager.database.inbox.steerAbandoned(tx, row.message_id, opRef, contextMessageId),
		);
		if (!closed) return;
		await this.#manager.emitHeldSteerAccepted({ originKey: this.originKey, row, opRef, abandoned: true });
		this.#manager.log(
			`steer_abandoned origin=${this.originKey} message=${row.message_id} opRef=${opRef} reason=session_gone`,
		);
	}

	/**
	 * A steer held on a turn that has since ended can only be resolved by
	 * replaying its clientRef: the runtime answers with the recorded outcome.
	 * Accepted -> done input of that old turn; refused -> an ordinary pending
	 * row that the dispatch below will send; still torn -> keeps waiting, and
	 * newer rows are NOT blocked behind it.
	 */
	async #resolveStaleHolds(): Promise<void> {
		for (const held of this.#manager.database.inbox.steersHeldAfterTerminal(this.originKey)) {
			const opRef = held.turn_op_ref;
			if (
				this.#manager.database.bindings.isQuarantined("inbound", held.message_id) ||
				(opRef && this.#quarantinedTurn(opRef))
			)
				continue;
			const epoch = held.turn_epoch;
			const sessionId = held.bound_session_id ?? this.#manager.database.inbox.turnRow(opRef ?? "")?.bound_session_id;
			if (!opRef || epoch === null || !sessionId) continue;
			const clientRef = steerClientRef(this.#manager.instanceId, this.originKey, epoch, held.message_id);
			if (this.#manager.port.supportsLiveSteer === false) {
				this.#manager.database.transaction((tx) =>
					this.#manager.database.inbox.steerRefused(tx, held.message_id, opRef),
				);
				continue;
			}
			try {
				await this.#manager.port.steer({
					sessionId,
					repo: this.#manager.repo,
					text: laneSteerText(held, undefined, this.#manager.conversationLocale(this.originKey)),
					clientRef,
					...(held.source === "lane_report" ? { beforeWrite: this.#steerBeforeWrite(held, opRef) } : {}),
				});
				await this.#finalizeSteerAcceptance(held, epoch, opRef, undefined);
			} catch (error) {
				if (error instanceof SteerEffectFencedError) continue;
				if (isDefinitiveSteerRejection(error))
					this.#manager.database.transaction((tx) =>
						this.#manager.database.inbox.steerRefused(tx, held.message_id, opRef),
					);
				else if (await this.#sessionProvablyGone(sessionId, error)) {
					// The turn is over and its session is gone: nothing will ever answer
					// the clientRef replay. Whether the model saw the message is
					// unknowable, so it is closed with that turn, never re-dispatched (a
					// resend could answer it twice). Retrying it every sweep only logged
					// `host hello did not arrive` for an hour after a broker restart.
					await this.#abandonHeldSteer(held, opRef, undefined);
				} else
					this.#manager.log(
						`steer_hold origin=${this.originKey} message=${held.message_id} opRef=${opRef} reason=unresolved_after_terminal detail=${safeDiagnostic(error)}`,
						"warn",
					);
			}
		}
		await this.#retirePendingHosts();
	}

	#recordPendingHostRetire(sessionId: string): void {
		this.#manager.database.core.metaSet(`${pendingHostRetirePrefix(this.originKey)}${sessionId}`, "1");
	}

	#sessionHasHeldSteers(sessionId: string): boolean {
		const database = this.#manager.database;
		for (const held of database.inbox.steersHeldAfterTerminal(this.originKey)) {
			const opRef = held.turn_op_ref;
			const heldSession =
				held.bound_session_id ?? (opRef ? database.inbox.turnRow(opRef)?.bound_session_id : undefined);
			if (heldSession === sessionId) return true;
		}
		return false;
	}

	async #retirePendingHosts(): Promise<void> {
		const database = this.#manager.database;
		const prefix = pendingHostRetirePrefix(this.originKey);
		for (const key of database.core.metaKeysInRange(prefix, `${prefix}\uffff`)) {
			const sessionId = key.slice(prefix.length);
			if (!sessionId) continue;
			if (this.#current?.sessionId === sessionId) continue;
			if (database.bindings.getSessionRecord(this.originKey)?.sessionId === sessionId) continue;
			if ([...this.#retired.values()].some((bound) => bound.sessionId === sessionId)) continue;
			if (this.#sessionHasHeldSteers(sessionId)) continue;
			await this.#terminateRetiredSession(sessionId, "failed_turn_reset");
			database.core.metaDelete(key);
		}
	}

	/**
	 * Positive evidence that a session can no longer run anything: the SDK
	 * reported `session_unavailable`, or the relay failed and the broker's own
	 * liveness reports it not live / disowned. An unanswerable probe is not
	 * evidence.
	 */
	async #sessionProvablyGone(sessionId: string, error: unknown): Promise<boolean> {
		if (error instanceof BrokerAuthorityError) throw error;
		if (sdkStatusErrorCode(error) === "session_unavailable") return true;
		if (!this.#manager.port.liveness) return false;
		try {
			const raw = await this.#manager.port.liveness({ sessionId, repo: this.#manager.repo });
			return raw.live === false || raw.disowned === true;
		} catch (probeError) {
			if (probeError instanceof BrokerAuthorityError) throw probeError;
			return false;
		}
	}

	#bindFailures = 0;
	#preSendFailures = 0;
	/** A terminal_uncertain bind poisons this epoch's idempotency key; retries cannot make that key decidable. */
	#bindEpochPoisoned = false;
	/** Identical bind failures before the broker's own discovery file is judged. */
	#sameDetailBindFailures = 0;
	#lastBindDetail: string | undefined;
	#bindHoldProbed = false;
	#bindWedged = false;
	#lastBindHoldReason: string | undefined;

	#clearBindWedgeProbe(): void {
		this.#sameDetailBindFailures = 0;
		this.#lastBindDetail = undefined;
		this.#bindHoldProbed = false;
		this.#bindWedged = false;
		this.#lastBindHoldReason = undefined;
	}

	/**
	 * A session could not be bound for the next turn (broker down, Router
	 * disowning every candidate). The message is never dropped; the retry backs
	 * off, and once MAX_SEND_REBIND_ATTEMPTS consecutive attempts have failed
	 * the condition is logged as unrecoverable so an operator sees it - retries
	 * continue at the ceiling because the broker may come back.
	 */
	async #noteBindFailure(trigger: InboundMessageRow, epoch: number, error: unknown): Promise<void> {
		this.#bindFailures += 1;
		const attempts = this.#bindFailures;
		const detail = safeDiagnostic(error);
		if (detail.includes("terminal_uncertain")) this.#bindEpochPoisoned = true;
		if (detail === this.#lastBindDetail) this.#sameDetailBindFailures += 1;
		else {
			this.#lastBindDetail = detail;
			this.#sameDetailBindFailures = 1;
			this.#bindHoldProbed = false;
			this.#bindWedged = false;
			this.#lastBindHoldReason = undefined;
		}
		this.#manager.log(
			`persona_bind_failed origin=${this.originKey} epoch=${epoch} message=${trigger.message_id} attempts=${attempts} detail=${detail}`,
			"error",
		);
		this.#manager.recordBindFailure(this.originKey, detail);
		if (attempts === MAX_SEND_REBIND_ATTEMPTS)
			this.#manager.log(
				`persona_send_unrecoverable origin=${this.originKey} message=${trigger.message_id} attempts=${attempts} reason=bind_failed`,
				"error",
			);
		if (this.#sameDetailBindFailures >= BIND_WEDGE_PROBE_STRIKES && !this.#bindHoldProbed) {
			const probe = this.#manager.brokerLiveness;
			if (probe) {
				this.#bindHoldProbed = true;
				let verdict: BrokerLivenessVerdict | undefined;
				try {
					verdict = await probe();
				} catch (probeError) {
					this.#manager.log(
						`persona_bind_liveness_failed origin=${this.originKey} detail=${safeDiagnostic(probeError)}`,
						"error",
					);
				}
				const hold = await describeBindHold(
					verdict,
					detail,
					this.#sameDetailBindFailures,
					this.#manager.brokerAgentDir,
				);
				this.#bindWedged = verdict?.state === "wedged";
				this.#manager.log(
					`persona_bind_hold origin=${this.originKey} epoch=${epoch} message=${trigger.message_id} attempts=${this.#sameDetailBindFailures} reason=${hold.reason} detail=${detail}`,
					"warn",
				);
				if (hold.reason !== this.#lastBindHoldReason) {
					this.#lastBindHoldReason = hold.reason;
					// Render localized notice based on the broker hold reason
					let messageId: string;
					let vars: Record<string, string> = {};
					if (hold.reason === "broker_wedged" && verdict?.state === "wedged") {
						messageId = "turn.held.broker_wedged";
						vars = {
							since: new Date(verdict.heartbeatAt).toISOString(),
							why:
								verdict.reason === "pid_dead"
									? `daemon pid ${verdict.pid} is dead`
									: `daemon pid ${verdict.pid} stopped heartbeating`,
							failures: `${this.#sameDetailBindFailures} consecutive bind failures: ${detail}`,
							exitDetails: hold.brokerExitReason ? ` (broker exit: ${hold.brokerExitReason})` : "",
						};
					} else if (hold.reason === "broker_discovery_absent") {
						messageId = "turn.held.broker_discovery_absent";
						vars = {
							failures: `${this.#sameDetailBindFailures} consecutive bind failures: ${detail}`,
							exitDetails: hold.brokerExitReason ? ` (broker exit: ${hold.brokerExitReason})` : "",
						};
					} else {
						messageId = "turn.held.sdk_unavailable";
						vars = {
							verdict: verdict ? "is live" : "liveness unknown",
							failures: `${this.#sameDetailBindFailures} consecutive bind failures: ${detail}`,
							exitDetails: hold.brokerExitReason ? ` (broker exit: ${hold.brokerExitReason})` : "",
						};
					}
					const notice = this.#manager.renderLocalizedNotice(messageId, vars, trigger);
					await this.#manager.emitBindHold({ originKey: this.originKey, trigger, ...hold, notice, verdict });
				}
			}
		}
		if (this.#bindWedged) {
			// A dead/stale owner cannot be recovered by another poisoned epoch key.
			// Keep the pending trigger held and retry only at the bounded ceiling.
			this.#bindEpochPoisoned = false;
			this.#scheduleDispatchRetry(DISPATCH_FAILURE_RETRY_MAX_MS);
			return;
		}
		if (this.#bindEpochPoisoned && attempts >= MAX_SEND_REBIND_ATTEMPTS) {
			// bind() failed BEFORE inboundBindTurn, so no prompt was sent and no
			// operation belongs to this row. terminal_uncertain is attached to the
			// epoch-scoped session-create idempotency key; retrying that same key
			// forever cannot recover it (live: one channel repeated it 335 times).
			// Advance the epoch to derive a new key while leaving every inbound row
			// pending and intact, then retry with the normal base delay.
			const nextEpoch = this.#manager.database.transaction((tx) =>
				this.#manager.database.bindings.rotateEpoch(tx, this.originKey),
			);
			this.#manager.log(
				`persona_bind_epoch_rotated origin=${this.originKey} epoch=${epoch} nextEpoch=${nextEpoch} message=${trigger.message_id} attempts=${attempts} reason=terminal_uncertain`,
			);
			this.#bindFailures = 0;
			this.#bindEpochPoisoned = false;
			this.#scheduleDispatchRetry(DISPATCH_FAILURE_RETRY_MS);
			return;
		}
		const delay = Math.min(DISPATCH_FAILURE_RETRY_MAX_MS, DISPATCH_FAILURE_RETRY_MS * 2 ** Math.min(attempts - 1, 10));
		this.#scheduleDispatchRetry(delay);
	}

	/**
	 * Records one fully-failed terminal turn for the identical-failure breaker.
	 * The streak survives a breaker probe so a still-broken upstream keeps backing
	 * off; a different failure, any successful turn, or an idle gap well past the
	 * hold resets it.
	 */
	#noteTurnFailure(error: GjcRuntimeError): void {
		const now = this.#manager.now();
		const fingerprint = failureFingerprint(error);
		const previous = this.#turnFailureStreak;
		const breakerUntil = this.#turnFailureBreakerUntilMs;
		const continuing =
			previous !== undefined &&
			previous.fingerprint === fingerprint &&
			(now - previous.lastFailureAtMs <= IDENTICAL_TURN_FAILURE_WINDOW_MS ||
				(breakerUntil !== undefined && now - breakerUntil <= TURN_FAILURE_BREAKER_MAX_MS));
		const consecutive = continuing ? previous.consecutive + 1 : 1;
		this.#turnFailureStreak = { fingerprint, consecutive, lastFailureAtMs: now };
		if (consecutive < IDENTICAL_TURN_FAILURE_THRESHOLD) {
			this.#endTurnFailureBreakerPause();
			return;
		}
		const delayMs = Math.min(
			TURN_FAILURE_BREAKER_MAX_MS,
			TURN_FAILURE_BREAKER_BASE_MS * 2 ** Math.min(consecutive - IDENTICAL_TURN_FAILURE_THRESHOLD, 10),
		);
		this.#turnFailureBreakerUntilMs = now + delayMs;
		this.#manager.log(
			`turn_failure_breaker_open origin=${this.originKey} consecutive=${consecutive} delayMs=${delayMs} code=${error.code ?? "unknown"}`,
			"warn",
		);
	}

	#clearTurnFailureBreaker(): void {
		this.#turnFailureStreak = undefined;
		this.#endTurnFailureBreakerPause();
	}

	/** Ends the breaker pause: cancels its armed retry and resumes any queued work it held. */
	#endTurnFailureBreakerPause(): void {
		this.#turnFailureBreakerUntilMs = undefined;
		if (!this.#turnFailureBreakerRetry) return;
		this.#cancelDispatchRetry(this.#turnFailureBreakerRetry);
		if (this.#stopped || this.#manager.stopped) return;
		void this.enqueue(async () => await this.#dispatchNext()).catch(() => {});
	}

	#cancelDispatchRetry(timer: unknown): void {
		this.#manager.cancel(timer);
		this.#graceTimers.delete(timer);
		if (this.#dispatchRetry === timer) this.#dispatchRetry = undefined;
		if (this.#turnFailureBreakerRetry === timer) this.#turnFailureBreakerRetry = undefined;
	}

	#scheduleDispatchRetry(delayMs: number): unknown {
		if (this.#dispatchRetry) return undefined;
		const timer = this.#manager.schedule(() => {
			this.#graceTimers.delete(timer);
			if (this.#dispatchRetry === timer) this.#dispatchRetry = undefined;
			if (this.#turnFailureBreakerRetry === timer) this.#turnFailureBreakerRetry = undefined;
			if (this.#stopped || this.#manager.stopped) return;
			void this.enqueue(async () => await this.#dispatchNext()).catch(() => {});
		}, delayMs);
		this.#graceTimers.add(timer);
		this.#dispatchRetry = timer;
		return timer;
	}

	/** Schedules a bounded provider-transport retry after confirming the turn is safe to replay. */
	#scheduleAgentErrorRetry(bound: BoundTurn, delayMs: number): void {
		if (bound.agentErrorRetryScheduled) return;
		bound.agentErrorRetryScheduled = true;
		const timer = this.#manager.schedule(() => {
			this.#graceTimers.delete(timer);
			if (this.#stopped || this.#manager.stopped) {
				bound.agentErrorRetryScheduled = false;
				return;
			}
			if (this.#current !== bound) {
				bound.agentErrorRetryScheduled = false;
				return;
			}
			void this.enqueue(async () => {
				bound.agentErrorRetryScheduled = false;
				// A reset may have retired this turn while its timer was queued behind
				// the reset's asynchronous cleanup. Never requeue or clear a replacement.
				if (this.#stopped || this.#manager.stopped || this.#current !== bound || bound.retired) return;
				if (!this.#canRetryProviderTransport(bound)) {
					await this.#reconcileBound(bound);
					return;
				}
				const oldOpRef = bound.turn.opRef;
				try {
					await bound.tail?.close();
					// Increment the provider retry budget independently of other turn requeues.
					const nextProviderRetryAttempt = this.#manager.database.transaction((tx) =>
						retryProviderTransportTurn(this.#manager.database, tx, oldOpRef),
					);
					this.#manager.log(
						`agent_error_retry origin=${this.originKey} epoch=${bound.epoch} oldOpRef=${oldOpRef} attempt=${nextProviderRetryAttempt}/${MAX_AGENT_ERROR_RETRY_ATTEMPTS}`,
						"warn",
					);
					// Clear current turn only after the old tail is closed and the row is requeued.
					this.#current = undefined;
					this.#state = "idle";
					await this.#notifyReleased(bound);
					// Dispatch the turn again with a new opRef
					await this.#dispatchNext();
				} catch (error) {
					this.#manager.log(
						`agent_error_retry_failed origin=${this.originKey} opRef=${oldOpRef} detail=${safeDiagnostic(error)}`,
						"error",
					);
				}
			}).catch(() => {
				bound.agentErrorRetryScheduled = false;
			});
		}, delayMs);
		this.#graceTimers.add(timer);
	}

	#canRetryProviderTransport(bound: BoundTurn): boolean {
		if (
			this.#current !== bound ||
			bound.retired ||
			bound.replyVisible ||
			bound.lastAssistantText !== undefined ||
			bound.hadToolActivity ||
			bound.permissionRequestObserved ||
			bound.openTool ||
			bound.tailEvidenceUnavailable
		)
			return false;
		return !this.#manager.database.inbox.turnRows(bound.turn.opRef).some((row) => row.turn_role === "steer");
	}

	/**
	 * Every message the user sends goes into the live session, immediately.
	 *
	 * A `nonSteerable` flag used to gate this. It was set by seven reconcile
	 * paths that could not decide what happened to the OPERATION - a statement
	 * about completing the turn, never about whether the user may speak. Gating
	 * ingestion on it meant one undecidable turn silenced the conversation: the
	 * rows stayed unbatched, the stale floor deleted them ten minutes later, and
	 * the user's messages were gone without ever reaching the model (live: four
	 * DMs eaten behind an 85-minute wedge, 2026-09-03). A retired turn is still
	 * excluded - it no longer exists to steer into. If the session has in fact
	 * already finished the turn, the steer fails and #recoverFromSteerFailure
	 * turns the row into the next send.
	 */
	async #steerPending(): Promise<void> {
		const current = this.#current;
		if (
			this.#manager.draining ||
			this.#manager.restartDrainActive ||
			this.#modelRefusalPaused ||
			!current ||
			current.retired ||
			current.replyVisible ||
			this.#state !== "turn-running"
		)
			return;
		if (this.#deferredSteerOpRef === current.turn.opRef) return;
		// A transport without live steering (agy per-turn) cannot inject into the
		// running turn: leave follow-ups pending for the next turn instead of
		// issuing a guaranteed refusal and an error log.
		if (this.#manager.port.supportsLiveSteer === false) return;
		// A turn in recovery_hold (operation_state_unknown or past stall threshold)
		// must not absorb new inbound as steers; new inbound must remain pending so it
		// can start a fresh trigger turn. This ensures mentions and other new messages
		// always get a reply, not silently absorbed into a dead op (fix for #405).
		if (this.#holdSweeps.has(current.turn.opRef)) return;
		// Steers whose transport tore before an answer are resolved first, on
		// the same clientRef, before any new row is issued behind them.
		for (const held of this.#manager.database.inbox.steersHeld(current.turn.opRef))
			if (!(await this.#steerRow(current, held))) return;
		for (;;) {
			const row = this.#manager.database.inbox.pendingOldestSteerable(this.originKey);
			if (!row) return;
			if (!(await this.#steerRow(current, row))) return;
		}
	}

	/**
	 * Issues one row into the running turn. Returns false when the loop must
	 * stop: the outcome is still unknown (row held, durably attributed to this
	 * turn) or the session refused and is being recovered.
	 */
	#steerBeforeWrite(row: InboundMessageRow, opRef: string): () => void {
		return () => {
			const allowed = this.#manager.database.transaction((tx) =>
				this.#manager.database.markSteerSendAttempted(tx, {
					messageId: row.message_id,
					originKey: this.originKey,
					opRef,
				}),
			);
			if (!allowed) throw new SteerEffectFencedError();
		};
	}

	async #steerRow(current: BoundTurn, row: InboundMessageRow): Promise<boolean> {
		if (this.#manager.port.supportsLiveSteer === false) return false;
		if (row.source === "lane_report" && row.turn_state === null) {
			// Revalidate a legacy lane report before rendering its steer frame; a
			// suppressed row is already terminal and the loop can advance.
			this.#manager.database.reconcileLaneReportSources();
			const refreshed = this.#manager.database.inbox.messageRow(row.message_id, this.originKey);
			if (!refreshed || refreshed.state !== "pending" || refreshed.turn_state !== null) return true;
			row = refreshed;
		}
		// turn.steer is text-only; uncertain persisted image data stays queued as well.
		if (hasPersistedImages(row.images_json)) return false;
		if (
			this.#manager.database.bindings.isQuarantined("inbound", row.message_id) ||
			this.#quarantinedTurn(current.turn.opRef)
		)
			return false;
		// The row's message was already rendered into this turn's unread context
		// (e.g. the row was requeued by recovery and the next turn's prompt picked
		// it up). Steering it too would make the model answer it twice. Close it as
		// done input of this turn WITHOUT sending: leaving it pending would make
		// the #steerPending loop re-read the same row forever.
		// Exact id only: an edit row carries new text for an old message and must
		// still be steered even when the original is in the context window.
		if (current.lifecycle.contextMessageIds?.has(row.message_id)) {
			const contextMessageId = current.lifecycle.steerContextMessageId?.(row);
			const closed = this.#manager.database.transaction((tx) =>
				this.#manager.database.inbox.steerAccepted(tx, {
					messageId: row.message_id,
					epoch: current.epoch,
					opRef: current.turn.opRef,
					contextMessageId,
				}),
			);
			if (!closed) return false;
			await current.lifecycle.onSteerAccepted?.({ ...current, row });
			this.#manager.log(
				`steer_skip origin=${this.originKey} message=${row.message_id} opRef=${current.turn.opRef} reason=already_in_context`,
			);
			return true;
		}
		{
			try {
				await this.#requireSessionPrincipal({
					sessionId: current.sessionId,
					originKey: this.originKey,
					epoch: current.epoch,
					repo: this.#manager.repo,
				});
			} catch (error) {
				if (error instanceof BrokerAuthorityError) throw error;
				const key = `${current.turn.opRef}:steer_principal`;
				if (!this.#loggedRecoveryHolds.has(key)) {
					this.#loggedRecoveryHolds.add(key);
					this.#manager.log(
						`steer_principal_hold origin=${this.originKey} session=${current.sessionId} opRef=${current.turn.opRef} detail=${safeDiagnostic(error)}`,
						"warn",
					);
				}
				return false;
			}
			assertControlAllowed("turn.steer", { operatorApproval: true });
			const clientRef = steerClientRef(this.#manager.instanceId, this.originKey, current.epoch, row.message_id);
			// Durable BEFORE the first attempt: from here the row belongs to this
			// turn. A torn transport leaves it `steer/bound` - never dispatched as
			// a trigger, retried on this clientRef by the next admission, tick or
			// restart - until the runtime records acceptance or refuses.
			this.#manager.database.transaction((tx) =>
				this.#manager.database.inbox.steerIssued(tx, {
					messageId: row.message_id,
					epoch: current.epoch,
					opRef: current.turn.opRef,
				}),
			);
			const steer = {
				sessionId: current.sessionId,
				repo: this.#manager.repo,
				text: laneSteerText(row, current.lifecycle, this.#manager.conversationLocale(this.originKey)),
				clientRef,
				...(row.source === "lane_report" ? { beforeWrite: this.#steerBeforeWrite(row, current.turn.opRef) } : {}),
				...(current.tail ? { relay: current.tail } : {}),
			};
			let outcome: "accepted" | "refused" | "ambiguous" = "accepted";
			let failure: unknown;
			// Registered before transport: the echo may arrive before the acceptance receipt.
			const humanSteerText = isHumanSteer(row) ? steer.text.trim() : undefined;
			if (humanSteerText && !current.humanSteerTexts.has(clientRef))
				current.humanSteerTexts.set(clientRef, humanSteerText);
			// The transport can fail AFTER the request landed (CLI killed mid-print,
			// socket reset). The clientRef is durable on the gjc side, so replaying
			// it returns the recorded outcome instead of delivering twice. Only an
			// ok:false envelope is a decision; a torn transport is replayed a
			// bounded number of times and, if it stays torn, the row is HELD - the
			// message may already be inside the running turn, and sending it to a
			// replacement session would deliver it twice. The next admission or
			// reconcile retries the same clientRef.
			for (let attempt = 0; attempt <= STEER_REPLAY_ATTEMPTS; attempt++) {
				try {
					await this.#manager.port.steer(steer);
					outcome = "accepted";
					break;
				} catch (error) {
					if (error instanceof SteerEffectFencedError) {
						this.#manager.log(
							`steer_fenced origin=${this.originKey} message=${row.message_id} opRef=${current.turn.opRef} reason=pre_write_fence`,
							"warn",
						);
						return false;
					}
					failure = error;
					if (isDefinitiveSteerRejection(error)) {
						outcome = "refused";
						break;
					}
					outcome = "ambiguous";
					if (attempt < STEER_REPLAY_ATTEMPTS)
						this.#manager.log(
							`steer_ambiguous origin=${this.originKey} message=${row.message_id} action=replay attempt=${attempt + 1} detail=${safeDiagnostic(error)}`,
							"error",
						);
				}
			}
			if (outcome === "ambiguous") {
				this.#manager.log(
					`steer_hold origin=${this.originKey} message=${row.message_id} opRef=${current.turn.opRef} reason=transport_torn detail=${safeDiagnostic(failure)}`,
					"error",
				);
				return false;
			}
			if (outcome === "refused") {
				if (humanSteerText) current.humanSteerTexts.delete(clientRef);
				// Keep the row pending for the next turn in this session. Do not
				// repeatedly offer a refused row on each running-turn tick.
				this.#deferredSteerOpRef = current.turn.opRef;
				this.#manager.database.transaction((tx) =>
					this.#manager.database.inbox.steerRefused(tx, row.message_id, current.turn.opRef),
				);
				this.#manager.log(
					`steer_failed origin=${this.originKey} message=${row.message_id} action=recover detail=${safeDiagnostic(failure)}`,
					"error",
				);
				await this.#recoverFromSteerFailure(current);
				return false;
			}
			await this.#finalizeSteerAcceptance(row, current.epoch, current.turn.opRef, current);
		}
		return true;
	}

	async #ensureSession(epoch: number): Promise<SessionBinding> {
		const stored = await this.#reuseStoredBinding(epoch);
		if (stored) {
			await this.#requireSessionPrincipal(stored);
			return stored;
		}
		return await this.#bindSession(epoch);
	}

	/** A stored binding is dispatched only after its host carries the session principal credential. */
	async #requireSessionPrincipal(binding: SessionBinding): Promise<void> {
		const ensure = this.#manager.port.ensureSessionPrincipal;
		if (!ensure) return;
		await ensure.call(this.#manager.port, {
			sessionId: binding.sessionId,
			repo: this.#manager.repo,
			originKey: this.originKey,
			epoch: binding.epoch,
		});
	}

	/** The stored binding when its session is live or was resumed; undefined when a bind must replace it. */
	async #reuseStoredBinding(epoch: number): Promise<SessionBinding | undefined> {
		const existing = this.#manager.database.bindings.getSessionRecord(this.originKey);
		if (existing?.epoch === epoch && existing.sessionId) {
			const binding = { sessionId: existing.sessionId, originKey: this.originKey, epoch, repo: this.#manager.repo };
			// An idle binding may point at a session the broker no longer hosts
			// (broker restart while idle, or a host that closed itself after 30
			// idle minutes). Dead + saved authority is resumed through the
			// unchanged decision table's `session.resume` branch BEFORE any send;
			// a dead binding is never handed to a send as if it were live. Read
			// from the raw envelope: the normalized inspect is undefined for every
			// session gjc >= 0.16.0 reports, which handed dead bindings to sends.
			const state = await this.#bindingState(existing.sessionId);
			// The broker drops a long-idle session from its index. There is nothing left to
			// resume or to hand a credential to, so holding on to it would refuse every message.
			if (state.disowned === true) return undefined;
			if (state.live !== false) return binding;
			if (state.deleted !== true && (state.workspace === undefined || state.workspace === this.#manager.repo)) {
				try {
					await this.#manager.port.resume({
						sessionId: existing.sessionId,
						repo: this.#manager.repo,
						originKey: this.originKey,
						epoch,
					});
					this.#manager.log(
						`session_resumed origin=${this.originKey} epoch=${epoch} session=${existing.sessionId} reason=idle_dead_binding`,
					);
					this.#resetUnresolvedCompaction(existing.sessionId);
					return binding;
				} catch (error) {
					this.#manager.log(
						`session_resume_failed origin=${this.originKey} epoch=${epoch} session=${existing.sessionId} detail=${safeDiagnostic(error)}`,
						"error",
					);
				}
			}
			// Deleted or unresumable: the epoch-scoped idempotent bind replaces it,
			// whose rebind policy owns condemnation (SessionRebinder), not this actor.
		}
		return undefined;
	}

	/**
	 * The dead host took its runs with it: nothing is queued on the resumed one,
	 * so the count and a pending barrier start over. The hold itself stays, and
	 * the next retry proves the chain clear with one barrier on the new host.
	 */
	#resetUnresolvedCompaction(sessionId: string): void {
		const key = unresolvedCompactionKey(this.originKey);
		const held = parseUnresolvedCompaction(this.#manager.database.core.metaGet(key));
		if (held?.sessionId !== sessionId || (held.attempts === 0 && !held.barrier)) return;
		this.#manager.database.core.metaSet(
			key,
			JSON.stringify({ sessionId, attempts: 0, barrier: false } satisfies UnresolvedCompaction),
		);
		this.#manager.log(
			`persona_compaction_reset origin=${this.originKey} session=${sessionId} attempts=${held.attempts} reason=host_resumed`,
		);
	}

	async #bindSession(epoch: number): Promise<SessionBinding> {
		// A config reload can replace the default while bind is in flight; cache only what bind was sent.
		const startupModel = this.#manager.sessionModel;
		const binding = await this.#manager.port.bind({
			originKey: this.originKey,
			epoch,
			repo: this.#manager.repo,
			...(startupModel ? { model: startupModel } : {}),
		});
		if (binding.startupModelApplied && startupModel)
			this.#appliedModel.set(binding.sessionId, selectIdentity(startupModel));
		return binding;
	}

	markObserverDiscoveryPending(): void {
		const binding = this.observerDiscoveryBinding();
		// A new discovery pass takes over; retirement waits for its snapshot again
		// instead of demanding exact verification while the list is in flight.
		this.#observerDiscoverySnapshotSkipped = false;
		// A discovery unit that was deferred leaves the original observation start
		// in place: a run may have completed against that earlier window.
		if (
			this.#observerDiscoveryPending &&
			binding &&
			this.#observerDiscoverySince !== undefined &&
			this.#observerDiscoveryTurnSerial === this.#turnSerial
		)
			return;
		this.#observerDiscoveryPending = true;
		// Only an origin already idle with a stored binding can complete an
		// autonomous run during the snapshot wait without a gateway turn owning it.
		this.#observerDiscoverySince = binding ? this.#manager.now() : undefined;
		this.#observerDiscoveryTurnSerial = this.#turnSerial;
		this.#observerDiscoveryCompleted = undefined;
		this.#observerDiscoveryActive = undefined;
	}

	clearObserverDiscoveryPending(): void {
		this.#observerDiscoveryPending = false;
		this.#observerDiscoverySnapshotSkipped = false;
		this.#observerDiscoverySince = undefined;
		this.#observerDiscoveryCompleted = undefined;
		this.#observerDiscoveryActive = undefined;
	}

	recordObserverDiscoverySnapshot(
		binding: { readonly sessionId: string; readonly epoch: number },
		idleAt: number,
	): void {
		if (!this.#observerDiscoveryPending || this.#observerDiscoverySince === undefined) return;
		if (this.#observerDiscoveryTurnSerial !== this.#turnSerial) return;
		if (idleAt < this.#observerDiscoverySince) return;
		this.#observerDiscoveryCompleted ??= {
			sessionId: binding.sessionId,
			epoch: binding.epoch,
			generation: this.#manager.brokerGeneration,
			idleAt,
		};
	}

	observerDiscoveryBinding(): { sessionId: string; epoch: number } | undefined {
		if (this.#current || this.#manager.database.inbox.nonterminalTurns(this.originKey).length > 0) return undefined;
		const observer = this.#observer;
		const discoveryOnly =
			observer !== undefined && observer.discovery === true && !observer.active && observer.firstEndAt === undefined;
		if (observer && !discoveryOnly) return undefined;
		return this.observerDiscoveryIdentity();
	}

	/** The stored binding identity, independent of observer ownership. */
	observerDiscoveryIdentity(): { sessionId: string; epoch: number } | undefined {
		const binding = this.#manager.database.bindings.getSessionRecord(this.originKey);
		return binding?.sessionId ? { sessionId: binding.sessionId, epoch: binding.epoch } : undefined;
	}

	/** Attach an inactive discovery observer before the global snapshot waits, so a run ending during it is observed. */
	async armObserverDiscovery(): Promise<"attached" | "capacity" | "failed" | "skipped"> {
		if (this.#current || this.#stopped || this.#observer) return "skipped";
		const binding = this.observerDiscoveryBinding();
		if (!binding) return "skipped";
		this.#armObserver(binding.sessionId, binding.epoch, undefined, "discovery", false);
		const observer = this.#observer as AgentRunObserver | undefined;
		if (!observer || observer.sessionId !== binding.sessionId || observer.epoch !== binding.epoch) return "skipped";
		observer.discovery = true;
		try {
			const tail = await this.#attachTail(binding.sessionId, binding.epoch, false, true, true);
			if ((this.#observer as AgentRunObserver | undefined) === observer && !observer.tail) {
				observer.tail = tail;
				tail.setObserving(true);
				return "attached";
			}
			await tail.close();
			return "skipped";
		} catch (error) {
			this.#manager.log(
				`agent_run_observer_lost origin=${this.originKey} session=${binding.sessionId} reason=discovery_attach detail=${safeDiagnostic(error)}`,
				"warn",
			);
			return error instanceof TailCapacityError ? "capacity" : "failed";
		}
	}

	async closePassiveDiscoveryObserver(reason: string): Promise<void> {
		await this.#closeDiscoveryObserver(reason);
	}

	async #closeDiscoveryObserver(reason: string): Promise<void> {
		const observer = this.#observer;
		if (!observer?.discovery || observer.active || observer.firstEndAt !== undefined) return;
		await this.#closeObserver(reason);
	}

	#observerDiscoveryCompletionFor(binding: {
		readonly sessionId: string;
		readonly epoch: number;
	}): ObserverDiscoveryCompletion | undefined {
		const evidence = this.#observerDiscoveryCompleted;
		if (!evidence) return undefined;
		if (
			evidence.sessionId !== binding.sessionId ||
			evidence.epoch !== binding.epoch ||
			evidence.generation !== this.#manager.brokerGeneration ||
			this.#observerDiscoveryTurnSerial !== this.#turnSerial
		) {
			this.#observerDiscoveryCompleted = undefined;
			return undefined;
		}
		return evidence;
	}

	#recordObserverDiscoveryActive(sessionId: string, epoch: number, activeAt: number, hostIncarnation?: string): void {
		if (!this.#observerDiscoveryPending || this.#observerDiscoveryTurnSerial !== this.#turnSerial) return;
		const existing = this.#observerDiscoveryActive;
		if (existing?.sessionId === sessionId && existing.epoch === epoch) {
			if (
				existing.generation === this.#manager.brokerGeneration &&
				existing.turnSerial === this.#turnSerial &&
				existing.hostIncarnation === hostIncarnation
			) {
				// A distinct observed start refreshes the completion fence even on the
				// same host; active observation samples only move it forward.
				this.#observerDiscoveryActive = {
					...existing,
					activeAt: Math.max(existing.activeAt, activeAt),
				};
				return;
			}
		}
		this.#observerDiscoveryActive = {
			sessionId,
			epoch,
			generation: this.#manager.brokerGeneration,
			turnSerial: this.#turnSerial,
			activeAt,
			...(hostIncarnation === undefined ? {} : { hostIncarnation }),
		};
	}

	#hasObserverDiscoveryActiveEvidence(
		binding: { readonly sessionId: string; readonly epoch: number },
		live: { readonly hostIncarnation?: string },
	): boolean {
		const evidence = this.#observerDiscoveryActive;
		if (!evidence) return false;
		if (
			evidence.sessionId !== binding.sessionId ||
			evidence.epoch !== binding.epoch ||
			evidence.generation !== this.#manager.brokerGeneration ||
			evidence.turnSerial !== this.#turnSerial
		)
			return false;
		if (
			evidence.hostIncarnation === undefined ||
			live.hostIncarnation === undefined ||
			evidence.hostIncarnation !== live.hostIncarnation
		)
			return false;
		return true;
	}

	#completedWhileDiscovering(
		binding: { readonly sessionId: string; readonly epoch: number },
		activity: { readonly state: string; readonly at: number } | undefined,
		discoverySince: number | undefined,
		discoveryTurnSerial: number,
		live: { readonly hostIncarnation?: string },
	): boolean {
		return (
			activity?.state === "idle" &&
			discoverySince !== undefined &&
			discoveryTurnSerial === this.#turnSerial &&
			activity.at >= discoverySince &&
			// Completion must be strictly newer than the latest observed start or
			// active checkpoint; an equal stamp cannot distinguish two runs.
			activity.at > (this.#observerDiscoveryActive?.activeAt ?? activity.at) &&
			this.#hasObserverDiscoveryActiveEvidence(binding, live)
		);
	}

	async #persistObserverNoticeBeforeClose(observer: AgentRunObserver): Promise<boolean> {
		if (observer.firstEndAt === undefined) return true;
		if (observer.noticeTimer !== undefined) {
			this.#manager.cancel(observer.noticeTimer);
			observer.noticeTimer = undefined;
		}
		// Broker liveness=false or a disowned id is not process-exit proof: the
		// orphaned host may still be running background jobs. Only positive OS
		// process-exit evidence skips the job guard; otherwise retain the durable
		// pending completion for guarded replay once the host is proven done.
		if (!(await this.#hostProcessExited(observer.sessionId))) return false;
		try {
			await this.#noticeAgentRun(observer, true);
		} catch (error) {
			this.#manager.log(
				`agent_run_notice_failed origin=${this.originKey} session=${observer.sessionId} detail=${safeDiagnostic(error)}`,
				"warn",
			);
		}
		return observer.firstEndAt === undefined;
	}

	/** Persist an autonomous completion observed without a live event stream, then close the observer. */
	async #completeObserverDiscovery(binding: { readonly sessionId: string; readonly epoch: number }): Promise<boolean> {
		this.#armObserver(binding.sessionId, binding.epoch, undefined, "recover", false);
		const observer = this.#observer;
		if (!observer) return true;
		observer.discovery = false;
		observer.active = true;
		await this.#observerLifecycle("agent_end");
		const persisted = await this.#persistObserverNoticeBeforeClose(observer);
		await this.#closeObserver("host_terminated");
		return persisted;
	}

	async recoverObserver(skipDiscovery = false): Promise<boolean> {
		if (this.#current) return true;
		const existing = this.#observer;
		if (existing && !existing.discovery) return true;
		const binding = this.#manager.database.bindings.getSessionRecord(this.originKey);
		const owedKey = agentRunOwedKey(this.originKey);
		const owed = this.#manager.database.core.metaGet(owedKey);
		const owedOpRef = binding?.sessionId ? agentRunOwedOpRef(owed, binding.sessionId, binding.epoch) : undefined;
		if (owed !== undefined && owedOpRef === undefined) this.#manager.database.core.metaDelete(owedKey);
		// An unsettled yielded turn re-derives its yield when it recovers; observation starts once it settles.
		const owedHere = owedOpRef !== undefined && !this.#owedTurnUnsettled(owedOpRef);
		if (!binding?.sessionId) {
			await this.#closeDiscoveryObserver("binding_changed");
			return true;
		}
		if (existing && (existing.sessionId !== binding.sessionId || existing.epoch !== binding.epoch)) {
			await this.#closeObserver("binding_changed");
		}
		const snapshotObservation = this.#observerDiscoveryCompletionFor(binding);
		if (!this.#manager.port.liveness) {
			await this.#closeDiscoveryObserver("discovery_pending");
			return true;
		}
		// Snapshot membership is only a hint: an entry from before discovery
		// started can skip exact reads only while a confirmed discovery tail is
		// still attached, while a fresh idle stamp may be a run or same-session
		// resume after that stamp and must be revalidated exactly.
		if (
			skipDiscovery &&
			!snapshotObservation &&
			!owedHere &&
			this.observerDiscoveryBinding() &&
			this.#observerDiscoveryTailAvailable(binding)
		) {
			this.#observerDiscoverySnapshotSkipped = true;
			await this.#closeDiscoveryObserver("discovery_deferred");
			return false;
		}
		const discoverySince = this.#observerDiscoverySince;
		const discoveryTurnSerial = this.#observerDiscoveryTurnSerial;
		try {
			const live = await this.#manager.port.liveness({ sessionId: binding.sessionId, repo: this.#manager.repo });
			const active = live.activity?.state !== undefined && live.activity.state !== "idle";
			const confirmedHostExit = live.live === false && !live.disowned;
			const confirmedLive = live.live === true && !live.disowned;
			const completedWhileDiscovering =
				(confirmedLive || confirmedHostExit) &&
				this.#completedWhileDiscovering(binding, live.activity, discoverySince, discoveryTurnSerial, live);
			if (confirmedHostExit) {
				this.#reportOwedOnHostExit(binding.sessionId, "host_gone");
				await this.#releaseConfirmedHostExit(binding.sessionId);
			}
			const observedDiscoveryEnd = existing?.discovery === true && existing.firstEndAt !== undefined;
			if (!confirmedLive) {
				if (observedDiscoveryEnd) {
					const observer = this.#observer;
					if (observer?.firstEndAt !== undefined) {
						if (confirmedHostExit || live.disowned) {
							observer.discovery = false;
							const persisted = await this.#persistObserverNoticeBeforeClose(observer);
							await this.#closeObserver("host_terminated");
							if (persisted) this.#observerDiscoveryCompleted = undefined;
							return persisted;
						}
						// Unknown liveness is not completion authority: keep the durable
						// completion intent for retry or replay across restart.
						await this.#closeObserver("discovery_pending");
						return false;
					}
				}
				if (completedWhileDiscovering) {
					this.#observerDiscoveryCompleted = {
						sessionId: binding.sessionId,
						epoch: binding.epoch,
						generation: this.#manager.brokerGeneration,
						idleAt: live.activity!.at,
					};
					const persisted = await this.#completeObserverDiscovery(binding);
					if (persisted) this.#observerDiscoveryCompleted = undefined;
					return persisted;
				}
				if (confirmedHostExit && snapshotObservation) {
					// A confirmed exit that omits exact activity cannot validate the
					// retained snapshot proof. Consume it only with same-host run
					// provenance; otherwise keep pending state for a later retry.
					if (this.#hasObserverDiscoveryActiveEvidence(binding, live)) {
						const persisted = await this.#completeObserverDiscovery(binding);
						if (persisted) this.#observerDiscoveryCompleted = undefined;
						return persisted;
					}
					await this.#closeDiscoveryObserver("discovery_pending");
					return false;
				}
				// Unknown or non-exclusive liveness is not completion evidence and
				// keeps discovery pending for retry; disowned or confirmed host exit
				// leaves no host to discover.
				await this.#closeDiscoveryObserver("discovery_settled");
				return confirmedHostExit || live.disowned;
			}
			if (active) {
				this.#recordObserverDiscoveryActive(
					binding.sessionId,
					binding.epoch,
					live.activity?.at ?? this.#manager.now(),
					live.hostIncarnation,
				);
			}
			let jobs = false;
			try {
				jobs =
					(await this.#manager.port.runningJobs?.({ sessionId: binding.sessionId, repo: this.#manager.repo }))
						?.length !== 0;
			} catch {
				jobs = true;
			}
			if (observedDiscoveryEnd) {
				const observer = this.#observer;
				if (observer?.firstEndAt !== undefined) {
					observer.discovery = false;
					return true;
				}
			}
			if (!jobs && !active && !completedWhileDiscovering && !owedHere) {
				const discoveryObserver = this.#observer;
				if (
					discoveryObserver?.discovery === true &&
					(discoveryObserver.active === true ||
						discoveryObserver.lost === true ||
						discoveryObserver.tail === undefined ||
						discoveryObserver.tail.connectionEpoch === undefined)
				) {
					// A newer observed run may still be active behind a stale idle
					// checkpoint, or a lost/disconnected discovery tail may have missed
					// its end. Neither is completion evidence: retain pending discovery
					// until an actual end is observed (closing a stale passive handle so
					// a later pass can rearm it).
					await this.#closeDiscoveryObserver("discovery_pending");
					return false;
				}
				await this.#closeDiscoveryObserver("discovery_settled");
				return true;
			}
			// Promote the pre-armed discovery observer to exact recovery observation
			// (or arm one if none survived); #armObserver reuses a matching observer.
			this.#armObserver(binding.sessionId, binding.epoch, undefined, "recover");
			const observer = this.#observer;
			if (!observer) return true;
			observer.discovery = false;
			if (active || completedWhileDiscovering) observer.active = true;
			if (completedWhileDiscovering) await this.#observerLifecycle("agent_end");
			// Nothing was watching while the gateway was down.
			if (owedHere) observer.lost = true;
			await this.sweepObserver(this.#manager.now());
			return true;
		} catch (error) {
			this.#manager.log(
				`agent_run_observer_lost origin=${this.originKey} session=${binding.sessionId} reason=recover detail=${safeDiagnostic(error)}`,
				"warn",
			);
			// An uninspectable host may become readable again; keep the observation
			// window so a completion that lands meanwhile is not forgotten.
			await this.#closeDiscoveryObserver("discovery_pending");
			return false;
		}
	}

	/** A gateway-owned turn owns lifecycle attribution; never reuse a discovery observation window. */
	#fenceObserverDiscovery(): void {
		const observer = this.#observer;
		if (observer?.discovery === true) observer.discovery = false;
	}

	/** The run end belongs to an independent discovery window, not a gateway-owned turn. */
	#hasIndependentDiscoveryProvenance(observer: AgentRunObserver): boolean {
		if (observer.discovery !== true) return false;
		if (!this.#observerDiscoveryPending || this.#observerDiscoverySince === undefined) return false;
		if (this.#current !== undefined) return false;
		if (this.#observerDiscoveryTurnSerial !== this.#turnSerial) return false;
		const binding = this.observerDiscoveryIdentity();
		return binding?.sessionId === observer.sessionId && binding.epoch === observer.epoch;
	}

	#armObserver(sessionId: string, epoch: number, tail: TailHandle | undefined, reason: string, touchHost = true): void {
		const now = this.#manager.now();
		if (this.#observer?.sessionId === sessionId && this.#observer.epoch === epoch) {
			this.#observer.settledAt = now;
			this.#observer.until = now + AGENT_RUN_GRACE_MS;
			this.#observer.tail ??= tail;
		} else
			this.#observer = {
				sessionId,
				epoch,
				generation: this.#manager.brokerGeneration,
				tail,
				settledAt: now,
				until: now + AGENT_RUN_GRACE_MS,
			};
		this.#observer.tail?.setObserving(true);
		if (touchHost) this.#touchHost(sessionId);
		this.#manager.log(
			`agent_run_observer_open origin=${this.originKey} session=${sessionId} reason=${reason}`,
			reason === "discovery" ? "debug" : "info",
		);
	}

	async #closeObserver(reason: string): Promise<void> {
		const observer = this.#observer;
		if (!observer) return;
		this.#observer = undefined;
		if (observer.noticeTimer !== undefined) this.#manager.cancel(observer.noticeTimer);
		observer.tail?.setObserving(false);
		if (this.#current?.tail !== observer.tail) await observer.tail?.close();
		this.#manager.log(
			`agent_run_observer_closed origin=${this.originKey} session=${observer.sessionId} reason=${reason}`,
			observer.discovery === true && !observer.active && observer.firstEndAt === undefined ? "debug" : "info",
		);
	}

	#observerLost(reason: string, closed: boolean): void {
		const observer = this.#observer;
		if (!observer) return;
		observer.lost = true;
		this.#manager.log(
			`agent_run_observer_lost origin=${this.originKey} session=${observer.sessionId} reason=${reason}`,
			"warn",
		);
		if (closed) observer.tail = undefined;
	}

	#recordPendingAutonomousCompletion(observer: AgentRunObserver): void {
		if (observer.firstEndAt === undefined || observer.batchId === undefined) return;
		this.#manager.database.core.metaSet(
			pendingAutonomousCompletionKey(this.originKey),
			pendingAutonomousCompletionValue({
				sessionId: observer.sessionId,
				epoch: observer.epoch,
				batchId: observer.batchId,
				observedAt: observer.firstEndAt,
			}),
		);
	}

	async #observerLifecycle(
		kind: "agent_start" | "agent_end" | "agent_failed",
		correlated = false,
		inferred = false,
	): Promise<void> {
		const observer = this.#observer;
		if (!observer) return;
		if (kind === "agent_start") {
			if (!correlated) {
				observer.active = true;
				observer.tail?.setObserving(true);
				const activeAt = this.#manager.now();
				let hostIncarnation: string | undefined;
				if (this.#observerDiscoveryPending && this.#observerDiscoveryTurnSerial === this.#turnSerial) {
					try {
						const live = await this.#manager.port.liveness?.({
							sessionId: observer.sessionId,
							repo: this.#manager.repo,
						});
						if (live?.live === true && !live.disowned) hostIncarnation = live.hostIncarnation;
					} catch {
						/* Unknown host provenance fails closed for discovery completion. */
					}
					if (this.#observer !== observer) return;
				}
				this.#recordObserverDiscoveryActive(observer.sessionId, observer.epoch, activeAt, hostIncarnation);
				this.#manager.log(`agent_run_autonomous_start origin=${this.originKey} session=${observer.sessionId}`);
			}
			return;
		}
		if (!observer.active) {
			// An uncorrelated end on an untouched discovery observer is an
			// independently observed lifecycle end even when its start predates
			// observation. A gateway-owned turn fences that attribution.
			if (!correlated && this.#hasIndependentDiscoveryProvenance(observer)) observer.active = true;
			else {
				if (!correlated)
					this.#manager.log(`agent_run_unattributed_end origin=${this.originKey} session=${observer.sessionId}`);
				return;
			}
		}
		observer.active = false;
		observer.lost = false;
		observer.inferredEnd = inferred;
		observer.tail?.setObserving(true);
		observer.firstEndAt ??= this.#manager.now();
		observer.batchId ??= randomUUID();
		this.#recordPendingAutonomousCompletion(observer);
		this.#manager.log(`agent_run_autonomous_end origin=${this.originKey} session=${observer.sessionId}`);
		if (observer.noticeTimer !== undefined) this.#manager.cancel(observer.noticeTimer);
		observer.noticeTimer = this.#manager.schedule(() => {
			observer.noticeTimer = undefined;
			void this.enqueue(async () => {
				if (this.#observer === observer) await this.#noticeAgentRun(observer);
			}).catch((error: unknown) =>
				this.#manager.log(
					`agent_run_observer_lost origin=${this.originKey} session=${observer.sessionId} reason=notice_failed detail=${safeDiagnostic(error)}`,
					"warn",
				),
			);
		}, AGENT_RUN_NOTICE_DELAY_MS);
	}

	/**
	 * A host with positive process-exit evidence no longer owns a live-host slot,
	 * whatever notice uncertainty remains. Broker liveness=false alone only means
	 * the broker no longer serves the id; its process may still be running.
	 */
	async #releaseConfirmedHostExit(sessionId: string): Promise<void> {
		if (this.#hostSessionId !== sessionId) return;
		if (!(await this.#hostProcessExited(sessionId))) return;
		if (this.#hostSessionId !== sessionId) return;
		const wasLive = this.hostLive;
		this.#hostSessionId = undefined;
		if (wasLive && !this.hostLive) this.#manager.hostFreed();
	}

	/** True only on the port's positive process-exit evidence for a session host. */
	async #hostProcessExited(sessionId: string): Promise<boolean> {
		const port = this.#manager.port;
		if (port.hostExited === undefined) return false;
		try {
			return (await port.hostExited({ sessionId, repo: this.#manager.repo })) === true;
		} catch (error) {
			if (error instanceof BrokerAuthorityError) throw error;
			return false;
		}
	}

	/** Defer exact discovery only while a confirmed tail for this binding remains attached. */
	#observerDiscoveryTailAvailable(binding: { readonly sessionId: string; readonly epoch: number }): boolean {
		const observer = this.#observer;
		if (!observer || observer.discovery !== true || observer.active || observer.firstEndAt !== undefined) return false;
		if (observer.sessionId !== binding.sessionId || observer.epoch !== binding.epoch) return false;
		if (observer.generation !== this.#manager.brokerGeneration) return false;
		if (observer.lost) return false;
		const tail = observer.tail;
		return (
			tail !== undefined &&
			tail.sessionId === binding.sessionId &&
			tail.brokerGeneration === this.#manager.brokerGeneration &&
			tail.connectionEpoch !== undefined
		);
	}

	/**
	 * The bound host exited while a settled yield still owed its continuation's
	 * report: on its own (`host_gone`) or ended by the gateway (`gateway_exit`).
	 * The continuation may have written its answer before the exit, and the
	 * session resumes from that history, so report now. That consumes the debt
	 * durably, and it no longer pins the dead host (#993). A spontaneous-looking
	 * exit of a host the gateway is stopping is reported by that stop's
	 * confirmation instead.
	 */
	#reportOwedOnHostExit(sessionId: string, reason: "host_gone" | "gateway_exit"): void {
		if (reason === "host_gone" && this.#hostStopping(sessionId)) return;
		const binding = this.#manager.database.bindings.getSessionRecord(this.originKey);
		if (binding?.sessionId !== sessionId) return;
		const opRef = agentRunOwedOpRef(
			this.#manager.database.core.metaGet(agentRunOwedKey(this.originKey)),
			sessionId,
			binding.epoch,
		);
		if (opRef === undefined || this.#owedTurnUnsettled(opRef)) return;
		if (!this.#manager.database.bindings.getOriginByKey(this.originKey)) {
			// Nowhere to report to: the debt can never be paid, so it must not pin the host.
			this.#manager.database.core.metaDelete(agentRunOwedKey(this.originKey));
			this.#manager.log(
				`agent_run_owed_dropped origin=${this.originKey} session=${sessionId} reason=${reason} detail=no_bound_origin`,
				"warn",
			);
			return;
		}
		this.#enqueueAgentRunReport(sessionId, randomUUID(), true, reason);
	}

	/** A settled yield of this observer's session still owes its continuation report (#993). */
	#owesReport(observer: AgentRunObserver): boolean {
		const opRef = agentRunOwedOpRef(
			this.#manager.database.core.metaGet(agentRunOwedKey(this.originKey)),
			observer.sessionId,
			observer.epoch,
		);
		return opRef !== undefined && !this.#owedTurnUnsettled(opRef);
	}

	/** The host reports itself idle with no running jobs; unknown evidence is not done. */
	async #hostAffirmativelyDone(sessionId: string): Promise<boolean> {
		try {
			const [live, jobs] = await Promise.all([
				this.#manager.port.liveness?.({ sessionId, repo: this.#manager.repo }),
				this.#manager.port.runningJobs?.({ sessionId, repo: this.#manager.repo }),
			]);
			return live?.activity?.state === "idle" && jobs !== undefined && jobs.length === 0;
		} catch {
			return false;
		}
	}

	/**
	 * Affirmative foreground-idle evidence: the host reports idle, or its process
	 * exit is proven. Broker liveness=false or a disowned id does not prove the
	 * host process exited, so it is not host_gone evidence.
	 */
	async #foregroundActivity(sessionId: string): Promise<"idle" | "host_gone" | "active" | "unknown"> {
		if (!this.#manager.port.liveness) return "unknown";
		try {
			const live = await this.#manager.port.liveness({ sessionId, repo: this.#manager.repo });
			if (live.live === false || live.disowned)
				return (await this.#hostProcessExited(sessionId)) ? "host_gone" : "unknown";
			if (live.activity?.state === "idle") return "idle";
			return live.activity?.state === undefined ? "unknown" : "active";
		} catch {
			return "unknown";
		}
	}

	/** The yielded turn still has a trigger to settle; a pruned row settled long ago (#993). */
	#owedTurnUnsettled(opRef: string): boolean {
		const row = this.#manager.database.inbox.turnRow(opRef);
		return row !== undefined && row.turn_state !== "done";
	}

	async #noticeAgentRun(observer: AgentRunObserver, skipJobs = false): Promise<void> {
		if (this.#hostStopping(observer.sessionId)) {
			await this.#closeObserver("host_terminated");
			return;
		}
		if (observer.firstEndAt === undefined || observer.active) return;
		const binding = this.#manager.database.bindings.getSessionRecord(this.originKey);
		if (binding?.sessionId !== observer.sessionId || binding.epoch !== observer.epoch) {
			await this.#closeObserver("binding_changed");
			return;
		}
		if (!skipJobs) {
			try {
				const jobs = await this.#manager.port.runningJobs?.({
					sessionId: observer.sessionId,
					repo: this.#manager.repo,
				});
				if (jobs?.length) {
					this.#manager.log(
						`agent_run_notice_deferred origin=${this.originKey} session=${observer.sessionId} jobs=${jobs.length}`,
					);
					return;
				}
			} catch {
				/* An unavailable job report must not indefinitely suppress the notice. */
			}
		}
		if (
			!skipJobs &&
			(observer.inferredEnd || observer.lost || !observer.tail) &&
			this.#owesReport(observer) &&
			!(await this.#hostAffirmativelyDone(observer.sessionId))
		) {
			// The end was inferred, or the relay has dropped since: a continuation of
			// the owed yield may have started unseen. Keep the debt and the gap, and
			// let a later sweep infer the end again (#993).
			this.#manager.log(
				`agent_run_notice_deferred origin=${this.originKey} session=${observer.sessionId} reason=end_unconfirmed`,
			);
			observer.inferredEnd = false;
			observer.firstEndAt = undefined;
			observer.batchId = undefined;
			observer.lost = true;
			return;
		}
		const owedKey = agentRunOwedKey(this.originKey);
		const owedOpRef = agentRunOwedOpRef(
			this.#manager.database.core.metaGet(owedKey),
			observer.sessionId,
			observer.epoch,
		);
		if (owedOpRef !== undefined && this.#owedTurnUnsettled(owedOpRef)) {
			// The yielded turn has not settled (its settlement failed and will be
			// retried): report once it has, so the report consumes its debt (#993).
			this.#manager.log(
				`agent_run_notice_deferred origin=${this.originKey} session=${observer.sessionId} reason=yield_unsettled`,
			);
			return;
		}
		this.#enqueueAgentRunReport(observer.sessionId, observer.batchId!, owedOpRef !== undefined, "agent_end");
		observer.firstEndAt = undefined;
		observer.batchId = undefined;
	}

	/** Replay an observed autonomous end that was durably recorded before a restart. */
	async #replayPendingAutonomousCompletion(): Promise<void> {
		const key = pendingAutonomousCompletionKey(this.originKey);
		const raw = this.#manager.database.core.metaGet(key);
		if (raw === undefined) return;
		const pending = parsePendingAutonomousCompletion(raw);
		if (!pending) {
			this.#manager.database.core.metaDelete(key);
			return;
		}
		const binding = this.#manager.database.bindings.getSessionRecord(this.originKey);
		if (
			!binding?.sessionId ||
			binding.sessionId !== pending.sessionId ||
			binding.epoch !== pending.epoch ||
			!this.#manager.database.bindings.getOriginByKey(this.originKey)
		) {
			this.#manager.database.core.metaDelete(key);
			return;
		}
		// A live observer owns its delayed notice; replay only an orphaned completion
		// (for example one recorded before a restart).
		const observer = this.#observer;
		if (
			observer?.sessionId === pending.sessionId &&
			observer.epoch === pending.epoch &&
			observer.batchId === pending.batchId
		)
			return;
		const owedKey = agentRunOwedKey(this.originKey);
		const owedOpRef = agentRunOwedOpRef(this.#manager.database.core.metaGet(owedKey), pending.sessionId, pending.epoch);
		if (owedOpRef !== undefined && this.#owedTurnUnsettled(owedOpRef)) return;
		// A newer foreground run may be active across the restart; only replay on
		// affirmative foreground-idle evidence, retaining the marker otherwise.
		const foreground = this.#current ? "active" : await this.#foregroundActivity(pending.sessionId);
		if (foreground !== "idle" && foreground !== "host_gone") {
			this.#manager.log(
				`agent_run_notice_deferred origin=${this.originKey} session=${pending.sessionId} reason=foreground_${foreground}`,
			);
			return;
		}
		// A dead host took its background jobs with it; a live idle host still needs
		// an affirmative empty job list. Failed or malformed evidence is unknown, not
		// empty: keep the completion marker for a later recovery.
		if (foreground === "idle") {
			let jobs: unknown;
			if (this.#manager.port.runningJobs) {
				try {
					jobs = await this.#manager.port.runningJobs({ sessionId: pending.sessionId, repo: this.#manager.repo });
				} catch (error) {
					this.#manager.log(
						`agent_run_notice_deferred origin=${this.originKey} session=${pending.sessionId} reason=jobs_unknown detail=${safeDiagnostic(error)}`,
					);
					return;
				}
			}
			if (!Array.isArray(jobs)) {
				this.#manager.log(
					`agent_run_notice_deferred origin=${this.originKey} session=${pending.sessionId} reason=jobs_unknown`,
				);
				return;
			}
			if (jobs.length > 0) {
				this.#manager.log(
					`agent_run_notice_deferred origin=${this.originKey} session=${pending.sessionId} jobs=${jobs.length}`,
				);
				return;
			}
		}
		try {
			this.#enqueueAgentRunReport(pending.sessionId, pending.batchId, owedOpRef !== undefined, "agent_end");
		} catch (error) {
			this.#manager.log(
				`agent_run_notice_failed origin=${this.originKey} session=${pending.sessionId} detail=${safeDiagnostic(error)}`,
				"warn",
			);
		}
	}

	/** Queue the agent-run report, consuming owed debt in the same transaction. */
	#enqueueAgentRunReport(sessionId: string, batchId: string, owed: boolean, reason: string): void {
		const owedKey = agentRunOwedKey(this.originKey);
		const origin = this.#manager.database.bindings.getOriginByKey(this.originKey);
		if (!origin) throw new Error("agent run notice has no bound origin");
		const messageId = `agent-run/${sessionId}/${batchId}`;
		const localizedNotice = this.#manager.localizationResolver.render(
			"notice.agent_run",
			undefined,
			this.#manager.database.inbox.latestHumanBody(this.originKey),
		);
		const pendingKey = pendingAutonomousCompletionKey(this.originKey);
		const coalesced = this.#manager.database.transaction((tx) => {
			if (owed) this.#manager.database.core.metaDelete(owedKey);
			const pending = parsePendingAutonomousCompletion(this.#manager.database.core.metaGet(pendingKey));
			if (pending?.sessionId === sessionId && pending.batchId === batchId)
				this.#manager.database.core.metaDelete(pendingKey);
			if (this.#manager.database.inbox.hasPendingAgentRunNotice(this.originKey)) return true;
			if (this.#manager.database.inbox.messageExists(messageId)) return true;
			const enqueued = this.#manager.database.inbox.enqueue(tx, {
				messageId,
				originKey: this.originKey,
				originRefJson: JSON.stringify(origin),
				body: localizedNotice,
				source: "lane_report",
				receivedAt: new Date(this.#manager.now()).toISOString(),
			});
			if (!enqueued) throw new Error("agent run notice was not enqueued");
			return false;
		});
		this.#manager.log(
			`agent_run_notice_${coalesced ? "coalesced" : "enqueued"} origin=${this.originKey} session=${sessionId}${coalesced ? "" : ` messageId=${messageId}`}${reason === "agent_end" ? "" : ` reason=${reason}`}`,
		);
		// Queue admission after this mailbox transition, like work-lane reports.
		void this.#manager.notifyInbound(this.originKey).catch(() => {});
	}

	async sweepObserver(now: number): Promise<void> {
		const observer = this.#observer;
		if (!observer) return;
		// A discovery-only observer is passive until exact discovery resolves it;
		// polling it here would replace the snapshot optimization with cold reads.
		if (observer.discovery && !observer.active && observer.firstEndAt === undefined) return;
		if (this.#hostStopping(observer.sessionId)) {
			await this.#closeObserver("host_terminated");
			return;
		}
		const binding = this.#manager.database.bindings.getSessionRecord(this.originKey);
		if (
			binding?.sessionId !== observer.sessionId ||
			binding.epoch !== observer.epoch ||
			observer.generation !== this.#manager.brokerGeneration
		) {
			await this.#closeObserver("binding_changed");
			return;
		}
		let running = true;
		try {
			running =
				!this.#manager.port.runningJobs ||
				(await this.#manager.port.runningJobs({ sessionId: observer.sessionId, repo: this.#manager.repo })).length > 0;
		} catch {
			/* Keep observing an unavailable job report, bounded by the hard cap. */
		}
		let active = true;
		try {
			const live = await this.#manager.port.liveness?.({ sessionId: observer.sessionId, repo: this.#manager.repo });
			if (live?.live === false || live?.disowned) {
				if (live.live === false) this.#reportOwedOnHostExit(observer.sessionId, "host_gone");
				if (observer.firstEndAt !== undefined) await this.#persistObserverNoticeBeforeClose(observer);
				await this.#closeObserver("host_terminated");
				return;
			}
			active = live?.activity?.state !== "idle";
			if (active && live?.live === true && !live.disowned) {
				this.#recordObserverDiscoveryActive(
					observer.sessionId,
					observer.epoch,
					live.activity?.at ?? now,
					live.hostIncarnation,
				);
			}
			if ((!observer.tail || observer.lost) && active && live?.activity && !this.#current) {
				// A start can fall in the disconnect gap. A working host with no
				// gateway owner is sufficient to infer autonomous work in progress.
				observer.active = true;
				observer.tail?.setObserving(true);
			}
			if ((!observer.tail || observer.lost) && observer.active && !active && !this.#current)
				await this.#observerLifecycle("agent_end", false, true);
			if (
				(!observer.tail || observer.lost) &&
				observer.firstEndAt === undefined &&
				!observer.active &&
				!running &&
				live?.activity?.state === "idle" &&
				!this.#current &&
				this.#owesReport(observer)
			) {
				// A yielded turn's continuation may have run while nothing was watching
				// (downtime or a relay gap): the host is affirmatively idle with no jobs
				// left, so infer its end. Unknown activity is not idle. The inferred end
				// goes through the notice delay, so a continuation that is only about to
				// start supersedes it with its own lifecycle (#993).
				observer.active = true;
				await this.#observerLifecycle("agent_end", false, true);
			}
		} catch {
			/* Liveness unavailable: retain observation until the hard cap. */
		}
		if (running || active || observer.active)
			observer.until = Math.min(now + AGENT_RUN_GRACE_MS, observer.settledAt + AGENT_RUN_MAX_MS);
		if (observer.firstEndAt !== undefined && observer.noticeTimer === undefined) {
			try {
				await this.#noticeAgentRun(observer);
			} catch (error) {
				this.#manager.log(
					`agent_run_notice_failed origin=${this.originKey} session=${observer.sessionId} detail=${safeDiagnostic(error)}`,
					"warn",
				);
			}
		}
		if (now >= observer.until && (observer.noticeTimer === undefined || now >= observer.settledAt + AGENT_RUN_MAX_MS)) {
			await this.#closeObserver("grace_expired");
			return;
		}
		if (!observer.tail) {
			try {
				observer.tail = await this.#attachTail(observer.sessionId, observer.epoch, false, true);
				observer.tail.setObserving(true);
				this.#manager.log(
					`agent_run_observer_open origin=${this.originKey} session=${observer.sessionId} reason=reattach`,
				);
			} catch (error) {
				this.#manager.log(
					`agent_run_observer_lost origin=${this.originKey} session=${observer.sessionId} reason=attach detail=${safeDiagnostic(error)}`,
					"warn",
				);
			}
		}
	}

	#hostStopping(sessionId: string): boolean {
		return (
			this.#hostTerminatingSessionId === sessionId ||
			(this.#current?.sessionId === sessionId &&
				(this.#current.stallHostTerminated === true || this.#current.stallHostTerminating === true))
		);
	}

	async #attachTail(
		sessionId: string,
		epoch: number,
		retired: boolean,
		observing = false,
		passive = false,
	): Promise<TailHandle> {
		if (this.#observer && (this.#observer.sessionId !== sessionId || this.#observer.epoch !== epoch))
			await this.#closeObserver("binding_changed");
		if (!retired && !observing) this.#fenceObserverDiscovery();
		// Reuse without awaiting another slot inside the origin mailbox.
		// Transport callbacks carry the turn identity captured at receipt.
		if (!retired && !observing && this.#observer?.tail) return this.#observer.tail;
		const generation = this.#manager.brokerGeneration;
		// Callbacks are fenced by the handle they came from: a late callback from
		// a handle this turn no longer holds (or a previous turn's handle on the
		// same session) must never act on the current binding.
		let self: TailHandle | undefined;
		const activity = { version: 0 };
		const owns = (bound: BoundTurn | undefined): bound is BoundTurn => bound !== undefined && bound.tail === self;
		const handle = await this.#manager.port.attachTail({
			sessionId,
			brokerGeneration: generation,
			repo: this.#manager.repo,
			originKey: this.originKey,
			priority: passive ? "passive" : retired || observing ? "retired" : "current",
			onObserverLifecycle: retired
				? undefined
				: async (kind, correlated) => {
						const observer = this.#observer;
						// A gateway-owned boundary before observation was armed carries no
						// autonomous state and needs only the ordinary turn callback.
						if (!observer && correlated) return;
						await this.enqueue(async () => {
							if (
								(observer && this.#observer === observer) ||
								(!observer &&
									this.#observer?.sessionId === sessionId &&
									this.#observer.epoch === epoch &&
									this.#observer.generation === generation)
							)
								await this.#observerLifecycle(kind, correlated);
							else if (
								!observer &&
								!correlated &&
								owns(this.#current) &&
								!this.#current.detached &&
								this.#current.sessionId === sessionId &&
								this.#current.epoch === epoch &&
								this.#current.brokerGeneration === generation
							) {
								// An agent-owned run can start right after the current run yields,
								// before the owned terminal frame settles the turn and arms the
								// observer. Keep its lifecycle for that observer instead of
								// dropping the continuation's report (#993).
								this.#current.earlyAgentRunLifecycle = [...(this.#current.earlyAgentRunLifecycle ?? []), kind];
								this.#manager.log(
									`agent_run_lifecycle_buffered origin=${this.originKey} session=${sessionId} kind=${kind}`,
								);
							} else
								this.#manager.log(
									`agent_run_observer_lost origin=${this.originKey} session=${sessionId} reason=lifecycle_discarded kind=${kind}`,
									"warn",
								);
						});
					},
			onClosed: () => {
				if (self && this.#observer?.tail === self) this.#observerLost("evicted", true);
			},
			// Awaited on purpose: the handle delivers frames in order, each one's
			// side effects (ledger, delivery, terminal) before the next. The handle
			// never calls back from inside a mailbox turn, so re-entrancy is safe.
			onFrame: async (frame) => {
				if (
					!frame.idle ||
					frame.assistantText !== undefined ||
					frame.payload.toolCallStarted === true ||
					ownedTerminalFrame(frame)
				)
					activity.version += 1;
				await this.enqueue(async () => {
					const bound = this.#findBound(sessionId, epoch, generation);
					if (bound && (!owns(bound) || bound.detached || frame.receiptOpRef !== bound.turn.opRef)) return;
					await this.#onTailFrame(sessionId, epoch, generation, retired, frame);
				});
			},
			onRelayLost: ({ opRef }) => {
				void this.enqueue(async () => {
					const bound = this.#findBound(sessionId, epoch, generation);
					if (bound && bound.turn.opRef !== opRef) return;
					if (self && this.#observer?.tail === self) this.#observerLost("transport", false);
					if (!owns(bound) || bound.turn.opRef !== opRef) return;
					await this.#onRelayLost(sessionId, epoch, generation, retired, false);
				}).catch((error: unknown) =>
					this.#manager.log(
						`persona_relay_lost_failed origin=${this.originKey} detail=${safeDiagnostic(error)}`,
						"error",
					),
				);
			},
			onRelayDead: ({ opRef }) => {
				void this.enqueue(async () => {
					const bound = this.#findBound(sessionId, epoch, generation);
					if (bound && bound.turn.opRef !== opRef) return;
					if (self && this.#observer?.tail === self) this.#observerLost("dead", true);
					if (!owns(bound) || bound.turn.opRef !== opRef) return;
					await this.#onRelayLost(sessionId, epoch, generation, retired, true);
				}).catch((error: unknown) =>
					this.#manager.log(
						`persona_relay_dead_failed origin=${this.originKey} detail=${safeDiagnostic(error)}`,
						"error",
					),
				);
			},
			onStall: ({ elapsedMs }) => {
				void this.enqueue(async () => {
					if (!owns(this.#findBound(sessionId, epoch, generation))) return;
					await this.#onStall(sessionId, epoch, generation, retired, elapsedMs);
				}).catch(() => {});
			},
			onReverseRequest: async (input) => {
				await this.enqueue(async () => {
					if (!owns(this.#findBound(sessionId, epoch, generation)) && this.#observer?.tail !== self) return;
					await this.#onReverseRequest(sessionId, epoch, generation, retired, input, self!);
				}).catch((error: unknown) =>
					this.#manager.log(
						`persona_reverse_request_failed origin=${this.originKey} detail=${safeDiagnostic(error)}`,
						"error",
					),
				);
			},
			onDiagnostic: (line, level) => this.#manager.log(line, level),
		});
		self = handle;
		this.#tailActivityVersions.set(handle, activity);
		return handle;
	}

	/**
	 * A turn can fail AFTER it wrote its answer: a tool call that times out
	 * ends the whole run (#210), and a relay that went dark mid-turn never
	 * showed the reply. When no assistant text reached the consumer, read the
	 * transcript for a row written since this turn dispatched. A reply already
	 * shown on the tail is not re-read: it was delivered (or deliberately not).
	 */
	async #recoverFailedTurnAnswer(bound: BoundTurn): Promise<string | undefined> {
		const port = this.#manager.port;
		const heldProvenance =
			bound.lastAssistantHeld === true ||
			this.#manager.database.core.metaGet(heldOutputKey(bound.turn.opRef)) !== undefined;
		if (heldProvenance && bound.lastAssistantText !== undefined)
			return (await this.#lastAssistantIsAnswering(bound)) ? bound.lastAssistantText : undefined;
		if (bound.replyVisible || bound.lastAssistantText !== undefined) return undefined;
		if (!port.fetchAssistantSince || bound.dispatchedAtMs === undefined) return undefined;
		try {
			const found = await port.fetchAssistantSince({
				sessionId: bound.sessionId,
				repo: this.#manager.repo,
				notBeforeMs: bound.dispatchedAtMs,
				...this.#liveRelay(bound),
			});
			const text = found?.text?.trim();
			if (!text || !found) return undefined;
			// A transcript row without a concluded stop reason is not a terminal
			// answer: never publish held partial narration as the failed turn's reply.
			if (found.stopReason !== "stop") return undefined;
			this.#manager.log(
				`failed_turn_answer_recovered origin=${this.originKey} epoch=${bound.epoch} opRef=${bound.turn.opRef} chars=${text.length}`,
			);
			return text;
		} catch (error) {
			this.#manager.log(
				`failed_turn_answer_probe_failed origin=${this.originKey} epoch=${bound.epoch} opRef=${bound.turn.opRef} detail=${safeDiagnostic(error)}`,
			);
			return undefined;
		}
	}

	/**
	 * Reads the turn's last spoken assistant row when its operation-owned result is
	 * no longer recoverable. Transcript rows are not operation receipts, so this is
	 * only the last resort before posting a placeholder notice. The row must fall
	 * inside this turn's startedAt..terminalAt interval: a settled turn can share its
	 * session with a later turn, and that turn's answer must never be attributed to
	 * this one. The lower bound is strict because the floor and transcript rows use
	 * the host clock: the default skew tolerance would admit an earlier turn's answer
	 * stamped just before startedAt, which preferSpoken prefers over a current silent row.
	 */
	async #recoverTerminalTextFromTranscript(input: {
		readonly sessionId: string;
		readonly opRef: string;
		readonly epoch: number;
		readonly notBeforeMs: number | undefined;
		readonly notAfterMs: number | undefined;
		readonly relay?: TailHandle;
	}): Promise<string | undefined> {
		const port = this.#manager.port;
		if (
			!port.fetchAssistantSince ||
			input.notBeforeMs === undefined ||
			typeof input.notAfterMs !== "number" ||
			!Number.isFinite(input.notAfterMs) ||
			input.notAfterMs <= 0
		)
			return undefined;
		// A row that delivery would drop must not hide an earlier answer.
		const trigger = this.#manager.database.inbox.turnRow(input.opRef);
		const deliverable = isSpeechGated(trigger) ? isSpeechGatedDeliverableReply : isDeliverableReply;
		try {
			const found = await port.fetchAssistantSince({
				sessionId: input.sessionId,
				repo: this.#manager.repo,
				notBeforeMs: input.notBeforeMs,
				notAfterMs: input.notAfterMs,
				preferSpoken: true,
				strictLowerBound: true,
				deliverable,
				...(input.relay ? { relay: input.relay } : {}),
			});
			const text = found?.text;
			if (typeof text !== "string" || !deliverable(text)) return undefined;
			this.#manager.log(
				`terminal_text_transcript_recovered origin=${this.originKey} epoch=${input.epoch} opRef=${input.opRef} chars=${text.length}`,
			);
			return text;
		} catch (error) {
			this.#manager.log(
				`terminal_text_transcript_probe_failed origin=${this.originKey} epoch=${input.epoch} opRef=${input.opRef} detail=${safeDiagnostic(error)}`,
			);
			return undefined;
		}
	}

	/**
	 * Check if the turn's last assistant message has stopReason "stop",
	 * indicating the agent properly concluded and did not have an error.
	 * Returns true if the last message is confirmed to end with stopReason "stop",
	 * false if it has a different stopReason, and undefined if unreadable.
	 */
	async #lastAssistantIsAnswering(bound: BoundTurn): Promise<boolean | undefined> {
		const port = this.#manager.port;
		if (!port.fetchAssistantSince || bound.dispatchedAtMs === undefined) return undefined;
		try {
			const found = await port.fetchAssistantSince({
				sessionId: bound.sessionId,
				repo: this.#manager.repo,
				notBeforeMs: bound.dispatchedAtMs,
				...this.#liveRelay(bound),
			});
			// Correlate with the text from the tail to ensure we're looking at the same message
			if (!found || found.text !== bound.lastAssistantText) return undefined;
			return found.stopReason === "stop";
		} catch (error) {
			this.#manager.log(
				`stall_last_assistant_probe_failed origin=${this.originKey} epoch=${bound.epoch} opRef=${bound.turn.opRef} detail=${safeDiagnostic(error)}`,
			);
			return undefined;
		}
	}

	/**
	 * A platform message started this turn or was confirmed steered into it. Only
	 * then can a lost reply be answered by sending the request again; a steer still
	 * awaiting its outcome may yet become fresh input of its own.
	 */
	#humanRequestInTurn(opRef: string): boolean {
		return this.#manager.database.inbox
			.turnRows(opRef)
			.some((row) => row.source === "platform" && (row.turn_role === "trigger" || row.turn_state === "done"));
	}

	/** True while `bound` is still this actor's current or retired turn and the actor runs. */
	#stillTracked(bound: BoundTurn): boolean {
		return (
			!this.#stopped &&
			!this.#manager.stopped &&
			(this.#current === bound || this.#retired.get(retiredKey(bound)) === bound)
		);
	}

	/** Stops a current operation only after its live tail stayed silent and status remained nonterminal past the hard bound. */
	async #terminateStalledTurn(bound: BoundTurn): Promise<boolean> {
		if (!this.#stillTracked(bound) || this.#current !== bound || bound.retired || !bound.statusRecheckAfterStall)
			return false;
		const tail = bound.tail;
		const activityVersion = bound.stallActivityVersion;
		const canTerminate = () =>
			this.#stillTracked(bound) &&
			this.#current === bound &&
			!bound.retired &&
			bound.statusRecheckAfterStall &&
			tail !== undefined &&
			bound.tail === tail &&
			activityVersion !== undefined &&
			this.#tailActivityVersions.get(tail)?.version === activityVersion;
		if (!canTerminate()) {
			this.#clearStallReconciliation(bound);
			return false;
		}
		const port = this.#manager.port;
		if (!port.terminateHost) {
			if (!bound.stallTerminationWarningLogged) {
				this.#manager.log(
					`stalled_turn_cutoff_unavailable origin=${this.originKey} opRef=${bound.turn.opRef} reason=host_termination_unsupported`,
					"error",
				);
				bound.stallTerminationWarningLogged = true;
			}
			return false;
		}
		let jobs: string | undefined;
		if (port.runningJobs) {
			try {
				const running = await port.runningJobs({ sessionId: bound.sessionId, repo: this.#manager.repo });
				if (running.length > 0)
					jobs = `count=${running.length} jobs=${JSON.stringify(running.map((job) => `${job.type}:${job.id}:${job.label}`))}`;
			} catch (error) {
				jobs = `count=unknown detail=${safeDiagnostic(error)}`;
			}
		}
		if (!canTerminate()) {
			this.#clearStallReconciliation(bound);
			return false;
		}
		// Read the stopReason proof while the host can still serve the transcript.
		const concluded = bound.lastAssistantText !== undefined && (await this.#lastAssistantIsAnswering(bound)) === true;
		if (!canTerminate()) {
			this.#clearStallReconciliation(bound);
			return false;
		}
		const authorizeTermination = async () => {
			if (!canTerminate()) return false;
			try {
				const latest = await this.#statusOf(bound);
				return canTerminate() && latest.status.status !== "unknown" && !isTerminalStatus(latest.status.status);
			} catch {
				// An unreadable final status is not proof that the accepted operation is gone.
				return false;
			}
		};
		const exitOwner = stalledExitOwner(this.#manager.database, {
			opRef: bound.turn.opRef,
			originKey: this.originKey,
			sessionId: bound.sessionId,
			epoch: bound.epoch,
			repo: this.#manager.repo,
		});
		if (!exitOwner) return false;
		const answerKey = stalledAnswerKey(bound.turn.opRef);
		if (concluded)
			this.#manager.database.core.metaSet(
				answerKey,
				JSON.stringify({ ...exitOwner, stopReason: "stop", text: bound.lastAssistantText }),
			);
		else this.#manager.database.core.metaDelete(answerKey);
		let result: TerminateHostOutcome;
		try {
			result = await port.terminateHost({
				sessionId: bound.sessionId,
				repo: this.#manager.repo,
				shouldTerminate: authorizeTermination,
			});
		} catch (error) {
			if (!bound.stallTerminationWarningLogged) {
				this.#manager.log(
					`stalled_turn_cutoff_unavailable origin=${this.originKey} opRef=${bound.turn.opRef} detail=${safeDiagnostic(error)}`,
					"error",
				);
				bound.stallTerminationWarningLogged = true;
			}
			return false;
		}
		if (result.outcome === "terminating") {
			bound.stallExitOwner ??= exitOwner;
			bound.stallHostTerminating = true;
			if (this.#hostTerminatingSessionId !== bound.sessionId) {
				this.#hostTerminatingSessionId = bound.sessionId;
				this.#manager.log(
					`stalled_turn_host_terminating origin=${this.originKey} opRef=${bound.turn.opRef} session=${bound.sessionId} pid=${result.pid}`,
					"warn",
				);
			}
			this.#scheduleHostTerminationRecheck(bound.sessionId);
			let latest: StatusReport;
			try {
				latest = await this.#statusOf(bound);
			} catch (error) {
				if (!this.#stopped && !this.#manager.stopped) {
					this.#manager.log(
						`stalled_turn_shutdown_status_unavailable origin=${this.originKey} opRef=${bound.turn.opRef} detail=${safeDiagnostic(error)}`,
						"warn",
					);
					this.#scheduleStatusRecheck(bound);
				}
				return false;
			}
			if (isTerminalStatus(latest.status.status)) {
				await this.#reconcileBound(bound, latest);
				return true;
			}
			this.#scheduleStatusRecheck(bound);
			return false;
		}
		if (result.outcome === "refused" && result.reason === "termination_guard_rejected") {
			if (!canTerminate()) this.#clearStallReconciliation(bound);
			return false;
		}
		if (result.outcome !== "terminated" && result.outcome !== "already_gone") {
			if (!bound.stallTerminationWarningLogged) {
				this.#manager.log(
					`stalled_turn_cutoff_unavailable origin=${this.originKey} opRef=${bound.turn.opRef} outcome=${result.outcome}`,
					"error",
				);
				bound.stallTerminationWarningLogged = true;
			}
			return false;
		}
		// Persist before observer, tail, status or lifecycle cleanup can yield.
		if (!persistStalledExit(this.#manager.database, bound.stallExitOwner ?? exitOwner, result.outcome)) return false;
		this.#reportOwedOnHostExit(bound.sessionId, "gateway_exit");
		const firstHostTermination = !bound.stallHostTerminated;
		bound.stallHostTerminated = true;
		if (this.#observer?.sessionId === bound.sessionId) await this.#closeObserver("host_terminated");
		if (this.#hostSessionId === bound.sessionId) this.#hostSessionId = undefined;
		if (firstHostTermination) {
			this.#manager.hostFreed();
			this.#manager.log(
				`stalled_turn_host_terminated origin=${this.originKey} opRef=${bound.turn.opRef} session=${bound.sessionId} outcome=${result.outcome}`,
				"warn",
			);
		}
		if (firstHostTermination && jobs && result.outcome === "terminated")
			this.#manager.log(
				`stalled_turn_jobs_lost origin=${this.originKey} opRef=${bound.turn.opRef} session=${bound.sessionId} ${jobs}`,
				"warn",
			);
		let latest: StatusReport;
		try {
			latest = await this.#statusOf(bound);
		} catch (error) {
			if (!this.#stopped && !this.#manager.stopped) {
				this.#manager.log(
					`stalled_turn_post_stop_status_unavailable origin=${this.originKey} opRef=${bound.turn.opRef} detail=${safeDiagnostic(error)}`,
					"warn",
				);
				this.#scheduleStatusRecheck(bound);
			}
			return false;
		}
		if (latest.operationRef !== bound.turn.opRef || isTerminalStatus(latest.status.status)) {
			await this.#reconcileBound(bound, latest);
			return true;
		}
		if (!canTerminate()) return false;
		this.#manager.log(
			`stalled_turn_cutoff origin=${this.originKey} epoch=${bound.epoch} opRef=${bound.turn.opRef} session=${bound.sessionId} elapsedMs=${this.#manager.now() - (bound.stallStartedAtMs ?? this.#manager.now())} outcome=${result.outcome} status=${latest.status.status}`,
			"warn",
		);
		await this.#closeTerminatedStalledTurn(bound);
		return true;
	}

	/**
	 * The relay that owned the running turn died. Whatever the host streamed
	 * while it was down is gone (content is best-effort by host contract), so
	 * the turn settles from status and the original result; the handle itself
	 * reopens for commands. A retired hold is left for the status reconcile.
	 */
	async #onRelayLost(
		sessionId: string,
		epoch: number,
		brokerGeneration: number,
		retired: boolean,
		dead: boolean,
	): Promise<void> {
		const bound = this.#findBound(sessionId, epoch, brokerGeneration);
		if (!bound) return;
		if (dead) {
			// The handle closed itself and will not reopen: every later status read
			// goes through the CLI, and a later reconcile may attach a fresh relay
			// for commands. Keeping a closed handle here made status throw forever.
			bound.tail = undefined;
			bound.detached = true;
			// Record first-outage time on relay death to detect unresponsive relays (#766).
			// This ensures statusOf records evidence even on the CLI-only path after detach.
			const trackerKey = relayUnavailableTrackerKey(bound.turn.opRef);
			if (this.#manager.database.core.metaGet(trackerKey) === undefined) {
				this.#manager.database.core.metaSet(trackerKey, this.#manager.now().toString());
			}
		}
		if (!bound.tailEvidenceUnavailable) {
			bound.tailEvidenceUnavailable = true;
			this.#manager.log(
				`recovery_hold origin=${this.originKey} epoch=${epoch} opRef=${bound.turn.opRef} reason=${dead ? "relay_dead" : "relay_lost_mid_turn"}`,
				"warn",
			);
			if (retired || bound.retired)
				this.#manager.log(
					`retired_hold originKey=${this.originKey} epoch=${epoch} opRef=${bound.turn.opRef} reason=relay_lost`,
					"warn",
				);
		}
		await this.#reconcileBound(bound);
	}

	#recordStaleOutput(bound: BoundTurn): void {
		const now = this.#manager.now();
		if (bound.staleOutput) {
			bound.staleOutput.count++;
			bound.staleOutput.lastAt = now;
			return;
		}
		bound.staleOutput = { count: 1, firstAt: now, lastAt: now };
		this.#manager.log(
			`stale_output originKey=${this.originKey} epoch=${bound.epoch} session=${bound.sessionId} action=start count=1 first=${new Date(now).toISOString()}`,
			"warn",
		);
	}

	#flushStaleOutput(bound: BoundTurn, reason: string): void {
		const staleOutput = bound.staleOutput;
		if (!staleOutput) return;
		bound.staleOutput = undefined;
		this.#manager.log(
			`stale_output originKey=${this.originKey} epoch=${bound.epoch} session=${bound.sessionId} action=stop count=${staleOutput.count} first=${new Date(staleOutput.firstAt).toISOString()} last=${new Date(staleOutput.lastAt).toISOString()} reason=${reason}`,
			"warn",
		);
	}

	async #onTailFrame(
		sessionId: string,
		epoch: number,
		brokerGeneration: number,
		retired: boolean,
		frame: TailFrame,
	): Promise<void> {
		const bound = this.#findBound(sessionId, epoch, brokerGeneration);
		if (!bound) {
			if (frame.payload.toolCallStarted === true || frame.assistantText)
				this.#manager.log(
					`tail_frame_unbound origin=${this.originKey} epoch=${epoch} session=${sessionId} kind=${frame.rawKind} event=${frame.eventId ?? "unidentified"}`,
					"warn",
				);
			return;
		}
		// The tail marks every user row as a steer candidate; only the echo of a
		// human message this turn injected is one (consumed once).
		if (frame.steerEcho) {
			const echoed = messageText(frame.payload.content)?.trim();
			let human = false;
			const replay = frame.eventId !== undefined && bound.seenUserEventIds.has(frame.eventId);
			if (frame.eventId !== undefined) bound.seenUserEventIds.add(frame.eventId);
			if (!replay && echoed !== undefined) {
				for (const [clientRef, text] of bound.humanSteerTexts) {
					if (text !== echoed) continue;
					bound.humanSteerTexts.set(clientRef, undefined);
					human = true;
					break;
				}
			}
			if (!human) frame = { ...frame, steerEcho: false };
		}
		if ((bound.retired || retired) && !bound.answerWanted) {
			if (frame.assistantText) this.#recordStaleOutput(bound);
		} else {
			// Tail activity after a stall resumes the ordinary live path. If it goes
			// quiet again, the tail will raise another stall and restart status checks.
			// An uncorrelated end is a session broadcast, not the turn's activity: it
			// only wakes a status reconcile and leaves the stall path armed.
			if (!bound.stallHostTerminated && !bound.stallHostTerminating && (!frame.idle || ownedTerminalFrame(frame)))
				this.#clearStallReconciliation(bound);
			if (frame.assistantText && !frame.steerEcho) bound.lastAssistantText = frame.assistantText;
			if (frame.rawKind === "tool_execution_end") bound.endedAtToolBoundary = true;
			else if (frame.rawKind === "message_end" && frame.payload.role === "assistant") bound.endedAtToolBoundary = false;
			if (frame.rawKind === "tool_execution_start" || frame.payload.toolCallStarted === true)
				bound.hadToolActivity = true;
			if (frame.rawKind === "tool_execution_start")
				bound.openTool = {
					name: typeof frame.payload.toolName === "string" ? frame.payload.toolName : "tool",
					startedAtMs: this.#manager.now(),
				};
			else if (frame.rawKind === "tool_execution_end") bound.openTool = undefined;
			const replyVisible = await bound.lifecycle.onFrame?.({ ...bound, frame });
			if (frame.assistantText && !frame.steerEcho) {
				bound.lastAssistantHeld = replyVisible === "held";
				const heldKey = heldOutputKey(bound.turn.opRef);
				if (replyVisible === "held") this.#manager.database.core.metaSet(heldKey, "1");
				else if (replyVisible === true) this.#manager.database.core.metaDelete(heldKey);
			}
			if (replyVisible === true) bound.replyVisible = true;
			if (!bound.lifecycle.onFrame && frame.assistantText && frame.eventId && !frame.steerEcho) {
				const key = `${sessionId}:${frame.eventId}`;
				if (!this.#deliveredEvents.has(key)) {
					this.#deliveredEvents.add(key);
					if (this.#deliveredEvents.size > 512)
						this.#deliveredEvents.delete(this.#deliveredEvents.values().next().value!);
					await this.#manager.emitAssistant({
						originKey: this.originKey,
						sessionId,
						eventId: frame.eventId,
						deliveryId: deterministicInterimDeliveryId(
							this.originKey,
							bound.turn.triggerMessageId,
							frame.assistantText,
							0,
						),
						text: frame.assistantText,
					});
					bound.replyVisible = true;
				}
			}
		}
		// Only the owned relay's correlated agent_end/agent_failed proves the turn's
		// content stream is complete. The tail admits correlated frames only when
		// they match this turn, but it passes uncorrelated lifecycle ends through as
		// idle broadcasts: those reach every relay on the session, including one that
		// never saw the final message. Like an `idle` activity broadcast, such an end
		// only wakes a status reconcile. Treating it as tail evidence settled the turn
		// with its last mid-work line as the answer (#228).
		const ownedTerminal = ownedTerminalFrame(frame);
		if (ownedTerminal && !bound.tailEvidenceUnavailable) {
			bound.tailTerminalObserved = true;
			if (frame.rawKind === "agent_end" && bound.endedAtToolBoundary === true) this.#recordToolBoundaryEnd(bound);
		}
		if (ownedTerminal || frame.idle) await this.#reconcileBound(bound);
	}

	/**
	 * The run ended on a tool result with no reply after it: a likely yield to
	 * background work (#993). Persist that provenance before settlement can
	 * await, so a gateway that stops first still recognises the yield on
	 * recovery; settlement re-checks the receipt, and completing the trigger
	 * clears it.
	 */
	#recordToolBoundaryEnd(bound: BoundTurn): void {
		if (bound.retired || this.#current !== bound) return;
		this.#manager.database.core.metaSet(toolBoundaryEndKey(bound.turn.opRef), "1");
	}

	/** A durable marker records that this operation yielded, or likely did (#993). */
	#yieldRecorded(sessionId: string, epoch: number, opRef: string): boolean {
		const core = this.#manager.database.core;
		return (
			agentRunOwedOpRef(core.metaGet(agentRunOwedKey(this.originKey)), sessionId, epoch) === opRef ||
			core.metaGet(toolBoundaryEndKey(opRef)) !== undefined
		);
	}

	async #onStall(
		sessionId: string,
		epoch: number,
		brokerGeneration: number,
		retired: boolean,
		elapsedMs: number,
	): Promise<void> {
		const bound = this.#findBound(sessionId, epoch, brokerGeneration);
		if (!bound) return;
		this.#manager.log(`stall_alert originKey=${this.originKey} sessionId=${sessionId} silentMs=${elapsedMs}`, "warn");
		// Observation uncertainty does not retire a turn or revoke its tracking.
		// Keep the same owner on the guarded status/cancellation path.
		if (!bound.retired && !retired) {
			bound.statusRecheckAfterStall = true;
			bound.stallStartedAtMs ??= this.#manager.now();
			bound.stallActivityVersion ??= bound.tail ? this.#tailActivityVersions.get(bound.tail)?.version : undefined;
			try {
				await bound.lifecycle.onStall?.({ ...bound, elapsedMs });
			} catch (error) {
				this.#manager.log(
					`persona_stall_hook_failed origin=${this.originKey} detail=${safeDiagnostic(error)}`,
					"error",
				);
			}
		}
		if (!bound.retired && !retired && this.#current === bound) {
			// A live tail stall is not proof that the accepted operation failed: the
			// host may still finish it. Reconcile status now, and keep polling while
			// the same silent tail reports it in flight. If that never happens, the
			// operation is cut off only after STALLED_TURN_TERMINAL_TIMEOUT_MS; a
			// resumed tail or terminal status takes the ordinary path instead.
			await this.#reconcileBound(bound);
		}
		if (retired || bound.retired) {
			this.#flushStaleOutput(bound, "stall");
			const tail = bound.tail;
			tail?.setTurnRunning(false);
			await tail?.close();
			bound.tail = undefined;
			bound.detached = true;
			// A reopened retired relay cannot own this turn's content. Keep the
			// accepted turn durable and reconcile it by status without reopening
			// the stream that produced the stale-output flood.
			bound.tailEvidenceUnavailable = true;
			// This discarded turn no longer needs a producer. Terminate its host,
			// but retain the accepted row and never infer terminal status from SIGTERM.
			if (!bound.answerWanted) await this.#terminateRetiredSession(sessionId, "stall", bound);
			this.#manager.log(
				`retired_hold originKey=${this.originKey} epoch=${epoch} opRef=${bound.turn.opRef} reason=stall`,
				"warn",
			);
			this.#holdSweeps.delete(bound.turn.opRef);
			await this.#reconcileBound(bound);
		}
	}

	async #onReverseRequest(
		sessionId: string,
		epoch: number,
		brokerGeneration: number,
		_retired: boolean,
		input: {
			id: string;
			connectionId: string;
			capability: string;
			leaseId: string;
			payload: { method: string; payload: unknown };
		},
		tail: TailHandle,
	): Promise<void> {
		const bound = this.#findBound(sessionId, epoch, brokerGeneration);
		if (!bound || bound.tail !== tail || !this.#manager.onReverseRequest) {
			// Nobody will ever answer this request; tell gjc now instead of leaving its tool call waiting.
			await tail
				.sendReverseResponse({
					id: input.id,
					connectionId: input.connectionId,
					leaseId: input.leaseId,
					error: { code: "unavailable", message: "no bound turn for this reverse request" },
				})
				.catch(() => {});
			return;
		}
		if (input.payload.method === "permission.request") bound.permissionRequestObserved = true;
		// Extract the trigger author ID from the bound turn
		const trigger = this.#manager.database.inbox.turnRow(bound.turn.opRef);
		const triggerAuthorId = trigger?.engagement_json
			? (JSON.parse(trigger.engagement_json) as { authorId?: string }).authorId
			: undefined;
		await this.#manager.onReverseRequest({
			originKey: this.originKey,
			sessionId,
			triggerAuthorId,
			tail,
			input,
		});
	}

	/**
	 * `turn.result` for a bound turn: on the owned relay when it is live, and
	 * on the CLI (the authoritative recovery transport) when the relay is gone,
	 * between reopens, or refuses the read. A transport failure on the relay is
	 * never a verdict about the operation.
	 */
	/** The bound turn's relay while it is attached; reads fall back to the CLI on their own when it tears. */
	#liveRelay(bound: BoundTurn): { relay?: TailHandle } {
		return bound.tail && !bound.detached ? { relay: bound.tail } : {};
	}

	async #statusOf(bound: BoundTurn): Promise<StatusReport> {
		const base = { sessionId: bound.sessionId, repo: this.#manager.repo, opRef: bound.turn.opRef };
		const tail = bound.tail && !bound.detached ? bound.tail : undefined;
		if (!tail) return await this.#manager.port.status(base);
		const epoch = tail.connectionEpoch;
		// An attached relay with no connection lost its stream: the outage streak starts now (#969).
		if (epoch === undefined) {
			this.#recordRelayUnavailable(bound, "stream_lost");
			return await this.#manager.port.status(base);
		}
		// A closed relay is not retried until this handle reconnects under a new epoch (#969).
		if (bound.relayDown?.tail === tail && bound.relayDown.epoch === epoch) return await this.#manager.port.status(base);
		try {
			const report = await this.#manager.port.status({ ...base, relay: tail });
			// Clear relay unavailable tracker on successful relay/status answer (#766)
			this.#manager.database.core.metaDelete(relayUnavailableTrackerKey(bound.turn.opRef));
			return report;
		} catch (error) {
			if (!isRelayTransportFailure(error)) throw error;
			// Only a confirmed closure skips the epoch; a timed-out read leaves the stream open, so the next read re-probes.
			if (error instanceof RelayClosedError) bound.relayDown = { tail, epoch };
			this.#recordRelayUnavailable(bound, safeDiagnostic(error));
			return await this.#manager.port.status(base);
		}
	}

	/**
	 * Track relay unavailable evidence to detect unresponsive relays on live hosts (#766).
	 * Records only the first unavailable timestamp of the streak; it is cleared on a
	 * successful relay/status answer and scoped per op so it cannot leak.
	 */
	#recordRelayUnavailable(bound: BoundTurn, detail: string): void {
		const trackerKey = relayUnavailableTrackerKey(bound.turn.opRef);
		if (this.#manager.database.core.metaGet(trackerKey) !== undefined) return;
		this.#manager.database.core.metaSet(trackerKey, this.#manager.now().toString());
		this.#manager.log(
			`status_relay_unavailable origin=${this.originKey} opRef=${bound.turn.opRef} detail=${detail}`,
			"warn",
		);
	}

	async #reconcileBound(bound: BoundTurn, knownReport?: StatusReport): Promise<void> {
		if (this.#stopped || this.#manager.stopped) return;
		if (this.#quarantinedTurn(bound.turn.opRef)) return;
		const localRejection = localPreflightRejection(this.#manager.database, bound.turn.opRef);
		if (localRejection) {
			await this.#settleLocalPreflightRejection(bound, localRejection);
			return;
		}
		if (
			!this.#manager.database.inbox.sendAttempted(bound.turn.opRef) &&
			this.#submissionRetryExpired(bound.turn.triggerMessageId)
		) {
			await this.#settleExpiredSubmissionRetry(bound);
			return;
		}
		await this.#retryPendingExitReceiptAck(bound.turn);
		bound.stallHostTerminated = confirmedStalledExit(this.#manager.database, {
			opRef: bound.turn.opRef,
			originKey: this.originKey,
			sessionId: bound.sessionId,
			epoch: bound.epoch,
			repo: this.#manager.repo,
		});
		// A parked dead hold is probed once an hour, not once a sweep: its late
		// terminal is still wanted, its status spawn every minute is not.
		if (knownReport === undefined && !this.#parkedProbeDue(bound)) return;
		let report: StatusReport;
		try {
			report = knownReport ?? (await this.#statusOf(bound));
			this.#recordActivity(bound, report);
		} catch (error) {
			if (this.#stopped || this.#manager.stopped) return;
			// Endpoint/registry loss cannot prove producer exit. Only the separately
			// guarded stalled-host termination permits cutoff without native terminal.
			const state = this.#manager.database.inbox.turnRow(bound.turn.opRef)?.turn_state;
			if ((state === "accepted" || state === "bound") && bound.stallHostTerminated) {
				await this.#closeTerminatedStalledTurn(bound);
				return;
			}
			if (await this.#escalateUnresolvedHold(bound.turn, bound, { status: "unavailable" })) {
				await this.#dispatchNext();
				return;
			}
			if (await this.#parkDeadRetiredHold(bound)) return;
			this.#logRecoveryHoldOnce(bound.turn, "status_unavailable", `detail=${safeDiagnostic(error)}`);
			// A turn no relay will announce the end of must not wait for the 60 s
			// sweep after one unreadable status: keep rechecking at the bounded cadence.
			if (bound.tailEvidenceUnavailable || bound.statusRecheckAfterStall) this.#scheduleStatusRecheck(bound);
			return;
		}
		if (this.#stopped || this.#manager.stopped) return;
		if (bound.stallHostTerminated && report.operationRef !== bound.turn.opRef) {
			this.#logRecoveryHoldOnce(bound.turn, "operation_ref_mismatch");
			this.#scheduleStatusRecheck(bound);
			return;
		}
		// Check for relay unavailable evidence even with "in_flight" status (#766).
		const relayTrackerTs = this.#manager.database.core.metaGet(relayUnavailableTrackerKey(bound.turn.opRef));
		const hasRelayUnavailableEvidence =
			relayTrackerTs !== undefined &&
			this.#manager.now() - Number.parseInt(relayTrackerTs, 10) >= this.#manager.unresolvedHoldMs;
		// Any readable status other than unknown, including an in-flight one held below
		// on relay evidence, breaks the run of unknown reads an abandonment requires.
		if (report.status.status !== "unknown") this.#clearRetiredHoldDeadSince(bound.turn.opRef);
		if (report.status.status === "unknown" || (report.status.status === "in_flight" && hasRelayUnavailableEvidence)) {
			const count = (this.#holdSweeps.get(bound.turn.opRef) ?? 0) + 1;
			this.#holdSweeps.set(bound.turn.opRef, count);
			const state = this.#manager.database.inbox.turnRow(bound.turn.opRef)?.turn_state;
			if ((state === "accepted" || state === "bound") && bound.stallHostTerminated) {
				await this.#closeTerminatedStalledTurn(bound);
				return;
			}
			// Neither a missing acknowledgement nor queue/session observations
			// establish non-admission or authorize a new operation identity.
			if (await this.#escalateUnresolvedHold(bound.turn, bound, { status: report.status.status })) {
				await this.#dispatchNext();
				return;
			}
			// Only an unknown op is eligible: an in-flight one may still be mutating the workspace (#772).
			if (report.status.status === "unknown" && (await this.#parkDeadRetiredHold(bound))) return;
			const reason =
				report.status.status === "unknown" ? "operation_state_unknown" : "relay_unavailable_holds_in_flight";
			this.#logRecoveryHoldOnce(bound.turn, reason, `sweeps=${count}`);
			if (bound.tailEvidenceUnavailable || bound.statusRecheckAfterStall) this.#scheduleStatusRecheck(bound);
			return;
		}
		this.#holdSweeps.delete(bound.turn.opRef);
		if (this.#manager.database.inbox.turnRow(bound.turn.opRef)?.turn_state === "bound")
			this.#manager.database.transaction((tx) => this.#manager.database.inbox.turnAccept(tx, bound.turn.opRef));
		if (!isTerminalStatus(report.status.status)) {
			if (bound.stallHostTerminated) {
				await this.#closeTerminatedStalledTurn(bound);
				return;
			}
			if (
				bound.statusRecheckAfterStall &&
				bound.stallStartedAtMs !== undefined &&
				this.#manager.now() - bound.stallStartedAtMs >= STALLED_TURN_TERMINAL_TIMEOUT_MS &&
				(await this.#terminateStalledTurn(bound))
			)
				return;
			if (bound.detached && !bound.tailEvidenceUnavailable) {
				// A turn the user still wants answered is re-attached like the
				// current one; only a discarded (`/new`) hold is deferred.
				if (bound.retired && !bound.answerWanted) this.#scheduleRetiredReattach(bound);
				else await this.#reattachCurrentTail(bound);
			} else if (bound.tailEvidenceUnavailable || bound.statusRecheckAfterStall) {
				// A lost relay, recovered turn, or live tail stall may not deliver its
				// terminal frame. Poll status at a bounded cadence instead of waiting
				// for the 60 s recovery sweep; a resumed live tail clears the stall flag.
				this.#scheduleStatusRecheck(bound);
			}
			return;
		}
		this.#cancelStatusRecheck(bound);
		if (!bound.tailTerminalObserved && !bound.tailEvidenceUnavailable && bound.statusTerminalHolds < 1) {
			// Status is decidable-terminal but the tail has not shown its terminal
			// frame yet. Tail stays the live authority: hold ONCE and give the
			// attached tail a bounded grace to deliver the evidence. If it still
			// has not by the next reconcile, the tail evidence is genuinely
			// unavailable (post-crash ring loss) and status — the subsession
			// reconcile authority — completes the turn below, corroborated by an
			// explicit log line instead of a silent shortcut.
			bound.statusTerminalHolds += 1;
			this.#logRecoveryHoldOnce(bound.turn, "tail_terminal_evidence_unavailable");
			const timer = this.#manager.schedule(() => {
				this.#graceTimers.delete(timer);
				if (this.#stopped || this.#manager.stopped) return;
				void this.enqueue(async () => {
					if (this.#stopped || this.#manager.stopped || bound.tailTerminalObserved) return;
					// An earlier reconcile (e.g. a refused steer) may already have
					// completed this turn from status; it is no longer tracked then.
					if (this.#current !== bound && !this.#retired.has(retiredKey(bound))) return;
					bound.tailEvidenceUnavailable = true;
					await this.#reconcileBound(bound);
				}).catch((error: unknown) =>
					this.#manager.log(
						`persona_reconcile_grace_failed origin=${this.originKey} detail=${safeDiagnostic(error)}`,
						"error",
					),
				);
			}, STATUS_TERMINAL_GRACE_MS);
			this.#graceTimers.add(timer);
			return;
		}
		if (!bound.tailTerminalObserved) {
			this.#manager.log(
				`terminal_status_reconciled origin=${this.originKey} epoch=${bound.epoch} opRef=${bound.turn.opRef} tail_evidence=unavailable`,
			);
		}
		let failedTurnEvidence: FailedTurnEvidence | undefined;
		let failedTurnEvidenceChecked = false;
		let terminalRebind: string | undefined;
		let lateWatch: TerminalTextLateWatch | undefined;
		let yieldedToBackground = false;
		try {
			if (report.status.status === "terminal_ok") {
				this.#clearTurnFailureBreaker();
				if (bound.bootstrapBaseline)
					this.#manager.database.core.metaSet(bound.bootstrapBaseline.key, bound.bootstrapBaseline.value);
			}
			if ((!bound.retired || bound.answerWanted) && report.status.status === "terminal_ok") {
				// The owned relay is the live authority: its last assistant message
				// for this correlation is the answer. Original operation output is
				// recovery-only, for turns whose relay was lost or never owned.
				const startedAt = report.status.startedAt;
				const notBeforeMs =
					typeof startedAt === "number" && Number.isFinite(startedAt) ? startedAt : bound.dispatchedAtMs;
				const port = this.#manager.port;
				let text = bound.tailTerminalObserved ? bound.lastAssistantText : undefined;
				if (text === undefined && notBeforeMs !== undefined) {
					const epoch = this.#epoch();
					const generation = this.#manager.brokerGeneration;
					const retired = bound.retired;
					const isCurrent = () =>
						!this.#stopped &&
						!this.#manager.stopped &&
						this.#manager.brokerGeneration === generation &&
						this.#epoch() === epoch &&
						bound.retired === retired &&
						(retired ? this.#retired.get(retiredKey(bound)) === bound : this.#current === bound) &&
						!this.#quarantinedTurn(bound.turn.opRef);
					try {
						const output = await port.fetchWorkerOutput({
							sessionId: bound.sessionId,
							repo: this.#manager.repo,
							opRef: bound.turn.opRef,
							notBeforeMs,
							terminalIdentity: report.status,
							isCurrent,
							...this.#liveRelay(bound),
						});
						if (!isCurrent()) return;
						bound.terminalTextPending =
							output.status === "absent" || (output.status === "unavailable" && output.definitiveLoss !== true);
						if (output.status === "proven") text = output.text;
						else
							this.#manager.log(
								`terminal_text_unavailable origin=${this.originKey} epoch=${bound.epoch} opRef=${bound.turn.opRef} reason=${output.code}`,
								"warn",
							);
					} catch (error) {
						if (!isCurrent()) return;
						// A failed read proves nothing about the result: it may still arrive.
						bound.terminalTextPending = true;
						this.#manager.log(
							`terminal_text_unavailable origin=${this.originKey} epoch=${bound.epoch} opRef=${bound.turn.opRef} reason=original_result_read_failed detail=${safeDiagnostic(error)}`,
							"error",
						);
					}
				}
				if (text === undefined && bound.stallHostTerminated) {
					const owner = {
						opRef: bound.turn.opRef,
						originKey: this.originKey,
						sessionId: bound.sessionId,
						epoch: bound.epoch,
						repo: this.#manager.repo,
					};
					// A terminal status can arrive after exit but before settlement. Keep
					// the durable stop answer unless stronger terminal evidence replaced it.
					if (confirmedStalledExit(this.#manager.database, owner)) text = stalledAnswer(this.#manager.database, owner);
				}
				const toolBoundaryEnd = bound.tailTerminalObserved && bound.endedAtToolBoundary === true;
				const yieldRecorded = this.#yieldRecorded(bound.sessionId, bound.epoch, bound.turn.opRef);
				if (
					report.status.receiptState === "missing" &&
					report.status.outcome?.reason === "end_turn" &&
					(toolBoundaryEnd || yieldRecorded) &&
					!bound.retired &&
					this.#current === bound
				) {
					// The owned relay saw the run end, uncancelled, on a tool result with no
					// reply after it: the run yielded to background work, so no receipt will
					// ever arrive. Probing for one and then asking the user to resend would
					// invite a duplicate of work that is still running (#993). Progress text
					// the run wrote before its tools is still its reply; otherwise it posts
					// nothing. The observer armed at settlement owns the continuation's
					// report. The tool-boundary end is durable before settlement can await,
					// and the owed marker before any settlement effect, so a restart that
					// lost the relay evidence still recognises this yield.
					this.#manager.log(
						`terminal_text_yielded origin=${this.originKey} epoch=${bound.epoch} opRef=${bound.turn.opRef} reason=${toolBoundaryEnd ? "tool_boundary" : "recorded"} text=${text === undefined ? "none" : "interim"}`,
					);
					this.#manager.database.core.metaSet(
						agentRunOwedKey(this.originKey),
						agentRunOwedValue(bound.sessionId, bound.epoch, bound.turn.opRef),
					);
					yieldedToBackground = true;
					text ??= YIELDED_TURN_TEXT;
				} else if (text === undefined) {
					const now = this.#manager.now();
					// The window is a limit on how long the turn may hold, not on how long
					// this process may live: recover the first miss from durable state so a
					// restart cannot restart the budget and leave the turn pending forever.
					const firstMissKey = terminalTextMissKey(bound.turn.opRef);
					const recordedFirstMiss = Number.parseInt(this.#manager.database.core.metaGet(firstMissKey) ?? "", 10);
					const durableFirstMiss =
						Number.isSafeInteger(recordedFirstMiss) && recordedFirstMiss > 0 ? recordedFirstMiss : undefined;
					bound.terminalTextFirstMissAtMs ??= durableFirstMiss ?? now;
					if (durableFirstMiss === undefined)
						this.#manager.database.core.metaSet(firstMissKey, bound.terminalTextFirstMissAtMs.toString());
					bound.terminalTextMisses += 1;
					const exhausted =
						bound.terminalTextMisses >= TERMINAL_TEXT_RECOVERY_MAX_ATTEMPTS ||
						now - bound.terminalTextFirstMissAtMs >= TERMINAL_TEXT_RECOVERY_WINDOW_MS;
					if (!exhausted) {
						this.#logRecoveryHoldOnce(
							bound.turn,
							notBeforeMs === undefined ? "no_turn_floor" : "no_assistant_text_for_terminal",
						);
						// A missing receipt can arrive late; keep probing on the bounded cadence
						// instead of waiting for the 60 s recovery sweep.
						this.#scheduleStatusRecheck(bound);
						return;
					}
					if (
						bound.terminalTextPending === true &&
						notBeforeMs !== undefined &&
						this.#manager.canDeliverLate(this.originKey)
					) {
						// The result may still be saved: the trigger settles now so the origin
						// is not held, and the recovery sweep keeps probing until the late
						// deadline. Persist the watch with the trigger settlement before
						// queuing its pending notice; a crash in between leaves a recoverable
						// watch that retries the notice or delivers the answer on restart.
						lateWatch = {
							since: bound.terminalTextFirstMissAtMs,
							probes: 0,
							nextProbeAt: now + TERMINAL_TEXT_LATE_PROBE_MIN_MS,
							noticed: false,
						};
						await bound.lifecycle.onAnswerPending?.(bound);
					} else {
						const recovered = await this.#recoverTerminalTextFromTranscript({
							sessionId: bound.sessionId,
							opRef: bound.turn.opRef,
							epoch: bound.epoch,
							notBeforeMs,
							notAfterMs: report.status.terminalAt,
							relay: this.#liveRelay(bound).relay,
						});
						if (!this.#stillTracked(bound) || this.#quarantinedTurn(bound.turn.opRef)) return;
						if (recovered !== undefined) {
							text = recovered;
						} else {
							const requested = this.#humanRequestInTurn(bound.turn.opRef);
							this.#manager.log(
								`terminal_text_unrecoverable origin=${this.originKey} epoch=${bound.epoch} opRef=${bound.turn.opRef} misses=${bound.terminalTextMisses} heldMs=${now - bound.terminalTextFirstMissAtMs} notice=${requested ? "resend" : "internal"}`,
								"warn",
							);
							// The operation completed, so silence is not a valid answer: settle its
							// trigger with one notice instead of holding the turn forever.
							// A turn no human request took part in gets no resend advice: repeating
							// an internal event could duplicate work (#993).
							const triggerRow = this.#manager.database.inbox.turnRow(bound.turn.opRef);
							text = this.#manager.renderLocalizedNotice(
								requested ? "turn.completed.text_unrecoverable" : "turn.completed.internal_text_unrecoverable",
								undefined,
								triggerRow ?? undefined,
								this.originKey,
							);
						}
					}
				}
				if (text !== undefined && bound.lifecycle.onTerminal) {
					// A recovered callback may still be awaiting files or handoffs. Never
					// let the sweep use an earlier attempt's seal during that interval.
					const priorTrigger = this.#manager.database.inbox.turnRow(bound.turn.opRef);
					const priorTerminalPlanSealed =
						priorTrigger?.terminal_delivery_id !== null &&
						priorTrigger?.terminal_delivery_id !== undefined &&
						terminalPlanMatches(this.#manager.database, bound.turn.opRef, priorTrigger.terminal_delivery_id);
					this.#manager.database.core.metaDelete(terminalPlanKey(bound.turn.opRef));
					this.#expirePendingTerminalNotice(bound.turn.triggerMessageId);
					await bound.lifecycle.onTerminal({
						...bound,
						text,
						status: report,
						...(priorTerminalPlanSealed ? { priorTerminalPlanSealed: true } : {}),
					});
					sealTerminalPlan(this.#manager.database, bound.turn.opRef);
				}
			} else if (!bound.retired || bound.answerWanted) {
				if (bound.agentErrorRetryScheduled) return;
				const openTool = bound.openTool && {
					name: toolLabel(bound.openTool.name),
					elapsedMs: Math.max(0, this.#manager.now() - bound.openTool.startedAtMs),
				};
				terminalRebind = terminalRebindCode(report);
				const retryEligible =
					!terminalRebind &&
					isRetryableError(report, !!bound.openTool) &&
					bound.providerRetryAttempt < MAX_AGENT_ERROR_RETRY_ATTEMPTS &&
					this.#canRetryProviderTransport(bound);
				if (retryEligible) {
					failedTurnEvidence = await this.#classifyFailedTurn(bound, report);
					failedTurnEvidenceChecked = true;
				}
				// A saved 402 transcript is a billing/quota failure, not a transient
				// transport error, and a policy refusal answers the same way every time.
				if (
					retryEligible &&
					failedTurnEvidence?.reason !== "provider_quota_exhausted" &&
					failedTurnEvidence?.reason !== "provider_rate_limited" &&
					failedTurnEvidence?.reason !== "provider_refusal"
				) {
					const retryDelayMs = Math.min(
						AGENT_ERROR_RETRY_MAX_MS,
						AGENT_ERROR_RETRY_INITIAL_MS * 2 ** bound.providerRetryAttempt,
					);
					this.#manager.log(
						`agent_error_retry origin=${this.originKey} epoch=${bound.epoch} opRef=${bound.turn.opRef} attempt=${bound.providerRetryAttempt + 1}/${MAX_AGENT_ERROR_RETRY_ATTEMPTS} delayMs=${retryDelayMs} type=provider_transport error=${terminalFailureDiagnosis(report)}`,
						"warn",
					);
					// The failed call may not have committed its system preamble to context.
					this.#personaPreamble.delete(bound.sessionId);
					this.#scheduleAgentErrorRetry(bound, retryDelayMs);
					return;
				}
				// Not retryable or retries exhausted: deliver the failure
				this.#manager.log(
					`terminal_failure origin=${this.originKey} epoch=${bound.epoch} opRef=${bound.turn.opRef} status=${report.status.status} ${terminalFailureDiagnosis(report)}${openTool ? ` open_tool=${openTool.name} open_tool_elapsed_ms=${openTool.elapsedMs}` : ""}`,
					"error",
				);
				if (!failedTurnEvidenceChecked) failedTurnEvidence = await this.#classifyFailedTurn(bound, report);
				if (!terminalRebind && this.#submissionRetryable(bound, report, failedTurnEvidence)) {
					await this.#releaseForSubmissionRetry(bound);
					return;
				}
				const failureError = terminalError(report, openTool, failedTurnEvidence);
				if (isOriginBreakerFailure(report, failedTurnEvidence)) this.#noteTurnFailure(failureError);
				else this.#clearTurnFailureBreaker();
				const owner = {
					opRef: bound.turn.opRef,
					originKey: this.originKey,
					sessionId: bound.sessionId,
					epoch: bound.epoch,
					repo: this.#manager.repo,
				};
				const recoveredText =
					(bound.stallHostTerminated ? stalledAnswer(this.#manager.database, owner) : undefined) ??
					(await this.#recoverFailedTurnAnswer(bound));
				if (!this.#stillTracked(bound)) return;
				const resumesAtMs = this.#scheduleLimitResume(bound, report);
				if (bound.lifecycle.onFailure) {
					// A recovered answer is delivered through the terminal slot like
					// onTerminal's plan; seal it before completing the trigger (#951).
					const priorTrigger = this.#manager.database.inbox.turnRow(bound.turn.opRef);
					const priorTerminalPlanSealed =
						priorTrigger?.terminal_delivery_id !== null &&
						priorTrigger?.terminal_delivery_id !== undefined &&
						terminalPlanMatches(this.#manager.database, bound.turn.opRef, priorTrigger.terminal_delivery_id);
					this.#manager.database.core.metaDelete(terminalPlanKey(bound.turn.opRef));
					this.#expirePendingTerminalNotice(bound.turn.triggerMessageId);
					await bound.lifecycle.onFailure({
						...bound,
						error: failureError,
						status: report,
						...(recoveredText ? { recoveredText } : {}),
						// Text written before the limit is not the answer.
						...(report.usageLimit ? { forceFailureNotice: true } : {}),
						...(resumesAtMs === undefined ? {} : { resumesAtMs }),
						...(priorTerminalPlanSealed ? { priorTerminalPlanSealed: true } : {}),
					});
					sealTerminalPlan(this.#manager.database, bound.turn.opRef);
				}
			}
		} catch (error) {
			this.#manager.log(
				`persona_terminal_delivery_failed origin=${this.originKey} opRef=${bound.turn.opRef} detail=${safeDiagnostic(error)}`,
				"error",
			);
			throw error;
		}
		// Persist the failure notice before settling its trigger. If delivery fails,
		// recovery can retry the same deterministic notice without losing it. Reset
		// completion and its budget are then committed atomically below.
		// A failed turn may never have put its preamble into the context: the next
		// send on this session carries it again.
		if (report.status.status !== "terminal_ok") this.#personaPreamble.delete(bound.sessionId);
		const resetApplied = this.#resetFailedTurn(bound, report, failedTurnEvidence, terminalRebind);
		// A fresh session is the remediation for this failure; its next turn is the
		// probe, not another reason to hold the origin behind the same error.
		if (resetApplied) this.#clearTurnFailureBreaker();
		const completed = resetApplied
			? 1
			: this.#manager.database.transaction((tx) => {
					const changed = completeInboundTurn(
						this.#manager.database,
						tx,
						bound.turn.opRef,
						bound.retired && !bound.answerWanted ? "retired" : "no_delivery",
					);
					if (changed === 1 && lateWatch)
						this.#manager.database.core.metaSet(
							terminalTextLateKey(this.originKey, bound.turn.opRef),
							JSON.stringify(lateWatch),
						);
					// A recorded yield whose receipt turned up after all settled with that
					// answer: nothing is owed for it any more (#993).
					if (changed === 1 && !yieldedToBackground) {
						const owedKey = agentRunOwedKey(this.originKey);
						if (
							agentRunOwedOpRef(this.#manager.database.core.metaGet(owedKey), bound.sessionId, bound.epoch) ===
							bound.turn.opRef
						)
							this.#manager.database.core.metaDelete(owedKey);
					}
					if (
						changed === 1 &&
						!bound.retired &&
						this.#current === bound &&
						bound.epoch === this.#epoch() &&
						bound.brokerGeneration === this.#manager.brokerGeneration &&
						report.operationRef === bound.turn.opRef &&
						report.status.status === "terminal_ok" &&
						report.status.outcome?.reason === "end_turn" &&
						report.status.receiptState === "present" &&
						report.summaryCompleted &&
						typeof report.status.startedAt === "number" &&
						Number.isFinite(report.status.startedAt) &&
						report.status.startedAt > 0 &&
						typeof report.status.terminalAt === "number" &&
						Number.isFinite(report.status.terminalAt) &&
						report.status.terminalAt >= report.status.startedAt &&
						report.status.terminalAt <= this.#manager.now() &&
						this.#manager.database.bindings.getSessionRecord(this.originKey)?.sessionId === bound.sessionId
					) {
						clearFailedTurnResetCap(this.#manager.database, tx, this.originKey);
						this.#submissionFailures.delete(bound.sessionId);
					}
					return changed;
				});
		// Read the terminal slot from the durable trigger row AFTER completion. A
		// failure diagnostic may have been delivered under another turn identity;
		// only this row's claim satisfies the trigger's answer slot.
		await this.#notifySettled(bound);
		if (completed === 0) {
			// Another store may have reconciled a sealed plan during recovery.
			if (this.#manager.database.inbox.turnRow(bound.turn.opRef)?.state === "done") await this.#forgetClosed(bound);
			return;
		}
		if (lateWatch) {
			const trigger = this.#manager.database.inbox.turnRow(bound.turn.opRef);
			const noticed =
				trigger !== undefined &&
				(await this.#manager.emitBindHold({
					originKey: this.originKey,
					trigger,
					reason: TERMINAL_TEXT_PENDING,
					notice: this.#manager.renderLocalizedNotice(
						"turn.completed.text_pending",
						undefined,
						trigger,
						this.originKey,
					),
					verdict: undefined,
				}));
			const watchKey = terminalTextLateKey(this.originKey, bound.turn.opRef);
			if (this.#manager.database.core.metaGet(watchKey) !== undefined)
				this.#manager.database.core.metaSet(watchKey, JSON.stringify({ ...lateWatch, noticed }));
			this.#manager.log(
				`terminal_text_late_watch origin=${this.originKey} epoch=${bound.epoch} opRef=${bound.turn.opRef} misses=${bound.terminalTextMisses} heldMs=${lateWatch.nextProbeAt - TERMINAL_TEXT_LATE_PROBE_MIN_MS - lateWatch.since} deadlineMs=${TERMINAL_TEXT_LATE_DEADLINE_MS} noticed=${noticed}`,
				"warn",
			);
		}
		// A steer issued into this turn whose answer tore: try the clientRef one
		// more time now that the turn is over (the runtime still holds the
		// recorded outcome). What stays unresolved is held on this op-ref for
		// the operator - never dispatched as a new turn, never silently dropped.
		for (const held of this.#manager.database.inbox.steersHeld(bound.turn.opRef)) {
			const clientRef = steerClientRef(this.#manager.instanceId, this.originKey, bound.epoch, held.message_id);
			if (this.#manager.port.supportsLiveSteer === false) {
				this.#manager.database.transaction((tx) =>
					this.#manager.database.inbox.steerRefused(tx, held.message_id, bound.turn.opRef),
				);
				continue;
			}
			try {
				await this.#manager.port.steer({
					sessionId: bound.sessionId,
					repo: this.#manager.repo,
					text: laneSteerText(held, bound.lifecycle, this.#manager.conversationLocale(this.originKey)),
					clientRef,
					...(held.source === "lane_report" ? { beforeWrite: this.#steerBeforeWrite(held, bound.turn.opRef) } : {}),
				});
				await this.#finalizeSteerAcceptance(held, bound.epoch, bound.turn.opRef, bound);
			} catch (error) {
				if (error instanceof SteerEffectFencedError) continue;
				if (isDefinitiveSteerRejection(error)) {
					// Never reached the turn: an ordinary pending message for the next one.
					this.#manager.database.transaction((tx) =>
						this.#manager.database.inbox.steerRefused(tx, held.message_id, bound.turn.opRef),
					);
				} else {
					this.#manager.log(
						`steer_hold origin=${this.originKey} message=${held.message_id} opRef=${bound.turn.opRef} reason=unresolved_at_terminal detail=${safeDiagnostic(error)}`,
						"warn",
					);
				}
			}
		}
		await this.#settleAfterTerminal(bound, resetApplied);
	}

	/**
	 * The last mile of a settled turn: settled hook, tail closed, and either the
	 * retired binding dropped (host ended) or the current binding freed for the
	 * next dispatch. Shared by ordinary terminal delivery and by the
	 * unobserved-answer path, so both settle a turn the same way.
	 */
	async #notifySettled(bound: BoundTurn): Promise<void> {
		const settledTrigger = this.#manager.database.inbox.turnRow(bound.turn.opRef);
		if (settledTrigger?.turn_state !== "done") return;
		try {
			await bound.lifecycle.onSettled?.({
				...bound,
				// A `{"none": reason}` sentinel is not an answer.
				terminalDeliveryId:
					terminalDeliveryIds(settledTrigger.terminal_delivery_id).length > 0
						? settledTrigger.terminal_delivery_id
						: null,
			});
		} catch (error) {
			this.#manager.log(
				`persona_turn_settled_hook_failed origin=${this.originKey} opRef=${bound.turn.opRef} detail=${safeDiagnostic(error)}`,
				"error",
			);
		}
	}

	/**
	 * Decides what trusted preamble one send carries. The persona preamble is
	 * resent only when the session's context may not hold its current text: no
	 * record for the session (first send, new session, gateway restart), changed
	 * text, compacted just now, usage unreadable, usage lower than at the previous
	 * send (compaction or pruning removed history), or the refresh bound reached.
	 * Resending it on every turn grew #회의실 by ~12K tokens per message until
	 * pre-prompt compaction wedged eight turns in a row (2026-09-30).
	 */
	#preambleForSend(
		sessionId: string,
		epoch: number,
		lifecycle: PersonaTurnLifecycle,
		context: PreparedContext,
		resend: boolean,
	): { readonly text?: string; readonly next?: PersonaPreambleState; readonly contextLoss?: string } {
		const persona = lifecycle.systemPreamble;
		if (!persona) return lifecycle.sessionBootstrap ? { text: lifecycle.sessionBootstrap } : {};
		const signature = createHash("sha256").update(persona).digest("hex");
		const contextPercent = context.usage?.percent;
		const previous = this.#personaPreamble.get(sessionId);
		// A restart loses the local baseline, not the persisted bootstrap completion.
		// A persona change can also coincide with evidence of history loss.
		const contextLoss = context.compacted
			? "compacted"
			: resend || (previous && contextPercent !== undefined && contextPercent < previous.contextPercent)
				? "context_shrank"
				: undefined;
		const reason = !previous
			? "first"
			: previous.signature !== signature
				? "changed"
				: contextLoss
					? contextLoss
					: contextPercent === undefined
						? "usage_unknown"
						: previous.sendsSince + 1 >= PERSONA_PREAMBLE_REFRESH_SENDS
							? "refresh"
							: undefined;
		if (reason === undefined && previous && contextPercent !== undefined)
			return {
				...(lifecycle.sessionBootstrap ? { text: lifecycle.sessionBootstrap } : {}),
				next: { signature, contextPercent, sendsSince: previous.sendsSince + 1 },
			};
		this.#manager.log(
			`persona_preamble origin=${this.originKey} epoch=${epoch} session=${sessionId} reason=${reason} context_percent=${contextPercent ?? "unknown"}${previous ? ` previous_percent=${previous.contextPercent}` : ""}`,
		);
		return {
			text: lifecycle.sessionBootstrap ? `${persona}\n\n${lifecycle.sessionBootstrap}` : persona,
			next: { signature, contextPercent: contextPercent ?? 0, sendsSince: 0 },
			contextLoss,
		};
	}

	async #withRebuiltBootstrap(
		preamble: { readonly text?: string; readonly next?: PersonaPreambleState; readonly contextLoss?: string },
		sessionId: string,
		epoch: number,
		lifecycle: PersonaTurnLifecycle,
	): Promise<{ readonly text?: string; readonly next?: PersonaPreambleState }> {
		if (!preamble.contextLoss) return preamble;
		if (!preamble.text || lifecycle.sessionBootstrap || !lifecycle.rebuildSessionBootstrap) return preamble;
		try {
			const bootstrap = await lifecycle.rebuildSessionBootstrap();
			if (!bootstrap) return preamble;
			this.#manager.log(
				`persona_bootstrap_resent origin=${this.originKey} epoch=${epoch} session=${sessionId} reason=${preamble.contextLoss} bytes=${Buffer.byteLength(bootstrap, "utf8")}`,
			);
			return { ...preamble, text: `${preamble.text}\n\n${bootstrap}` };
		} catch (error) {
			this.#manager.log(
				`persona_bootstrap_resend_failed origin=${this.originKey} epoch=${epoch} session=${sessionId} detail=${safeDiagnostic(error)}`,
				"warn",
			);
			return preamble;
		}
	}

	/**
	 * Reads the session's context usage on the turn's relay and, at
	 * PERSONA_COMPACTION_TOKENS or more, has gjc compact the session before the
	 * send, so no prompt ever lands on a session gjc would compact first. A
	 * compaction that fails or is unavailable is logged and the send goes ahead:
	 * gjc's own compaction and the wedged-submission reset stay the fallback.
	 *
	 * A compaction that may still be running (gjc's request timed out, or no gjc
	 * answer was read) never lets the send through: a prompt sent now queues
	 * behind it on the session's ordered controls and times out as an ambiguous
	 * send. The turn goes back to pending, and each retry needs evidence that
	 * the run is over: a readable context below the line (it landed), or the
	 * host's answer to a second `compaction.run` (the barrier) sent on the
	 * relay, which gjc's ordered dispatcher runs only after the first. An
	 * unreadable context, a refusal before dispatch and a missing reply are not
	 * evidence.
	 *
	 * At most one barrier is outstanding: once one goes unanswered, retries only
	 * read the context, since another run would queue behind it. After
	 * COMPACTION_UNRESOLVED_ATTEMPTS unresolved retries the origin moves to a
	 * fresh session (see #requeuePreSend). An answered barrier proves the chain
	 * is clear, not that the context shrank, so the context is read again and
	 * the turn counts as compacted only below the line or when unreadable.
	 */
	async #prepareContext(sessionId: string, epoch: number, opRef: string, tail: TailHandle): Promise<PreparedContext> {
		const database = this.#manager.database;
		// Durable, so a restarted gateway keeps holding until the run is proven over.
		const unresolvedKey = unresolvedCompactionKey(this.originKey);
		let held = parseUnresolvedCompaction(database.core.metaGet(unresolvedKey));
		// A run left unresolved on another session says nothing about this one.
		if (held !== undefined && held.sessionId !== sessionId) {
			database.core.metaDelete(unresolvedKey);
			held = undefined;
		}
		const unresolved = held !== undefined;
		// Durable across restarts: the effect of the last compaction on this session
		// and how many consecutive runs failed to reduce its context.
		const effectKey = compactionEffectKey(this.originKey);
		let effect = parseCompactionEffectState(database.core.metaGet(effectKey));
		if (effect !== undefined && effect.sessionId !== sessionId) {
			database.core.metaDelete(effectKey);
			effect = undefined;
		}
		let usage: SessionContextUsage | undefined;
		try {
			usage = await this.#manager.port.contextUsage?.({ sessionId, repo: this.#manager.repo, relay: tail });
		} catch (error) {
			if (error instanceof BrokerAuthorityError) throw error;
			this.#manager.log(
				`persona_context_unreadable origin=${this.originKey} session=${sessionId} detail=${safeDiagnostic(error)}`,
			);
			if (!unresolved) return { compacted: false };
		}
		// Verify an earlier unverified run against the first readable context after
		// it. A non-reducing run is a noop, not a success; repeated noops rotate.
		if (effect?.pendingTokensBefore !== undefined && usage !== undefined) {
			const tokensBefore = effect.pendingTokensBefore;
			// Backends such as agy can only sample context at the end of a turn, so
			// this sample already includes the turn that followed the compaction.
			// Discount that turn's own estimated additions before comparing: an
			// effective compaction must not be logged as a noop just because the
			// next turn grew the context by as much or more than it removed.
			const turnTokensAdded = usage.turnTokensAdded ?? 0;
			const comparedTokens = usage.tokens - turnTokensAdded;
			if (comparedTokens < tokensBefore) {
				database.core.metaDelete(effectKey);
				effect = undefined;
				this.#manager.log(
					`persona_compaction_verified origin=${this.originKey} epoch=${epoch} session=${sessionId} opRef=${opRef} tokens_before=${tokensBefore} tokens_after=${usage.tokens}${turnTokensAdded > 0 ? ` turn_tokens=${turnTokensAdded}` : ""} evidence=tokens_reduced status=succeeded`,
				);
			} else {
				const noops = effect.noops + 1;
				this.#manager.log(
					`persona_compaction_noop origin=${this.originKey} epoch=${epoch} session=${sessionId} opRef=${opRef} tokens_before=${tokensBefore} tokens_after=${usage.tokens}${turnTokensAdded > 0 ? ` turn_tokens=${turnTokensAdded}` : ""} noops=${noops}`,
					"warn",
				);
				if (noops >= COMPACTION_NOOP_ATTEMPTS) {
					database.core.metaDelete(effectKey);
					throw new CompactionNoopError(noops);
				}
				const nextEffect: CompactionEffectState = { sessionId, noops };
				database.core.metaSet(effectKey, JSON.stringify(nextEffect));
				effect = nextEffect;
			}
		}
		const belowLine = usage !== undefined && usage.tokens < PERSONA_COMPACTION_TOKENS;
		if (unresolved && belowLine) {
			// The earlier run landed: the context is compacted and the persona goes back in.
			this.#manager.log(
				`persona_compaction_resolved origin=${this.originKey} epoch=${epoch} session=${sessionId} opRef=${opRef} tokens=${usage!.tokens} evidence=context_below_line`,
			);
			return { compacted: true };
		}
		if (!unresolved && (usage === undefined || belowLine)) return { ...(usage ? { usage } : {}), compacted: false };
		if (held && (held.barrier || held.attempts >= COMPACTION_UNRESOLVED_ATTEMPTS)) {
			// A barrier is already queued behind the unresolved run; another would
			// stack on the host's ordered controls without proving anything more.
			const reason = held.barrier ? "barrier_pending" : "bound_reached";
			const error = this.#compactionStillUnresolved(held, held.barrier, reason);
			this.#manager.log(
				`persona_compaction_held origin=${this.originKey} epoch=${epoch} session=${sessionId} opRef=${opRef} tokens=${usage?.tokens ?? "unknown"} attempts=${error.attempts} reason=${reason}`,
				"warn",
			);
			throw error;
		}
		// Written ahead of the run: a gateway that stops while it is in flight must
		// come back holding, since the host keeps compacting regardless. A barrier
		// is marked pending before it is written, so a restart never stacks another.
		database.core.metaSet(
			unresolvedKey,
			JSON.stringify(held ? { ...held, barrier: true } : { sessionId, attempts: 0, barrier: false }),
		);
		const startedAt = this.#manager.now();
		const { status, code, detail, outcomeUnknown, answered, effectUnverified } = await this.#manager.port.runCompaction(
			{
				sessionId,
				repo: this.#manager.repo,
				originKey: this.originKey,
				relay: tail,
			},
		);
		let effectiveStatus: string = status;
		let noops = effect?.noops ?? 0;
		if (status === "succeeded" && usage !== undefined && effectUnverified === true) {
			// The backend only reported exit/completion; the next context reading
			// must prove the run actually reduced tokens before it is a success.
			effectiveStatus = "pending";
			const pendingEffect: CompactionEffectState = { sessionId, noops, pendingTokensBefore: usage.tokens };
			database.core.metaSet(effectKey, JSON.stringify(pendingEffect));
			effect = pendingEffect;
		} else if (status === "succeeded") {
			// A backend that reports completion (gjc compaction.run) is its own
			// proof; clear any earlier pending/noop state for this session.
			if (effect !== undefined) database.core.metaDelete(effectKey);
			effect = undefined;
			noops = 0;
		}
		this.#manager.log(
			`persona_compaction origin=${this.originKey} epoch=${epoch} session=${sessionId} opRef=${opRef} tokens=${usage?.tokens ?? "unknown"} status=${effectiveStatus}${code ? ` code=${code}` : ""}${detail ? ` detail=${safeDiagnostic(detail)}` : ""}${outcomeUnknown ? " outcome=unknown" : ""}${unresolved ? " after=unresolved" : ""}${effectiveStatus === "pending" ? " evidence=unverified" : ""} elapsedMs=${this.#manager.now() - startedAt}`,
		);
		// Behind an unresolved run, only the host dispatcher's answer to this run
		// proves the earlier one is over (gjc orders them): a refusal before
		// dispatch or a reply that never came does not. The hold lasts until such
		// an answer, a readable context below the line, the bound, the host's
		// death or /new. A receipt is the host's answer on either path, and a host
		// without compaction.run cannot have one running.
		const settled = answered === true || status === "succeeded" || status === "skipped" || status === "unavailable";
		if (outcomeUnknown || (unresolved && !settled))
			// A barrier refused before dispatch never reached the host: only an
			// unanswered one stays pending.
			throw this.#compactionStillUnresolved(
				held ?? { sessionId, attempts: 0, barrier: false },
				unresolved && outcomeUnknown === true,
				code,
			);
		// The run is answered and nothing compacting remains, but an unverified
		// backend still owes its post-run context reading; the send goes ahead.
		if (effectiveStatus === "pending" || status === "succeeded") return { compacted: true };
		if (unresolved) {
			const result = await this.#contextAfterBarrier(sessionId, epoch, opRef, tail);
			if (!result.compacted) database.core.metaDelete(unresolvedKey);
			return result;
		}
		database.core.metaDelete(unresolvedKey);
		return { ...(usage ? { usage } : {}), compacted: false };
	}

	/**
	 * Counts one more unresolved retry in the durable record. At the bound the
	 * record is kept for #requeuePreSend, which drops it with the epoch rotation.
	 */
	#compactionStillUnresolved(
		held: UnresolvedCompaction,
		barrier: boolean,
		code: string | undefined,
	): CompactionUnresolvedError {
		const attempts = held.attempts + 1;
		this.#manager.database.core.metaSet(
			unresolvedCompactionKey(this.originKey),
			JSON.stringify({ sessionId: held.sessionId, attempts, barrier } satisfies UnresolvedCompaction),
		);
		return new CompactionUnresolvedError(code, attempts, attempts >= COMPACTION_UNRESOLVED_ATTEMPTS);
	}

	/**
	 * The barrier answered, so nothing is compacting any more, but its run may
	 * have failed ("already compacted") over a context that is still large. The
	 * persona goes back in unless a fresh read shows the context still above the
	 * line; an unreadable context is treated as compacted.
	 */
	async #contextAfterBarrier(
		sessionId: string,
		epoch: number,
		opRef: string,
		tail: TailHandle,
	): Promise<PreparedContext> {
		let usage: SessionContextUsage | undefined;
		try {
			usage = await this.#manager.port.contextUsage?.({ sessionId, repo: this.#manager.repo, relay: tail });
		} catch (error) {
			if (error instanceof BrokerAuthorityError) throw error;
			this.#manager.log(
				`persona_context_unreadable origin=${this.originKey} session=${sessionId} detail=${safeDiagnostic(error)}`,
			);
		}
		const aboveLine = usage !== undefined && usage.tokens >= PERSONA_COMPACTION_TOKENS;
		this.#manager.log(
			`persona_compaction_resolved origin=${this.originKey} epoch=${epoch} session=${sessionId} opRef=${opRef} tokens=${usage?.tokens ?? "unknown"} evidence=barrier_answered${aboveLine ? " context=above_line" : ""}`,
		);
		return aboveLine ? { usage, compacted: false } : { compacted: true };
	}

	async #settleAfterTerminal(bound: BoundTurn, resetApplied = false): Promise<void> {
		bound.humanSteerTexts.clear();
		bound.seenUserEventIds.clear();
		if (this.#observer && this.#observer.epoch !== this.#epoch()) await this.#closeObserver("epoch_changed");
		if (this.#observer?.sessionId === bound.sessionId && (bound.stallHostTerminated || bound.stallHostTerminating))
			await this.#closeObserver("host_terminated");
		this.#clearStallReconciliation(bound);
		this.#cancelStatusRecheck(bound);
		bound.tail?.setTurnRunning(false);
		this.#flushStaleOutput(bound, "terminal");
		this.#clearRetiredReattach(bound);
		const observing =
			!bound.retired &&
			this.#current === bound &&
			bound.epoch === this.#epoch() &&
			!bound.stallHostTerminated &&
			!bound.stallHostTerminating;
		if (observing) {
			this.#armObserver(
				bound.sessionId,
				bound.epoch,
				!bound.detached && bound.brokerGeneration === this.#manager.brokerGeneration ? bound.tail : undefined,
				"settled",
			);
			// Settled from status without a relay: nothing has watched this session,
			// so the owed continuation may already have run unseen (#993).
			if (
				!this.#observer?.tail &&
				this.#observer &&
				agentRunOwedOpRef(
					this.#manager.database.core.metaGet(agentRunOwedKey(this.originKey)),
					bound.sessionId,
					bound.epoch,
				) === bound.turn.opRef
			)
				this.#observer.lost = true;
			const early = bound.earlyAgentRunLifecycle ?? [];
			bound.earlyAgentRunLifecycle = undefined;
			// Evidence received from this broker generation stays valid after its relay
			// died; a generation fence already discarded anything older.
			if (bound.brokerGeneration === this.#manager.brokerGeneration)
				for (const kind of early) await this.#observerLifecycle(kind);
		}
		try {
			if (!observing) await bound.tail?.close();
		} catch (error) {
			if (!resetApplied) throw error;
			this.#manager.log(`failed_turn_tail_close_failed origin=${this.originKey} opRef=${bound.turn.opRef}`, "error");
		}
		if (bound.retired) {
			this.#retired.delete(retiredKey(bound));
			this.#clearRetiredReattach(bound);
			if (!bound.stallHostTerminated)
				await this.#terminateRetiredSession(bound.sessionId, "retired_turn_reconciled", bound);
			return;
		}
		if (this.#current === bound) {
			this.#current = undefined;
			this.#state = "idle";
			if (resetApplied) {
				// The failed epoch is durably rotated away; end its host unless a
				// retired operation or held steer on the same session still needs it.
				this.#recordPendingHostRetire(bound.sessionId);
				await this.#retirePendingHosts();
				if (!this.hostLive) this.#manager.hostFreed();
			} else if (bound.stallHostTerminated) {
				if (this.#hostSessionId === bound.sessionId) this.#hostSessionId = undefined;
			} else if (!bound.stallHostTerminating) this.#touchHost(bound.sessionId);
			await this.#dispatchNext();
			if (!bound.stallHostTerminated && !bound.stallHostTerminating && this.hostIdle) this.#manager.hostFreed();
		}
	}

	/**
	 * A submission-phase failure means the host never started the prompt, so
	 * re-sending it cannot repeat any work. Retry only while the turn is still
	 * within the bounded retry window and attempts; after that, report once.
	 */
	#submissionRetryable(bound: BoundTurn, report: StatusReport, evidence: FailedTurnEvidence | undefined): boolean {
		// The launch may have failed just before someone stopped the turn.
		if (bound.stopRequested) return false;
		const sharedAttempts = freshTurnAttemptTotal(this.#manager.database, this.originKey, bound.turn.triggerMessageId);
		const attempts = submissionRetryAttemptCount(this.#manager.database, this.originKey, bound.turn.triggerMessageId);
		// Preserve the shared retry budget for non-submission retries (e.g. an
		// authenticated refusal or stalled-exit replay) before the first submission
		// retry. The trigger-scoped total survives epoch rotations; any excess over
		// submission attempts is non-submission budget already consumed.
		if (sharedAttempts > attempts) return false;
		if (attempts >= MAX_SUBMISSION_RETRY_ATTEMPTS) return false;
		const startedAt = submissionRetryStartedAt(this.#manager.database, this.originKey, bound.turn.triggerMessageId);
		if (attempts > 0 && startedAt !== undefined && this.#manager.now() - startedAt >= SUBMISSION_RETRY_DEADLINE_MS)
			return false;
		return (
			report.status.outcome?.phase === "submission" &&
			evidence?.reason !== "provider_quota_exhausted" &&
			evidence?.reason !== "provider_rate_limited" &&
			!bound.retired &&
			this.#current === bound &&
			!bound.replyVisible &&
			bound.lastAssistantText === undefined &&
			!bound.openTool
		);
	}

	/** Requeues a submission-failed turn on the same session and re-sends it after a pause. */
	async #releaseForSubmissionRetry(bound: BoundTurn): Promise<void> {
		this.#holdSweeps.delete(bound.turn.opRef);
		bound.tail?.setTurnRunning(false);
		this.#flushStaleOutput(bound, "unlanded");
		await bound.tail?.close();
		const attemptKey = submissionRetryAttemptKey(this.originKey, bound.turn.triggerMessageId);
		const startedAtKey = submissionRetryStartedKey(this.originKey, bound.turn.triggerMessageId);
		const nextKey = submissionRetryNextKey(this.originKey, bound.turn.triggerMessageId);
		const now = this.#manager.now();
		let delayMs = 0;
		const attempt = this.#manager.database.transaction((tx) => {
			const next = submissionRetryAttemptCount(this.#manager.database, this.originKey, bound.turn.triggerMessageId) + 1;
			this.#manager.database.core.metaSet(attemptKey, String(next));
			const existingStartedAt = submissionRetryStartedAt(
				this.#manager.database,
				this.originKey,
				bound.turn.triggerMessageId,
			);
			const startedAt = existingStartedAt ?? now;
			if (existingStartedAt === undefined) this.#manager.database.core.metaSet(startedAtKey, String(startedAt));
			const nextEligibleAt = Math.min(
				now + submissionRetryDelayMs(this.#manager.submissionRetryDelayMs, next),
				startedAt + SUBMISSION_RETRY_DEADLINE_MS,
			);
			delayMs = Math.max(0, nextEligibleAt - now);
			this.#manager.database.core.metaSet(nextKey, String(nextEligibleAt));
			retryInboundTurn(this.#manager.database, tx, bound.turn.opRef, { provenance: "submission" });
			return next;
		});
		this.#current = undefined;
		this.#state = "idle";
		this.#manager.log(
			`submission_retry origin=${this.originKey} epoch=${bound.epoch} opRef=${bound.turn.opRef} session=${bound.sessionId} attempt=${attempt} delayMs=${delayMs}`,
			"warn",
		);
		await this.#notifyReleased(bound);
		this.#scheduleDispatchRetry(delayMs);
	}

	#submissionRetryAttempt(triggerMessageId: string): number {
		return submissionRetryAttemptCount(this.#manager.database, this.originKey, triggerMessageId);
	}

	#pendingSubmissionRetryTiming(
		triggerMessageId: string,
	): { readonly deadlineAtMs?: number; readonly nextEligibleAtMs?: number } | undefined {
		const attempts = this.#submissionRetryAttempt(triggerMessageId);
		if (attempts === 0) return undefined;
		const startedAt = submissionRetryStartedAt(this.#manager.database, this.originKey, triggerMessageId);
		const nextEligibleAtMs = submissionRetryNextEligibleAt(this.#manager.database, this.originKey, triggerMessageId);
		return {
			...(startedAt === undefined ? {} : { deadlineAtMs: startedAt + SUBMISSION_RETRY_DEADLINE_MS }),
			...(nextEligibleAtMs === undefined ? {} : { nextEligibleAtMs }),
		};
	}

	#submissionRetryExpired(triggerMessageId: string): boolean {
		const attempts = this.#submissionRetryAttempt(triggerMessageId);
		if (attempts === 0) return false;
		const startedAt = submissionRetryStartedAt(this.#manager.database, this.originKey, triggerMessageId);
		if (startedAt === undefined) return false;
		return this.#manager.now() >= startedAt + SUBMISSION_RETRY_DEADLINE_MS;
	}

	async #settleExpiredSubmissionRetry(bound: BoundTurn): Promise<void> {
		const opRef = bound.turn.opRef;
		const triggerId = bound.turn.triggerMessageId;
		const attempts = submissionRetryAttemptCount(this.#manager.database, this.originKey, triggerId);
		const startedAt = submissionRetryStartedAt(this.#manager.database, this.originKey, triggerId);
		this.#manager.log(
			`submission_retry_expired origin=${this.originKey} epoch=${bound.epoch} session=${bound.sessionId} opRef=${opRef} attempts=${attempts}${startedAt === undefined ? "" : ` heldMs=${this.#manager.now() - startedAt}`}`,
			"warn",
		);
		bound.tail?.setTurnRunning(false);
		try {
			await bound.tail?.close();
		} catch (closeError) {
			this.#manager.log(
				`submission_retry_expired_tail_close_failed origin=${this.originKey} opRef=${opRef} detail=${safeDiagnostic(closeError)}`,
				"warn",
			);
		}
		bound.tail = undefined;
		const error = new GjcRuntimeError(
			"submission_retry_expired: the host stayed busy through the retry deadline; send the request again",
			{
				code: "submission_retry_expired",
				message: "the host stayed busy through the retry deadline; send the request again",
			},
		);
		if (!bound.retired || bound.answerWanted) {
			this.#expirePendingTerminalNotice(triggerId);
			try {
				await bound.lifecycle.onFailure?.({ ...bound, error, forceFailureNotice: true });
			} catch (noticeError) {
				this.#manager.log(
					`submission_retry_expired_notice_failed origin=${this.originKey} opRef=${opRef} detail=${safeDiagnostic(noticeError)}`,
					"error",
				);
				this.#scheduleStatusRecheck(bound);
				return;
			}
		}
		const completed = this.#manager.database.transaction((tx) =>
			completeInboundTurn(this.#manager.database, tx, opRef, "turn_failed"),
		);
		await this.#notifySettled(bound);
		if (completed > 0 || this.#manager.database.inbox.turnRow(opRef)?.turn_state === "done")
			await this.#settleAfterTerminal(bound);
	}

	/**
	 * Closes a stalled turn only after guarded host termination positively
	 * confirmed producer exit. Registry absence alone never authorizes cutoff.
	 * The original trigger is completed without replay and the owner is notified.
	 */
	async #closeTerminatedStalledTurn(bound: BoundTurn): Promise<void> {
		if (!bound.stallHostTerminated) return;
		const database = this.#manager.database;
		const owner = {
			opRef: bound.turn.opRef,
			originKey: this.originKey,
			sessionId: bound.sessionId,
			epoch: bound.epoch,
			repo: this.#manager.repo,
		};
		// Only a still-open trigger is closed: a repeat call after completion (or
		// after a restart that already closed it) sends no second notice.
		const open = database.inbox.turnRow(bound.turn.opRef);
		if (!open || open.state !== "pending" || (open.turn_state !== "accepted" && open.turn_state !== "bound")) {
			await this.#forgetClosed(bound);
			return;
		}
		if (!confirmedStalledExit(database, owner)) return;
		this.#holdSweeps.delete(bound.turn.opRef);
		bound.tail?.setTurnRunning(false);
		this.#flushStaleOutput(bound, "session_gone");
		await bound.tail?.close();
		const discarded = bound.retired && !bound.answerWanted;
		// The notice is persisted BEFORE the trigger closes. If persisting it
		// throws, the trigger stays open and the next sweep retries the same
		// deterministic notice: a closed turn never silently loses it.
		if (!discarded) {
			const message =
				"the session running this turn produced no terminal event before the stall deadline; the request was not resent";
			try {
				// A reply that properly concluded (stopReason "stop", probed before the
				// host was stopped) is the turn's answer: it is delivered through the
				// terminal slot (mid-work text no longer reached chat on its own, #914)
				// and no notice follows. An unreadable or non-"stop" transcript keeps
				// the notice (fail safe).
				const recoveredText = stalledAnswer(database, owner);
				const forceFailureNotice = !recoveredText;
				if (!forceFailureNotice)
					this.#manager.log(
						`stall_turn_answered_properly origin=${this.originKey} epoch=${bound.epoch} opRef=${bound.turn.opRef} last_stop_reason=stop`,
					);
				this.#expirePendingTerminalNotice(bound.turn.triggerMessageId);
				await bound.lifecycle.onFailure?.({
					...bound,
					error: new GjcRuntimeError(`session_unavailable: ${message}`, { code: "session_unavailable", message }),
					...(recoveredText ? { recoveredText } : {}),
					forceFailureNotice,
				});
			} catch (error) {
				this.#scheduleStatusRecheck(bound);
				throw error;
			}
		}
		// Completion and the rotation away from the dead binding commit together, so
		// a crash between them cannot leave the next message aimed at the dead session.
		// Only the CURRENT turn of the CURRENT epoch rotates: a retired turn or a
		// turn a newer epoch already replaced never tears down the live binding.
		let completed: number;
		try {
			completed = database.transaction((tx) => {
				if (!confirmedStalledExit(database, owner)) throw new Error("stalled exit completion lost its fence");
				const session = database.bindings.getSessionRecord(this.originKey);
				const rotate =
					!bound.retired &&
					this.#current === bound &&
					session?.epoch === bound.epoch &&
					session.sessionId === bound.sessionId;
				const changed = completeInboundTurn(database, tx, bound.turn.opRef, discarded ? "retired" : "turn_failed");
				if (changed === 1 && rotate) database.bindings.rotateEpoch(tx, this.originKey);
				return changed;
			});
		} catch (error) {
			this.#scheduleStatusRecheck(bound);
			throw error;
		}
		for (const held of database.inbox.steersHeld(bound.turn.opRef))
			await this.#abandonHeldSteer(held, bound.turn.opRef, bound);
		this.#manager.log(
			`${discarded ? "retired_turn_closed" : "accepted_turn_closed"} origin=${this.originKey} epoch=${bound.epoch} opRef=${bound.turn.opRef} session=${bound.sessionId} reason=stalled_no_terminal_event`,
		);
		if (completed === 0) {
			await this.#forgetClosed(bound);
			return;
		}
		await this.#notifySettled(bound);
		await this.#settleAfterTerminal(bound);
	}

	/**
	 * Parks an escalated retired hold (#686) whose host has stayed provably not
	 * live for `retiredHoldAbandonMs` while its operation state stayed unknown or
	 * unreadable. #718 keeps such a hold open so a late answer can still land,
	 * and parking keeps that: the hold, its tail and its answer path stay, only
	 * the per-minute status spawn becomes hourly. Those spawns are what piled up
	 * on a long-lived gateway until the broker stopped answering live turns.
	 * The hold is never closed on this evidence (an absent host PID is not proof
	 * that every producer of the op exited); any readable status unparks it.
	 *
	 * Parking needs all of:
	 * - the origin confirmed the escalation notice (not merely queued it), so the
	 *   user was told before the hold goes quiet; no second notice is sent;
	 * - a positive `live=false` read when the window opened and when it ended;
	 *   a disowned id or unanswerable liveness proves nothing and keeps waiting;
	 * - the same host incarnation, and the same activity stamp, at both reads:
	 *   a host that revived in between (and might have finished the op while
	 *   status was unreadable) is a new incarnation, and opens a new window;
	 * - no status other than unknown in between (cleared by the caller).
	 * Liveness is read only when the window opens and when it ends. Returns true
	 * only when the trigger turned out to be already settled and was forgotten.
	 */
	async #parkDeadRetiredHold(bound: BoundTurn): Promise<boolean> {
		if (!bound.retired || !bound.answerWanted) return false;
		const database = this.#manager.database;
		const opRef = bound.turn.opRef;
		if (database.core.metaGet(escalatedHoldKey(opRef)) === undefined) return false;
		// An escalation notice not yet handed to delivery keeps its trigger, as retention does.
		if (database.core.metaGet(escalationNoticeKey(this.originKey, opRef)) !== undefined) return false;
		const trigger = database.inbox.turnRow(opRef);
		if (!trigger) return false;
		const confirmedKey = escalationNoticeConfirmedKey(opRef);
		const linkKey = escalationNoticeLinkKey(trigger);
		if (database.core.metaGet(confirmedKey) === undefined) {
			// Until the confirmation is durable, the ledger row is the only proof the
			// user was told, so a hold escalated before the link existed gets it now.
			this.#linkEscalationNotice(trigger);
			const receipt = this.#manager.escalationNoticeReceipt(this.originKey, trigger);
			if (receipt === "missing") {
				// No row at all: the notice of a hold escalated before the retention
				// link existed was pruned, so nothing can ever prove the user was told.
				// Post it once more under its deterministic id, so the ledger can
				// confirm it; a missing row is never read as confirmed, and the
				// held operation itself is never resent.
				await this.#reissueEscalationNotice(opRef);
				return false;
			}
			// Queued is not delivered: an adapter offline past the outbox TTL expires
			// the notice, and closing then would leave the user told nothing.
			if (receipt !== "confirmed") return false;
			// The durable marker replaces the row as proof: release the retention
			// pin with it, so a hold parked for months keeps no payload around.
			database.transaction(() => {
				database.core.metaSet(confirmedKey, "1");
				database.core.metaDelete(linkKey);
			});
		} else if (database.core.metaGet(linkKey) !== undefined) {
			database.core.metaDelete(linkKey);
		}
		const now = this.#manager.now();
		const deadSinceKey = retiredHoldDeadSinceKey(opRef);
		const mark = parseDeadHostMark(database.core.metaGet(deadSinceKey));
		if (mark && now - mark.at < this.#manager.retiredHoldAbandonMs) return false;
		const host = await this.#bindingState(bound.sessionId);
		if (host.live === true) {
			// A live host may still produce the answer: the window starts over.
			this.#clearRetiredHoldDeadSince(opRef);
			return false;
		}
		// Only a positive not-live read is evidence. Unanswerable liveness, or a
		// disowned id (the broker lost the route; a detached host may still run),
		// proves nothing: keep the window and ask again next sweep.
		if (host.live !== false) return false;
		// Without a host identity and an activity stamp, a revival or late work in
		// between could not be ruled out: keep the window and ask again next sweep.
		const activityAt = host.activity?.at;
		if (!host.hostIncarnation || activityAt === undefined) return false;
		const sameHost =
			mark !== undefined && mark.hostIncarnation === host.hostIncarnation && mark.activityAt === activityAt;
		if (!sameHost) {
			// First dead read, or the host ran in between: (re)open the window on what is seen now.
			const next: DeadHostMark = { at: now, hostIncarnation: host.hostIncarnation, activityAt };
			database.core.metaSet(deadSinceKey, JSON.stringify(next));
			if (mark)
				this.#manager.log(
					`retired_hold_window_restarted origin=${this.originKey} opRef=${opRef} reason=host_changed`,
					"warn",
				);
			return false;
		}
		if (!openHoldTrigger(trigger)) {
			this.#clearRetiredHoldDeadSince(opRef);
			await this.#forgetClosed(bound);
			return true;
		}
		// Broker non-liveness is not producer exit: a detached host process can
		// still be running the op (`session_not_live_but_process_live`). Park only
		// on the port's process probe; absent or inconclusive evidence keeps the
		// hold swept every minute, and the window, for the next sweep.
		if (!(await this.#producerExited(bound))) {
			if (!this.#producerPresentLogged.has(opRef)) {
				this.#producerPresentLogged.add(opRef);
				this.#manager.log(
					`retired_hold_kept origin=${this.originKey} epoch=${bound.epoch} opRef=${opRef} session=${bound.sessionId} notLiveMs=${now - mark.at} host=${host.hostIncarnation} reason=producer_exit_unproven`,
					"warn",
				);
			}
			return false;
		}
		this.#producerPresentLogged.delete(opRef);
		// Nothing is forgotten: the hold, its retired tail and its late answer stay
		// exactly as #718 left them; only the per-sweep status spawn becomes hourly.
		// Any readable evidence unparks it. Closing on this evidence is deliberately
		// not offered: an absent host PID is not an identity-correlated proof that
		// every producer of the op has exited.
		const parkedKey = retiredHoldParkedKey(opRef);
		if (database.core.metaGet(parkedKey) === undefined) {
			database.core.metaSet(parkedKey, JSON.stringify({ at: now, probedAt: now } satisfies ParkedMark));
			this.#manager.log(
				`retired_hold_parked origin=${this.originKey} epoch=${bound.epoch} opRef=${opRef} session=${bound.sessionId} notLiveMs=${now - mark.at} host=${host.hostIncarnation} probeEveryMs=${RETIRED_HOLD_PARKED_PROBE_MS} reason=host_not_live`,
				"warn",
			);
		}
		return false;
	}

	/** Keeps the notice row of an open hold past retention; a settled trigger's retried notice is not linked (its proof is no longer needed). */
	#linkEscalationNotice(trigger: InboundMessageRow): void {
		if (!openHoldTrigger(trigger)) return;
		const key = escalationNoticeLinkKey(trigger);
		const database = this.#manager.database;
		if (database.core.metaGet(key) === undefined) database.core.metaSet(key, trigger.turn_op_ref ?? "");
	}

	/** True only on the port's positive process-exit evidence; no probe, a failed probe, or a present process is false. */
	async #producerExited(bound: BoundTurn): Promise<boolean> {
		return await this.#hostProcessExited(bound.sessionId);
	}

	/** Posts a hold's escalation notice again, once, when its ledger row is gone; logged as an audit line. */
	async #reissueEscalationNotice(opRef: string): Promise<void> {
		const database = this.#manager.database;
		const reissuedKey = escalationNoticeReissuedKey(opRef);
		const scheduled = database.transaction(() => {
			if (database.core.metaGet(reissuedKey) !== undefined) return false;
			database.core.metaSet(reissuedKey, new Date(this.#manager.now()).toISOString());
			database.core.metaSet(escalationNoticeKey(this.originKey, opRef), ESCALATION_NOTICE_REISSUE);
			return true;
		});
		if (!scheduled) return;
		this.#manager.log(
			`escalation_notice_reissued origin=${this.originKey} opRef=${opRef} reason=receipt_missing`,
			"warn",
		);
		await this.#emitEscalationNotices();
	}

	#clearRetiredHoldDeadSince(opRef: string): void {
		const database = this.#manager.database;
		const key = retiredHoldDeadSinceKey(opRef);
		if (database.core.metaGet(key) !== undefined) database.core.metaDelete(key);
		const parkedKey = retiredHoldParkedKey(opRef);
		if (database.core.metaGet(parkedKey) !== undefined) {
			// Readable evidence, or a live host: the hold is swept every minute again.
			database.core.metaDelete(parkedKey);
			this.#manager.log(`retired_hold_unparked origin=${this.originKey} opRef=${opRef} reason=evidence`, "warn");
		}
	}

	/**
	 * Whether this sweep may read the op's status: always for an unparked hold;
	 * for a parked one, once per {@link RETIRED_HOLD_PARKED_PROBE_MS}, stamping
	 * the probe so a restart does not reset the cadence.
	 */
	#parkedProbeDue(bound: BoundTurn): boolean {
		const database = this.#manager.database;
		const key = retiredHoldParkedKey(bound.turn.opRef);
		const parked = parseParkedMark(database.core.metaGet(key));
		if (!parked) return true;
		const now = this.#manager.now();
		if (now - parked.probedAt < RETIRED_HOLD_PARKED_PROBE_MS) return false;
		database.core.metaSet(key, JSON.stringify({ at: parked.at, probedAt: now } satisfies ParkedMark));
		return true;
	}

	/** Drops actor tracking for a turn that is already closed durably, then serves anything queued behind it. */
	async #forgetClosed(bound: BoundTurn): Promise<void> {
		bound.humanSteerTexts.clear();
		bound.seenUserEventIds.clear();
		this.#holdSweeps.delete(bound.turn.opRef);
		this.#producerPresentLogged.delete(bound.turn.opRef);
		this.#clearStallReconciliation(bound);
		this.#cancelStatusRecheck(bound);
		if (bound.retired) {
			this.#retired.delete(retiredKey(bound));
			this.#clearRetiredReattach(bound);
		} else if (this.#current === bound) {
			this.#current = undefined;
			this.#state = "idle";
			if (bound.stallHostTerminated) {
				if (this.#hostSessionId === bound.sessionId) this.#hostSessionId = undefined;
			} else if (!bound.stallHostTerminating) this.#touchHost(bound.sessionId);
			await this.#dispatchNext();
			if (!bound.stallHostTerminated && !bound.stallHostTerminating && this.hostIdle) this.#manager.hostFreed();
		}
	}

	/** Best-effort: a presentation hook failing must never keep the origin from re-dispatching. */
	async #notifyReleased(bound: BoundTurn): Promise<void> {
		await this.#releaseLifecycle(bound.lifecycle, bound);
	}

	async #releaseLifecycle(lifecycle: PersonaTurnLifecycle, identity: PersonaTurnIdentity): Promise<void> {
		try {
			await lifecycle.onReleased?.(identity);
		} catch (error) {
			this.#manager.log(
				`persona_release_hook_failed origin=${this.originKey} detail=${safeDiagnostic(error)}`,
				"error",
			);
		}
	}

	/**
	 * A reopened relay is a fresh connection: the host streams the running
	 * turn's content only to the connection that submitted it, so a reattached
	 * handle carries commands and the stall alarm, never this turn's content.
	 */
	async #reattachCurrentTail(bound: BoundTurn): Promise<void> {
		const tail = await this.#attachTail(bound.sessionId, bound.epoch, false);
		bound.tail = tail;
		bound.brokerGeneration = this.#manager.brokerGeneration;
		bound.detached = false;
		bound.tailEvidenceUnavailable = true;
		tail.beginTurn(bound.turn.opRef);
		tail.setTurnRunning(true);
		// Nothing on this handle will ever announce the turn's end: settle it from
		// status now and on every later sweep instead of waiting for content.
		await this.#reconcileBound(bound);
	}

	#scheduleRetiredReattach(bound: BoundTurn, attempt = 0): void {
		const key = retiredKey(bound);
		if (
			this.#retiredReattachTimers.has(key) ||
			attempt >= RETIRED_REATTACH_MAX_ATTEMPTS ||
			bound.tailEvidenceUnavailable
		)
			return;
		const timer = this.#manager.schedule(() => {
			this.#retiredReattachTimers.delete(key);
			void this.enqueue(async () => {
				if (this.#retired.get(key) !== bound || !bound.detached || bound.tailEvidenceUnavailable) return;
				if (this.#quarantinedTurn(bound.turn.opRef)) return;
				try {
					const tail = await this.#attachTail(bound.sessionId, bound.epoch, true);
					bound.tail = tail;
					bound.brokerGeneration = this.#manager.brokerGeneration;
					bound.detached = false;
					bound.tailEvidenceUnavailable = true;
					tail.beginTurn(bound.turn.opRef);
					tail.setTurnRunning(true);
				} catch (error) {
					if (error instanceof TailCapacityError) {
						this.#scheduleRetiredReattach(bound, attempt + 1);
						return;
					}
					this.#logRecoveryHoldOnce(bound.turn, "retired_tail_reattach_failed", `detail=${safeDiagnostic(error)}`);
					return;
				}
				// A reopened relay never carries the retired turn's content; its
				// terminal is read from status, starting now. Any cold reads of this
				// retired hold share the periodic sweep bound, not interactive capacity.
				await this.#manager.sweepLimiter.run(() => this.#reconcileBound(bound));
			}).catch(() => {});
		}, RETIRED_REATTACH_DELAY_MS);
		this.#retiredReattachTimers.set(key, timer);
	}

	#clearRetiredReattach(bound: BoundTurn): void {
		for (const key of [retiredKey(bound), `status:${retiredKey(bound)}`]) {
			const timer = this.#retiredReattachTimers.get(key);
			if (timer !== undefined) this.#manager.cancel(timer);
			this.#retiredReattachTimers.delete(key);
		}
	}

	#clearStallReconciliation(bound: BoundTurn): void {
		if (!bound.statusRecheckAfterStall) return;
		bound.statusRecheckAfterStall = false;
		bound.stallStartedAtMs = undefined;
		bound.stallActivityVersion = undefined;
		bound.stallTerminationWarningLogged = false;
		// Unknown-status sweeps are also the legacy recovery-hold signal checked
		// by the next stall. Resumed activity invalidates that hold as well.
		this.#holdSweeps.delete(bound.turn.opRef);
		if (!bound.tailEvidenceUnavailable) this.#cancelStatusRecheck(bound);
	}

	#cancelStatusRecheck(bound: BoundTurn): void {
		const key = `status:${retiredKey(bound)}`;
		const timer = this.#retiredReattachTimers.get(key);
		if (timer !== undefined) this.#manager.cancel(timer);
		this.#retiredReattachTimers.delete(key);
	}

	#scheduleHostTerminationRecheck(sessionId: string): void {
		const key = `host-termination:${sessionId}`;
		if (this.#retiredReattachTimers.has(key)) return;
		const timer = this.#manager.schedule(() => {
			this.#retiredReattachTimers.delete(key);
			if (this.#stopped || this.#manager.stopped) return;
			void this.enqueue(async () => await this.#reconcileTerminatingHost(sessionId)).catch((error: unknown) =>
				this.#manager.log(
					`persona_host_termination_recheck_failed origin=${this.originKey} detail=${safeDiagnostic(error)}`,
					"warn",
				),
			);
		}, HOST_TERMINATION_RECHECK_MS);
		this.#retiredReattachTimers.set(key, timer);
	}

	async #reconcileTerminatingHost(sessionId: string): Promise<void> {
		if (this.#hostTerminatingSessionId !== sessionId) return;
		const port = this.#manager.port;
		if (!port.terminateHost) {
			this.#scheduleHostTerminationRecheck(sessionId);
			return;
		}
		// Reset may have retired the signalled turn while its confirmation timer
		// remained pending. Resolve only that captured original, never its successor.
		const bound = [this.#current, ...this.#retired.values()].find((candidate) => {
			const owner = candidate?.stallExitOwner;
			return (
				candidate !== undefined &&
				owner !== undefined &&
				candidate.sessionId === sessionId &&
				owner.sessionId === sessionId &&
				owner.opRef === candidate.turn.opRef &&
				owner.originKey === this.originKey &&
				owner.epoch === candidate.epoch &&
				owner.repo === this.#manager.repo
			);
		});
		const exitOwner = bound?.stallExitOwner;
		let result: TerminateHostOutcome;
		try {
			result = await port.terminateHost({ sessionId, repo: this.#manager.repo });
		} catch {
			this.#scheduleHostTerminationRecheck(sessionId);
			return;
		}
		if (result.outcome !== "terminated" && result.outcome !== "already_gone") {
			this.#scheduleHostTerminationRecheck(sessionId);
			return;
		}
		// No awaited cleanup may precede the durable confirmation.
		if (bound && !persistStalledExit(this.#manager.database, exitOwner, result.outcome)) return;
		this.#reportOwedOnHostExit(sessionId, "gateway_exit");
		if (this.#observer?.sessionId === sessionId) await this.#closeObserver("host_terminated");
		this.#hostTerminatingSessionId = undefined;
		if (this.#hostSessionId === sessionId) this.#hostSessionId = undefined;
		if (bound) {
			bound.stallHostTerminating = false;
			bound.stallHostTerminated = true;
		}
		this.#manager.log(
			`${bound ? "stalled_turn_host_exit_confirmed" : "persona_host_exit_confirmed"} origin=${this.originKey} session=${sessionId} outcome=${result.outcome}`,
			"warn",
		);
		this.#manager.hostFreed();
		if (bound) await this.#reconcileBound(bound);
	}

	/**
	 * Bounded status poll for a lost or stalled tail; one timer per turn, backing off.
	 * An escalated retired hold is never polled this way: its user was already
	 * told, so the periodic sweep alone reads it (#715: 5 s polls ran for hours).
	 */
	#scheduleStatusRecheck(bound: BoundTurn): void {
		const key = `status:${retiredKey(bound)}`;
		if (this.#retiredReattachTimers.has(key)) return;
		if (bound.retired && this.#manager.database.core.metaGet(escalatedHoldKey(bound.turn.opRef)) !== undefined) return;
		const delay = Math.min(STATUS_RECHECK_MAX_MS, STATUS_RECHECK_MIN_MS * 2 ** bound.statusRechecks);
		bound.statusRechecks += 1;
		const timer = this.#manager.schedule(() => {
			this.#retiredReattachTimers.delete(key);
			if (this.#stopped || this.#manager.stopped) return;
			void this.enqueue(async () => {
				if (this.#current !== bound && this.#retired.get(retiredKey(bound)) !== bound) return;
				await this.#reconcileBound(bound);
			}).catch((error: unknown) =>
				this.#manager.log(
					`persona_status_recheck_failed origin=${this.originKey} detail=${safeDiagnostic(error)}`,
					"error",
				),
			);
		}, delay);
		this.#retiredReattachTimers.set(key, timer);
	}

	/**
	 * End an obsolete session host after its final turn is settled, or after a
	 * stalled retired turn is discarded. The latter remains in `#retired` for
	 * status reconciliation, so callers may exclude that one hold while the
	 * same-session guard still protects every other live or retired turn.
	 */
	async #terminateRetiredSession(sessionId: string, reason: string, except?: BoundTurn): Promise<void> {
		const port = this.#manager.port;
		if (!port.terminateHost) return;
		if (except?.retiredHostTerminationAttempted) return;
		if (this.#current?.sessionId === sessionId) return;
		if (this.#manager.database.bindings.getSessionRecord(this.originKey)?.sessionId === sessionId) return;
		for (const other of this.#retired.values()) if (other !== except && other.sessionId === sessionId) return;
		if (except) except.retiredHostTerminationAttempted = true;
		if (this.#hostSessionId === sessionId) this.#hostSessionId = undefined;
		let jobs: string | undefined;
		if (port.runningJobs) {
			try {
				const running = await port.runningJobs({ sessionId, repo: this.#manager.repo });
				if (running.length > 0)
					jobs = `count=${running.length} jobs=${JSON.stringify(running.map((job) => `${job.type}:${job.id}:${job.label}`))}`;
			} catch (error) {
				jobs = `count=unknown detail=${safeDiagnostic(error)}`;
			}
		}
		try {
			const result = await port.terminateHost({ sessionId, repo: this.#manager.repo });
			this.#manager.log(
				`retired_session_host origin=${this.originKey} session=${sessionId} reason=${reason} outcome=${result.outcome}${
					"pid" in result ? ` pid=${result.pid}` : ""
				}${result.outcome === "refused" ? ` detail=${result.reason}` : ""}${
					result.outcome === "not_a_host" ? ` command=${JSON.stringify(result.command)}` : ""
				}`,
				result.outcome === "refused" ? "error" : result.outcome === "not_a_host" ? "warn" : "info",
			);
			if (jobs && result.outcome === "terminated")
				this.#manager.log(
					`retired_session_host_jobs_lost origin=${this.originKey} session=${sessionId} reason=${reason} ${jobs}`,
				);
		} catch (error) {
			this.#manager.log(
				`retired_session_host origin=${this.originKey} session=${sessionId} reason=${reason} outcome=error detail=${safeDiagnostic(error)}`,
				"error",
			);
		}
	}

	#dispatchFloorMs(opRef: string): number | undefined {
		const dispatchedAt = this.#manager.database.inbox.turnDispatchedAt(opRef);
		const at = dispatchedAt ? Date.parse(dispatchedAt) : Number.NaN;
		return Number.isFinite(at) ? at : undefined;
	}

	#findBound(sessionId: string, epoch: number, brokerGeneration: number): BoundTurn | undefined {
		if (
			this.#current?.sessionId === sessionId &&
			this.#current.epoch === epoch &&
			this.#current.brokerGeneration === brokerGeneration
		) {
			return this.#current;
		}
		return [...this.#retired.values()].find(
			(bound) => bound.sessionId === sessionId && bound.epoch === epoch && bound.brokerGeneration === brokerGeneration,
		);
	}

	#epoch(): number {
		return this.#manager.database.bindings.getSessionRecord(this.originKey)?.epoch ?? 0;
	}

	/** Reads only bounded saved-transcript evidence for a current failed turn. */
	async #classifyFailedTurn(bound: BoundTurn, report: StatusReport): Promise<FailedTurnEvidence | undefined> {
		const port = this.#manager.port;
		const startedAt = report.status.startedAt;
		const terminalAt = report.status.terminalAt;
		if (
			report.status.status !== "failed" ||
			report.operationRef !== bound.turn.opRef ||
			bound.retired ||
			this.#current !== bound ||
			bound.epoch !== this.#epoch() ||
			bound.brokerGeneration !== this.#manager.brokerGeneration ||
			!port.failedTurnEvidence ||
			typeof startedAt !== "number" ||
			!Number.isFinite(startedAt) ||
			startedAt <= 0 ||
			typeof terminalAt !== "number" ||
			!Number.isFinite(terminalAt) ||
			terminalAt < startedAt ||
			terminalAt > this.#manager.now() ||
			bound.dispatchedAtMs === undefined ||
			startedAt + TURN_FLOOR_SKEW_MS < bound.dispatchedAtMs
		)
			return undefined;
		try {
			return await port.failedTurnEvidence({
				sessionId: bound.sessionId,
				repo: this.#manager.repo,
				startedAtMs: startedAt,
				terminalAtMs: terminalAt,
			});
		} catch {
			this.#manager.log(`failed_turn_evidence_unavailable origin=${this.originKey} opRef=${bound.turn.opRef}`, "error");
			return undefined;
		}
	}

	/**
	 * Exact context/request failures, a wedged prompt submission and repeated
	 * submission failures reset only the next binding; the failed trigger is
	 * completed, never resent. Quota, rate-limit and policy-refusal failures
	 * never reset: the session is fine, the request (or the account) is not.
	 */
	#resetFailedTurn(
		bound: BoundTurn,
		report: StatusReport,
		evidence: FailedTurnEvidence | undefined,
		terminalRebind: string | undefined,
	): boolean {
		const wedged = isWedgedSubmission(report);
		const reason = wedged ? "submission_wedged" : evidence?.reason;
		if (reason !== undefined)
			this.#manager.log(`failed_turn_classified origin=${this.originKey} opRef=${bound.turn.opRef} reason=${reason}`);
		const { startedAt, terminalAt } = report.status;
		const isSubmissionPhaseFailure = report.status.outcome?.phase === "submission";
		// The SDK reports no startedAt for a prompt that never started (#477), so a
		// submission-phase failure is fenced by its terminalAt instead.
		const turnFloor =
			typeof startedAt === "number" && Number.isFinite(startedAt) && startedAt > 0
				? startedAt
				: isSubmissionPhaseFailure
					? terminalAt
					: undefined;
		if (
			report.status.status !== "failed" ||
			report.operationRef !== bound.turn.opRef ||
			this.#current !== bound ||
			bound.retired ||
			bound.epoch !== this.#epoch() ||
			bound.brokerGeneration !== this.#manager.brokerGeneration ||
			this.#stopped ||
			this.#manager.stopped ||
			typeof terminalAt !== "number" ||
			!Number.isFinite(terminalAt) ||
			typeof turnFloor !== "number" ||
			terminalAt < turnFloor ||
			terminalAt > this.#manager.now() ||
			bound.dispatchedAtMs === undefined ||
			turnFloor + TURN_FLOOR_SKEW_MS < bound.dispatchedAtMs
		)
			return false;
		// A wedged submission never started, so gjc reports no start time; only
		// transcript evidence is tied to the turn's own time window.
		if (
			!wedged &&
			(typeof report.status.startedAt !== "number" ||
				!Number.isFinite(report.status.startedAt) ||
				report.status.startedAt <= 0 ||
				typeof report.status.terminalAt !== "number" ||
				!Number.isFinite(report.status.terminalAt) ||
				report.status.terminalAt < report.status.startedAt ||
				report.status.terminalAt > this.#manager.now() ||
				bound.dispatchedAtMs === undefined ||
				report.status.startedAt + TURN_FLOOR_SKEW_MS < bound.dispatchedAtMs)
		)
			return false;
		if (reason === "provider_quota_exhausted" || reason === "provider_rate_limited" || reason === "provider_refusal") {
			this.#submissionFailures.delete(bound.sessionId);
			return false;
		}
		let repeatedSubmissionFailure = false;
		if (isSubmissionPhaseFailure) {
			const count = Math.min(2, (this.#submissionFailures.get(bound.sessionId) ?? 0) + 1);
			this.#submissionFailures.set(bound.sessionId, count);
			repeatedSubmissionFailure = count >= 2;
		} else this.#submissionFailures.delete(bound.sessionId);
		const resetReason = wedged
			? "submission_wedged"
			: terminalRebind
				? "terminal_rebindable"
				: evidence?.reason === "unsupported_input_status" || evidence?.reason === "context_exhausted"
					? evidence.reason
					: repeatedSubmissionFailure
						? "repeated_submission_failure"
						: undefined;
		if (!resetReason) return false;
		const nextEpoch = this.#manager.database.transaction((tx) =>
			resetFailedTurn(this.#manager.database, tx, {
				originKey: this.originKey,
				epoch: bound.epoch,
				sessionId: bound.sessionId,
				opRef: bound.turn.opRef,
				triggerMessageId: bound.turn.triggerMessageId,
				bypassCap: resetReason === "repeated_submission_failure",
			}),
		);
		if (nextEpoch === undefined) {
			if (
				failedTurnResetCapped(this.#manager.database, this.originKey) &&
				!this.#loggedCappedFailedTurnSessions.has(bound.sessionId)
			) {
				this.#loggedCappedFailedTurnSessions.add(bound.sessionId);
				this.#manager.log(
					`failed_turn_reset_capped origin=${this.originKey} epoch=${bound.epoch} session=${bound.sessionId} opRef=${bound.turn.opRef} reason=${resetReason}`,
				);
			}
			return false;
		}
		this.#submissionFailures.delete(bound.sessionId);
		this.#manager.log(
			`session_reset_after_failed_turn origin=${this.originKey} epoch=${bound.epoch} nextEpoch=${nextEpoch} opRef=${bound.turn.opRef} reason=${resetReason}`,
		);
		return true;
	}
}

const TERMINAL_ABORT_CODES: ReadonlySet<string> = new Set(["cancelled", "canceled", "aborted"]);

/**
 * Trusted runtime-owned rebindable terminal code for a failed conversation
 * turn. Provider-supplied codes are not session-health diagnoses, and explicit
 * cancellation/abort outcomes prove nothing about session poisoning, so neither
 * triggers a roll.
 */
function terminalRebindCode(report: StatusReport): string | undefined {
	if (report.status.status !== "failed") return undefined;
	const outcome = report.status.outcome;
	if (
		(outcome?.reason !== undefined && TERMINAL_ABORT_CODES.has(outcome.reason)) ||
		(outcome?.code !== undefined && TERMINAL_ABORT_CODES.has(outcome.code)) ||
		(outcome?.providerCode !== undefined && TERMINAL_ABORT_CODES.has(outcome.providerCode))
	)
		return undefined;
	for (const code of [report.status.error?.code, outcome?.code]) if (isRebindableCode(code)) return code;
	return undefined;
}

/**
 * gajae-code reports a prompt the host accepted but never got into the agent as
 * `phase=submission` (no start, no activity). An agent-runtime cause there - e.g.
 * `Timed out waiting for prior agent run to finish before prompting.` while the
 * pre-prompt compaction of a session at gjc's 300K-token ceiling holds the agent -
 * repeats on every later prompt to the same session (2026-09-30: eight in a row
 * over 80 minutes, fixed only by the 3h idle reset). It earns the same one-shot
 * reset as an exhausted context. Provider/transport failures and cancellations
 * stay on their session.
 */
function isWedgedSubmission(report: StatusReport): boolean {
	const outcome = report.status.outcome;
	if (outcome?.phase !== "submission" || outcome.provenance !== "agent_failed" || outcome.category !== "agent_runtime")
		return false;
	return ![report.status.error?.code, outcome.code, outcome.providerCode].includes("aborted");
}

/** Provider/transport codes that describe an origin-wide outage, not one request. */
const ORIGIN_BREAKER_CODES = new Set([
	"provider_down",
	"provider_unavailable",
	"upstream_stream_interrupted",
	"upstream_error",
	"transport_reset",
	"stream_first_event_timeout",
	"empty_response",
	"server_is_overloaded",
	"provider_rate_limited",
	"provider_quota_exhausted",
]);

/**
 * agy reports an outage only as prose, with no provider code or category. Offline
 * it cannot load its model catalog, so it rejects the conversation's own model
 * selection (#1131). Neither message depends on what the participant wrote.
 */
const AGY_OUTAGE_MESSAGE = /^(?:invalid model selection \(|There was a network issue connecting to the server\b)/;

/**
 * Whether this terminal failure may feed the origin-wide identical-failure
 * breaker. Only recognized upstream availability or transport failures are
 * origin-wide; request-specific causes (provider_refusal, context overflow,
 * invalid input, rejected prompts) affect one message and must not stall other
 * participants' queued turns.
 */
function isOriginBreakerFailure(report: StatusReport, evidence?: FailedTurnEvidence): boolean {
	if (
		evidence?.reason === "provider_refusal" ||
		evidence?.reason === "context_exhausted" ||
		evidence?.reason === "unsupported_input_status"
	)
		return false;
	if (evidence?.reason === "provider_rate_limited" || evidence?.reason === "provider_quota_exhausted") return true;
	const outcome = report.status.outcome;
	if (outcome?.category === "provider_transport") return true;
	if (outcome?.category === "provider_rejected") return false;
	const candidates = [outcome?.providerCode, outcome?.code, report.status.error?.code];
	for (const candidate of candidates) {
		const code = typeof candidate === "string" ? sanitizeDiagnostic(candidate) : "";
		if (code && (ORIGIN_BREAKER_CODES.has(code) || /^provider_http_5\d\d$/.test(code))) return true;
	}
	return AGY_OUTAGE_MESSAGE.test(report.status.error?.message ?? outcome?.message ?? "");
}

/**
 * A terminal failure carries the runtime's own code, so the delivered notice
 * reads `[turn failed] <code>: <message>` and a rebindable code still earns its
 * `/new` hint. gajae-code redacts the message of a post-start failure down to a
 * fixed sentence (`Agent run failed after execution started.`), so the code is
 * the ENTIRE diagnosis — dropping it here made six distinct lost turns deliver
 * six identical, untriageable lines (#244).
 */
function terminalError(
	status: StatusReport,
	openTool?: { readonly name: string; readonly elapsedMs: number },
	evidence?: FailedTurnEvidence,
): GjcRuntimeError {
	const outcome = status.status.outcome;
	const providerCode = typeof outcome?.providerCode === "string" ? sanitizeDiagnostic(outcome.providerCode) : "";
	const provider = providerCode ? { providerCode } : {};
	if (evidence?.reason === "provider_rate_limited") {
		// The reset instant rides the line so the owner is told when resending can work.
		const terminalAt = status.status.terminalAt;
		const retryAt =
			evidence.retryAfterMs !== undefined && typeof terminalAt === "number" && Number.isFinite(terminalAt)
				? new Date(terminalAt + evidence.retryAfterMs).toISOString()
				: undefined;
		const cause = "model provider rate limit reached";
		const message = `${cause}${retryAt ? `; retry after ${retryAt}` : ""}`;
		return new GjcRuntimeError(`provider_rate_limited: ${message}`, {
			code: "provider_rate_limited",
			...provider,
			message,
			// Breaker identity stays on the stable cause: distinct retry deadlines
			// for one outage must not reset the consecutive-failure streak.
			causeIdentity: cause,
		});
	}
	if (evidence?.reason === "provider_quota_exhausted") {
		const message = "model provider quota/billing is exhausted (HTTP 402); switch the model preset";
		return new GjcRuntimeError(`provider_quota_exhausted: ${message}`, {
			code: "provider_quota_exhausted",
			...provider,
			message,
		});
	}
	if (evidence?.reason === "provider_refusal") {
		// The category is the provider's own policy token; the request itself is
		// what was declined, so resending it unchanged would fail the same way.
		const category = evidence.refusalCategory ? ` (${evidence.refusalCategory})` : "";
		const message = `the model provider refused this request under its usage policy${category}; rephrase or narrow the request`;
		return new GjcRuntimeError(`provider_refusal: ${message}`, { code: "provider_refusal", message });
	}
	const failure = status.status.error;
	const code = sanitizeDiagnostic(failure?.code ?? outcome?.code ?? "") || undefined;
	const reported =
		sanitizeDiagnostic(failure?.message ?? outcome?.message ?? "") ||
		// Never empty: a code-only failure still reports the code as its diagnosis,
		// and a failure with neither keeps the gateway's own framing (#14).
		code ||
		sanitizeDiagnostic(`session status ${status.status.status}`);
	// The redacted post-start sentence names no cause. A tool that started and
	// never finished is the one the reader needs (#210: a 300s `op whoami`).
	const message = openTool
		? `${reported} (a ${openTool.name} call had been running for ${Math.round(openTool.elapsedMs / 1000)}s without finishing)`
		: reported;
	return new GjcRuntimeError(`${code ? `${code}: ` : ""}${message}`, {
		...(code ? { code } : {}),
		...provider,
		message,
	});
}

/** The runtime's bounded failure classifiers, for the operator log only. */
function terminalFailureDiagnosis(status: StatusReport): string {
	const outcome = status.status.outcome;
	const failure = status.status.error;
	const fields: [string, string | undefined][] = [
		["code", failure?.code ?? outcome?.code],
		["provider_code", outcome?.providerCode ?? failure?.code],
		["phase", outcome?.phase],
		["category", outcome?.category],
		["provenance", outcome?.provenance],
		["cause", outcome?.failureCauseDiagnostic ?? failure?.message ?? outcome?.message],
	];
	// gajae-code keeps the real failure text only in its local log, keyed by
	// commandId/turnId (`SDK invocation failed`). Without them a redacted
	// `internal: Prompt submission failed.` cannot be joined to its cause.
	const correlation: [string, string | undefined][] = [
		["command", status.status.commandId],
		["turn", status.status.turnId],
	];
	return [
		...fields.map(([name, value]) => `${name}=${(value === undefined ? "" : sanitizeDiagnostic(value)) || "unknown"}`),
		...correlation.flatMap(([name, value]) => {
			const token = value?.replace(/[^A-Za-z0-9_.:-]/g, "").slice(0, 64);
			return token ? [`${name}=${token}`] : [];
		}),
	].join(" ");
}

/** A tool name bound for a log field and a chat notice: one token, bounded. */
function toolLabel(name: string): string {
	const label = name.replace(/[^A-Za-z0-9_.:-]/g, "").slice(0, 48);
	return label || "tool";
}

function safeDiagnostic(error: unknown): string {
	return sanitizeDiagnostic(error instanceof Error ? error.message : String(error)) || "sdk_error";
}

/**
 * Whether the status is a post-start provider-transport failure eligible for consideration.
 * Replay safety is checked separately against visible output, tool activity, and accepted steers.
 */
function isRetryableError(status: StatusReport, openTool?: boolean): boolean {
	const outcome = status.status.outcome;
	const category = outcome?.category;

	// Don't retry if a hung tool was detected
	if (openTool) return false;

	// Replay only a transient provider failure; agent_runtime can follow completed side effects.
	return category === "provider_transport" && outcome?.phase === "post_start";
}

/**
 * A steer is injected into a turn that is already reasoning about the trigger.
 * Without framing the model treats the newest text as the whole task and drops
 * the original request (live: answered "답하셈", ignored the question).
 *
 * The header also has to keep the model from FOLDING the steered message into
 * the turn's single final answer: batched messages then all got one late reply
 * instead of an answer to each as it arrived. It therefore asks for the
 * steered message to be answered in its own (mid-work) reply first, and only
 * then to resume the original request. When a steer is injected and the
 * assistant responds, that response is delivered mid-turn. All other
 * mid-work assistant text is suppressed; the final answer is delivered at
 * turn end. #167 still closes the steer window the
 * moment that reply is consumer-visible, so the next message starts its own
 * turn instead of piling onto this one.
 *
 * In a group room, though, every message of the conversation is steered into
 * the running turn, including people talking to each other. An unconditional
 * "answer this now" took the [SILENT] choice a fresh turn has away from the
 * model, and it answered a remark one human made to another (live, 2026-10-13).
 * A steer that did not address the persona (`directed: false`) is therefore
 * framed as conversation it may answer only when it is meant for it, with the
 * same [SILENT] convention as a normal turn; otherwise the model just continues.
 * The token is offered as the WHOLE reply: delivery drops any part that begins
 * or ends with it, so [SILENT] next to real progress text would swallow that
 * text.
 * The header stays one bracketed line followed by the body in both shapes.
 */
export function renderSteer(body: string, directed = true): string {
	if (!directed)
		return `[Another message in this conversation, received while you were still working on the previous request. It may not be meant for you: people here also talk to each other. If it is meant for you, answer it now in its own reply, then continue the previous request from where you left off; do not fold it into your final answer. If it is not meant for you (people talking among themselves, or addressed to someone else), do not answer it and do not mention it: just continue the previous request, and if you have nothing else to say, reply with exactly [SILENT] and nothing else. Do not restart or repeat what you already said.]\n${body}`;
	return `[Additional message from the user, received while you were still working on their previous request. Answer this message now, in its own reply, then continue the previous request from where you left off. Do not wait until the end and do not fold it into your final answer. Do not restart or repeat what you already said.]\n${body}`;
}

/**
 * Whether a steered chat message addressed the persona: a DM, an explicit
 * mention, or a reply to one of its own messages. A row without engagement
 * metadata (loopback, non-chat sources) is the operator talking to it.
 */
export function steerDirectedAtPersona(row: InboundMessageRow): boolean {
	if (!row.engagement_json) return true;
	const engagement = JSON.parse(row.engagement_json) as {
		readonly group?: boolean;
		readonly mentioned?: boolean;
		readonly replyTo?: { readonly fromSelf?: boolean };
	};
	return engagement.group !== true || engagement.mentioned === true || engagement.replyTo?.fromSelf === true;
}

function hasPersistedImages(imagesJson: string | null): boolean {
	if (imagesJson === null) return false;
	try {
		const parsed: unknown = JSON.parse(imagesJson);
		return !Array.isArray(parsed) || parsed.length > 0;
	} catch {
		return true;
	}
}

function internalLanguageText(text: string, conversationLanguage: SupportedLocale): string {
	return `${text}\n\n${conversationLanguageInstruction(conversationLanguage)}`;
}

function isHumanSteer(row: InboundMessageRow): boolean {
	if (row.source !== "platform") return false;
	// Handoffs and both kinds of wake share the platform inbox. Their requester
	// is not a speaker in this conversation, even if the relay names one.
	const engagement = row.engagement_json ? JSON.parse(row.engagement_json) : undefined;
	if (engagement?.handoff !== undefined || engagement?.internalWatchWake || engagement?.authorIsBot) return false;
	// The local operator has no platform author ID.
	return (
		row.origin_key.startsWith("loopback/") || (typeof engagement?.authorId === "string" && !!engagement.authorId.trim())
	);
}

function laneSteerText(
	row: InboundMessageRow,
	lifecycle: PersonaTurnLifecycle | undefined,
	conversationLanguage: SupportedLocale,
): string {
	if (row.source === "lane_report" && row.message_id.startsWith("agent-run/"))
		return internalLanguageText(row.body, conversationLanguage);
	if (row.source === "lane_report")
		return internalLanguageText(
			`[Internal report that arrived while you were working. Absorb it; mention it to the conversation only if useful.]\n\n${row.body}`,
			conversationLanguage,
		);
	return renderSteer(lifecycle?.renderSteer?.(row) ?? row.body, steerDirectedAtPersona(row));
}

/**
 * A `turn.steer` the runtime itself answered with `ok:false` (no running turn,
 * rejected text, unknown session) is a decision. A non-zero exit, a torn
 * envelope or a thrown transport error is not: the steer may or may not have
 * been recorded, and only a clientRef replay can tell.
 */
export function isDefinitiveSteerRejection(error: unknown): boolean {
	if (!(error instanceof GjcCliError) || error.exitCode !== 0) return false;
	const details = error.details as { code?: unknown; refused?: unknown } | undefined;
	return (
		details?.refused === true &&
		typeof details.code === "string" &&
		[
			"busy",
			"steer_refused",
			"invalid_params",
			"not_running",
			"no_active_turn",
			"client_ref_conflict",
			"session_not_found",
		].includes(details.code)
	);
}

/**
 * The SDK code carried by an error. gjc reports "the broker no longer serves
 * this session id" as `endpoint_stale` (0.17.x JSON envelopes, `GjcCliError`
 * details) or `not_found`; both mean exactly what the CLI calls
 * `session_unavailable`, so they are classified as that one code. Missing this
 * held every turn on a session a broker restart had dropped: status failed
 * with endpoint_stale forever and the turn was never released.
 */
function sdkStatusErrorCode(error: unknown): string | undefined {
	const code = (error as { code?: unknown } | undefined)?.code;
	const details = (error as { details?: unknown } | undefined)?.details;
	const detailCode = typeof details === "object" && details !== null ? (details as { code?: unknown }).code : undefined;
	const raw =
		typeof code === "string" && /^[a-z0-9_.-]{1,64}$/i.test(code)
			? code
			: typeof detailCode === "string" && /^[a-z0-9_.-]{1,64}$/i.test(detailCode)
				? detailCode
				: undefined;
	if (isSessionGoneCode(raw)) return "session_unavailable";
	if (raw) return raw;
	const message = error instanceof Error ? error.message : "";
	return /session_unavailable|endpoint_stale/.test(message) ? "session_unavailable" : undefined;
}

function isStructuredModelNotFoundFailure(error: unknown): boolean {
	if (sdkStatusErrorCode(error) !== "invalid_input") return false;
	const details = (error as { details?: unknown } | undefined)?.details;
	const message =
		typeof details === "object" && details !== null ? (details as { message?: unknown }).message : undefined;
	return typeof message === "string" && /^Model .+ was not found\.$/.test(message);
}

/**
 * Whether a preset model selection failure is non-transient and should terminate the turn.
 * Recognizes typed codes like `invalid_preset`, `invalid_input`, and `internal` (from gjc 0.20.0).
 */
function isNonTransientPresetFailure(error: unknown): boolean {
	const code = sdkStatusErrorCode(error);
	return code === "invalid_preset" || code === "invalid_model" || code === "invalid_input" || code === "internal";
}

/** Keeps raw platform identifiers in SQLite and derives a safe, fixed-length SDK client reference. */
export function personaTurnOpRef(
	instanceId: string,
	originKey: string,
	epoch: number,
	triggerMessageId: string,
	retryAttempt = 0,
): string {
	const digest = createHash("sha256")
		.update(`${instanceId}|${originKey}|${epoch}|${triggerMessageId}|${retryAttempt}`)
		.digest("hex")
		.slice(0, 32);
	const opRef = `gw-p-${digest}`;
	assertValidOpRef(opRef);
	return opRef;
}

function describeModel(selection: GjcModelSelection | undefined): string {
	return selection === undefined
		? "gjc-default"
		: typeof selection === "string"
			? selection
			: `preset:${selection.preset}`;
}

/** Generates a type-tagged unique identity for a model selection to avoid cache collisions. */
function selectIdentity(selection: GjcModelSelection | undefined): string {
	if (selection === undefined) return "undefined";
	if (typeof selection === "string") return `string:${selection}`;
	return `object:preset:${selection.preset}`;
}

function sameRecoveryAuthority(left: BrokerSession | undefined, right: BrokerSession | undefined): boolean {
	if (!left || !right) return left === right;
	return (
		left.sessionId === right.sessionId &&
		left.repo === right.repo &&
		left.stateRoot === right.stateRoot &&
		left.pid === right.pid &&
		left.live === right.live &&
		left.deleted === right.deleted
	);
}

function steerClientRef(instanceId: string, originKey: string, epoch: number, messageId: string): string {
	return `gw-s-${createHash("sha256").update(`${instanceId}|${originKey}|${epoch}|${messageId}`).digest("hex").slice(0, 32)}`;
}

function retiredKey(bound: Pick<BoundTurn, "epoch" | "turn">): string {
	return `${bound.epoch}:${bound.turn.opRef}`;
}

/**
 * A lifecycle end the tail admitted with correlation belongs to the turn: the
 * tail drops correlated frames that do not match it. An uncorrelated end is an
 * idle broadcast that reaches every relay on the session (#733).
 */
function ownedTerminalFrame(frame: TailFrame): boolean {
	return (
		(frame.rawKind === "agent_end" || frame.rawKind === "agent_failed") &&
		(frame.commandId !== undefined || frame.turnId !== undefined)
	);
}

/** The text blocks of a message_end row's content, joined. */
function messageText(content: unknown): string | undefined {
	if (typeof content === "string") return content;
	if (!Array.isArray(content)) return undefined;
	const texts = content.flatMap((block) => {
		const record = block as { type?: unknown; text?: unknown } | null;
		return record?.type === "text" && typeof record.text === "string" ? [record.text] : [];
	});
	return texts.length > 0 ? texts.join("") : undefined;
}

function positiveInteger(value: number | undefined, fallback: number, name: string): number {
	const result = value ?? fallback;
	if (!Number.isSafeInteger(result) || result <= 0) throw new Error(`${name} must be a positive integer`);
	return result;
}
