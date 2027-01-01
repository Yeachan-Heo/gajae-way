import { createHash } from "node:crypto";
import {
	type MonitorEventRecovery,
	type MonitorEventSettlement,
	type MonitorEventSettlementResolution,
	type MonitorPreAuthorDiagnostic,
	type MonitorProtocolFailureRecord,
	PROTOCOL_FAILURE_REASONS,
	type ProtocolFailureReason,
} from "@gajae-gateway/protocol";
import {
	deletePreAuthorEventProof,
	type PreAuthorMonitorBinding,
	preAuthorStateKey,
	readPreAuthorState,
	recordPreAuthorAuthoredProvenance,
	recordPreAuthorSettlement,
	resolvePreAuthorMonitorBinding,
	toPreAuthorDiagnostic,
} from "../../monitors/pre-author-check";
import type { GroupDb, StoreCore } from "../core";
import {
	applyCoverage,
	type CoverageClaim,
	CoverageInputError,
	type CoverageState,
	coverageEnabledKey,
	coverageInterval,
	readCoverage,
	saveCoverage,
	subtractClaim,
} from "../monitor-coverage";
import type { WriteTx } from "../tx";

export interface WebhookAdmissionReceipt {
	readonly eventId: string;
	readonly state: "admitted";
}

export class WebhookIdempotencyConflict extends Error {
	constructor() {
		super("idempotency key already admitted with a different payload or event type");
	}
}

function receiptKey(scope: "webhook" | "callback" | "native", monitorId: string, key: string): string {
	return `monitor_${scope}_receipt:${JSON.stringify([monitorId, key])}`;
}

function monitorEventSettlementKey(eventId: string): string {
	return `monitor_event_settlement:${eventId}`;
}

const MONITOR_FAILURE_HISTORY_LIMIT = 20;

function monitorProtocolFailureKey(eventId: string): string {
	return `monitor_protocol_failure:${eventId}`;
}

interface MonitorProtocolFailureProvenance extends MonitorProtocolFailureRecord {
	readonly responseEntryCount: number | null;
}

function parseProtocolFailureProvenance(value: unknown): MonitorProtocolFailureProvenance | undefined {
	if (!value || typeof value !== "object" || Array.isArray(value)) return undefined;
	const fields = value as Record<string, unknown>;
	if (
		typeof fields.reason !== "string" ||
		!(PROTOCOL_FAILURE_REASONS as readonly string[]).includes(fields.reason) ||
		typeof fields.failedAt !== "string" ||
		!Number.isFinite(Date.parse(fields.failedAt)) ||
		!Number.isSafeInteger(fields.responseByteLength) ||
		(fields.responseByteLength as number) < 0 ||
		(fields.responseEntryCount !== null &&
			(!Number.isSafeInteger(fields.responseEntryCount) ||
				(fields.responseEntryCount as number) < 0 ||
				(fields.responseEntryCount as number) > (fields.responseByteLength as number)))
	)
		return undefined;
	return {
		reason: fields.reason as ProtocolFailureReason,
		failedAt: fields.failedAt,
		responseByteLength: fields.responseByteLength as number,
		responseEntryCount: fields.responseEntryCount as number | null,
	};
}

// Canonicalize parsed JSON, including nested objects, without changing array order.
function canonicalJson(value: unknown): string {
	if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
	if (value !== null && typeof value === "object")
		return `{${Object.keys(value)
			.sort()
			.map((key) => `${JSON.stringify(key)}:${canonicalJson((value as Record<string, unknown>)[key])}`)
			.join(",")}}`;
	return JSON.stringify(value);
}

/** Durable unresolved interval recorded without dispatch when evidence is missing or refused. */
export interface MonitorCoverageObligationRow {
	readonly monitorId: string;
	readonly eventType: string;
	readonly payloadJson: string;
	readonly firedAt: string;
	readonly code: string;
	readonly detail: string;
}

/** Durable cron catch-up diagnostics for one monitor (issue #157), stored in `meta`. */
export interface MonitorCronState {
	/** Newest slot refused under policy; the cursor never re-considers it. */
	readonly cursor: string;
	/** Slots refused under policy over the monitor's lifetime. */
	readonly skippedTotal: number;
	readonly lastSkip: {
		readonly count: number;
		readonly oldest: string;
		readonly newest: string;
		readonly recordedAt: string;
	};
}

/** A scheduled cron slot the gateway claimed or fired for one monitor. */
export interface MonitorSlotRow {
	readonly monitor_id: string;
	readonly slot_at: string;
	readonly created_at: string;
}

/** Public-safe dispatch failure evidence (never a raw error body). */
export interface MonitorFailureRow {
	readonly event_id: string;
	readonly code: string;
	readonly detail: string;
	readonly failed_at: string;
	readonly protocol_reason: ProtocolFailureReason | null;
	readonly response_byte_length: number | null;
	readonly response_entry_count: number | null;
	readonly session_id: string | null;
	readonly op_ref: string | null;
}

export interface RecentMonitorFailureRow {
	readonly event_id: string;
	readonly monitor_id: string;
	readonly event_type: string;
	readonly stage: string;
	readonly code: string;
	readonly detail: string;
	readonly failed_at: string;
}

/** 24-hour first-attempt monitor bind failure summary for census/ops reporting. */
export interface MonitorFirstAttemptBindSummary {
	readonly totalEvents: number;
	readonly firstAttemptFailures: number;
	readonly byOperation: Readonly<Record<string, number>>;
	readonly byCliSubcommand: Readonly<Record<string, number>>;
	readonly coverageStart: string | null;
	/** True when candidate failure/observation scans hit the bounded row budget. */
	readonly truncated: boolean;
}

const MONITOR_FAILURE_DETAIL_LIMIT = 500;
const MONITOR_FAILURE_CLASSIFICATION_KEYS = [
	"phase",
	"attempt",
	"dispatch_attempt",
	"operation",
	"cliSubcommand",
] as const;
const MONITOR_FAILURE_CLASSIFICATION_KEY_SET = new Set<string>(MONITOR_FAILURE_CLASSIFICATION_KEYS);

interface MonitorFailureMetadataRange {
	readonly start: number;
	readonly end: number;
	readonly record: Record<string, unknown>;
}

function monitorFailureMetadataRange(detail: string): MonitorFailureMetadataRange | undefined {
	const end = detail.lastIndexOf("}");
	if (end < 2) return undefined;
	let start = detail.lastIndexOf("{", end);
	while (start >= 0) {
		try {
			const parsed = JSON.parse(detail.slice(start, end + 1));
			if (parsed !== null && typeof parsed === "object" && !Array.isArray(parsed)) {
				const record = parsed as Record<string, unknown>;
				if (typeof record.phase === "string" && typeof record.attempt === "number") return { start, end, record };
			}
		} catch {
			// Truncated or non-JSON detail: keep scanning for the trailing metadata object.
		}
		if (start === 0) break;
		start = detail.lastIndexOf("{", start - 1);
	}
	return undefined;
}

function monitorFailureMetadata(detail: string): Record<string, unknown> | undefined {
	return monitorFailureMetadataRange(detail)?.record;
}

function fitMonitorFailureMetadata(record: Record<string, unknown>, limit: number): string {
	const copy: Record<string, unknown> = { ...record };
	let json = JSON.stringify(copy);
	if (json.length <= limit) return json;
	const trimStrings = (eligible: (key: string) => boolean) => {
		for (;;) {
			if (json.length <= limit) return;
			let bestKey: string | undefined;
			let bestLength = 0;
			for (const [key, value] of Object.entries(copy)) {
				if (typeof value !== "string" || !eligible(key) || value.length <= bestLength) continue;
				bestKey = key;
				bestLength = value.length;
			}
			if (!bestKey || bestLength === 0) return;
			const nextLength = Math.max(0, bestLength - Math.max(json.length - limit, 1));
			copy[bestKey] = (copy[bestKey] as string).slice(0, nextLength);
			json = JSON.stringify(copy);
		}
	};
	// Keep the classification fields intact and trim non-classification text first.
	trimStrings((key) => !MONITOR_FAILURE_CLASSIFICATION_KEY_SET.has(key));
	if (json.length > limit) {
		for (const key of Object.keys(copy)) if (!MONITOR_FAILURE_CLASSIFICATION_KEY_SET.has(key)) delete copy[key];
		json = JSON.stringify(copy);
	}
	trimStrings((key) => MONITOR_FAILURE_CLASSIFICATION_KEY_SET.has(key));
	if (json.length > limit) {
		const minimal: Record<string, unknown> = {};
		for (const key of MONITOR_FAILURE_CLASSIFICATION_KEYS) {
			if (!(key in record)) continue;
			const value = record[key];
			if ((key === "attempt" || key === "dispatch_attempt") && typeof value === "number") minimal[key] = value;
			else if (typeof value === "string") {
				const overhead = JSON.stringify({ ...minimal, [key]: "" }).length;
				minimal[key] = value.slice(0, Math.max(0, limit - overhead));
			}
		}
		json = JSON.stringify(minimal);
	}
	return json.length <= limit ? json : json.slice(0, limit);
}

/** Preserve complete classification metadata when the 500-char detail cap trims a long prefix. */
function truncateMonitorFailureDetail(detail: string): string {
	if (detail.length <= MONITOR_FAILURE_DETAIL_LIMIT) return detail;
	const range = monitorFailureMetadataRange(detail);
	if (!range) return detail.slice(0, MONITOR_FAILURE_DETAIL_LIMIT);
	let metadata = detail.slice(range.start, range.end + 1);
	if (metadata.length > MONITOR_FAILURE_DETAIL_LIMIT)
		metadata = fitMonitorFailureMetadata(range.record, MONITOR_FAILURE_DETAIL_LIMIT);
	const prefix = detail.slice(0, range.start).trimEnd();
	if (!prefix) return metadata;
	const maxPrefix = MONITOR_FAILURE_DETAIL_LIMIT - metadata.length - 1;
	return maxPrefix <= 0 ? metadata : `${prefix.slice(0, maxPrefix)} ${metadata}`;
}

function sortedCounts(counts: Record<string, number>): Record<string, number> {
	return Object.fromEntries(Object.entries(counts).sort(([left], [right]) => left.localeCompare(right)));
}

const FIRST_ATTEMPT_BIND_SUMMARY_BATCH_SIZE = 500;
const FIRST_ATTEMPT_BIND_SUMMARY_MAX_ROWS = 5_000;

interface MonitorBindAttemptRecord {
	readonly attempt: number;
	readonly invoked: boolean;
}

function parseMonitorBindAttemptRecord(raw: string | undefined): MonitorBindAttemptRecord | undefined {
	if (raw === undefined) return undefined;
	if (raw.trimStart().startsWith("{")) {
		try {
			const parsed = JSON.parse(raw) as { readonly attempt?: unknown; readonly invoked?: unknown };
			if (
				parsed !== null &&
				typeof parsed === "object" &&
				typeof parsed.attempt === "number" &&
				Number.isSafeInteger(parsed.attempt) &&
				parsed.attempt > 0
			)
				return { attempt: parsed.attempt, invoked: parsed.invoked === true };
		} catch {
			return undefined;
		}
	}
	const legacy = Number.parseInt(raw, 10);
	return Number.isSafeInteger(legacy) && legacy > 0 ? { attempt: legacy, invoked: true } : undefined;
}

export interface MonitorFailureOptions {
	readonly protocolFailure?: Pick<MonitorProtocolFailureRecord, "reason" | "responseByteLength" | "responseEntryCount">;
}

/**
 * Durable monitor-event stage contract (fail-closed). `eventUpdate` rejects any
 * stage outside this set, so a typo or corrupt write cannot invent a state the
 * recovery logic does not know how to reclaim.
 *
 * - admitted: durable row exists, not yet claimed by a dispatch.
 * - batched: claimed by a dispatch awaiting its authoring turn (a live stage,
 *   minutes at most) or stranded there by a crash mid-dispatch.
 * - dispatched: authoring turn sent, output not yet parsed.
 * - authored: note authored; delivery to the target is pending or settled.
 * - delivered: the batch's ledger delivery was confirmed by the adapter.
 * - authored_no_delivery: terminal — nothing will ever be delivered: the
 *   monitor has no channel target and no owner target is configured, or the
 *   authored answer persisted deliver:false. Explicit instead of `authored`-forever
 *   so the operator sees a finished state.
 * - failed_no_retry also covers an authored note whose delivery expired
 *   (`monitor_failures` code `delivery_expired`).
 * - failed: the last dispatch attempt failed; reconcile redispatches.
 * - failed_no_retry: dispatch failed and reconcile will not retry it again
 *   (reclaim budget exhausted); operator-visible terminal state.
 * - skipped: terminal — overlap policy kept an earlier event, or a newer
 *   scheduled slot superseded this slot before its first dispatch.
 *   `skipped_by` names the retained event. A scheduling outcome, never a failure.
 * - contract_unmet: terminal — the authored note only restated the contract
 *   and provided no new evidence of work.
 */
export const MONITOR_EVENT_STAGES = [
	"admitted",
	"batched",
	"dispatched",
	"authored",
	"delivered",
	"authored_no_delivery",
	"failed",
	"failed_no_retry",
	"skipped",
	"contract_unmet",
] as const;
export type MonitorEventStage = (typeof MONITOR_EVENT_STAGES)[number];
/** Stages whose rows reconcile() may claim and redispatch. */
export const RECONCILABLE_STAGES: readonly MonitorEventStage[] = ["admitted", "batched", "dispatched", "failed"];
/** Terminal stages: no further transition will ever happen without operator action. */
export const TERMINAL_STAGES: readonly MonitorEventStage[] = [
	"delivered",
	"authored_no_delivery",
	"failed_no_retry",
	"skipped",
	"contract_unmet",
];

/** Minimum wait, measured from the last failure, before reconcile reclaims the next attempt. */
export const MONITOR_EVENT_RETRY_BACKOFF_MS: readonly number[] = [
	0,
	10 * 60_000,
	60 * 60_000,
	4 * 60 * 60_000,
	12 * 60 * 60_000,
];
/** Upper bound on how often a single event may be reclaimed by reconcile. */
export const MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS = MONITOR_EVENT_RETRY_BACKOFF_MS.length;
/** Reap open events unchanged for a full day, measured from their last update. */
export const MONITOR_EVENT_MAX_OPEN_AGE_MS = 24 * 60 * 60_000;

export interface MonitorEventDbRow {
	readonly event_id: string;
	readonly monitor_id: string;
	readonly event_type: string;
	readonly session_origin_key: string | null;
	readonly payload_json: string;
	readonly fired_at: string;
	readonly stage: string;
	readonly batch_id: string | null;
	readonly dispatch_attempts: number;
	readonly skipped_by: string | null;
	readonly updated_at: string;
	readonly procedure_json: string | null;
	/** Admission epoch; 0 for a new binding, null for unknown legacy provenance. */
	readonly escalation_epoch: number | null;
}

const REPLAYABLE_MONITOR =
	"NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'monitor' AND q.subject_id = monitor_events.event_id)";
const OPEN_MONITOR_EVENT =
	"stage NOT IN ('delivered','authored_no_delivery','failed_no_retry','skipped','contract_unmet')";
const TERMINAL_MONITOR_EVENT =
	"stage IN ('delivered','authored_no_delivery','failed_no_retry','skipped','contract_unmet')";
const IN_FLIGHT_MONITOR_STAGES = "'admitted','batched','dispatched','failed'";

/**
 * Extract the logical dispatch attempt persisted in a failure detail evidence
 * object. Bind-phase rows also persist their physical bind count in `attempt`
 * (the historical field), so explicit `dispatch_attempt` wins; legacy rows
 * without it stored the logical dispatch number in `attempt`.
 */
function failureDispatchAttemptFromDetail(detail: string): number | undefined {
	let dispatchAttempt: number | undefined;
	for (const match of detail.matchAll(/"dispatch_attempt"\s*:\s*(\d+)/g)) {
		const parsed = Number(match[1]);
		if (Number.isSafeInteger(parsed) && parsed > 0) dispatchAttempt = parsed;
	}
	if (dispatchAttempt !== undefined) return dispatchAttempt;
	let attempt: number | undefined;
	for (const match of detail.matchAll(/"attempt"\s*:\s*(\d+)/g)) {
		const parsed = Number(match[1]);
		if (Number.isSafeInteger(parsed) && parsed > 0) attempt = parsed;
	}
	return attempt;
}

/** Persistence for monitor definitions, event dispatch, authored output and cron slots. */
export class MonitorsGroup {
	readonly #core: StoreCore;
	readonly #db: GroupDb;

	constructor(core: StoreCore) {
		this.#core = core;
		this.#db = core.groupDb("monitors");
	}

	coverage(monitorId: string): CoverageState {
		return readCoverage(this.#core, monitorId);
	}

	resolveCoverage(_tx: WriteTx, monitorId: string, input: Omit<CoverageClaim, "actor">): void {
		const interval = coverageInterval(input);
		if (
			typeof input.claimId !== "string" ||
			!input.claimId.trim() ||
			input.claimId.length > 200 ||
			typeof input.evidence !== "string" ||
			!input.evidence.trim() ||
			input.evidence.length > 1000
		)
			throw new CoverageInputError("coverage claim requires bounded identity and evidence");
		const state = this.coverage(monitorId);
		applyCoverage(state, {
			...interval,
			claimId: `socket:${input.claimId}`,
			evidence: input.evidence,
			actor: "socket-peer",
		});
		saveCoverage(this.#core, monitorId, state);
	}

	/** No dispatch or publication: only durable successful event evidence can subtract ranges. */
	reconcileCoverage(_tx: WriteTx, monitorId: string): void {
		const state = this.coverage(monitorId);
		if (!state.pending.length) return;
		const recorded = new Set(state.gaps.map((gap) => gap.eventId));
		state.pending = state.pending.filter((entry) => {
			const event = this.eventGet(entry.eventId);
			// Once terminal, the gap alone tracks outstanding work. A retryable
			// failure must stay pending so its eventual success can supply evidence.
			if (
				recorded.has(entry.eventId) &&
				(!event || ["failed_no_retry", "skipped", "contract_unmet"].includes(event.stage))
			)
				return false;
			// Quarantined rows are invisible to replay. Keep the obligation, not
			// a pending reference that can never settle. Never mutate frozen history.
			if (!event) {
				this.#openCoverageGap(state, entry, this.eventGet(entry.eventId, true) ? "quarantined" : "history_expired");
				return false;
			}
			if (event.stage !== "delivered" && event.stage !== "authored_no_delivery") return true;
			if (event.stage === "authored_no_delivery") {
				// A deliver:false answer and a completed poll without a delivery target are
				// routine success, not failure, but they are not coverage evidence either.
				if (this.authoredDeliver(entry.eventId) !== true) return false;
			}
			applyCoverage(state, {
				...entry.interval,
				claimId: `event:${entry.eventId}`,
				evidence: `monitor-event:${entry.eventId}`,
				actor: "monitor",
				eventType: entry.eventType,
			});
			return false;
		});
		saveCoverage(this.#core, monitorId, state);
	}

	/** Create a terminal event and its coverage gap without dispatch: an explicit unresolved obligation. */
	recordCoverageObligation(tx: WriteTx, row: MonitorCoverageObligationRow): string {
		const eventId = crypto.randomUUID();
		this.eventCreate(tx, {
			eventId,
			monitorId: row.monitorId,
			eventType: row.eventType,
			payloadJson: row.payloadJson,
			firedAt: row.firedAt,
		});
		this.eventTerminalFail(tx, eventId, row.code, row.detail);
		return eventId;
	}

	claimCoverageEscalation(_tx: WriteTx, monitorId: string, eventId: string): boolean {
		const state = this.coverage(monitorId);
		const gap = state.gaps.find((gap) => gap.eventId === eventId);
		if (!gap || gap.escalated || !gap.remaining.length) return false;
		// Only a live, replayable event can still recover after quarantine or retention.
		const event = this.eventGet(eventId);
		if (event && !["failed_no_retry", "skipped", "contract_unmet", "authored_no_delivery"].includes(event.stage))
			return false;
		gap.escalated = true;
		saveCoverage(this.#core, monitorId, state);
		return true;
	}

	// Terminal reconciliation retires pending entries. Recovery needs the original
	// admission interval, not just the fragments still outstanding in the gap.
	#restoreCoveragePending(eventId: string): void {
		const event = this.eventGet(eventId);
		if (!event) return;
		const state = this.coverage(event.monitor_id);
		if (state.pending.some((entry) => entry.eventId === eventId)) return;
		const gap = state.gaps.find((entry) => entry.eventId === eventId);
		if (!gap) return;
		state.pending.push({ eventId, eventType: gap.eventType, interval: gap.interval });
		saveCoverage(this.#core, event.monitor_id, state);
	}

	#recordCoverageFailure(eventId: string, reason: string): void {
		const event = this.eventGet(eventId);
		if (!event || !["failed", "failed_no_retry", "skipped", "contract_unmet"].includes(event.stage)) return;
		const state = this.coverage(event.monitor_id);
		const entry = state.pending.find((entry) => entry.eventId === eventId);
		if (!entry || !this.#openCoverageGap(state, entry, reason)) return;
		saveCoverage(this.#core, event.monitor_id, state);
	}

	preAuthorMonitorBinding(monitorId: string): PreAuthorMonitorBinding | undefined {
		const row = this.row(monitorId);
		if (!row) return undefined;
		return resolvePreAuthorMonitorBinding(this.#core, row);
	}

	preAuthorConfigFingerprint(monitorId: string): string | undefined {
		return this.preAuthorMonitorBinding(monitorId)?.configFingerprint;
	}

	#recordPreAuthorAuthored(tx: WriteTx, eventId: string, expectedDispatchFingerprint?: string): void {
		const row = this.#db
			.prepare("SELECT monitor_id FROM monitor_events WHERE event_id = ?")
			.getWithWrite(tx, eventId) as { monitor_id: string } | null;
		if (!row) return;
		const binding = this.preAuthorMonitorBinding(row.monitor_id);
		recordPreAuthorAuthoredProvenance(
			this.#core,
			row.monitor_id,
			eventId,
			binding?.configFingerprint,
			expectedDispatchFingerprint,
		);
	}

	#recordPreAuthorSettlement(
		tx: WriteTx,
		eventId: string,
		nowIso = new Date().toISOString(),
		requireAuthoredProvenance = false,
	): void {
		const row = this.#db
			.prepare("SELECT monitor_id, event_type FROM monitor_events WHERE event_id = ?")
			.getWithWrite(tx, eventId) as { monitor_id: string; event_type: string } | null;
		if (!row) return;
		const binding = this.preAuthorMonitorBinding(row.monitor_id);
		const needsProvenance = requireAuthoredProvenance || this.authoredOutput(eventId) !== undefined;
		recordPreAuthorSettlement(
			this.#core,
			row.monitor_id,
			eventId,
			row.event_type,
			binding?.eventType,
			binding?.configFingerprint,
			nowIso,
			{ requireAuthoredProvenance: needsProvenance },
		);
	}

	#deletePreAuthorEventProof(tx: WriteTx, eventId: string): void {
		const row = this.#db
			.prepare("SELECT monitor_id FROM monitor_events WHERE event_id = ?")
			.getWithWrite(tx, eventId) as { monitor_id: string } | null;
		if (row) deletePreAuthorEventProof(this.#core, row.monitor_id, eventId);
	}

	hasOpenEvents(monitorId: string): boolean {
		return Boolean(
			this.#db
				.prepare(`SELECT 1 FROM monitor_events WHERE monitor_id = ? AND ${OPEN_MONITOR_EVENT} LIMIT 1`)
				.get(monitorId),
		);
	}

	hasUnresolvedCoverageGap(monitorId: string): boolean {
		return this.coverage(monitorId).gaps.some((gap) => gap.remaining.length > 0);
	}

	preAuthorDiagnostic(monitorId: string): MonitorPreAuthorDiagnostic | undefined {
		if (this.#core.metaGet(preAuthorStateKey(monitorId)) === undefined) return undefined;
		const currentFingerprint = this.preAuthorConfigFingerprint(monitorId);
		if (!currentFingerprint) return undefined;
		const state = readPreAuthorState(this.#core, monitorId);
		if (state.configFingerprint !== currentFingerprint) {
			return toPreAuthorDiagnostic({
				...state,
				processedSequence: undefined,
				processedRevision: undefined,
				processedEventId: undefined,
				processedAt: undefined,
			});
		}
		return toPreAuthorDiagnostic(state);
	}

	#openCoverageGap(state: CoverageState, entry: CoverageState["pending"][number], reason: string): boolean {
		if (state.gaps.some((gap) => gap.eventId === entry.eventId)) return false;
		const gap: CoverageState["gaps"][number] = {
			...entry,
			remaining: [entry.interval],
			reason,
			openedAt: new Date().toISOString(),
			escalated: false,
			claims: [],
		};
		for (const claim of state.claims) subtractClaim(gap, claim);
		state.gaps.push(gap);
		return true;
	}

	openCount(): number {
		return (
			(
				this.#db
					.prepare(`SELECT COUNT(*) AS n FROM monitor_events WHERE ${OPEN_MONITOR_EVENT} AND ${REPLAYABLE_MONITOR}`)
					.get() as { n: number } | null
			)?.n ?? 0
		);
	}

	eventStageCounts(): Array<{ stage: string; n: number }> {
		return this.#db.prepare("SELECT stage, COUNT(*) AS n FROM monitor_events GROUP BY stage").all() as Array<{
			stage: string;
			n: number;
		}>;
	}

	unquarantinedEventTypes(): Array<{ monitor_id: string; event_type: string; event_types_json: string | null }> {
		return this.#db
			.prepare(
				"SELECT DISTINCT e.monitor_id, e.event_type, m.event_types_json FROM monitor_events e LEFT JOIN monitors m ON m.monitor_id = e.monitor_id WHERE NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'monitor' AND q.subject_id = e.event_id)",
			)
			.all() as Array<{ monitor_id: string; event_type: string; event_types_json: string | null }>;
	}

	authoringLossStreaks(sinceIso: string): Array<{ eventType: string; consecutive: number; lastFiredAt: string }> {
		const rows = this.#db
			.prepare(
				`SELECT event_type, fired_at, (stage = 'failed_no_retry' AND NOT EXISTS (SELECT 1 FROM authored_outputs a WHERE a.event_id = monitor_events.event_id)) AS lost FROM monitor_events WHERE stage IN ('delivered','authored_no_delivery','failed_no_retry','contract_unmet') AND fired_at >= ? AND ${REPLAYABLE_MONITOR} ORDER BY fired_at DESC, rowid DESC`,
			)
			.all(sinceIso) as Array<{ event_type: string; fired_at: string; lost: number }>;
		const streaks = new Map<string, { consecutive: number; lastFiredAt: string; open: boolean }>();
		for (const row of rows) {
			const streak = streaks.get(row.event_type);
			if (!streak) {
				streaks.set(row.event_type, { consecutive: row.lost ? 1 : 0, lastFiredAt: row.fired_at, open: !!row.lost });
			} else if (streak.open) {
				if (row.lost) streak.consecutive++;
				else streak.open = false;
			}
		}
		return [...streaks]
			.filter(([, streak]) => streak.consecutive > 0)
			.map(([eventType, { consecutive, lastFiredAt }]) => ({ eventType, consecutive, lastFiredAt }))
			.sort((a, b) => a.eventType.localeCompare(b.eventType));
	}

	consecutiveTerminalFailures(limit = 100): number {
		const rows = this.#db
			.prepare(
				`SELECT stage FROM monitor_events WHERE stage IN ('delivered','authored_no_delivery','failed_no_retry','contract_unmet') AND ${REPLAYABLE_MONITOR} ORDER BY updated_at DESC, rowid DESC LIMIT ?`,
			)
			.all(limit) as Array<{ stage: string }>;
		const streak = rows.findIndex((row) => row.stage !== "failed_no_retry" && row.stage !== "contract_unmet");
		return streak < 0 ? rows.length : streak;
	}

	create(
		tx: WriteTx,
		row: {
			id: string;
			name: string;
			triggerJson: string;
			eventTypesJson: string;
			burstPolicy: string;
			overlap?: string;
			channelTargetJson: string | null;
			enabled: boolean;
			instruction: string | null;
			modelJson: string | null;
			serviceTier: string | null;
			procedureFilesJson?: string | null;
			contextRollTokens?: number | null;
			publicationJson?: string | null;
			changeOnlyPolicy?: boolean;
			canonicalRepository?: string | null;
			createdAt?: string;
		},
	): string {
		const createdAt = row.createdAt ?? new Date().toISOString();
		this.#db
			.prepare(
				"INSERT INTO monitors (monitor_id, name, trigger_json, event_types_json, burst_policy, overlap, channel_target_json, enabled, created_at, instruction, model_json, service_tier, procedure_files_json, context_roll_tokens, publication_json, change_only_policy, canonical_repository) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
			)
			.run(
				tx,
				row.id,
				row.name,
				row.triggerJson,
				row.eventTypesJson,
				row.burstPolicy,
				row.overlap ?? "queue",
				row.channelTargetJson,
				row.enabled ? 1 : 0,
				createdAt,
				row.instruction,
				row.modelJson,
				row.serviceTier,
				row.procedureFilesJson ?? null,
				row.contextRollTokens ?? null,
				row.publicationJson ?? null,
				row.changeOnlyPolicy ? 1 : 0,
				row.canonicalRepository ?? null,
			);
		return createdAt;
	}

	rows(): Array<{
		monitor_id: string;
		name: string;
		trigger_json: string;
		event_types_json: string;
		burst_policy: string;
		overlap: string;
		channel_target_json: string | null;
		enabled: number;
		created_at: string;
		instruction: string | null;
		model_json: string | null;
		service_tier: string | null;
		procedure_files_json: string | null;
		context_roll_tokens: number | null;
		publication_json: string | null;
		change_only_policy: number;
		canonical_repository: string | null;
	}> {
		return this.#db
			.prepare(
				"SELECT monitor_id, name, trigger_json, event_types_json, burst_policy, overlap, channel_target_json, enabled, created_at, instruction, model_json, service_tier, procedure_files_json, context_roll_tokens, publication_json, change_only_policy, canonical_repository FROM monitors ORDER BY created_at",
			)
			.all() as Array<{
			monitor_id: string;
			name: string;
			trigger_json: string;
			event_types_json: string;
			burst_policy: string;
			overlap: string;
			channel_target_json: string | null;
			enabled: number;
			created_at: string;
			instruction: string | null;
			model_json: string | null;
			service_tier: string | null;
			procedure_files_json: string | null;
			context_roll_tokens: number | null;
			publication_json: string | null;
			change_only_policy: number;
			canonical_repository: string | null;
		}>;
	}

	row(monitorId: string): ReturnType<MonitorsGroup["rows"]>[number] | undefined {
		return (this.#db
			.prepare(
				"SELECT monitor_id, name, trigger_json, event_types_json, burst_policy, overlap, channel_target_json, enabled, created_at, instruction, model_json, service_tier, procedure_files_json, context_roll_tokens, publication_json, change_only_policy, canonical_repository FROM monitors WHERE monitor_id = ?",
			)
			.get(monitorId) ?? undefined) as ReturnType<MonitorsGroup["rows"]>[number] | undefined;
	}

	update(
		tx: WriteTx,
		row: {
			id: string;
			name: string;
			triggerJson: string;
			eventTypesJson: string;
			burstPolicy: string;
			channelTargetJson: string | null;
			enabled: boolean;
			instruction: string | null;
			modelJson: string | null;
			serviceTier: string | null;
			procedureFilesJson: string | null;
			contextRollTokens: number | null;
			publicationJson?: string | null;
			changeOnlyPolicy?: boolean;
			canonicalRepository?: string | null;
		},
	): boolean {
		return (
			this.#db
				.prepare(
					"UPDATE monitors SET name = ?, trigger_json = ?, event_types_json = ?, burst_policy = ?, channel_target_json = ?, enabled = ?, instruction = ?, model_json = ?, service_tier = ?, procedure_files_json = ?, context_roll_tokens = ?, publication_json = ?, change_only_policy = ?, canonical_repository = ? WHERE monitor_id = ?",
				)
				.run(
					tx,
					row.name,
					row.triggerJson,
					row.eventTypesJson,
					row.burstPolicy,
					row.channelTargetJson,
					row.enabled ? 1 : 0,
					row.instruction,
					row.modelJson,
					row.serviceTier,
					row.procedureFilesJson,
					row.contextRollTokens,
					row.publicationJson ?? null,
					row.changeOnlyPolicy ? 1 : 0,
					row.canonicalRepository ?? null,
					row.id,
				).changes > 0
		);
	}

	clearModel(tx: WriteTx, monitorId: string): boolean {
		return (
			this.#db.prepare("UPDATE monitors SET model_json = NULL WHERE monitor_id = ?").run(tx, monitorId).changes > 0
		);
	}

	delete(tx: WriteTx, id: string): boolean {
		this.reconcileCoverage(tx, id);
		const state = this.coverage(id);
		const discharged = new Set(state.gaps.filter((gap) => !gap.remaining.length).map((gap) => gap.eventId));
		if (state.gaps.some((gap) => gap.remaining.length) || state.pending.some((entry) => !discharged.has(entry.eventId)))
			throw new CoverageInputError("monitor coverage must finish or be resolved with evidence before removal");
		return this.#db.prepare("DELETE FROM monitors WHERE monitor_id = ?").run(tx, id).changes > 0;
	}

	webhookReceipt(monitorId: string, key: string): WebhookAdmissionReceipt | undefined {
		const stored = this.#core.metaGet(receiptKey("webhook", monitorId, key));
		if (stored === undefined) return undefined;
		const { eventId } = JSON.parse(stored) as { eventId: string };
		return { eventId, state: "admitted" };
	}

	/** Called within the event admission transaction; a duplicate never reaches eventCreate. */
	webhookAdmit(
		tx: WriteTx,
		key: string,
		row: Parameters<MonitorsGroup["eventCreate"]>[1],
	): { eventId: string; created: boolean; skippedBy?: string } {
		return this.#admit(tx, "webhook", key, row, true);
	}

	/**
	 * Idempotent callback admission: the source event receipt and event row land in
	 * one transaction, and a retried source event returns the already-admitted event.
	 */
	callbackAdmit(
		tx: WriteTx,
		key: string,
		row: Parameters<MonitorsGroup["eventCreate"]>[1],
	): { eventId: string; created: boolean; skippedBy?: string } {
		return this.#admit(tx, "callback", key, row, false);
	}

	/**
	 * Native checkpoint admission uses its own receipt scope so webhook idempotency keys
	 * can never collide with or suppress a checkpoint admission.
	 */
	nativeAdmit(
		tx: WriteTx,
		key: string,
		row: Parameters<MonitorsGroup["eventCreate"]>[1],
	): { eventId: string; created: boolean; skippedBy?: string } {
		return this.#admit(tx, "native", key, row, true);
	}

	#admit(
		tx: WriteTx,
		scope: "webhook" | "callback" | "native",
		key: string,
		row: Parameters<MonitorsGroup["eventCreate"]>[1],
		conflictOnPayload: boolean,
	): { eventId: string; created: boolean; skippedBy?: string } {
		this.#core.assertActive(tx);
		if (!/^[\x21-\x7e]{1,256}$/.test(key)) throw new Error("invalid idempotency key");
		const metaKey = receiptKey(scope, row.monitorId, key);
		const canonicalPayload = canonicalJson(JSON.parse(row.payloadJson));
		// Native receipt identity is the consumed source; an eventTypes update must not
		// turn a repeated checkpoint into a new event or a payload-conflict failure.
		const hash = createHash("sha256")
			.update(JSON.stringify(scope === "native" ? [canonicalPayload] : [row.eventType, canonicalPayload]))
			.digest("hex");
		const stored = this.#core.metaGet(metaKey);
		if (stored !== undefined) {
			const receipt = JSON.parse(stored) as { eventId: string; hash?: string };
			if (conflictOnPayload && receipt.hash !== hash) throw new WebhookIdempotencyConflict();
			return { eventId: receipt.eventId, created: false };
		}
		const skippedBy = this.eventCreate(tx, row);
		this.#core.metaSet(metaKey, JSON.stringify({ eventId: row.eventId, hash }));
		return { eventId: row.eventId, created: true, skippedBy };
	}

	eventCreate(
		tx: WriteTx,
		row: {
			eventId: string;
			monitorId: string;
			eventType: string;
			sessionOriginKey?: string;
			payloadJson: string;
			firedAt: string;
			overlap?: "queue" | "skip";
		},
	): string | undefined {
		const continuous =
			this.#core.metaGet(coverageEnabledKey(row.monitorId)) === "true"
				? (this.#db.prepare("SELECT enabled FROM monitors WHERE monitor_id = ?").get(row.monitorId) as
						| { enabled: number }
						| undefined)
				: undefined;
		const interval = continuous?.enabled ? coverageInterval(JSON.parse(row.payloadJson)?.coverage) : undefined;
		if (row.overlap === "skip") this.#supersedeFailedPredecessors(tx, row.monitorId, row.eventId);
		const predecessor =
			row.overlap === "skip"
				? `(SELECT event_id FROM monitor_events WHERE monitor_id = ? AND stage IN (${IN_FLIGHT_MONITOR_STAGES}) AND ${REPLAYABLE_MONITOR} ORDER BY fired_at, rowid LIMIT 1)`
				: "NULL";
		// Event rows carry the epoch of their origin's session binding at admission
		// time so the failure-streak count can be scoped to that epoch even after the
		// binding rotates. COALESCE covers targetless events (no binding row) with 0.
		const inserted = this.#db
			.prepare(
				`INSERT INTO monitor_events (event_id, monitor_id, event_type, session_origin_key, escalation_epoch, payload_json, fired_at, stage, batch_id, skipped_by, updated_at) SELECT ?, ?, ?, ?, COALESCE((SELECT epoch FROM sessions WHERE origin_key = ?), 0), ?, ?, CASE WHEN p.id IS NULL THEN 'admitted' ELSE 'skipped' END, NULL, p.id, ? FROM (SELECT ${predecessor} AS id) AS p RETURNING skipped_by`,
			)
			.getWithWrite(
				tx,
				row.eventId,
				row.monitorId,
				row.eventType,
				row.sessionOriginKey ?? null,
				row.sessionOriginKey ?? null,
				row.payloadJson,
				row.firedAt,
				new Date().toISOString(),
				...(row.overlap === "skip" ? [row.monitorId] : []),
			) as { skipped_by: string | null } | null;
		if (interval) {
			const state = this.coverage(row.monitorId);
			state.pending.push({ eventId: row.eventId, eventType: row.eventType, interval });
			saveCoverage(this.#core, row.monitorId, state);
			if (inserted?.skipped_by) this.#recordCoverageFailure(row.eventId, "overlap_skip");
		}
		return inserted?.skipped_by ?? undefined;
	}

	/** Capture an event's dispatch scope once; a later monitor update cannot reassign it. */
	eventSetSessionOrigin(tx: WriteTx, eventId: string, sessionOriginKey: string): boolean {
		const row = this.#db
			.prepare("SELECT session_origin_key FROM monitor_events WHERE event_id = ?")
			.getWithWrite(tx, eventId) as { session_origin_key: string | null } | null;
		if (!row) return false;
		if (row.session_origin_key !== null) return row.session_origin_key === sessionOriginKey;
		return (
			this.#db
				.prepare("UPDATE monitor_events SET session_origin_key = ? WHERE event_id = ? AND session_origin_key IS NULL")
				.run(tx, sessionOriginKey, eventId).changes === 1
		);
	}

	#supersedeFailedPredecessors(tx: WriteTx, monitorId: string, successorId: string): void {
		const now = Date.now();
		const nowIso = new Date(now).toISOString();
		const failed = this.#db
			.prepare(
				`SELECT event_id FROM monitor_events WHERE monitor_id = ? AND stage = 'failed' AND ${REPLAYABLE_MONITOR}
				AND NOT EXISTS (SELECT 1 FROM authored_outputs a WHERE a.event_id = monitor_events.event_id)`,
			)
			.all(monitorId) as Array<{ event_id: string }>;
		for (const { event_id } of failed) {
			if (
				this.eventLiveLeaseOwner(event_id, now) ||
				this.#core.metaGet(`monitor_authoring_turn:${event_id}`) !== undefined
			)
				continue;
			const changed = this.#db
				.prepare(
					`UPDATE monitor_events SET stage = 'failed_no_retry', updated_at = ? WHERE event_id = ? AND stage = 'failed' AND NOT EXISTS (
						SELECT 1 FROM dispatch_leases l WHERE l.event_id = monitor_events.event_id AND l.expires_at > ?
					) AND NOT EXISTS (
						SELECT 1 FROM meta m WHERE m.key = 'monitor_authoring_turn:' || monitor_events.event_id
					) AND NOT EXISTS (
						SELECT 1 FROM authored_outputs a WHERE a.event_id = monitor_events.event_id
					)`,
				)
				.run(tx, nowIso, event_id, nowIso).changes;
			if (changed === 0) continue;
			this.#core.metaSet(`monitor_escalation_pending:${event_id}`, "1");
			this.failureRecord(
				tx,
				event_id,
				"superseded",
				`failed event superseded by the next fire ${successorId} under overlap=skip; it is not retried`,
			);
		}
	}

	eventAcquireLease(
		tx: WriteTx,
		eventId: string,
		owner: string,
		leaseId: string,
		ttlMs: number,
		now = Date.now(),
	): boolean {
		this.#core.assertNotQuarantined("monitor", eventId);
		const nowIso = new Date(now).toISOString();
		const expiresIso = new Date(now + ttlMs).toISOString();
		return (
			this.#db
				.prepare(
					`INSERT INTO dispatch_leases (event_id, owner, lease_id, acquired_at, expires_at)
SELECT ?, ?, ?, ?, ? FROM monitor_events
WHERE event_id = ? AND stage IN (${IN_FLIGHT_MONITOR_STAGES})
ON CONFLICT(event_id) DO UPDATE SET owner = excluded.owner, lease_id = excluded.lease_id, acquired_at = excluded.acquired_at, expires_at = excluded.expires_at
WHERE excluded.acquired_at IS NOT NULL AND (SELECT expires_at FROM dispatch_leases WHERE event_id = excluded.event_id) <= excluded.acquired_at`,
				)
				.run(tx, eventId, owner, leaseId, nowIso, expiresIso, eventId).changes > 0
		);
	}

	eventReleaseLease(tx: WriteTx, eventId: string, leaseId: string): void {
		this.#db.prepare("DELETE FROM dispatch_leases WHERE event_id = ? AND lease_id = ?").run(tx, eventId, leaseId);
	}

	leaseLiveCount(now = Date.now()): number {
		return (
			(
				this.#db
					.prepare("SELECT COUNT(*) AS n FROM dispatch_leases WHERE expires_at > ?")
					.get(new Date(now).toISOString()) as { n: number } | null
			)?.n ?? 0
		);
	}

	eventLiveLeaseOwner(eventId: string, now = Date.now()): string | undefined {
		const row = this.#db
			.prepare("SELECT lease_id, expires_at FROM dispatch_leases WHERE event_id = ?")
			.get(eventId) as { lease_id: string; expires_at: string } | null;
		if (row && Date.parse(row.expires_at) > now) return row.lease_id;
		return undefined;
	}

	eventRenewLease(tx: WriteTx, eventId: string, leaseId: string, ttlMs: number, now = Date.now()): boolean {
		this.#core.assertNotQuarantined("monitor", eventId);
		const live = this.#db
			.prepare("SELECT lease_id FROM dispatch_leases WHERE event_id = ? AND lease_id = ? AND expires_at > ?")
			.get(eventId, leaseId, new Date(now).toISOString());
		if (!live) return false;
		this.#db
			.prepare("UPDATE dispatch_leases SET expires_at = ? WHERE event_id = ? AND lease_id = ?")
			.run(tx, new Date(now + ttlMs).toISOString(), eventId, leaseId);
		return true;
	}

	eventFencedUpdate(
		tx: WriteTx,
		eventId: string,
		leaseId: string,
		stage: MonitorEventStage,
		batchId: string | null = null,
		now = Date.now(),
	): boolean {
		if (!MONITOR_EVENT_STAGES.includes(stage)) throw new Error(`unknown monitor event stage: ${stage}`);
		const changed =
			this.#db
				.prepare(
					`UPDATE monitor_events SET stage = ?, batch_id = COALESCE(?, batch_id), updated_at = ?
WHERE event_id = ? AND stage NOT IN ('delivered','authored_no_delivery','failed_no_retry','skipped','contract_unmet') AND EXISTS (
SELECT 1 FROM dispatch_leases l WHERE l.event_id = monitor_events.event_id AND l.lease_id = ? AND l.expires_at > ?
)`,
				)
				.run(tx, stage, batchId, new Date(now).toISOString(), eventId, leaseId, new Date(now).toISOString()).changes >
			0;
		// A silent/no-target success is a recovery boundary: retain its escalation reevaluation
		// durably with the transition so a later persistence failure or restart cannot lose it.
		if (changed && (stage === "delivered" || stage === "authored_no_delivery")) {
			if (stage === "authored_no_delivery") this.#core.metaSet(`monitor_escalation_pending:${eventId}`, "1");
			this.#recordPreAuthorSettlement(tx, eventId, new Date(now).toISOString());
		}
		return changed;
	}

	isScheduledSlot(row: MonitorEventDbRow): boolean {
		return !!this.#db
			.prepare("SELECT 1 FROM monitor_slots WHERE monitor_id = ? AND slot_at = ? AND event_id = ?")
			.get(row.monitor_id, row.fired_at, row.event_id);
	}

	/** Durable admission timestamp for a linked scheduled slot, unchanged by later dispatch updates. */
	scheduledSlotCreatedAt(row: Pick<MonitorEventDbRow, "monitor_id" | "fired_at" | "event_id">): string | undefined {
		const slot = this.#db
			.prepare("SELECT created_at FROM monitor_slots WHERE monitor_id = ? AND slot_at = ? AND event_id = ?")
			.get(row.monitor_id, row.fired_at, row.event_id) as { created_at: string } | undefined;
		return slot?.created_at;
	}

	/** Whether an admitted or batched newer scheduled slot would supersede this row. */
	scheduledSlotHasNewerSuccessor(eventId: string, batchId: string): boolean {
		return !!this.#db
			.prepare(
				`SELECT 1 FROM monitor_events current
				JOIN monitor_events newer ON newer.monitor_id = current.monitor_id AND newer.event_type = current.event_type
				JOIN monitor_slots newer_slot ON newer_slot.event_id = newer.event_id AND newer_slot.monitor_id = newer.monitor_id AND newer_slot.slot_at = newer.fired_at
				WHERE current.event_id = ? AND newer_slot.slot_at > current.fired_at
				AND newer.stage IN ('admitted','batched')
				AND NOT EXISTS (SELECT 1 FROM meta WHERE key = 'monitor_authoring_turn:' || newer.event_id)
				AND newer.batch_id IS NOT ? LIMIT 1`,
			)
			.get(eventId, batchId);
	}

	newerOpenEvents(monitorId: string, eventType: string, firedAt: string, batchId: string): MonitorEventDbRow[] {
		return this.#db
			.prepare(
				`SELECT * FROM monitor_events
				WHERE monitor_id = ? AND event_type = ? AND fired_at > ?
				AND stage IN ('admitted','batched') AND batch_id IS NOT ?
				AND ${REPLAYABLE_MONITOR}
				ORDER BY fired_at DESC, rowid DESC`,
			)
			.all(monitorId, eventType, firedAt, batchId) as MonitorEventDbRow[];
	}

	/** Newest replayable scheduled slot for this monitor/event type, open or already terminal (never a skip). */
	newestScheduledSlot(monitorId: string, eventType: string): MonitorEventDbRow | undefined {
		return this.#db
			.prepare(
				`SELECT e.* FROM monitor_events e
				JOIN monitor_slots s ON s.event_id = e.event_id AND s.monitor_id = e.monitor_id AND s.slot_at = e.fired_at
				WHERE e.monitor_id = ? AND e.event_type = ? AND e.stage <> 'skipped'
				AND NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'monitor' AND q.subject_id = e.event_id)
				ORDER BY e.fired_at DESC, e.rowid DESC LIMIT 1`,
			)
			.get(monitorId, eventType) as MonitorEventDbRow | undefined;
	}

	/** Supersede an unattempted scheduled slot only while its exact batch lease is live. */
	eventSkipForNewerSlot(
		tx: WriteTx,
		eventId: string,
		leaseId: string,
		batchId: string,
		now: number,
		successorEventId?: string,
	): string | undefined {
		const nowIso = new Date(now).toISOString();
		const sql = successorEventId
			? `UPDATE monitor_events SET stage = 'skipped', skipped_by = ?, updated_at = ?
				WHERE event_id = ? AND stage = 'batched' AND batch_id = ?
				AND NOT EXISTS (SELECT 1 FROM meta WHERE key = 'monitor_authoring_turn:' || monitor_events.event_id)
				AND EXISTS (SELECT 1 FROM monitor_events successor
					WHERE successor.event_id = ? AND successor.monitor_id = monitor_events.monitor_id
					AND successor.event_type = monitor_events.event_type AND successor.fired_at > monitor_events.fired_at
					AND successor.stage IN ('admitted','batched')
					AND NOT EXISTS (SELECT 1 FROM meta sm WHERE sm.key = 'monitor_authoring_turn:' || successor.event_id)
					AND successor.batch_id IS NOT ?)
				AND EXISTS (SELECT 1 FROM dispatch_leases l WHERE l.event_id = monitor_events.event_id AND l.lease_id = ? AND l.expires_at > ?)
				RETURNING skipped_by`
			: `WITH successor AS (
					SELECT newer.event_id FROM monitor_events current
					JOIN monitor_events newer ON newer.monitor_id = current.monitor_id AND newer.event_type = current.event_type
					JOIN monitor_slots newer_slot ON newer_slot.event_id = newer.event_id AND newer_slot.monitor_id = newer.monitor_id AND newer_slot.slot_at = newer.fired_at
					WHERE current.event_id = ? AND newer_slot.slot_at > current.fired_at
					AND newer.stage IN ('admitted','batched')
					AND NOT EXISTS (SELECT 1 FROM meta WHERE key = 'monitor_authoring_turn:' || newer.event_id)
					AND newer.batch_id IS NOT ?
					ORDER BY newer_slot.slot_at DESC, newer.rowid DESC LIMIT 1
				)
				UPDATE monitor_events SET stage = 'skipped', skipped_by = (SELECT event_id FROM successor), updated_at = ?
				WHERE event_id = ? AND stage = 'batched' AND batch_id = ?
				AND NOT EXISTS (SELECT 1 FROM meta WHERE key = 'monitor_authoring_turn:' || monitor_events.event_id)
				AND EXISTS (SELECT 1 FROM successor)
				AND EXISTS (SELECT 1 FROM dispatch_leases l WHERE l.event_id = monitor_events.event_id AND l.lease_id = ? AND l.expires_at > ?)
				RETURNING skipped_by`;
		const params = successorEventId
			? [successorEventId, nowIso, eventId, batchId, successorEventId, batchId, leaseId, nowIso]
			: [eventId, batchId, nowIso, eventId, batchId, leaseId, nowIso];
		const changed = this.#db.prepare(sql).getWithWrite(tx, ...(params as [string, ...string[]])) as {
			skipped_by: string;
		} | null;
		return changed?.skipped_by ?? undefined;
	}

	/**
	 * Supersede an unattempted persisted scheduled slot recovered after restart only
	 * when it has no evidence of a previous dispatch or possible effect. Pointer,
	 * lease, output, settlement, failure, attempt, and batch state all preserve the row.
	 */
	eventSkipAdmittedForNewerSlot(
		tx: WriteTx,
		eventId: string,
		successorEventId: string,
		now: number,
	): string | undefined {
		const nowIso = new Date(now).toISOString();
		const changed = this.#db
			.prepare(
				`UPDATE monitor_events SET stage = 'skipped', skipped_by = ?, updated_at = ?
				WHERE event_id = ? AND stage = 'admitted' AND dispatch_attempts = 0 AND batch_id IS NULL
				AND NOT EXISTS (SELECT 1 FROM meta WHERE key = 'monitor_authoring_turn:' || monitor_events.event_id)
				AND NOT EXISTS (SELECT 1 FROM authored_outputs WHERE event_id = monitor_events.event_id)
				AND NOT EXISTS (SELECT 1 FROM meta WHERE key = 'monitor_event_settlement:' || monitor_events.event_id)
				AND NOT EXISTS (SELECT 1 FROM monitor_failures WHERE event_id = monitor_events.event_id)
				AND NOT EXISTS (SELECT 1 FROM dispatch_leases WHERE event_id = monitor_events.event_id)
				AND NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'monitor' AND q.subject_id = monitor_events.event_id)
				AND EXISTS (SELECT 1 FROM monitor_slots s WHERE s.event_id = monitor_events.event_id
					AND s.monitor_id = monitor_events.monitor_id AND s.slot_at = monitor_events.fired_at)
				AND EXISTS (SELECT 1 FROM monitor_events successor
					WHERE successor.event_id = ? AND successor.monitor_id = monitor_events.monitor_id
					AND successor.event_type = monitor_events.event_type AND successor.fired_at > monitor_events.fired_at
					AND successor.stage <> 'skipped'
					AND NOT EXISTS (SELECT 1 FROM broker_quarantine q WHERE q.kind = 'monitor' AND q.subject_id = successor.event_id))
				RETURNING skipped_by`,
			)
			.getWithWrite(tx, successorEventId, nowIso, eventId, successorEventId) as { skipped_by: string } | null;
		// A superseded slot never runs, so its coverage obligation becomes an open gap here.
		if (changed) this.#recordCoverageFailure(eventId, "skipped");
		return changed?.skipped_by ?? undefined;
	}

	/** Earlier scheduled slots superseded by this event, including transitive links but not overlap skips. */
	skippedSlotWindow(eventId: string): { oldest: string; count: number } | undefined {
		const window = this.#db
			.prepare(
				`WITH RECURSIVE slots(event_id, monitor_id, event_type, fired_at, slot_at) AS (
					SELECT e.event_id, e.monitor_id, e.event_type, e.fired_at, s.slot_at
					FROM monitor_events e JOIN monitor_slots s ON s.event_id = e.event_id AND s.monitor_id = e.monitor_id AND s.slot_at = e.fired_at
					WHERE e.event_id = ?
					UNION
					SELECT e.event_id, e.monitor_id, e.event_type, e.fired_at, s.slot_at
					FROM slots newer JOIN monitor_events e ON e.skipped_by = newer.event_id
					JOIN monitor_slots s ON s.event_id = e.event_id AND s.monitor_id = e.monitor_id AND s.slot_at = e.fired_at
					WHERE e.stage = 'skipped' AND e.monitor_id = newer.monitor_id AND e.event_type = newer.event_type
					AND s.slot_at < newer.slot_at
				)
				SELECT MIN(fired_at) AS oldest, COUNT(*) AS count FROM slots WHERE event_id != ?`,
			)
			.get(eventId, eventId) as { oldest: string | null; count: number } | null;
		return window?.oldest != null ? { oldest: window.oldest, count: window.count } : undefined;
	}

	/** Fenced authored-output upsert; callers compose memory-intent writes in the same transaction. */
	authorFenced(
		tx: WriteTx,
		eventId: string,
		leaseId: string,
		note: string,
		deliver: boolean,
		now = Date.now(),
		fact?: { readonly factKey: string; readonly revision: string },
		expectedDispatchFingerprint?: string,
	): boolean {
		const leasePredicate =
			leaseId === ""
				? "1=1"
				: "EXISTS (SELECT 1 FROM dispatch_leases l WHERE l.event_id = monitor_events.event_id AND l.lease_id = ? AND l.expires_at > ?)";
		const leaseParams = leaseId === "" ? [] : [leaseId, new Date(now).toISOString()];
		// The stage predicate below can exclude a quarantined row before its update trigger fires, so
		// enforce broker quarantine explicitly instead of returning a silent `false`.
		if (this.#db.prepare("SELECT 1 FROM broker_quarantine WHERE kind = 'monitor' AND subject_id = ?").get(eventId))
			throw new Error("broker authority: quarantined");
		// A silent author on an already-authored row is a no-op. Only allow re-authoring from non-authored, non-terminal stages.
		// The stage check and authored_outputs guard are atomic in the WHERE clause to prevent overwriting an already-authored answer.
		const changes = this.#db
			.prepare(
				`UPDATE monitor_events SET stage = ?, updated_at = ? WHERE event_id = ? AND stage NOT IN ('authored','delivered','authored_no_delivery','failed_no_retry','skipped','contract_unmet') AND NOT EXISTS (SELECT 1 FROM authored_outputs WHERE event_id = ?) AND ${leasePredicate}`,
			)
			.run(
				tx,
				deliver ? "authored" : "authored_no_delivery",
				new Date(now).toISOString(),
				eventId,
				eventId,
				...leaseParams,
			).changes;
		if (changes === 0) return false;
		this.authoredOutputCreate(tx, eventId, note, deliver, fact);
		this.#recordPreAuthorAuthored(tx, eventId, expectedDispatchFingerprint);
		if (!deliver) {
			this.#core.metaSet(`monitor_escalation_pending:${eventId}`, "1");
			this.#recordPreAuthorSettlement(tx, eventId, new Date(now).toISOString(), true);
		}
		return true;
	}

	eventFencedFail(
		tx: WriteTx,
		eventId: string,
		leaseId: string,
		batchId: string,
		code: string,
		detail: string,
		now = Date.now(),
		terminal = false,
		options?: MonitorFailureOptions & {
			sessionId?: string;
			opRef?: string;
			/** Keep an already committed `failed` transition, its diagnostic, and its consumed attempt. */
			preserveExistingFailure?: boolean;
		},
	): boolean {
		this.#core.assertNotQuarantined("monitor", eventId);
		const changes = this.#db
			.prepare(
				`UPDATE monitor_events SET stage = ?, batch_id = ?, updated_at = ?
WHERE event_id = ? AND EXISTS (
SELECT 1 FROM dispatch_leases l WHERE l.event_id = monitor_events.event_id AND l.lease_id = ? AND l.expires_at > ?
) AND stage NOT IN ('delivered','authored_no_delivery','failed_no_retry','skipped','contract_unmet')${options?.preserveExistingFailure ? " AND stage <> 'failed'" : ""}`,
			)
			.run(
				tx,
				terminal ? "failed_no_retry" : "failed",
				batchId,
				new Date(now).toISOString(),
				eventId,
				leaseId,
				new Date(now).toISOString(),
			).changes;
		if (changes === 0) return false;
		this.failureRecord(tx, eventId, code, detail, options);
		return true;
	}

	/**
	 * Record a first-attempt bind failure recovered by an inline retry without failing the event.
	 * Returns true only when durable observation evidence is confirmed under the same
	 * timestamp used for the lease fence, or an existing observation already exists.
	 */
	eventFencedFirstAttemptBindObservation(
		tx: WriteTx,
		eventId: string,
		leaseId: string,
		operation: string,
		cliSubcommand: string,
		now = Date.now(),
	): boolean {
		this.#core.assertNotQuarantined("monitor", eventId);
		const observedAt = new Date(now).toISOString();
		const inserted =
			this.#db
				.prepare(
					`INSERT OR IGNORE INTO monitor_first_attempt_bind_observations (event_id, observed_at, operation, cli_subcommand)
SELECT ?, ?, ?, ?
WHERE EXISTS (SELECT 1 FROM monitor_events WHERE event_id = ?)
AND EXISTS (
SELECT 1 FROM dispatch_leases l WHERE l.event_id = ? AND l.lease_id = ? AND l.expires_at > ?
)`,
				)
				.run(
					tx,
					eventId,
					observedAt,
					operation.slice(0, 200),
					cliSubcommand.slice(0, 200),
					eventId,
					eventId,
					leaseId,
					observedAt,
				).changes > 0;
		if (inserted) return true;
		return Boolean(
			this.#db
				.prepare("SELECT 1 FROM monitor_first_attempt_bind_observations WHERE event_id = ?")
				.getWithWrite(tx, eventId),
		);
	}

	eventFencedContractUnmet(
		tx: WriteTx,
		eventId: string,
		leaseId: string,
		batchId: string,
		code: string,
		detail: string,
		now = Date.now(),
	): boolean {
		this.#core.assertNotQuarantined("monitor", eventId);
		const changes = this.#db
			.prepare(
				`UPDATE monitor_events SET stage = 'contract_unmet', batch_id = ?, updated_at = ?
WHERE event_id = ? AND stage = 'authored' AND EXISTS (
SELECT 1 FROM dispatch_leases l WHERE l.event_id = monitor_events.event_id AND l.lease_id = ? AND l.expires_at > ?
)`,
			)
			.run(tx, batchId, new Date(now).toISOString(), eventId, leaseId, new Date(now).toISOString()).changes;
		if (changes === 0) return false;
		this.#core.metaSet(`monitor_escalation_pending:${eventId}`, "1");
		this.#deletePreAuthorEventProof(tx, eventId);
		this.failureRecord(tx, eventId, code, detail);
		return true;
	}

	eventTerminalFail(tx: WriteTx, eventId: string, code: string, detail: string): boolean {
		const changes = this.#db
			.prepare(
				"UPDATE monitor_events SET stage = 'failed_no_retry', updated_at = ? WHERE event_id = ? AND stage NOT IN ('delivered', 'authored_no_delivery', 'failed_no_retry', 'contract_unmet')",
			)
			.run(tx, new Date().toISOString(), eventId).changes;
		if (changes === 0) return false;
		this.#core.metaSet(`monitor_escalation_pending:${eventId}`, "1");
		this.failureRecord(tx, eventId, code, detail);
		return true;
	}

	eventLeaseHeld(eventId: string, leaseId: string, now = Date.now()): boolean {
		const row = this.#db
			.prepare("SELECT lease_id, expires_at FROM dispatch_leases WHERE event_id = ?")
			.get(eventId) as { lease_id: string; expires_at: string } | null;
		return row?.lease_id === leaseId && Date.parse(row.expires_at) > now;
	}

	eventExhaustRetries(tx: WriteTx, eventId: string): void {
		this.eventUpdate(tx, eventId, "failed_no_retry");
		// Terminal events leave eventsOpen(), so commit the escalation check with the transition.
		this.#core.metaSet(`monitor_escalation_pending:${eventId}`, "1");
	}

	eventUpdate(tx: WriteTx, eventId: string, stage: MonitorEventStage, batchId: string | null = null): void {
		if (!MONITOR_EVENT_STAGES.includes(stage)) throw new Error(`unknown monitor event stage: ${stage}`);
		this.#core.assertNotQuarantined("monitor", eventId);
		const changed = this.#db
			.prepare(
				"UPDATE monitor_events SET stage = ?, batch_id = COALESCE(?, batch_id), updated_at = ? WHERE event_id = ? AND stage <> 'contract_unmet'",
			)
			.run(tx, stage, batchId, new Date().toISOString(), eventId).changes;
		if (changed > 0 && stage === "authored_no_delivery")
			this.#core.metaSet(`monitor_escalation_pending:${eventId}`, "1");
		if (changed > 0 && (stage === "delivered" || stage === "authored_no_delivery"))
			this.#recordPreAuthorSettlement(tx, eventId);
		if (changed > 0 && (stage === "contract_unmet" || stage === "skipped"))
			this.#deletePreAuthorEventProof(tx, eventId);
		this.#recordCoverageFailure(eventId, stage);
	}

	settleForTurn(tx: WriteTx, turnId: string, stage: "delivered" | "authored"): void {
		const events = this.#db.prepare("SELECT event_id FROM monitor_events WHERE batch_id = ?").all(turnId) as Array<{
			event_id: string;
		}>;
		for (const event of events) this.eventSettle(tx, event.event_id, stage);
	}

	eventSettle(tx: WriteTx, eventId: string, stage: "delivered" | "authored"): boolean {
		const row = this.#db
			.prepare(
				`SELECT stage, monitor_id, session_origin_key, escalation_epoch FROM monitor_events WHERE event_id = ? AND ${REPLAYABLE_MONITOR}`,
			)
			.get(eventId) as Pick<
			MonitorEventDbRow,
			"stage" | "monitor_id" | "session_origin_key" | "escalation_epoch"
		> | null;
		if (!row) return false;
		if (
			stage === "delivered" &&
			(row.stage === "authored" || (row.stage === "failed_no_retry" && this.authoredOutput(eventId) !== undefined))
		) {
			this.eventUpdate(tx, eventId, "delivered");
			if (row.stage === "failed_no_retry") this.#restoreCoveragePending(eventId);
			// Commit recovery with confirmation, even if the post-commit callback never runs.
			// A late acknowledgment must not clear a newer streak's marker.
			if (row.session_origin_key && row.escalation_epoch !== null) {
				const key = this.escalationKey(row.session_origin_key, row.monitor_id, row.escalation_epoch);
				const marker = this.#core.metaGet(key);
				if (marker && this.escalationRecovered(marker, row.monitor_id, row.session_origin_key, row.escalation_epoch)) {
					this.#core.metaDelete(key);
					// The old marker may have suppressed a newer streak before this acknowledgment.
					this.#core.metaSet(`monitor_escalation_pending:${eventId}`, "1");
				}
			}
			return true;
		}
		if (stage === "authored" && row.stage === "authored") return false;
		if (
			stage === "authored" &&
			row.stage !== "delivered" &&
			row.stage !== "authored_no_delivery" &&
			row.stage !== "failed_no_retry" &&
			row.stage !== "contract_unmet"
		) {
			this.eventUpdate(tx, eventId, "authored");
			return true;
		}
		return false;
	}

	/** Reap old, unauthored open events without a live dispatch or saved authoring turn. */
	eventReapStale(tx: WriteTx, cutoff: string, now = Date.now()): MonitorEventDbRow[] {
		const nowIso = new Date(now).toISOString();
		const candidates = this.#db
			.prepare(
				`SELECT * FROM monitor_events WHERE stage IN (${IN_FLIGHT_MONITOR_STAGES}) AND updated_at < ? AND ${REPLAYABLE_MONITOR}
				AND NOT EXISTS (SELECT 1 FROM authored_outputs a WHERE a.event_id = monitor_events.event_id)
				AND NOT EXISTS (SELECT 1 FROM dispatch_leases l WHERE l.event_id = monitor_events.event_id AND l.expires_at > ?)
				AND NOT EXISTS (SELECT 1 FROM meta m WHERE m.key = 'monitor_authoring_turn:' || monitor_events.event_id)
				ORDER BY updated_at, rowid`,
			)
			.all(cutoff, nowIso) as MonitorEventDbRow[];
		const reaped: MonitorEventDbRow[] = [];
		for (const row of candidates) {
			const changed = this.#db
				.prepare(
					`UPDATE monitor_events SET stage = 'failed_no_retry', updated_at = ?
					WHERE event_id = ? AND stage IN (${IN_FLIGHT_MONITOR_STAGES}) AND updated_at < ?
					AND NOT EXISTS (SELECT 1 FROM authored_outputs a WHERE a.event_id = monitor_events.event_id)
					AND NOT EXISTS (SELECT 1 FROM dispatch_leases l WHERE l.event_id = monitor_events.event_id AND l.expires_at > ?)
					AND NOT EXISTS (SELECT 1 FROM meta m WHERE m.key = 'monitor_authoring_turn:' || monitor_events.event_id)`,
				)
				.run(tx, nowIso, row.event_id, cutoff, nowIso).changes;
			if (changed === 0) continue;
			this.#core.metaSet(`monitor_escalation_pending:${row.event_id}`, "1");
			this.failureRecord(
				tx,
				row.event_id,
				"stale_open_event",
				`event left ${row.stage} after ${row.dispatch_attempts} reclaims, updated ${row.updated_at}; reaped as stale`,
			);
			reaped.push(row);
		}
		return reaped;
	}

	/** Operator settle: terminalize a reconcilable event only when no dispatch lease is live. */
	eventOperatorSettle(
		tx: WriteTx,
		eventId: string,
		now = Date.now(),
	): { settled: true; previousStage: string } | { settled: false; reason: string } {
		const row = this.eventGet(eventId);
		if (!row) return { settled: false, reason: "unknown_event" };
		if (!(RECONCILABLE_STAGES as readonly string[]).includes(row.stage))
			return { settled: false, reason: `stage_${row.stage}` };
		if (this.authoredOutput(eventId) !== undefined) return { settled: false, reason: "already_authored" };
		const nowIso = new Date(now).toISOString();
		const changed = this.#db
			.prepare(
				`UPDATE monitor_events SET stage = 'failed_no_retry', updated_at = ? WHERE event_id = ? AND stage IN (${IN_FLIGHT_MONITOR_STAGES})
				AND NOT EXISTS (SELECT 1 FROM dispatch_leases l WHERE l.event_id = monitor_events.event_id AND l.expires_at > ?)`,
			)
			.run(tx, nowIso, eventId, nowIso).changes;
		if (changed === 0) return { settled: false, reason: "dispatch_in_flight" };
		this.#core.metaSet(`monitor_escalation_pending:${eventId}`, "1");
		this.failureRecord(tx, eventId, "operator_settled", `settled by operator from ${row.stage}`);
		return { settled: true, previousStage: row.stage };
	}

	/** Reset a failed event's reclaim budget without changing its fired time or saved authoring turn. */
	eventOperatorRetry(
		tx: WriteTx,
		eventId: string,
		now = Date.now(),
	): { retried: true; previousStage: string } | { retried: false; reason: string } {
		const row = this.eventGet(eventId);
		if (!row) return { retried: false, reason: "unknown_event" };
		if (row.stage !== "failed" && row.stage !== "failed_no_retry")
			return { retried: false, reason: `stage_${row.stage}` };
		if (this.authoredOutput(eventId) !== undefined) return { retried: false, reason: "already_authored" };
		const settlement = this.eventSettlement(eventId);
		if (settlement?.committed === true) return { retried: false, reason: "side_effects_committed" };
		// A legacy row with retained or possibly pruned protocol-failure history
		// cannot be reset until classification persists a settlement; later bind
		// failures may be the latest failure row without erasing the earlier
		// protocol-invalid authoring response.
		if (
			settlement === undefined &&
			(this.protocolFailureReason(eventId) !== undefined || this.legacyProtocolHistoryMayBePruned(eventId))
		)
			return { retried: false, reason: "protocol_failure_unsettled" };
		// The events axis is one tool surface; a clean or incomplete scan is not
		// proof that the turn wrote nothing elsewhere. Only an operator resolution
		// records the evidence required to replay this event.
		if (settlement !== undefined && settlement.resolution === undefined)
			return {
				retried: false,
				reason:
					settlement.outcome === "side_effect_scan_incomplete"
						? "side_effect_scan_incomplete"
						: "side_effects_unverified",
			};
		const nowIso = new Date(now).toISOString();
		const changed = this.#db
			.prepare(
				"UPDATE monitor_events SET stage = 'failed', dispatch_attempts = 0, retry_budget_generation = retry_budget_generation + 1, updated_at = ? WHERE event_id = ? AND stage IN ('failed','failed_no_retry') AND NOT EXISTS (SELECT 1 FROM authored_outputs a WHERE a.event_id = monitor_events.event_id) AND NOT EXISTS (SELECT 1 FROM dispatch_leases l WHERE l.event_id = monitor_events.event_id AND l.expires_at > ?)",
			)
			.run(tx, nowIso, eventId, nowIso).changes;
		if (changed === 0) {
			if (this.authoredOutput(eventId) !== undefined) return { retried: false, reason: "already_authored" };
			return { retried: false, reason: "dispatch_in_flight" };
		}
		// Attempts increment again on dispatch; the reset budget belongs to the
		// operator, not the original slot, even across a gateway restart.
		this.#core.metaSet(`monitor_operator_retry:${eventId}`, nowIso);
		if (row.stage === "failed_no_retry") this.#restoreCoveragePending(eventId);
		return { retried: true, previousStage: row.stage };
	}

	/**
	 * Record the operator's evidence that a held protocol-failure settlement left
	 * no committed effect, permitting the normal retry path. The caller must have
	 * just re-scanned the events axis and proven that scan complete and clean: a
	 * match or an incomplete scan keeps the hold, because an events-axis miss is
	 * not proof that an effectful tool call elsewhere wrote nothing.
	 */
	eventOperatorResolve(
		tx: WriteTx,
		eventId: string,
		evidence: string,
		now = Date.now(),
	): { resolved: true; previousStage: string } | { resolved: false; reason: string } {
		const row = this.eventGet(eventId);
		if (!row) return { resolved: false, reason: "unknown_event" };
		if (row.stage !== "failed" && row.stage !== "failed_no_retry")
			return { resolved: false, reason: `stage_${row.stage}` };
		if (this.authoredOutput(eventId) !== undefined) return { resolved: false, reason: "already_authored" };
		const settlement = this.eventSettlement(eventId);
		if (!settlement) return { resolved: false, reason: "no_settlement" };
		if (settlement.committed) return { resolved: false, reason: "side_effects_committed" };
		if (settlement.resolution) return { resolved: false, reason: "already_resolved" };
		const trimmed = evidence.trim();
		if (!trimmed) return { resolved: false, reason: "evidence_required" };
		// Same bound as coverage evidence: the settlement is a durable meta row.
		if (trimmed.length > 1000) return { resolved: false, reason: "evidence_too_long" };
		const resolution: MonitorEventSettlementResolution = {
			evidence: trimmed,
			scan: "complete",
			resolvedAt: new Date(now).toISOString(),
		};
		this.eventSettlementSet(eventId, { ...settlement, resolution });
		this.failureRecord(
			tx,
			eventId,
			"operator_resolved_side_effects",
			`operator resolved held side-effect settlement idempotencyKey=${settlement.idempotencyKey} scan=complete`,
		);
		return { resolved: true, previousStage: row.stage };
	}

	/**
	 * Reopen a given-up event for late-result recovery: back to `failed` with its
	 * reclaim budget exhausted, including events given up early at a scheduled
	 * slot's expiry, so reconcile can only resume the saved turn, never send a
	 * fresh prompt. Preserve any attempt count already above the limit.
	 */
	eventReopenGivenUp(tx: WriteTx, eventId: string, now = Date.now()): boolean {
		const nowIso = new Date(now).toISOString();
		const changed = this.#db
			.prepare(
				"UPDATE monitor_events SET stage = 'failed', dispatch_attempts = MAX(dispatch_attempts, ?), updated_at = ? WHERE event_id = ? AND stage = 'failed_no_retry' AND NOT EXISTS (SELECT 1 FROM authored_outputs a WHERE a.event_id = monitor_events.event_id) AND NOT EXISTS (SELECT 1 FROM dispatch_leases l WHERE l.event_id = monitor_events.event_id AND l.expires_at > ?)",
			)
			.run(tx, MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS, nowIso, eventId, nowIso).changes;
		if (changed) this.#restoreCoveragePending(eventId);
		return changed > 0;
	}

	eventsFailExpiredDelivery(
		tx: WriteTx,
		turnId: string,
		deliveryId: string,
		attempts: number,
		reason: string,
	): string[] {
		const events = this.#db
			.prepare(
				`SELECT event_id FROM monitor_events WHERE batch_id = ? AND stage = 'authored' AND ${REPLAYABLE_MONITOR}`,
			)
			.all(turnId) as Array<{ event_id: string }>;
		for (const { event_id } of events) {
			this.eventUpdate(tx, event_id, "failed_no_retry");
			this.failureRecord(
				tx,
				event_id,
				"delivery_expired",
				`delivery ${deliveryId} expired after ${attempts} attempts: ${reason}`,
			);
		}
		for (const { event_id } of events) this.#core.metaSet(`monitor_escalation_pending:${event_id}`, "1");
		return events.map((row) => row.event_id);
	}

	/** Durable work left when a terminal transition commits before escalation is checked. */
	pendingExpiredEscalations(): string[] {
		const prefix = "monitor_escalation_pending:";
		return this.#core.metaKeysInRange(prefix, `${prefix}\uffff`).map((key) => key.slice(prefix.length));
	}

	clearExpiredEscalation(eventId: string): void {
		this.#core.metaDelete(`monitor_escalation_pending:${eventId}`);
	}

	eventIncrementAttempts(tx: WriteTx, eventId: string): number {
		this.#db
			.prepare("UPDATE monitor_events SET dispatch_attempts = dispatch_attempts + 1, updated_at = ? WHERE event_id = ?")
			.run(tx, new Date().toISOString(), eventId);
		return this.eventDispatchAttempts(eventId);
	}

	/**
	 * Reserve the next physical-bind attempt count, independent of the retry-budget counter.
	 * A stale `reserved` record belongs to a crash before the bind call; discard it so the
	 * first physical bind after restart keeps attempt 1. Call eventMarkBindAttemptInvoked
	 * at the bind call boundary to distinguish a committed reservation from an invocation.
	 */
	eventRecordBindAttempt(eventId: string): number {
		const key = `monitor_bind_attempts:${eventId}`;
		const current = parseMonitorBindAttemptRecord(this.#core.metaGet(key));
		const committed =
			current === undefined
				? this.#priorBindFailureCount(eventId)
				: current.invoked
					? current.attempt
					: Math.max(0, current.attempt - 1);
		const next = committed + 1;
		this.#core.metaSet(key, JSON.stringify({ attempt: next, invoked: false } satisfies MonitorBindAttemptRecord));
		return next;
	}

	/**
	 * Legacy (pre-v66) events have no bind-attempt metadata. A prior persisted bind
	 * failure proves an earlier physical bind occurred, so a replay must not be
	 * assigned the first physical bind attempt.
	 */
	#priorBindFailureCount(eventId: string): number {
		const rows = this.#db
			.prepare("SELECT code, detail FROM monitor_failures WHERE event_id = ?")
			.all(eventId) as Array<{ code: string; detail: string }>;
		let failures = 0;
		for (const row of rows) {
			if (row.code === "session_bind_failed" || monitorFailureMetadata(row.detail)?.phase === "bind") failures++;
		}
		return failures;
	}

	/** Mark the reserved bind attempt as physically invoked before calling the session port. */
	eventMarkBindAttemptInvoked(eventId: string): void {
		const key = `monitor_bind_attempts:${eventId}`;
		const current = parseMonitorBindAttemptRecord(this.#core.metaGet(key));
		if (current === undefined || current.invoked) return;
		this.#core.metaSet(
			key,
			JSON.stringify({ attempt: current.attempt, invoked: true } satisfies MonitorBindAttemptRecord),
		);
	}

	/** Return the dispatch attempt of a try that provably sent nothing. */
	eventRefundAttempt(tx: WriteTx, eventId: string): void {
		this.#db
			.prepare(
				"UPDATE monitor_events SET dispatch_attempts = CASE WHEN dispatch_attempts > 0 THEN dispatch_attempts - 1 ELSE 0 END WHERE event_id = ?",
			)
			.run(tx, eventId);
	}

	/**
	 * Own shutdown is not an authoring failure; return the attempt and mark its
	 * failure row as refunded. Callers must only invoke this when the fenced
	 * shutdown failure won the transition (`eventFencedFail` returned true).
	 */
	eventRefundShutdownAttempt(tx: WriteTx, eventId: string): void {
		this.eventRefundAttempt(tx, eventId);
		const latest = this.#db
			.prepare(
				"SELECT id FROM monitor_failures WHERE event_id = ? AND code = 'gateway_shutdown' ORDER BY id DESC LIMIT 1",
			)
			.get(eventId) as { id: number } | undefined;
		if (!latest) return;
		const refunded = this.#shutdownRefundedRowids(eventId);
		refunded.add(latest.id);
		this.#writeShutdownRefundedRowids(eventId, refunded);
	}

	/**
	 * Pre-#998 gateway_shutdown rows persisted a failed event without refunding the
	 * dispatch attempt. Refund only unmarked shutdown rows attributable to the
	 * event's current retry budget before retry-cap terminalization; pointer-bearing
	 * rows keep their saved-operation checks. Legacy rows without a stored
	 * generation belong to the initial budget only when no operator retry marker
	 * exists; rows after an operator retry remain ambiguous and are never refunded.
	 * A shutdown row is also skipped when a normal failure already consumed the same
	 * dispatch attempt (the base shutdown-during-compaction duplicate): persisted
	 * attempt evidence must establish a distinct interrupted attempt, and ambiguous
	 * histories keep the consumed attempt and normal-failure backoff. Each row is
	 * compensated once.
	 */
	eventCompensateLegacyShutdownAttempt(tx: WriteTx, eventId: string): boolean {
		if (this.#core.metaGet(`monitor_authoring_turn:${eventId}`) !== undefined) return false;
		const refunded = this.#shutdownRefundedRowids(eventId);
		const row = this.#db
			.prepare("SELECT stage, dispatch_attempts, retry_budget_generation FROM monitor_events WHERE event_id = ?")
			.get(eventId) as { stage: string; dispatch_attempts: number; retry_budget_generation: number } | undefined;
		if (row?.stage !== "failed") return false;
		const operatorRetryAt = this.#core.metaGet(`monitor_operator_retry:${eventId}`);
		const initialBudgetEstablished = row.retry_budget_generation === 0 && operatorRetryAt === undefined;
		const failureRows = this.#db
			.prepare(
				"SELECT id, code, detail, failed_at, retry_budget_generation FROM monitor_failures WHERE event_id = ? ORDER BY id ASC",
			)
			.all(eventId) as Array<{
			id: number;
			code: string;
			detail: string;
			failed_at: string;
			retry_budget_generation: number | null;
		}>;
		const shutdownInBudget = (failure: { retry_budget_generation: number | null }) =>
			failure.retry_budget_generation === null
				? initialBudgetEstablished
				: failure.retry_budget_generation === row.retry_budget_generation;
		// A legacy normal row has NULL provenance. Attribute it to the initial
		// budget, or to a timestamped post-retry budget when its failure follows
		// the operator retry marker (mirroring the migration's strict ordering).
		const normalInBudget = (failure: { failed_at: string; retry_budget_generation: number | null }) => {
			if (failure.retry_budget_generation !== null)
				return failure.retry_budget_generation === row.retry_budget_generation;
			if (initialBudgetEstablished) return true;
			if (row.retry_budget_generation !== 0 || operatorRetryAt === undefined) return false;
			const failedMs = Date.parse(failure.failed_at);
			const retryMs = Date.parse(operatorRetryAt);
			return !Number.isFinite(failedMs) || !Number.isFinite(retryMs) || failedMs > retryMs;
		};
		const pending = failureRows.filter(
			(failure) => failure.code === "gateway_shutdown" && !refunded.has(failure.id) && shutdownInBudget(failure),
		);
		if (pending.length === 0) return false;
		const normalRows = failureRows.filter((failure) => failure.code !== "gateway_shutdown" && normalInBudget(failure));
		const normalAttempts = new Set<number>();
		let ambiguousNormal = false;
		for (const failure of normalRows) {
			const attempt = failureDispatchAttemptFromDetail(failure.detail);
			if (attempt === undefined) ambiguousNormal = true;
			else normalAttempts.add(attempt);
		}
		const eligible: number[] = [];
		const claimedAttempts = new Set<number>();
		for (const failure of pending) {
			const attempt = failureDispatchAttemptFromDetail(failure.detail);
			if (normalRows.length > 0) {
				// A normal failure exists in this budget: only persisted attempt
				// evidence can prove this shutdown belongs to a distinct interrupted
				// attempt. Same-attempt and ambiguous histories remain consumed.
				if (ambiguousNormal || attempt === undefined) continue;
				if (normalAttempts.has(attempt) || claimedAttempts.has(attempt)) continue;
				claimedAttempts.add(attempt);
				eligible.push(failure.id);
				continue;
			}
			if (attempt !== undefined) {
				if (claimedAttempts.has(attempt)) continue;
				claimedAttempts.add(attempt);
			}
			eligible.push(failure.id);
		}
		if (eligible.length === 0) return false;
		const refundRows = eligible.slice(0, row.dispatch_attempts);
		const refund = refundRows.length;
		if (refund === 0) return false;
		const changed = this.#db
			.prepare(
				"UPDATE monitor_events SET dispatch_attempts = dispatch_attempts - ? WHERE event_id = ? AND stage = 'failed' AND dispatch_attempts >= ?",
			)
			.run(tx, refund, eventId, refund).changes;
		if (changed === 0) return false;
		for (const failureId of refundRows) refunded.add(failureId);
		this.#writeShutdownRefundedRowids(eventId, refunded);
		return true;
	}

	#shutdownRefundedRowids(eventId: string): Set<number> {
		const raw = this.#core.metaGet(`monitor_legacy_shutdown_refund:${eventId}`);
		const refunded = new Set<number>();
		if (raw === undefined || raw === "") return refunded;
		for (const part of raw.split(",")) {
			const rowid = Number(part.trim());
			if (Number.isSafeInteger(rowid) && rowid > 0) refunded.add(rowid);
		}
		return refunded;
	}

	#writeShutdownRefundedRowids(eventId: string, refunded: Set<number>): void {
		const key = `monitor_legacy_shutdown_refund:${eventId}`;
		const existing = new Set(
			(
				this.#db.prepare("SELECT id FROM monitor_failures WHERE event_id = ?").all(eventId) as Array<{
					id: number;
				}>
			).map((failure) => failure.id),
		);
		const kept = [...refunded].filter((failureId) => existing.has(failureId)).sort((a, b) => a - b);
		if (kept.length === 0) this.#core.metaDelete(key);
		else this.#core.metaSet(key, kept.join(","));
	}

	eventDispatchAttempts(eventId: string): number {
		return (
			(
				this.#db.prepare("SELECT dispatch_attempts FROM monitor_events WHERE event_id = ?").get(eventId) as {
					dispatch_attempts: number;
				} | null
			)?.dispatch_attempts ?? 0
		);
	}

	eventRows(
		monitorId?: string,
		order: "newest" | "oldest" = "newest",
		includeQuarantined = false,
		limit?: number,
		offset = 0,
	): MonitorEventDbRow[] {
		const direction = order === "oldest" ? "ASC" : "DESC";
		const terms = [
			monitorId === undefined ? undefined : "monitor_id = ?",
			includeQuarantined ? undefined : REPLAYABLE_MONITOR,
		];
		const where = terms.filter((term) => term !== undefined).join(" AND ") || "1=1";
		const params: Array<string | number> = monitorId === undefined ? [] : [monitorId];
		if (limit !== undefined) params.push(limit, offset);
		return this.#db
			.prepare(
				`SELECT * FROM monitor_events WHERE ${where} ORDER BY fired_at ${direction}, rowid ${direction}${limit === undefined ? "" : " LIMIT ? OFFSET ?"}`,
			)
			.all(...params) as MonitorEventDbRow[];
	}

	// Snapshot the same ordering tuple as eventRows: the marker outlives history retention.
	escalationBoundary(eventId: string): { firedAt: string; eventRowId: number } {
		const boundary = this.#db
			.prepare("SELECT fired_at AS firedAt, rowid AS eventRowId FROM monitor_events WHERE event_id = ?")
			.get(eventId) as { firedAt: string; eventRowId: number } | null;
		if (!boundary) throw new Error("Missing escalation boundary event");
		return boundary;
	}

	escalationKey(sessionOriginKey: string, monitorId: string, epoch: number): string {
		return `monitor_escalation:${sessionOriginKey}:${monitorId}:epoch=${epoch}`;
	}

	escalationRecovered(marker: string, monitorId: string, origin: string, epoch: number): boolean {
		let boundary: { firedAt?: unknown; eventRowId?: unknown };
		try {
			boundary = JSON.parse(marker);
		} catch {
			// A malformed marker remains conservative: do not duplicate an alert.
			return false;
		}
		if (typeof boundary?.firedAt !== "string" || typeof boundary.eventRowId !== "number") return false;
		return Boolean(
			this.#db
				.prepare(
					`SELECT 1 FROM monitor_events WHERE monitor_id = ? AND session_origin_key = ?
					 AND stage IN ('delivered', 'authored_no_delivery') AND ${REPLAYABLE_MONITOR}
					 AND escalation_epoch = ? AND (fired_at, rowid) > (?, ?) LIMIT 1`,
				)
				.get(monitorId, origin, epoch, boundary.firedAt, boundary.eventRowId),
		);
	}

	eventGet(eventId: string, includeQuarantined = false): MonitorEventDbRow | undefined {
		return (
			(this.#db
				.prepare(
					`SELECT * FROM monitor_events WHERE event_id = ?${includeQuarantined ? "" : ` AND ${REPLAYABLE_MONITOR}`}`,
				)
				.get(eventId) as MonitorEventDbRow | null) ?? undefined
		);
	}

	eventsByIds(eventIds: readonly string[]): MonitorEventDbRow[] {
		if (eventIds.length === 0) return [];
		return this.#db
			.prepare(
				`SELECT * FROM monitor_events WHERE event_id IN (SELECT value FROM json_each(?)) AND ${REPLAYABLE_MONITOR} ORDER BY fired_at DESC, rowid DESC`,
			)
			.all(JSON.stringify(eventIds)) as MonitorEventDbRow[];
	}

	eventsByBatch(batchId: string): MonitorEventDbRow[] {
		return this.#db
			.prepare(
				`SELECT * FROM monitor_events WHERE batch_id = ? AND ${REPLAYABLE_MONITOR} ORDER BY fired_at DESC, rowid DESC`,
			)
			.all(batchId) as MonitorEventDbRow[];
	}

	/**
	 * The next terminal event after `afterEventId` whose latest failure is `code`
	 * and whose saved authoring-turn pointer is still kept. A coalesced batch stores
	 * the same pointer on every member; only its smallest eligible event represents
	 * that operation, even when the cursor has passed it. Ordered and limited by
	 * `event_id` so the caller can advance a durable cursor one operation at a time;
	 * `fired_at` ordering is not cursor-comparable when timestamps tie.
	 * No attempt-count floor: scheduled events may give up before exhausting their
	 * reclaim budget and must remain eligible for saved-turn late-result recovery.
	 */
	eventsGivenUp(code: string, afterEventId: string): MonitorEventDbRow[] {
		return this.#db
			.prepare(
				`SELECT * FROM monitor_events WHERE event_id IN (
				SELECT MIN(monitor_events.event_id) FROM monitor_events
				JOIN meta m ON m.key = 'monitor_authoring_turn:' || monitor_events.event_id
				WHERE stage = 'failed_no_retry' AND ${REPLAYABLE_MONITOR}
				AND (SELECT f.code FROM monitor_failures f WHERE f.event_id = monitor_events.event_id ORDER BY f.rowid DESC LIMIT 1) = ?
				GROUP BY m.value) AND event_id > ?
				ORDER BY event_id LIMIT 1`,
			)
			.all(code, afterEventId) as MonitorEventDbRow[];
	}

	eventsOpen(): MonitorEventDbRow[] {
		return this.#db
			.prepare(
				`SELECT * FROM monitor_events WHERE ${OPEN_MONITOR_EVENT} AND ${REPLAYABLE_MONITOR} ORDER BY fired_at, rowid`,
			)
			.all() as MonitorEventDbRow[];
	}

	protocolProvenance(eventId: string): MonitorProtocolFailureProvenance | undefined {
		const raw = this.#core.metaGet(monitorProtocolFailureKey(eventId));
		if (raw === undefined) return undefined;
		try {
			return parseProtocolFailureProvenance(JSON.parse(raw));
		} catch {
			return undefined;
		}
	}

	/**
	 * Latest protocol-failure reason from durable provenance or retained diagnostic
	 * history. Provenance survives failure-history pruning.
	 */
	protocolFailureReason(eventId: string): string | undefined {
		const durable = this.protocolProvenance(eventId);
		if (durable !== undefined) return durable.reason;
		const row = this.#db
			.prepare(
				"SELECT protocol_reason FROM monitor_failures WHERE event_id = ? AND protocol_reason IS NOT NULL ORDER BY rowid DESC LIMIT 1",
			)
			.get(eventId) as { protocol_reason?: string | null } | null;
		return typeof row?.protocol_reason === "string" ? row.protocol_reason : undefined;
	}

	/**
	 * A base-era event can have had its only protocol-failure row pruned from the
	 * bounded failure history before durable provenance existed. Once the history
	 * reaches the retention bound without provenance, absence is no longer proof
	 * that replay is safe.
	 */
	legacyProtocolHistoryMayBePruned(eventId: string): boolean {
		if (this.eventSettlement(eventId) !== undefined) return false;
		if (this.protocolProvenance(eventId) !== undefined) return false;
		if (this.protocolFailureReason(eventId) !== undefined) return false;
		const row = this.#db.prepare("SELECT COUNT(*) AS count FROM monitor_failures WHERE event_id = ?").get(eventId) as {
			count: number;
		} | null;
		return (row?.count ?? 0) >= MONITOR_FAILURE_HISTORY_LIMIT;
	}

	/** Terminal rows that still carry retained or possibly pruned protocol-failure provenance. */
	terminalProtocolFailureEvents(): MonitorEventDbRow[] {
		const rows = this.#db
			.prepare(
				`SELECT * FROM monitor_events WHERE stage = 'failed_no_retry' AND ${REPLAYABLE_MONITOR}
				ORDER BY fired_at, rowid`,
			)
			.all() as MonitorEventDbRow[];
		return rows.filter(
			(row) =>
				this.eventSettlement(row.event_id) === undefined &&
				(this.protocolFailureReason(row.event_id) !== undefined || this.legacyProtocolHistoryMayBePruned(row.event_id)),
		);
	}

	/**
	 * One monitor's events that are waiting for a dispatcher: admitted, or failed
	 * and due for another attempt. Batched and dispatched events have a turn in
	 * flight and are left to its own terminal disposition.
	 */
	eventsAwaitingDispatch(monitorId: string): MonitorEventDbRow[] {
		return this.#db
			.prepare(
				`SELECT * FROM monitor_events WHERE monitor_id = ? AND stage IN ('admitted','failed') AND ${REPLAYABLE_MONITOR} ORDER BY fired_at, rowid`,
			)
			.all(monitorId) as MonitorEventDbRow[];
	}

	slotsDelete(tx: WriteTx, monitorId: string): number {
		return this.#db.prepare("DELETE FROM monitor_slots WHERE monitor_id = ?").run(tx, monitorId).changes;
	}

	authoredBatchIds(): string[] {
		return this.#db
			.prepare(
				`SELECT DISTINCT batch_id FROM monitor_events WHERE stage = 'authored' AND batch_id IS NOT NULL AND ${REPLAYABLE_MONITOR}`,
			)
			.all()
			.map((row) => (row as { batch_id: string }).batch_id);
	}

	/** Authored notes for the session-roll digest; `contract_unmet` echoes never seed a fresh session (#369). */
	recentAuthoredNotes(
		monitorId: string,
		limit: number,
	): Array<{
		event_id: string;
		event_type: string;
		payload_json: string;
		fired_at: string;
		note: string;
		deliver: boolean;
	}> {
		return (
			this.#db
				.prepare(
					`SELECT monitor_events.event_id AS event_id, monitor_events.event_type AS event_type, monitor_events.payload_json AS payload_json, monitor_events.fired_at AS fired_at, authored_outputs.output_text AS note, authored_outputs.deliver AS deliver FROM monitor_events JOIN authored_outputs ON authored_outputs.event_id = monitor_events.event_id WHERE monitor_events.monitor_id = ? AND monitor_events.stage <> 'contract_unmet' AND ${REPLAYABLE_MONITOR} ORDER BY monitor_events.fired_at DESC, monitor_events.rowid DESC LIMIT ?`,
				)
				.all(monitorId, limit) as Array<{
				event_id: string;
				event_type: string;
				payload_json: string;
				fired_at: string;
				note: string;
				deliver: number | null;
			}>
		).map((row) => ({
			event_id: row.event_id,
			event_type: row.event_type,
			payload_json: row.payload_json,
			fired_at: row.fired_at,
			note: row.note,
			deliver: row.deliver === 1,
		}));
	}

	authoredOutputCreate(
		tx: WriteTx,
		eventId: string,
		outputText: string,
		deliver: boolean,
		fact?: { readonly factKey: string; readonly revision: string },
	): void {
		this.#core.assertNotQuarantined("monitor", eventId);
		this.#db
			.prepare(
				"INSERT INTO authored_outputs (event_id, output_text, authored_at, fact_key, revision, deliver) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(event_id) DO NOTHING",
			)
			.run(
				tx,
				eventId,
				outputText,
				new Date().toISOString(),
				fact?.factKey ?? null,
				fact?.revision ?? null,
				deliver ? 1 : 0,
			);
	}

	eventFencedSetProcedure(
		tx: WriteTx,
		eventId: string,
		leaseId: string,
		procedureJson: string,
		now = Date.now(),
	): boolean {
		this.#core.assertNotQuarantined("monitor", eventId);
		return (
			this.#db
				.prepare(
					`UPDATE monitor_events SET procedure_json = ?
WHERE event_id = ? AND EXISTS (
SELECT 1 FROM dispatch_leases l WHERE l.event_id = monitor_events.event_id AND l.lease_id = ? AND l.expires_at > ?
)`,
				)
				.run(tx, procedureJson, eventId, leaseId, new Date(now).toISOString()).changes > 0
		);
	}

	authoredOutput(eventId: string): string | undefined {
		return (
			this.#db.prepare("SELECT output_text FROM authored_outputs WHERE event_id = ?").get(eventId) as {
				output_text: string;
			} | null
		)?.output_text;
	}

	/** Stored deliver decision; null legacy rows (pre-migration) fail closed. */
	authoredDeliver(eventId: string): boolean | undefined {
		const row = this.#db.prepare("SELECT deliver FROM authored_outputs WHERE event_id = ?").get(eventId) as {
			deliver: number | null;
		} | null;
		if (!row) return undefined;
		return row.deliver === 1;
	}

	authoredFact(eventId: string): { factKey: string; revision: string } | undefined {
		const row = this.#db.prepare("SELECT fact_key, revision FROM authored_outputs WHERE event_id = ?").get(eventId) as {
			fact_key: string | null;
			revision: string | null;
		} | null;
		if (!row || row.fact_key === null || row.revision === null) return undefined;
		return { factKey: row.fact_key, revision: row.revision };
	}

	failure(eventId: string): MonitorFailureRow | undefined {
		return (
			(this.#db
				.prepare(
					"SELECT event_id, code, detail, failed_at, protocol_reason, response_byte_length, response_entry_count, session_id, op_ref FROM monitor_failures WHERE event_id = ? ORDER BY rowid DESC LIMIT 1",
				)
				.get(eventId) as MonitorFailureRow | null) ?? undefined
		);
	}

	eventSettlement(eventId: string): MonitorEventSettlement | undefined {
		const raw = this.#core.metaGet(monitorEventSettlementKey(eventId));
		if (raw === undefined) return undefined;
		try {
			const value = JSON.parse(raw) as Record<string, unknown>;
			if (!value || typeof value !== "object" || typeof value.committed !== "boolean") return undefined;
			const rawOutcome = value.outcome;
			const outcome = value.committed
				? "committed_envelope_unreadable"
				: rawOutcome === "side_effect_scan_incomplete"
					? "side_effect_scan_incomplete"
					: "side_effects_unverified";
			// The intermediate head persisted `no_committed_side_effect` for a clean
			// events-axis scan. That value never proved cross-axis absence, so it is
			// read back as the held outcome instead of silently dropping the guard.
			if (rawOutcome !== outcome && !(value.committed === false && rawOutcome === "no_committed_side_effect"))
				return undefined;
			if (typeof value.idempotencyKey !== "string" || !value.idempotencyKey) return undefined;
			if (value.committed && (typeof value.eventFile !== "string" || !value.eventFile)) return undefined;
			if (
				typeof value.protocolReason !== "string" ||
				!(PROTOCOL_FAILURE_REASONS as readonly string[]).includes(value.protocolReason)
			)
				return undefined;
			if (typeof value.detectedAt !== "string" || !Number.isFinite(Date.parse(value.detectedAt))) return undefined;
			let resolution: MonitorEventSettlementResolution | undefined;
			if (value.resolution !== undefined) {
				if (typeof value.resolution !== "object" || value.resolution === null) return undefined;
				const fields = value.resolution as Record<string, unknown>;
				if (typeof fields.evidence !== "string" || !fields.evidence.trim()) return undefined;
				if (fields.scan !== "complete") return undefined;
				if (typeof fields.resolvedAt !== "string" || !Number.isFinite(Date.parse(fields.resolvedAt))) return undefined;
				resolution = { evidence: fields.evidence, scan: "complete", resolvedAt: fields.resolvedAt };
			}
			return {
				outcome,
				committed: value.committed,
				idempotencyKey: value.idempotencyKey,
				...(typeof value.eventFile === "string" ? { eventFile: value.eventFile } : {}),
				protocolReason: value.protocolReason as ProtocolFailureReason,
				detectedAt: value.detectedAt,
				...(resolution === undefined ? {} : { resolution }),
			};
		} catch {
			return undefined;
		}
	}

	eventSettlementSet(eventId: string, settlement: MonitorEventSettlement): void {
		this.#core.metaSet(monitorEventSettlementKey(eventId), JSON.stringify(settlement));
	}

	firstAttemptBindSummary(windowStart: string, windowEnd: string): MonitorFirstAttemptBindSummary {
		const coverageRow = this.#db
			.prepare("SELECT applied_at FROM schema_migrations WHERE version = 66 ORDER BY applied_at DESC LIMIT 1")
			.get() as { applied_at: string } | null;
		const coverageStart =
			coverageRow && Number.isFinite(Date.parse(coverageRow.applied_at)) ? coverageRow.applied_at : null;
		if (coverageStart === null)
			return {
				totalEvents: 0,
				firstAttemptFailures: 0,
				byOperation: {},
				byCliSubcommand: {},
				coverageStart: null,
				truncated: false,
			};
		// Events fired before durable observation coverage started have no reliable
		// recovered-first-attempt record, so exclude them from both numerator and
		// denominator instead of understating the failure rate.
		const effectiveWindowStart = coverageStart > windowStart ? coverageStart : windowStart;
		const totalEvents =
			(
				this.#db
					.prepare(
						"SELECT COUNT(*) AS count FROM monitor_events WHERE fired_at >= ? AND fired_at < ? AND stage <> 'skipped'",
					)
					.get(effectiveWindowStart, windowEnd) as { count: number } | null
			)?.count ?? 0;
		const failureRows = this.#db.prepare(
			`SELECT f.event_id AS event_id, f.detail AS detail, f.failed_at AS failed_at, f.rowid AS row_id
FROM monitor_failures f
JOIN monitor_events e ON e.event_id = f.event_id
WHERE e.fired_at >= ? AND e.fired_at < ? AND e.stage <> 'skipped' AND f.code = 'session_bind_failed'
ORDER BY f.failed_at DESC, f.rowid DESC, f.event_id DESC LIMIT ?`,
		);
		const nextFailureRows = this.#db.prepare(
			`SELECT f.event_id AS event_id, f.detail AS detail, f.failed_at AS failed_at, f.rowid AS row_id
FROM monitor_failures f
JOIN monitor_events e ON e.event_id = f.event_id
WHERE e.fired_at >= ? AND e.fired_at < ? AND e.stage <> 'skipped' AND f.code = 'session_bind_failed'
	AND (f.failed_at < ? OR (f.failed_at = ? AND (f.rowid < ? OR (f.rowid = ? AND f.event_id < ?))))
ORDER BY f.failed_at DESC, f.rowid DESC, f.event_id DESC LIMIT ?`,
		);
		const failedEvents = new Set<string>();
		const byOperation: Record<string, number> = {};
		const byCliSubcommand: Record<string, number> = {};
		const recordFailure = (eventId: string, operation: unknown, cliSubcommand: unknown) => {
			if (failedEvents.has(eventId)) return;
			failedEvents.add(eventId);
			const operationKey = typeof operation === "string" && operation ? operation : "unknown";
			const subcommandKey = typeof cliSubcommand === "string" && cliSubcommand ? cliSubcommand : "unknown";
			byOperation[operationKey] = (byOperation[operationKey] ?? 0) + 1;
			byCliSubcommand[subcommandKey] = (byCliSubcommand[subcommandKey] ?? 0) + 1;
		};
		// Candidate failure and observation rows share one bounded scan budget so census
		// stays bounded even when the 24-hour cohort is large.
		let remainingRows = FIRST_ATTEMPT_BIND_SUMMARY_MAX_ROWS;
		let truncated = false;
		let lastFailure: { failedAt: string; rowId: number; eventId: string } | undefined;
		const fetchFailureRows = (limit: number) =>
			(lastFailure === undefined
				? failureRows.all(effectiveWindowStart, windowEnd, limit)
				: nextFailureRows.all(
						effectiveWindowStart,
						windowEnd,
						lastFailure.failedAt,
						lastFailure.failedAt,
						lastFailure.rowId,
						lastFailure.rowId,
						lastFailure.eventId,
						limit,
					)) as Array<{ event_id: string; detail: string; failed_at: string; row_id: number }>;
		for (;;) {
			if (remainingRows <= 0) {
				if (fetchFailureRows(1).length > 0) truncated = true;
				break;
			}
			const limit = Math.min(FIRST_ATTEMPT_BIND_SUMMARY_BATCH_SIZE, remainingRows);
			const rows = fetchFailureRows(limit);
			remainingRows -= rows.length;
			for (const row of rows) {
				if (failedEvents.has(row.event_id)) continue;
				const metadata = monitorFailureMetadata(row.detail);
				if (metadata?.phase !== "bind" || metadata.attempt !== 1) continue;
				recordFailure(row.event_id, metadata.operation, metadata.cliSubcommand);
			}
			if (rows.length < limit) break;
			const last = rows[rows.length - 1];
			if (!last) break;
			lastFailure = { failedAt: last.failed_at, rowId: last.row_id, eventId: last.event_id };
		}
		try {
			const observationQuery = this.#db.prepare(
				`SELECT o.event_id AS event_id, o.operation AS operation, o.cli_subcommand AS cli_subcommand
FROM monitor_first_attempt_bind_observations o
JOIN monitor_events e ON e.event_id = o.event_id
WHERE e.fired_at >= ? AND e.fired_at < ? AND e.stage <> 'skipped'
ORDER BY o.event_id LIMIT ?`,
			);
			const nextObservationQuery = this.#db.prepare(
				`SELECT o.event_id AS event_id, o.operation AS operation, o.cli_subcommand AS cli_subcommand
FROM monitor_first_attempt_bind_observations o
JOIN monitor_events e ON e.event_id = o.event_id
WHERE e.fired_at >= ? AND e.fired_at < ? AND e.stage <> 'skipped' AND o.event_id > ?
ORDER BY o.event_id LIMIT ?`,
			);
			let lastObservationEventId: string | undefined;
			const fetchObservationRows = (limit: number) =>
				(lastObservationEventId === undefined
					? observationQuery.all(effectiveWindowStart, windowEnd, limit)
					: nextObservationQuery.all(effectiveWindowStart, windowEnd, lastObservationEventId, limit)) as Array<{
					event_id: string;
					operation: string;
					cli_subcommand: string;
				}>;
			for (;;) {
				if (remainingRows <= 0) {
					if (fetchObservationRows(1).length > 0) truncated = true;
					break;
				}
				const limit = Math.min(FIRST_ATTEMPT_BIND_SUMMARY_BATCH_SIZE, remainingRows);
				const rows = fetchObservationRows(limit);
				remainingRows -= rows.length;
				for (const row of rows) recordFailure(row.event_id, row.operation, row.cli_subcommand);
				if (rows.length < limit) break;
				const last = rows[rows.length - 1];
				if (!last) break;
				lastObservationEventId = last.event_id;
			}
		} catch (error) {
			// Pre-v66 read-only databases have no observation table yet.
			if (!(error as Error).message.includes("no such table: monitor_first_attempt_bind_observations")) throw error;
		}
		return {
			totalEvents,
			firstAttemptFailures: failedEvents.size,
			byOperation: sortedCounts(byOperation),
			byCliSubcommand: sortedCounts(byCliSubcommand),
			coverageStart,
			truncated,
		};
	}

	/**
	 * Failure code governing #179 retry backoff. A legacy gateway_shutdown row
	 * appended after a normal failure in the same dispatch attempt is duplicate
	 * evidence of that attempt, so it must not waive the normal failure's backoff.
	 * Known attempt provenance establishes a distinct shutdown attempt; ambiguous
	 * histories conservatively keep the normal failure diagnostic for backoff.
	 */
	failureBackoffCode(eventId: string): string | undefined {
		const event = this.#db
			.prepare("SELECT retry_budget_generation FROM monitor_events WHERE event_id = ?")
			.get(eventId) as { retry_budget_generation: number } | null;
		const rows = this.#db
			.prepare(
				"SELECT id, code, detail, failed_at, retry_budget_generation FROM monitor_failures WHERE event_id = ? ORDER BY id ASC",
			)
			.all(eventId) as Array<{
			id: number;
			code: string;
			detail: string;
			failed_at: string;
			retry_budget_generation: number | null;
		}>;
		const latest = rows.at(-1);
		if (!latest) return undefined;
		if (latest.code !== "gateway_shutdown") return latest.code;
		const rowGeneration = event?.retry_budget_generation ?? 0;
		const operatorRetryAt = this.#core.metaGet(`monitor_operator_retry:${eventId}`);
		const initialBudgetEstablished = rowGeneration === 0 && operatorRetryAt === undefined;
		const inBudget = (failure: { failed_at: string; retry_budget_generation: number | null }) => {
			if (failure.retry_budget_generation !== null) return failure.retry_budget_generation === rowGeneration;
			if (initialBudgetEstablished) return true;
			if (rowGeneration !== 0 || operatorRetryAt === undefined) return false;
			const failedMs = Date.parse(failure.failed_at);
			const retryMs = Date.parse(operatorRetryAt);
			return !Number.isFinite(failedMs) || !Number.isFinite(retryMs) || failedMs > retryMs;
		};
		const normalRows = rows.slice(0, -1).filter((failure) => failure.code !== "gateway_shutdown" && inBudget(failure));
		if (normalRows.length === 0) return latest.code;
		const shutdownAttempt = failureDispatchAttemptFromDetail(latest.detail);
		if (shutdownAttempt !== undefined) {
			const sameAttempt = normalRows.filter(
				(failure) => failureDispatchAttemptFromDetail(failure.detail) === shutdownAttempt,
			);
			if (sameAttempt.length > 0) return sameAttempt.at(-1)?.code;
		}
		// Ambiguous histories keep normal-failure backoff instead of treating the
		// trailing shutdown row as an independent exempt interruption.
		if (
			shutdownAttempt === undefined ||
			normalRows.some((failure) => failureDispatchAttemptFromDetail(failure.detail) === undefined)
		)
			return normalRows.at(-1)?.code;
		return latest.code;
	}

	recentFailures(limit: number): RecentMonitorFailureRow[] {
		if (!Number.isSafeInteger(limit) || limit < 0 || limit > 100)
			throw new Error("monitor failure limit must be 0..100");
		return this.#db
			.prepare(
				`SELECT monitor_events.event_id, monitor_events.monitor_id, monitor_events.event_type, monitor_events.stage, monitor_failures.code, monitor_failures.detail, monitor_failures.failed_at
FROM monitor_failures JOIN monitor_events ON monitor_events.event_id = monitor_failures.event_id
WHERE ${REPLAYABLE_MONITOR}
ORDER BY monitor_failures.rowid DESC LIMIT ?`,
			)
			.all(limit) as RecentMonitorFailureRow[];
	}

	failureRecord(
		tx: WriteTx,
		eventId: string,
		code: string,
		detail: string,
		options?: MonitorFailureOptions & { sessionId?: string; opRef?: string },
	): void {
		const protocolFailure = options?.protocolFailure;
		this.#recordCoverageFailure(eventId, code);
		if (protocolFailure) {
			if (!(PROTOCOL_FAILURE_REASONS as readonly string[]).includes(protocolFailure.reason))
				throw new Error("invalid monitor protocol failure reason");
			if (!Number.isSafeInteger(protocolFailure.responseByteLength) || protocolFailure.responseByteLength < 0)
				throw new Error("invalid monitor protocol response byte length");
			if (
				protocolFailure.responseEntryCount !== null &&
				(!Number.isSafeInteger(protocolFailure.responseEntryCount) ||
					protocolFailure.responseEntryCount < 0 ||
					protocolFailure.responseEntryCount > protocolFailure.responseByteLength)
			)
				throw new Error("invalid monitor protocol response entry count");
		}
		const failedAt = new Date().toISOString();
		const event = this.#db
			.prepare("SELECT retry_budget_generation FROM monitor_events WHERE event_id = ?")
			.get(eventId) as { retry_budget_generation: number } | null;
		this.#db
			.prepare(
				"INSERT INTO monitor_failures (event_id, code, detail, failed_at, protocol_reason, response_byte_length, response_entry_count, session_id, op_ref, retry_budget_generation) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
			)
			.run(
				tx,
				eventId,
				code,
				truncateMonitorFailureDetail(detail),
				failedAt,
				protocolFailure?.reason ?? null,
				protocolFailure?.responseByteLength ?? null,
				protocolFailure?.responseEntryCount ?? null,
				options?.sessionId ?? null,
				options?.opRef ?? null,
				event?.retry_budget_generation ?? null,
			);
		// Persist protocol-failure provenance independently of the bounded failure
		// history so pruning can never erase the hold that blocks unsafe replay.
		if (
			protocolFailure &&
			parseProtocolFailureProvenance({
				reason: protocolFailure.reason,
				failedAt,
				responseByteLength: protocolFailure.responseByteLength,
				responseEntryCount: protocolFailure.responseEntryCount,
			}) !== undefined
		)
			this.#core.metaSet(
				monitorProtocolFailureKey(eventId),
				JSON.stringify({
					reason: protocolFailure.reason,
					failedAt,
					responseByteLength: protocolFailure.responseByteLength,
					responseEntryCount: protocolFailure.responseEntryCount,
				}),
			);
		else if (this.protocolProvenance(eventId) === undefined) {
			// Backfill legacy retained history before this insertion can prune it.
			const legacy = this.#db
				.prepare(
					"SELECT protocol_reason, failed_at, response_byte_length, response_entry_count FROM monitor_failures WHERE event_id = ? AND protocol_reason IS NOT NULL ORDER BY rowid DESC LIMIT 1",
				)
				.get(eventId) as {
				protocol_reason: string | null;
				failed_at: string;
				response_byte_length: number | null;
				response_entry_count: number | null;
			} | null;
			const provenance = legacy
				? parseProtocolFailureProvenance({
						reason: legacy.protocol_reason,
						failedAt: legacy.failed_at,
						responseByteLength: legacy.response_byte_length,
						responseEntryCount: legacy.response_entry_count,
					})
				: undefined;
			if (provenance !== undefined) this.#core.metaSet(monitorProtocolFailureKey(eventId), JSON.stringify(provenance));
		}
		this.#db
			.prepare(
				`DELETE FROM monitor_failures WHERE event_id = ? AND rowid NOT IN (SELECT rowid FROM monitor_failures WHERE event_id = ? ORDER BY rowid DESC LIMIT ${MONITOR_FAILURE_HISTORY_LIMIT})`,
			)
			.run(tx, eventId, eventId);
	}

	eventRecovery(eventId: string): MonitorEventRecovery | undefined {
		const event = this.#db
			.prepare("SELECT stage, updated_at, dispatch_attempts FROM monitor_events WHERE event_id = ?")
			.get(eventId) as { stage: string; updated_at: string; dispatch_attempts: number } | null;
		if (!event) return undefined;
		const rows = this.#db
			.prepare(
				"SELECT protocol_reason, failed_at, response_byte_length, response_entry_count FROM monitor_failures WHERE event_id = ? AND protocol_reason IS NOT NULL ORDER BY rowid ASC",
			)
			.all(eventId) as Array<{
			protocol_reason: string | null;
			failed_at: string;
			response_byte_length: number | null;
			response_entry_count: number | null;
		}>;
		const protocolFailures: MonitorProtocolFailureRecord[] = [];
		for (const row of rows) {
			if (
				!(PROTOCOL_FAILURE_REASONS as readonly string[]).includes(row.protocol_reason ?? "") ||
				!Number.isSafeInteger(row.response_byte_length) ||
				(row.response_byte_length ?? -1) < 0 ||
				(row.response_entry_count !== null &&
					(!Number.isSafeInteger(row.response_entry_count) ||
						row.response_entry_count < 0 ||
						row.response_entry_count > (row.response_byte_length ?? -1)))
			)
				continue;
			protocolFailures.push({
				reason: row.protocol_reason as ProtocolFailureReason,
				failedAt: row.failed_at,
				responseByteLength: row.response_byte_length as number,
				responseEntryCount: row.response_entry_count,
			});
		}
		const durable = this.protocolProvenance(eventId);
		if (
			durable !== undefined &&
			!protocolFailures.some(
				(record) =>
					record.reason === durable.reason &&
					record.failedAt === durable.failedAt &&
					record.responseByteLength === durable.responseByteLength &&
					record.responseEntryCount === durable.responseEntryCount,
			)
		)
			protocolFailures.push(durable);
		const first = protocolFailures[0];
		if (!first) return undefined;
		const deliveredAt = event.stage === "delivered" ? event.updated_at : null;
		const failedAtMs = Date.parse(first.failedAt);
		const deliveredAtMs = deliveredAt === null ? Number.NaN : Date.parse(deliveredAt);
		const latency = deliveredAtMs - failedAtMs;
		return {
			protocolFailures,
			firstFailedAt: first.failedAt,
			deliveredAt,
			recoveryLatencyMs:
				Number.isFinite(failedAtMs) && Number.isFinite(deliveredAtMs) && Number.isSafeInteger(latency) && latency >= 0
					? latency
					: null,
			dispatchAttempts: event.dispatch_attempts + 1,
		};
	}

	failures(eventIds: readonly string[]): Map<string, MonitorFailureRow> {
		const ids = [...new Set(eventIds)];
		const rows = new Map<string, MonitorFailureRow>();
		if (ids.length === 0) return rows;
		const matched = this.#db
			.prepare(
				`SELECT event_id, code, detail, failed_at, protocol_reason, response_byte_length, response_entry_count, session_id, op_ref
				 FROM (
					SELECT event_id, code, detail, failed_at, protocol_reason, response_byte_length, response_entry_count, session_id, op_ref,
						ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY rowid DESC) AS rn
					FROM monitor_failures
					WHERE event_id IN (SELECT value FROM json_each(?))
				 ) WHERE rn = 1`,
			)
			.all(JSON.stringify(ids)) as MonitorFailureRow[];
		for (const row of matched) rows.set(row.event_id, row);
		return rows;
	}

	slotClaimWithEvent(
		tx: WriteTx,
		row: {
			monitorId: string;
			slotAt: string;
			eventId: string;
			eventType: string;
			sessionOriginKey?: string;
			payloadJson: string;
			overlap?: "queue" | "skip";
		},
	): { admitted: false } | { admitted: true; skippedBy: string | undefined } {
		const claim = this.#db
			.prepare(
				"INSERT INTO monitor_slots (monitor_id, slot_at, event_id, created_at) VALUES (?, ?, ?, ?) ON CONFLICT(monitor_id, slot_at) DO NOTHING",
			)
			.run(tx, row.monitorId, row.slotAt, row.eventId, new Date().toISOString()).changes;
		if (claim === 0) return { admitted: false };
		// Fresh stores must remain pristine for broker initialization. Mark
		// their first slot here so restart won't grandfather a new retry.
		if (this.#core.metaGet("monitor_retry_budget_upgrade_v1") === undefined)
			this.#core.metaSet("monitor_retry_budget_upgrade_v1", "1");
		const skippedBy = this.eventCreate(tx, {
			eventId: row.eventId,
			monitorId: row.monitorId,
			eventType: row.eventType,
			sessionOriginKey: row.sessionOriginKey,
			payloadJson: row.payloadJson,
			firedAt: row.slotAt,
			...(row.overlap ? { overlap: row.overlap } : {}),
		});
		return { admitted: true, skippedBy };
	}

	setCreatedAt(tx: WriteTx, monitorId: string, createdAt: string): void {
		this.#db.prepare("UPDATE monitors SET created_at = ? WHERE monitor_id = ?").run(tx, createdAt, monitorId);
	}

	slotExists(monitorId: string, slotAt: string): boolean {
		const row = this.#db
			.prepare("SELECT COUNT(*) AS n FROM monitor_slots WHERE monitor_id = ? AND slot_at = ?")
			.get(monitorId, slotAt) as { n: number } | null;
		return (row?.n ?? 0) > 0;
	}

	/** Resolve the atomically linked slot governing this retry, never an inferred legacy claim. */
	scheduledRetrySlot(event: MonitorEventDbRow): string | undefined {
		if (this.#core.metaGet(`monitor_operator_retry:${event.event_id}`) !== undefined) return;
		// Only an atomic slot claim (schema 12+) proves scheduled provenance.
		// Unlinked legacy slots can be matched by payload and dispatch time from a
		// pre-v12 manual monitor.test event whose scheduled counterpart was pruned.
		return this.isScheduledSlot(event) ? event.fired_at : undefined;
	}

	slotCursor(monitorId: string): string | undefined {
		return (
			(
				this.#db.prepare("SELECT MAX(slot_at) AS slot_at FROM monitor_slots WHERE monitor_id = ?").get(monitorId) as {
					slot_at: string | null;
				} | null
			)?.slot_at ?? undefined
		);
	}

	sweep(tx: WriteTx, cutoffs: { historyCutoff: string; batch: number }): { events: number; slots: number } {
		const events = this.#db
			.prepare(
				`SELECT event_id, monitor_id FROM monitor_events WHERE ${TERMINAL_MONITOR_EVENT} AND updated_at < ? AND ${REPLAYABLE_MONITOR} ORDER BY updated_at LIMIT ?`,
			)
			.all(cutoffs.historyCutoff, cutoffs.batch) as Array<{ event_id: string; monitor_id: string }>;
		// Preserve success evidence even when retention runs before startup reconciliation.
		for (const id of new Set(events.map((event) => event.monitor_id))) this.reconcileCoverage(tx, id);
		for (const { event_id, monitor_id } of events) {
			deletePreAuthorEventProof(this.#core, monitor_id, event_id);
			this.#db.prepare("DELETE FROM authored_outputs WHERE event_id = ?").run(tx, event_id);
			this.#db.prepare("DELETE FROM monitor_failures WHERE event_id = ?").run(tx, event_id);
			this.#db.prepare("DELETE FROM monitor_first_attempt_bind_observations WHERE event_id = ?").run(tx, event_id);
			this.#db.prepare("DELETE FROM dispatch_leases WHERE event_id = ?").run(tx, event_id);
			this.#db.prepare("DELETE FROM monitor_events WHERE event_id = ?").run(tx, event_id);
			// A pointer outliving its event can never be recovered or matched again.
			this.#core.metaDelete(`monitor_authoring_turn:${event_id}`);
			this.#core.metaDelete(`monitor_legacy_shutdown_refund:${event_id}`);
			this.#core.metaDelete(`monitor_operator_retry:${event_id}`);
			this.#core.metaDelete(`monitor_bind_attempts:${event_id}`);
			this.#core.metaDelete(monitorEventSettlementKey(event_id));
			this.#core.metaDelete(monitorProtocolFailureKey(event_id));
		}
		const slots = this.#db
			.prepare(
				`DELETE FROM monitor_slots WHERE rowid IN (
					SELECT t.rowid FROM monitor_slots t WHERE t.slot_at < ?
					AND t.slot_at < (SELECT MAX(m.slot_at) FROM monitor_slots m WHERE m.monitor_id = t.monitor_id)
					AND NOT EXISTS (SELECT 1 FROM monitor_events e WHERE e.event_id = t.event_id)
					LIMIT ?)`,
			)
			.run(tx, cutoffs.historyCutoff, cutoffs.batch).changes;
		return { events: events.length, slots };
	}
}
