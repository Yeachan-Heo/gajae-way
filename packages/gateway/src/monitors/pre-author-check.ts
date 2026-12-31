import { createHash } from "node:crypto";
import { stripControlCharacters } from "@gajae-gateway/log";
import type { MonitorPreAuthorDiagnostic, MonitorPreAuthorObservation } from "@gajae-gateway/protocol";
import type { StoreCore } from "../store/core";
import { coverageEnabledKey } from "../store/monitor-coverage";
import type { ScriptRunDetail } from "./triggers/script";

export const PRE_AUTHOR_META_PREFIX = "monitor_pre_author:";
export const preAuthorStateKey = (monitorId: string): string => `${PRE_AUTHOR_META_PREFIX}${monitorId}`;

export const PRE_AUTHOR_PROOF_META_PREFIX = "monitor_pre_author_proof:";
export const preAuthorProofKey = (monitorId: string, eventId: string): string =>
	`${PRE_AUTHOR_PROOF_META_PREFIX}${monitorId}:${eventId}`;

const MAX_TOKEN_LENGTH = 256;
const MAX_REASON_LENGTH = 120;
const UNSAFE_DIAGNOSTIC_CHARS = /[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]/u;
const UNSAFE_LINE_SEPARATORS_GLOBAL = /[\p{Zl}\p{Zp}]/gu;
const UNSAFE_CONTROLS_AND_FORMAT_GLOBAL = /[\p{Cc}\p{Cf}]/gu;

export interface PreAuthorCheckState {
	/** Generation bumped whenever monitor spec changes invalidate prior processed revisions. */
	readonly epoch: number;
	readonly lastAdmittedSequence: number;
	readonly configFingerprint?: string;
	readonly processedSequence?: number;
	readonly processedRevision?: string;
	readonly processedEventId?: string;
	readonly processedAt?: string;
	readonly skippedTotal: number;
	readonly lastSkippedAt?: string;
	readonly lastObservation?: MonitorPreAuthorObservation;
}

export interface PreAuthorEventProof {
	readonly version: "json-v1";
	readonly monitorId: string;
	readonly eventType: string;
	readonly epoch: number;
	readonly sequence: number;
	readonly revision: string;
	readonly proofRef: string;
	readonly configFingerprint: string;
	/** Authoring-relevant monitor config fingerprint active when this event's authoring prompt was dispatched. */
	readonly dispatchedConfigFingerprint?: string;
	/** Authoring-relevant monitor config fingerprint verified when this event's authored output was persisted. */
	readonly authoredConfigFingerprint?: string;
}

export interface PreAuthorMonitorBinding {
	readonly configFingerprint: string;
	readonly eventType: string;
}

export interface PreAuthorConfigRow {
	readonly monitor_id: string;
	readonly trigger_json: string;
	readonly event_types_json: string;
	readonly channel_target_json: string | null;
	readonly instruction: string | null;
	readonly model_json: string | null;
	readonly service_tier: string | null;
	readonly procedure_files_json: string | null;
	readonly publication_json: string | null;
	readonly change_only_policy: number;
	readonly canonical_repository: string | null;
}

export type PreAuthorEvaluation =
	| {
			readonly kind: "unchanged";
			readonly nextState: PreAuthorCheckState;
			readonly revision: string;
			readonly proofRef: string;
	  }
	| {
			readonly kind: "admit";
			readonly outcome: "changed";
			readonly nextState: PreAuthorCheckState;
			readonly proof: PreAuthorEventProof;
			readonly payload: Record<string, unknown>;
	  }
	| {
			readonly kind: "admit";
			readonly outcome: "fallback";
			readonly nextState: PreAuthorCheckState;
			readonly payload: Record<string, unknown>;
	  };

const EMPTY_STATE: PreAuthorCheckState = {
	epoch: 0,
	lastAdmittedSequence: 0,
	skippedTotal: 0,
};

function canonicalJson(value: unknown): string {
	if (value === null || typeof value !== "object") return JSON.stringify(value);
	if (Array.isArray(value))
		return `[${value.map((item) => (item === undefined ? "null" : canonicalJson(item))).join(",")}]`;
	const record = value as Record<string, unknown>;
	const keys = Object.keys(record)
		.filter((key) => record[key] !== undefined)
		.sort();
	return `{${keys.map((key) => `${JSON.stringify(key)}:${canonicalJson(record[key])}`).join(",")}}`;
}

function parseJsonOrRaw(raw: string | null | undefined): unknown {
	if (raw === null || raw === undefined) return null;
	try {
		return JSON.parse(raw);
	} catch {
		return raw;
	}
}

function sanitizeBoundedText(value: unknown, maxLength: number): string | undefined {
	if (typeof value !== "string") return undefined;
	const cleaned = stripControlCharacters(value)
		.replace(UNSAFE_LINE_SEPARATORS_GLOBAL, " ")
		.replace(UNSAFE_CONTROLS_AND_FORMAT_GLOBAL, "")
		.replace(/\s+/g, " ")
		.trim();
	if (!cleaned || cleaned.length > maxLength) return undefined;
	return cleaned;
}

function sanitizeStrictToken(value: unknown): string | undefined {
	if (typeof value !== "string") return undefined;
	if (!value || value.length > MAX_TOKEN_LENGTH || value !== value.trim()) return undefined;
	if (stripControlCharacters(value) !== value || UNSAFE_DIAGNOSTIC_CHARS.test(value)) return undefined;
	return value;
}

function sanitizeObservation(raw: unknown): MonitorPreAuthorObservation | undefined {
	if (!raw || typeof raw !== "object" || Array.isArray(raw)) return undefined;
	const record = raw as Record<string, unknown>;
	if (typeof record.observedAt !== "string") return undefined;
	if (record.outcome !== "unchanged" && record.outcome !== "changed" && record.outcome !== "fallback") return undefined;
	const revision = sanitizeStrictToken(record.revision);
	const proofRef = sanitizeStrictToken(record.proofRef);
	const reason = sanitizeBoundedText(record.reason, MAX_REASON_LENGTH);
	return {
		observedAt: record.observedAt,
		outcome: record.outcome,
		...(revision !== undefined ? { revision } : {}),
		...(proofRef !== undefined ? { proofRef } : {}),
		...(reason !== undefined ? { reason } : {}),
	};
}

function sanitizeReason(value: unknown, fallback = "unknown"): string {
	return sanitizeBoundedText(value, MAX_REASON_LENGTH) ?? fallback;
}

/**
 * Computes a durable SHA-256 fingerprint of authoring-relevant monitor config.
 * Returns undefined when the monitor is not an eligible json-v1 script monitor.
 * Operational toggles (enabled, name, burstPolicy, overlap, contextRollTokens) are
 * intentionally excluded so pausing/resuming or renaming keeps the checkpoint valid.
 */
export function computePreAuthorConfigFingerprint(core: StoreCore, row: PreAuthorConfigRow): string | undefined {
	const trigger = parseJsonOrRaw(row.trigger_json);
	if (
		!trigger ||
		typeof trigger !== "object" ||
		Array.isArray(trigger) ||
		(trigger as { kind?: unknown }).kind !== "script" ||
		(trigger as { preAuthorCheck?: unknown }).preAuthorCheck !== "json-v1"
	)
		return undefined;
	if (core.metaGet(coverageEnabledKey(row.monitor_id)) === "true") return undefined;
	const canonical = canonicalJson({
		version: "json-v1",
		trigger,
		instruction: row.instruction ?? null,
		eventTypes: parseJsonOrRaw(row.event_types_json),
		procedureFiles: parseJsonOrRaw(row.procedure_files_json),
		publication: parseJsonOrRaw(row.publication_json),
		channelTarget: parseJsonOrRaw(row.channel_target_json),
		changeOnlyPolicy: Boolean(row.change_only_policy),
		canonicalRepository: row.canonical_repository ?? null,
		model: parseJsonOrRaw(row.model_json),
		serviceTier: row.service_tier ?? null,
		reportTo: parseJsonOrRaw(core.metaGet(`monitor_report_to:${row.monitor_id}`)),
		reportToProvenance: core.metaGet(`monitor_report_to_provenance:${row.monitor_id}`) ?? null,
	});
	return createHash("sha256").update(canonical).digest("hex");
}

export function resolvePreAuthorMonitorBinding(
	core: StoreCore,
	row: PreAuthorConfigRow,
): PreAuthorMonitorBinding | undefined {
	const configFingerprint = computePreAuthorConfigFingerprint(core, row);
	if (!configFingerprint) return undefined;
	const eventTypes = parseJsonOrRaw(row.event_types_json);
	const eventType = Array.isArray(eventTypes) ? sanitizeStrictToken(eventTypes[0]) : undefined;
	if (!eventType) return undefined;
	return { configFingerprint, eventType };
}

export function readPreAuthorState(core: StoreCore, monitorId: string): PreAuthorCheckState {
	const raw = core.metaGet(preAuthorStateKey(monitorId));
	if (!raw) return { ...EMPTY_STATE };
	try {
		const parsed = JSON.parse(raw) as Partial<PreAuthorCheckState> | null;
		if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return { ...EMPTY_STATE };
		const epoch =
			typeof parsed.epoch === "number" && Number.isSafeInteger(parsed.epoch) && parsed.epoch >= 0 ? parsed.epoch : 0;
		const lastAdmittedSequence =
			typeof parsed.lastAdmittedSequence === "number" &&
			Number.isSafeInteger(parsed.lastAdmittedSequence) &&
			parsed.lastAdmittedSequence >= 0
				? parsed.lastAdmittedSequence
				: 0;
		const skippedTotal =
			typeof parsed.skippedTotal === "number" && Number.isSafeInteger(parsed.skippedTotal) && parsed.skippedTotal >= 0
				? parsed.skippedTotal
				: 0;
		const configFingerprint = sanitizeStrictToken(parsed.configFingerprint);
		const processedSequence =
			typeof parsed.processedSequence === "number" &&
			Number.isSafeInteger(parsed.processedSequence) &&
			parsed.processedSequence >= 0
				? parsed.processedSequence
				: undefined;
		const processedRevision = sanitizeStrictToken(parsed.processedRevision);
		const processedEventId = typeof parsed.processedEventId === "string" ? parsed.processedEventId : undefined;
		const processedAt = typeof parsed.processedAt === "string" ? parsed.processedAt : undefined;
		const lastSkippedAt = typeof parsed.lastSkippedAt === "string" ? parsed.lastSkippedAt : undefined;
		const lastObservation = sanitizeObservation(parsed.lastObservation);
		return {
			epoch,
			lastAdmittedSequence,
			...(configFingerprint !== undefined ? { configFingerprint } : {}),
			...(processedSequence !== undefined ? { processedSequence } : {}),
			...(processedRevision !== undefined ? { processedRevision } : {}),
			...(processedEventId !== undefined ? { processedEventId } : {}),
			...(processedAt !== undefined ? { processedAt } : {}),
			skippedTotal,
			...(lastSkippedAt !== undefined ? { lastSkippedAt } : {}),
			...(lastObservation !== undefined ? { lastObservation } : {}),
		};
	} catch {
		return { ...EMPTY_STATE };
	}
}

export function savePreAuthorState(core: StoreCore, monitorId: string, state: PreAuthorCheckState): void {
	core.metaSet(preAuthorStateKey(monitorId), JSON.stringify(state));
}

export function savePreAuthorEventProof(core: StoreCore, eventId: string, proof: PreAuthorEventProof): void {
	core.metaSet(preAuthorProofKey(proof.monitorId, eventId), JSON.stringify(proof));
}

export function readPreAuthorEventProof(
	core: StoreCore,
	monitorId: string,
	eventId: string,
): PreAuthorEventProof | undefined {
	const raw = core.metaGet(preAuthorProofKey(monitorId, eventId));
	if (!raw) return undefined;
	try {
		const parsed = JSON.parse(raw) as Record<string, unknown> | null;
		if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return undefined;
		if (parsed.version !== "json-v1") return undefined;
		if (parsed.monitorId !== monitorId) return undefined;
		if (typeof parsed.epoch !== "number" || !Number.isSafeInteger(parsed.epoch) || parsed.epoch < 0) return undefined;
		if (typeof parsed.sequence !== "number" || !Number.isSafeInteger(parsed.sequence) || parsed.sequence <= 0)
			return undefined;
		const eventType = sanitizeStrictToken(parsed.eventType);
		const revision = sanitizeStrictToken(parsed.revision);
		const proofRef = sanitizeStrictToken(parsed.proofRef);
		const configFingerprint = sanitizeStrictToken(parsed.configFingerprint);
		if (!eventType || !revision || !proofRef || !configFingerprint) return undefined;
		const dispatchedConfigFingerprint =
			parsed.dispatchedConfigFingerprint === undefined
				? undefined
				: sanitizeStrictToken(parsed.dispatchedConfigFingerprint);
		if (parsed.dispatchedConfigFingerprint !== undefined && !dispatchedConfigFingerprint) return undefined;
		const authoredConfigFingerprint =
			parsed.authoredConfigFingerprint === undefined
				? undefined
				: sanitizeStrictToken(parsed.authoredConfigFingerprint);
		if (parsed.authoredConfigFingerprint !== undefined && !authoredConfigFingerprint) return undefined;
		return {
			version: "json-v1",
			monitorId,
			eventType,
			epoch: parsed.epoch,
			sequence: parsed.sequence,
			revision,
			proofRef,
			configFingerprint,
			...(dispatchedConfigFingerprint !== undefined ? { dispatchedConfigFingerprint } : {}),
			...(authoredConfigFingerprint !== undefined ? { authoredConfigFingerprint } : {}),
		};
	} catch {
		return undefined;
	}
}

export function deletePreAuthorEventProof(core: StoreCore, monitorId: string, eventId: string): void {
	core.metaDelete(preAuthorProofKey(monitorId, eventId));
}

/**
 * Binds the authoring-relevant monitor config fingerprint active when a prompt is
 * dispatched. If config already drifted from the admission proof (or across retries),
 * discard the proof immediately so the event fails open rather than advancing the checkpoint.
 */
export function recordPreAuthorDispatchProvenance(
	core: StoreCore,
	monitorId: string,
	eventId: string,
	dispatchConfigFingerprint: string | undefined,
): void {
	const proof = readPreAuthorEventProof(core, monitorId, eventId);
	if (!proof) return;
	const state = readPreAuthorState(core, monitorId);
	if (
		dispatchConfigFingerprint === undefined ||
		proof.epoch !== state.epoch ||
		proof.configFingerprint !== dispatchConfigFingerprint ||
		(proof.dispatchedConfigFingerprint !== undefined && proof.dispatchedConfigFingerprint !== dispatchConfigFingerprint)
	) {
		deletePreAuthorEventProof(core, monitorId, eventId);
		return;
	}
	savePreAuthorEventProof(core, eventId, {
		...proof,
		dispatchedConfigFingerprint: dispatchConfigFingerprint,
	});
}

/**
 * Records verified authoring-config provenance when head persists an authored output.
 * Requires matching admission and dispatch provenance so an event dispatched under
 * another config or without head dispatch provenance can never advance the checkpoint.
 */
export function recordPreAuthorAuthoredProvenance(
	core: StoreCore,
	monitorId: string,
	eventId: string,
	authoredConfigFingerprint: string | undefined,
	expectedDispatchFingerprint?: string,
): boolean {
	const proof = readPreAuthorEventProof(core, monitorId, eventId);
	if (!proof) return false;
	const state = readPreAuthorState(core, monitorId);
	if (
		authoredConfigFingerprint === undefined ||
		proof.epoch !== state.epoch ||
		proof.configFingerprint !== authoredConfigFingerprint ||
		proof.dispatchedConfigFingerprint !== authoredConfigFingerprint ||
		(expectedDispatchFingerprint !== undefined && expectedDispatchFingerprint !== authoredConfigFingerprint)
	) {
		deletePreAuthorEventProof(core, monitorId, eventId);
		return false;
	}
	savePreAuthorEventProof(core, eventId, {
		...proof,
		authoredConfigFingerprint,
	});
	return true;
}

export function clearPreAuthorEventProofs(core: StoreCore, monitorId: string): void {
	const prefix = `${PRE_AUTHOR_PROOF_META_PREFIX}${monitorId}:`;
	for (const key of core.metaKeysInRange(prefix, `${prefix}\uffff`)) core.metaDelete(key);
}

/**
 * Invalidates any processed revision after a monitor spec change so the next tick cannot
 * skip against an obsolete instruction, trigger, or publication contract.
 */
export function invalidatePreAuthorState(core: StoreCore, monitorId: string, configFingerprint?: string): void {
	const current = readPreAuthorState(core, monitorId);
	const next: PreAuthorCheckState = {
		epoch: current.epoch + 1,
		lastAdmittedSequence: 0,
		...(configFingerprint !== undefined ? { configFingerprint } : {}),
		skippedTotal: current.skippedTotal,
		...(current.lastSkippedAt ? { lastSkippedAt: current.lastSkippedAt } : {}),
		...(current.lastObservation ? { lastObservation: current.lastObservation } : {}),
	};
	savePreAuthorState(core, monitorId, next);
	clearPreAuthorEventProofs(core, monitorId);
}

export function toPreAuthorDiagnostic(state: PreAuthorCheckState): MonitorPreAuthorDiagnostic {
	return {
		...(state.processedRevision !== undefined ? { processedRevision: state.processedRevision } : {}),
		...(state.processedAt !== undefined ? { processedAt: state.processedAt } : {}),
		skippedTotal: state.skippedTotal,
		...(state.lastSkippedAt !== undefined ? { lastSkippedAt: state.lastSkippedAt } : {}),
		...(state.lastObservation !== undefined ? { lastObservation: state.lastObservation } : {}),
	};
}

export function evaluateScriptPreAuthorCheck(
	monitorId: string,
	eventType: string,
	configFingerprint: string,
	stdout: string,
	complete: boolean,
	detail: ScriptRunDetail,
	state: PreAuthorCheckState,
	hasUnresolvedBacklog: boolean,
	nowIso: string,
): PreAuthorEvaluation {
	const effectiveState: PreAuthorCheckState =
		state.configFingerprint === configFingerprint
			? state
			: state.configFingerprint === undefined &&
					state.processedRevision === undefined &&
					state.lastAdmittedSequence === 0
				? { ...state, configFingerprint }
				: {
						epoch: state.epoch + 1,
						lastAdmittedSequence: 0,
						configFingerprint,
						skippedTotal: state.skippedTotal,
						...(state.lastSkippedAt ? { lastSkippedAt: state.lastSkippedAt } : {}),
						...(state.lastObservation ? { lastObservation: state.lastObservation } : {}),
					};

	const fallback = (reason: string, extra?: { revision?: string; proofRef?: string }): PreAuthorEvaluation => {
		const observation: MonitorPreAuthorObservation = {
			observedAt: nowIso,
			outcome: "fallback",
			reason,
			...(extra?.revision ? { revision: extra.revision } : {}),
			...(extra?.proofRef ? { proofRef: extra.proofRef } : {}),
		};
		return {
			kind: "admit",
			outcome: "fallback",
			nextState: {
				...effectiveState,
				lastObservation: observation,
			},
			payload: {
				stdout,
				preAuthorCheck: {
					version: "json-v1",
					outcome: "fallback",
					reason,
					...(extra?.revision ? { revision: extra.revision } : {}),
					...(extra?.proofRef ? { proofRef: extra.proofRef } : {}),
				},
			},
		};
	};

	if (!complete) {
		const reason = detail.expired ? "script_timeout" : detail.truncated ? "script_truncated" : "script_exit_nonzero";
		return fallback(reason);
	}

	let parsed: unknown;
	try {
		parsed = JSON.parse(stdout.trim());
	} catch {
		return fallback("invalid_json");
	}
	if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return fallback("invalid_observation");

	const record = parsed as Record<string, unknown>;
	if (record.kind === "unknown") {
		return fallback(sanitizeReason(record.reason, "unknown"));
	}
	if (record.kind !== "complete") {
		return fallback("invalid_observation");
	}

	const revision = sanitizeStrictToken(record.revision);
	const proofRef = sanitizeStrictToken(record.proofRef);
	const validBooleans =
		typeof record.pendingDecision === "boolean" &&
		typeof record.dueFollowUp === "boolean" &&
		typeof record.timeDependent === "boolean" &&
		typeof record.coverageGap === "boolean";
	if (record.coverage !== "all-inputs" || !revision || !proofRef || !validBooleans) {
		return fallback("invalid_proof");
	}

	const blockerReason = record.pendingDecision
		? "pending_decision"
		: record.dueFollowUp
			? "due_follow_up"
			: record.timeDependent
				? "time_dependent"
				: record.coverageGap
					? "coverage_gap"
					: hasUnresolvedBacklog
						? "unresolved_backlog"
						: undefined;

	if (blockerReason) {
		return fallback(blockerReason, { revision, proofRef });
	}

	if (effectiveState.processedRevision !== undefined && effectiveState.processedRevision === revision) {
		const observation: MonitorPreAuthorObservation = {
			observedAt: nowIso,
			outcome: "unchanged",
			revision,
			proofRef,
		};
		return {
			kind: "unchanged",
			revision,
			proofRef,
			nextState: {
				...effectiveState,
				skippedTotal: effectiveState.skippedTotal + 1,
				lastSkippedAt: nowIso,
				lastObservation: observation,
			},
		};
	}

	const sequence = effectiveState.lastAdmittedSequence + 1;
	const proof: PreAuthorEventProof = {
		version: "json-v1",
		monitorId,
		eventType,
		epoch: effectiveState.epoch,
		sequence,
		revision,
		proofRef,
		configFingerprint,
	};
	const observation: MonitorPreAuthorObservation = {
		observedAt: nowIso,
		outcome: "changed",
		revision,
		proofRef,
	};
	return {
		kind: "admit",
		outcome: "changed",
		proof,
		nextState: {
			...effectiveState,
			lastAdmittedSequence: sequence,
			lastObservation: observation,
		},
		payload: {
			stdout,
			preAuthorCheck: {
				version: "json-v1",
				outcome: "changed",
				epoch: proof.epoch,
				sequence: proof.sequence,
				revision,
				proofRef,
			},
		},
	};
}

export function recordPreAuthorSettlement(
	core: StoreCore,
	monitorId: string,
	eventId: string,
	eventType: string,
	currentEventType: string | undefined,
	currentConfigFingerprint: string | undefined,
	nowIso: string,
	options: { readonly requireAuthoredProvenance?: boolean } = {},
): boolean {
	const proof = readPreAuthorEventProof(core, monitorId, eventId);
	deletePreAuthorEventProof(core, monitorId, eventId);
	if (!proof || currentConfigFingerprint === undefined || currentEventType === undefined) return false;
	const state = readPreAuthorState(core, monitorId);
	if (
		proof.monitorId !== monitorId ||
		proof.eventType !== eventType ||
		proof.eventType !== currentEventType ||
		proof.epoch !== state.epoch ||
		proof.configFingerprint !== currentConfigFingerprint
	)
		return false;
	if (proof.dispatchedConfigFingerprint !== undefined && proof.dispatchedConfigFingerprint !== currentConfigFingerprint)
		return false;
	if (proof.authoredConfigFingerprint !== undefined && proof.authoredConfigFingerprint !== currentConfigFingerprint)
		return false;
	if (
		options.requireAuthoredProvenance === true &&
		(proof.dispatchedConfigFingerprint !== currentConfigFingerprint ||
			proof.authoredConfigFingerprint !== currentConfigFingerprint)
	)
		return false;
	if (state.configFingerprint !== undefined && state.configFingerprint !== currentConfigFingerprint) return false;
	if (state.processedSequence !== undefined && proof.sequence < state.processedSequence) return false;
	savePreAuthorState(core, monitorId, {
		...state,
		configFingerprint: currentConfigFingerprint,
		processedSequence: proof.sequence,
		processedRevision: proof.revision,
		processedEventId: eventId,
		processedAt: nowIso,
	});
	return true;
}
