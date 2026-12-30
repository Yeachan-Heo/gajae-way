import { stripControlCharacters } from "@gajae-gateway/log";
import type { MonitorPreAuthorDiagnostic, MonitorPreAuthorObservation } from "@gajae-gateway/protocol";
import type { StoreCore } from "../store/core";
import type { ScriptRunDetail } from "./triggers/script";

export const PRE_AUTHOR_META_PREFIX = "monitor_pre_author:";
export const preAuthorStateKey = (monitorId: string): string => `${PRE_AUTHOR_META_PREFIX}${monitorId}`;

const MAX_TOKEN_LENGTH = 256;
const MAX_REASON_LENGTH = 120;

export interface PreAuthorCheckState {
	/** Generation bumped whenever monitor spec changes invalidate prior processed revisions. */
	readonly epoch: number;
	readonly lastAdmittedSequence: number;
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
	readonly epoch: number;
	readonly sequence: number;
	readonly revision: string;
	readonly proofRef: string;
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
			readonly outcome: "changed" | "fallback";
			readonly nextState: PreAuthorCheckState;
			readonly payload: Record<string, unknown>;
	  };

const EMPTY_STATE: PreAuthorCheckState = {
	epoch: 0,
	lastAdmittedSequence: 0,
	skippedTotal: 0,
};

function sanitizeBoundedText(value: unknown, maxLength: number): string | undefined {
	if (typeof value !== "string") return undefined;
	const cleaned = stripControlCharacters(value).replace(/\s+/g, " ").trim();
	if (!cleaned || cleaned.length > maxLength) return undefined;
	return cleaned;
}

function sanitizeStrictToken(value: unknown): string | undefined {
	if (typeof value !== "string") return undefined;
	if (!value || value.length > MAX_TOKEN_LENGTH || value !== value.trim()) return undefined;
	if (stripControlCharacters(value) !== value) return undefined;
	return value;
}

function sanitizeReason(value: unknown, fallback = "unknown"): string {
	return sanitizeBoundedText(value, MAX_REASON_LENGTH) ?? fallback;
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
		const lastObservation =
			parsed.lastObservation && typeof parsed.lastObservation === "object" ? parsed.lastObservation : undefined;
		return {
			epoch,
			lastAdmittedSequence,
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

/**
 * Invalidates any processed revision after a monitor spec change so the next tick cannot
 * skip against an obsolete instruction, trigger, or publication contract.
 */
export function invalidatePreAuthorState(core: StoreCore, monitorId: string): void {
	const current = readPreAuthorState(core, monitorId);
	const next: PreAuthorCheckState = {
		epoch: current.epoch + 1,
		lastAdmittedSequence: 0,
		skippedTotal: current.skippedTotal,
		...(current.lastSkippedAt ? { lastSkippedAt: current.lastSkippedAt } : {}),
		...(current.lastObservation ? { lastObservation: current.lastObservation } : {}),
	};
	savePreAuthorState(core, monitorId, next);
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
	stdout: string,
	complete: boolean,
	detail: ScriptRunDetail,
	state: PreAuthorCheckState,
	hasUnresolvedBacklog: boolean,
	nowIso: string,
): PreAuthorEvaluation {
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
				...state,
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

	if (!blockerReason && state.processedRevision !== undefined && state.processedRevision === revision) {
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
				...state,
				skippedTotal: state.skippedTotal + 1,
				lastSkippedAt: nowIso,
				lastObservation: observation,
			},
		};
	}

	const sequence = state.lastAdmittedSequence + 1;
	const proof: PreAuthorEventProof = {
		version: "json-v1",
		epoch: state.epoch,
		sequence,
		revision,
		proofRef,
	};
	const outcome = blockerReason ? "fallback" : "changed";
	const observation: MonitorPreAuthorObservation = {
		observedAt: nowIso,
		outcome,
		revision,
		proofRef,
		...(blockerReason ? { reason: blockerReason } : {}),
	};
	return {
		kind: "admit",
		outcome,
		nextState: {
			...state,
			lastAdmittedSequence: sequence,
			lastObservation: observation,
		},
		payload: {
			stdout,
			preAuthorCheck: {
				...proof,
				outcome,
				...(blockerReason ? { reason: blockerReason } : {}),
			},
		},
	};
}

export function extractPreAuthorEventProof(payloadJson: string): PreAuthorEventProof | undefined {
	let parsed: unknown;
	try {
		parsed = JSON.parse(payloadJson);
	} catch {
		return undefined;
	}
	if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return undefined;
	const check = (parsed as { preAuthorCheck?: unknown }).preAuthorCheck;
	if (!check || typeof check !== "object" || Array.isArray(check)) return undefined;
	const record = check as Record<string, unknown>;
	if (record.version !== "json-v1") return undefined;
	if (typeof record.epoch !== "number" || !Number.isSafeInteger(record.epoch) || record.epoch < 0) return undefined;
	if (typeof record.sequence !== "number" || !Number.isSafeInteger(record.sequence) || record.sequence <= 0)
		return undefined;
	const revision = sanitizeStrictToken(record.revision);
	const proofRef = sanitizeStrictToken(record.proofRef);
	if (!revision || !proofRef) return undefined;
	return {
		version: "json-v1",
		epoch: record.epoch,
		sequence: record.sequence,
		revision,
		proofRef,
	};
}

export function recordPreAuthorSettlement(
	core: StoreCore,
	monitorId: string,
	eventId: string,
	payloadJson: string,
	nowIso: string,
): boolean {
	const proof = extractPreAuthorEventProof(payloadJson);
	if (!proof) return false;
	const state = readPreAuthorState(core, monitorId);
	if (proof.epoch !== state.epoch) return false;
	if (state.processedSequence !== undefined && proof.sequence < state.processedSequence) return false;
	savePreAuthorState(core, monitorId, {
		...state,
		processedSequence: proof.sequence,
		processedRevision: proof.revision,
		processedEventId: eventId,
		processedAt: nowIso,
	});
	return true;
}
