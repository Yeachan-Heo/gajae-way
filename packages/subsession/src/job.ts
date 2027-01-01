/**
 * Durable lane jobs.
 *
 * Contract (issue #10, measured on 2026-08-27): a prompt op is a bounded
 * conversational turn, while delegated work is minutes-to-hours with its own
 * progress and durable artifacts. Four lanes died at exactly 1800s while their
 * workers were still committing - one 51s before its op turned terminal, one
 * seven minutes after. The defect: the supervisor equated op lifetime with work
 * lifetime and assumed the final report would arrive in a reply body.
 *
 * This module therefore models the JOB as the durable unit:
 *   - job identity outlives every prompt op; each op is one attempt;
 *   - progress is read from the REPOSITORY FIRST (HEAD moves on the lane
 *     branch), op state second;
 *   - an op that ends while the job can continue is `attempt_ended`, not job
 *     failure;
 *   - evidence classification reuses issue #9's exact vocabulary:
 *     work_committed_report_lost | work_in_progress_uncommitted | no_work_produced
 *     (no synonyms);
 *   - continuation is ONE deterministic code path against the same live
 *     session, never ad-hoc operator branching;
 *   - unknown or corrupt durable state fails closed;
 *   - resume is progress-gated so restart cannot mint duplicate attempts.
 */

import { isAbsolute } from "node:path";
import { assertValidOpRef } from "./send";
import type { PromptStatusBody, SupervisorOpState } from "./status";
import { projectOpState } from "./status";

/**
 * The exact SupervisorOpState vocabulary, mirrored here so persisted attempt
 * end states are validated against it without importing the projection module
 * (which would create a cycle through send.ts).
 */
const SUPERVISOR_OP_STATES = new Set<SupervisorOpState>([
	"accepted",
	"running",
	"completed",
	"cancelled",
	"stopped_incomplete",
	"failed",
	"attempt_ended",
	"terminal_missing_receipt",
	"terminal_uncertain",
]);

export class LaneJobError extends Error {
	constructor(message: string) {
		super(message);
		this.name = "LaneJobError";
	}
}

/**
 * Wire/storage version of the persisted LaneJobRecord.
 *
 * Version 2 added the optional repository identity; version 3 added the
 * managed repository path. Versions 4, 5, and 6 are dev's meanings: v4 added
 * private hold receipts (#934), v5 added retained report receipts and
 * dispositions (#945) so v4 writers cannot silently drop them, and v6 added
 * the explicit unproven execution-end marker on dispositions so v5 writers
 * cannot silently drop it.
 *
 * Version 7 is #834's combined schema: it keeps dev v4/v5/v6 fields and adds
 * terminal-worktree reclamation and integration provenance (`integrationRef` /
 * `integrationUrl`). Records carrying those #834 fields are written as v7 so
 * dev v6 readers refuse them instead of normalizing and silently dropping the
 * landing-proof state. Dev v4/v5/v6 records remain readable and upgrade to v7
 * on parse; earlier records remain readable without newer fields.
 */
export const LANE_JOB_SCHEMA_VERSION = 7 as const;
const READABLE_LANE_JOB_SCHEMA_VERSIONS: readonly unknown[] = [1, 2, 3, 4, 5, 6, LANE_JOB_SCHEMA_VERSION];

/** Issue #9's exact evidence vocabulary. No synonyms. */
export type WorkEvidenceClass = "work_committed_report_lost" | "work_in_progress_uncommitted" | "no_work_produced";

/**
 * Job states (durable, outlive every op):
 *
 *  - running       an attempt is driving the job right now
 *  - attempt_ended the attempt's accounting closed but the session may still be
 *                  working/continuable; reconcile before continuing
 *  - awaiting_operator terminal_uncertainty holds for a human; automation must
 *                  neither resend nor recreate
 *  - awaiting_checks the attempt completed and the pushed branch's open PR has
 *                  checks to conclude; red re-steers (bounded), green is done,
 *                  timeout / PR closed / HEAD moved settle with that reason
 *  - stalled       continuations stopped producing HEAD moves; escalation only
 *  - done          the deliverable landed (e.g. merged / confirmed complete)
 *  - aborted       operator-cancelled; never auto-resumed
 */
export type LaneJobState =
	| "running"
	| "attempt_ended"
	| "awaiting_operator"
	| "awaiting_checks"
	| "stalled"
	| "done"
	| "disposed"
	| "aborted";

const LANE_JOB_STATES = new Set<LaneJobState>([
	"running",
	"attempt_ended",
	"awaiting_operator",
	"awaiting_checks",
	"stalled",
	"done",
	"disposed",
	"aborted",
]);

const SESSION_ID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

/** One prompt op driving the job. Attempts are append-only history. */
export type JobAttempt = {
	readonly opRef: string;
	readonly sessionId: string;
	readonly startedAt: string;
	/** Terminal time of the ATTEMPT, when known; the job may well continue. */
	readonly endedAt?: string;
	readonly endState?: SupervisorOpState;
	/** Exact failure envelope code when the attempt failed, e.g. prompt_deadline_exceeded. */
	readonly errorCode?: string;
};

export type JobCheckpoint = {
	readonly sha: string;
	readonly createdAt: string;
};

/** A lane's PR-checks cycle; persisted so retries and the deadline survive restarts. */
export type AwaitingChecks = {
	/** Null until the first successful GitHub lookup discovers an open PR. */
	readonly prNumber: number | null;
	/** The pushed HEAD the checks run against; any other HEAD ends the wait. */
	readonly headSha: string;
	/** When the current wait began; the timeout is measured from here. */
	readonly since: string;
	/** Re-steers already spent on red checks in this cycle. */
	readonly retries: number;
};

/** Private control event, not permission to resume or replay the lane. */
export type LaneHoldEvent = {
	readonly id: string;
	readonly sequence: number;
	readonly opRef: string | null;
	readonly at: string;
	readonly state: "awaiting_operator" | "stalled";
	readonly reason: string;
	readonly body: string;
	readonly owner:
		| { readonly kind: "persona"; readonly originKey: string }
		| { readonly kind: "lane"; readonly name: string; readonly rootOriginKey: string | null }
		| null;
	readonly execution: "unproven" | "ended" | "not_admitted";
	readonly observationActive: boolean;
	readonly nextAction: string;
	readonly routing: "admitted" | "no_target";
	readonly routingFailure?: "owner_missing" | "owner_unavailable" | "unauthorized_destination";
};

export type RetainedLaneReport = {
	readonly id: string;
	readonly opRef: string;
	readonly at: string;
	readonly body: string;
	readonly owner: LaneHoldEvent["owner"];
	readonly reason: "missing_parent" | "unavailable_root" | "unauthorized_destination";
	readonly state: "retained" | "admitted" | "resolved";
	/** Original private delivery route, preserved when runtime proof is unavailable on recovery. */
	readonly originRefJson?: string;
	readonly disposition?: {
		readonly key: string;
		readonly opRef: string;
		readonly actor: string;
		readonly reason: string;
		readonly evidence: string;
		readonly at: string;
		readonly priorState: "retained";
	};
};

/** Routing-failure reason for a private receipt retained outside hold history. */
export function retainedReportReason(
	owner: LaneHoldEvent["owner"],
	routingFailure?: LaneHoldEvent["routingFailure"],
): RetainedLaneReport["reason"] {
	if (owner === null) return "unauthorized_destination";
	if (routingFailure === "unauthorized_destination") return "unauthorized_destination";
	return owner.kind === "lane" && owner.rootOriginKey === null ? "unavailable_root" : "missing_parent";
}

/** A lane's completion-check cycle; persisted so the re-steer budget and an owed re-steer survive restarts. */
export type CompletionCheckState = {
	/** Re-steers already spent on failed completion checks in this cycle. */
	readonly retries: number;
	/**
	 * Written by the settlement that decided to re-steer and consumed on
	 * acceptance. A marker with no open attempt means that start never
	 * happened, so the lane still owes its parent a report.
	 */
	readonly pendingResteer?: {
		/** The attempt whose completion check failed. */
		readonly opRef: string;
		/** Bounded, sanitized re-steer prompt, retained only through dispatch. */
		readonly prompt?: string;
		readonly at: string;
	};
};

export type LaneJobRecord = {
	readonly disposition?: {
		readonly key: string;
		readonly opRef: string;
		readonly actor: string;
		readonly reason: string;
		readonly evidence: string;
		readonly at: string;
		readonly priorState: "awaiting_operator";
		/** Present only when a local operator disposed without proof that execution ended. */
		readonly executionEndUnproven?: true;
	};
	readonly schemaVersion: typeof LANE_JOB_SCHEMA_VERSION;
	/** Stable job identity: `lanejob-<laneSessionKey>`. Outlives every op. */
	readonly jobId: string;
	readonly createdAt: string;
	readonly updatedAt: string;
	readonly state: LaneJobState;
	readonly lane: {
		readonly branch: string;
		readonly worktreePath: string;
		/** Repository identity (absolute local path or Git URL) used for worktree creation and push target (issue #480). */
		readonly repository?: string;
		/** Gateway-owned bare clone used as the common Git directory for this lane. */
		readonly repositoryPath?: string;
	};
	/** Every runtime session this job has ever been driven through. */
	readonly sessions: readonly string[];
	readonly attempts: readonly JobAttempt[];
	/** Authoritative progress signal: each observed HEAD move on the lane branch. */
	readonly checkpoints: readonly JobCheckpoint[];
	/** Continuations that produced no new checkpoint, capped by maxStalledContinuations. */
	readonly stalledContinuations: number;
	/** Where the human-readable report was finally recovered from, once found. */
	readonly reportSource?: "transcript_body" | "commit_messages" | "diff_survey";
	readonly report?: string;
	/** Bounded escalation trail once work stalls or an operator hold trips. */
	readonly escalations: readonly string[];
	/** Bounded private intervention history; retained independently of worker prose. */
	readonly holdEvents?: readonly LaneHoldEvent[];
	/** Routing failures and terminal receipts are never pruned with hold history. */
	readonly retainedReports?: readonly RetainedLaneReport[];
	/**
	 * Admitted hold-report identities that may still be pending. Retained
	 * independently of the bounded holdEvents history so disposal can cancel
	 * notices whose sequence has fallen out of that window.
	 */
	readonly holdReportIds?: readonly string[];
	/**
	 * The lane's STARTING head at job creation. Context, not progress:
	 * checkpoints only ever record moves BEYOND this SHA.
	 */
	readonly baselineSha?: string;
	/** Set only after the lane worktree has been removed; prevents resume from recreating it. */
	readonly reclaimedAt?: string;
	/** Durable intent persisted immediately before worktree removal so a crash can finalize reclamation. */
	readonly reclaimIntentAt?: string;
	/** Exact terminal record state bound to {@link reclaimIntentAt}. */
	readonly reclaimIntentState?: LaneJobState;
	/** Exact record revision timestamp bound to {@link reclaimIntentAt}. */
	readonly reclaimIntentUpdatedAt?: string;
	/** Exact durable lane branch tip proven and authorized for removal with {@link reclaimIntentAt}. */
	readonly reclaimHeadSha?: string;
	/**
	 * Set immediately before recursive deletion of the quarantined worktree. Once
	 * set, crash recovery may finish an interrupted deletion by accepting only
	 * missing committed entries that match the exact expected tree; surviving
	 * entries must still match that tree and unexpected files still refuse.
	 */
	readonly reclaimDeletingAt?: string;
	/** The integration branch this lane's work lands on (recorded by work.start). */
	readonly integrationRef?: string;
	/** Trusted original fetch URL for the integration repository, without credentials. */
	readonly integrationUrl?: string;
	/** Queue operation that created this checkout before the first session bind. */
	readonly creationOpRef?: string;
	/**
	 * Present while the job is in a PR-checks cycle: always in `awaiting_checks`,
	 * and kept through a re-steered attempt so its retries carry over.
	 */
	readonly awaitingChecks?: AwaitingChecks;
	/** Exact HEAD whose green PR checks settled the job into `done`; reclamation requires proof before removing a different HEAD. */
	readonly doneHeadSha?: string;
	/** Present only between a failed completion check and the settlement that ends its cycle. */
	readonly completionCheck?: CompletionCheckState;
};

export type CreateLaneJobInput = {
	readonly jobId: string;
	readonly branch: string;
	readonly worktreePath: string;
	readonly sessionId?: string;
	/** The worktree HEAD at creation; the baseline progress is measured against. */
	readonly baselineSha?: string;
	/** The integration branch the worktree was created from; omitted for SHA/tag bases. */
	readonly integrationRef?: string;
	/** Trusted original fetch URL for the integration repository, without credentials. */
	readonly integrationUrl?: string;
	readonly creationOpRef?: string;
	/** Repository identity (absolute local path or Git URL) used for worktree creation and push target (issue #480). */
	readonly repository?: string;
	/** Gateway-owned bare clone path associated with this lane's repository identity. */
	readonly repositoryPath?: string;
	readonly now?: () => Date;
};

/**
 * Creates the initial record. Validation mirrors the parse side exactly, so a
 * record this function produces never fails {@link parseLaneJobRecord}.
 */
export function createLaneJobRecord(input: CreateLaneJobInput): LaneJobRecord {
	const jobId = assertJobId(input.jobId);
	if (!SLASH_SAFE_BRANCH.test(input.branch) || input.branch.length === 0) {
		throw new LaneJobError(`invalid lane branch "${input.branch}"`);
	}
	if (input.worktreePath.length === 0 || !isAbsolute(input.worktreePath)) {
		throw new LaneJobError(`invalid worktree path "${input.worktreePath}"`);
	}
	const at = (input.now ?? (() => new Date()))().toISOString();
	if (input.baselineSha !== undefined && !/^[0-9a-f]{40}$/.test(input.baselineSha)) {
		throw new LaneJobError(`baselineSha is not a full commit sha`);
	}
	if (input.integrationRef !== undefined) assertIntegrationRef(input.integrationRef);
	if (input.integrationUrl !== undefined) asString(input.integrationUrl);
	if (input.repository !== undefined && typeof input.repository !== "string") {
		throw new LaneJobError(`repository must be a string`);
	}
	if (
		input.repositoryPath !== undefined &&
		(typeof input.repositoryPath !== "string" || !isAbsolute(input.repositoryPath))
	) {
		throw new LaneJobError(`repositoryPath must be an absolute path`);
	}
	return Object.freeze({
		schemaVersion: LANE_JOB_SCHEMA_VERSION,
		jobId,
		createdAt: at,
		updatedAt: at,
		state: "running",
		lane: Object.freeze({
			branch: input.branch,
			worktreePath: input.worktreePath,
			...(input.repository !== undefined ? { repository: input.repository } : {}),
			...(input.repositoryPath !== undefined ? { repositoryPath: input.repositoryPath } : {}),
		}),
		sessions: input.sessionId ? Object.freeze([assertSessionIdShape(input.sessionId)]) : Object.freeze([]),
		attempts: Object.freeze([]),
		checkpoints: Object.freeze([]),
		stalledContinuations: 0,
		...(input.baselineSha !== undefined ? { baselineSha: input.baselineSha } : {}),
		...(input.integrationRef !== undefined ? { integrationRef: input.integrationRef } : {}),
		...(input.integrationUrl !== undefined ? { integrationUrl: input.integrationUrl } : {}),
		...(input.creationOpRef !== undefined ? { creationOpRef: input.creationOpRef } : {}),
		escalations: Object.freeze([]),
	});
}

function assertJobId(jobId: string): string {
	if (!/^lanejob-[a-z0-9-]{1,128}$/.test(jobId)) {
		throw new LaneJobError(`invalid jobId "${jobId}"`);
	}
	return jobId;
}

function assertSessionIdShape(sessionId: string): string {
	if (!SESSION_ID_PATTERN.test(sessionId)) {
		throw new LaneJobError(`sessionId "${sessionId}" is not a runtime session id`);
	}
	return sessionId;
}

const SLASH_SAFE_BRANCH = /^[A-Za-z0-9._/-]+$/;
/**
 * A git ref we will pass to `git fetch` verbatim. It accepts valid Git branch
 * names (including `+` and other ordinary ref characters), while rejecting
 * option-like, traversal, wildcard, and control shapes: the ref must never
 * become a git flag, a glob, or escape its namespace.
 */
export function isValidIntegrationRef(value: string): boolean {
	if (typeof value !== "string" || value.length === 0 || value.length > 200) return false;
	if (value === "@" || value.startsWith("-") || value.startsWith("/") || value.endsWith("/")) return false;
	for (let index = 0; index < value.length; index++) {
		const code = value.charCodeAt(index);
		if (code <= 0x20 || code === 0x7f) return false;
	}
	if (/[~^:?*[\\]/.test(value)) return false;
	if (value.includes("..") || value.includes("@{") || value.includes("//")) return false;
	for (const part of value.split("/")) {
		if (part.length === 0 || part.startsWith(".") || part.endsWith(".") || part.endsWith(".lock")) return false;
	}
	return true;
}

function assertIntegrationRef(value: string): string {
	if (!isValidIntegrationRef(value)) throw new LaneJobError(`integrationRef is not a valid ref name`);
	return value;
}

/**
 * Parses persisted JSON fail-closed.
 *
 * Unknown schema versions are a migration boundary this build does not own
 * (migration-safe = refuse rather than guess); any structural violation -
 * wrong types, non-session-id entries, unsorted checkpoints, duplicated
 * op-refs - throws instead of being coerced. Callers treat the file as
 * operator-controlled state: recover by hand or via migration code, never by
 * silently resetting it.
 */
export function parseLaneJobRecord(raw: string): LaneJobRecord {
	let value: unknown;
	try {
		value = JSON.parse(raw);
	} catch (error) {
		throw new LaneJobError(
			`lane job state is corrupt (unparseable JSON): ${error instanceof Error ? error.message : String(error)}`,
		);
	}
	if (typeof value !== "object" || value === null) {
		throw new LaneJobError("lane job state must be a JSON object");
	}
	const record = value as Record<string, unknown>;
	if (!READABLE_LANE_JOB_SCHEMA_VERSIONS.includes(record.schemaVersion)) {
		throw new LaneJobError(
			`unknown lane job schemaVersion ${JSON.stringify(record.schemaVersion)}; refusing to guess across versions`,
		);
	}
	assertJobId(asString(record.jobId));
	assertRequiredTimestamp(record.createdAt, "createdAt");
	const updatedAt = assertRequiredTimestamp(record.updatedAt, "updatedAt");
	if (!LANE_JOB_STATES.has(record.state as LaneJobState)) {
		throw new LaneJobError(`unknown lane job state ${JSON.stringify(record.state)}`);
	}
	const lane = record.lane;
	if (typeof lane !== "object" || lane === null) {
		throw new LaneJobError("lane block missing");
	}
	const laneObj = lane as Record<string, unknown>;
	if (typeof laneObj.branch !== "string" || !SLASH_SAFE_BRANCH.test(laneObj.branch) || laneObj.branch.length === 0) {
		throw new LaneJobError(`invalid lane branch ${JSON.stringify(laneObj.branch)}`);
	}
	if (typeof laneObj.worktreePath !== "string" || !isAbsolute(laneObj.worktreePath)) {
		throw new LaneJobError("lane worktreePath must be an absolute path");
	}
	if (laneObj.repository !== undefined && typeof laneObj.repository !== "string") {
		throw new LaneJobError("lane repository must be a string when present");
	}
	if (
		laneObj.repositoryPath !== undefined &&
		(typeof laneObj.repositoryPath !== "string" || !isAbsolute(laneObj.repositoryPath))
	) {
		throw new LaneJobError("lane repositoryPath must be an absolute path when present");
	}
	const sessions = parseSessions(record.sessions);
	const attempts = parseAttempts(record.attempts);
	let disposition: LaneJobRecord["disposition"];
	if (record.disposition !== undefined) {
		if (record.state !== "disposed" || typeof record.disposition !== "object" || record.disposition === null)
			throw new LaneJobError("invalid disposition");
		const value = record.disposition as Record<string, unknown>;
		for (const key of ["key", "opRef", "actor", "reason", "evidence"])
			if (typeof value[key] !== "string" || !(value[key] as string).trim())
				throw new LaneJobError(`invalid disposition ${key}`);
		if (value.priorState !== "awaiting_operator" || value.opRef !== attempts.at(-1)?.opRef || !attempts.at(-1)?.endedAt)
			throw new LaneJobError("disposition attempt mismatch");
		if (
			value.executionEndUnproven !== undefined &&
			(value.executionEndUnproven !== true || value.actor !== "local-operator")
		)
			throw new LaneJobError("invalid disposition executionEndUnproven");
		disposition = Object.freeze({
			key: value.key as string,
			opRef: value.opRef as string,
			actor: value.actor as string,
			reason: value.reason as string,
			evidence: value.evidence as string,
			at: assertRequiredTimestamp(value.at, "disposition.at"),
			priorState: "awaiting_operator",
			...(value.executionEndUnproven === true ? { executionEndUnproven: true as const } : {}),
		});
	}
	if (record.state === "disposed" && !disposition) throw new LaneJobError("disposed job requires disposition");
	const checkpoints = parseCheckpoints(record.checkpoints);
	const stalledContinuations = parseCounter(record.stalledContinuations, "stalledContinuations");
	const escalations = parseEscalations(record.escalations);
	const awaitingChecks = record.awaitingChecks === undefined ? undefined : parseAwaitingChecks(record.awaitingChecks);
	const doneHeadSha =
		record.doneHeadSha === undefined ? undefined : assertFullSha(asString(record.doneHeadSha), "doneHeadSha");
	if (doneHeadSha !== undefined && record.state !== "done") throw new LaneJobError("doneHeadSha requires a done job");
	const reclaimedAt =
		record.reclaimedAt === undefined ? undefined : assertRequiredTimestamp(record.reclaimedAt, "reclaimedAt");
	const reclaimIntentAt =
		record.reclaimIntentAt === undefined
			? undefined
			: assertRequiredTimestamp(record.reclaimIntentAt, "reclaimIntentAt");
	const reclaimIntentState =
		record.reclaimIntentState === undefined
			? undefined
			: LANE_JOB_STATES.has(record.reclaimIntentState as LaneJobState)
				? (record.reclaimIntentState as LaneJobState)
				: (() => {
						throw new LaneJobError(`unknown reclaimIntentState ${JSON.stringify(record.reclaimIntentState)}`);
					})();
	const reclaimIntentUpdatedAt =
		record.reclaimIntentUpdatedAt === undefined
			? undefined
			: assertRequiredTimestamp(record.reclaimIntentUpdatedAt, "reclaimIntentUpdatedAt");
	const reclaimHeadSha =
		record.reclaimHeadSha === undefined ? undefined : assertFullSha(asString(record.reclaimHeadSha), "reclaimHeadSha");
	const reclaimDeletingAt =
		record.reclaimDeletingAt === undefined
			? undefined
			: assertRequiredTimestamp(record.reclaimDeletingAt, "reclaimDeletingAt");
	if (
		reclaimDeletingAt !== undefined &&
		(reclaimIntentAt === undefined ||
			reclaimIntentState === undefined ||
			reclaimIntentUpdatedAt === undefined ||
			reclaimHeadSha === undefined)
	)
		throw new LaneJobError("reclaimDeletingAt requires a complete reclaim intent");
	const integrationRef =
		record.integrationRef === undefined ? undefined : assertIntegrationRef(asString(record.integrationRef));
	const integrationUrl = record.integrationUrl === undefined ? undefined : asString(record.integrationUrl);
	if (record.state === "awaiting_checks" && awaitingChecks === undefined) {
		throw new LaneJobError("awaiting_checks job is missing its awaitingChecks block");
	}
	if (
		reclaimedAt !== undefined &&
		((record.state !== "done" && record.state !== "attempt_ended") ||
			attempts.some((attempt) => attempt.endedAt === undefined))
	)
		throw new LaneJobError("reclaimed lane must be a settled done or attempt_ended job");
	const completionCheck =
		record.completionCheck === undefined ? undefined : parseCompletionCheck(record.completionCheck);

	return Object.freeze({
		schemaVersion: LANE_JOB_SCHEMA_VERSION,
		jobId: record.jobId as string,
		createdAt: record.createdAt as string,
		updatedAt,
		state: record.state as LaneJobState,
		lane: Object.freeze({
			branch: laneObj.branch as string,
			worktreePath: laneObj.worktreePath as string,
			...(laneObj.repository === undefined ? {} : { repository: laneObj.repository as string }),
			...(laneObj.repositoryPath === undefined ? {} : { repositoryPath: laneObj.repositoryPath as string }),
		}),
		sessions,
		attempts,
		checkpoints,
		...(disposition ? { disposition } : {}),
		stalledContinuations,
		...(record.reportSource === undefined ? {} : { reportSource: asReportSource(record.reportSource) }),
		...(record.report === undefined ? {} : { report: asString(record.report) }),
		...(record.creationOpRef === undefined ? {} : { creationOpRef: asString(record.creationOpRef) }),
		...(record.baselineSha === undefined
			? {}
			: { baselineSha: assertFullSha(asString(record.baselineSha), "baselineSha") }),
		...(reclaimedAt === undefined ? {} : { reclaimedAt }),
		...(reclaimIntentAt === undefined ? {} : { reclaimIntentAt }),
		...(reclaimIntentState === undefined ? {} : { reclaimIntentState }),
		...(reclaimIntentUpdatedAt === undefined ? {} : { reclaimIntentUpdatedAt }),
		...(reclaimHeadSha === undefined ? {} : { reclaimHeadSha }),
		...(reclaimDeletingAt === undefined ? {} : { reclaimDeletingAt }),
		escalations,
		...(integrationRef === undefined ? {} : { integrationRef }),
		...(integrationUrl === undefined ? {} : { integrationUrl }),
		...(record.holdEvents === undefined ? {} : { holdEvents: parseHoldEvents(record.holdEvents) }),
		...(record.retainedReports === undefined ? {} : { retainedReports: parseRetainedReports(record.retainedReports) }),
		...(record.holdReportIds === undefined ? {} : { holdReportIds: parseHoldReportIds(record.holdReportIds) }),
		...(awaitingChecks === undefined ? {} : { awaitingChecks }),
		...(doneHeadSha === undefined ? {} : { doneHeadSha }),
		...(completionCheck === undefined ? {} : { completionCheck }),
	});
}

function parseCompletionCheck(value: unknown): CompletionCheckState {
	if (typeof value !== "object" || value === null) {
		throw new LaneJobError("completionCheck must be an object");
	}
	const block = value as Record<string, unknown>;
	const retries = parseCounter(block.retries, "completionCheck.retries");
	if (block.pendingResteer === undefined) return Object.freeze({ retries });
	if (typeof block.pendingResteer !== "object" || block.pendingResteer === null) {
		throw new LaneJobError("completionCheck.pendingResteer must be an object");
	}
	const pending = block.pendingResteer as Record<string, unknown>;
	assertValidOpRef(asString(pending.opRef));
	return Object.freeze({
		retries,
		pendingResteer: Object.freeze({
			opRef: pending.opRef as string,
			...(pending.prompt === undefined ? {} : { prompt: asString(pending.prompt) }),
			at: assertRequiredTimestamp(pending.at, "completionCheck.pendingResteer.at"),
		}),
	});
}

function parseRetainedReports(value: unknown): readonly RetainedLaneReport[] {
	if (!Array.isArray(value)) throw new LaneJobError("invalid retained reports");
	const ids = new Set<string>();
	return Object.freeze(
		value.map((entry): RetainedLaneReport => {
			if (!entry || typeof entry !== "object") throw new LaneJobError("invalid retained report");
			const report = entry as RetainedLaneReport;
			if (
				!/^lane-report-[0-9a-f]{64}$/.test(asString(report.id)) ||
				ids.has(report.id) ||
				Buffer.byteLength(asString(report.body), "utf8") > 2048 ||
				!["missing_parent", "unavailable_root", "unauthorized_destination"].includes(report.reason) ||
				!["retained", "admitted", "resolved"].includes(report.state)
			)
				throw new LaneJobError("invalid retained report");
			ids.add(report.id);
			assertValidOpRef(asString(report.opRef));
			assertRequiredTimestamp(report.at, "retained report at");
			const owner = report.owner;
			if (owner !== null) {
				if (!owner || !["persona", "lane"].includes(owner.kind)) throw new LaneJobError("invalid report owner");
				if (owner.kind === "persona") asString(owner.originKey);
				else {
					asString(owner.name);
					if (owner.rootOriginKey !== null) asString(owner.rootOriginKey);
				}
			}
			const d = report.disposition;
			const originRefJson = report.originRefJson === undefined ? undefined : asString(report.originRefJson);
			if (originRefJson !== undefined && (originRefJson.length === 0 || originRefJson.length > 4096))
				throw new LaneJobError("invalid retained report route");
			if ((report.state === "retained") !== (d === undefined)) throw new LaneJobError("invalid report disposition");
			if (d) {
				for (const text of [d.key, d.actor, d.reason, d.evidence])
					if (!asString(text).trim() || text.length > 2048) throw new LaneJobError("invalid report disposition");
				if (d.opRef !== report.opRef || d.priorState !== "retained")
					throw new LaneJobError("invalid report disposition");
				assertRequiredTimestamp(d.at, "report disposition at");
			}
			return Object.freeze({
				id: report.id,
				opRef: report.opRef,
				at: report.at,
				body: report.body,
				owner: owner === null ? null : Object.freeze({ ...owner }),
				reason: report.reason,
				state: report.state,
				...(originRefJson === undefined ? {} : { originRefJson }),
				...(d ? { disposition: Object.freeze({ ...d }) } : {}),
			});
		}),
	);
}

function parseAwaitingChecks(value: unknown): AwaitingChecks {
	if (typeof value !== "object" || value === null) {
		throw new LaneJobError("awaitingChecks must be an object");
	}
	const block = value as Record<string, unknown>;
	const prNumber = block.prNumber === null ? null : parseCounter(block.prNumber, "awaitingChecks.prNumber");
	if (prNumber === 0) throw new LaneJobError("awaitingChecks.prNumber must be positive");
	return Object.freeze({
		prNumber,
		headSha: assertFullSha(asString(block.headSha), "awaitingChecks.headSha"),
		since: assertRequiredTimestamp(block.since, "awaitingChecks.since"),
		retries: parseCounter(block.retries, "awaitingChecks.retries"),
	});
}

function assertFullSha(value: string, field: string): string {
	if (!/^[0-9a-f]{40}$/.test(value)) {
		throw new LaneJobError(`${field} is not a full commit sha`);
	}
	return value;
}

function asString(value: unknown): string {
	if (typeof value !== "string") {
		throw new LaneJobError(`expected a string field, got ${JSON.stringify(value)}`);
	}
	return value;
}

function assertRequiredTimestamp(value: unknown, field: string): string {
	if (typeof value !== "string" || Number.isNaN(Date.parse(value))) {
		throw new LaneJobError(`${field} must be an ISO timestamp`);
	}
	return value;
}

function parseSessions(value: unknown): readonly string[] {
	// Required field: absent arrays are a schema violation, not an empty history.
	if (!Array.isArray(value)) {
		throw new LaneJobError("sessions must be an array of runtime session ids");
	}
	return Object.freeze(value.map((entry) => assertSessionIdShape(asString(entry))));
}

function parseAttempts(value: unknown): readonly JobAttempt[] {
	if (!Array.isArray(value)) {
		throw new LaneJobError("attempts must be an array");
	}
	const seenOpRefs = new Set<string>();
	return Object.freeze(
		value.map((entry, index): JobAttempt => {
			if (typeof entry !== "object" || entry === null) {
				throw new LaneJobError("each attempt must be an object");
			}
			const attempt = entry as Record<string, unknown>;
			assertValidOpRef(asString(attempt.opRef));
			assertSessionIdShape(asString(attempt.sessionId));
			assertRequiredTimestamp(attempt.startedAt, "attempt.startedAt");
			if (seenOpRefs.has(attempt.opRef as string)) {
				throw new LaneJobError(`duplicate attempt opRef ${JSON.stringify(attempt.opRef)}`);
			}
			seenOpRefs.add(attempt.opRef as string);
			const rest: Partial<JobAttempt> = {};
			const hasEndedAt = attempt.endedAt !== undefined;
			const hasEndState = attempt.endState !== undefined;
			// endedAt and endState are a pair: one without the other is corrupt.
			if (hasEndedAt !== hasEndState) {
				throw new LaneJobError(`attempt ${String(attempt.opRef)} must carry endedAt and endState together`);
			}
			if (hasEndedAt) {
				assertRequiredTimestamp(attempt.endedAt, "attempt.endedAt");
				(rest as Record<string, unknown>).endedAt = attempt.endedAt;
			}
			if (attempt.errorCode !== undefined) {
				(rest as Record<string, unknown>).errorCode = asString(attempt.errorCode);
			}
			if (hasEndState) {
				if (typeof attempt.endState !== "string" || !SUPERVISOR_OP_STATES.has(attempt.endState as never)) {
					throw new LaneJobError(`unknown attempt endState ${JSON.stringify(attempt.endState)}`);
				}
				(rest as Record<string, unknown>).endState = attempt.endState;
			}
			// The one-open-attempt invariant is a parse-time fact too: an open
			// attempt may only be the LAST entry of the history.
			if (!hasEndedAt && index !== value.length - 1) {
				throw new LaneJobError(`attempt ${String(attempt.opRef)} is open but not the last attempt`);
			}
			return Object.freeze({
				opRef: attempt.opRef as string,
				sessionId: attempt.sessionId as string,
				startedAt: attempt.startedAt as string,
				...rest,
			} as JobAttempt);
		}),
	);
}

function parseCheckpoints(value: unknown): readonly JobCheckpoint[] {
	// Required: a v1 record without a checkpoints array is not the same state
	// and must not be silently normalized into one.
	if (!Array.isArray(value)) {
		throw new LaneJobError("checkpoints must be an array");
	}
	let previous: string | undefined;
	return Object.freeze(
		value.map((entry, index): JobCheckpoint => {
			if (typeof entry !== "object" || entry === null) {
				throw new LaneJobError("each checkpoint must be an object");
			}
			const checkpoint = entry as Record<string, unknown>;
			const sha = asString(checkpoint.sha);
			if (!/^[0-9a-f]{40}$/.test(sha)) {
				throw new LaneJobError(`checkpoint ${index} sha is not a full commit sha`);
			}
			const createdAt = assertRequiredTimestamp(checkpoint.createdAt, "checkpoint.createdAt");
			if (sha === previous) {
				throw new LaneJobError(`checkpoint ${index} repeats the previous sha`);
			}
			// Git SHAs carry no chronological lexical order (rebases move HEAD
			// "backwards" all the time), so only consecutive duplicates are invalid.
			previous = sha;
			return Object.freeze({ sha, createdAt });
		}),
	);
}

function parseCounter(value: unknown, field: string): number {
	if (typeof value !== "number" || !Number.isInteger(value) || value < 0) {
		throw new LaneJobError(`${field} must be a non-negative integer`);
	}
	return value;
}

function parseEscalations(value: unknown): readonly string[] {
	if (!Array.isArray(value)) {
		throw new LaneJobError("escalations must be an array of strings");
	}
	return Object.freeze(value.map((entry) => asString(entry)));
}

function parseHoldReportIds(value: unknown): readonly string[] {
	if (!Array.isArray(value)) throw new LaneJobError("holdReportIds must be an array");
	const seen = new Set<string>();
	const ids = value.map((entry): string => {
		const id = asString(entry);
		if (!/^lane-report-[0-9a-f]{64}$/.test(id)) throw new LaneJobError("invalid hold report id");
		if (seen.has(id)) throw new LaneJobError("duplicate hold report id");
		seen.add(id);
		return id;
	});
	return Object.freeze(ids);
}

function parseHoldEvents(value: unknown): readonly LaneHoldEvent[] {
	if (!Array.isArray(value) || value.length > 32) throw new LaneJobError("invalid holdEvents");
	let previous = 0;
	return Object.freeze(
		value.map((entry): LaneHoldEvent => {
			if (typeof entry !== "object" || entry === null) throw new LaneJobError("invalid hold event");
			const event = entry as LaneHoldEvent;
			const sequence = parseCounter(event.sequence, "holdEvents.sequence");
			if (!Number.isSafeInteger(sequence) || sequence <= previous)
				throw new LaneJobError("hold event sequence must increase");
			previous = sequence;
			if (
				!/^lane-report-[0-9a-f]{64}$/.test(asString(event.id)) ||
				Buffer.byteLength(asString(event.body), "utf8") > 2048
			)
				throw new LaneJobError("invalid hold event identity or body");
			if (event.opRef !== null) assertValidOpRef(asString(event.opRef));
			if (
				!["awaiting_operator", "stalled"].includes(event.state) ||
				!["unproven", "ended", "not_admitted"].includes(event.execution) ||
				typeof event.observationActive !== "boolean" ||
				!["admitted", "no_target"].includes(event.routing) ||
				(event.routing === "no_target"
					? !["owner_missing", "owner_unavailable", "unauthorized_destination"].includes(event.routingFailure ?? "")
					: event.routingFailure !== undefined)
			)
				throw new LaneJobError("invalid hold event disposition");
			const owner = event.owner;
			if (owner !== null && (!owner || (owner.kind !== "persona" && owner.kind !== "lane")))
				throw new LaneJobError("invalid hold owner");
			if (
				(owner === null && event.routingFailure !== "owner_missing") ||
				(owner !== null && event.routingFailure === "owner_missing")
			)
				throw new LaneJobError("hold event routing must match its owner");
			return Object.freeze({
				id: asString(event.id),
				sequence,
				opRef: event.opRef === null ? null : asString(event.opRef),
				at: assertRequiredTimestamp(event.at, "holdEvents.at"),
				state: event.state,
				reason: asString(event.reason),
				body: asString(event.body),
				owner:
					owner === null
						? null
						: owner.kind === "persona"
							? Object.freeze({ kind: "persona" as const, originKey: asString(owner.originKey) })
							: Object.freeze({
									kind: "lane" as const,
									name: asString(owner.name),
									rootOriginKey: owner.rootOriginKey === null ? null : asString(owner.rootOriginKey),
								}),
				execution: event.execution,
				observationActive: event.observationActive,
				nextAction: asString(event.nextAction),
				routing: event.routing,
				...(event.routingFailure === undefined ? {} : { routingFailure: event.routingFailure }),
			});
		}),
	);
}

function asReportSource(value: unknown): NonNullable<LaneJobRecord["reportSource"]> {
	if (value !== "transcript_body" && value !== "commit_messages" && value !== "diff_survey") {
		throw new LaneJobError(`unknown reportSource ${JSON.stringify(value)}`);
	}
	return value;
}

/** Repository facts injected by the caller, gathered BEFORE reading op state. */
export type RepositoryFacts = {
	/** Current full SHA of the lane branch head, from `git rev-parse`. */
	readonly headSha?: string | undefined;
	/** Checkpoints recorded at last reconciliation. */
	readonly knownCheckpoints?: readonly JobCheckpoint[];
	/**
	 * The lane's STARTING head (job creation time). HEAD moves are measured
	 * against it when no checkpoint exists yet, so the pre-existing commit is
	 * never mistaken for worker progress.
	 */
	readonly baselineSha?: string | undefined;
	/** Worker-modified tracked files in the worktree (`git status --porcelain`). */
	readonly dirtyFiles: number;
	/** When the repository snapshot was taken (checkpoint timestamps derive from it). */
	readonly observedAt: string;
};

/** True when these repository facts show forward motion past the baseline/checkpoints. */
export function hasNewCommit(facts: RepositoryFacts): boolean {
	const known = facts.knownCheckpoints ?? [];
	const reference = known.at(-1)?.sha ?? facts.baselineSha ?? "";
	if (!facts.headSha || !/^[0-9a-f]{40}$/.test(facts.headSha)) {
		return false;
	}
	// With no baseline and no checkpoints there is nothing to compare against:
	// unknown, not progress.
	if (reference === "") {
		return false;
	}
	return facts.headSha !== reference;
}

export type AttemptOutcomeInput = {
	readonly status: PromptStatusBody;
};

/**
 * Projects ONE attempt's terminal transition onto the job's next state.
 *
 * The key distinction #10 demands: `failed + prompt_deadline_exceeded` on a
 * live-capable session is an ATTEMPT ending (resumable), never the job dying.
 * Uncertain projections (`terminal_uncertain`, `terminal_missing_receipt`)
 * hold the job for an operator instead of being papered over.
 */
export function projectAttemptOutcome(input: AttemptOutcomeInput): { readonly state: LaneJobState } {
	const projected = projectOpState(input.status);
	if (projected === "failed" || projected === "terminal_uncertain" || projected === "terminal_missing_receipt") {
		return { state: "awaiting_operator" };
	}
	return { state: "attempt_ended" };
}

/**
 * Classifies work-vs-report using #9's exact classes, repository first.
 *
 * evidence precedence given repo facts + the attempt's op projection:
 *  - commits exist -> `work_committed_report_lost` regardless of what the op body said;
 *  - no commits but a dirty tree -> `work_in_progress_uncommitted`;
 *  - neither -> `no_work_produced`.
 */
export function classifyWorkEvidence(facts: RepositoryFacts): WorkEvidenceClass {
	const committed = hasNewCommit(facts) || (facts.knownCheckpoints?.length ?? 0) > 0;
	if (committed) {
		return "work_committed_report_lost";
	}
	if (facts.dirtyFiles > 0) {
		return "work_in_progress_uncommitted";
	}
	return "no_work_produced";
}

export type ContinuationPlan =
	| {
			readonly action: "observe" | "continue_same_session" | "resume_session" | "recreate_session";
			readonly reason: string;
			readonly opRefPolicy: "fresh_op_ref_required";
	  }
	| {
			readonly action: "hold_for_operator";
			readonly reason: string;
	  };

export type PlanContinuationInput = {
	readonly record: LaneJobRecord;
	readonly repository: RepositoryFacts;
	readonly latestAttempt: {
		readonly endState?: SupervisorOpState | undefined;
	} | null;
	readonly session: {
		readonly live: boolean;
		readonly deleted: boolean;
		readonly locatorMatches: boolean;
		readonly ambiguous?: boolean;
		readonly duplicateOwner?: boolean;
	};
	readonly workComplete: boolean;
};

/**
 * Bound on consecutive continuations that produced no new checkpoint. Past it
 * the job goes to `hold_for_operator` (bounded escalation) instead of looping.
 */
export const MAX_STALLED_CONTINUATIONS = 3;

/** Classification of how a reconciliation ended, for state transitions. */
export type ReconciliationClass = "progressed" | "stalled" | "held";

export type TransitionInput = {
	readonly record: LaneJobRecord;
	/** Repository facts gathered BEFORE op state; HEAD vs record.checkpoints decides progress. */
	readonly repository: RepositoryFacts;
	readonly classification: ReconciliationClass;
};

/**
 * The single reducer that applies one reconciliation to a record.
 *
 * Progress-gated continuation lives here, so no caller can mint unbounded
 * attempts: stalled continuations accumulate only when the branch head has not
 * moved, and hitting {@link MAX_STALLED_CONTINUATIONS} trips a hold.
 */
export function applyReconciliation(input: TransitionInput): LaneJobRecord {
	const at = input.repository.observedAt;
	const known = input.record.checkpoints;
	const facts = {
		...input.repository,
		knownCheckpoints: known,
		...(input.record.baselineSha === undefined ? {} : { baselineSha: input.record.baselineSha }),
	};
	const progressed = hasNewCommit(facts);
	const checkpoints = progressed
		? Object.freeze([...known, Object.freeze({ sha: facts.headSha as string, createdAt: at })])
		: known;

	const stalledContinuations =
		input.classification === "stalled" && !progressed
			? Math.min(input.record.stalledContinuations + 1, MAX_STALLED_CONTINUATIONS)
			: 0;

	// Hitting the bound TRANSITIONS the job: the sticky hold then requires an
	// explicit operator resume before any further attempt, in production too.
	const budgetExhausted = stalledContinuations >= MAX_STALLED_CONTINUATIONS;
	const state: LaneJobState =
		budgetExhausted && input.record.state !== "done" && input.record.state !== "aborted"
			? "stalled"
			: input.record.state;
	const escalations =
		budgetExhausted && input.record.state !== "stalled"
			? Object.freeze([
					...input.record.escalations,
					`${at} operator hold: continuation budget exhausted (${MAX_STALLED_CONTINUATIONS} continuations without a HEAD move)`,
				])
			: input.record.escalations;

	return Object.freeze({
		...input.record,
		checkpoints,
		stalledContinuations,
		state,
		escalations,
		updatedAt: at,
	});
}

/**
 * Appends one attempt as the job's single open attempt.
 *
 * At most ONE attempt may lack `endedAt`: a second open op-ref against the
 * same lane is exactly how a restart mints duplicate work. Any attempt that
 * opens is the one a pending completion-check re-steer was waiting for.
 */
export function appendAttempt(record: LaneJobRecord, attempt: JobAttempt): LaneJobRecord {
	if (record.attempts.some((existing) => existing.opRef === attempt.opRef)) {
		throw new LaneJobError(`attempt ${attempt.opRef} already exists on ${record.jobId}; refusing a duplicate`);
	}
	const open = record.attempts.find((existing) => existing.endedAt === undefined);
	if (open && attempt.endedAt === undefined) {
		throw new LaneJobError(
			`attempt ${open.opRef} is still open on ${record.jobId}; close it before appending ${attempt.opRef}`,
		);
	}
	// The deletion marker is bound to its intent, so it cannot be reset piecemeal:
	// clearing the intent alone would persist a record that no longer parses. A
	// lane caught mid-deletion must be reclaimed or explicitly repaired as a whole.
	if (record.reclaimDeletingAt !== undefined) {
		throw new LaneJobError(
			`lane ${record.jobId} entered worktree deletion at ${record.reclaimDeletingAt}; reclamation must settle before an attempt can open`,
		);
	}
	const {
		reclaimIntentAt: _reclaimIntentAt,
		reclaimIntentState: _reclaimIntentState,
		reclaimIntentUpdatedAt: _reclaimIntentUpdatedAt,
		reclaimHeadSha: _reclaimHeadSha,
		...rest
	} = record;
	return Object.freeze({
		...rest,
		sessions: record.sessions.includes(attempt.sessionId)
			? record.sessions
			: Object.freeze([...record.sessions, attempt.sessionId]),
		attempts: Object.freeze([...record.attempts, Object.freeze({ ...attempt })]),
		state: record.state === "done" || record.state === "aborted" ? record.state : "running",
		updatedAt: attempt.startedAt,
	});
}

export type AcknowledgeHoldInput = {
	readonly record: LaneJobRecord;
	/** Why the hold is being released; lands in the escalation trail. */
	readonly note: string;
	readonly at: string;
};

/**
 * Explicitly releases a sticky hold (`stalled` / `awaiting_operator`).
 *
 * Release is an AUDITED operator decision, never a side effect: the hold
 * reason lands in the escalation trail, the stalled budget resets, and the
 * job returns to the continuable `attempt_ended` state. `done`/`aborted`
 * jobs and records without a hold are returned unchanged.
 */
export function acknowledgeHold(input: AcknowledgeHoldInput): LaneJobRecord {
	if (input.record.state !== "stalled" && input.record.state !== "awaiting_operator") {
		return input.record;
	}
	return Object.freeze({
		...input.record,
		state: "attempt_ended",
		stalledContinuations: input.record.state === "stalled" ? 0 : input.record.stalledContinuations,
		escalations: Object.freeze([
			...input.record.escalations,
			`${input.at} operator resume acknowledged: hold cleared (${input.note})`,
		]),
		updatedAt: input.at,
	});
}

export type CloseAttemptInput = {
	readonly record: LaneJobRecord;
	readonly opRef: string;
	readonly endState: SupervisorOpState;
	readonly errorCode?: string;
	readonly endedAt: string;
};

/**
 * Closes one attempt on the job.
 *
 * A deadline/lease kill (`endState === attempt_ended`) is recorded as exactly
 * that - the ATTEMPT's terminal transition - while the job itself moves to
 * `attempt_ended`, i.e. continuable, not failed. `terminal_uncertain` /
 * `terminal_missing_receipt` force the job into `awaiting_operator`.
 */
export function closeAttempt(input: CloseAttemptInput): LaneJobRecord {
	const index = input.record.attempts.findIndex((attempt) => attempt.opRef === input.opRef);
	if (index < 0) {
		throw new LaneJobError(`attempt ${input.opRef} does not exist on ${input.record.jobId}`);
	}
	const prior = input.record.attempts[index];
	if (prior.endedAt !== undefined) {
		throw new LaneJobError(`attempt ${input.opRef} was already closed at ${prior.endedAt}`);
	}
	const updatedAttempt = Object.freeze({
		...prior,
		endedAt: input.endedAt,
		endState: input.endState,
		...(input.errorCode !== undefined ? { errorCode: input.errorCode } : {}),
	});
	const attempts = Object.freeze(input.record.attempts.map((attempt, at) => (at === index ? updatedAttempt : attempt)));
	const held =
		input.endState === "failed" ||
		input.endState === "terminal_uncertain" ||
		input.endState === "terminal_missing_receipt";
	const state: LaneJobState = held ? "awaiting_operator" : "attempt_ended";
	return Object.freeze({
		...input.record,
		attempts,
		state,
		escalations: held
			? Object.freeze([
					...input.record.escalations,
					`${input.endedAt} operator hold: attempt ${input.opRef} ended ${input.endState}`,
				])
			: input.record.escalations,
		updatedAt: input.endedAt,
	});
}

export type AwaitingChecksInput = {
	readonly record: LaneJobRecord;
	readonly at: string;
	readonly prNumber: number | null;
	/** The pushed HEAD the PR checks run against. */
	readonly headSha: string;
};

/**
 * Parks a completed attempt in awaiting_checks while the lane's open PR has
 * checks to conclude. Only an attempt_ended record transitions; any other
 * record is returned unchanged. Retries already spent in this checks cycle
 * carry over, so a re-steered attempt cannot reset the bound.
 */
export function transitionToAwaitingChecks(input: AwaitingChecksInput): LaneJobRecord {
	if (input.record.state === "awaiting_checks") {
		const cycle = input.record.awaitingChecks;
		if (!cycle || cycle.prNumber !== null || input.prNumber === null) return input.record;
		return Object.freeze({
			...input.record,
			awaitingChecks: Object.freeze({ ...cycle, prNumber: input.prNumber }),
			updatedAt: input.at,
		});
	}
	if (input.record.state !== "attempt_ended") {
		return input.record;
	}
	return Object.freeze({
		...input.record,
		state: "awaiting_checks",
		awaitingChecks: Object.freeze({
			prNumber: input.prNumber,
			headSha: assertFullSha(input.headSha, "awaitingChecks.headSha"),
			since: input.record.awaitingChecks?.since ?? input.at,
			retries: input.record.awaitingChecks?.retries ?? 0,
		}),
		updatedAt: input.at,
	});
}

/** Counts one re-steer on the checks cycle; the cycle survives into the started attempt. */
export function recordChecksRetry(record: LaneJobRecord, at: string): LaneJobRecord {
	if (!record.awaitingChecks) {
		throw new LaneJobError(`${record.jobId} has no awaiting checks cycle`);
	}
	return Object.freeze({
		...record,
		awaitingChecks: Object.freeze({ ...record.awaitingChecks, retries: record.awaitingChecks.retries + 1 }),
		updatedAt: at,
	});
}

/** Ends the checks cycle without touching the job state. */
export function clearAwaitingChecks(record: LaneJobRecord): LaneJobRecord {
	if (record.awaitingChecks === undefined) return record;
	const { awaitingChecks: _, ...rest } = record;
	return Object.freeze(rest);
}

/** Counts one completion-check re-steer and records that the next attempt is still owed. */
export function recordCompletionResteer(record: LaneJobRecord, at: string, opRef: string): LaneJobRecord {
	return Object.freeze({
		...record,
		completionCheck: Object.freeze({
			retries: (record.completionCheck?.retries ?? 0) + 1,
			pendingResteer: Object.freeze({ opRef, at }),
		}),
		updatedAt: at,
	});
}

/** Ends the completion-check cycle without touching the job state. */
export function clearCompletionCheck(record: LaneJobRecord): LaneJobRecord {
	if (record.completionCheck === undefined) return record;
	const { completionCheck: _, ...rest } = record;
	return Object.freeze(rest);
}

/**
 * Gives up on a re-steer that never opened: its cycle and any checks cycle end,
 * and the job stays continuable with the reason on the escalation trail.
 */
export function abandonCompletionResteer(record: LaneJobRecord, at: string): LaneJobRecord {
	const pending = record.completionCheck?.pendingResteer;
	if (!pending) {
		throw new LaneJobError(`${record.jobId} has no pending completion-check re-steer`);
	}
	return Object.freeze({
		...clearAwaitingChecks(clearCompletionCheck(record)),
		escalations: Object.freeze([
			...record.escalations,
			`${at} completion check re-steer failed: no attempt followed ${pending.opRef}`,
		]),
		updatedAt: at,
	});
}

/**
 * How a checks cycle ends: `passed` (green), `failed` (red with the re-steer
 * budget spent; automation gave up, so the job holds for an operator), or
 * `ended` (the wait itself ended: timeout, PR closed, HEAD moved; continuable).
 */
export type ChecksSettlement =
	| { readonly kind: "passed" }
	| { readonly kind: "failed" | "ended"; readonly reason: string };

/** Settles an awaiting_checks job and closes its checks cycle. */
export function settleAwaitingChecks(record: LaneJobRecord, at: string, outcome: ChecksSettlement): LaneJobRecord {
	if (record.state !== "awaiting_checks") {
		throw new LaneJobError(`${record.jobId} is not awaiting checks`);
	}
	const doneHeadSha = record.awaitingChecks?.headSha;
	const rest = clearAwaitingChecks(record);
	if (outcome.kind === "passed")
		return Object.freeze({
			...rest,
			state: "done",
			...(doneHeadSha === undefined ? {} : { doneHeadSha }),
			updatedAt: at,
		});
	return Object.freeze({
		...rest,
		state: outcome.kind === "failed" ? "awaiting_operator" : "attempt_ended",
		updatedAt: at,
		escalations: Object.freeze([...record.escalations, `${at} awaiting_checks ${outcome.kind}: ${outcome.reason}`]),
	});
}

export function planContinuation(input: PlanContinuationInput): ContinuationPlan {
	if (input.record.state === "aborted") {
		return { action: "hold_for_operator", reason: "the job was aborted by an operator; never auto-resumed" };
	}
	if (input.record.state === "done") {
		return { action: "hold_for_operator", reason: "job is done: run retirement/handoff, do not continue" };
	}
	if (input.record.state === "awaiting_checks") {
		return {
			action: "hold_for_operator",
			reason: "checks are still pending; wait for the checks cycle to settle before continuing",
		};
	}
	if (input.record.state === "awaiting_operator") {
		return {
			action: "hold_for_operator",
			reason: "genuine terminal uncertainty keeps its operator hold; the job model does not override it",
		};
	}
	if (input.session.ambiguous || !input.session.locatorMatches || input.session.duplicateOwner) {
		return {
			action: "hold_for_operator",
			reason: "session authority is not verifiable; failing closed to an operator hold",
		};
	}

	const stalledOut =
		input.record.stalledContinuations >= MAX_STALLED_CONTINUATIONS &&
		!hasNewCommit({
			...input.repository,
			knownCheckpoints: input.record.checkpoints,
			baselineSha: input.record.baselineSha,
		});
	if (stalledOut) {
		return {
			action: "hold_for_operator",
			reason: `continuation budget exhausted: ${input.record.stalledContinuations} consecutive continuations produced no HEAD move`,
		};
	}

	if (input.workComplete) {
		return { action: "hold_for_operator", reason: "work is complete: run the retirement sequence" };
	}

	const sessionUsable = input.session.live && !input.session.deleted;

	if (sessionUsable) {
		// An attempt is active while it has no recorded end: that is the stored
		// truth, not a synthesized projection. Observing it is what keeps a
		// restart from minting a second open op-ref against the same session.
		const openAttempt =
			input.latestAttempt ?? (input.record.attempts.length > 0 ? input.record.attempts.at(-1) : undefined);
		const isActiveTurn = openAttempt !== undefined && openAttempt.endState === undefined;
		if (isActiveTurn) {
			return {
				action: "observe",
				reason: "an active turn drives the job: observe, never auto-send a second prompt",
				opRefPolicy: "fresh_op_ref_required",
			};
		}
		return {
			action: "continue_same_session",
			reason: "one deterministic path: same live session, fresh op-ref continuation",
			opRefPolicy: "fresh_op_ref_required",
		};
	}

	if (input.session.deleted) {
		return { action: "hold_for_operator", reason: "session deleted; recreation needs operator sign-off" };
	}

	// Non-live session: an OPEN attempt against a dead session is an inconsistent
	// snapshot (re-read before acting); a closed attempt resumes through the broker.
	const lastAttempt =
		input.latestAttempt ?? (input.record.attempts.length > 0 ? input.record.attempts.at(-1) : undefined);
	if (lastAttempt === undefined || lastAttempt.endState !== undefined) {
		return {
			action: "resume_session",
			reason: "saved non-live session whose last attempt ended: broker session.resume",
			opRefPolicy: "fresh_op_ref_required",
		};
	}
	return { action: "hold_for_operator", reason: "inconsistent snapshot: re-read inspect -> status -> inspect" };
}
