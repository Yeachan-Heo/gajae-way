import { createHash, randomUUID } from "node:crypto";
import { realpathSync } from "node:fs";
import { readdir, readFile, readlink, stat } from "node:fs/promises";
import { resolve, sep } from "node:path";
import {
	containsSilenceToken,
	isShutupToken,
	isSilenceToken,
	isSilentOutput,
	markdownCodeRanges,
	type PromptImage,
	parseFileReply,
	splitBreakParts,
} from "@gajae-gateway/protocol";
import {
	assertControlAllowed,
	assertValidOpRef,
	type BrokerSession,
	CLIENT_REF_CONFLICT_CODE,
	type CliResult,
	type CliRunner,
	type ControllerOptions,
	envelopeErrorCode,
	fetchOpState,
	GjcCliError,
	inspectSession,
	isTerminalStatus,
	type LastAssistantResult,
	OpRefError,
	OpRefRejectedError,
	type PromptOutcomeBody,
	type PromptStatusBody,
	parseEnvelope,
	parseStatusReport,
	projectOpState,
	type SendReceipt,
	type StatusReport,
	TranscriptIncompleteError,
} from "@gajae-gateway/subsession";
import { DEFAULT_SESSIONS_BUSY_STALL_MS, type GjcModelSelection, type GjcServiceTier } from "../config";
import { installLaneGuard } from "../guard/gh-guard";
import { BrokerAuthorityError, type Store } from "../store";
import {
	BROKER_PROMPT_BUSY_REFUSAL,
	type BrokerAuthority,
	type BrokerOperationKind,
	type BrokerOperationRecord,
	isBrokerPromptBusyRefusal,
} from "../store/groups/bindings";
import { GjcCliUnavailableError, GjcCommandQueueTimeoutError, isBrokerUnavailable, isCliQueueTimeout } from "./broker";
import {
	type FailedTransportCause,
	type FailedTurnEvidence,
	type FailedTurnEvidenceInput,
	locateSavedTranscript,
	readFailedTurnEvidence,
} from "./failed-turn-evidence";
import { gjcMaySupportSessionExitReceipts, isSessionGoneCode } from "./gjc-contract";
import {
	MAX_SNAPSHOT_BYTES,
	OBSERVER_SNAPSHOT_TIMEOUT_MS,
	type ObserverSnapshot,
	parseObserverSnapshot,
} from "./observer-snapshot";
import { isRebindableCode, sanitizeDiagnostic } from "./rebind";
import {
	parseSessionCgroupRecord,
	SessionCgroupManager,
	type SessionContainmentStatus,
	sessionCgroupIdentity,
	sessionCgroupMetaKey,
	sessionContainmentStatus,
} from "./session-cgroup";
import { SESSION_PRINCIPAL_ENV, sessionPrincipalToken } from "./session-principal";
import { currentSweep, inSweep, SWEEP_READ_TIMEOUT_MS, sweepControl, sweepHandOn } from "./sweep-limiter";
import {
	isRelayTransportFailure,
	isUnwrittenRelayRequest,
	RelayClosedError,
	type RelayResponse,
	type TailAttachInput,
	TailCapacityError,
	type TailHandle,
	type TailRunner,
} from "./tail-runner";

const THINKING_LEVELS = new Set(["off", "minimal", "low", "medium", "high", "xhigh", "max"]);

type RequestObservation = <T>(work: () => Promise<T>, mode?: "dispatch") => Promise<T>;
const observeWithoutDeadline: RequestObservation = (work) => work();

export class PromptSubmissionDeadlineExpiredError extends GjcCliError {
	constructor(runtime = "gjc sdk") {
		super(`${runtime} turn.prompt submission deadline expired`, 0, "", {
			code: "submission_deadline_expired",
			refused: true,
		});
		this.name = "PromptSubmissionDeadlineExpiredError";
	}
}

/** `anthropic/claude-opus-5-5:xhigh` → model id + thinking level; a string without a known level suffix is returned whole. */
export function splitThinkingSuffix(selection: string): { readonly model: string; readonly thinking?: string } {
	const at = selection.lastIndexOf(":");
	if (at <= 0) return { model: selection };
	const level = selection.slice(at + 1);
	if (!THINKING_LEVELS.has(level)) return { model: selection };
	return { model: selection.slice(0, at), thinking: level };
}

/**
 * Generic broker-backed session surface. Callers own prompt composition,
 * operation-reference selection, and recovery policy; this port only binds,
 * sends, observes, and reads terminal output through the SDK CLI.
 */
export type TerminateHostOutcome =
	| { readonly outcome: "terminated"; readonly pid: number }
	/** SIGTERM/SIGKILL was accepted, but the inspected process identity remains live or unverifiable. */
	| { readonly outcome: "terminating"; readonly pid: number }
	/** Positive process evidence that the host is gone; broker session absence alone is `refused`. */
	| { readonly outcome: "already_gone" }
	| { readonly outcome: "not_a_host"; readonly pid: number; readonly command: string }
	| { readonly outcome: "refused"; readonly reason: string };

/** Failure code of a turn a person stopped. It is an outcome they asked for, never a fault to retry or report. */
export const TURN_STOPPED_CODE = "turn_stopped";

/**
 * - `stopped`: the turn's process is gone.
 * - `stopping`: it was signalled but its exit is not confirmed yet.
 * - `not_running`: the operation is unknown or already ended; nothing was signalled.
 */
export type StopTurnOutcome = "stopped" | "stopping" | "not_running";

/**
 * What the session host is doing, as `gjc sdk session inspect` reports it:
 * `state` ("idle", or whatever the host is busy with) since `at` (epoch ms).
 */
export interface SessionActivity {
	readonly state: string;
	readonly at: number;
}

/** Raw broker liveness; `activity` is present only when inspect reported a well-formed one. */
export interface SessionLiveness {
	readonly live: boolean | undefined;
	readonly disowned: boolean;
	readonly activity?: SessionActivity;
	/** The broker still holds the saved session but marks it deleted. Only forwarded for an exclusive row. */
	readonly deleted?: boolean;
	/** The broker's canonical `locator.cwd`. */
	readonly workspace?: string;
	/** The (last) host process identity; a closed session keeps its dead host's. */
	readonly hostIncarnation?: string;
	/**
	 * A dead inspect row that is not exclusive to this session proves nothing:
	 * retirement ignores it and cold-create readiness keeps polling it.
	 */
	readonly unprovenDead?: true;
}

/** Durable broker proof that one exact session host incarnation ended. */
export type SessionExitReceiptReason =
	| "host_unregistered"
	| "process_exited"
	| "detached_idle"
	| "session_closed"
	| "session_deleted";

export interface SessionExitReceipt {
	readonly version: 1;
	readonly receiptId: string;
	readonly sessionId: string;
	readonly endpointGeneration: number;
	readonly pid: number;
	readonly hostIncarnation?: string;
	readonly processIncarnation?: string;
	readonly endpointIncarnation?: string;
	readonly locator?: { readonly cwd?: string; readonly stateRoot?: string } & Record<string, unknown>;
	readonly endpointMtimeMs?: number;
	readonly endpointFileId?: string;
	readonly lifecycleRequestId?: string;
	readonly reason: SessionExitReceiptReason;
	readonly endedAt: number;
	readonly indexSeq?: number;
	readonly acknowledgedAt?: number;
}

export interface SessionExitReceiptFilter {
	readonly sessionId: string;
	readonly repo: string;
	readonly receiptId?: string;
	readonly endpointGeneration?: number;
	readonly pid?: number;
	readonly hostIncarnation?: string;
	readonly processIncarnation?: string;
	readonly endpointIncarnation?: string;
	readonly stateRoot?: string;
}

const SESSION_EXIT_RECEIPT_REASONS: ReadonlySet<string> = new Set([
	"host_unregistered",
	"process_exited",
	"detached_idle",
	"session_closed",
	"session_deleted",
]);

function optionalReceiptString(value: unknown): string | undefined {
	if (typeof value !== "string" || value.length === 0 || value.length > 512) return undefined;
	for (let index = 0; index < value.length; index++) {
		const code = value.charCodeAt(index);
		if (code <= 0x1f || code === 0x7f) return undefined;
	}
	return value;
}

/** Refuses malformed, mismatched or non-durable receipt envelopes. */
export function parseSessionExitReceipt(value: unknown, expectedSessionId: string): SessionExitReceipt | undefined {
	if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
	const receipt = value as Record<string, unknown>;
	if (receipt.version !== 1) return undefined;
	const receiptId = optionalReceiptString(receipt.receiptId);
	if (receiptId === undefined || receipt.sessionId !== expectedSessionId) return undefined;
	if (
		typeof receipt.endpointGeneration !== "number" ||
		!Number.isSafeInteger(receipt.endpointGeneration) ||
		receipt.endpointGeneration < 0
	)
		return undefined;
	if (typeof receipt.pid !== "number" || !Number.isSafeInteger(receipt.pid) || receipt.pid < 0) return undefined;
	if (typeof receipt.reason !== "string" || !SESSION_EXIT_RECEIPT_REASONS.has(receipt.reason)) return undefined;
	if (typeof receipt.endedAt !== "number" || !Number.isFinite(receipt.endedAt) || receipt.endedAt < 0) return undefined;
	const hostIncarnation = optionalReceiptString(receipt.hostIncarnation);
	const processIncarnation = optionalReceiptString(receipt.processIncarnation);
	const endpointIncarnation = optionalReceiptString(receipt.endpointIncarnation);
	if (receipt.hostIncarnation !== undefined && hostIncarnation === undefined) return undefined;
	if (receipt.processIncarnation !== undefined && processIncarnation === undefined) return undefined;
	if (receipt.endpointIncarnation !== undefined && endpointIncarnation === undefined) return undefined;
	let locator: ({ readonly cwd?: string; readonly stateRoot?: string } & Record<string, unknown>) | undefined;
	if (receipt.locator !== undefined) {
		if (typeof receipt.locator !== "object" || receipt.locator === null || Array.isArray(receipt.locator))
			return undefined;
		locator = receipt.locator as { readonly cwd?: string; readonly stateRoot?: string } & Record<string, unknown>;
	}
	const endpointMtimeMs =
		typeof receipt.endpointMtimeMs === "number" && Number.isFinite(receipt.endpointMtimeMs)
			? receipt.endpointMtimeMs
			: undefined;
	if (receipt.endpointMtimeMs !== undefined && endpointMtimeMs === undefined) return undefined;
	const endpointFileId = optionalReceiptString(receipt.endpointFileId);
	const lifecycleRequestId = optionalReceiptString(receipt.lifecycleRequestId);
	if (receipt.endpointFileId !== undefined && endpointFileId === undefined) return undefined;
	if (receipt.lifecycleRequestId !== undefined && lifecycleRequestId === undefined) return undefined;
	const indexSeq =
		typeof receipt.indexSeq === "number" && Number.isSafeInteger(receipt.indexSeq) ? receipt.indexSeq : undefined;
	if (receipt.indexSeq !== undefined && indexSeq === undefined) return undefined;
	const acknowledgedAt =
		typeof receipt.acknowledgedAt === "number" && Number.isFinite(receipt.acknowledgedAt)
			? receipt.acknowledgedAt
			: undefined;
	if (receipt.acknowledgedAt !== undefined && acknowledgedAt === undefined) return undefined;
	return {
		version: 1,
		receiptId,
		sessionId: expectedSessionId,
		endpointGeneration: receipt.endpointGeneration,
		pid: receipt.pid,
		...(hostIncarnation === undefined ? {} : { hostIncarnation }),
		...(processIncarnation === undefined ? {} : { processIncarnation }),
		...(endpointIncarnation === undefined ? {} : { endpointIncarnation }),
		...(locator === undefined ? {} : { locator }),
		...(endpointMtimeMs === undefined ? {} : { endpointMtimeMs }),
		...(endpointFileId === undefined ? {} : { endpointFileId }),
		...(lifecycleRequestId === undefined ? {} : { lifecycleRequestId }),
		reason: receipt.reason as SessionExitReceiptReason,
		endedAt: receipt.endedAt,
		...(indexSeq === undefined ? {} : { indexSeq }),
		...(acknowledgedAt === undefined ? {} : { acknowledgedAt }),
	};
}

const UNSUPPORTED_OPERATION_CODES: ReadonlySet<string> = new Set([
	"unknown_operation",
	"unsupported_operation",
	"not_supported",
]);
const UNKNOWN_OPERATION_DIAGNOSTIC = "sdk_unknown_operation";

/**
 * GJC renders public command failures as a JSON envelope on stdout with
 * --json, or as COMMAND/ERROR/DIAGNOSTICS text on stderr without it. Unknown
 * global operations surface as kind `usage` plus the fixed
 * `sdk_unknown_operation` diagnostic, while direct broker replies use an
 * unsupported-operation code.
 */
function publicFailureSaysUnsupported(value: unknown): boolean {
	if (Array.isArray(value)) {
		return value.some((entry) => {
			const record = recordOf(entry);
			if (!record) return false;
			return (
				record.code === UNKNOWN_OPERATION_DIAGNOSTIC ||
				(typeof record.code === "string" && UNSUPPORTED_OPERATION_CODES.has(record.code))
			);
		});
	}
	const record = recordOf(value);
	if (!record) return false;
	const code = record.code;
	if (typeof code === "string" && UNSUPPORTED_OPERATION_CODES.has(code)) return true;
	const diagnostics = Array.isArray(record.diagnostics) ? record.diagnostics : [];
	return diagnostics.some((entry) => {
		const diagnostic = recordOf(entry);
		return (
			diagnostic?.code === UNKNOWN_OPERATION_DIAGNOSTIC ||
			(typeof diagnostic?.code === "string" && UNSUPPORTED_OPERATION_CODES.has(diagnostic.code))
		);
	});
}

function publicFailureTextSaysUnsupported(text: string): boolean {
	const trimmed = text.trim();
	if (!trimmed) return false;
	try {
		const parsed: unknown = JSON.parse(trimmed);
		const envelope = recordOf(parsed);
		if (publicFailureSaysUnsupported(envelope) || publicFailureSaysUnsupported(envelope?.error)) return true;
	} catch {
		// Not a JSON envelope; fall through to the text command-error format.
	}
	for (const line of text.split(/\r?\n/)) {
		const value = line.trimStart();
		const boundary = value.startsWith("ERROR ")
			? "ERROR "
			: value.startsWith("DIAGNOSTICS ")
				? "DIAGNOSTICS "
				: undefined;
		if (!boundary) continue;
		try {
			const parsed: unknown = JSON.parse(value.slice(boundary.length));
			if (publicFailureSaysUnsupported(parsed)) return true;
		} catch {
			// Ignore malformed diagnostics; a real failure remains a normal operation error.
		}
	}
	return false;
}

function isUnsupportedOperationResult(result: CliResult): boolean {
	return publicFailureTextSaysUnsupported(result.stdout) || publicFailureTextSaysUnsupported(result.stderr);
}

function isUnsupportedOperationFailure(error: unknown): boolean {
	if (!(error instanceof GjcCliError)) return false;
	const code = sdkErrorCode(error);
	if (code !== undefined && UNSUPPORTED_OPERATION_CODES.has(code)) return true;
	return publicFailureTextSaysUnsupported(error.stderr);
}

/**
 * `#readLiveness` adds `unprovenDead` for a dead row that is not exclusive to
 * this session. Retirement ignores such a row, and cold-create readiness keeps
 * polling it, because it is no proof the created session is dead.
 */
type InspectedLiveness = SessionLiveness & { readonly unprovenDead?: true; readonly hostPid?: number };

/**
 * The parts of a reply the delivery path would post: split on `[BREAK]`,
 * `[REPLY:id]` markers stripped, and every part that is or begins/ends with a
 * silence marker dropped whole. A silence marker in one part never discards
 * another part.
 */
export function spokenParts(text: string): string[] {
	return splitBreakParts(text)
		.map((part) => part.trim())
		.filter((part) => part.length > 0 && !isSilenceToken(part) && !containsSilenceToken(part))
		.map((part) => stripReplyTargets(part).trim())
		.filter((part) => part.length > 0);
}

/** Remove [REPLY:<id>] routing tokens outside Markdown code; quoted examples stay intact. */
function stripReplyTargets(text: string): string {
	const code = markdownCodeRanges(text);
	let out = "";
	let cursor = 0;
	for (const match of text.matchAll(/\[REPLY:[^\]\s]+\]/g)) {
		if (code.some(([start, end]) => match.index >= start && match.index < end)) continue;
		out += text.slice(cursor, match.index);
		cursor = match.index + match[0].length;
	}
	return out + text.slice(cursor);
}

/** True when nothing in `text` would be posted. */
export function isSilentReply(text: string): boolean {
	return spokenParts(text).length === 0;
}

/**
 * True when delivery would post something from `text`. A silent reply still
 * carries a deliverable attachment when a `[BREAK]` part has a standalone
 * `MEDIA:` directive: normal delivery drops the silent prose but preserves the
 * file, so recovery and transcript selection must not discard the reply.
 */
export function isDeliverableReply(text: string): boolean {
	if (!isSilentReply(text)) return true;
	return splitBreakParts(text)
		.map((part) => part.trim())
		.some((part) => part.length > 0 && (parseFileReply(part)?.paths.length ?? 0) > 0);
}

/**
 * `isDeliverableReply` for a speech-gated turn, where delivery drops the files of a
 * silent part with its prose and sends a file-only part only beside other prose or
 * when nothing was dropped. The gate model's own verdict is not known here.
 */
export function isSpeechGatedDeliverableReply(text: string): boolean {
	let dropped = false;
	let hasFiles = false;
	for (const part of splitBreakParts(text).map((part) => part.trim())) {
		if (part.length === 0) continue;
		const body = stripReplyTargets(parseFileReply(part)?.body ?? part).trim();
		if ([part, body].some((value) => isSilentOutput(value) || isShutupToken(value))) dropped = true;
		else if (body.length > 0) return true;
		else if (parseFileReply(part)) hasFiles = true;
	}
	return hasFiles && !dropped;
}

export interface SessionPort {
	/** Positive local non-admission evidence, not native execution-end proof. */
	promptRefusal?(input: { sessionId: string; repo: string; opRef: string }): "busy" | undefined;
	/** Only the owning journal can prove that dispatch never started. */
	promptIntentAbsent?(input: { sessionId: string; repo: string; opRef: string }): boolean;
	bind(input: SessionBindInput): Promise<SessionBinding>;
	/** Read-only observation of the SessionPort-owned durable create journal. */
	hasPendingSessionCreate?(input: { readonly originKey: string; readonly epoch: number }): boolean;
	/** True when the pending create has outlived the session-create readiness budget. */
	pendingSessionCreateExceededReadiness?(input: { readonly originKey: string; readonly epoch: number }): boolean;
	inspect(input: { sessionId: string; repo: string }): Promise<BrokerSession | undefined>;
	/** Current fingerprint of a host's activity/transcript progress, undefined when unreadable. */
	busyProgress?(input: { sessionId: string; repo: string; opRef?: string }): Promise<string | undefined>;
	/** Per-sweep discovery hint only. Missing/unknown entries require exact reads. */
	observerSnapshot?(): Promise<ObserverSnapshot | undefined>;
	/** Free tail slots available without evicting or waiting; undefined means unknown/unbounded. */
	availableTailSlots?(): number;
	/** `queueTimeoutMs` gives the probe its own wait for a command slot. A timed-out probe reads as unknown. */
	liveness?(input: { sessionId: string; repo: string; queueTimeoutMs?: number }): Promise<SessionLiveness>;
	/**
	 * Durable broker proof that an exact session host incarnation ended, surviving
	 * a broker or client restart. Undefined when no matching receipt exists or the
	 * broker does not support exit receipts. A receipt is evidence only after the
	 * caller matches its session and host incarnation to the turn it wants to settle.
	 */
	exitReceipt?(input: SessionExitReceiptFilter): Promise<SessionExitReceipt | undefined>;
	/**
	 * Acknowledges one exact receipt so later queries exclude it; idempotent.
	 * Resolves true only when the broker confirmed the acknowledgement, false when
	 * the runtime or broker does not support exit-receipt acknowledgements.
	 */
	acknowledgeExitReceipt?(input: { sessionId: string; repo: string; receiptId: string }): Promise<boolean>;
	/**
	 * Read-only: true only when a successful (exit 0) broker inspect envelope names this session,
	 * is not flagged `ambiguous` (competing unresolved authority roots), carries a
	 * safe integer host pid > 1, and OS `ps` reports that pid gone. This proves the
	 * exit of the broker's selected host row, not of every past incarnation.
	 * False for failed inspect,
	 * session absence without a pid, an ambiguous or mismatched row, a
	 * missing/invalid pid, a live (even reused) pid, or unreadable `ps`. Never
	 * signals a process. BrokerAuthorityError is rethrown.
	 */
	hostExited?(input: { sessionId: string; repo: string }): Promise<boolean>;
	/**
	 * Read-only positive exclusion of a session's writer processes: true only
	 * when the exact broker-selected host pid is gone (OS `ps`), no live
	 * process belongs to the session's inherited containment scope, and no
	 * same-UID process still holds the worktree (or its quarantine) as cwd or
	 * an open descriptor. False when any host, writer job, descendant, or
	 * unverifiable process remains. Never signals a process.
	 */
	hostWritersExcluded?(input: {
		sessionId: string;
		repo: string;
		/** Additional paths (for example the quarantine path) still owned by the same writer set. */
		paths?: readonly string[];
	}): Promise<boolean>;
	/**
	 * Explicit OS-enforced containment/termination capability proof: true only
	 * when the port proves the session host and every detached descendant are
	 * confined to an operating-system boundary that has been terminated and
	 * verified empty, so no escaped process can reopen the worktree or its
	 * quarantine path. Process-table scans and inherited environment markers
	 * are point-in-time observations, not an OS boundary, and are never proof.
	 * Reclamation retains the worktree when this capability is absent or false.
	 */
	hostWritersContainmentProven?(input: {
		sessionId: string;
		repo: string;
		/** Additional paths (for example the quarantine path) still owned by the same writer set. */
		paths?: readonly string[];
	}): Promise<boolean>;
	/**
	 * Retires the persisted per-session containment boundaries once their lane
	 * is durably reclaimed. Until then the records are the crash-recovery proof
	 * `hostWritersContainmentProven` re-verifies. Only exact, empty boundaries
	 * are removed; a populated or replaced one keeps its record for a retry.
	 */
	releaseSessionContainment?(input: { sessionIds: readonly string[] }): Promise<void>;
	/**
	 * Read-only capability of the OS-enforced writer-containment boundary
	 * reclamation requires. `available: false` means every eligible terminal
	 * worktree is retained; the reason is reported to operators instead of
	 * silently retrying an impossible proof on this host.
	 */
	sessionContainmentStatus?(): Promise<SessionContainmentStatus>;
	/** True when the session's prompt queue has no pending messages (queue.messages.list empty). */
	queueEmpty?(input: { sessionId: string; repo: string; relay?: TailHandle }): Promise<boolean>;
	/** Live execution/queued-turn state from context.get; undefined is not idle proof. */
	turnRunning?(input: { sessionId: string; repo: string; relay?: TailHandle }): Promise<boolean | undefined>;
	/**
	 * Background jobs (async `task` sub-lanes, async bash) still running inside the
	 * session host (`runtime.jobs.list`). Ending the host ends them, so a caller
	 * about to do that reads this first. Throws when the host cannot answer.
	 */
	runningJobs?(input: { sessionId: string; repo: string }): Promise<readonly RunningHostJob[]>;
	/**
	 * Context-window usage of the session (`context.get`), read on the turn's
	 * owned relay. Undefined when the host does not report it (gjc reports none
	 * between a compaction and the next model response).
	 */
	contextUsage?(input: {
		sessionId: string;
		repo: string;
		relay: TailHandle;
	}): Promise<SessionContextUsage | undefined>;
	/**
	 * Ends a gateway-owned session host; the optional final guard revalidates
	 * operation status before signaling. If it cancels SIGKILL after SIGTERM,
	 * a later unguarded reconciliation may escalate after a grace period so a
	 * host that ignores SIGTERM cannot hold capacity indefinitely. A process is
	 * reported terminated only after its inspected identity is confirmed absent.
	 */
	terminateHost?(input: {
		sessionId: string;
		repo: string;
		shouldTerminate?: () => boolean | Promise<boolean>;
	}): Promise<TerminateHostOutcome>;
	/** Recognized current-session provider failure, never authorization to replay an operation. */
	failedTurnEvidence?(input: FailedTurnEvidenceInput): Promise<FailedTurnEvidence | undefined>;
	/** Transport failure cause from the same session transcript. */
	failedTransportCause?(input: FailedTurnEvidenceInput): Promise<FailedTransportCause | undefined>;
	/** Restores a saved, non-deleted session through `session.resume`; it never creates a replacement. */
	resume(input: { sessionId: string; repo: string; originKey: string; epoch: number }): Promise<SessionBinding>;
	/**
	 * Verifies the hosted session received the current origin/epoch principal
	 * credential, refreshing a pre-feature live host through idle close and
	 * resume. Throws while the host cannot be safely refreshed so dispatch holds.
	 */
	ensureSessionPrincipal?(input: { sessionId: string; repo: string; originKey: string; epoch: number }): Promise<void>;
	send(input: SessionSendInput): Promise<SendReceipt>;
	/**
	 * False when the configured engine/transport cannot inject text into an active
	 * turn; follow-ups then stay queued for the next turn instead of attempting a
	 * guaranteed refusal. Omitted means live steering is supported.
	 */
	readonly supportsLiveSteer?: boolean;
	steer(input: SessionSteerInput): Promise<void>;
	/**
	 * Aborts the session's active turn and its owned work through the broker's
	 * operator terminal abort route, which gjc honors across connections.
	 * `aborted` is true only when gjc acknowledged `turn: "stopped"`; `ownedWork`
	 * carries gjc's owned-work disposition (which may be `uncertain` or absent).
	 * Root-turn settlement alone is not proof that owned work stopped: callers
	 * that need quiescence must require `ownedWork: "stopped"`. A definitive
	 * no-effect reply resolves `aborted: false`; an uncertain outcome throws:
	 * the abort may or may not have landed.
	 */
	abortTurn(input: SessionAbortInput): Promise<SessionAbortOutcome>;
	/**
	 * Ends exactly the turn `opRef` because a person asked to, keeping the session
	 * and its conversation. The operation settles as `failed` with
	 * TURN_STOPPED_CODE unless it finished first. Rejects, leaving the turn
	 * running, when that intent cannot be stored. Ports that cannot prove the turn
	 * stopped omit this method.
	 */
	stopTurn?(input: {
		readonly sessionId: string;
		readonly repo: string;
		readonly opRef: string;
	}): Promise<StopTurnOutcome>;
	setModel(input: {
		sessionId: string;
		repo: string;
		selection: GjcModelSelection;
		relay?: TailHandle;
	}): Promise<{ readonly changed: boolean }>;
	/**
	 * Removes the session's model binding so later turns omit engine model
	 * selection and use the engine's native default. Ports that cannot restore
	 * an unspecified default omit this method.
	 */
	clearModel?(input: { sessionId: string; repo: string; relay?: TailHandle }): Promise<{ readonly changed: boolean }>;
	setServiceTier(input: {
		sessionId: string;
		repo: string;
		tier: GjcServiceTier;
		relay?: TailHandle;
	}): Promise<{ readonly changed: boolean }>;
	status(input: {
		sessionId: string;
		repo: string;
		opRef: string;
		relay?: TailHandle;
		priority?: "interactive" | "background";
	}): Promise<StatusReport>;
	/** Exact invocation-owned original output; never falls back to a latest-assistant heuristic. */
	fetchWorkerOutput(input: WorkerOutputInput): Promise<WorkerOutputResult>;
	fetchLastAssistant(input: { sessionId: string; repo: string; relay?: TailHandle }): Promise<LastAssistantResult>;
	/**
	 * Last assistant row inside the turn interval: not older than
	 * `notBeforeMs` and, when provided, not newer than `notAfterMs`. Callers
	 * pass the op's reported startedAt/terminalAt when present, otherwise the
	 * turn's `dispatched_at` (stamped at bind, before the send, and cleared on
	 * requeue). Bounds are turn-scoped by wall clock, independent of gjc ring
	 * coordinates (gajae-code#5200); undefined when no row falls in the
	 * interval. With `preferSpoken`, the last row that is not a silent reply
	 * wins over a later silent one (a trailing `[SILENT]` after a real answer);
	 * a silent row is returned only when no spoken row qualifies. The default
	 * lower bound tolerates TURN_FLOOR_SKEW_MS of clock skew; callers attributing
	 * a row to a specific turn from host-stamped bounds pass `strictLowerBound`
	 * to exclude earlier-row answers stamped just before the floor. Callers whose
	 * downstream projection differs from ordinary delivery can pass `deliverable`
	 * to decide which rows qualify as spoken.
	 */
	fetchAssistantSince?(input: {
		sessionId: string;
		repo: string;
		notBeforeMs: number;
		notAfterMs?: number;
		relay?: TailHandle;
		preferSpoken?: boolean;
		strictLowerBound?: boolean;
		deliverable?: (text: string) => boolean;
	}): Promise<LastAssistantResult | undefined>;
	attachTail(input: TailAttachInput): Promise<TailHandle>;
	runCompaction(input: SessionCompactionInput): Promise<SessionCompactionResult>;
	/** Emits live-tail stall signals; the owning actor applies bounded recovery policy. */
	checkStalls(now?: number): void;
	/** Sets the tail-silence threshold that triggers stall handling. */
	setStallTimeoutMs(timeoutMs: number): void;
	/** Serializes caller-owned workflows without putting chat policy in this port. */
	runExclusive<T>(key: string, work: () => Promise<T>): Promise<T>;
	/** Request/response helper for callers that already own their op-ref and serialization. */
	request(input: SessionRequestInput): Promise<SessionRequestResult>;
	/**
	 * Closes a live session (`session.close`). Recoverable on the broker side and
	 * never `session.delete`: gjc fences every later lifecycle op on one refused
	 * delete, so the gateway retires lanes by closing and rebinding instead.
	 *
	 * Without `ifIdle` the close is forced: active work is aborted. With `ifIdle: true`
	 * gjc checks idleness and fences prompt admission atomically; a busy host refuses
	 * with `busy` (not applied, retryable) and stays live. Each kind has its own
	 * journal operation, so a replay never changes the kind.
	 *
	 * A new close is bound to the endpoint authority the broker indexes for the
	 * session, and resolves without a broker mutation when the broker already
	 * records that host as ended.
	 */
	close(input: { sessionId: string; repo: string; ifIdle?: boolean }): Promise<void>;
}

export interface RunningHostJob {
	readonly id: string;
	readonly type: string;
	readonly label: string;
}

export type SessionCompactionStatus = "succeeded" | "failed" | "skipped" | "unavailable";

export interface SessionCompactionResult {
	readonly status: SessionCompactionStatus;
	/** Stable SDK error code of a run that did not succeed, when gjc reported one. */
	readonly code?: string;
	/** Safe, bounded diagnostic cause reported by the backend for a failed run. */
	readonly detail?: string;
	/**
	 * A `failed` run that may still be compacting on the host: gjc's request
	 * timed out, its outcome is uncertain after send, or no gjc answer was read.
	 */
	readonly outcomeUnknown?: boolean;
	/**
	 * The host's ordered control dispatcher answered this run (relay runs only):
	 * the run is over, and so is every ordered control queued before it.
	 */
	readonly answered?: boolean;
	/**
	 * A `succeeded` run whose backend cannot prove it actually reduced context
	 * (for example a CLI exit 0 that may be a no-op): the actor must verify the
	 * next context reading before treating the compaction as effective.
	 */
	readonly effectUnverified?: boolean;
}

/** Session context usage: percent of the model's context window and the token count it stands for. */
export interface SessionContextUsage {
	readonly percent: number;
	readonly tokens: number;
	/**
	 * Estimated tokens added by the turn that produced this sample (its prompt,
	 * tool activity, and reply). Backends that can only sample context after a
	 * turn report this so compaction verification can discount the turn's own
	 * growth instead of treating it as a non-reducing compaction.
	 */
	readonly turnTokensAdded?: number;
}

export interface SessionCompactionInput {
	readonly sessionId: string;
	readonly repo: string;
	readonly originKey: string;
	/**
	 * The session's live relay. When given, the run goes straight to the host,
	 * whose own control reply tells a finished run from a lost reply (`answered`).
	 */
	readonly relay?: TailHandle;
}

export interface SessionBindInput {
	readonly originKey: string;
	readonly epoch: number;
	readonly repo: string;
	/** Startup selection; presets must be activated by session.create, not model.set. */
	readonly model?: GjcModelSelection;
	/** The SDK host's default coding register is retained when true. */
	readonly codingRegister?: boolean;
	/** Internal recursion fence: one poisoned create key may advance to one fresh epoch per bind call. */
	readonly epochRecovery?: boolean;
}

export interface SessionBinding {
	readonly sessionId: string;
	readonly originKey: string;
	readonly epoch: number;
	readonly repo: string;
	readonly startupModelApplied?: boolean;
}

export interface SessionSendInput {
	readonly sessionId: string;
	readonly repo: string;
	readonly text: string;
	readonly images?: readonly PromptImage[];
	readonly opRef: string;
	/** Trusted bootstrap/policy material attached to this exact turn. */
	readonly systemPreamble?: string;
	/** The same preamble with only rebuilt context removed, used when the exact prompt frame is too large. */
	readonly systemPreambleWithoutRebuild?: string;
	/** Called after rebuilt context is omitted and before the prompt write fence. */
	readonly onRebuildOmitted?: () => void;
	readonly model?: GjcModelSelection;
	readonly codingRegister?: boolean;
	/**
	 * Ask gjc to hold this turn open while jobs launched with `await: true` run, and
	 * to feed their results back into the same turn (gjc `turn.prompt` input
	 * `holdAwaitedJobs: true`). Without it gjc ends the turn at the launch and
	 * delivers the results in a later run. Work lanes set it so the attempt ends
	 * with the model's final reply; persona turns leave it unset. The port only
	 * sends the field when the session runtime also accepts the conditional
	 * terminal abort needed to release an over-limit hold safely.
	 */
	readonly holdAwaitedJobs?: boolean;
	/** How long a `busy` refusal is retried before it surfaces as a failure. */
	readonly busyWaitMs?: number;
	/** Absolute deadline (epoch ms) after which no prompt may be accepted, including after busy re-arms. */
	readonly sendDeadlineAtMs?: number;
	/**
	 * How long a `busy` host may show no progress (activity stamp and transcript
	 * unchanged) before the wait gives up with `SessionBusyStalledError` (#687).
	 */
	readonly busyStallMs?: number;
	/**
	 * The session's resident relay. The prompt is submitted on it so the host
	 * streams the turn's content to this handle; without one the port opens a
	 * throwaway relay for the send (the turn then has no live observer).
	 */
	readonly relay?: TailHandle;
	/** Durable caller fence, committed after exact frame validation and before each prompt write. */
	readonly beforeWrite?: () => void;
	/** Durable local rejection, recorded synchronously before a too-large error escapes. */
	readonly onPayloadTooLarge?: () => void;
}

export interface SessionSteerInput {
	readonly sessionId: string;
	readonly repo: string;
	readonly text: string;
	readonly clientRef: string;
	readonly relay?: TailHandle;
	/** Durable local fence invoked synchronously after attachment/readiness and before the steer write. */
	readonly beforeWrite?: () => void;
}

export interface SessionAbortInput {
	readonly sessionId: string;
	readonly repo: string;
	/** The open attempt's operation ref; scopes the terminal-abort idempotency key. */
	readonly opRef: string;
	/**
	 * Attempt-local abort sequence. Retries of an uncertain/thrown abort keep the
	 * sequence so gjc replays that outcome; it advances after a definitive
	 * no-effect reply or a resumed hold so a later abort reaches gjc fresh.
	 */
	readonly abortSeq: number;
	/** Host turn identity the conditional abort must match at effect admission. */
	readonly expectedTurnId: string;
	/**
	 * Monotonic awaited-jobs hold generation the conditional abort must match.
	 * A resume advances the generation, so an in-flight abort must return no
	 * effect instead of stopping the resumed root turn.
	 */
	readonly expectedHoldGeneration: number;
}

export interface SessionAbortOutcome {
	readonly aborted: boolean;
	/** gjc's owned-work disposition for an acknowledged terminal abort. */
	readonly ownedWork?: string;
	/**
	 * True when the runtime rejected the conditional abort fields before any
	 * effect. Callers must never retry without the condition; they keep failing
	 * closed for an operator instead of sending an unconditional abort.
	 */
	readonly conditionalUnsupported?: boolean;
}

export interface WorkerOutputInput {
	readonly sessionId: string;
	readonly repo: string;
	readonly opRef: string;
	/** Exact pre-send floor, optionally tightened by the broker's startedAt. No clock tolerance. */
	readonly notBeforeMs: number;
	/** Only actual receipt/status identities, never locally synthesized identifiers. */
	readonly terminalIdentity?: { readonly commandId?: string; readonly turnId?: string };
	readonly signal?: AbortSignal;
	/** Generation/attempt fence, checked before and after transport I/O. */
	readonly isCurrent?: () => boolean;
	/** The session's live relay; the read goes over it instead of a CLI spawn. */
	readonly relay?: TailHandle;
}

/**
 * One session-scoped SDK request (`raw control|query`). Answers in the CLI's
 * printed shape so a relay answer and a CLI answer feed the same parsers.
 * `input: undefined` keeps the CLI argv without `--json-input`.
 */
type SdkTransport = (
	kind: "control" | "query",
	name: string,
	input: Record<string, unknown> | undefined,
	options?: { readonly timeoutMs?: number; readonly cursor?: string },
) => Promise<CliResult>;

export type WorkerOutputResult =
	| {
			readonly status: "proven";
			readonly text: string;
			readonly observedAtMs: number;
			/** Correlated turn.result terminal facts, not an inferred success verdict. */
			readonly terminal: PromptStatusBody;
			readonly provenance: {
				readonly source: "turn.result";
				readonly fullness: "original";
				readonly sessionId: string;
				readonly repo: string;
				readonly opRef: string;
				readonly clientRef: string;
				readonly commandId?: string;
				readonly turnId?: string;
				readonly terminalAt: number;
				readonly contentVersion: 1;
				readonly byteLength: number;
			};
	  }
	| { readonly status: "absent"; readonly code: "output_pending" | "transport_error" }
	| {
			readonly status: "unavailable";
			readonly code: "output_unavailable" | "invalid_evidence" | "identity_mismatch" | "incomplete_body" | "cancelled";
			/** Only an identity-validated terminal receipt explicitly declaring absence. */
			readonly definitiveLoss?: true;
	  };

export interface SessionRequestInput extends SessionSendInput {
	/** Best-effort post-turn context sampling. Off unless explicitly requested. */
	readonly sampleContext?: boolean;
	/** Fetch the op-owned `turn.result` over the request's own relay while it
	 * is up (monitors bind the answer to the operation, #809). The read is
	 * carried on `SessionRequestResult.workerOutput`; a consumer that misses it
	 * re-reads through `fetchWorkerOutput` after the request returns. */
	readonly fetchWorkerOutput?: boolean;
	/** Stable caller identity carried into tail observability. */
	readonly originKey?: string;
	/**
	 * Inactivity lease, not a wall-clock cap: the wait gives up only after this
	 * long without a frame attributed to the turn. A turn that keeps emitting
	 * (tool calls, deltas) is observed for as long as it progresses (issue #9).
	 */
	readonly waitTimeoutMs?: number;
	/** Non-renewable observation budget. Expiry is not evidence of cancellation. */
	readonly maxWaitMs?: number;
	readonly pollMs?: number;
}

export const SESSION_REQUEST_STEPS = ["authority", "attach", "send", "status", "last_assistant", "close"] as const;
export type SessionRequestStep = (typeof SESSION_REQUEST_STEPS)[number];

const SESSION_REQUEST_ERROR_STEPS = new WeakMap<object, SessionRequestStep>();

class SessionRequestStepError extends Error {
	constructor(step: SessionRequestStep, cause: unknown) {
		super(`session request failed during ${step}`, { cause });
		this.name = "SessionRequestStepError";
	}
}

function markSessionRequestStep(error: unknown, step: SessionRequestStep): unknown {
	if ((typeof error === "object" && error !== null) || typeof error === "function") {
		if (!SESSION_REQUEST_ERROR_STEPS.has(error)) SESSION_REQUEST_ERROR_STEPS.set(error, step);
		return error;
	}
	const wrapped = new SessionRequestStepError(step, error);
	SESSION_REQUEST_ERROR_STEPS.set(wrapped, step);
	return wrapped;
}

/** Returns the request stage associated with an error without mutating it. */
export function sessionRequestStep(error: unknown): SessionRequestStep | undefined {
	if ((typeof error !== "object" || error === null) && typeof error !== "function") return undefined;
	return SESSION_REQUEST_ERROR_STEPS.get(error);
}

export type LastAssistantUnreadableCode =
	| "last_assistant_not_json"
	| "last_assistant_no_page"
	| "last_assistant_no_items"
	| "last_assistant_null_item"
	| "last_assistant_non_text_item";

/** A protocol-safe diagnosis for an invalid `session.last_assistant` page. */
export class LastAssistantUnreadableError extends Error {
	readonly code: LastAssistantUnreadableCode;

	constructor(code: LastAssistantUnreadableCode) {
		super(`session.last_assistant response is unreadable (${code})`);
		this.name = "LastAssistantUnreadableError";
		this.code = code;
	}
}

export interface SessionRequestResult {
	readonly receipt: SendReceipt;
	readonly status: StatusReport;
	readonly assistant: LastAssistantResult;
	/** The op-owned `turn.result` read over the request's own relay, populated
	 * when `SessionRequestInput.fetchWorkerOutput` is set. A proven read is the
	 * invocation-owned answer; absent/unavailable must be re-read (or retried)
	 * via `fetchWorkerOutput` — it is never a verdict about the answer. */
	workerOutput?: WorkerOutputResult;
	readonly contextUsage?: SessionContextUsage;
}

/** A created session failed to become live within the Router indexing budget. */
export class SessionReadinessTimeoutError extends Error {
	readonly sessionId: string;
	readonly lastCode: string | undefined;

	constructor(sessionId: string, lastCode?: string) {
		super(`session ${sessionId} was created but never became live (${lastCode})`);
		this.name = "SessionReadinessTimeoutError";
		this.sessionId = sessionId;
		this.lastCode = lastCode;
	}
}

export class SessionRequestTimeoutError extends Error {
	readonly sessionId: string;
	readonly opRef: string;
	readonly lastStatus: StatusReport;

	constructor(sessionId: string, opRef: string, lastStatus: StatusReport) {
		super(`session operation ${opRef} emitted no attributable activity within the bounded request wait`);
		this.name = "SessionRequestTimeoutError";
		this.sessionId = sessionId;
		this.opRef = opRef;
		this.lastStatus = lastStatus;
	}
}

export class SessionTerminalError extends Error {
	readonly status: StatusReport;

	constructor(status: StatusReport) {
		const detail =
			status.status.error?.message ??
			status.status.error?.code ??
			status.status.outcome?.reason ??
			status.status.status;
		super(`session operation ${status.operationRef} ended ${status.status.status}: ${detail}`);
		this.name = "SessionTerminalError";
		this.status = status;
	}
}

export const MODEL_NOT_SELECTED_CODE = "model_not_selected";

/** Authenticated `turn.prompt` refusal: no model is selected and no turn was accepted. */
export class ModelNotSelectedError extends Error {
	readonly opRef: string;
	readonly code = MODEL_NOT_SELECTED_CODE;

	constructor(opRef: string) {
		super("turn.prompt explicitly refused: model_not_selected");
		this.name = "ModelNotSelectedError";
		this.opRef = opRef;
	}
}

/**
 * A fixed-text assertion failure from the session-port send-step invariant checks.
 * These errors indicate contract violations in the SDK's control responses where
 * expected fields are malformed or missing. All messages are fixed text with no
 * interpolated user or session data; the closed message type keeps it that way,
 * because monitor failure details record this class's message verbatim.
 */
export type SessionContractMessage =
	| "model.profile.set succeeded without a changed receipt"
	| "model.set succeeded without a changed receipt"
	| "thinking.set succeeded without a changed receipt"
	| "service_tier.set succeeded without a changed receipt"
	| "session request completed without a result"
	| "session exit receipt acknowledgement was not confirmed";

export class SessionContractError extends Error {
	constructor(message: SessionContractMessage) {
		super(message);
		this.name = "SessionContractError";
	}
}

/**
 * The pre-send busy wait saw the host report `busy` with no progress evidence
 * (activity stamp and transcript size/mtime unchanged) for `silentMs`. The
 * busy refusal is already durable, so the prompt was provably never accepted.
 */
export class SessionBusyStalledError extends Error {
	readonly sessionId: string;
	readonly opRef: string;
	readonly silentMs: number;
	readonly evidence: string;

	constructor(sessionId: string, opRef: string, silentMs: number, evidence: string) {
		super(`session ${sessionId} stayed busy without progress for ${silentMs}ms`);
		this.name = "SessionBusyStalledError";
		this.sessionId = sessionId;
		this.opRef = opRef;
		this.silentMs = silentMs;
		this.evidence = evidence;
	}
}

export interface BrokerSessionPortOptions {
	/** Required for work hosts; other origins do not install lane tools. */
	readonly gatewayHome?: string;
	readonly database: Store;
	readonly cli: CliRunner;
	readonly tailRunner: TailRunner;
	readonly authority: BrokerAuthority;
	readonly now?: () => number;
	readonly sleep?: (ms: number) => Promise<void>;
	/** Broker incarnation counter; a sweep read that straddles a change is rejected as unknown. */
	readonly brokerGeneration?: () => number;
	/** GJC runtime version read by the broker client; used to skip operations known to predate a release. */
	readonly gjcVersion?: () => string | undefined;
	/** Called after a host is launched or resumed with the current principal credential. */
	readonly onSessionPrincipalDelivered?: () => void;
	/** Per-session OS containment boundary; defaults to this process's cgroup v2 delegation. */
	readonly sessionCgroups?: SessionCgroupManager;
	/** Test seam: platform used for containment-provider discovery. */
	readonly platform?: NodeJS.Platform;
	/** Test seam: overrides the OS process table scan used to verify writer exclusion. */
	readonly processRows?: () => Promise<readonly ProcessTableRow[] | undefined>;
	/**
	 * Whether the live gjc runtime accepts the conditional terminal turn.abort
	 * fields. Boot derives this from the detected runtime version; without a
	 * provider the port withholds `holdAwaitedJobs` rather than create a hold it
	 * cannot safely release.
	 */
	readonly conditionalAbortSupported?: () => boolean;
}

const DEFAULT_REQUEST_WAIT_MS = 30 * 60_000;
const DEFAULT_STATUS_POLL_MS = 500;
const SESSION_CREATE_READINESS_MS = 60_000;
const SESSION_READY_TIMEOUT_MS = 60_000;
const SESSION_READY_POLL_MS = 250;
/**
 * How long a completed broker operation answers a retry of the same op ref.
 * Keys are per-attempt, so this bounds the journal's size, not its correctness:
 * no other operation can ever read the row.
 */
const BROKER_OPERATION_RETENTION_MS = 60 * 60_000;
/**
 * Pending close intents this old are pruned. Creates are retained until a
 * binding is recorded, and prompts are retained until their status is reconciled.
 */
const BROKER_INTENT_RETENTION_MS = 24 * 60 * 60_000;
/** Maximum poisoned-create-key epoch rotations permitted per origin. */
export const MAX_POISONED_CREATE_ROTATIONS = 3;
/** A bind only reconciles a bounded batch of pending creates from retired epochs. */
const RETIRED_SESSION_CREATE_RECONCILIATION_LIMIT = 32;

function createRotationMetaKey(originKey: string): string {
	return `create_rotation:${originKey}`;
}
/**
 * Once an origin's rotation budget is spent, session.create stays held for this
 * long before one probe create may go out again. Each probe that fails the same
 * way doubles the hold, up to the maximum. A cause that outlives the budget (a
 * missing provider credential, say) otherwise makes every retry send a create
 * that the broker records as one more ledger row.
 */
export const CREATE_HOLD_BASE_MS = 5 * 60_000;
export const CREATE_HOLD_MAX_MS = 6 * 60 * 60_000;

function createHoldMetaKey(originKey: string): string {
	return `create_hold:${originKey}`;
}
function sessionPrincipalDeliveredMetaKey(originKey: string): string {
	return `session_principal_delivered:${originKey}`;
}

/** `session.create` was not sent: the origin's poisoned-create budget is spent and its hold has not expired. */
export class SessionCreateHeldError extends Error {
	readonly code = "session_create_held";
	constructor(
		readonly originKey: string,
		readonly retryAtMs: number,
	) {
		super(
			`session.create for ${originKey} is held after repeated create failures until ${new Date(retryAtMs).toISOString()}`,
		);
		this.name = "SessionCreateHeldError";
	}
}
/**
 * The runtime refuses `turn.prompt` with `busy` while a previous turn on the
 * same session is still running. That is occupancy, not failure: the prompt
 * was never accepted and the op-ref is still unused. Wait for the session to
 * go idle (bounded) and resend under the same op-ref before giving up.
 */
export const SESSION_BUSY_CODE = "busy";
const DEFAULT_BUSY_WAIT_MS = 10 * 60_000;
const BUSY_POLL_MS = 2_000;
/** Progress probes (one `session inspect` plus a transcript stat) run at most this often. */
const BUSY_PROGRESS_SAMPLE_MS = 30_000;
const CONTEXT_QUERY_TIMEOUT_MS = 5_000;
/**
 * `compaction.run` answers only after gjc finished compacting, which takes tens
 * of seconds at a few hundred thousand tokens (measured 27-45s at 270-295K,
 * 2026-09-30); the default 30s command bound reported such runs as failed.
 */
const COMPACTION_TIMEOUT_MS = 5 * 60_000;
/**
 * Part of the end-to-end compaction budget left for gjc's own timeout reply:
 * gjc's request budget is COMPACTION_TIMEOUT_MS minus this, inside a process
 * bound (CLI slot wait included) of COMPACTION_TIMEOUT_MS.
 */
const COMPACTION_REPLY_GRACE_MS = 15_000;
/**
 * gjc host refusals of a control before its ordered dispatch (host admission,
 * activation and dispatch preflight in gjc 0.20.0 `sdk/host`).
 */
const COMPACTION_PRE_DISPATCH_REFUSALS: ReadonlySet<string> = new Set([
	"session_quiescing",
	"not_activated",
	"operation_not_session_owned",
	"operation_prohibited",
]);

type SignaledHost = {
	readonly pid: number;
	readonly identity: string;
	readonly command: string;
	readonly signaledAtMs: number;
	escalationAfterMs?: number;
	killSentAtMs?: number;
};

/**
 * Production SessionPort implementation. The broker-bound CliRunner is the sole
 * transport: it neither discovers an endpoint nor opens an authenticated socket.
 */
export class BrokerSessionPort implements SessionPort {
	readonly supportsLiveSteer = true;
	readonly #gatewayHome?: string;
	readonly #database: Store;
	readonly #cli: CliRunner;
	readonly #tailRunner: TailRunner;
	readonly #now: () => number;
	readonly #sleep: (ms: number) => Promise<void>;
	readonly #brokerGeneration: () => number;
	readonly #gjcVersion?: () => string | undefined;
	readonly #chains = new Map<string, Promise<void>>();
	readonly #bindings = new Map<string, Promise<SessionBinding>>();
	readonly #retiredCreateReconciliations = new Map<string, Promise<void>>();
	readonly #signaledHosts = new Map<string, SignaledHost>();
	readonly #authority: BrokerAuthority;
	readonly #fixedSessionCgroups?: SessionCgroupManager;
	readonly #platform: NodeJS.Platform;
	#discoveredSessionCgroups?: Promise<SessionCgroupManager | undefined>;
	readonly #onSessionPrincipalDelivered?: () => void;
	readonly #processRows?: () => Promise<readonly ProcessTableRow[] | undefined>;
	readonly #conditionalAbortSupported: () => boolean;
	/** Broker generation whose GJC rejected the exit receipt operations as unknown. */
	#exitReceiptsUnsupportedGeneration: number | undefined;

	constructor(options: BrokerSessionPortOptions) {
		this.#gatewayHome = options.gatewayHome;
		this.#database = options.database;
		this.#authority = { ...options.authority };
		this.#onSessionPrincipalDelivered = options.onSessionPrincipalDelivered;
		this.#fixedSessionCgroups = options.sessionCgroups;
		this.#platform = options.platform ?? process.platform;
		this.#processRows = options.processRows;
		this.#conditionalAbortSupported = options.conditionalAbortSupported ?? (() => false);
		this.#database.bindings.assertAuthority(this.#authority);
		const run: CliRunner = async (args, commandOptions) => {
			this.#database.bindings.assertAuthority(this.#authority);
			const result = await options.cli(args, commandOptions);
			this.#database.bindings.assertAuthority(this.#authority);
			// Steering requires an unambiguous control receipt: do not promote a
			// failed transport to a definitive rejection merely because stdout is JSON.
			return args.includes("turn.steer") ? result : normalizeSdkEnvelopeFailure(result);
		};
		this.#brokerGeneration = options.brokerGeneration ?? (() => 0);
		const generation = this.#brokerGeneration;
		this.#gjcVersion = options.gjcVersion;
		// Inside a sweep unit every CLI call is a read (control operations leave the
		// sweep scope): it runs at background priority, one at a time process-wide,
		// with a 10s default bound, and a read that straddles a broker replacement
		// is unknown rather than evidence.
		this.#cli = async (args, commandOptions) => {
			const sweep = currentSweep();
			if (!sweep) return await run(args, commandOptions);
			return await sweep.read(async () => {
				const before = generation();
				const result = await run(args, {
					...commandOptions,
					priority: "background",
					// A default for reads that bring no bound; a caller's own budget is never shortened.
					timeoutMs: commandOptions?.timeoutMs ?? SWEEP_READ_TIMEOUT_MS,
				});
				const after = generation();
				if (after !== before) {
					console.warn(
						`probe_generation_changed command=${args.slice(0, 3).join("_")} before=${before} after=${after}`,
					);
					throw new GjcCliUnavailableError("broker generation changed during a sweep read");
				}
				return result;
			});
		};
		this.#tailRunner = options.tailRunner;
		this.#now = options.now ?? (() => Date.now());
		this.#sleep = options.sleep ?? ((ms: number) => Bun.sleep(ms));
	}

	async failedTurnEvidence(input: FailedTurnEvidenceInput): Promise<FailedTurnEvidence | undefined> {
		this.#assertOwned(input);
		const evidence = await readFailedTurnEvidence(this.#authority.canonicalAgentDir, input);
		this.#assertOwned(input);
		return evidence;
	}

	async #safe<T>(work: () => Promise<T>): Promise<T> {
		try {
			return await work();
		} catch (error) {
			throw sanitizeSdkFailure(error);
		}
	}

	bind(input: SessionBindInput): Promise<SessionBinding> {
		if (inSweep()) return sweepControl(() => this.bind(input));
		const key = `${input.originKey}#${input.epoch}`;
		const existing = this.#bindings.get(key);
		if (existing) return existing;
		const pending = this.#bind(input).finally(() => {
			if (this.#bindings.get(key) === pending) this.#bindings.delete(key);
			if (input.epoch > 0 && !this.#retiredCreateReconciliations.has(input.originKey)) {
				const reconciliation = this.#reconcileRetiredSessionCreates(input.originKey, input.epoch)
					.catch((error) => {
						console.error(`pending session.create reconciliation failed: ${sanitizeDiagnostic(String(error))}`);
					})
					.finally(() => {
						this.#retiredCreateReconciliations.delete(input.originKey);
					});
				this.#retiredCreateReconciliations.set(input.originKey, reconciliation);
			}
		});
		this.#bindings.set(key, pending);
		return pending;
	}

	#sessionPrincipalDelivered(originKey: string, epoch: number, sessionId: string): boolean {
		return this.#database.core.metaGet(sessionPrincipalDeliveredMetaKey(originKey)) === `${epoch}:${sessionId}`;
	}

	#markSessionPrincipalDelivered(originKey: string, epoch: number, sessionId: string): void {
		this.#database.core.metaSet(sessionPrincipalDeliveredMetaKey(originKey), `${epoch}:${sessionId}`);
		this.#onSessionPrincipalDelivered?.();
	}

	hasPendingSessionCreate(input: { readonly originKey: string; readonly epoch: number }): boolean {
		this.#database.bindings.assertAuthority(this.#authority);
		return this.#database.bindings.hasPendingSessionCreate(JSON.stringify([input.originKey, input.epoch]));
	}

	pendingSessionCreateExceededReadiness(input: { readonly originKey: string; readonly epoch: number }): boolean {
		const createdAt = this.#database.bindings.pendingSessionCreateCreatedAt(
			this.#authority,
			JSON.stringify([input.originKey, input.epoch]),
		);
		return createdAt !== undefined && this.#now() - createdAt > SESSION_CREATE_READINESS_MS;
	}

	async #reconcileRetiredSessionCreates(originKey: string, epoch: number): Promise<void> {
		const pendingScopes = this.#database.bindings.pendingSessionCreateScopes(
			this.#authority,
			originKey,
			epoch,
			RETIRED_SESSION_CREATE_RECONCILIATION_LIMIT,
		);
		for (const { scope, epoch: retiredEpoch } of pendingScopes) {
			try {
				const pendingCreate = this.#database.bindings.brokerOperation(this.#authority, "session.create", scope);
				if (pendingCreate?.state !== "pending") continue;

				let created: { readonly sessionId?: unknown };
				try {
					created = await this.#createSession(pendingCreate.operationRef, pendingCreate.requestJson);
				} catch (error) {
					// This is a resumed intent: a replay's permanent refusal cannot
					// settle an earlier ambiguous attempt. Only rejected models and
					// poisoned keys retire it; legacy-history fences remain pending.
					if (
						unknownModelCreateError(error) !== undefined ||
						poisonedCreateKeyCode(error, pendingCreate.operationRef) !== undefined
					)
						this.#releaseOperation(pendingCreate);
					throw error;
				}
				if (typeof created.sessionId !== "string" || created.sessionId.length === 0)
					throw new Error("pending session.create intent did not return a session id");

				const current = this.#database.bindings.getSessionRecord(originKey);
				if (current?.sessionId !== created.sessionId) {
					assertControlAllowed("session.close", { operatorApproval: true });
					try {
						await this.#closeSessionOperation(created.sessionId);
					} catch (error) {
						if (!isSessionGoneCode(sdkErrorCode(error))) throw error;
					}
				}
				this.#releaseOperation(pendingCreate);
			} catch (error) {
				console.error(
					`pending session.create reconciliation failed origin=${originKey} epoch=${retiredEpoch} detail=${sanitizeDiagnostic(error instanceof Error ? error.message : String(error))}`,
				);
			}
		}
	}

	// GJC applies these fields to the hosted process, not the shared SDK client or relay.
	#launchEnvironment(originKey: string, epoch: number) {
		const prefix = "work/task/";
		let lane: ReturnType<typeof installLaneGuard> | undefined;
		if (originKey.startsWith(prefix)) {
			if (!this.#gatewayHome) throw new Error("work session requires gateway home for lane tools");
			lane = installLaneGuard(this.#gatewayHome, originKey.slice(prefix.length));
		}
		return {
			env: {
				...(lane?.env ?? {}),
				[SESSION_PRINCIPAL_ENV]: sessionPrincipalToken(this.#database, originKey, epoch),
				...(lane ? { [WORK_LANE_SCOPE_ENV]: workLaneScopeToken(this.#authority.canonicalAgentDir, originKey) } : {}),
			},
			unsetEnv: lane?.unsetEnv ?? [],
		};
	}

	async #bind(input: SessionBindInput): Promise<SessionBinding> {
		this.#database.bindings.assertAuthority(this.#authority);
		if (!Number.isSafeInteger(input.epoch) || input.epoch < 0)
			throw new Error("session epoch must be a non-negative integer");
		const existing = this.#database.bindings.getSessionRecord(input.originKey);
		if (existing?.epoch === input.epoch && existing.sessionId) {
			const pendingCreate = this.#database.bindings.brokerOperation(
				this.#authority,
				"session.create",
				createScope(input),
			);
			if (pendingCreate?.state === "pending") {
				let createdRepo: unknown;
				try {
					createdRepo = recordOf(JSON.parse(pendingCreate.requestJson))?.cwd;
				} catch {
					// The stored create request is internal journal state; malformed
					// evidence cannot authorize touching this persisted session.
				}
				if (typeof createdRepo !== "string")
					throw new Error("pending session.create intent does not contain a valid workspace");
				this.#assertOwned({ sessionId: existing.sessionId, repo: createdRepo });
				if (
					pendingCreate.requestJson !==
					sessionCreateInput(input.repo, input.model, this.#launchEnvironment(input.originKey, input.epoch))
				) {
					assertControlAllowed("session.close", { operatorApproval: true });
					try {
						await this.#closeSessionOperation(existing.sessionId);
					} catch (error) {
						if (!isSessionGoneCode(sdkErrorCode(error))) throw error;
					}
					this.#releaseOperation(pendingCreate);
					const nextEpoch = this.#database.transaction((tx) =>
						this.#database.bindings.rotateEpoch(tx, input.originKey),
					);
					return await this.bind({ ...input, epoch: nextEpoch });
				}
				// The binding was durably recorded from this create, but Router
				// indexing (or startup model configuration) did not finish. Keep
				// waiting on this known cold session instead of treating an
				// unindexed ID as a dead reusable binding and rotating the epoch.
				const indexed = await this.#awaitIndexed(existing.sessionId, input.repo);
				if (typeof input.model === "string") {
					const { thinking } = splitThinkingSuffix(input.model);
					if (thinking) await this.#setThinking(this.#cliTransport(existing.sessionId), thinking);
				}
				this.#markSessionPrincipalDelivered(input.originKey, input.epoch, existing.sessionId);
				this.#releaseOperation(pendingCreate);
				this.#resetCreateRotations(input.originKey);
				const binding = {
					sessionId: existing.sessionId,
					originKey: input.originKey,
					epoch: input.epoch,
					repo: input.repo,
					...(input.model ? { startupModelApplied: true } : {}),
				};
				await this.#ensureWorkSessionContainment(binding, indexed?.hostPid, true);
				return binding;
			}
			this.#assertOwned({ sessionId: existing.sessionId, repo: input.repo });
			// Only owned bindings may be inspected, resumed, or replaced.
			let indexed = true;
			let principalRefreshAttempted = false;
			let inspectionPid: number | undefined;
			try {
				// Judge the raw envelope: a persisted id is reusable if live, and
				// resumable if it still has saved authority. Monitor authoring reaches
				// SessionPort directly, so resume here before paying for a cold
				// replacement session.
				const result = await this.#cli(["sdk", "session", "inspect", existing.sessionId]);
				const envelope = JSON.parse(result.stdout) as {
					ok?: unknown;
					result?: {
						session?: {
							sessionId?: unknown;
							ambiguous?: unknown;
							live?: unknown;
							deleted?: unknown;
							pid?: unknown;
						};
					};
					error?: { code?: unknown; message?: unknown };
				};
				if (envelope.ok === false && envelope.error?.code === "broker_unavailable")
					throw new GjcCliUnavailableError(
						sanitizeDiagnostic(typeof envelope.error.message === "string" ? envelope.error.message : "") ||
							"broker unavailable",
					);
				if (envelope.ok === false) indexed = !isSessionGoneCode(envelope.error?.code);
				const inspectedSession = envelope.result?.session;
				if (
					envelope.ok === true &&
					inspectedSession?.sessionId === existing.sessionId &&
					inspectedSession.ambiguous !== true &&
					typeof inspectedSession.pid === "number" &&
					Number.isSafeInteger(inspectedSession.pid) &&
					inspectedSession.pid > 1
				)
					inspectionPid = inspectedSession.pid;
				// A previous gateway may have resumed this host and crashed before
				// invalidating the prior incarnation's close intent.
				if (envelope.ok === true && envelope.result?.session?.live === true) {
					this.#releaseCloseOperation(existing.sessionId);
					if (!this.#sessionPrincipalDelivered(input.originKey, input.epoch, existing.sessionId)) {
						principalRefreshAttempted = true;
						return await this.#refreshLiveSessionPrincipal({
							sessionId: existing.sessionId,
							repo: input.repo,
							originKey: input.originKey,
							epoch: input.epoch,
						});
					}
				}
				if (envelope.ok === true && envelope.result?.session?.live === false) {
					if (envelope.result.session.deleted !== true) {
						try {
							return await this.resume({
								sessionId: existing.sessionId,
								repo: input.repo,
								originKey: input.originKey,
								epoch: input.epoch,
							});
						} catch (error) {
							// Neither local queue saturation nor broker unavailability
							// proves the saved session needs a cold replacement.
							if (error instanceof BrokerAuthorityError || isCliQueueTimeout(error) || isBrokerUnavailable(error))
								throw error;
							// Saved authority cannot be resumed: replace it below.
							console.error(
								`session_resume_failed origin=${input.originKey} epoch=${input.epoch} session=${existing.sessionId} path=bind detail=${sanitizeDiagnostic(error instanceof Error ? error.message : String(error))}`,
							);
						}
					}
					indexed = false;
				}
			} catch (error) {
				// An unavailable broker cannot vouch for the persisted session; reusing
				// it would only move the failure to the first send, where it is no
				// longer retryable. Surface it so the caller can wait for readiness.
				if (error instanceof BrokerAuthorityError || isCliQueueTimeout(error) || isBrokerUnavailable(error))
					throw error;
				if (principalRefreshAttempted) throw error;
				// Any other inspect failure (unparsable output, process timeout) keeps the binding.
				indexed = true;
			}
			if (indexed) {
				this.#resetCreateRotations(input.originKey);
				const binding = {
					sessionId: existing.sessionId,
					originKey: input.originKey,
					epoch: input.epoch,
					repo: input.repo,
				};
				await this.#ensureWorkSessionContainment(binding, inspectionPid, false);
				return binding;
			}
			const rebound = this.#database.transaction((tx) => this.#database.bindings.rotateEpoch(tx, input.originKey));
			console.info(
				`session_rebound origin=${input.originKey} epoch=${input.epoch} nextEpoch=${rebound} session=${existing.sessionId} reason=not_live_or_disowned_by_broker`,
			);
			return await this.bind({ ...input, epoch: rebound });
		}
		const held = this.#createHold(input.originKey);
		if (held !== undefined && held.untilMs > this.#now()) {
			console.error(
				`session_create_held origin=${input.originKey} epoch=${input.epoch} strikes=${held.strikes} retryAt=${new Date(held.untilMs).toISOString()}`,
			);
			throw new SessionCreateHeldError(input.originKey, held.untilMs);
		}
		// Intent first: the create is journaled under a fresh per-attempt key
		// before the broker sees it. A crash or broker restart before readiness
		// completes leaves the intent pending; retries replay an ambiguous create
		// or wait on its durably recorded binding. Release it only after the
		// binding is ready, so a later bind never inherits an unfinished create.
		const requestJson = sessionCreateInput(
			input.repo,
			input.model,
			this.#launchEnvironment(input.originKey, input.epoch),
		);
		let intent = this.#beginOperation(
			"session.create",
			createScope(input),
			`gw-bind-${randomUUID()}`,
			() => requestJson,
		);
		if (intent.requestJson !== requestJson) {
			// Resolve and retire the old create before replacing it. Its request may
			// already have created a session under the old repo/model; reusing the
			// old result or minting a second create without closing it would bind the
			// wrong session or orphan the old one.
			let previousSessionId: string | undefined;
			try {
				const previous = await this.#createSession(intent.operationRef, intent.requestJson);
				if (typeof previous.sessionId !== "string" || previous.sessionId.length === 0)
					throw new Error("pending session.create intent did not return a session id");
				previousSessionId = previous.sessionId;
			} catch (error) {
				// A rejected model or definitively poisoned key cannot have created a
				// session; retire it so the current request can start with its input.
				if (
					unknownModelCreateError(error) === undefined &&
					poisonedCreateKeyCode(error, intent.operationRef) === undefined
				)
					throw error;
				this.#releaseOperation(intent);
			}
			if (previousSessionId) {
				assertControlAllowed("session.close", { operatorApproval: true });
				// The pending create row is authority for this just-created session;
				// it is not yet in the durable bindings table for public close().
				try {
					await this.#closeSessionOperation(previousSessionId);
				} catch (error) {
					// A completed close result may have aged out while the create intent
					// remained pending. A broker-confirmed missing session is already retired.
					if (!isSessionGoneCode(sdkErrorCode(error))) throw error;
				}
				this.#releaseOperation(intent);
			}
			intent = this.#beginOperation("session.create", createScope(input), `gw-bind-${randomUUID()}`, () => requestJson);
			if (intent.requestJson !== requestJson) {
				throw new Error(
					"pending session.create intent changed during replacement; refusing to replay a different request",
				);
			}
		}
		let created: { readonly sessionId?: unknown };
		try {
			created = await this.#createSession(intent.operationRef, intent.requestJson);
		} catch (error) {
			if (error instanceof BrokerAuthorityError) throw error;
			const modelError = unknownModelCreateError(error);
			const poisonedCode = modelError === undefined ? poisonedCreateKeyCode(error, intent.operationRef) : undefined;
			// A permanent not-applied refusal settles only an intent this call
			// recorded. A resumed intent's earlier attempt may have created a session
			// whose reply was lost, and this replay's refusal says nothing about it.
			const freshRefusal = !intent.resumed && isPermanentRefusal(error);
			// Neither a rejected model, a fresh permanent refusal, nor a poisoned key
			// can create a session. All other failures may have applied the
			// operation, so keep their key for replay.
			if (modelError !== undefined || freshRefusal || poisonedCode !== undefined) this.#releaseOperation(intent);
			if (modelError !== undefined) throw modelError;
			if (input.epochRecovery === false || poisonedCode === undefined) throw error;
			const rotations = this.#createRotations(input.originKey);
			if (rotations >= MAX_POISONED_CREATE_ROTATIONS) {
				console.error(
					`session_create_rotation_capped origin=${input.originKey} rotations=${rotations} reason=poisoned_create_key_capped`,
				);
				this.#holdCreate(input.originKey);
				throw error;
			}
			this.#database.core.metaSet(createRotationMetaKey(input.originKey), String(rotations + 1));
			const nextEpoch = this.#database.transaction((tx) => this.#database.bindings.rotateEpoch(tx, input.originKey));
			console.info(
				`session_create_epoch_rotated origin=${input.originKey} epoch=${input.epoch} nextEpoch=${nextEpoch} reason=poisoned_create_key code=${poisonedCode}`,
			);
			return await this.bind({ ...input, epoch: nextEpoch, epochRecovery: false });
		}
		const sessionId = created.sessionId;
		if (typeof sessionId !== "string" || sessionId.length === 0) {
			// The create may have succeeded even though its result was malformed;
			// keep the pending key so a retry reconciles instead of creating again.
			throw new Error("session.create succeeded without a sessionId");
		}
		const persistedEpoch = this.#database.bindings.getSessionRecord(input.originKey)?.epoch;
		if (persistedEpoch !== undefined && persistedEpoch > input.epoch) {
			this.#releaseOperation(intent);
			throw new Error(`session bind for ${input.originKey} epoch ${input.epoch} lost to epoch ${persistedEpoch}`);
		}
		// Persist ownership before waiting for Router indexing, but retain the
		// pending create intent until readiness and startup configuration finish.
		// A retry can then distinguish this cold binding from a dead old session.
		const recorded = this.#database.transaction((tx) =>
			this.#database.bindings.recordOwnedBinding(tx, {
				authority: this.#authority,
				sessionId,
				originKey: input.originKey,
				epoch: input.epoch,
				repo: input.repo,
			}),
		);
		if (!recorded) {
			throw new Error(
				`session bind for ${input.originKey} epoch ${input.epoch} lost to a concurrent durable epoch change`,
			);
		}
		// session.create returns once the host is admitted; the Router indexes it
		// a moment later. A tail/send before that answers session_unavailable, so
		// wait until the broker reports the id live before handing the binding out.
		const indexed = await this.#awaitIndexed(sessionId, input.repo);
		// Apply a model selector's thinking level while the newly-created host is
		// ready and before the binding escapes; a later turn can hit endpoint_stale.
		if (typeof input.model === "string") {
			const { thinking } = splitThinkingSuffix(input.model);
			if (thinking) await this.#setThinking(this.#cliTransport(sessionId), thinking);
		}
		this.#markSessionPrincipalDelivered(input.originKey, input.epoch, sessionId);
		this.#releaseOperation(intent);
		this.#resetCreateRotations(input.originKey);
		const binding = {
			sessionId,
			originKey: input.originKey,
			epoch: input.epoch,
			repo: input.repo,
			...(input.model ? { startupModelApplied: true } : {}),
		};
		await this.#ensureWorkSessionContainment(binding, indexed?.hostPid, true);
		return binding;
	}

	#operationCutoff() {
		const now = this.#now();
		return {
			completedBefore: new Date(now - BROKER_OPERATION_RETENTION_MS).toISOString(),
			pendingBefore: new Date(now - BROKER_INTENT_RETENTION_MS).toISOString(),
		};
	}

	/** Records the intent of a broker mutation (its own committed transaction) or returns the row an earlier attempt left. */
	#beginOperation(
		operation: BrokerOperationKind,
		scope: string,
		operationRef: string,
		request: () => string,
	): BrokerOperationRecord {
		return this.#database.transaction((tx) => {
			this.#database.bindings.pruneBrokerOperations(tx, this.#operationCutoff());
			return this.#database.bindings.beginBrokerOperation(tx, this.#authority, {
				operation,
				scope,
				operationRef,
				requestJson: request(),
			});
		});
	}

	#completeOperation(intent: BrokerOperationRecord, result: unknown): void {
		this.#database.transaction((tx) =>
			this.#database.bindings.completeBrokerOperation(
				tx,
				this.#authority,
				intent.operation,
				intent.scope,
				intent.operationRef,
				JSON.stringify(result),
			),
		);
	}

	#releaseOperation(intent: BrokerOperationRecord): void {
		this.#database.transaction((tx) =>
			this.#database.bindings.releaseBrokerOperation(
				tx,
				this.#authority,
				intent.operation,
				intent.scope,
				intent.operationRef,
			),
		);
	}
	/** Concurrent status/ACK paths must return the first persisted acceptance. */
	#completePromptOperation(intent: BrokerOperationRecord, receipt: SendReceipt): SendReceipt {
		return this.#database.transaction((tx) => {
			this.#database.bindings.assertAuthority(this.#authority);
			const current = this.#database.bindings.brokerOperation(this.#authority, "turn.prompt", intent.scope);
			if (!current || current.operationRef !== intent.operationRef || current.requestJson !== intent.requestJson)
				throw new OpRefError("prompt journal identity changed before completion");
			if (current.state === "complete") {
				const cached = recordOf(JSON.parse(current.resultJson!));
				const nativeIdentityConflict =
					(cached?.commandId !== undefined &&
						receipt.commandId !== undefined &&
						cached.commandId !== receipt.commandId) ||
					(cached?.turnId !== undefined && receipt.turnId !== undefined && cached.turnId !== receipt.turnId);
				if (
					cached?.sessionId === receipt.sessionId &&
					typeof cached.sessionId === "string" &&
					cached.sessionId.length > 0 &&
					cached.operationRef === intent.operationRef &&
					receipt.operationRef === intent.operationRef &&
					typeof cached.acceptedAt === "string" &&
					cached.taskKey === "gateway" &&
					!nativeIdentityConflict
				)
					return cached as unknown as SendReceipt;
				throw new OpRefError("prompt accepted receipt identity changed");
			}
			this.#database.bindings.completeBrokerOperation(
				tx,
				this.#authority,
				"turn.prompt",
				intent.scope,
				intent.operationRef,
				JSON.stringify(receipt),
			);
			return receipt;
		});
	}

	#releaseCloseOperation(sessionId: string): void {
		for (const operation of ["session.close", "session.close_if_idle"] as const) {
			const previous = this.#database.bindings.brokerOperation(this.#authority, operation, sessionId);
			if (previous) this.#releaseOperation(previous);
		}
	}

	#createRotations(originKey: string): number {
		const raw = this.#database.core.metaGet(createRotationMetaKey(originKey));
		const value = raw === undefined ? Number.NaN : Number(raw);
		return Number.isSafeInteger(value) && value >= 0 ? value : 0;
	}

	#resetCreateRotations(originKey: string): void {
		this.#database.core.metaSet(createRotationMetaKey(originKey), "0");
		this.#database.core.metaDelete(createHoldMetaKey(originKey));
	}

	#createHold(originKey: string): { readonly untilMs: number; readonly strikes: number } | undefined {
		const match = /^(\d+):(\d+)$/.exec(this.#database.core.metaGet(createHoldMetaKey(originKey)) ?? "");
		if (!match) return undefined;
		const untilMs = Number(match[1]);
		const strikes = Number(match[2]);
		return Number.isSafeInteger(untilMs) && Number.isSafeInteger(strikes) ? { untilMs, strikes } : undefined;
	}

	/** Hold `session.create` for this origin; every consecutive hold doubles the wait. */
	#holdCreate(originKey: string): void {
		const strikes = (this.#createHold(originKey)?.strikes ?? 0) + 1;
		const holdMs = Math.min(CREATE_HOLD_BASE_MS * 2 ** Math.min(strikes - 1, 16), CREATE_HOLD_MAX_MS);
		this.#database.core.metaSet(createHoldMetaKey(originKey), `${this.#now() + holdMs}:${strikes}`);
	}

	#createChain: Promise<unknown> = Promise.resolve();

	/** Wait for the broker to index a created session; broker outages must reach the caller's readiness retry. */
	async #awaitIndexed(sessionId: string, repo: string): Promise<InspectedLiveness | undefined> {
		this.#assertOwned({ sessionId, repo });
		const deadline = this.#now() + SESSION_READY_TIMEOUT_MS;
		let lastCode: string | undefined;
		for (;;) {
			try {
				const state = await this.#readLiveness({ sessionId, repo });
				// A dead row that is not exclusive to this session proves nothing: keep asking.
				if (!state.disowned && state.live !== false && state.unprovenDead !== true) return state;
				lastCode = state.disowned ? "session_unavailable" : "not_live";
			} catch (error) {
				if (error instanceof BrokerAuthorityError || isCliQueueTimeout(error) || isBrokerUnavailable(error))
					throw error;
				const code = sdkErrorCode(error);
				if (!isSessionGoneCode(code)) return;
				lastCode = code;
			}
			if (this.#now() >= deadline) throw new SessionReadinessTimeoutError(sessionId, lastCode);
			await this.#sleep(SESSION_READY_POLL_MS);
		}
	}

	/** Cold creates are serialized per agent dir: parallel launches starve gjc's lifecycle launcher. */
	#createSession(idempotencyKey: string, requestJson: string): Promise<{ readonly sessionId?: unknown }> {
		const run = this.#createChain.then(async () => await this.#createSessionUnserialized(idempotencyKey, requestJson));
		this.#createChain = run.then(
			() => undefined,
			() => undefined,
		);
		return run;
	}

	async #createSessionUnserialized(
		idempotencyKey: string,
		requestJson: string,
	): Promise<{ readonly sessionId?: unknown }> {
		try {
			return parseEnvelope<{ sessionId?: unknown }>(
				await this.#cli([
					"sdk",
					"session",
					"raw",
					"global",
					"--op",
					"session.create",
					"--idempotency-key",
					idempotencyKey,
					"--json-input",
					requestJson,
				]),
				"session.create",
			);
		} catch (error) {
			throw sanitizeSdkFailure(error);
		}
	}

	/**
	 * Raw liveness judged on the broker envelope. `disowned` means the broker
	 * rejects the id, rather than merely reporting a host that is not live.
	 * `activity` is the host's own `{state, at}` when inspect reports one.
	 * External probes keep transient failures unknown; resume/readiness use the
	 * strict helper so broker outages remain retryable.
	 */
	async liveness(input: { sessionId: string; repo: string; queueTimeoutMs?: number }): Promise<SessionLiveness> {
		try {
			return await this.#readLiveness(input);
		} catch (error) {
			if (error instanceof BrokerAuthorityError) throw error;
			return { live: undefined, disowned: isSessionGoneCode(sdkErrorCode(error)) };
		}
	}

	async exitReceipt(input: SessionExitReceiptFilter): Promise<SessionExitReceipt | undefined> {
		this.#assertOwned(input);
		if (!this.#exitReceiptsSupported()) return undefined;
		const { repo: _repo, ...filter } = input;
		const command = [
			"sdk",
			"session",
			"raw",
			"global",
			"--op",
			"session.exit_receipt",
			"--json-input",
			JSON.stringify(filter),
		];
		let result: CliResult;
		try {
			result = await this.#cli(command, { timeoutMs: 10_000 });
		} catch (error) {
			if (isUnsupportedOperationFailure(error)) {
				this.#markExitReceiptsUnsupported();
				return undefined;
			}
			throw error;
		}
		if (isUnsupportedOperationResult(result)) {
			this.#markExitReceiptsUnsupported();
			return undefined;
		}
		const parsed = parseEnvelope<{ receipt?: unknown }>(result, "session.exit_receipt");
		return parseSessionExitReceipt(parsed?.receipt, input.sessionId);
	}

	async acknowledgeExitReceipt(input: { sessionId: string; repo: string; receiptId: string }): Promise<boolean> {
		this.#assertOwned(input);
		if (!this.#exitReceiptsSupported()) return false;
		const command = [
			"sdk",
			"session",
			"raw",
			"global",
			"--op",
			"session.acknowledge_exit_receipt",
			"--json-input",
			JSON.stringify({ sessionId: input.sessionId, receiptId: input.receiptId }),
		];
		let result: CliResult;
		try {
			result = await this.#cli(command, { timeoutMs: 10_000 });
		} catch (error) {
			if (isUnsupportedOperationFailure(error)) {
				this.#markExitReceiptsUnsupported();
				return false;
			}
			throw error;
		}
		if (isUnsupportedOperationResult(result)) {
			this.#markExitReceiptsUnsupported();
			return false;
		}
		const parsed = parseEnvelope<{ acknowledged?: unknown }>(result, "session.acknowledge_exit_receipt");
		if (parsed?.acknowledged !== true)
			throw new SessionContractError("session exit receipt acknowledgement was not confirmed");
		return true;
	}

	#exitReceiptsSupported(): boolean {
		if (!gjcMaySupportSessionExitReceipts(this.#gjcVersion?.())) return false;
		return this.#exitReceiptsUnsupportedGeneration !== this.#brokerGeneration();
	}

	#markExitReceiptsUnsupported(): void {
		this.#exitReceiptsUnsupportedGeneration = this.#brokerGeneration();
	}

	/** Raw probe for recovery paths that must preserve broker-unavailable errors. */
	async #readLiveness(input: { sessionId: string; repo: string; queueTimeoutMs?: number }): Promise<InspectedLiveness> {
		this.#assertOwned(input);
		const result = await this.#cli(["sdk", "session", "inspect", input.sessionId], {
			timeoutMs: 10_000,
			queueTimeoutMs: input.queueTimeoutMs,
		});
		const envelope = JSON.parse(result.stdout) as {
			ok?: unknown;
			result?: {
				session?: {
					sessionId?: unknown;
					ambiguous?: unknown;
					live?: unknown;
					deleted?: unknown;
					pid?: unknown;
					locator?: { cwd?: unknown };
					activity?: { state?: unknown; at?: unknown };
					hostIncarnation?: unknown;
				};
			};
			error?: { code?: unknown; message?: unknown };
		};
		if (envelope.ok === false) {
			if (envelope.error?.code === "broker_unavailable")
				throw new GjcCliUnavailableError(
					sanitizeDiagnostic(typeof envelope.error.message === "string" ? envelope.error.message : "") ||
						"broker unavailable",
				);
			return { live: undefined, disowned: isSessionGoneCode(envelope.error?.code) };
		}
		if (result.exitCode !== 0 || envelope.ok !== true)
			throw new GjcCliUnavailableError("session inspect did not provide a successful envelope");
		const session = envelope.result?.session;
		// A dead row is proof only when it is exclusive to this session, as in #inspectHost.
		// The deleted marker is the same proof and carries the same fence: an ambiguous
		// or mismatched row says nothing about this session's other hosts.
		const exclusive = session?.sessionId === input.sessionId && session.ambiguous !== true;
		const unprovenDead = session?.live === false && !exclusive;
		const live = unprovenDead ? undefined : session?.live;
		const state = session?.activity?.state;
		const at = session?.activity?.at;
		const workspace = session?.locator?.cwd;
		const host = session?.hostIncarnation;
		const pid = session?.pid;
		return {
			live: typeof live === "boolean" ? live : undefined,
			disowned: false,
			...(unprovenDead ? { unprovenDead: true as const } : {}),
			...(session?.deleted === true && exclusive ? { deleted: true } : {}),
			...(typeof workspace === "string" ? { workspace } : {}),
			...(typeof host === "string" && /^[A-Za-z0-9:._-]{1,128}$/.test(host) ? { hostIncarnation: host } : {}),
			...(exclusive && typeof pid === "number" && Number.isSafeInteger(pid) && pid > 1 ? { hostPid: pid } : {}),
			...(typeof state === "string" && typeof at === "number" && Number.isFinite(at) && at > 0
				? { activity: { state, at } }
				: {}),
		};
	}

	async observerSnapshot(): Promise<ObserverSnapshot | undefined> {
		this.#database.bindings.assertAuthority(this.#authority);
		try {
			const result = await this.#cli(["sdk", "session", "list", "--scope", "all", "--attach-only", "--json"], {
				timeoutMs: OBSERVER_SNAPSHOT_TIMEOUT_MS,
				queueTimeoutMs: OBSERVER_SNAPSHOT_TIMEOUT_MS,
				priority: "background",
				maxStdoutBytes: MAX_SNAPSHOT_BYTES,
			});
			this.#database.bindings.assertAuthority(this.#authority);
			return result.exitCode === 0 ? parseObserverSnapshot(result.stdout) : undefined;
		} catch (error) {
			if (error instanceof BrokerAuthorityError) throw error;
			return undefined;
		}
	}

	availableTailSlots(): number {
		return this.#tailRunner.availableSlots;
	}

	async inspect(input: { sessionId: string; repo: string }): Promise<BrokerSession | undefined> {
		this.#assertOwned(input);
		return await this.#safe(async () => await inspectSession(this.#controller(input.repo), input.sessionId));
	}

	async hostExited(input: { sessionId: string; repo: string }): Promise<boolean> {
		try {
			this.#assertOwned(input);
			const host = await this.#inspectHost(input);
			// An ambiguous row is one of several hosts claiming the session; its pid speaks for no other.
			// A failed (nonzero) inspect invocation is never exit evidence, whatever its stdout says.
			return (
				host.ok &&
				host.succeeded &&
				host.exclusive &&
				host.pid !== undefined &&
				(await processCommand(host.pid)).outcome === "gone"
			);
		} catch (error) {
			if (error instanceof BrokerAuthorityError) throw error;
			return false;
		}
	}

	async #sessionCgroupManager(): Promise<SessionCgroupManager | undefined> {
		if (this.#fixedSessionCgroups !== undefined) return this.#fixedSessionCgroups;
		this.#discoveredSessionCgroups ??= SessionCgroupManager.discover({ platform: this.#platform }).catch(
			() => undefined,
		);
		return await this.#discoveredSessionCgroups;
	}

	/** Reports whether this host can prove writer containment, never a bypass. */
	async sessionContainmentStatus(): Promise<SessionContainmentStatus> {
		return sessionContainmentStatus(await this.#sessionCgroupManager(), this.#platform);
	}

	/**
	 * Places a work-lane session host and its current descendants inside the
	 * session's dedicated cgroup. Best-effort at bind time: when the kernel
	 * boundary cannot be established (non-Linux, unwritable delegation, no host
	 * pid), no record is persisted and reclamation fails closed later.
	 */
	async #ensureWorkSessionContainment(
		binding: SessionBinding,
		hostPid: number | undefined,
		allowEstablish: boolean,
	): Promise<void> {
		if (!binding.originKey.startsWith("work/task/")) return;
		const metaKey = sessionCgroupMetaKey(this.#authority.canonicalAgentDir, binding.sessionId);
		const existing = parseSessionCgroupRecord(this.#database.core.metaGet(metaKey));
		const dropRecord = () => {
			if (existing !== undefined) this.#database.core.metaDelete(metaKey);
		};
		try {
			const manager = await this.#sessionCgroupManager();
			if (manager === undefined || hostPid === undefined || hostPid === process.pid) {
				dropRecord();
				return;
			}
			const inspection = await processCommand(hostPid);
			if (inspection.outcome !== "live" || /\b(broker|daemon)-internal\b/.test(inspection.command)) {
				dropRecord();
				return;
			}
			// Retrospective enrollment of an already-running host cannot prove an
			// escaped pre-upgrade or failed-containment worker was ever inside the
			// boundary. Only a fresh launch (or an already persisted launch proof)
			// may establish containment evidence.
			if (existing === undefined && !allowEstablish) return;
			const scopeToken = workLaneScopeToken(this.#authority.canonicalAgentDir, binding.originKey);
			const record = await manager.contain({
				identity: sessionCgroupIdentity(this.#authority.canonicalAgentDir, binding.sessionId),
				hostPid,
				...(existing === undefined ? {} : { existing }),
				scope: { envName: WORK_LANE_SCOPE_ENV, envValue: scopeToken },
			});
			if (record !== undefined) this.#database.core.metaSet(metaKey, JSON.stringify(record));
			else dropRecord();
		} catch (error) {
			if (error instanceof BrokerAuthorityError) throw error;
			// Fail-closed proof remains absent; bind itself stays usable.
			dropRecord();
		}
	}

	/**
	 * OS-enforced writer containment proof for a broker-hosted work-lane
	 * session: the host was migrated into a dedicated cgroup v2 boundary at
	 * launch, the boundary is the same persisted kernel object, the current
	 * host pid (when still live) belongs to it, and cgroup.kill plus
	 * cgroup.events prove it terminated empty. Any missing, unwritable,
	 * replaced, or unpopulated boundary returns false fail-closed.
	 */
	async hostWritersContainmentProven(input: {
		sessionId: string;
		repo: string;
		paths?: readonly string[];
	}): Promise<boolean> {
		try {
			const binding = this.#database.bindings.assertOwnedSession(input.sessionId, input.repo, this.#authority);
			if (!binding.originKey.startsWith("work/task/")) return false;
			const manager = await this.#sessionCgroupManager();
			if (manager === undefined) return false;
			const metaKey = sessionCgroupMetaKey(this.#authority.canonicalAgentDir, input.sessionId);
			const record = parseSessionCgroupRecord(this.#database.core.metaGet(metaKey));
			if (record === undefined || !(await manager.verify(record))) return false;
			const host = await this.#inspectHost({ sessionId: input.sessionId });
			if (!host.ok) {
				if (!isSessionGoneCode(host.code)) return false;
			} else {
				if (!host.succeeded || !host.exclusive) return false;
				if (host.pid !== undefined) {
					const inspection = await processCommand(host.pid);
					if (inspection.outcome === "unreadable") return false;
					if (inspection.outcome === "live" && !(await manager.isMember(record, host.pid))) return false;
				} else if (host.live === true) return false;
			}
			return await manager.terminateAndVerify(record);
		} catch (error) {
			if (error instanceof BrokerAuthorityError) throw error;
			return false;
		}
	}

	async releaseSessionContainment(input: { sessionIds: readonly string[] }): Promise<void> {
		try {
			const manager = await this.#sessionCgroupManager();
			if (manager === undefined) return;
			for (const sessionId of input.sessionIds) {
				const metaKey = sessionCgroupMetaKey(this.#authority.canonicalAgentDir, sessionId);
				const record = parseSessionCgroupRecord(this.#database.core.metaGet(metaKey));
				if (record === undefined) continue;
				// The record is the durable proof until the boundary is gone; a failed
				// removal leaves both for the next reclamation pass to retry.
				if (!(await manager.release(record))) continue;
				this.#database.core.metaDelete(metaKey);
			}
		} catch (error) {
			if (error instanceof BrokerAuthorityError) throw error;
			// A missing boundary, unwritable cgroupfs, or authority failure leaves the
			// records intact; cleanup is best effort after durable reclamation.
		}
	}

	async hostWritersExcluded(input: { sessionId: string; repo: string; paths?: readonly string[] }): Promise<boolean> {
		try {
			const binding = this.#database.bindings.assertOwnedSession(input.sessionId, input.repo, this.#authority);
			// The hosted process gets a per-session containment scope at launch. Without
			// that scope proof this host cannot positively exclude detached writers.
			if (!binding.originKey.startsWith("work/task/")) return false;
			const scope = workLaneScopeToken(this.#authority.canonicalAgentDir, binding.originKey);
			const host = await this.#inspectHost(input);
			if (!host.ok || !host.succeeded || !host.exclusive || host.pid === undefined) return false;
			if ((await processCommand(host.pid)).outcome !== "gone") return false;
			return await hostWritersContained(host.pid, scope, [binding.repo, ...(input.paths ?? [])], {
				...(this.#processRows === undefined ? {} : { processRows: this.#processRows }),
			});
		} catch (error) {
			if (error instanceof BrokerAuthorityError) throw error;
			return false;
		}
	}

	async #inspectHost(input: {
		sessionId: string;
	}): Promise<
		| { ok: true; pid: number | undefined; live: boolean | undefined; exclusive: boolean; succeeded: boolean }
		| { ok: false; code: string | undefined }
	> {
		const result = await this.#cli(["sdk", "session", "inspect", input.sessionId], { timeoutMs: 10_000 });
		const envelope = JSON.parse(result.stdout) as {
			ok?: unknown;
			result?: { session?: { sessionId?: unknown; pid?: unknown; live?: unknown; ambiguous?: unknown } };
			error?: { code?: unknown; message?: unknown };
		};
		if (envelope.ok !== true) return { ok: false, code: stableErrorCode(envelope.error?.code) };
		const session = envelope.result?.session;
		return {
			ok: true,
			pid:
				typeof session?.pid === "number" && Number.isSafeInteger(session.pid) && session.pid > 1
					? session.pid
					: undefined,
			live: typeof session?.live === "boolean" ? session.live : undefined,
			// The row names exactly this session and the broker flags no competing authority root.
			exclusive: session?.sessionId === input.sessionId && session.ambiguous !== true,
			succeeded: result.exitCode === 0,
		};
	}

	/**
	 * A retired session's host is this gateway's to end: the gateway created the
	 * session, rebound away from it, and nothing else will ever prompt it again.
	 * Left alone, every `/new`, `/reset` and session-gone rebind leaked one live
	 * `session-host-internal` that kept polling the model provider (live,
	 * 2026-09-18: 5 orphaned hosts of 31 live sessions sharing one API key,
	 * every turn queued behind them). The SDK offers no close op
	 * (`session.close` is prohibited through the session CLI), so the pid the
	 * broker reports for the session is signalled directly - after proving it is
	 * a session host and not the shared daemon/broker.
	 */
	async terminateHost(input: {
		sessionId: string;
		repo: string;
		shouldTerminate?: () => boolean | Promise<boolean>;
	}): Promise<TerminateHostOutcome> {
		// Termination waits through its signal grace, so a sweep hands its turn to
		// the next origin; the inspect and guard reads stay sweep reads.
		return await sweepHandOn(async () => await this.#terminateHost(input));
	}

	async #terminateHost(input: {
		sessionId: string;
		repo: string;
		shouldTerminate?: () => boolean | Promise<boolean>;
	}): Promise<TerminateHostOutcome> {
		this.#assertOwned(input);
		const finalGuardRefusal = async () => {
			if (!input.shouldTerminate) return undefined;
			try {
				return (await input.shouldTerminate())
					? undefined
					: ({ outcome: "refused", reason: "termination_guard_rejected" } as const);
			} catch (error) {
				return { outcome: "refused", reason: `termination_guard_failed:${sanitizeDiagnostic(String(error))}` } as const;
			}
		};
		const signaledHost = this.#signaledHosts.get(input.sessionId);
		if (signaledHost) return await this.#checkSignaledHost(input, signaledHost, finalGuardRefusal);
		let pid: number | undefined;
		let live: boolean | undefined;
		try {
			const host = await this.#inspectHost(input);
			if (!host.ok) {
				const code = host.code;
				return isSessionGoneCode(code)
					? { outcome: "refused", reason: "inspect_failed:session_gone_without_process_identity" }
					: { outcome: "refused", reason: `inspect_failed:${code ?? "invalid_envelope"}` };
			}
			pid = host.pid;
			live = host.live;
		} catch (error) {
			if (error instanceof BrokerAuthorityError) throw error;
			return isSessionGoneCode(sdkErrorCode(error))
				? { outcome: "refused", reason: "inspect_failed:session_gone_without_process_identity" }
				: { outcome: "refused", reason: `inspect_failed:${sanitizeDiagnostic(String(error))}` };
		}
		if (live === false) {
			if (pid === undefined) return { outcome: "refused", reason: "inspect_incomplete:missing_host_pid" };
			const deadCheck = await processCommand(pid);
			if (deadCheck.outcome === "gone") return { outcome: "already_gone" };
			if (deadCheck.outcome === "unreadable")
				return { outcome: "refused", reason: `process_inspection_failed:${deadCheck.reason}` };
			return { outcome: "refused", reason: "session_not_live_but_process_live" };
		}
		if (pid === undefined || live !== true)
			return { outcome: "refused", reason: "inspect_incomplete:missing_live_host_identity" };
		const inspection = await processCommand(pid);
		if (inspection.outcome === "gone") return { outcome: "already_gone" };
		if (inspection.outcome === "unreadable")
			return { outcome: "refused", reason: `process_inspection_failed:${inspection.reason}` };
		const command = inspection.command;
		// The only process shape this gateway may end. The broker, daemon, and anything else are someone else's.
		if (!/\bsdk session-host-internal\b/.test(command) || /\b(broker|daemon)-internal\b/.test(command))
			return { outcome: "not_a_host", pid, command: command.slice(0, 160) };
		const refusal = await finalGuardRefusal();
		if (refusal) return refusal;
		const revalidated = await processCommand(pid);
		if (revalidated.outcome === "gone") return { outcome: "already_gone" };
		if (revalidated.outcome === "unreadable")
			return { outcome: "refused", reason: `process_inspection_failed:${revalidated.reason}` };
		if (
			revalidated.identity !== inspection.identity ||
			revalidated.context !== inspection.context ||
			revalidated.command !== command
		)
			return { outcome: "refused", reason: "process_identity_changed" };
		try {
			process.kill(pid, "SIGTERM");
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code === "ESRCH") return { outcome: "already_gone" };
			return { outcome: "refused", reason: `kill_failed:${(error as NodeJS.ErrnoException).code ?? "unknown"}` };
		}
		const signaled = {
			pid,
			identity: revalidated.identity,
			command: revalidated.command,
			signaledAtMs: Date.now(),
		};
		this.#signaledHosts.set(input.sessionId, signaled);
		const gracefulExit = await waitForProcessExit(pid, revalidated, HOST_SIGTERM_GRACE_MS);
		if (gracefulExit === "exited") {
			this.#signaledHosts.delete(input.sessionId);
			return { outcome: "terminated", pid };
		}
		if (gracefulExit === "changed" || gracefulExit === "unreadable") return { outcome: "terminating", pid };

		const escalationRefusal = await finalGuardRefusal();
		if (escalationRefusal) {
			this.#signaledHosts.set(input.sessionId, {
				...signaled,
				escalationAfterMs: Date.now() + HOST_SIGTERM_ESCALATION_GRACE_MS,
			});
			return { outcome: "terminating", pid };
		}
		const beforeKill = await processCommand(pid);
		if (beforeKill.outcome === "gone") {
			this.#signaledHosts.delete(input.sessionId);
			return { outcome: "already_gone" };
		}
		if (beforeKill.outcome === "unreadable") return { outcome: "terminating", pid };
		if (
			beforeKill.identity !== inspection.identity ||
			beforeKill.context !== inspection.context ||
			beforeKill.command !== command
		)
			return { outcome: "terminating", pid };
		return await this.#signalKillAndConfirm(input.sessionId, signaled, beforeKill);
	}

	async #checkSignaledHost(
		input: { sessionId: string; shouldTerminate?: () => boolean | Promise<boolean> },
		expected: SignaledHost,
		finalGuardRefusal: () => Promise<{ readonly outcome: "refused"; readonly reason: string } | undefined>,
	): Promise<TerminateHostOutcome> {
		const inspection = await processCommand(expected.pid);
		if (inspection.outcome === "gone") {
			this.#signaledHosts.delete(input.sessionId);
			return { outcome: "already_gone" };
		}
		if (inspection.outcome === "unreadable")
			return { outcome: "refused", reason: `process_inspection_failed:${inspection.reason}` };
		if (inspection.identity !== expected.identity || inspection.command !== expected.command) {
			this.#signaledHosts.delete(input.sessionId);
			return { outcome: "already_gone" };
		}
		if (expected.killSentAtMs !== undefined)
			return await this.#signalKillAndConfirm(input.sessionId, expected, inspection);
		const now = Date.now();
		if (now - expected.signaledAtMs < HOST_SIGTERM_GRACE_MS) return { outcome: "terminating", pid: expected.pid };
		if (expected.escalationAfterMs !== undefined && now < expected.escalationAfterMs)
			return { outcome: "terminating", pid: expected.pid };
		if (expected.escalationAfterMs === undefined) {
			const refusal = await finalGuardRefusal();
			if (refusal) {
				this.#signaledHosts.set(input.sessionId, {
					...expected,
					escalationAfterMs: Date.now() + HOST_SIGTERM_ESCALATION_GRACE_MS,
				});
				return { outcome: "terminating", pid: expected.pid };
			}
		}
		return await this.#signalKillAndConfirm(input.sessionId, expected, inspection);
	}

	async #signalKillAndConfirm(
		sessionId: string,
		expected: SignaledHost,
		inspection: Extract<ProcessCommandInspection, { readonly outcome: "live" }>,
	): Promise<TerminateHostOutcome> {
		try {
			process.kill(expected.pid, "SIGKILL");
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code === "ESRCH") {
				this.#signaledHosts.delete(sessionId);
				return { outcome: "already_gone" };
			}
			this.#signaledHosts.set(sessionId, {
				...expected,
				escalationAfterMs: Date.now() + HOST_SIGTERM_ESCALATION_GRACE_MS,
			});
			return { outcome: "terminating", pid: expected.pid };
		}
		const killSent = { ...expected, killSentAtMs: Date.now() };
		this.#signaledHosts.set(sessionId, killSent);
		const forcedExit = await waitForProcessExit(expected.pid, inspection, HOST_SIGKILL_GRACE_MS);
		if (forcedExit === "exited") {
			this.#signaledHosts.delete(sessionId);
			return { outcome: "terminated", pid: expected.pid };
		}
		return { outcome: "terminating", pid: expected.pid };
	}

	/**
	 * Judged on the raw envelope (`liveness`), like every other liveness read:
	 * the normalized `inspect` is undefined for any session gjc >= 0.16.0
	 * reports, which made every resume fail as "saved authority unavailable".
	 */
	async resume(input: { sessionId: string; repo: string; originKey: string; epoch: number }): Promise<SessionBinding> {
		if (inSweep()) return await sweepControl(() => this.resume(input));
		this.#assertOwned(input);
		const resumable = (state: SessionLiveness) =>
			!state.disowned &&
			state.live !== undefined &&
			state.deleted !== true &&
			(state.workspace === undefined || state.workspace === input.repo);
		const existing = await this.#readLiveness(input);
		if (!resumable(existing))
			throw new Error(`cannot resume session ${input.sessionId}: saved authority is unavailable`);
		const launched = !existing.live;
		let resumeConflict = false;
		let liveHostPid = existing.hostPid;
		if (!existing.live) {
			// `session.resume` is a global lifecycle op, not a session control
			// (gjc broker/lifecycle.ts launchInput): it needs the workspace `cwd`
			// and the saved transcript `sessionPath`, which gjc itself verifies
			// belongs to that cwd and session id.
			const sessionPath = await locateSavedTranscript(this.#authority.canonicalAgentDir, input.sessionId);
			if (sessionPath === undefined)
				throw new Error(`cannot resume session ${input.sessionId}: no unique saved transcript`);
			this.#assertOwned(input);
			// A completed or pending close belongs to the old host incarnation.
			// Delete it before resume: the broker may create a new live host and
			// then lose the reply, leaving no safe window for post-resume cleanup.
			this.#releaseCloseOperation(input.sessionId);
			let failure: unknown;
			try {
				parseEnvelope(
					await this.#cli([
						"sdk",
						"session",
						"raw",
						"global",
						"--op",
						"session.resume",
						"--idempotency-key",
						sessionResumeKey(input.sessionId, input.epoch, existing.hostIncarnation),
						"--json-input",
						JSON.stringify({
							sessionId: input.sessionId,
							sessionPath,
							cwd: input.repo,
							...this.#launchEnvironment(input.originKey, input.epoch),
							readinessTimeoutMs: SESSION_CREATE_READINESS_MS,
						}),
					]),
					"session.resume",
				);
			} catch (error) {
				if (error instanceof BrokerAuthorityError) throw error;
				// A refused request never restored anything. Every other failure -
				// including the CLI's `operation_failed` (outcome unknown), which is
				// also how it reports a broker invalid_input - is settled by inspect.
				// An idempotency conflict is different: an earlier request under this
				// key (for example a base-version resume without lane env) may have
				// completed and made the session live. Let the post-request liveness
				// read reconcile that host before the caller considers replacement.
				if (sdkErrorCode(error) === "invalid_input") throw sanitizeSdkFailure(error);
				failure = error;
			}
			const resumed = await this.#readLiveness(input);
			if (!resumable(resumed) || resumed.live !== true) {
				if (failure !== undefined && sdkErrorCode(failure) === "idempotency_conflict") {
					// The conflicting request did not run; a prior request under this key
					// may still have left a host behind. Until liveness proves the session
					// dead (or gone), replacing it could orphan that host.
					if (resumed.live !== false && !resumed.disowned && resumed.deleted !== true)
						throw new GjcCliUnavailableError(`session.resume conflict for ${input.sessionId} has unresolved liveness`);
					console.info(
						`session_resume_conflict_reconciled origin=${input.originKey} epoch=${input.epoch} session=${input.sessionId} live=${resumed.live}`,
					);
				}
				if (failure !== undefined) throw sanitizeSdkFailure(failure);
				throw new Error(`session.resume did not restore live authority for ${input.sessionId}`);
			}
			if (failure !== undefined && sdkErrorCode(failure) === "idempotency_conflict") {
				resumeConflict = true;
				console.info(
					`session_resume_conflict_reconciled origin=${input.originKey} epoch=${input.epoch} session=${input.sessionId} live=true`,
				);
			}
			liveHostPid = resumed.hostPid;
		}
		// A conflict means the live host came from an earlier request under this key,
		// which may predate principal-token delivery. Do not claim the token reached it.
		if (launched && !resumeConflict) this.#markSessionPrincipalDelivered(input.originKey, input.epoch, input.sessionId);
		this.#resetCreateRotations(input.originKey);
		this.#releaseCloseOperation(input.sessionId);
		const binding = { sessionId: input.sessionId, originKey: input.originKey, epoch: input.epoch, repo: input.repo };
		await this.#ensureWorkSessionContainment(binding, liveHostPid, false);
		return binding;
	}

	async ensureSessionPrincipal(input: {
		sessionId: string;
		repo: string;
		originKey: string;
		epoch: number;
	}): Promise<void> {
		if (inSweep()) return await sweepControl(() => this.ensureSessionPrincipal(input));
		this.#assertOwned(input);
		if (this.#sessionPrincipalDelivered(input.originKey, input.epoch, input.sessionId)) return;
		const existing = await this.#readLiveness(input);
		if (
			existing.disowned ||
			existing.deleted === true ||
			(existing.workspace !== undefined && existing.workspace !== input.repo)
		)
			throw new Error(`cannot refresh session ${input.sessionId}: saved authority is unavailable`);
		if (existing.live === true) {
			await this.#refreshLiveSessionPrincipal(input);
			return;
		}
		if (existing.live === false) {
			await this.resume(input);
			if (!this.#sessionPrincipalDelivered(input.originKey, input.epoch, input.sessionId))
				throw new Error(`session ${input.sessionId} resume did not deliver its principal credential`);
			return;
		}
		throw new Error(`cannot verify session ${input.sessionId} principal delivery: host liveness is unknown`);
	}

	/**
	 * A pre-feature live host cannot receive the credential without a new launch:
	 * close it only while idle, then resume it with the current launch environment.
	 */
	async #refreshLiveSessionPrincipal(input: {
		sessionId: string;
		repo: string;
		originKey: string;
		epoch: number;
	}): Promise<SessionBinding> {
		let closed = false;
		try {
			await this.#closeSessionOperation(input.sessionId, true);
			closed = true;
		} catch (error) {
			if (error instanceof BrokerAuthorityError) throw error;
			// An idle-fenced busy refusal leaves the live host intact; hold until it can refresh.
			if (!isRefusedOutcome(error)) throw error;
		}
		if (!closed)
			throw new Error(
				`session ${input.sessionId} principal refresh was refused by the live host; holding until it is idle`,
			);
		const binding = await this.resume(input);
		if (!this.#sessionPrincipalDelivered(input.originKey, input.epoch, input.sessionId))
			throw new Error(`session ${input.sessionId} resume did not deliver its principal credential`);
		return binding;
	}

	async send(input: SessionSendInput, observe: RequestObservation = observeWithoutDeadline): Promise<SendReceipt> {
		if (inSweep()) return await sweepControl(() => this.send(input, observe));
		this.#assertOwned(input);
		assertValidOpRef(input.opRef);
		if (input.text.trim().length === 0) throw new OpRefError("prompt text must not be empty");
		if (input.sendDeadlineAtMs !== undefined && this.#now() >= input.sendDeadlineAtMs)
			throw new PromptSubmissionDeadlineExpiredError();
		const text = renderPrompt(input.systemPreamble, input.text);
		// `turn.prompt` is not idempotent at the broker (a reused clientRef is
		// refused), so the gateway journals it: intent before the relay call,
		// receipt after. Completed acceptance returns the stored receipt; only
		// a durable busy refusal can be re-armed for another submission. Pending
		// intents reconcile the same clientRef and never resend on unknown.
		// The hash covers every field that shapes the turn, so an op ref reused
		// with the same text but another preamble or model is a different prompt.
		// `holdAwaitedJobs` is a fixed property of the calling path (work lane), not
		// part of the prompt, so a replayed intent still matches across an upgrade.
		const promptIdentity = input.images?.length
			? [input.text, input.systemPreamble ?? null, input.model ?? null, input.images]
			: [input.text, input.systemPreamble ?? null, input.model ?? null];
		const requestJson = JSON.stringify({
			prompt: createHash("sha256").update(JSON.stringify(promptIdentity)).digest("hex"),
		});
		const intent = this.#beginOperation(
			"turn.prompt",
			JSON.stringify([input.sessionId, input.opRef]),
			input.opRef,
			() => requestJson,
		);
		if (intent.requestJson !== requestJson)
			throw new OpRefError(`op ref ${input.opRef} was already used for a different prompt`);
		if (intent.state === "complete" && !isBrokerPromptBusyRefusal(intent))
			return JSON.parse(intent.resultJson!) as SendReceipt;
		let relay: TailHandle;
		try {
			relay =
				input.relay ?? (await this.attachTail({ sessionId: input.sessionId, brokerGeneration: 0, repo: input.repo }));
		} catch (error) {
			// A fresh intent has not reached turn.prompt when its relay cannot be
			// attached. Remove it so a retry can submit rather than reconciling a
			// clientRef that was never sent.
			if (!intent.resumed) this.#releaseOperation(intent);
			throw error;
		}
		try {
			const receipt =
				intent.resumed && !isBrokerPromptBusyRefusal(intent)
					? await observe(() => this.#acceptedPrompt(input, relay))
					: await this.#submitPrompt(input, relay, intent, text, observe);
			return this.#completePromptOperation(intent, receipt);
		} finally {
			if (!input.relay) await relay.close();
		}
	}

	/** The receipt of a prompt the broker already accepted under this clientRef. */
	async #acceptedPrompt(input: SessionSendInput, relay: TailHandle): Promise<SendReceipt> {
		const report = await this.status({ sessionId: input.sessionId, repo: input.repo, opRef: input.opRef, relay });
		if (report.status.status === "unknown")
			throw new GjcCliError(`prompt ${input.opRef} status is unknown; refusing to resend`, 0, "", {
				code: "operation_uncertain",
				opRef: input.opRef,
			});
		console.info(
			`session_prompt_replayed session=${input.sessionId} opRef=${input.opRef} status=${report.status.status}`,
		);
		return {
			sessionId: input.sessionId,
			operationRef: input.opRef,
			...(report.status.commandId ? { commandId: report.status.commandId } : {}),
			...(report.status.turnId ? { turnId: report.status.turnId } : {}),
			acceptedAt: new Date(report.status.acceptedAt ?? this.#now()).toISOString(),
			taskKey: "gateway",
		};
	}

	async #submitPrompt(
		input: SessionSendInput,
		relay: TailHandle,
		intent: BrokerOperationRecord,
		text: string,
		observe: RequestObservation,
	): Promise<SendReceipt> {
		if (input.model) {
			try {
				await observe(() => this.setModel({ sessionId: input.sessionId, repo: input.repo, selection: input.model! }));
			} catch (error) {
				// Model selection is preflight: no turn.prompt was issued yet.
				if (!isBrokerPromptBusyRefusal(intent)) this.#releaseOperation(intent);
				throw error;
			}
		}
		const holdAwaitedJobs = input.holdAwaitedJobs === true && this.#conditionalAbortSupported();
		if (input.holdAwaitedJobs === true && !holdAwaitedJobs)
			console.error(
				`session_hold_awaited_jobs_withheld session=${input.sessionId} reason=conditional_abort_unsupported`,
			);
		// The prompt is submitted on the session's resident relay so that the
		// connection OWNS the turn: the host streams the turn's content only to
		// the connection that submitted it. A caller without a relay gets one
		// for the duration of the send.
		const stallMs = input.busyStallMs ?? DEFAULT_SESSIONS_BUSY_STALL_MS;
		// A configured stall bound is always reachable: the busy wait outlasts it
		// by one sample, so a wedged host is replaced rather than requeued forever.
		const configuredDeadline =
			this.#now() +
			Math.max(
				input.busyWaitMs ?? DEFAULT_BUSY_WAIT_MS,
				input.busyStallMs === undefined ? 0 : input.busyStallMs + BUSY_PROGRESS_SAMPLE_MS,
			);
		const deadline =
			input.sendDeadlineAtMs === undefined ? configuredDeadline : Math.min(configuredDeadline, input.sendDeadlineAtMs);
		let waited = false;
		let submission = intent;
		let lastBusyError: unknown;
		// Progress evidence while the host refuses with `busy` (#687): a host that
		// claims to be busy but never moves its activity stamp or transcript is
		// wedged, and waiting it out would block the origin until the deadline.
		let progress: string | undefined;
		let progressAt = this.#now();
		let nextSampleAt = 0;
		const deadlineExpired = () => input.sendDeadlineAtMs !== undefined && this.#now() >= input.sendDeadlineAtMs;
		const throwDeadlineExpired = (retryingBusy: boolean): never => {
			// A premature expiry must never look like a possibly accepted prompt:
			// a fresh intent is dropped, while a busy-retry keeps its authenticated
			// refusal even after the journal was re-armed for the next write.
			if (retryingBusy) this.#completeOperation(submission, BROKER_PROMPT_BUSY_REFUSAL);
			else this.#releaseOperation(intent);
			if (lastBusyError !== undefined) throw lastBusyError;
			throw new PromptSubmissionDeadlineExpiredError();
		};
		for (;;) {
			const retryingBusy = isBrokerPromptBusyRefusal(submission);
			if (deadlineExpired()) throwDeadlineExpired(retryingBusy);
			if (retryingBusy) {
				// Never rearm a refusal after expiry. Once armed, the journal
				// requires a write attempt even if the observation budget runs out.
				await observe(() => Promise.resolve());
				if (deadlineExpired()) throwDeadlineExpired(true);
				submission = this.#database.transaction((tx) =>
					this.#database.bindings.rearmBrokerPromptOperation(tx, this.#authority, submission),
				);
				if (submission.state === "complete") return JSON.parse(submission.resultJson!) as SendReceipt;
				if (submission.resumed) return await observe(() => this.#acceptedPrompt(input, relay));
			}
			try {
				this.#database.bindings.assertAuthority(this.#authority);
			} catch (error) {
				this.#releaseOperation(intent);
				throw error;
			}
			if (deadlineExpired()) throwDeadlineExpired(retryingBusy);
			let response: RelayResponse;
			try {
				response = await observe(async () => {
					// Relay bound_ready waits can span the submission deadline; recheck
					// after readiness and again at the write fence.
					await relay.ready;
					if (deadlineExpired()) throw new PromptSubmissionDeadlineExpiredError();
					return await relay.control(
						"turn.prompt",
						{
							text,
							clientRef: input.opRef,
							...(input.images?.length ? { images: input.images } : {}),
							...(holdAwaitedJobs ? { holdAwaitedJobs: true } : {}),
						},
						{
							beforeWrite: () => {
								if (deadlineExpired()) throw new PromptSubmissionDeadlineExpiredError();
								input.beforeWrite?.();
							},
							onPayloadTooLarge: input.onPayloadTooLarge,
							...(input.systemPreambleWithoutRebuild !== undefined
								? { promptTextWithoutRebuild: renderPrompt(input.systemPreambleWithoutRebuild, input.text) }
								: {}),
							onRebuildOmitted: input.onRebuildOmitted,
						},
					);
				}, "dispatch");
			} catch (error) {
				if (error instanceof PromptSubmissionDeadlineExpiredError) throwDeadlineExpired(retryingBusy);
				// The retry never reached the host (relay gone before the frame was
				// written, e.g. the host exited while we waited): the authenticated
				// busy refusal still stands, so the op stays provably unadmitted (#689).
				if (retryingBusy && isUnwrittenRelayRequest(error))
					this.#completeOperation(submission, BROKER_PROMPT_BUSY_REFUSAL);
				else if (isUnwrittenRelayRequest(error)) this.#releaseOperation(submission);
				throw error;
			}
			this.#database.bindings.assertAuthority(this.#authority);
			if (response.ok) {
				const result = recordOf(response.result) ?? {};
				const receipt = recordOf(result.receipt) ?? result;
				return {
					sessionId: input.sessionId,
					operationRef: input.opRef,
					...(typeof receipt.commandId === "string" ? { commandId: receipt.commandId } : {}),
					...(typeof receipt.turnId === "string" ? { turnId: receipt.turnId } : {}),
					acceptedAt: new Date(this.#now()).toISOString(),
					taskKey: "gateway",
				};
			}
			const error = relayFailure("turn.prompt", response);
			const code = envelopeErrorCode(error.details);
			// The broker answered: nothing was accepted under this clientRef, so the
			// intent is dropped. A conflict means the ref is held by an op the broker
			// knows, which only a later reconcile may resolve; it stays pending.
			if (code === CLIENT_REF_CONFLICT_CODE)
				throw new OpRefRejectedError(input.opRef, CLIENT_REF_CONFLICT_CODE, error.details);
			if (code === MODEL_NOT_SELECTED_CODE) {
				this.#releaseOperation(intent);
				throw new ModelNotSelectedError(input.opRef);
			}
			// `busy` is occupancy, not failure: the prompt was never accepted and
			// the op-ref is still unused. Wait for the session to go idle
			// (bounded) and resend under the same op-ref before giving up.
			if (!isSessionBusy(error)) {
				this.#releaseOperation(submission);
				throw error;
			}
			// Preserve the authenticated non-acceptance before deliberately waiting.
			// A crash here must not look like a possibly accepted submission.
			lastBusyError = error;
			this.#completeOperation(submission, BROKER_PROMPT_BUSY_REFUSAL);
			const sampledAt = this.#now();
			if (sampledAt >= nextSampleAt) {
				nextSampleAt = sampledAt + BUSY_PROGRESS_SAMPLE_MS;
				const sample = await observe(() => this.#busyProgress(input));
				// An incomplete sample is not evidence of a stall: restart the clock.
				if (sample === undefined || sample !== progress) {
					progress = sample;
					progressAt = sampledAt;
				} else if (sampledAt - progressAt >= stallMs)
					throw new SessionBusyStalledError(input.sessionId, input.opRef, sampledAt - progressAt, sample);
			}
			if (this.#now() >= deadline) throw error;
			submission = { ...submission, state: "complete", resultJson: JSON.stringify(BROKER_PROMPT_BUSY_REFUSAL) };
			if (!waited) {
				waited = true;
				console.info(`session_busy_wait session=${input.sessionId} opRef=${input.opRef}`);
			}
			await observe(() => this.#sleep(BUSY_POLL_MS));
		}
	}

	/**
	 * Fingerprint of a busy host's progress: the inspect activity stamp AND the
	 * saved transcript's size/mtime. Both are required; with either unreadable
	 * the sample is undefined, so a stall is never concluded from partial
	 * evidence (a quiet long call may move only the part that could not be read).
	 */
	async busyProgress(input: { sessionId: string; repo: string; opRef?: string }): Promise<string | undefined> {
		return await this.#busyProgress(input);
	}

	async #busyProgress(input: { sessionId: string; repo: string; opRef?: string }): Promise<string | undefined> {
		const unavailable = (source: string, detail: string): undefined => {
			console.warn(
				`session_busy_probe_unavailable session=${input.sessionId} opRef=${input.opRef ?? "startup"} source=${source} detail=${sanitizeDiagnostic(detail)}`,
			);
			return undefined;
		};
		let activity: SessionActivity | undefined;
		try {
			activity = (await this.#readLiveness(input)).activity;
		} catch (error) {
			if (error instanceof BrokerAuthorityError) throw error;
			return unavailable("inspect", String(error));
		}
		if (!activity) return unavailable("inspect", "no activity stamp");
		const transcript = await locateSavedTranscript(this.#authority.canonicalAgentDir, input.sessionId);
		if (transcript === undefined) return unavailable("transcript", "saved transcript not located");
		try {
			const info = await stat(transcript);
			return `activity=${activity.state}@${activity.at} transcript=${info.size}@${Math.trunc(info.mtimeMs)}`;
		} catch (error) {
			return unavailable("transcript", String(error));
		}
	}
	promptIntentAbsent(input: { sessionId: string; repo: string; opRef: string }): boolean {
		this.#assertOwned(input);
		this.#database.bindings.assertAuthority(this.#authority);
		return (
			this.#database.bindings.brokerOperation(
				this.#authority,
				"turn.prompt",
				JSON.stringify([input.sessionId, input.opRef]),
			) === undefined
		);
	}
	promptRefusal(input: { sessionId: string; repo: string; opRef: string }): "busy" | undefined {
		this.#assertOwned(input);
		this.#database.bindings.assertAuthority(this.#authority);
		const intent = this.#database.bindings.brokerOperation(
			this.#authority,
			"turn.prompt",
			JSON.stringify([input.sessionId, input.opRef]),
		);
		return intent?.operationRef === input.opRef && isBrokerPromptBusyRefusal(intent) ? "busy" : undefined;
	}

	async steer(input: SessionSteerInput): Promise<void> {
		if (inSweep()) return await sweepControl(() => this.steer(input));
		this.#assertOwned(input);
		assertControlAllowed("turn.steer", { operatorApproval: true });
		if (input.text.trim().length === 0) throw new OpRefError("steer text must not be empty");
		const relay =
			input.relay ?? (await this.attachTail({ sessionId: input.sessionId, brokerGeneration: 0, repo: input.repo }));
		let response: RelayResponse;
		try {
			this.#database.bindings.assertAuthority(this.#authority);
			response = await relay.control(
				"turn.steer",
				{ text: input.text, clientRef: input.clientRef },
				input.beforeWrite ? { beforeWrite: input.beforeWrite } : undefined,
			);
			this.#database.bindings.assertAuthority(this.#authority);
		} finally {
			if (!input.relay) await relay.close();
		}
		if (!response.ok) {
			// Recognized control refusals are decisions; anything else keeps its
			// uncertain error contract (the steer may or may not have landed).
			const code = response.error?.code;
			if (
				code &&
				[
					"busy",
					"steer_refused",
					"invalid_params",
					"not_running",
					"no_active_turn",
					"client_ref_conflict",
					"session_not_found",
				].includes(code)
			)
				throw new GjcCliError("gjc sdk turn.steer refused acceptance", 0, "", { code, refused: true });
			throw relayFailure("turn.steer", response);
		}
		const body = workerRecord(response.result);
		// Synthetic negative receipts are not authoritative control rejections.
		if (body?.clientRef !== input.clientRef)
			throw new GjcCliError("gjc sdk turn.steer identity mismatch", 0, "", { code: "receipt_identity_mismatch" });
		if (body?.clientRef === input.clientRef && body.accepted === false && body.status === "rejected") {
			throw new GjcCliError("gjc sdk turn.steer rejected acceptance", 0, "", { code: "steer_refused", refused: true });
		}
		if (!isSteerAccepted(body))
			throw new GjcCliError("gjc sdk turn.steer acceptance unavailable", 0, "", { code: "receipt_identity_mismatch" });
	}

	async abortTurn(input: SessionAbortInput): Promise<SessionAbortOutcome> {
		if (inSweep()) return await sweepControl(() => this.abortTurn(input));
		this.#assertOwned(input);
		assertControlAllowed("turn.abort", { operatorApproval: true });
		// gjc's relay `turn.abort` in turn mode is owner-only; a reconnecting
		// relay is a different connection and gets `no_active_turn`. The broker
		// operator route injects the host's abort capability and overrides
		// connection ownership, so this abort lands after a relay reopen or
		// gateway recovery. The operator CLI requires --confirm. Scope `owned`
		// stops the awaited jobs too; scope `turn` would leave them running and
		// gjc could start a successor turn after this attempt has settled.
		// `turn: "stopped"` proves only the root turn stopped; the returned
		// `ownedWork` disposition (`stopped` vs `uncertain`) is the settlement
		// proof and belongs to the work-lane acknowledgement decision.
		//
		// The request also carries the expected turn and hold generation for the
		// host-side atomic conditional abort contract (gajae-code issue #8740).
		// Pinned gjc 0.23.3's C04 terminal turn.abort accepts only
		// mode/scope/operator, so it rejects this conditional request before any
		// effect. That specific refusal is returned as `conditionalUnsupported`;
		// callers must never retry with an unconditional abort.
		//
		// gjc durably records the outcome under the idempotency key, so the key
		// includes the caller's abort sequence: uncertain retries keep the same
		// sequence to replay, while a definitive no-effect reply or resumed hold
		// advances it so the next abort is a fresh gjc request.
		const key = `gw-held-wait-abort-${createHash("sha256")
			.update(`${input.sessionId}\u0000${input.opRef}\u0000${input.abortSeq}`)
			.digest("hex")}`;
		let result: unknown;
		try {
			result = parseEnvelope<unknown>(
				await this.#cli(
					[
						"sdk",
						"session",
						"raw",
						"control",
						input.sessionId,
						"--op",
						"turn.abort",
						"--json-input",
						JSON.stringify({
							mode: "terminal",
							scope: "owned",
							operator: true,
							expectedTurnId: input.expectedTurnId,
							expectedHoldGeneration: input.expectedHoldGeneration,
						}),
						"--confirm",
						"--idempotency-key",
						key,
					],
					{ timeoutMs: 30_000 },
				),
				"turn.abort",
			);
		} catch (error) {
			if (isConditionalAbortUnsupportedError(error)) return { aborted: false, conditionalUnsupported: true };
			throw error;
		}
		const body = workerRecord(result);
		if (body?.ok !== true || typeof body.turn !== "string")
			throw new GjcCliError("gjc sdk turn.abort receipt unavailable", 0, "", { code: "receipt_identity_mismatch" });
		const ownedWork = typeof body.ownedWork === "string" ? body.ownedWork : undefined;
		if (body.turn === "stopped") return { aborted: true, ...(ownedWork === undefined ? {} : { ownedWork }) };
		if (["no_active_turn", "no_effect", "no_store"].includes(body.turn)) return { aborted: false };
		throw new GjcCliError("gjc sdk turn.abort outcome uncertain", 0, "", { code: "abort_uncertain" });
	}

	async setModel(input: {
		sessionId: string;
		repo: string;
		selection: GjcModelSelection;
		relay?: TailHandle;
	}): Promise<{ readonly changed: boolean }> {
		if (inSweep()) return await sweepControl(() => this.setModel(input));
		this.#assertOwned(input);
		const selection = input.selection;
		if (typeof selection !== "string") {
			return await this.#overRelay(input, "model.profile.set", async (sdk) => {
				const activation = parseEnvelope<boolean | { changed?: unknown; id?: unknown }>(
					await sdk("control", "model.profile.set", { id: selection.preset }),
					"model.profile.set",
				);
				const changed = typeof activation === "boolean" ? activation : activation?.changed;
				if (typeof changed !== "boolean")
					throw new SessionContractError("model.profile.set succeeded without a changed receipt");
				return { changed };
			});
		}
		// `provider/model:level` is the gjc CLI selector; `model.set` accepts it but keeps the
		// session's thinking at `inherit`, so the level suffix was silently a no-op (2026-09-26:
		// `:xhigh` and `:low` produced identical reasoning budgets). Apply the level explicitly.
		const { model, thinking } = splitThinkingSuffix(selection);
		return await this.#overRelay(input, "model.set", async (sdk) => {
			const result = parseEnvelope<{ changed?: unknown } | undefined>(
				await sdk("control", "model.set", { id: model }),
				"model.set",
			);
			if (typeof result?.changed !== "boolean")
				throw new SessionContractError("model.set succeeded without a changed receipt");
			let thinkingChanged = false;
			try {
				if (thinking) thinkingChanged = await this.#setThinking(sdk, thinking);
			} catch (error) {
				// model.set already landed: a permanently refused thinking level is a
				// partial change, never a "not applied" answer for the whole selection.
				if (!isPermanentRefusal(error)) throw error;
				throw new ModelPartiallyAppliedError(modelRefusalCode(error));
			}
			return { changed: result.changed || thinkingChanged };
		});
	}

	async #setThinking(sdk: SdkTransport, level: string): Promise<boolean> {
		const applied = parseEnvelope<{ changed?: unknown } | undefined>(
			await sdk("control", "thinking.set", { level }),
			"thinking.set",
		);
		if (typeof applied?.changed !== "boolean")
			throw new SessionContractError("thinking.set succeeded without a changed receipt");
		return applied.changed;
	}

	async setServiceTier(input: {
		sessionId: string;
		repo: string;
		tier: GjcServiceTier;
		relay?: TailHandle;
	}): Promise<{ readonly changed: boolean }> {
		if (inSweep()) return await sweepControl(() => this.setServiceTier(input));
		this.#assertOwned(input);
		return await this.#overRelay(input, "service_tier.set", async (sdk) => {
			const result = parseEnvelope<{ changed?: unknown } | undefined>(
				await sdk("control", "service_tier.set", { tier: input.tier }),
				"service_tier.set",
			);
			if (typeof result?.changed !== "boolean")
				throw new SessionContractError("service_tier.set succeeded without a changed receipt");
			return { changed: result.changed };
		});
	}

	async status(input: {
		sessionId: string;
		repo: string;
		opRef: string;
		relay?: TailHandle;
		priority?: "interactive" | "background";
	}): Promise<StatusReport> {
		this.#assertOwned(input);
		// With a live relay the read is one round-trip on the owned connection;
		// without one (retired holds, work lanes, terminal recovery) the CLI's
		// `session status` performs the identical `turn.result` query.
		if (!input.relay)
			return await fetchOpState(this.#controller(input.repo, input.priority), input.sessionId, input.opRef);
		this.#database.bindings.assertAuthority(this.#authority);
		const response = await input.relay.query("turn.result", { kind: "prompt", clientRef: input.opRef });
		this.#database.bindings.assertAuthority(this.#authority);
		if (!response.ok) throw relayFailure("turn.result", response);
		const status = recordOf(response.result) ?? {};
		const raw = typeof status.status === "string" ? status.status : "unknown";
		return parseStatusReport({
			exitCode: 0,
			stdout: JSON.stringify({
				ok: true,
				result: {
					operationRef: input.opRef,
					status,
					summary: { completed: raw === "terminal_ok" || raw === "failed" },
				},
			}),
			stderr: "",
		});
	}

	async fetchWorkerOutput(input: WorkerOutputInput): Promise<WorkerOutputResult> {
		this.#assertOwned(input);
		if (workerOutputCancelled(input)) return { status: "unavailable", code: "cancelled" };
		if (!Number.isFinite(input.notBeforeMs) || !input.opRef) return { status: "unavailable", code: "invalid_evidence" };
		// Verified SDK Q26: turn.result carries invocation-owned content, not a
		// transcript summary. It is capped at 16 KiB and explicitly disallows
		// cursors. One bounded query replaces an unbounded transcript traversal;
		// truncated results are NOT silently promoted to complete original text.
		const read = async (): Promise<WorkerOutputResult> => {
			if (workerOutputCancelled(input)) return { status: "unavailable", code: "cancelled" };
			try {
				const raw = await this.#overRelay(
					input,
					"turn.result",
					async (sdk) =>
						await sdk("query", "turn.result", { kind: "prompt", clientRef: input.opRef }, { timeoutMs: 15_000 }),
				);
				return parseWorkerOutputResponse(input, raw, this.#now());
			} catch (error) {
				if (error instanceof BrokerAuthorityError) throw error;
				return workerOutputCancelled(input)
					? { status: "unavailable", code: "cancelled" }
					: { status: "absent", code: "transport_error" };
			}
		};
		// CliRunner has no AbortSignal transport contract. Cancel the consumer
		// immediately; the read-only subprocess retains its finite timeout and
		// its late result has no effects. Never invent an SDK cancellation flag.
		if (!input.signal) return await read();
		let onAbort!: () => void;
		const cancelled = new Promise<WorkerOutputResult>((resolve) => {
			onAbort = () => resolve({ status: "unavailable", code: "cancelled" });
			input.signal!.addEventListener("abort", onAbort, { once: true });
			if (input.signal!.aborted) onAbort();
		});
		try {
			return await Promise.race([read(), cancelled]);
		} finally {
			input.signal.removeEventListener("abort", onAbort);
		}
	}

	async queueEmpty(input: { sessionId: string; repo: string; relay?: TailHandle }): Promise<boolean> {
		this.#assertOwned(input);
		const result = await this.#overRelay(
			input,
			"queue.messages.list",
			async (sdk) => await sdk("query", "queue.messages.list", {}, { timeoutMs: 10_000 }),
		);
		const page = (JSON.parse(result.stdout) as { ok?: unknown; page?: { items?: unknown[]; complete?: unknown } }).page;
		return page !== undefined && Array.isArray(page.items) && page.items.length === 0 && page.complete === true;
	}

	async runningJobs(input: { sessionId: string; repo: string }): Promise<readonly RunningHostJob[]> {
		this.#assertOwned(input);
		const result = await this.#cli(
			["sdk", "session", "raw", "query", input.sessionId, "--query", "runtime.jobs.list", "--json-input", "{}"],
			{ timeoutMs: 10_000 },
		);
		return parseRunningJobs(result.stdout);
	}

	async turnRunning(input: { sessionId: string; repo: string; relay?: TailHandle }): Promise<boolean | undefined> {
		this.#assertOwned(input);
		const result = await this.#overRelay(
			input,
			"context.get",
			async (sdk) => await sdk("query", "context.get", {}, { timeoutMs: 10_000 }),
		);
		if (result.exitCode !== 0) return undefined;
		const response = JSON.parse(result.stdout) as {
			ok?: unknown;
			page?: { items?: unknown[]; complete?: unknown };
		};
		if (
			response.ok !== true ||
			response.page?.complete !== true ||
			!Array.isArray(response.page.items) ||
			response.page.items.length !== 1
		)
			return undefined;
		const snapshot = recordOf(response.page.items[0]);
		if (snapshot?.isStreaming === true) return true;
		if (
			(typeof snapshot?.steeringQueueDepth === "number" && snapshot.steeringQueueDepth > 0) ||
			(typeof snapshot?.followupQueueDepth === "number" && snapshot.followupQueueDepth > 0)
		)
			return true;
		if (snapshot?.isStreaming === false && snapshot.steeringQueueDepth === 0 && snapshot.followupQueueDepth === 0)
			return false;
		return undefined;
	}

	async contextUsage(input: {
		sessionId: string;
		repo: string;
		relay: TailHandle;
	}): Promise<SessionContextUsage | undefined> {
		this.#assertOwned(input);
		this.#database.bindings.assertAuthority(this.#authority);
		const response = await input.relay.query("context.get", {}, { timeoutMs: CONTEXT_QUERY_TIMEOUT_MS });
		if (!response.ok) return undefined;
		const items = response.page?.items;
		const snapshot = Array.isArray(items) ? recordOf(items[0]) : undefined;
		const usage = recordOf(snapshot?.usage);
		const percent = usage?.percent;
		const window = usage?.contextWindow;
		if (typeof percent !== "number" || !Number.isFinite(percent)) return undefined;
		if (typeof window !== "number" || !Number.isFinite(window) || window <= 0) return undefined;
		// The wire usage carries no token count; percent is tokens over the window.
		return { percent, tokens: Math.round((percent / 100) * window) };
	}

	async close(input: { sessionId: string; repo: string; ifIdle?: boolean }): Promise<void> {
		if (inSweep()) return await sweepControl(() => this.close(input));
		this.#assertOwned(input);
		assertControlAllowed("session.close", { operatorApproval: true });
		await this.#closeSessionOperation(input.sessionId, input.ifIdle === true);
	}

	async #closeSessionOperation(sessionId: string, ifIdle = false): Promise<void> {
		// Journaled per session: retries replay a possibly applied close under its
		// original idempotency key, including cleanup of a mismatched pending create.
		// A completed close is not issued again. Forced and idle-fenced closes are
		// separate journal operations with distinct keys and request bodies.
		//
		// A new close names the endpoint generation and incarnation the broker
		// indexes for the session. gjc evicts a finished close from its bounded
		// lifecycle ledger only when the request carried that authority; closes sent
		// as a bare `{ sessionId }` are retained forever, and once they fill the
		// ledger the broker answers every `session.create` with `unavailable`. A
		// journaled intent replays the request it recorded, so it is not looked up again.
		const operation = ifIdle ? "session.close_if_idle" : "session.close";
		const { bindings } = this.#database;
		let intent = bindings.brokerOperation(this.#authority, operation, sessionId);
		if (intent) {
			// Pruning may remove the replay candidate. Never commit a placeholder
			// replacement: a restart would replay it without an authority lookup.
			intent = this.#database.transaction((tx) => {
				bindings.assertAuthority(this.#authority);
				bindings.pruneBrokerOperations(tx, this.#operationCutoff());
				return bindings.brokerOperation(this.#authority, operation, sessionId);
			});
		}
		if (!intent) {
			const target = await this.#closeTarget(sessionId);
			if (target.gone) return;
			intent = this.#beginOperation(
				operation,
				sessionId,
				`${ifIdle ? "gw-close-idle" : "gw-close"}-${randomUUID()}`,
				() => JSON.stringify({ sessionId, ...target.authority, ...(ifIdle ? { ifIdle: true } : {}) }),
			);
		}
		if (intent.state === "complete") return;
		// Lifecycle op: the per-session `control` route prohibits it for the
		// daemon CLI (adapter_operation_prohibited on gjc 0.16.x); only the
		// `global` route carries it, like session.create and session.delete.
		let result: unknown;
		try {
			result = parseEnvelope(
				await this.#cli(
					[
						"sdk",
						"session",
						"raw",
						"global",
						"--op",
						"session.close",
						"--idempotency-key",
						intent.operationRef,
						"--json-input",
						intent.requestJson,
					],
					{ timeoutMs: 30_000 },
				),
				"session.close",
			);
		} catch (error) {
			// The broker answered that nothing was or can be closed: the intent is spent.
			// An idle-fenced `busy` is such a refusal; a later attempt uses a new key.
			if (isRefusedOutcome(error)) this.#releaseOperation(intent);
			throw error;
		}
		this.#completeOperation(intent, result ?? null);
	}

	/**
	 * What a new close of `sessionId` addresses, from the broker's own index row.
	 *
	 * `gone` when the row's latest event ended that host (unregistered, closed or
	 * deleted) and nothing about it is uncertain: the same evidence `liveness`
	 * reports as not live, and there is no host left for a close to reach.
	 * Otherwise the row's endpoint authority, which is absent for an id the broker
	 * does not index or a row without an endpoint file identity; such a close is
	 * sent unbound and the broker answers for the session as it finds it.
	 */
	async #closeTarget(sessionId: string): Promise<{ readonly gone: boolean; readonly authority?: CloseAuthority }> {
		// A cursor returned by session.list pins one of gjc's bounded pagination
		// cursors (32, 15-minute TTL) until a later page consumes it. Follow every
		// continuation to exhaustion before closing so repeated lookups cannot
		// exhaust the broker's cursor capacity.
		let row: Record<string, unknown> | undefined;
		let input: Record<string, unknown> = { resolveSessionId: sessionId };
		const seenCursors = new Set<string>();
		for (let pages = 1; ; pages++) {
			const listed = parseEnvelope<{ sessions?: unknown; continuationCursor?: unknown }>(
				await this.#cli(
					["sdk", "session", "raw", "global", "--op", "session.list", "--json-input", JSON.stringify(input)],
					{ timeoutMs: 10_000 },
				),
				"session.list",
			);
			const sessions = Array.isArray(listed?.sessions) ? listed.sessions : [];
			for (const candidate of sessions.map(recordOf)) {
				if (row === undefined && candidate?.sessionId === sessionId) row = candidate;
			}
			const next = typeof listed?.continuationCursor === "string" ? listed.continuationCursor : undefined;
			if (!next) break;
			if (seenCursors.has(next))
				throw new GjcCliError("gjc sdk session.list returned a repeated continuation cursor", 0, "");
			if (pages >= 1_000) throw new GjcCliError("gjc sdk session.list exceeded 1000 pages during close lookup", 0, "");
			seenCursors.add(next);
			input = { cursor: next };
		}
		if (row?.terminal === true && row.live === false && row.terminalUncertain !== true && row.ambiguous !== true)
			return { gone: true };
		const endpointGeneration = row?.endpointGeneration;
		const endpointIncarnation = row?.endpointIncarnation;
		if (
			typeof endpointGeneration !== "number" ||
			!Number.isSafeInteger(endpointGeneration) ||
			endpointGeneration <= 0 ||
			typeof endpointIncarnation !== "string" ||
			!/^[a-f0-9]{64}$/.test(endpointIncarnation)
		)
			return { gone: false };
		return { gone: false, authority: { endpointGeneration, endpointIncarnation } };
	}

	async fetchAssistantSince(input: {
		sessionId: string;
		repo: string;
		notBeforeMs: number;
		notAfterMs?: number;
		relay?: TailHandle;
		preferSpoken?: boolean;
		strictLowerBound?: boolean;
		deliverable?: (text: string) => boolean;
	}): Promise<LastAssistantResult | undefined> {
		this.#assertOwned(input);
		return await this.#overRelay(input, "transcript.list", async (sdk) => await this.#assistantSince(input, sdk));
	}

	async #assistantSince(
		input: {
			notBeforeMs: number;
			notAfterMs?: number;
			preferSpoken?: boolean;
			strictLowerBound?: boolean;
			deliverable?: (text: string) => boolean;
		},
		sdk: SdkTransport,
	): Promise<LastAssistantResult | undefined> {
		let cursor: string | undefined;
		type Row = { role?: string; ts?: string; textSummary?: string; body?: string; stopReason?: string };
		const rowText = (row: Row): string =>
			(typeof row.body === "string" && row.body) || (typeof row.textSummary === "string" ? row.textSummary : "");
		let latest: Row | undefined;
		let latestSpoken: Row | undefined;
		const seenCursors = new Set<string>();
		for (let pages = 1; pages <= 1_000; pages++) {
			const readPage = () => sdk("query", "transcript.list", {}, { timeoutMs: 15_000, ...(cursor ? { cursor } : {}) });
			// Continuations can take many reads. Keep the accumulator in this mailbox
			// but let other origins start and compete for the slot between pages.
			const result = cursor ? await sweepHandOn(readPage) : await readPage();
			const envelope = JSON.parse(result.stdout) as { ok?: unknown };
			// A refusal is the host's answer: surface its code, not a missing page.
			if (envelope.ok === false) parseEnvelope(result, "transcript.list");
			const page = (
				envelope as {
					page?: {
						items?: Array<{ role?: string; ts?: string; textSummary?: string; body?: string; stopReason?: string }>;
						complete?: unknown;
						continuationCursor?: unknown;
					};
				}
			).page;
			if (!page || !Array.isArray(page.items)) throw new Error("transcript.list returned no page items");
			for (const row of page.items) {
				if (row.role !== "assistant") continue;
				const at = typeof row.ts === "string" ? Date.parse(row.ts) : Number.NaN;
				if (!Number.isFinite(at) || (input.strictLowerBound ? at < input.notBeforeMs : at + 2_000 < input.notBeforeMs))
					continue;
				if (input.notAfterMs !== undefined && at > input.notAfterMs) continue;
				latest = row;
				const text = rowText(row);
				if (text.trim() && (input.deliverable ?? isDeliverableReply)(text)) latestSpoken = row;
			}
			if (page.complete === true) {
				const chosen = (input.preferSpoken ? latestSpoken : undefined) ?? latest;
				if (!chosen) return undefined;
				return { text: rowText(chosen), pages, complete: true, stopReason: chosen.stopReason };
			}
			const next = typeof page.continuationCursor === "string" ? page.continuationCursor : undefined;
			if (!next || seenCursors.has(next))
				throw new TranscriptIncompleteError(
					"transcript.list returned an incomplete page without a fresh continuation cursor",
					pages,
				);
			seenCursors.add(next);
			cursor = next;
		}
		throw new TranscriptIncompleteError("transcript.list exceeded 1000 recovery pages", 1_000);
	}

	async fetchLastAssistant(input: {
		sessionId: string;
		repo: string;
		relay?: TailHandle;
	}): Promise<LastAssistantResult> {
		this.#assertOwned(input);
		return await this.#overRelay(input, "session.last_assistant", async (sdk) => await lastAssistant(sdk));
	}

	async attachTail(input: TailAttachInput): Promise<TailHandle> {
		if (inSweep()) return await sweepControl(() => this.attachTail(input));
		this.#assertOwned(input);
		return await this.#tailRunner.attach(input);
	}

	async runCompaction(input: SessionCompactionInput): Promise<SessionCompactionResult> {
		if (inSweep()) return await sweepControl(() => this.runCompaction(input));
		this.#assertOwned(input);
		if (input.relay) return await this.#runCompactionOnRelay(input, input.relay);
		try {
			const result = parseEnvelope<Record<string, unknown>>(
				await this.#cli(
					[
						"sdk",
						"session",
						"raw",
						"control",
						input.sessionId,
						"--op",
						"compaction.run",
						"--json-input",
						"{}",
						// gjc replies only once the compaction is done; without this its
						// default session request budget (40 s) gives up while the host
						// keeps compacting.
						"--timeout-ms",
						String(COMPACTION_TIMEOUT_MS - COMPACTION_REPLY_GRACE_MS),
					],
					// One end-to-end deadline: CLI slot wait and request share it.
					{ timeoutMs: COMPACTION_TIMEOUT_MS },
				),
				"compaction.run",
			);
			this.#tailRunner.recordCompactionReceipt({ sessionId: input.sessionId, originKey: input.originKey, result });
			if (result.started === true || result.status === "started" || result.status === "completed")
				return { status: "succeeded" };
			if (result.skipped === true || result.status === "skipped") return { status: "skipped" };
			return { status: "failed" };
		} catch (error) {
			if (error instanceof BrokerAuthorityError) throw error;
			const code = sdkErrorCode(error);
			if (code === "unsupported_operation" || code === "not_supported" || code === "unknown_operation")
				return { status: "unavailable", code };
			// A run that never got a CLI slot never reached gjc.
			if (error instanceof GjcCommandQueueTimeoutError) return { status: "failed", code: "queue_timeout" };
			// gjc's request timeout settles only the client: the host keeps compacting.
			// So may a run whose process was cut off or never printed gjc's envelope.
			// Other structured CLI failures keep their code but do not prove the host
			// finished (the CLI also reports a lost reply as operation_failed); only the
			// relay path reports `answered`.
			const outcomeUnknown =
				code === "timeout" || code === "uncertain_after_send" || !(error instanceof GjcCliError && error.details);
			return { status: "failed", ...(code ? { code } : {}), ...(outcomeUnknown ? { outcomeUnknown } : {}) };
		}
	}

	async #runCompactionOnRelay(input: SessionCompactionInput, relay: TailHandle): Promise<SessionCompactionResult> {
		let response: RelayResponse;
		try {
			response = await relay.control("compaction.run", {}, { timeoutMs: COMPACTION_TIMEOUT_MS });
		} catch (error) {
			if (error instanceof BrokerAuthorityError) throw error;
			// A frame never written never reached the host.
			if (isUnwrittenRelayRequest(error)) return { status: "failed", code: "relay_unwritten" };
			// No reply (timeout, relay lost after the write): the host may still be compacting.
			return { status: "failed", outcomeUnknown: true };
		}
		this.#database.bindings.assertAuthority(this.#authority);
		if (response.ok) {
			const result = recordOf(response.result) ?? {};
			this.#tailRunner.recordCompactionReceipt({ sessionId: input.sessionId, originKey: input.originKey, result });
			if (result.started === true || result.status === "started" || result.status === "completed")
				return { status: "succeeded", answered: true };
			if (result.skipped === true || result.status === "skipped") return { status: "skipped", answered: true };
			return { status: "failed", answered: true };
		}
		const code = stableErrorCode(response.error?.code);
		if (code === "unsupported_operation" || code === "not_supported" || code === "unknown_operation")
			return { status: "unavailable", code };
		// Refused before the host's ordered dispatch: the run never started and
		// proves nothing about controls queued earlier. Any other failure is the
		// dispatcher's answer for this run, including compaction's own failures.
		const refusedBeforeDispatch = code !== undefined && COMPACTION_PRE_DISPATCH_REFUSALS.has(code);
		return { status: "failed", ...(code ? { code } : {}), ...(refusedBeforeDispatch ? {} : { answered: true }) };
	}

	checkStalls(now = this.#now()): void {
		this.#tailRunner.checkStalls(now);
	}

	setStallTimeoutMs(timeoutMs: number): void {
		this.#tailRunner.setStallTimeoutMs(timeoutMs);
	}

	async runExclusive<T>(key: string, work: () => Promise<T>): Promise<T> {
		// Waiting behind another holder of `key` must never hold a sweep slot.
		if (inSweep()) return await sweepControl(() => this.runExclusive(key, work));
		const previous = this.#chains.get(key);
		if (!previous) {
			const task = work();
			const settled = task.then(
				() => undefined,
				() => undefined,
			);
			this.#chains.set(key, settled);
			try {
				return await task;
			} finally {
				if (this.#chains.get(key) === settled) this.#chains.delete(key);
			}
		}
		let release!: () => void;
		const gate = new Promise<void>((resolve) => {
			release = resolve;
		});
		const chain = previous.catch(() => undefined).then(() => gate);
		this.#chains.set(key, chain);
		await previous.catch(() => undefined);
		try {
			return await work();
		} finally {
			release();
			if (this.#chains.get(key) === chain) this.#chains.delete(key);
		}
	}

	async request(input: SessionRequestInput): Promise<SessionRequestResult> {
		if (inSweep()) return await sweepControl(() => this.request(input));
		try {
			this.#assertOwned(input);
		} catch (error) {
			throw markSessionRequestStep(error, "authority");
		}
		// One relay owns the whole request: the send, the terminal wait, and the
		// final read. Monitor/batch authoring consumes no mid-turn content, so
		// the handle's frames only feed the stall alarm and the activity lease.
		let lastActivityAt = this.#now();
		const waitUntil = lastActivityAt + (input.maxWaitMs ?? Infinity);
		let lastStatus: StatusReport = {
			operationRef: input.opRef,
			status: { status: "unknown", clientRef: input.opRef },
			summaryCompleted: false,
		};
		// This bounds observation, not execution: never abort the host or discard
		// the journal identity when a relay response does not arrive in time.
		const timeout = () => new SessionRequestTimeoutError(input.sessionId, input.opRef, lastStatus);
		const observe: RequestObservation = async (work, mode) => {
			if (waitUntil === Infinity) return work();
			const remaining = waitUntil - this.#now();
			if (remaining <= 0 && mode !== "dispatch") throw timeout();
			let timer: ReturnType<typeof setTimeout> | undefined;
			try {
				return await Promise.race([
					work(),
					new Promise<never>((_, reject) => {
						// Monthly schedules can exceed the timer range. Capacity
						// waits have no independent relay timeout to fall back on.
						const arm = (ms: number) => {
							timer =
								ms > 2_147_483_647
									? setTimeout(() => arm(waitUntil - this.#now()), 2_147_483_647)
									: setTimeout(() => reject(timeout()), Math.max(0, ms));
						};
						arm(remaining);
					}),
				]);
			} finally {
				clearTimeout(timer);
			}
		};
		let relay: TailHandle;
		const attachment = new AbortController();
		try {
			// A stale slot may still submit once using available capacity, but
			// cannot queue for a slot or start a new result observation period.
			const stale = input.maxWaitMs === 0;
			const attach = () =>
				this.attachTail({
					signal: attachment.signal,
					priority: stale ? "immediate" : "current",
					sessionId: input.sessionId,
					brokerGeneration: 0,
					repo: input.repo,
					...(input.originKey ? { originKey: input.originKey } : {}),
					// Same rule as the handle's stall clock: uncorrelated lifecycle/idle
					// broadcasts reach every relay on the session and are only status
					// hints, so they must not extend this turn's wait.
					onFrame: (frame) => {
						if (frame.commandId !== undefined || frame.turnId !== undefined) lastActivityAt = this.#now();
					},
					onStall: ({ elapsedMs }) =>
						console.warn(`session stall sessionId=${input.sessionId} opRef=${input.opRef} silentMs=${elapsedMs}`),
				});
			relay = stale ? await attach() : await observe(attach);
		} catch (error) {
			attachment.abort(error);
			if (error instanceof TailCapacityError) throw markSessionRequestStep(timeout(), "attach");
			throw markSessionRequestStep(error, error instanceof BrokerAuthorityError ? "authority" : "attach");
		}
		// `turn.result` on the relay while it is up; on the CLI (the authoritative
		// recovery transport) when the relay tore. A torn relay is never a verdict
		// about the operation: the accepted op keeps being observed under the SAME
		// clientRef, so a monitor event is not re-authored under a fresh one.
		const target = { sessionId: input.sessionId, repo: input.repo, opRef: input.opRef };
		// A torn relay is not retried until it reconnects under a new epoch (#969).
		let relayDownEpoch: number | undefined;
		let relayDownWarned = false;
		const readCliStatus = async (): Promise<StatusReport> => {
			try {
				lastStatus = await observe(() => this.status(target));
				return lastStatus;
			} catch (error) {
				throw markSessionRequestStep(error, "status");
			}
		};
		const warnRelayUnavailable = (): void => {
			if (relayDownWarned) return;
			relayDownWarned = true;
			console.warn(`status_relay_unavailable session=${input.sessionId} opRef=${input.opRef}`);
		};
		const readStatus = async (): Promise<StatusReport> => {
			const epoch = relay.connectionEpoch;
			if (epoch === undefined || epoch === relayDownEpoch) {
				warnRelayUnavailable();
				return await readCliStatus();
			}
			try {
				lastStatus = await observe(() => this.status({ ...target, relay }));
				relayDownWarned = false;
				return lastStatus;
			} catch (error) {
				if (!isRelayTransportFailure(error)) throw markSessionRequestStep(error, "status");
				// Only a confirmed closure skips the epoch; a timed-out read leaves the stream open, so the next read re-probes.
				if (error instanceof RelayClosedError) relayDownEpoch = epoch;
				warnRelayUnavailable();
				return await readCliStatus();
			}
		};
		let result: SessionRequestResult | undefined;
		let requestFailed = false;
		let requestError: unknown;
		try {
			try {
				relay.beginTurn(input.opRef);
				relay.setTurnRunning(true);
			} catch (error) {
				throw markSessionRequestStep(error, "attach");
			}
			// Pre-send floor for the op-owned read: stamped at or before the host's
			// startedAt (acceptedAt is stamped after the turn may have started).
			const preSendAt = this.#now();
			let receipt: SendReceipt;
			let status: StatusReport | undefined;
			try {
				receipt = await this.send(
					{
						...input,
						relay,
						...(input.maxWaitMs === undefined
							? {}
							: {
									busyWaitMs: Math.min(input.busyWaitMs ?? DEFAULT_BUSY_WAIT_MS, Math.max(0, waitUntil - this.#now())),
								}),
					},
					observe,
				);
				relay.correlate(input.opRef, receipt);
			} catch (sendError) {
				if (sendError instanceof BrokerAuthorityError) throw markSessionRequestStep(sendError, "authority");
				const taggedSendError = markSessionRequestStep(sendError, "send");
				if (sendError instanceof SessionRequestTimeoutError) throw taggedSendError;
				// Preserve local validation/fingerprint or journal-identity errors.
				// Recovery must not disguise them as a prior operation's success.
				if (sendError instanceof OpRefError) throw taggedSendError;
				// A transport/control failure may occur after the runtime accepted the
				// prompt. Query the SAME clientRef before retrying; monitor authoring
				// otherwise ran the event, produced a final answer, then executed it
				// again because the torn send was treated as definitive failure.
				try {
					status = await readStatus();
				} catch (statusError) {
					const taggedStatusError = markSessionRequestStep(statusError, "status");
					if (statusError instanceof BrokerAuthorityError || statusError instanceof SessionRequestTimeoutError)
						throw taggedStatusError;
					throw taggedSendError;
				}
				if (status.status.status === "unknown") throw taggedSendError;
				receipt = { sessionId: input.sessionId, operationRef: input.opRef } as SendReceipt;
			}
			// The wait leases on the turn's own activity: every frame the relay
			// attributes to this op moves the deadline forward. A fixed 1800 s cap
			// sat inside the ordinary duration of long monitor turns and killed the
			// request record while the work was still landing (issue #9).
			const leaseMs = input.waitTimeoutMs ?? DEFAULT_REQUEST_WAIT_MS;
			const pollMs = input.pollMs ?? DEFAULT_STATUS_POLL_MS;
			status ??= await readStatus();
			while (!isTerminalStatus(status.status.status) && this.#now() < Math.min(lastActivityAt + leaseMs, waitUntil)) {
				this.checkStalls();
				await observe(() => this.#sleep(Math.min(pollMs, Math.max(0, waitUntil - this.#now()))));
				status = await readStatus();
			}
			if (!isTerminalStatus(status.status.status))
				throw markSessionRequestStep(new SessionRequestTimeoutError(input.sessionId, input.opRef, status), "status");
			// Native terminal_ok also includes cancellation, refusal and budget
			// stops; missing/unknown receipts remain holds. Reuse the canonical
			// projection before consuming an assistant response as this answer.
			if (projectOpState(status.status) !== "completed")
				throw markSessionRequestStep(new SessionTerminalError(status), "status");
			const resultTarget = { sessionId: input.sessionId, repo: input.repo, relay };
			const assistant = await observe(() => this.fetchLastAssistant(resultTarget)).catch((error: unknown) => {
				throw markSessionRequestStep(error, "last_assistant");
			});
			let workerOutput: WorkerOutputResult | undefined;
			// The op-owned read rides THIS relay while it is up; after the close
			// below only the CLI recovery transport remains (#809).
			if (input.fetchWorkerOutput) {
				try {
					workerOutput = await this.fetchWorkerOutput({
						sessionId: input.sessionId,
						repo: input.repo,
						opRef: input.opRef,
						// Pre-send floor only: status.startedAt is a same-turn stamp that
						// can legitimately differ from turn.result's own startedAt by
						// scheduling skew; the floor's job is to exclude PRIOR turns.
						notBeforeMs: preSendAt,
						terminalIdentity: status.status,
						relay,
					});
				} catch (error) {
					if (error instanceof BrokerAuthorityError) throw markSessionRequestStep(error, "authority");
					workerOutput = { status: "absent", code: "transport_error" };
				}
			}
			let contextUsage: SessionContextUsage | undefined;
			// An empty answer cannot arm a size roll, so it never pays for a context read.
			if (input.sampleContext && assistant.text.trim()) {
				try {
					contextUsage = await observe(() => this.contextUsage(resultTarget));
				} catch (error) {
					if (error instanceof BrokerAuthorityError) throw markSessionRequestStep(error, "authority");
					if (error instanceof SessionRequestTimeoutError) throw markSessionRequestStep(error, "last_assistant");
				}
			}
			result = {
				receipt,
				status,
				assistant,
				...(workerOutput === undefined ? {} : { workerOutput }),
				...(contextUsage === undefined ? {} : { contextUsage }),
			};
		} catch (error) {
			requestFailed = true;
			requestError = error;
		}
		let cleanupFailed = false;
		let cleanupError: unknown;
		try {
			relay.setTurnRunning(false);
		} catch (error) {
			cleanupFailed = true;
			cleanupError = error;
		}
		try {
			await relay.close();
		} catch (error) {
			if (!cleanupFailed) {
				cleanupFailed = true;
				cleanupError = error;
			}
		}
		if (requestFailed) throw requestError;
		if (cleanupFailed) throw markSessionRequestStep(cleanupError, "close");
		if (result === undefined) throw new SessionContractError("session request completed without a result");
		return result;
	}

	#assertOwned(input: { sessionId: string; repo: string }): void {
		this.#database.bindings.assertOwnedSession(input.sessionId, input.repo, this.#authority);
	}

	/**
	 * Runs one session-scoped read or control on the caller's live relay, and on
	 * the CLI only when the relay transport failed (closed, timed out) - the same
	 * rule as `status()`. A relay refusal (`ok: false`) is the host's answer and
	 * surfaces exactly as the CLI's envelope would; it is never retried there.
	 * Without a relay the CLI is the transport: opening a relay (itself a
	 * `serve --stdio` spawn) for one request would buy nothing. A paged read that
	 * tears mid-way restarts on the CLI: relay cursors are grants of the relay
	 * connection and do not carry over.
	 */
	async #overRelay<T>(
		input: { readonly sessionId: string; readonly relay?: TailHandle },
		operation: string,
		work: (sdk: SdkTransport) => Promise<T>,
	): Promise<T> {
		const cli = this.#cliTransport(input.sessionId);
		if (!input.relay) return await work(cli);
		try {
			return await work(this.#relayTransport(input.relay));
		} catch (error) {
			if (!isRelayTransportFailure(error)) throw error;
			console.error(
				`relay_request_unavailable session=${input.sessionId} op=${operation} detail=${sanitizeDiagnostic(error instanceof Error ? error.message : String(error))}`,
			);
			return await work(cli);
		}
	}

	#cliTransport(sessionId: string): SdkTransport {
		return async (kind, name, input, options) =>
			await this.#cli(
				[
					"sdk",
					"session",
					"raw",
					kind,
					sessionId,
					kind === "control" ? "--op" : "--query",
					name,
					...(input === undefined ? [] : ["--json-input", JSON.stringify(input)]),
					...(options?.cursor ? ["--cursor", options.cursor] : []),
				],
				options?.timeoutMs === undefined ? undefined : { timeoutMs: options.timeoutMs },
			);
	}

	/**
	 * The relay answer printed in the CLI's shape (`{ ok, result | page | error }`, exit 0).
	 * The CLI timeouts budget a process spawn plus broker attach; a request on an
	 * open connection keeps the runner's own request timeout.
	 */
	#relayTransport(relay: TailHandle): SdkTransport {
		return async (kind, name, input, options) => {
			const requestOptions = options?.cursor ? { cursor: options.cursor } : {};
			this.#database.bindings.assertAuthority(this.#authority);
			const response =
				kind === "control"
					? await relay.control(name, input ?? {}, requestOptions)
					: await relay.query(name, input ?? {}, requestOptions);
			this.#database.bindings.assertAuthority(this.#authority);
			return {
				exitCode: 0,
				stdout: JSON.stringify({
					...(kind === "query" ? { type: "query_response" } : {}),
					ok: response.ok,
					...(response.result === undefined ? {} : { result: response.result }),
					...(response.page === undefined ? {} : { page: response.page }),
					...(response.ok ? {} : { error: response.error ?? {} }),
				}),
				stderr: "",
			};
		};
	}

	#controller(repo: string, priority?: "interactive" | "background"): ControllerOptions {
		const run: CliRunner = priority ? (args, opts) => this.#cli(args, { ...opts, priority }) : this.#cli;
		return { run, repo };
	}
}

/** `session.last_assistant`, paged by the host's continuation cursor until complete. */
async function lastAssistant(sdk: SdkTransport): Promise<LastAssistantResult> {
	const maxPages = 50;
	const chunks: string[] = [];
	let cursor: string | undefined;
	for (let pages = 1; pages <= maxPages; pages++) {
		const page = parseLastAssistantPage(
			await sdk("query", "session.last_assistant", undefined, cursor ? { cursor } : undefined),
		);
		chunks.push(page.text);
		if (page.complete) return { text: chunks.join(""), pages, complete: true };
		if (!page.cursor)
			throw new TranscriptIncompleteError(
				`session.last_assistant page ${pages} is incomplete but returned no continuation cursor`,
				pages,
			);
		cursor = page.cursor;
	}
	throw new TranscriptIncompleteError(`session.last_assistant did not complete within ${maxPages} pages`, maxPages);
}

/**
 * `runtime.jobs.list` answers one page item `{running, recent, delivery}`. Only
 * `running` matters to a caller about to end the host. Anything unparseable
 * throws: an unreadable job list is not an empty one.
 */
export function parseRunningJobs(stdout: string): readonly RunningHostJob[] {
	const envelope = JSON.parse(stdout) as { ok?: unknown; page?: { items?: unknown } };
	const items = envelope.ok === true ? envelope.page?.items : undefined;
	const running = Array.isArray(items) ? (recordOf(items[0])?.running as unknown) : undefined;
	if (!Array.isArray(running)) throw new Error("runtime.jobs.list returned no running-job list");
	return running.map((entry) => {
		const job = recordOf(entry) ?? {};
		return {
			id: typeof job.id === "string" ? job.id : "unknown",
			type: typeof job.type === "string" ? job.type : "unknown",
			label: typeof job.label === "string" ? job.label : "",
		};
	});
}

/**
 * Parse the installed SDK's canonical TurnResultPage/TurnResultContent DTOs.
 * Kept at the transport boundary so raw fixtures exercise exactly production
 * attribution/fullness checks. Neither a transcript row nor page.complete is
 * invocation-owned final-body evidence.
 */
export function parseWorkerOutputResponse(
	input: WorkerOutputInput,
	response: CliResult,
	observedAtMs: number,
): WorkerOutputResult {
	if (workerOutputCancelled(input)) return { status: "unavailable", code: "cancelled" };
	if (!Number.isFinite(input.notBeforeMs) || !Number.isFinite(observedAtMs) || !input.opRef)
		return { status: "unavailable", code: "invalid_evidence" };
	let envelope: Record<string, unknown> | undefined;
	try {
		envelope = workerRecord(JSON.parse(response.stdout));
	} catch {
		return response.exitCode === 0
			? { status: "unavailable", code: "invalid_evidence" }
			: { status: "absent", code: "transport_error" };
	}
	if (envelope?.ok === false) {
		const code = workerRecord(envelope.error)?.code;
		if (
			typeof code === "string" &&
			(isSessionGoneCode(code) ||
				[
					"resource_gone",
					"unavailable",
					"unsupported_operation",
					"unknown_operation",
					"unknown_query",
					"unsupported_query",
					"not_supported",
					"operation_not_session_owned",
				].includes(code))
		)
			return { status: "unavailable", code: "output_unavailable" };
		return { status: "absent", code: "transport_error" };
	}
	if (response.exitCode !== 0) return { status: "absent", code: "transport_error" };
	const result = workerRecord(envelope?.result);
	if (envelope?.ok !== true || !result) return { status: "unavailable", code: "invalid_evidence" };
	if (result.status === "unknown") return { status: "absent", code: "output_pending" };
	if (result.kind !== "prompt" || result.clientRef !== input.opRef)
		return { status: "unavailable", code: "identity_mismatch" };
	for (const key of ["commandId", "turnId"] as const) {
		const expected = input.terminalIdentity?.[key];
		if (
			(expected !== undefined && result[key] !== expected) ||
			(result[key] !== undefined && (typeof result[key] !== "string" || result[key] === ""))
		)
			return { status: "unavailable", code: "identity_mismatch" };
	}
	if (result.status === "accepted" || result.status === "in_flight")
		return { status: "absent", code: "output_pending" };
	const unresolvedFailure =
		result.status === "failed" &&
		(result.receiptState === undefined ||
			["missing", "unknown", "absent"].some((state) => state === result.receiptState));
	if (
		(result.status !== "terminal_ok" && !unresolvedFailure) ||
		typeof result.terminalAt !== "number" ||
		!Number.isFinite(result.terminalAt) ||
		result.terminalAt < input.notBeforeMs
	)
		return { status: "unavailable", code: "invalid_evidence" };
	if (
		result.startedAt !== undefined &&
		(typeof result.startedAt !== "number" ||
			!Number.isFinite(result.startedAt) ||
			result.startedAt < input.notBeforeMs ||
			result.startedAt > result.terminalAt)
	)
		return { status: "unavailable", code: "invalid_evidence" };
	// A failed operation's nonpresent receipt is not definitive output loss.
	// Keep validated, content-free responses inside the same bounded retrieval
	// budget; malformed states and unproven content remain fail-closed.
	if (result.status === "failed")
		return result.content === undefined && result.textSummary === undefined
			? { status: "absent", code: "output_pending" }
			: { status: "unavailable", code: "invalid_evidence" };
	const content = workerRecord(result.content);
	if (!content) {
		if (result.content !== undefined || result.textSummary !== undefined)
			return { status: "unavailable", code: "invalid_evidence" };
		// The SDK's receipt state is monotonic missing -> present: a late agent_end
		// can still attach the final body to this terminal op (#248), so `missing`
		// is retryable within the bounded read budget. A terminal op whose receipt
		// is `absent` contradicts the SDK contract and is not.
		return result.receiptState === "absent"
			? { status: "unavailable", code: "output_unavailable", definitiveLoss: true }
			: { status: "absent", code: "output_pending" };
	}
	if (content.truncated === true) return { status: "unavailable", code: "incomplete_body" };
	if (
		content.version !== 1 ||
		content.type !== "text" ||
		typeof content.text !== "string" ||
		content.truncated !== false ||
		content.byteLength !== new TextEncoder().encode(content.text).length ||
		(result.receiptState !== undefined && result.receiptState !== "present")
	)
		return { status: "unavailable", code: "invalid_evidence" };
	return {
		status: "proven",
		text: content.text,
		observedAtMs,
		terminal: {
			status: "terminal_ok",
			clientRef: result.clientRef,
			...(typeof result.commandId === "string" ? { commandId: result.commandId } : {}),
			...(typeof result.turnId === "string" ? { turnId: result.turnId } : {}),
			...(typeof result.startedAt === "number" ? { startedAt: result.startedAt } : {}),
			terminalAt: result.terminalAt,
			receiptState: "present",
			...(workerRecord(result.outcome) ? { outcome: result.outcome as PromptOutcomeBody } : {}),
		},
		provenance: {
			source: "turn.result",
			fullness: "original",
			sessionId: input.sessionId,
			repo: input.repo,
			opRef: input.opRef,
			clientRef: result.clientRef,
			...(typeof result.commandId === "string" ? { commandId: result.commandId } : {}),
			...(typeof result.turnId === "string" ? { turnId: result.turnId } : {}),
			terminalAt: result.terminalAt,
			contentVersion: 1,
			byteLength: content.byteLength as number,
		},
	};
}

/** Affirmative SDK steer evidence, excluding contradictory or malformed acceptance. */
export function isSteerAccepted(value: unknown): boolean {
	const receipt = workerRecord(value);
	return (
		receipt !== undefined &&
		receipt.ok !== false &&
		(receipt.accepted === undefined || receipt.accepted === true) &&
		(receipt.status === undefined || receipt.status === "accepted") &&
		(receipt.accepted === true || receipt.status === "accepted")
	);
}
function workerRecord(value: unknown): Record<string, unknown> | undefined {
	return typeof value === "object" && value !== null && !Array.isArray(value)
		? (value as Record<string, unknown>)
		: undefined;
}

function workerOutputCancelled(input: WorkerOutputInput): boolean {
	try {
		return input.signal?.aborted === true || input.isCurrent?.() === false;
	} catch {
		// An unreadable fence is not authority to publish a late answer.
		return true;
	}
}

function renderPrompt(systemPreamble: string | undefined, text: string): string {
	if (!systemPreamble) return text.toWellFormed();
	// SDK `session send` has no unproven system-prompt flag. Keep the trusted
	// bootstrap in the same accepted turn instead of inventing a raw control API.
	return `${systemPreamble}\n\n${text}`.toWellFormed();
}

type LastAssistantPage = {
	readonly text: string;
	readonly complete: boolean;
	readonly cursor?: string;
};

/**
 * The installed SDK emits raw-query replies as `{ type: "query_response", page }`,
 * not a generic `{ result }` envelope. Keep that runtime-shape adaptation at the
 * gateway transport boundary; subsession remains the owner of generic contracts.
 */
function parseLastAssistantPage(result: CliResult): LastAssistantPage {
	if (result.exitCode !== 0) {
		parseEnvelope<unknown>(result, "session raw query session.last_assistant");
		throw new Error("unreachable session.last_assistant command result");
	}
	let envelope: Record<string, unknown>;
	try {
		const parsed: unknown = JSON.parse(result.stdout);
		if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed))
			throw new LastAssistantUnreadableError("last_assistant_no_page");
		envelope = parsed as Record<string, unknown>;
	} catch (error) {
		if (error instanceof LastAssistantUnreadableError) throw error;
		throw new LastAssistantUnreadableError("last_assistant_not_json");
	}
	if (envelope.ok === false) {
		parseEnvelope<unknown>(result, "session raw query session.last_assistant");
	}
	if (envelope.ok !== true) throw new LastAssistantUnreadableError("last_assistant_no_page");
	const page = envelope.page;
	if (typeof page !== "object" || page === null || Array.isArray(page))
		throw new LastAssistantUnreadableError("last_assistant_no_page");
	const items = (page as Record<string, unknown>).items;
	if (!Array.isArray(items)) throw new LastAssistantUnreadableError("last_assistant_no_items");
	if (items.some((item) => item === null)) throw new LastAssistantUnreadableError("last_assistant_null_item");
	if (items.some((item) => typeof item !== "string"))
		throw new LastAssistantUnreadableError("last_assistant_non_text_item");
	// gjc hosts grant `continuationCursor`; older CLI prints carried `cursor`.
	const record = page as Record<string, unknown>;
	const cursor = typeof record.continuationCursor === "string" ? record.continuationCursor : record.cursor;
	return {
		text: items.join(""),
		complete: (page as Record<string, unknown>).complete === true,
		...(typeof cursor === "string" && cursor.length > 0 ? { cursor } : {}),
	};
}

/**
 * Current `gjc sdk session` commands return a declared `{ ok: false, error }`
 * envelope with a non-zero process status. Subsession's parser receives the
 * envelope as its structured-error authority, so preserve that payload while
 * leaving unstructured process failures untouched.
 */
function normalizeSdkEnvelopeFailure(result: CliResult): CliResult {
	if (result.exitCode === 0) return result;
	try {
		const parsed: unknown = JSON.parse(result.stdout);
		if (
			typeof parsed === "object" &&
			parsed !== null &&
			!Array.isArray(parsed) &&
			(parsed as { ok?: unknown }).ok === false &&
			typeof (parsed as { error?: unknown }).error === "object" &&
			(parsed as { error?: unknown }).error !== null
		)
			return { ...result, exitCode: 0 };
	} catch {
		// A process failure without a complete JSON error envelope remains one.
	}
	return result;
}

const HOST_SIGTERM_GRACE_MS = 1_000;
/** Extra time after terminal status cancels SIGKILL before a signaled host is force-retired. */
const HOST_SIGTERM_ESCALATION_GRACE_MS = 1_000;
const HOST_SIGKILL_GRACE_MS = 1_000;
const HOST_EXIT_POLL_MS = 100;

export type ProcessCommandInspection =
	| { readonly outcome: "live"; readonly command: string; readonly identity: string; readonly context: string }
	| { readonly outcome: "gone" }
	| { readonly outcome: "unreadable"; readonly reason: string };

type ProcessExitWait = "exited" | "changed" | "unreadable" | "timeout";

async function waitForProcessExit(
	pid: number,
	expected: Extract<ProcessCommandInspection, { readonly outcome: "live" }>,
	timeoutMs: number,
): Promise<ProcessExitWait> {
	const deadline = Date.now() + timeoutMs;
	for (;;) {
		const current = await processCommand(pid);
		if (current.outcome === "gone") return "exited";
		if (current.outcome === "unreadable") return "unreadable";
		if (current.identity !== expected.identity || current.command !== expected.command) return "changed";
		const remaining = deadline - Date.now();
		if (remaining <= 0) return "timeout";
		await Bun.sleep(Math.min(HOST_EXIT_POLL_MS, remaining));
	}
}

/** Environment marker applied to every work-lane hosted process and inherited by its descendants. */
export const WORK_LANE_SCOPE_ENV = "GAJAEWAY_LANE_SCOPE";

/** Stable per-work-session identity inherited by every process the session host starts. */
export function workLaneScopeToken(canonicalAgentDir: string, originKey: string): string {
	return createHash("sha256")
		.update(JSON.stringify([canonicalAgentDir, originKey]))
		.digest("hex");
}

export interface ProcessTableRow {
	readonly pid: number;
	readonly ppid: number;
	readonly pgid: number;
	readonly uid: number;
	readonly stat: string;
}

/**
 * Positive writer exclusion using the session's inherited containment scope.
 * A detached, reparented descendant keeps the scope variable inherited from the
 * hosted process, and a process that stripped it still cannot retain the
 * worktree as its cwd/open directory unnoticed. An unreadable process table or
 * inspection failure is treated as a possible writer (fail closed).
 */
export interface HostWriterScanOptions {
	readonly rows?: readonly ProcessTableRow[];
	readonly processRows?: () => Promise<readonly ProcessTableRow[] | undefined>;
	readonly scopeState?: (pid: number, scopeToken: string) => Promise<ProcessCheckState>;
	readonly pathState?: (pid: number, pathPrefixes: readonly string[]) => Promise<ProcessCheckState>;
}

export async function readProcessRows(): Promise<ProcessTableRow[] | undefined> {
	const args =
		process.platform === "darwin"
			? ["ps", "-axo", "pid=,ppid=,pgid=,uid=,stat="]
			: ["ps", "-eo", "pid=,ppid=,pgid=,uid=,stat="];
	const proc = Bun.spawn(args, {
		stdout: "pipe",
		stderr: "pipe",
		env: { ...process.env, LC_ALL: "C" },
	});
	const [stdout, _stderr, exitCode] = await Promise.all([
		new Response(proc.stdout).text(),
		new Response(proc.stderr).text(),
		proc.exited,
	]);
	if (exitCode !== 0) return undefined;
	const rows: ProcessTableRow[] = [];
	for (const line of stdout.split(/\r?\n/)) {
		const trimmed = line.trim();
		if (trimmed.length === 0) continue;
		const match = /^(\d+)\s+(\d+)\s+(\d+)\s+(\d+)\s+(\S+)$/.exec(trimmed);
		if (!match) return undefined;
		rows.push({
			pid: Number(match[1]),
			ppid: Number(match[2]),
			pgid: Number(match[3]),
			uid: Number(match[4]),
			stat: match[5]!,
		});
	}
	return rows;
}

export async function hostWritersContained(
	rootPid: number,
	scopeToken: string,
	protectedPaths: readonly string[],
	options: HostWriterScanOptions = {},
): Promise<boolean> {
	try {
		const rows = options.rows ?? (await (options.processRows ?? readProcessRows)());
		if (rows === undefined) return false;
		const ownUid = typeof process.getuid === "function" ? process.getuid() : undefined;
		const pathPrefixes = protectedPathPrefixes(protectedPaths);
		const scopeState = options.scopeState ?? processScopeState;
		const pathState = options.pathState ?? processPathState;
		// (resolved once: the worktree may be absent while its quarantine exists)
		for (const row of rows) {
			if (row.stat.startsWith("Z")) continue;
			if (row.pid === rootPid) continue;
			if (row.ppid === rootPid || row.pgid === rootPid) return false;
			// Other-UID processes cannot be inspected without privileges, and a
			// same-UID hosted writer is the writer this fence guards against.
			if (ownUid !== undefined && row.uid !== ownUid) continue;
			const environment = await scopeState(row.pid, scopeToken);
			if (environment === "gone") continue;
			if (environment === "unreadable") return false;
			if (environment === "match") return false;
			if (row.pid === process.pid) continue;
			// A clear or inaccessible environment is not proof of writer absence.
			// Always inspect cwd and open descriptors; only gone/clear is safe.
			const references = await pathState(row.pid, pathPrefixes);
			if (references === "gone" || references === "clear") continue;
			return false;
		}
		return true;
	} catch {
		return false;
	}
}

type ProcessCheckState = "clear" | "match" | "gone" | "unreadable" | "inaccessible";

export interface ProcessPathProbe {
	readlink(path: string): Promise<string>;
	readdir(path: string): Promise<string[]>;
}

async function processScopeState(pid: number, scopeToken: string): Promise<ProcessCheckState> {
	const expected = `${WORK_LANE_SCOPE_ENV}=${scopeToken}`;
	if (process.platform === "linux") {
		try {
			const raw = await readFile(`/proc/${pid}/environ`, "utf8");
			return raw.split("\0").includes(expected) ? "match" : "clear";
		} catch (error) {
			if (isMissingProcessError(error)) return "gone";
			if ((error as NodeJS.ErrnoException).code === "EACCES") return "inaccessible";
			return "unreadable";
		}
	}
	try {
		const proc = Bun.spawn(["ps", "-wwE", "-o", "command=", "-p", String(pid)], {
			stdout: "pipe",
			stderr: "pipe",
			env: { ...process.env, LC_ALL: "C" },
		});
		const [stdout, stderr, exitCode] = await Promise.all([
			new Response(proc.stdout).text(),
			new Response(proc.stderr).text(),
			proc.exited,
		]);
		if (exitCode !== 0) {
			if (exitCode === 1 && stdout.trim().length === 0 && stderr.trim().length === 0) return "gone";
			return "unreadable";
		}
		return stdout.includes(expected) ? "match" : "clear";
	} catch {
		return "unreadable";
	}
}

/** Parses `lsof -Fn` output and reports whether a protected path is still referenced. */
export function lsofReferencesProtectedPath(output: string, pathPrefixes: readonly string[]): boolean {
	for (const line of output.split(/\r?\n/)) {
		if (!line.startsWith("n")) continue;
		if (pathMatchesPrefixes(line.slice(1), pathPrefixes)) return true;
	}
	return false;
}

async function darwinProcessPathState(pid: number, pathPrefixes: readonly string[]): Promise<ProcessCheckState> {
	const lsof = Bun.which("lsof") ?? "/usr/sbin/lsof";
	try {
		const proc = Bun.spawn([lsof, "-a", "-n", "-P", "-p", String(pid), "-d", "cwd,fd", "-Fn"], {
			stdout: "pipe",
			stderr: "pipe",
			env: { ...process.env, LC_ALL: "C" },
		});
		const [stdout, _stderr, exitCode] = await Promise.all([
			new Response(proc.stdout).text(),
			new Response(proc.stderr).text(),
			proc.exited,
		]);
		if (exitCode !== 0) {
			if ((await processCommand(pid)).outcome === "gone") return "gone";
			return "unreadable";
		}
		return lsofReferencesProtectedPath(stdout, pathPrefixes) ? "match" : "clear";
	} catch {
		return "unreadable";
	}
}

async function processPathState(pid: number, pathPrefixes: readonly string[]): Promise<ProcessCheckState> {
	if (pathPrefixes.length === 0) return "clear";
	if (process.platform === "darwin") return darwinProcessPathState(pid, pathPrefixes);
	if (process.platform !== "linux") return "clear";
	return await linuxProcessPathState(pid, pathPrefixes);
}

export async function linuxProcessPathState(
	pid: number,
	pathPrefixes: readonly string[],
	probe: ProcessPathProbe = { readlink, readdir },
): Promise<ProcessCheckState> {
	try {
		const cwd = await probe.readlink(`/proc/${pid}/cwd`);
		if (pathMatchesPrefixes(cwd, pathPrefixes)) return "match";
	} catch (error) {
		if (isMissingProcessError(error)) return "gone";
		if ((error as NodeJS.ErrnoException).code === "EACCES") return "inaccessible";
		return "unreadable";
	}
	let descriptors: string[];
	try {
		descriptors = await probe.readdir(`/proc/${pid}/fd`);
	} catch (error) {
		if (isMissingProcessError(error)) return "gone";
		if ((error as NodeJS.ErrnoException).code === "EACCES") return "inaccessible";
		return "unreadable";
	}
	for (const descriptor of descriptors) {
		try {
			const target = await probe.readlink(`/proc/${pid}/fd/${descriptor}`);
			if (pathMatchesPrefixes(target, pathPrefixes)) return "match";
		} catch (error) {
			if (isMissingProcessError(error)) continue;
			if ((error as NodeJS.ErrnoException).code === "EACCES") return "inaccessible";
			return "unreadable";
		}
	}
	return "clear";
}

function isMissingProcessError(error: unknown): boolean {
	const code = (error as NodeJS.ErrnoException | undefined)?.code;
	return code === "ENOENT" || code === "ESRCH" || code === "ENOTDIR";
}

function protectedPathPrefixes(paths: readonly string[]): string[] {
	const prefixes = new Set<string>();
	for (const path of paths) {
		const resolved = resolve(path);
		prefixes.add(resolved);
		try {
			prefixes.add(realpathSync(resolved));
		} catch {
			/* Missing path: its resolved form is still compared. */
		}
	}
	return [...prefixes];
}

function pathMatchesPrefixes(target: string, prefixes: readonly string[]): boolean {
	const normalized = target.endsWith(" (deleted)") ? target.slice(0, -" (deleted)".length) : target;
	for (const prefix of prefixes) {
		if (normalized === prefix || normalized.startsWith(prefix.endsWith(sep) ? prefix : `${prefix}${sep}`)) return true;
	}
	return false;
}

export async function processCommand(pid: number): Promise<ProcessCommandInspection> {
	try {
		const proc = Bun.spawn(["ps", "-o", "pid=,ppid=,pgid=,stat=,lstart=,command=", "-p", String(pid)], {
			stdout: "pipe",
			stderr: "pipe",
			env: { ...process.env, LC_ALL: "C" },
		});
		const [stdout, stderr, exitCode] = await Promise.all([
			new Response(proc.stdout).text(),
			new Response(proc.stderr).text(),
			proc.exited,
		]);
		const line = stdout.trim();
		if (exitCode === 0 && line.length > 0) {
			const match =
				/^(\d+)\s+(\d+)\s+(\d+)\s+(\S+)\s+([A-Za-z]{3}\s+[A-Za-z]{3}\s+\d{1,2}\s+\d{2}:\d{2}:\d{2}\s+\d{4})(?:\s+(.*))?$/.exec(
					line,
				);
			if (!match || Number(match[1]) !== pid) return { outcome: "unreadable", reason: "ps_pid_mismatch" };
			if (match[4]!.startsWith("Z")) {
				// Linux keeps an exited thread-group leader as a zombie while sibling
				// threads still run; ps marks that with "l". Neither live nor gone.
				return match[4]!.includes("l") ? { outcome: "unreadable", reason: "ps_zombie_threads" } : { outcome: "gone" };
			}
			return {
				outcome: "live",
				identity: `${match[1]}:${match[5]}`,
				context: `${match[2]}:${match[3]}`,
				command: match[6]?.trim() ?? "",
			};
		}
		if (exitCode === 1 && line.length === 0 && stderr.trim().length === 0) return { outcome: "gone" };
		return { outcome: "unreadable", reason: `ps_exit_${exitCode}` };
	} catch (error) {
		return { outcome: "unreadable", reason: sanitizeDiagnostic(String(error)) };
	}
}

/**
 * The SDK router's own verdict that it serves no host for the session, in any
 * code the supported GJC versions use for it. Broker transport failures
 * (`broker_unavailable`, timeouts, unparsable output) carry no envelope code
 * and never match.
 */
export function isSessionUnavailable(error: unknown): boolean {
	return isSessionGoneCode(sdkErrorCode(error));
}

function sdkErrorCode(error: unknown): string | undefined {
	if (error instanceof OpRefRejectedError) return stableErrorCode(error.code);
	if (error instanceof GjcCliError) return stableErrorCode(envelopeErrorCode(error.details));
	return undefined;
}

function stableErrorCode(value: unknown): string | undefined {
	if (typeof value !== "string" || !/^[a-z0-9_.-]{1,64}$/i.test(value)) return undefined;
	return value;
}

function isConditionalAbortUnsupportedError(error: unknown): boolean {
	const details = recordOf(error instanceof GjcCliError ? error.details : undefined);
	const candidates = [
		details?.message,
		error instanceof GjcCliError ? error.stderr : undefined,
		error instanceof Error ? error.message : undefined,
	];
	return candidates.some(
		(candidate) => typeof candidate === "string" && /Unknown turn\.abort terminal field/i.test(candidate),
	);
}

/**
 * The rebindable code of a session.create failure whose idempotency key can
 * never succeed, or undefined when the same key must be retried.
 *
 * gjc <= 0.17 reported a condemned key by its internal code (`terminal_uncertain`,
 * `spawn_failed`, ...). gjc 0.18's public error contract collapses every
 * internal code to `operation_failed`; the only remaining evidence that the key
 * itself is undecidable is `outcomeCertainty: "unknown"` with that exact key
 * named as a reference. Measured on gaebal-gajae 2026-09-30: 32 creates left
 * `terminal_uncertain` by a broker kill loop answered exactly that envelope,
 * deterministically, on every replay, and six channels stayed mute for hours.
 * A bare `operation_failed` without the key reference stays a same-key retry.
 */
function poisonedCreateKeyCode(error: unknown, idempotencyKey: string): string | undefined {
	// GJC 0.19's legacy-history fence is not a disposable poisoned key. Its
	// public code is also operation_failed/unknown, but changing key or target
	// would bypass the broker's explicit requirement for operator reconciliation.
	if (error instanceof GjcCliError && error.diagnostics.includes("lifecycle_legacy_history_ambiguous"))
		return undefined;
	const code = sdkErrorCode(error);
	if (isRebindableCode(code)) return code;
	if (code !== "operation_failed" || !(error instanceof GjcCliError)) return undefined;
	const details = recordOf(error.details);
	if (details?.outcomeCertainty !== "unknown") return undefined;
	const references = Array.isArray(details.references) ? details.references : [];
	const namesKey = references.some((reference) => {
		const ref = recordOf(reference);
		return ref?.kind === "idempotencyKey" && ref.value === idempotencyKey;
	});
	return namesKey ? code : undefined;
}

/** A missing model is rejected before session.create can have any side effect. */
function unknownModelCreateError(error: unknown): GjcCliError | undefined {
	const details = recordOf(error instanceof GjcCliError ? error.details : undefined);
	const candidates = [
		details?.message,
		error instanceof GjcCliError ? error.stderr : undefined,
		error instanceof Error ? error.message : undefined,
	];
	for (const candidate of candidates) {
		if (typeof candidate !== "string") continue;
		const match =
			/(?:^|\r?\n)(?:\[Uncaught Exception\]\s*)?(?:Error:\s*)?Model "([^"\r\n]+)" not found(?:\r?\n|$)/i.exec(
				candidate,
			);
		if (!match?.[1]) continue;
		const model = sanitizeDiagnostic(match[1]).slice(0, 160);
		const message = `Model "${model}" not found`;
		return new GjcCliError(`gjc sdk session.create rejected unknown model "${model}"`, 0, "", {
			code: "model_not_found",
			message,
		});
	}
	return undefined;
}

const OUTCOME_CERTAINTIES = new Set(["applied", "not-applied", "unknown"]);
const RETRYABILITIES = new Set(["yes", "no", "unknown"]);

function sanitizedDetails(details: unknown): unknown {
	const code = stableErrorCode(envelopeErrorCode(details));
	const record = recordOf(details);
	const message = typeof record?.message === "string" ? sanitizeDiagnostic(record.message) : undefined;
	const outcomeCertainty =
		typeof record?.outcomeCertainty === "string" && OUTCOME_CERTAINTIES.has(record.outcomeCertainty)
			? record.outcomeCertainty
			: undefined;
	// Kept so a permanent refusal stays distinguishable from a retryable one after sanitization.
	const retryability =
		typeof record?.retryability === "string" && RETRYABILITIES.has(record.retryability)
			? record.retryability
			: undefined;
	// Only idempotency-key references survive: the gateway minted them, and
	// poisonedCreateKeyCode matches them exactly against the key it sent.
	const references = (Array.isArray(record?.references) ? record.references : []).flatMap((reference) => {
		const ref = recordOf(reference);
		const value = stableErrorCode(ref?.value);
		return ref?.kind === "idempotencyKey" && value ? [{ kind: "idempotencyKey", value }] : [];
	});
	return {
		...(code ? { code } : {}),
		...(message ? { message } : {}),
		...(outcomeCertainty ? { outcomeCertainty } : {}),
		...(retryability ? { retryability } : {}),
		...(references.length > 0 ? { references } : {}),
	};
}

function sanitizeSdkFailure(error: unknown): Error {
	if (error instanceof BrokerAuthorityError) return error;
	if (error instanceof OpRefRejectedError)
		return new OpRefRejectedError(
			error.opRef,
			stableErrorCode(error.code) ?? "sdk_error",
			sanitizedDetails(error.details),
		);
	// Preserve local pool saturation separately from broker unavailability.
	if (error instanceof GjcCommandQueueTimeoutError) return error;
	if (error instanceof GjcCliError) {
		const code = sdkErrorCode(error) ?? "sdk_error";
		return new GjcCliError(
			`gjc sdk request failed: ${code}`,
			error.exitCode,
			sanitizeDiagnostic(error.stderr),
			sanitizedDetails(error.details),
			error.diagnostics,
		);
	}
	return new Error(sanitizeDiagnostic(error instanceof Error ? error.message : String(error)) || "sdk_error");
}

/** Exact `busy` envelope code: the runtime refused the prompt because a turn is still running. */
export function isSessionBusy(error: unknown): boolean {
	return error instanceof GjcCliError && envelopeErrorCode(error.details) === SESSION_BUSY_CODE;
}

/** A refused relay control/query as the same GjcCliError the CLI transport raised, so callers classify once. */
function relayFailure(operation: string, response: RelayResponse): GjcCliError {
	const details = response.error ?? {};
	return new GjcCliError(`gjc sdk ${operation} reported failure: ${JSON.stringify(details)}`, 0, "", details);
}

function recordOf(value: unknown): Record<string, unknown> | undefined {
	return typeof value === "object" && value !== null && !Array.isArray(value)
		? (value as Record<string, unknown>)
		: undefined;
}

/** gjc's endpoint authority for one host of a session: the pair a bound `session.close` must match. */
type CloseAuthority = { readonly endpointGeneration: number; readonly endpointIncarnation: string };

/** An authenticated broker answer that the operation was not applied, or that its session is gone. */
function isRefusedOutcome(error: unknown): boolean {
	if (!(error instanceof GjcCliError)) return false;
	return recordOf(error.details)?.outcomeCertainty === "not-applied" || isSessionGoneCode(sdkErrorCode(error));
}

/**
 * gjc answered an operation with a definite, permanent "not applied" (for
 * example a `usage` refusal of an unknown preset). Replaying the same request
 * cannot change that answer: `/model` reports it to the owner instead of
 * failing the platform message, and a refused session.create retires its
 * intent. A retryable refusal (`busy`) stays a failure that is retried, and a
 * gone session is not a refusal of the request: it keeps its own rebind path.
 */
export function isPermanentRefusal(error: unknown): error is GjcCliError {
	if (!(error instanceof GjcCliError)) return false;
	const details = recordOf(error.details);
	return (
		details?.outcomeCertainty === "not-applied" &&
		details.retryability === "no" &&
		!isSessionGoneCode(sdkErrorCode(error))
	);
}

/** The runtime's stable error code of a refused model control: the only part of the refusal shown in chat. */
export function modelRefusalCode(error: GjcCliError): string {
	return sdkErrorCode(error) ?? "refused";
}

/**
 * Opening the session failed in a way no replay can change: the startup model
 * is unknown to gjc, or gjc definitely and permanently refused the bind. Any
 * other bind failure (transport, authority, ambiguous create) stays retryable.
 */
export function isPermanentBindFailure(error: unknown): error is GjcCliError {
	return error instanceof GjcCliError && (sdkErrorCode(error) === "model_not_found" || isPermanentRefusal(error));
}

/**
 * `model.set` landed but gjc permanently refused the thinking level that came
 * with it. The live model changed while the selection as a whole did not
 * apply, so this is neither a refusal (nothing changed) nor retryable.
 */
export class ModelPartiallyAppliedError extends GjcCliError {
	/** gjc's stable code for the refused thinking level. */
	readonly code: string;

	// Keeps GjcCliError's name and envelope shape so failure classifiers treat it as an SDK refusal.
	constructor(code: string) {
		super(`gjc sdk thinking.set refused (${code}) after model.set applied`, 0, "", {
			code,
			outcomeCertainty: "applied",
		});
		this.code = code;
	}
}

/**
 * One resume attempt per dead host: the closed session keeps its last host's
 * incarnation, and a successful resume replaces it. So a resend of the same
 * attempt (gateway restart mid-resume) reuses the key and gets gjc's ledger
 * replay, while resuming again after that host closes too is a new key - the
 * old one would replay a success whose endpoint is gone.
 */
export function sessionResumeKey(sessionId: string, epoch: number, hostIncarnation: string | undefined): string {
	return `gw-resume-${sessionId}-${epoch}-${hostIncarnation ?? "nohost"}`;
}

/** One in-flight create per origin and epoch: repository/model are request data, not operation identity. */
function createScope(input: SessionBindInput): string {
	return JSON.stringify([input.originKey, input.epoch]);
}

function sessionCreateInput(
	repo: string,
	model: GjcModelSelection | undefined,
	environment: ReturnType<typeof installLaneGuard> | undefined,
): string {
	return JSON.stringify({
		cwd: repo,
		...environment,
		// A fresh session host boots the full agent (~10s measured on the persona
		// host); the runtime's 10s default readiness cutoff turns a slow-but-healthy
		// cold start into spawn_failed. Use the maximum budget: create is idempotent
		// under its key either way.
		readinessTimeoutMs: SESSION_CREATE_READINESS_MS,
		// session.create takes a bare model id; a `:level` suffix is applied with
		// thinking.set once the host is up (see bind()).
		...(typeof model === "string"
			? { modelId: splitThinkingSuffix(model).model }
			: model
				? { modelPreset: model.preset }
				: {}),
	});
}
