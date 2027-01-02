import { randomUUID } from "node:crypto";
import { mkdir, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { isAbsolute, join, resolve } from "node:path";
import { homeLayout, openProcessOwnershipHandle } from "@gajae-gateway/home";
import { CLI_ENGINES, type CliEngine, type PromptImage } from "@gajae-gateway/protocol";
import {
	assertValidOpRef,
	type BrokerSession,
	GjcCliError,
	isTerminalStatus,
	type LastAssistantResult,
	type PromptStatusBody,
	type SendReceipt,
	type StatusReport,
} from "@gajae-gateway/subsession";
import { type GjcModelSelection, type GjcServiceTier, isServiceTierSupportedByEngine } from "../config";
import { installLaneGuard } from "../guard/gh-guard";
import { reconcileCliMonitorOverrides } from "../monitors/registry";
import type { Store } from "../store";
import type { BrokerAuthority } from "../store/groups/bindings";
import type { CliClient, CliSpawnedProcess } from "./cli-client";
import { validateCliModelSelection } from "./cli-profiles";
import { type CliStreamEvent, type CliTurnDecoder, CliTurnFrameTranslator } from "./cli-stream";
import type { CliTurnAdapter } from "./cli-turn-adapter";
import { sanitizeDiagnostic, sanitizeDiagnosticDetail } from "./rebind";
import {
	isDeliverableReply,
	PromptSubmissionDeadlineExpiredError,
	processCommand,
	type RunningHostJob,
	type SessionAbortInput,
	type SessionAbortOutcome,
	type SessionBindInput,
	type SessionBinding,
	type SessionCompactionInput,
	type SessionCompactionResult,
	type SessionContextUsage,
	type SessionLiveness,
	type SessionPort,
	type SessionRequestInput,
	type SessionRequestResult,
	SessionRequestTimeoutError,
	type SessionSendInput,
	type SessionSteerInput,
	SessionTerminalError,
	type TerminateHostOutcome,
	type WorkerOutputInput,
	type WorkerOutputResult,
} from "./session-port";
import { SESSION_PRINCIPAL_ENV, sessionPrincipalToken } from "./session-principal";
import type {
	RelayRequestOptions,
	RelayResponse,
	TailAttachInput,
	TailFrame,
	TailHandle,
	TurnCorrelation,
} from "./tail-runner";

export type CliProducerEnvValue =
	| { readonly outcome: "found"; readonly value: string }
	| { readonly outcome: "absent" }
	| { readonly outcome: "unreadable"; readonly reason: string };

export interface CliProducerSnapshot {
	readonly identity: string;
	readonly command: string;
	readonly env: (name: string) => Promise<CliProducerEnvValue>;
}

export type CliProducerInspection =
	| { readonly outcome: "live"; readonly snapshot: CliProducerSnapshot }
	| { readonly outcome: "gone" }
	| { readonly outcome: "unreadable"; readonly reason: string };

export interface CliProcessHandle {
	signal(signal: "SIGTERM" | "SIGKILL"): boolean;
	close(): void;
}

export interface CliProcessControl {
	inspect(pid: number): Promise<CliProducerInspection>;
	/**
	 * Pins `pid` to an ownership handle before the final identity check so a
	 * later signal cannot retarget a reused PID. Undefined where the platform
	 * cannot provide one (for example macOS): callers must leave the fence
	 * unresolved instead of signalling by PID.
	 */
	openOwnershipHandle(pid: number): CliProcessHandle | undefined;
}

/**
 * Reports persisted conversation model overrides that a CLI engine cannot
 * serve. The shared `conversation_model` row is deliberately not rewritten:
 * it stores the owner's selection as typed, and the engine resolves GJC profile
 * presets to its own selector only for the live session. Writing that selector back
 * used to turn a profile ID such as `agy-balanced` into `gemini-4-pro:high`,
 * which a later cutover to GJC would feed to `model.profile.set` as a profile ID.
 */
export async function inspectCliModelOverrides(
	engine: CliEngine,
	database: Store,
	agentDir: string | undefined,
	log?: (line: string) => void,
): Promise<{ readonly checked: number; readonly incompatible: number }> {
	let checked = 0;
	let incompatible = 0;
	for (const override of database.bindings.modelOverrides()) {
		checked += 1;
		const validation = await validateCliModelSelection(engine, override.selection, agentDir);
		if (validation.ok) continue;
		incompatible += 1;
		log?.(
			`${engine}_model_override_incompatible origin=${override.originKey} reason=${sanitizeDiagnostic(validation.error)}`,
		);
	}
	return { checked, incompatible };
}

export interface CliSessionPortOptions {
	readonly gatewayHome?: string;
	readonly workspace: string;
	readonly database: Store;
	readonly client: CliClient;
	readonly adapter: CliTurnAdapter;
	/** Extra directories every turn may use, from the engine config. */
	readonly addDirs?: readonly string[];
	readonly authority: BrokerAuthority;
	readonly stallTimeoutMs?: number;
	readonly gjcAgentDir?: string;
	readonly maxCachedTerminalOperations?: number;
	readonly maxPersistedTerminalOperations?: number;
	readonly persistedTerminalOperationTtlMs?: number;
	readonly now?: () => number;
	readonly sleep?: (ms: number) => Promise<void>;
	readonly onSessionPrincipalDelivered?: () => void;
	readonly processControl?: CliProcessControl;
	readonly log?: (line: string) => void;
}

interface CliOperationRecord {
	readonly sessionId: string;
	readonly repo: string;
	readonly opRef: string;
	readonly commandId: string;
	readonly turnId: string;
	readonly acceptedAt: number;
	readonly startedAt: number;
	lastActivityAt: number;
	pid?: number;
	producerToken?: string;
	status: "accepted" | "in_flight" | "terminal_ok" | "failed";
	submitted: boolean;
	/** True while an unconfirmed live child keeps this operation's producer fenced. */
	terminationUnconfirmed?: boolean;
	terminalAt?: number;
	replyText?: string;
	stopReason?: string;
	errorCode?: string;
	errorMessage?: string;
	errorPhase?: string;
	contextUsage?: SessionContextUsage;
	/** Estimated content bytes for the first context sample after a compaction. */
	turnAddedBytes?: TurnAddedBytes;
	/** True once this turn's post-compaction growth was consumed or accumulated. */
	sampleSettled?: boolean;
	readonly completion: Promise<void>;
	resolveCompletion: () => void;
}

interface PersistedCliOperation {
	readonly status: "accepted" | "in_flight" | "terminal_ok" | "failed";
	readonly submitted?: boolean;
	readonly commandId: string;
	readonly turnId: string;
	readonly acceptedAt: number;
	readonly startedAt: number;
	readonly repo?: string;
	readonly pid?: number;
	readonly producerToken?: string;
	readonly terminalAt?: number;
	readonly replyText?: string;
	readonly stopReason?: string;
	readonly errorCode?: string;
	readonly errorMessage?: string;
	readonly errorPhase?: string;
	readonly contextUsage?: SessionContextUsage;
	readonly terminationUnconfirmed?: boolean;
}

interface CliTurnEnvironment {
	readonly env: Record<string, string>;
	readonly unsetEnv: readonly string[];
}

interface CliSendObservation {
	readonly deadlineAtMs: number;
	readonly timeout: () => Error;
}

interface ActiveTurnState {
	readonly opRef: string;
	readonly child: CliSpawnedProcess;
	readonly startedAt: number;
	lastActivityAt: number;
}

interface PersistentWorker {
	readonly sessionId: string;
	readonly repo: string;
	readonly child: CliSpawnedProcess;
	readonly decoder: CliTurnDecoder;
	readonly modelKey: string;
	readonly producerToken: string;
	activeTurn?: {
		readonly op: CliOperationRecord;
		readonly translator: CliTurnFrameTranslator;
		readonly relay: TailHandle | undefined;
		readonly resolveTurn: () => void;
		lastActivityAt: number;
		sawResult: boolean;
		lastText: string;
	};
	recycleAfterTurn: boolean;
	closed: boolean;
	lastUsedAt: number;
}

interface StagedImages {
	readonly dir?: string;
	readonly paths: readonly string[];
}

interface ProducerFence {
	readonly key: string;
	/** Persisted `<engine>_op:` meta key; absent for a runtime-only worker fence. */
	readonly metaKey?: string;
	readonly sessionId: string;
	readonly opRef?: string;
	readonly pid: number;
	readonly startedAt: number;
	readonly producerToken?: string;
	/** Live child handle whose `exited` promise confirms its own exit. */
	readonly child?: CliSpawnedProcess;
	childExited?: boolean;
	identity?: string;
	command?: string;
	unresolvedReason?: string;
}

function persistedOperationNeedsProducerFence(record: PersistedCliOperation): boolean {
	return record.status === "accepted" || record.status === "in_flight" || record.terminationUnconfirmed === true;
}

const DEFAULT_STALL_TIMEOUT_MS = 120_000;
const DEFAULT_MAX_CACHED_TERMINAL_OPERATIONS = 128;
const DEFAULT_PERSISTED_TERMINAL_OPERATION_TTL_MS = 7 * 24 * 60 * 60_000;
const DEFAULT_REQUEST_WAIT_MS = 30 * 60_000;
const DEFAULT_REQUEST_POLL_MS = 100;
const DEFAULT_BUSY_WAIT_MS = 10 * 60_000;
const BUSY_POLL_MS = 250;
const PRODUCER_TERM_GRACE_MS = 2_000;
const PRODUCER_KILL_GRACE_MS = 1_000;
const PRODUCER_EXIT_POLL_MS = 25;

/**
 * Conservative bytes-per-token ratio for a turn's added content. AGY reports
 * token usage only with a turn result, so the first context sample after a
 * compaction also includes the following turn's prompt, tool activity, and
 * reply. Counting 6 UTF-8 bytes per token deliberately undercounts the ~3-4
 * bytes/token typical of English and code (and undercounts denser CJK text), so
 * the discount cannot turn a genuinely non-reducing compaction into an apparent
 * reduction while still crediting ordinary turn growth.
 */
const COMPACTION_TURN_TOKEN_ESTIMATE_BYTES = 6;

function contentBytes(value: unknown): number {
	if (value === undefined || value === null) return 0;
	if (typeof value === "string") return Buffer.byteLength(value, "utf8");
	try {
		return Buffer.byteLength(JSON.stringify(value) ?? "", "utf8");
	} catch {
		return 0;
	}
}

function estimateTurnTokensFromBytes(bytes: number): number {
	if (bytes <= 0) return 0;
	return Math.max(1, Math.floor(bytes / COMPACTION_TURN_TOKEN_ESTIMATE_BYTES));
}

interface CompactionSampleState {
	readonly bytes: number;
	readonly unmeasured: boolean;
}

/**
 * Durable accumulator for post-compaction turn growth while no token sample has
 * arrived yet. Legacy pending markers are the bare string `"1"` (zero bytes).
 * `unmeasured` marks an interrupted in-flight turn whose growth was not tracked.
 */
function parseCompactionSampleState(value: string | undefined): CompactionSampleState | undefined {
	if (value === undefined) return undefined;
	if (value === "1") return { bytes: 0, unmeasured: false };
	try {
		const parsed = JSON.parse(value) as { readonly bytes?: unknown; readonly unmeasured?: unknown };
		if (parsed !== null && typeof parsed === "object" && typeof parsed.bytes === "number") {
			if (Number.isSafeInteger(parsed.bytes) && parsed.bytes >= 0)
				return { bytes: parsed.bytes, unmeasured: parsed.unmeasured === true };
		}
	} catch {}
	return { bytes: 0, unmeasured: false };
}

function serializeCompactionSampleState(state: CompactionSampleState): string {
	return JSON.stringify({ bytes: state.bytes, ...(state.unmeasured ? { unmeasured: true } : {}) });
}

interface TurnAddedBytes {
	promptBytes: number;
	assistantTextBytes: number;
	readonly toolParameterBytes: Map<number, number>;
	readonly toolOutputBytes: Map<number, number>;
}

function createTurnAddedBytes(promptText: string): TurnAddedBytes {
	return {
		promptBytes: Buffer.byteLength(promptText, "utf8"),
		assistantTextBytes: 0,
		toolParameterBytes: new Map(),
		toolOutputBytes: new Map(),
	};
}

function parsePersistedCliOperation(raw: string): PersistedCliOperation | undefined {
	try {
		const value: unknown = JSON.parse(raw);
		if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
		const record = value as Record<string, unknown>;
		if (
			(record.status !== "accepted" &&
				record.status !== "in_flight" &&
				record.status !== "terminal_ok" &&
				record.status !== "failed") ||
			typeof record.commandId !== "string" ||
			typeof record.turnId !== "string" ||
			typeof record.acceptedAt !== "number" ||
			typeof record.startedAt !== "number"
		)
			return undefined;
		return value as PersistedCliOperation;
	} catch {
		return undefined;
	}
}

function isEsrch(error: unknown): boolean {
	return (error as NodeJS.ErrnoException | undefined)?.code === "ESRCH";
}

async function readProcessEnvValue(pid: number, name: string): Promise<CliProducerEnvValue> {
	if (process.platform === "linux") {
		try {
			const text = await readFile(`/proc/${pid}/environ`, "utf8");
			const prefix = `${name}=`;
			const entry = text.split("\0").find((value) => value.startsWith(prefix));
			return entry === undefined ? { outcome: "absent" } : { outcome: "found", value: entry.slice(prefix.length) };
		} catch (error) {
			const code = (error as NodeJS.ErrnoException).code;
			if (code === "ENOENT" || code === "ENOTDIR") return { outcome: "absent" };
			return {
				outcome: "unreadable",
				reason: sanitizeDiagnostic(error instanceof Error ? error.message : String(error)) || "environ_unreadable",
			};
		}
	}
	try {
		const proc = Bun.spawn(["ps", "-p", String(pid), "-ww", "-E", "-o", "command="], {
			stdout: "pipe",
			stderr: "ignore",
			env: { ...process.env, LC_ALL: "C" },
		});
		const [output, exitCode] = await Promise.all([new Response(proc.stdout).text(), proc.exited]);
		if (exitCode !== 0) return { outcome: "unreadable", reason: `ps_exit_${exitCode}` };
		const pattern = new RegExp(`(?:^|\\s)${name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}=([^\\s]*)`);
		const match = output.match(pattern);
		return match ? { outcome: "found", value: match[1] ?? "" } : { outcome: "absent" };
	} catch (error) {
		return {
			outcome: "unreadable",
			reason: sanitizeDiagnostic(error instanceof Error ? error.message : String(error)) || "ps_failed",
		};
	}
}

const defaultCliProcessControl: CliProcessControl = {
	async inspect(pid) {
		const inspection = await processCommand(pid);
		if (inspection.outcome === "gone") return { outcome: "gone" };
		if (inspection.outcome === "unreadable") return { outcome: "unreadable", reason: inspection.reason };
		return {
			outcome: "live",
			snapshot: {
				identity: inspection.identity,
				command: inspection.command,
				env: (name) => readProcessEnvValue(pid, name),
			},
		};
	},
	openOwnershipHandle(pid) {
		return openProcessOwnershipHandle(pid);
	},
};

async function signalProducerThroughHandle(
	handle: CliProcessHandle,
	processControl: CliProcessControl,
	pid: number,
	signal: "SIGTERM" | "SIGKILL",
): Promise<"signalled" | "gone" | "failed"> {
	try {
		if (handle.signal(signal)) return "signalled";
	} catch (error) {
		if (isEsrch(error)) return "gone";
	}
	const after = await processControl.inspect(pid);
	return after.outcome === "gone" ? "gone" : "failed";
}

function isPersistedProducerCommand(engine: CliEngine, command: string): boolean {
	switch (engine) {
		case "agy":
			return (
				command.includes("--input-format stream-json") &&
				command.includes("--output-format stream-json") &&
				!command.includes("--verbose")
			);
		case "claude":
			return command.includes("--output-format stream-json") && command.includes("--verbose");
		case "codex":
			return command.includes("exec --json");
	}
}

async function persistedProducerIdentityMatches(
	engine: CliEngine,
	snapshot: CliProducerSnapshot,
	record: PersistedCliOperation,
): Promise<"match" | "mismatch" | "unreadable" | "unproven"> {
	if (record.producerToken !== undefined) {
		const env = await snapshot.env(`GAJAEWAY_${engine.toUpperCase()}_PRODUCER_TOKEN`);
		if (env.outcome === "unreadable") return "unreadable";
		if (env.outcome === "absent") return "mismatch";
		return env.value === record.producerToken ? "match" : "mismatch";
	}
	// Without a token, a reused pid can belong to a CLI the user started themselves.
	// Its command line alone never justifies a kill.
	return isPersistedProducerCommand(engine, snapshot.command) ? "unproven" : "mismatch";
}

async function inspectVerifiedPersistedProducer(
	processControl: CliProcessControl,
	engine: CliEngine,
	record: PersistedCliOperation,
	expected: { readonly pid: number; readonly identity: string; readonly command: string },
): Promise<"live" | "gone" | "unreadable"> {
	const inspection = await processControl.inspect(expected.pid);
	if (inspection.outcome === "gone") return "gone";
	if (inspection.outcome === "unreadable") return "unreadable";
	const identity = await persistedProducerIdentityMatches(engine, inspection.snapshot, record);
	if (identity === "unreadable") return "unreadable";
	if (
		identity === "mismatch" ||
		inspection.snapshot.identity !== expected.identity ||
		inspection.snapshot.command !== expected.command
	)
		return "gone";
	return "live";
}

interface PersistedProducerFenceContext {
	readonly processControl: CliProcessControl;
	readonly now: () => number;
	readonly sleep: (ms: number) => Promise<void>;
}

async function fencePersistedCliProducer(
	engine: CliEngine,
	record: PersistedCliOperation,
	context: PersistedProducerFenceContext,
): Promise<{ readonly outcome: "terminated" | "gone" | "unresolved"; readonly reason?: string }> {
	const pid = record.pid;
	if (pid === undefined) return { outcome: "gone" };
	const initial = await context.processControl.inspect(pid);
	if (initial.outcome === "gone") return { outcome: "gone" };
	if (initial.outcome === "unreadable")
		return { outcome: "unresolved", reason: `inspect_unreadable:${initial.reason}` };
	const identity = await persistedProducerIdentityMatches(engine, initial.snapshot, record);
	if (identity === "unreadable") return { outcome: "unresolved", reason: "identity_env_unreadable" };
	if (identity === "unproven") return { outcome: "unresolved", reason: "identity_unproven" };
	if (identity === "mismatch") return { outcome: "gone" };
	const expected = { pid, identity: initial.snapshot.identity, command: initial.snapshot.command };
	const handle = context.processControl.openOwnershipHandle(pid);
	if (handle === undefined) {
		const current = await context.processControl.inspect(pid);
		if (current.outcome === "gone") return { outcome: "gone" };
		if (current.outcome === "unreadable")
			return { outcome: "unresolved", reason: `inspect_unreadable:${current.reason}` };
		const currentIdentity = await persistedProducerIdentityMatches(engine, current.snapshot, record);
		if (currentIdentity === "unreadable") return { outcome: "unresolved", reason: "identity_env_unreadable" };
		if (currentIdentity === "unproven") return { outcome: "unresolved", reason: "identity_unproven" };
		if (
			currentIdentity === "mismatch" ||
			current.snapshot.identity !== expected.identity ||
			current.snapshot.command !== expected.command
		) {
			return { outcome: "gone" };
		}
		return { outcome: "unresolved", reason: "ownership_handle_unavailable" };
	}
	try {
		for (const [signal, graceMs] of [
			["SIGTERM", PRODUCER_TERM_GRACE_MS],
			["SIGKILL", PRODUCER_KILL_GRACE_MS],
		] as const) {
			const verified = await inspectVerifiedPersistedProducer(context.processControl, engine, record, expected);
			if (verified === "gone") return { outcome: "gone" };
			if (verified === "unreadable") return { outcome: "unresolved", reason: "verify_unreadable" };
			const signalled = await signalProducerThroughHandle(handle, context.processControl, pid, signal);
			if (signalled === "gone") return { outcome: "gone" };
			if (signalled === "failed") return { outcome: "unresolved", reason: "signal_failed" };
			const deadline = context.now() + graceMs;
			for (;;) {
				const inspection = await context.processControl.inspect(pid);
				if (inspection.outcome === "gone") return { outcome: "terminated" };
				if (inspection.outcome === "unreadable")
					return { outcome: "unresolved", reason: `inspect_unreadable:${inspection.reason}` };
				const currentIdentity = await persistedProducerIdentityMatches(engine, inspection.snapshot, record);
				if (currentIdentity === "unreadable") return { outcome: "unresolved", reason: "identity_env_unreadable" };
				if (
					currentIdentity === "mismatch" ||
					inspection.snapshot.identity !== expected.identity ||
					inspection.snapshot.command !== expected.command
				)
					return { outcome: "gone" };
				const remaining = deadline - context.now();
				if (remaining <= 0) break;
				await context.sleep(Math.min(PRODUCER_EXIT_POLL_MS, remaining));
			}
		}
		return { outcome: "unresolved", reason: "termination_unconfirmed" };
	} finally {
		handle.close();
	}
}

export interface CliPriorProducerFenceResult {
	readonly inspected: number;
	readonly stopped: number;
	readonly unresolved: readonly {
		readonly engine: CliEngine;
		readonly key: string;
		readonly pid: number;
		readonly reason: string;
	}[];
}

export interface FencePriorCliProducersOptions {
	readonly database: Store;
	readonly processControl?: CliProcessControl;
	readonly now?: () => number;
	readonly sleep?: (ms: number) => Promise<void>;
}

/**
 * Stops every persisted CLI-engine producer that still needs a fence before a
 * cutover commits new authority. An unresolvable producer is reported so the
 * cutover can refuse the authority switch instead of letting the old engine
 * continue acting after the switch.
 */
export async function fencePriorCliProducers(
	options: FencePriorCliProducersOptions,
): Promise<CliPriorProducerFenceResult> {
	const context: PersistedProducerFenceContext = {
		processControl: options.processControl ?? defaultCliProcessControl,
		now: options.now ?? (() => Date.now()),
		sleep: options.sleep ?? ((ms) => new Promise((done) => setTimeout(done, ms))),
	};
	const core = options.database.core;
	let inspected = 0;
	let stopped = 0;
	const unresolved: Array<{
		readonly engine: CliEngine;
		readonly key: string;
		readonly pid: number;
		readonly reason: string;
	}> = [];
	for (const engine of CLI_ENGINES) {
		for (const key of core.metaKeysInRange(`${engine}_op:`, `${engine}_op;`)) {
			const raw = core.metaGet(key);
			if (raw === undefined) continue;
			const record = parsePersistedCliOperation(raw);
			if (!record || !persistedOperationNeedsProducerFence(record)) continue;
			if (record.pid === undefined) continue;
			inspected += 1;
			const result = await fencePersistedCliProducer(engine, record, context);
			if (result.outcome === "terminated" || result.outcome === "gone") {
				if (result.outcome === "terminated") stopped += 1;
				continue;
			}
			unresolved.push({
				engine,
				key,
				pid: record.pid,
				reason: result.reason ?? "unresolved",
			});
		}
	}
	return { inspected, stopped, unresolved };
}

function imageExtension(mediaType: string): string {
	const normalized = mediaType.toLowerCase();
	if (normalized.includes("png")) return "png";
	if (normalized.includes("webp")) return "webp";
	if (normalized.includes("gif")) return "gif";
	return "jpg";
}

function composeCliPrompt(input: SessionSendInput, stagedImagePaths: readonly string[]): string {
	const parts: string[] = [];
	const preamble = input.systemPreamble?.trim();
	if (preamble) {
		parts.push(preamble);
		parts.push("---");
	}
	parts.push(input.text);
	if (stagedImagePaths.length > 0) {
		parts.push(
			[
				"[Attached inbound images saved locally for this turn; inspect with your file/image reading tool if relevant:]",
				...stagedImagePaths.map((p) => `- ${p}`),
			].join("\n"),
		);
	}
	return parts.join("\n\n");
}

const NO_RESULT_CODE = new RegExp(
	`^(?:${CLI_ENGINES.join("|")})_(?:interrupted|exit_\\d+|stream_error|worker_exited|persistent_write_failed)$`,
);

/**
 * True when a CLI turn received its prompt but ended without reporting a result:
 * a restart cut it off, or its process died. It may already have acted, so an
 * unattended caller must not send the same work again.
 */
export function endedWithoutResult(status: PromptStatusBody): boolean {
	return (
		status.status === "failed" &&
		status.outcome?.phase !== "submission" &&
		NO_RESULT_CODE.test(status.error?.code ?? "")
	);
}

function normalizeStatusReport(
	engine: CliEngine,
	record: CliOperationRecord | PersistedCliOperation,
	opRef: string,
): StatusReport {
	const terminal = record.status === "terminal_ok" || record.status === "failed";
	const failedCode = `${engine}_turn_failed`;
	const body: PromptStatusBody = {
		status: record.status,
		commandId: record.commandId,
		turnId: record.turnId,
		clientRef: opRef,
		acceptedAt: record.acceptedAt,
		startedAt: record.startedAt,
		...(record.terminalAt === undefined ? {} : { terminalAt: record.terminalAt }),
		receiptState: record.status === "terminal_ok" ? (record.replyText !== undefined ? "present" : "missing") : "absent",
		...(record.status === "terminal_ok"
			? { outcome: { reason: record.stopReason ?? "end_turn" } }
			: record.status === "failed"
				? {
						error: {
							code: record.errorCode ?? failedCode,
							message: record.errorMessage ?? `${engine} turn failed`,
						},
						outcome: {
							kind: "error",
							reason: record.errorCode ?? failedCode,
							code: record.errorCode ?? failedCode,
							message: record.errorMessage ?? `${engine} turn failed`,
							...(record.errorPhase === undefined ? {} : { phase: record.errorPhase }),
						},
					}
				: {}),
	};
	return {
		operationRef: opRef,
		status: body,
		summaryCompleted: terminal,
	};
}

class CliTailHandle implements TailHandle {
	readonly sessionId: string;
	readonly brokerGeneration: number;
	readonly ready: Promise<void> = Promise.resolve();
	readonly #input: TailAttachInput;
	readonly #onClose: (handle: CliTailHandle) => void;
	readonly #now: () => number;
	#closed = false;
	#observing = false;
	#turnRunning = false;
	#activeOpRef: string | undefined;
	#lastActivityAt: number;
	#stalledReported = false;
	#deliveryChain: Promise<void> = Promise.resolve();

	constructor(input: TailAttachInput, now: () => number, onClose: (handle: CliTailHandle) => void) {
		this.sessionId = input.sessionId;
		this.brokerGeneration = input.brokerGeneration;
		this.#input = input;
		this.#now = now;
		this.#onClose = onClose;
		this.#lastActivityAt = now();
	}

	get connectionEpoch(): number | undefined {
		return this.#closed ? undefined : 1;
	}

	get isClosed(): boolean {
		return this.#closed;
	}

	get isTurnRunning(): boolean {
		return this.#turnRunning;
	}

	get activeOpRef(): string | undefined {
		return this.#activeOpRef;
	}

	beginTurn(opRef: string, _correlation?: TurnCorrelation): void {
		this.#activeOpRef = opRef;
		this.#turnRunning = true;
		this.#lastActivityAt = this.#now();
		this.#stalledReported = false;
	}

	setObserving(observing: boolean): void {
		this.#observing = observing;
		void this.#observing;
	}

	correlate(opRef: string, _correlation: TurnCorrelation): void {
		if (!this.#activeOpRef) this.#activeOpRef = opRef;
	}

	setTurnRunning(running: boolean): void {
		this.#turnRunning = running;
		if (running) {
			this.#lastActivityAt = this.#now();
			this.#stalledReported = false;
		}
	}

	emitFrame(frame: TailFrame): void {
		if (this.#closed) return;
		this.#lastActivityAt = this.#now();
		this.#stalledReported = false;
		if (!frame.idle) {
			try {
				this.#input.onTurnActivity?.();
			} catch {
				/* observer errors must not break turn delivery */
			}
		} else {
			this.#turnRunning = false;
		}
		if (
			(frame.kind === "agent_start" || frame.kind === "agent_end" || frame.kind === "agent_failed") &&
			this.#input.onObserverLifecycle
		) {
			const kind = frame.kind;
			const correlated = frame.receiptOpRef !== undefined && frame.receiptOpRef === this.#activeOpRef;
			this.#deliveryChain = this.#deliveryChain
				.then(() => this.#input.onObserverLifecycle?.(kind, correlated))
				.catch(() => {});
		}
		if (this.#input.onFrame) {
			this.#deliveryChain = this.#deliveryChain.then(() => this.#input.onFrame?.(frame)).catch(() => {});
		}
	}

	checkStall(now: number, stallTimeoutMs: number): void {
		if (this.#closed || !this.#turnRunning || this.#stalledReported) return;
		const elapsedMs = now - this.#lastActivityAt;
		if (elapsedMs < stallTimeoutMs) return;
		this.#stalledReported = true;
		if (this.#input.onStall) {
			void Promise.resolve(
				this.#input.onStall({
					sessionId: this.sessionId,
					brokerGeneration: this.brokerGeneration,
					elapsedMs,
				}),
			).catch(() => {});
		}
	}

	async control(
		_operation: string,
		_input: Record<string, unknown>,
		_options?: RelayRequestOptions,
	): Promise<RelayResponse> {
		return {
			ok: false,
			error: { code: "unsupported_operation", message: "direct relay control is not used by CLI engines" },
		};
	}

	async query(_name: string, _input: Record<string, unknown>, _options?: RelayRequestOptions): Promise<RelayResponse> {
		return {
			ok: false,
			error: { code: "unsupported_query", message: "direct relay query is not used by CLI engines" },
		};
	}

	async sendReverseResponse(): Promise<void> {
		/* no-op for the CLI stream transport */
	}

	async drain(): Promise<void> {
		await this.#deliveryChain;
	}

	async close(): Promise<void> {
		if (this.#closed) return;
		this.#closed = true;
		this.#turnRunning = false;
		this.#onClose(this);
		try {
			this.#input.onClosed?.();
		} catch {
			/* ignore */
		}
	}
}

/**
 * Production SessionPort implementation for engines that run a vendor CLI
 * (`agy`, `claude`, `codex`) as a subprocess per turn, or per session for a
 * persistent transport. `CliTurnAdapter` supplies everything CLI-specific.
 *
 * Maps each gajae-way `(originKey, epoch)` to a durable gateway `sessionId`, and
 * lazily binds the CLI's native conversation id on the first turn so subsequent
 * turns resume full conversation context.
 */
export class CliSessionPort implements SessionPort {
	/** Only a persistent worker accepts live steering frames; per-turn engines queue follow-ups for the next turn. */
	readonly supportsLiveSteer: boolean;
	readonly #gatewayHome?: string;
	readonly #workspace: string;
	readonly #database: Store;
	readonly #client: CliClient;
	readonly #adapter: CliTurnAdapter;
	readonly #engine: CliEngine;
	readonly #producerTokenEnv: string;
	readonly #addDirs: readonly string[];
	readonly #authority: BrokerAuthority;
	readonly #gjcAgentDir: string | undefined;
	readonly #now: () => number;
	readonly #sleep: (ms: number) => Promise<void>;
	readonly #onSessionPrincipalDelivered?: () => void;
	readonly #processControl: CliProcessControl;
	readonly #log?: (line: string) => void;
	readonly #recovery: Promise<void>;
	readonly #hasInjectedProcessControl: boolean;
	readonly #chains = new Map<string, Promise<void>>();
	readonly #operations = new Map<string, CliOperationRecord>();
	readonly #sessionOperations = new Map<string, CliOperationRecord[]>();
	readonly #terminalOperations = new Set<string>();
	readonly #maxCachedTerminalOperations: number;
	readonly #maxPersistedTerminalOperations: number;
	readonly #persistedTerminalOperationTtlMs: number;
	readonly #pendingStarts = new Set<string>();
	/** Sessions reserved by send() while asynchronous preparation has not yet accepted. */
	readonly #preparingSends = new Map<string, symbol>();
	/** Cancels accepted launches that are still waiting for a CLI pool slot. */
	readonly #pendingLaunches = new Map<string, AbortController>();
	readonly #producerFences = new Map<string, ProducerFence>();
	readonly #activeTurns = new Map<string, ActiveTurnState>();
	readonly #tails = new Map<string, Set<CliTailHandle>>();
	readonly #persistentWorkers = new Map<string, PersistentWorker>();
	/** Live steer outcomes keyed by session and clientRef so replay never writes a second frame. */
	readonly #steerOutcomes = new Map<string, "accepted" | "uncertain">();
	readonly #sessionActivity = new Map<string, { state: string; at: number }>();
	#stallTimeoutMs: number;

	constructor(options: CliSessionPortOptions) {
		this.#gatewayHome = options.gatewayHome;
		this.#workspace = resolve(options.workspace);
		this.#database = options.database;
		this.#client = options.client;
		this.#adapter = options.adapter;
		this.#engine = options.adapter.engine;
		this.supportsLiveSteer = options.adapter.transport === "persistent";
		this.#producerTokenEnv = `GAJAEWAY_${this.#engine.toUpperCase()}_PRODUCER_TOKEN`;
		this.#addDirs = options.addDirs ?? [];
		this.#authority = { ...options.authority };
		this.#gjcAgentDir = options.gjcAgentDir;
		this.#stallTimeoutMs = options.stallTimeoutMs ?? DEFAULT_STALL_TIMEOUT_MS;
		const cacheLimit = options.maxCachedTerminalOperations;
		this.#maxCachedTerminalOperations =
			cacheLimit !== undefined && Number.isFinite(cacheLimit) && cacheLimit >= 1
				? Math.trunc(cacheLimit)
				: DEFAULT_MAX_CACHED_TERMINAL_OPERATIONS;
		const persistedLimit = options.maxPersistedTerminalOperations;
		this.#maxPersistedTerminalOperations =
			persistedLimit !== undefined && Number.isFinite(persistedLimit) && persistedLimit >= 0
				? Math.trunc(persistedLimit)
				: this.#maxCachedTerminalOperations;
		const persistedTtl = options.persistedTerminalOperationTtlMs;
		this.#persistedTerminalOperationTtlMs =
			persistedTtl !== undefined && Number.isFinite(persistedTtl) && persistedTtl >= 0
				? Math.trunc(persistedTtl)
				: DEFAULT_PERSISTED_TERMINAL_OPERATION_TTL_MS;
		this.#now = options.now ?? (() => Date.now());
		this.#sleep = options.sleep ?? ((ms) => new Promise((done) => setTimeout(done, ms)));
		this.#onSessionPrincipalDelivered = options.onSessionPrincipalDelivered;
		this.#processControl = options.processControl ?? defaultCliProcessControl;
		this.#hasInjectedProcessControl = options.processControl !== undefined;
		this.#log = options.log;
		this.#database.bindings.assertAuthority(this.#authority);
		this.#client.setIdleSlotReclaimer(() => this.#reclaimIdlePersistentWorker());
		this.#recovery = this.#reconcileInterruptedOperations();
	}

	/**
	 * An engine-qualified failure code, such as `agy_spawn_failed`. The prefix also
	 * keeps `spawn_failed` out of REBINDABLE_ERROR_CODES: here it is a retryable
	 * submission failure, not a poisoned session key.
	 */
	#code(name: string): string {
		return `${this.#engine}_${name}`;
	}

	#conversationMetaKey(sessionId: string): string {
		return `${this.#engine}_conv:${sessionId}`;
	}

	#conversationPolicyMetaKey(sessionId: string): string {
		return `${this.#engine}_conv_policy:${sessionId}`;
	}

	#modelMetaKey(sessionId: string): string {
		return `${this.#engine}_model:${sessionId}`;
	}

	#operationMetaKey(sessionId: string, opRef: string): string {
		return `${this.#engine}_op:${sessionId}:${opRef}`;
	}

	#compactionSamplePendingKey(sessionId: string): string {
		return `${this.#engine}_compaction_sample:${sessionId}`;
	}

	#operationMetaKeys(): string[] {
		return this.#database.core.metaKeysInRange(`${this.#engine}_op:`, `${this.#engine}_op;`);
	}

	#operationIdentity(key: string): { readonly sessionId: string; readonly opRef: string } | undefined {
		const prefix = `${this.#engine}_op:`;
		if (!key.startsWith(prefix)) return undefined;
		const body = key.slice(prefix.length);
		const separator = body.indexOf(":");
		if (separator <= 0 || separator === body.length - 1) return undefined;
		return { sessionId: body.slice(0, separator), opRef: body.slice(separator + 1) };
	}

	#newTranslator(record: CliOperationRecord): CliTurnFrameTranslator {
		return new CliTurnFrameTranslator(
			{ opRef: record.opRef, commandId: record.commandId, turnId: record.turnId },
			this.#engine,
		);
	}

	async #awaitRecovery(): Promise<void> {
		await this.#recovery;
	}

	async bind(input: SessionBindInput): Promise<SessionBinding> {
		this.#database.bindings.assertAuthority(this.#authority);
		await this.#awaitRecovery();
		const repo = resolve(input.repo || this.#workspace);
		const startupModel = input.model === undefined ? undefined : await this.#validatedSelection(input.model);
		const existing = this.#database.bindings.getSessionRecord(input.originKey);
		if (existing && existing.epoch === input.epoch && existing.sessionId) {
			try {
				const owned = this.#database.bindings.assertOwnedSession(existing.sessionId, repo, this.#authority);
				if (startupModel !== undefined) this.#setSessionModel(owned.sessionId, startupModel);
				this.#touchActivity(owned.sessionId, "idle");
				return {
					sessionId: owned.sessionId,
					originKey: owned.originKey,
					epoch: owned.epoch,
					repo: owned.repo,
					...(startupModel !== undefined ? { startupModelApplied: true } : {}),
				};
			} catch {
				/* existing row belongs to another authority or repo; create a fresh binding below */
			}
		}

		const sessionId = randomUUID();
		this.#database.transaction((tx) => {
			this.#database.bindings.recordOwnedBinding(tx, {
				sessionId,
				originKey: input.originKey,
				epoch: input.epoch,
				repo,
				authority: this.#authority,
			});
		});
		if (startupModel !== undefined) this.#setSessionModel(sessionId, startupModel);
		this.#touchActivity(sessionId, "idle");
		return {
			sessionId,
			originKey: input.originKey,
			epoch: input.epoch,
			repo,
			...(startupModel !== undefined ? { startupModelApplied: true } : {}),
		};
	}

	async resume(input: { sessionId: string; repo: string; originKey: string; epoch: number }): Promise<SessionBinding> {
		await this.#awaitRecovery();
		const repo = resolve(input.repo || this.#workspace);
		const owned = this.#database.bindings.assertOwnedSession(input.sessionId, repo, this.#authority);
		this.#touchActivity(owned.sessionId, "idle");
		return {
			sessionId: owned.sessionId,
			originKey: owned.originKey,
			epoch: owned.epoch,
			repo: owned.repo,
		};
	}

	async inspect(input: { sessionId: string; repo: string }): Promise<BrokerSession | undefined> {
		try {
			await this.#awaitRecovery();
			await this.#settleProducerFences(input.sessionId);
			const owned = this.#database.bindings.assertOwnedSession(
				input.sessionId,
				resolve(input.repo || this.#workspace),
				this.#authority,
			);
			const active = this.#activeTurns.get(input.sessionId);
			const fence = this.#sessionProducerFence(input.sessionId);
			const starting = this.#pendingStarts.has(input.sessionId);
			const activity = this.#sessionActivity.get(input.sessionId);
			return {
				sessionId: owned.sessionId,
				repo: owned.repo,
				...(active ? { pid: active.child.pid } : fence ? { pid: fence.pid } : {}),
				live: this.#client.isAvailable || active !== undefined || starting || fence !== undefined,
				deleted: false,
				activityState: active || starting || fence ? "running" : (activity?.state ?? "idle"),
				lastHeartbeatAt: active?.lastActivityAt ?? fence?.startedAt ?? activity?.at ?? this.#now(),
			};
		} catch {
			return undefined;
		}
	}

	async liveness(input: { sessionId: string; repo: string; queueTimeoutMs?: number }): Promise<SessionLiveness> {
		const inspected = await this.inspect({ sessionId: input.sessionId, repo: input.repo });
		if (!inspected) {
			return { live: false, disowned: true, deleted: false };
		}
		const active = this.#activeTurns.get(input.sessionId);
		const fence = this.#sessionProducerFence(input.sessionId);
		const starting = this.#pendingStarts.has(input.sessionId);
		const activity = this.#sessionActivity.get(input.sessionId);
		return {
			live: inspected.live,
			disowned: false,
			deleted: false,
			workspace: inspected.repo,
			activity: {
				state: active || starting || fence ? "running" : (activity?.state ?? "idle"),
				at: active?.lastActivityAt ?? fence?.startedAt ?? activity?.at ?? this.#now(),
			},
		};
	}

	async queueEmpty(input: { sessionId: string; repo: string; relay?: TailHandle }): Promise<boolean> {
		await this.#awaitRecovery();
		await this.#settleProducerFences(input.sessionId);
		return (
			!this.#activeTurns.has(input.sessionId) &&
			!this.#pendingStarts.has(input.sessionId) &&
			this.#sessionProducerFence(input.sessionId) === undefined
		);
	}

	async turnRunning(input: { sessionId: string; repo: string; relay?: TailHandle }): Promise<boolean | undefined> {
		await this.#awaitRecovery();
		await this.#settleProducerFences(input.sessionId);
		return (
			this.#activeTurns.has(input.sessionId) ||
			this.#pendingStarts.has(input.sessionId) ||
			this.#sessionProducerFence(input.sessionId) !== undefined
		);
	}

	async runningJobs(_input: { sessionId: string; repo: string }): Promise<readonly RunningHostJob[]> {
		return [];
	}

	async contextUsage(input: {
		sessionId: string;
		repo: string;
		relay: TailHandle;
	}): Promise<SessionContextUsage | undefined> {
		await this.#awaitRecovery();
		const usage = this.#lastContextUsage(input.sessionId);
		// A stored conversation that predates the current policy is not resumed by
		// the next launch; report its context as empty so the persona actor
		// treats the fresh conversation as context loss and rebuilds its bootstrap.
		if (usage !== undefined && this.#conversationPolicyStale(input.sessionId)) return { percent: 0, tokens: 0 };
		return usage;
	}

	#lastContextUsage(sessionId: string): SessionContextUsage | undefined {
		const live = this.#sessionOperations.get(sessionId)?.findLast((op) => op.contextUsage)?.contextUsage;
		return live ?? this.#persistedOperationsForSession(sessionId).findLast((op) => op.contextUsage)?.contextUsage;
	}

	async attachTail(input: TailAttachInput): Promise<TailHandle> {
		await this.#awaitRecovery();
		const handle = new CliTailHandle(input, this.#now, (closed) => {
			const bucket = this.#tails.get(closed.sessionId);
			bucket?.delete(closed);
			if (bucket && bucket.size === 0) this.#tails.delete(closed.sessionId);
		});
		let bucket = this.#tails.get(input.sessionId);
		if (!bucket) {
			bucket = new Set();
			this.#tails.set(input.sessionId, bucket);
		}
		bucket.add(handle);
		return handle;
	}

	async send(input: SessionSendInput, observation?: CliSendObservation): Promise<SendReceipt> {
		assertValidOpRef(input.opRef);
		const repo = resolve(input.repo || this.#workspace);
		const owned = this.#database.bindings.assertOwnedSession(input.sessionId, repo, this.#authority);
		await this.#awaitRecovery();
		await this.#settleProducerFences(input.sessionId);
		const sendDeadlineExpired = () => input.sendDeadlineAtMs !== undefined && this.#now() >= input.sendDeadlineAtMs;
		const rejectExpired = (): void => {
			if (sendDeadlineExpired()) throw new PromptSubmissionDeadlineExpiredError(this.#engine);
			if (observation !== undefined && this.#now() >= observation.deadlineAtMs) throw observation.timeout();
		};
		if (sendDeadlineExpired()) throw new PromptSubmissionDeadlineExpiredError(this.#engine);
		const opKey = `${input.sessionId}:${input.opRef}`;

		const existing = this.#operations.get(opKey);
		if (existing) {
			return {
				sessionId: existing.sessionId,
				operationRef: existing.opRef,
				commandId: existing.commandId,
				turnId: existing.turnId,
				acceptedAt: new Date(existing.acceptedAt).toISOString(),
				taskKey: existing.opRef,
			};
		}
		const persisted = this.#readPersistedOp(input.sessionId, input.opRef);
		if (persisted) {
			return {
				sessionId: input.sessionId,
				operationRef: input.opRef,
				commandId: persisted.commandId,
				turnId: persisted.turnId,
				acceptedAt: new Date(persisted.acceptedAt).toISOString(),
				taskKey: input.opRef,
			};
		}

		// Wait boundedly if another turn is currently running on the same session
		// or a surviving producer still fences this session after restart.
		const busyDeadline = Math.min(
			this.#now() + (input.busyWaitMs ?? DEFAULT_BUSY_WAIT_MS),
			input.sendDeadlineAtMs ?? Number.POSITIVE_INFINITY,
			observation?.deadlineAtMs ?? Number.POSITIVE_INFINITY,
		);
		const reservation = Symbol(`${this.#engine}-send-preparation`);
		for (;;) {
			if (this.#sessionProducerFence(input.sessionId)) {
				await this.#settleProducerFences(input.sessionId);
			}
			rejectExpired();
			// A concurrent send with the same opRef may have accepted while we waited.
			const accepted = this.#operations.get(opKey);
			if (accepted) {
				return {
					sessionId: accepted.sessionId,
					operationRef: accepted.opRef,
					commandId: accepted.commandId,
					turnId: accepted.turnId,
					acceptedAt: new Date(accepted.acceptedAt).toISOString(),
					taskKey: accepted.opRef,
				};
			}
			if (
				!this.#activeTurns.has(input.sessionId) &&
				!this.#pendingStarts.has(input.sessionId) &&
				!this.#sessionProducerFence(input.sessionId) &&
				!this.#preparingSends.has(input.sessionId)
			) {
				// Reserve the session before the first asynchronous preparation step so
				// overlapping sends cannot both pass the busy check and launch a turn.
				this.#preparingSends.set(input.sessionId, reservation);
				break;
			}
			if (this.#now() >= busyDeadline) {
				throw new GjcCliError(`${this.#engine} session is busy with an active turn`, 1, "", {
					code: "busy",
					refused: true,
				});
			}
			await this.#sleep(Math.min(BUSY_POLL_MS, Math.max(10, busyDeadline - this.#now())));
		}

		try {
			const turnEnv = this.#buildTurnEnv(owned.originKey, owned.epoch);
			const transport = this.#adapter.transport;
			const inputModel = input.model === undefined ? undefined : await this.#validatedSelection(input.model);
			const rawSelection = inputModel ?? this.#getSessionModel(input.sessionId);
			const selection = rawSelection === undefined ? undefined : await this.#validatedSelection(rawSelection);
			if (selection !== undefined && (inputModel !== undefined || !Bun.deepEquals(selection, rawSelection))) {
				this.#setSessionModel(input.sessionId, selection);
			}

			// Stage inbound images (if any) before invoking beforeWrite so any fs error fails cleanly pre-submission.
			const staged = await this.#stageImages(input.opRef, input.images);
			const promptText = composeCliPrompt(input, staged.paths);
			if (transport === "persistent" && staged.dir !== undefined) {
				// Image turns need `--add-dir`, which the resident stream-json worker cannot
				// take. Retire the idle worker before the per-turn fallback: a resident
				// worker holds its CLI pool slot for its whole lifetime, so leaving it
				// resident would queue the fallback behind this session's own worker.
				const worker = this.#persistentWorkers.get(input.sessionId);
				const retired = await this.#closePersistentWorker(input.sessionId);
				if (!retired) {
					if (staged.dir) await rm(staged.dir, { recursive: true, force: true }).catch(() => {});
					const pid = worker?.child.pid;
					throw new GjcCliError(
						`${this.#engine} persistent process${pid === undefined ? "" : ` ${pid}`} did not exit after termination`,
						1,
						"",
						{ code: "termination_unconfirmed", ...(pid === undefined ? {} : { pid }) },
					);
				}
			}

			const acceptedAt = this.#now();
			const commandId = `${this.#engine}-cmd-${randomUUID()}`;
			const turnId = `${this.#engine}-turn-${randomUUID()}`;
			const { model, effort } = this.#adapter.resolveModel(selection);
			let producerToken: string = randomUUID();
			let producerPid: number | undefined;
			if (transport === "persistent" && staged.dir === undefined) {
				const worker = this.#persistentWorkers.get(input.sessionId);
				if (worker && !worker.closed && worker.modelKey === `${model ?? ""}:${effort ?? ""}`) {
					producerToken = worker.producerToken;
					producerPid = worker.child.pid;
				}
			}
			let resolveCompletion!: () => void;
			const completion = new Promise<void>((res) => {
				resolveCompletion = res;
			});
			const record: CliOperationRecord = {
				sessionId: input.sessionId,
				repo,
				opRef: input.opRef,
				commandId,
				turnId,
				acceptedAt,
				startedAt: acceptedAt,
				lastActivityAt: acceptedAt,
				...(producerPid === undefined ? {} : { pid: producerPid }),
				producerToken,
				status: "in_flight",
				submitted: false,
				completion,
				resolveCompletion,
			};
			if (
				this.#adapter.verifyCompactionEffect === true &&
				this.#database.core.metaGet(this.#compactionSamplePendingKey(input.sessionId)) !== undefined
			)
				record.turnAddedBytes = createTurnAddedBytes(promptText);
			let intentPersisted = false;
			try {
				// Recheck after asynchronous staging, immediately before the acceptance/write fence.
				rejectExpired();
				// Durably record the operation intent BEFORE crossing the caller's
				// send-attempt boundary. A restart can then reconcile this op, and a
				// persistence failure fails closed without invoking beforeWrite.
				this.#persistOp(record);
				intentPersisted = true;
				// Durable pre-write fence required by PersonaSessionManager & MonitorPropagator.
				input.beforeWrite?.();
			} catch (error) {
				if (intentPersisted) {
					try {
						this.#database.core.metaDelete(this.#operationMetaKey(input.sessionId, input.opRef));
					} catch {
						/* the store is already failing; recovery still sees submitted=false */
					}
				}
				if (staged.dir) await rm(staged.dir, { recursive: true, force: true }).catch(() => {});
				throw error;
			}
			this.#operations.set(opKey, record);
			let sessionOps = this.#sessionOperations.get(input.sessionId);
			if (!sessionOps) {
				sessionOps = [];
				this.#sessionOperations.set(input.sessionId, sessionOps);
			}
			sessionOps.push(record);

			const cliConversationId = this.#getCliConversationId(input.sessionId);
			if (this.#conversationPolicyStale(input.sessionId))
				this.#log?.(`${this.#engine}_conversation_policy_stale session=${input.sessionId} action=start_fresh`);
			this.#pendingStarts.add(input.sessionId);
			const launch = new AbortController();
			this.#pendingLaunches.set(input.sessionId, launch);

			// Yield one microtask so callers finish recording `turnAccept` and `tail.correlate`
			// before fast or cached streams emit `agent_start` / `agent_end`.
			queueMicrotask(() => {
				if (transport === "persistent" && staged.dir === undefined) {
					void this.#runPersistentTurn(
						record,
						promptText,
						repo,
						cliConversationId,
						model,
						effort,
						turnEnv,
						input.relay,
						launch,
					);
				} else {
					void this.#runPerTurn(
						record,
						promptText,
						repo,
						cliConversationId,
						model,
						effort,
						staged,
						turnEnv,
						input.relay,
						launch,
					);
				}
			});

			return {
				sessionId: input.sessionId,
				operationRef: input.opRef,
				commandId,
				turnId,
				acceptedAt: new Date(acceptedAt).toISOString(),
				taskKey: input.opRef,
			};
		} finally {
			if (this.#preparingSends.get(input.sessionId) === reservation) {
				this.#preparingSends.delete(input.sessionId);
			}
		}
	}

	async steer(input: SessionSteerInput): Promise<void> {
		this.#database.bindings.assertAuthority(this.#authority);
		await this.#awaitRecovery();
		const repo = resolve(input.repo || this.#workspace);
		this.#database.bindings.assertOwnedSession(input.sessionId, repo, this.#authority);
		const outcomeKey = `${input.sessionId}\u0000${input.clientRef}`;
		const outcome = this.#steerOutcomes.get(outcomeKey);
		if (outcome === "accepted") return;
		if (outcome === "uncertain") {
			throw new Error(`${this.#engine} live steering outcome is uncertain for client reference ${input.clientRef}`);
		}
		const worker = this.#persistentWorkers.get(input.sessionId);
		if (
			worker &&
			!worker.closed &&
			worker.activeTurn !== undefined &&
			worker.child.stdin &&
			typeof worker.child.stdin !== "number"
		) {
			input.beforeWrite?.();
			const frame = this.#adapter.encodePrompt(input.text);
			this.#steerOutcomes.set(outcomeKey, "uncertain");
			worker.child.stdin.write(frame);
			await worker.child.stdin.flush();
			if (worker.activeTurn?.op.turnAddedBytes)
				worker.activeTurn.op.turnAddedBytes.promptBytes += Buffer.byteLength(input.text, "utf8");
			this.#steerOutcomes.set(outcomeKey, "accepted");
			return;
		}
		throw new GjcCliError(`${this.#engine} live steering is unavailable for this turn`, 0, "", {
			code: "steer_refused",
			refused: true,
		});
	}

	async abortTurn(input: SessionAbortInput): Promise<SessionAbortOutcome> {
		this.#database.bindings.assertAuthority(this.#authority);
		await this.#awaitRecovery();
		const repo = resolve(input.repo || this.#workspace);
		this.#database.bindings.assertOwnedSession(input.sessionId, repo, this.#authority);
		// A CLI engine exposes no cross-connection operator turn abort and cannot prove
		// owned-work termination under the conditional terminal abort contract.
		// Refuse before any effect instead of falling back to an unconditional
		// process kill.
		return { aborted: false, conditionalUnsupported: true };
	}

	async setModel(input: {
		sessionId: string;
		repo: string;
		selection: GjcModelSelection;
		relay?: TailHandle;
	}): Promise<{ readonly changed: boolean }> {
		await this.#awaitRecovery();
		const repo = resolve(input.repo || this.#workspace);
		this.#database.bindings.assertOwnedSession(input.sessionId, repo, this.#authority);
		const selection = await this.#validatedSelection(input.selection);
		const previous = this.#getSessionModel(input.sessionId);
		const changed = !Bun.deepEquals(previous, selection);
		if (changed) await this.#applySessionModel(input.sessionId, selection);
		return { changed };
	}

	async clearModel(input: {
		sessionId: string;
		repo: string;
		relay?: TailHandle;
	}): Promise<{ readonly changed: boolean }> {
		await this.#awaitRecovery();
		const repo = resolve(input.repo || this.#workspace);
		this.#database.bindings.assertOwnedSession(input.sessionId, repo, this.#authority);
		const changed = this.#getSessionModel(input.sessionId) !== undefined;
		if (changed) await this.#applySessionModel(input.sessionId, undefined);
		return { changed };
	}

	/**
	 * Stores or clears the session model binding. Busy persistent workers keep
	 * running and recycle after the active turn; an idle worker must be retired
	 * (including confirmation of its exit) before the metadata changes so a
	 * failed switch cannot leave a rejected selection behind.
	 */
	async #applySessionModel(sessionId: string, selection: GjcModelSelection | undefined): Promise<void> {
		const worker = this.#persistentWorkers.get(sessionId);
		if (worker && !worker.closed && worker.activeTurn !== undefined) {
			if (selection === undefined) this.#deleteSessionModel(sessionId);
			else this.#setSessionModel(sessionId, selection);
			const { model, effort } = this.#adapter.resolveModel(selection);
			worker.recycleAfterTurn = worker.modelKey !== `${model ?? ""}:${effort ?? ""}`;
			return;
		}
		const retired = await this.#closePersistentWorker(sessionId);
		if (!retired) {
			const pid = worker?.child.pid;
			throw new GjcCliError(
				`${this.#engine} persistent process${pid === undefined ? "" : ` ${pid}`} did not exit after termination`,
				1,
				"",
				{ code: "termination_unconfirmed", ...(pid === undefined ? {} : { pid }) },
			);
		}
		if (selection === undefined) this.#deleteSessionModel(sessionId);
		else this.#setSessionModel(sessionId, selection);
	}

	async setServiceTier(input: {
		sessionId: string;
		repo: string;
		tier: GjcServiceTier;
		relay?: TailHandle;
	}): Promise<{ readonly changed: boolean }> {
		await this.#awaitRecovery();
		const repo = resolve(input.repo || this.#workspace);
		this.#database.bindings.assertOwnedSession(input.sessionId, repo, this.#authority);
		// A CLI engine exposes no processing-tier control. Returning `changed: false` for a
		// tier that would have cost more (or routed differently) under GJC made
		// callers cache it as applied, so a non-neutral tier is refused instead.
		if (!isServiceTierSupportedByEngine(this.#engine, input.tier))
			throw new GjcCliError(
				`${this.#engine} does not support service tier ${input.tier}; the model's default processing tier is used`,
				0,
				"",
				{ code: "unsupported_service_tier", outcomeCertainty: "not-applied", retryability: "no" },
			);
		return { changed: false };
	}

	async status(input: {
		sessionId: string;
		repo: string;
		opRef: string;
		relay?: TailHandle;
		priority?: "interactive" | "background";
	}): Promise<StatusReport> {
		this.#database.bindings.assertAuthority(this.#authority);
		await this.#awaitRecovery();
		await this.#settleProducerFences(input.sessionId);
		const opKey = `${input.sessionId}:${input.opRef}`;
		const live = this.#operations.get(opKey);
		if (live) return normalizeStatusReport(this.#engine, live, input.opRef);
		const persisted = this.#readPersistedOp(input.sessionId, input.opRef);
		if (persisted) return normalizeStatusReport(this.#engine, persisted, input.opRef);
		return {
			operationRef: input.opRef,
			status: { status: "unknown", clientRef: input.opRef },
			summaryCompleted: false,
		};
	}

	async fetchWorkerOutput(input: WorkerOutputInput): Promise<WorkerOutputResult> {
		this.#database.bindings.assertAuthority(this.#authority);
		await this.#awaitRecovery();
		await this.#settleProducerFences(input.sessionId);
		if (input.isCurrent && !input.isCurrent()) {
			return { status: "unavailable", code: "cancelled" };
		}
		const opKey = `${input.sessionId}:${input.opRef}`;
		const live = this.#operations.get(opKey);
		const persisted = live ? undefined : this.#readPersistedOp(input.sessionId, input.opRef);
		const source = live ?? persisted;
		if (!source) return { status: "absent", code: "output_pending" };
		if (source.status === "accepted" || source.status === "in_flight") {
			return { status: "absent", code: "output_pending" };
		}
		if (source.status === "failed" || source.replyText === undefined) {
			return { status: "unavailable", code: "output_unavailable", definitiveLoss: true };
		}
		const report = normalizeStatusReport(this.#engine, source, input.opRef);
		const byteLength = Buffer.byteLength(source.replyText, "utf8");
		return {
			status: "proven",
			text: source.replyText,
			observedAtMs: this.#now(),
			terminal: report.status,
			provenance: {
				source: "turn.result",
				fullness: "original",
				sessionId: input.sessionId,
				repo: resolve(input.repo || this.#workspace),
				opRef: input.opRef,
				clientRef: input.opRef,
				commandId: source.commandId,
				turnId: source.turnId,
				terminalAt: source.terminalAt ?? this.#now(),
				contentVersion: 1,
				byteLength,
			},
		};
	}

	async fetchLastAssistant(input: {
		sessionId: string;
		repo: string;
		relay?: TailHandle;
	}): Promise<LastAssistantResult> {
		this.#database.bindings.assertAuthority(this.#authority);
		await this.#awaitRecovery();
		const history = this.#sessionOperations.get(input.sessionId) ?? [];
		for (let i = history.length - 1; i >= 0; i--) {
			const op = history[i];
			if (op && op.status === "terminal_ok" && op.replyText !== undefined) {
				return {
					text: op.replyText,
					pages: 1,
					complete: true,
					...(op.stopReason ? { stopReason: op.stopReason } : {}),
				};
			}
		}
		const persisted = this.#persistedOperationsForSession(input.sessionId);
		for (let i = persisted.length - 1; i >= 0; i--) {
			const op = persisted[i];
			if (op && op.status === "terminal_ok" && op.replyText !== undefined) {
				return {
					text: op.replyText,
					pages: 1,
					complete: true,
					...(op.stopReason ? { stopReason: op.stopReason } : {}),
				};
			}
		}
		return { text: "", pages: 1, complete: true };
	}

	async fetchAssistantSince(input: {
		sessionId: string;
		repo: string;
		notBeforeMs: number;
		relay?: TailHandle;
		preferSpoken?: boolean;
		deliverable?: (text: string) => boolean;
	}): Promise<LastAssistantResult | undefined> {
		this.#database.bindings.assertAuthority(this.#authority);
		await this.#awaitRecovery();
		const deliverable = input.deliverable ?? isDeliverableReply;
		const history = this.#sessionOperations.get(input.sessionId) ?? [];
		let fallbackSilent: LastAssistantResult | undefined;
		for (let i = history.length - 1; i >= 0; i--) {
			const op = history[i];
			if (op?.status !== "terminal_ok" || op.replyText === undefined) continue;
			const stampedAt = op.terminalAt ?? op.startedAt;
			if (stampedAt < input.notBeforeMs) continue;
			const result: LastAssistantResult = {
				text: op.replyText,
				pages: 1,
				complete: true,
				...(op.stopReason ? { stopReason: op.stopReason } : {}),
			};
			if (!input.preferSpoken || deliverable(op.replyText)) return result;
			if (!fallbackSilent) fallbackSilent = result;
		}
		const persisted = this.#persistedOperationsForSession(input.sessionId);
		for (let i = persisted.length - 1; i >= 0; i--) {
			const op = persisted[i];
			if (op?.status !== "terminal_ok" || op.replyText === undefined) continue;
			const stampedAt = op.terminalAt ?? op.startedAt;
			if (stampedAt < input.notBeforeMs) continue;
			const result: LastAssistantResult = {
				text: op.replyText,
				pages: 1,
				complete: true,
				...(op.stopReason ? { stopReason: op.stopReason } : {}),
			};
			if (!input.preferSpoken || deliverable(op.replyText)) return result;
			if (!fallbackSilent) fallbackSilent = result;
		}
		return fallbackSilent;
	}

	async runCompaction(input: SessionCompactionInput): Promise<SessionCompactionResult> {
		this.#database.bindings.assertAuthority(this.#authority);
		await this.#awaitRecovery();
		if (!this.#adapter.compactArgs) return { status: "unavailable" };
		const conversationId = this.#getCliConversationId(input.sessionId);
		if (!conversationId) return { status: "skipped" };
		try {
			const result = await this.#client.runCommand(this.#adapter.compactArgs(conversationId), {
				timeoutMs: 120_000,
				priority: "background",
			});
			const detail =
				this.#adapter.compactionFailureDetail === true
					? sanitizeDiagnosticDetail(result.stderr || result.stdout, 200)
					: "";
			if (result.exitCode !== 0)
				return {
					status: "failed",
					code: `exit_${result.exitCode}`,
					...(detail ? { detail } : {}),
					answered: true,
				};
		} catch (error) {
			return {
				status: "failed",
				code: sanitizeDiagnostic(error instanceof Error ? error.message : String(error)) || "compaction_error",
				outcomeUnknown: true,
			};
		}
		const tokensBefore = this.#lastContextUsage(input.sessionId)?.tokens;
		this.#invalidateContextUsage(input.sessionId);
		if (this.#adapter.verifyCompactionEffect === true) {
			// The next context sample this engine reports will be taken after the
			// following turn has run; mark it so that turn's estimated growth is
			// attached. Never overwrite an earlier pending accumulator: a second
			// compaction before any sample must keep the growth already tracked.
			const pendingKey = this.#compactionSamplePendingKey(input.sessionId);
			if (this.#database.core.metaGet(pendingKey) === undefined) this.#database.core.metaSet(pendingKey, "1");
			return {
				status: "succeeded",
				answered: true,
				effectUnverified: true,
				...(tokensBefore === undefined ? {} : { contextTokensBefore: tokensBefore }),
			};
		}
		return { status: "succeeded", answered: true };
	}

	checkStalls(now = this.#now()): void {
		for (const handles of this.#tails.values()) {
			for (const handle of handles) {
				handle.checkStall(now, this.#stallTimeoutMs);
			}
		}
	}

	setStallTimeoutMs(timeoutMs: number): void {
		if (Number.isFinite(timeoutMs) && timeoutMs > 0) this.#stallTimeoutMs = Math.trunc(timeoutMs);
	}

	async runExclusive<T>(key: string, work: () => Promise<T>): Promise<T> {
		const previous = this.#chains.get(key) ?? Promise.resolve();
		let release!: () => void;
		const current = new Promise<void>((res) => {
			release = res;
		});
		const tail = previous.then(() => current);
		this.#chains.set(key, tail);
		await previous;
		try {
			return await work();
		} finally {
			release();
			if (this.#chains.get(key) === tail) this.#chains.delete(key);
		}
	}

	async request(input: SessionRequestInput): Promise<SessionRequestResult> {
		const requestStartedAt = this.#now();
		const waitUntil =
			input.maxWaitMs === undefined ? Number.POSITIVE_INFINITY : requestStartedAt + Math.max(0, input.maxWaitMs);
		const receipt = await this.send(
			input,
			waitUntil === Number.POSITIVE_INFINITY
				? undefined
				: {
						deadlineAtMs: waitUntil,
						timeout: () =>
							new SessionRequestTimeoutError(input.sessionId, input.opRef, {
								operationRef: input.opRef,
								status: { status: "unknown", clientRef: input.opRef },
								summaryCompleted: false,
							}),
					},
		);
		const opKey = `${input.sessionId}:${input.opRef}`;
		const record = this.#operations.get(opKey);
		if (!record) {
			const persisted = this.#readPersistedOp(input.sessionId, input.opRef);
			if (!persisted) {
				throw new Error(`${this.#engine} operation ${input.opRef} disappeared after send`);
			}
			const report = await this.status({ sessionId: input.sessionId, repo: input.repo, opRef: input.opRef });
			if (!isTerminalStatus(report.status.status)) {
				throw new SessionRequestTimeoutError(input.sessionId, input.opRef, report);
			}
			if (report.status.status === "failed") {
				throw new SessionTerminalError(report);
			}
			return {
				receipt,
				status: report,
				assistant: {
					text: persisted.replyText ?? "",
					pages: 1,
					complete: true,
					...(persisted.stopReason ? { stopReason: persisted.stopReason } : {}),
				},
			};
		}

		const waitStartedAt = requestStartedAt;
		const leaseMs = input.waitTimeoutMs ?? DEFAULT_REQUEST_WAIT_MS;
		const pollMs = Math.max(0, input.pollMs ?? DEFAULT_REQUEST_POLL_MS);
		let lastActivityAt = Math.max(waitStartedAt, record.lastActivityAt);
		let finished = false;
		void record.completion.then(() => {
			finished = true;
		});
		while (!finished && this.#now() < Math.min(lastActivityAt + leaseMs, waitUntil)) {
			const now = this.#now();
			const chunk = Math.min(pollMs, Math.max(0, waitUntil - now));
			await this.#sleep(chunk);
			lastActivityAt = Math.max(lastActivityAt, record.lastActivityAt);
		}
		const report = await this.status({ sessionId: input.sessionId, repo: input.repo, opRef: input.opRef });
		if (!finished || !isTerminalStatus(report.status.status)) {
			throw new SessionRequestTimeoutError(input.sessionId, input.opRef, report);
		}
		if (report.status.status === "failed") {
			throw new SessionTerminalError(report);
		}

		const assistant: LastAssistantResult = {
			text: record.replyText ?? "",
			pages: 1,
			complete: true,
			...(record.stopReason ? { stopReason: record.stopReason } : {}),
		};
		const workerOutput = input.fetchWorkerOutput
			? await this.fetchWorkerOutput({
					sessionId: input.sessionId,
					repo: input.repo,
					opRef: input.opRef,
					notBeforeMs: record.startedAt,
					terminalIdentity: { commandId: record.commandId, turnId: record.turnId },
				})
			: undefined;

		return {
			receipt,
			status: report,
			assistant,
			...(workerOutput ? { workerOutput } : {}),
			...(input.sampleContext && record.contextUsage ? { contextUsage: record.contextUsage } : {}),
		};
	}

	async close(input: { sessionId: string; repo: string; ifIdle?: boolean }): Promise<void> {
		this.#database.bindings.assertAuthority(this.#authority);
		await this.#awaitRecovery();
		await this.#settleProducerFences(input.sessionId);
		const unresolvedFence = this.#sessionProducerFence(input.sessionId);
		if (unresolvedFence) {
			const reason = unresolvedFence.unresolvedReason;
			const message =
				reason === "ownership_handle_unavailable"
					? `${this.#engine} session producer ${unresolvedFence.pid} cannot be signalled without a process ownership handle; stop pid ${unresolvedFence.pid} manually`
					: `${this.#engine} session has an unresolved producer fence${reason === undefined ? "" : ` (${reason})`}`;
			throw new GjcCliError(message, 1, "", {
				code: "producer_unresolved",
				refused: true,
			});
		}
		const active = this.#activeTurns.get(input.sessionId);
		const starting = this.#pendingStarts.has(input.sessionId);
		if ((active !== undefined || starting) && input.ifIdle) {
			throw new GjcCliError(`${this.#engine} session is busy`, 1, "", { code: "busy", refused: true });
		}
		this.#pendingLaunches.get(input.sessionId)?.abort();
		if (active) {
			const confirmed = await this.#terminatePerTurnChild(active.child);
			if (!confirmed) {
				throw new GjcCliError(
					`${this.#engine} per-turn process ${active.child.pid} did not exit after termination`,
					1,
					"",
					{
						code: "termination_unconfirmed",
						pid: active.child.pid,
					},
				);
			}
		}
		const worker = this.#persistentWorkers.get(input.sessionId);
		const workerConfirmed = await this.#closePersistentWorker(input.sessionId);
		if (!workerConfirmed) {
			const pid = worker?.child.pid;
			throw new GjcCliError(
				`${this.#engine} persistent process${pid === undefined ? "" : ` ${pid}`} did not exit after termination`,
				1,
				"",
				{ code: "termination_unconfirmed", ...(pid === undefined ? {} : { pid }) },
			);
		}
		const handles = this.#tails.get(input.sessionId);
		if (handles) {
			for (const handle of [...handles]) await handle.close();
		}
		this.#evictTerminalOperationsForSession(input.sessionId);
	}

	async terminateHost(input: {
		sessionId: string;
		repo: string;
		shouldTerminate?: () => boolean | Promise<boolean>;
	}): Promise<TerminateHostOutcome> {
		if (input.shouldTerminate && !(await input.shouldTerminate())) {
			return { outcome: "refused", reason: "guard_declined" };
		}
		await this.#awaitRecovery();
		const active = this.#activeTurns.get(input.sessionId);
		const worker = this.#persistentWorkers.get(input.sessionId);
		const target = active?.child ?? worker?.child;
		if (!target) {
			// A queued launch has no child yet, but it must never submit its prompt after
			// this reports the host gone. Aborting rejects the pool wait or fences the
			// post-spawn check in the launch path.
			this.#pendingLaunches.get(input.sessionId)?.abort();
			const fence = this.#sessionProducerFence(input.sessionId);
			if (fence) {
				const outcome = await this.#settleProducerFence(fence.key, fence);
				if (outcome === "terminated") return { outcome: "terminated", pid: fence.pid };
				if (outcome === "unresolved") return { outcome: "terminating", pid: fence.pid };
			}
			return { outcome: "already_gone" };
		}
		const pid = target.pid;
		try {
			target.kill("SIGTERM");
		} catch {
			return { outcome: "already_gone" };
		}
		const exited = await Promise.race([
			target.exited.then(
				() => true,
				() => true,
			),
			this.#sleep(2_000).then(() => false),
		]);
		if (exited) return { outcome: "terminated", pid };
		try {
			target.kill("SIGKILL");
		} catch {
			/* ignore */
		}
		const killed = await Promise.race([
			target.exited.then(
				() => true,
				() => true,
			),
			this.#sleep(1_000).then(() => false),
		]);
		if (killed) return { outcome: "terminated", pid };
		if (worker && worker.child === target) {
			worker.closed = true;
			if (this.#persistentWorkers.get(worker.sessionId) === worker) {
				this.#persistentWorkers.delete(worker.sessionId);
			}
			if (worker.activeTurn) this.#markUnconfirmedProducer(worker.activeTurn.op, worker.child);
			else this.#armRuntimeChildFence(worker.sessionId, worker.child, worker.producerToken);
		}
		return { outcome: "terminating", pid };
	}

	/** Exposes the mapped native CLI conversation ID for diagnostics and tests. */
	getCliConversationId(sessionId: string): string | undefined {
		return this.#getCliConversationId(sessionId);
	}

	/**
	 * Returns the resumable native conversation ID, or undefined when the stored one
	 * predates the current policy. The stale ID stays stored until a fresh conversation
	 * replaces it: `contextUsage` reads it as context loss, and a launch that dies before
	 * starting that conversation must leave its retry the same signal.
	 */
	#getCliConversationId(sessionId: string): string | undefined {
		if (this.#conversationPolicyStale(sessionId)) return undefined;
		return this.#database.core.metaGet(this.#conversationMetaKey(sessionId)) || undefined;
	}

	#conversationPolicyStale(sessionId: string): boolean {
		const policy = this.#adapter.conversationPolicyVersion;
		if (policy === undefined) return false;
		const conversation = this.#database.core.metaGet(this.#conversationMetaKey(sessionId));
		if (!conversation || conversation.length === 0) return false;
		return this.#database.core.metaGet(this.#conversationPolicyMetaKey(sessionId)) !== policy;
	}

	#setCliConversationId(sessionId: string, conversationId: string): void {
		if (!conversationId) return;
		const policy = this.#adapter.conversationPolicyVersion;
		if (policy === undefined) {
			this.#database.core.metaSet(this.#conversationMetaKey(sessionId), conversationId);
			return;
		}
		// One transaction: a crash between the two writes must not mark an older
		// conversation as started under the current policy.
		this.#database.transaction(() => {
			this.#database.core.metaSet(this.#conversationMetaKey(sessionId), conversationId);
			this.#database.core.metaSet(this.#conversationPolicyMetaKey(sessionId), policy);
		});
	}

	#getSessionModel(sessionId: string): GjcModelSelection | undefined {
		const raw = this.#database.core.metaGet(this.#modelMetaKey(sessionId));
		if (!raw) return undefined;
		try {
			return JSON.parse(raw) as GjcModelSelection;
		} catch {
			return raw;
		}
	}

	async #validatedSelection(selection: GjcModelSelection): Promise<GjcModelSelection> {
		const validation = await validateCliModelSelection(this.#engine, selection, this.#gjcAgentDir);
		if (!validation.ok) {
			throw new GjcCliError(validation.error, 1, "", { code: "invalid_model", refused: true });
		}
		return validation.selection;
	}

	#setSessionModel(sessionId: string, selection: GjcModelSelection): void {
		this.#database.core.metaSet(this.#modelMetaKey(sessionId), JSON.stringify(selection));
	}

	#deleteSessionModel(sessionId: string): void {
		this.#database.core.metaDelete(this.#modelMetaKey(sessionId));
	}

	#operationPayload(
		record: CliOperationRecord,
		overrides: { readonly submitted?: boolean; readonly errorPhase?: string } = {},
	): PersistedCliOperation {
		const unconfirmed = record.terminationUnconfirmed === true;
		const persistedStatus = unconfirmed && record.status !== "terminal_ok" ? "in_flight" : record.status;
		const persistedTerminal = persistedStatus === "terminal_ok" || persistedStatus === "failed";
		const submitted = overrides.submitted ?? record.submitted;
		const errorPhase = overrides.errorPhase ?? record.errorPhase;
		return {
			status: persistedStatus,
			submitted,
			commandId: record.commandId,
			turnId: record.turnId,
			acceptedAt: record.acceptedAt,
			startedAt: record.startedAt,
			repo: record.repo,
			...(record.pid === undefined ? {} : { pid: record.pid }),
			...(record.producerToken === undefined ? {} : { producerToken: record.producerToken }),
			...(persistedTerminal && record.terminalAt !== undefined ? { terminalAt: record.terminalAt } : {}),
			...(persistedTerminal && record.replyText !== undefined ? { replyText: record.replyText } : {}),
			...(persistedTerminal && record.stopReason !== undefined ? { stopReason: record.stopReason } : {}),
			...(persistedTerminal && record.errorCode !== undefined ? { errorCode: record.errorCode } : {}),
			...(persistedTerminal && record.errorMessage !== undefined ? { errorMessage: record.errorMessage } : {}),
			...(errorPhase === undefined ? {} : { errorPhase }),
			...(persistedTerminal && record.contextUsage !== undefined ? { contextUsage: record.contextUsage } : {}),
			...(unconfirmed && record.status === "terminal_ok" ? { terminationUnconfirmed: true } : {}),
		};
	}

	#persistOp(
		record: CliOperationRecord,
		options: { readonly bestEffort?: boolean; readonly atomicMetaDeleteKey?: string } = {},
	): boolean {
		const unconfirmed = record.terminationUnconfirmed === true;
		const write = () => {
			this.#database.core.metaSet(
				this.#operationMetaKey(record.sessionId, record.opRef),
				JSON.stringify(this.#operationPayload(record)),
			);
			if (options.atomicMetaDeleteKey !== undefined) this.#database.core.metaDelete(options.atomicMetaDeleteKey);
		};
		try {
			if (options.atomicMetaDeleteKey === undefined) write();
			else this.#database.transaction(() => write());
		} catch (error) {
			if (!options.bestEffort) throw error;
			/* store may already be closed during shutdown */
			return false;
		}
		if ((record.status === "terminal_ok" || record.status === "failed") && !unconfirmed) {
			this.#trackTerminalOperation(record);
			this.#prunePersistedTerminalOperations(this.#operationMetaKey(record.sessionId, record.opRef));
		}
		return true;
	}

	#prunePersistedTerminalOperations(protectKey?: string): void {
		interface PersistedTerminalEntry {
			readonly key: string;
			readonly opRef: string;
			readonly operation: PersistedCliOperation;
			readonly terminalAt: number;
		}
		const now = this.#now();
		let keys: string[];
		try {
			keys = this.#operationMetaKeys();
		} catch {
			return;
		}
		const entries: PersistedTerminalEntry[] = [];
		const latestAny = new Map<string, PersistedTerminalEntry>();
		const latestReply = new Map<string, PersistedTerminalEntry>();
		const latestContext = new Map<string, PersistedTerminalEntry>();
		const remember = (
			map: Map<string, PersistedTerminalEntry>,
			sessionId: string,
			entry: PersistedTerminalEntry,
		): void => {
			const previous = map.get(sessionId);
			if (
				previous === undefined ||
				entry.terminalAt > previous.terminalAt ||
				(entry.terminalAt === previous.terminalAt && entry.key > previous.key)
			) {
				map.set(sessionId, entry);
			}
		};
		for (const key of keys) {
			const raw = this.#database.core.metaGet(key);
			if (raw === undefined) continue;
			const operation = parsePersistedCliOperation(raw);
			if (!operation || (operation.status !== "terminal_ok" && operation.status !== "failed")) continue;
			if (operation.terminationUnconfirmed === true) continue;
			const identity = this.#operationIdentity(key);
			if (!identity) continue;
			const entry: PersistedTerminalEntry = {
				key,
				opRef: identity.opRef,
				operation,
				terminalAt: operation.terminalAt ?? operation.startedAt,
			};
			entries.push(entry);
			remember(latestAny, identity.sessionId, entry);
			if (operation.status === "terminal_ok" && operation.replyText !== undefined) {
				remember(latestReply, identity.sessionId, entry);
			}
			if (operation.contextUsage !== undefined) remember(latestContext, identity.sessionId, entry);
		}
		const protectedKeys = new Set<string>();
		if (protectKey !== undefined) protectedKeys.add(protectKey);
		for (const map of [latestAny, latestReply, latestContext]) {
			for (const entry of map.values()) protectedKeys.add(entry.key);
		}
		const referencedOpRefs = this.#referencedOpRefs();
		const candidates: PersistedTerminalEntry[] = [];
		for (const entry of entries) {
			if (protectedKeys.has(entry.key)) continue;
			if (referencedOpRefs.has(entry.opRef)) {
				protectedKeys.add(entry.key);
				continue;
			}
			if (now - entry.terminalAt > this.#persistedTerminalOperationTtlMs) {
				this.#database.core.metaDelete(entry.key);
				continue;
			}
			candidates.push(entry);
		}
		candidates.sort((left, right) =>
			right.terminalAt !== left.terminalAt ? right.terminalAt - left.terminalAt : right.key.localeCompare(left.key),
		);
		const budget = Math.max(0, this.#maxPersistedTerminalOperations - protectedKeys.size);
		for (const entry of candidates.slice(budget)) this.#database.core.metaDelete(entry.key);
	}

	#referencedOpRefs(): Set<string> {
		const refs = new Set<string>();
		try {
			const rows = this.#database.core.readOpenWorkRows("all");
			for (const row of rows.inbound) if (row.turn_op_ref) refs.add(row.turn_op_ref);
			for (const row of rows.attempts) if (row.op_ref) refs.add(row.op_ref);
		} catch {
			/* malformed open work must not block retention */
		}
		const suffixKeys = [
			"terminal-plan-complete:",
			"tool_boundary_end:",
			"escalation-notice-confirmed:",
			"escalation-notice-reissued:",
		] as const;
		for (const prefix of suffixKeys) {
			for (const key of this.#database.core.metaKeysInRange(prefix, `${prefix}\uffff`)) {
				const opRef = key.slice(prefix.length);
				if (opRef && !opRef.includes(":")) refs.add(opRef);
			}
		}
		for (const prefix of ["terminal-text-late:", "escalation-notice:"] as const) {
			for (const key of this.#database.core.metaKeysInRange(prefix, `${prefix}\uffff`)) {
				const at = key.lastIndexOf("#");
				if (at >= 0 && at < key.length - 1) refs.add(key.slice(at + 1));
			}
		}
		return refs;
	}

	#readPersistedOp(sessionId: string, opRef: string): PersistedCliOperation | undefined {
		const raw = this.#database.core.metaGet(this.#operationMetaKey(sessionId, opRef));
		return raw === undefined ? undefined : parsePersistedCliOperation(raw);
	}

	/**
	 * Drops context samples recorded before a successful compaction. The CLI reports
	 * usage only on turn results, so a pre-compaction measurement would otherwise
	 * stay cached in operation history and keep tripping the pre-send compaction
	 * threshold after the session was already compacted.
	 */
	#invalidateContextUsage(sessionId: string): void {
		const history = this.#sessionOperations.get(sessionId);
		if (history) {
			for (const record of history) delete record.contextUsage;
		}
		const prefix = this.#operationMetaKey(sessionId, "");
		for (const key of this.#database.core.metaKeysInRange(prefix, `${prefix}\uffff`)) {
			const identity = this.#operationIdentity(key);
			if (!identity || identity.sessionId !== sessionId) continue;
			const raw = this.#database.core.metaGet(key);
			if (raw === undefined) continue;
			const operation = parsePersistedCliOperation(raw);
			if (!operation || operation.contextUsage === undefined) continue;
			const rest: Record<string, unknown> = { ...operation };
			delete rest.contextUsage;
			this.#database.core.metaSet(key, JSON.stringify(rest));
		}
	}

	#persistedOperationsForSession(sessionId: string): PersistedCliOperation[] {
		const prefix = this.#operationMetaKey(sessionId, "");
		const operations: Array<{ readonly opRef: string; readonly operation: PersistedCliOperation }> = [];
		for (const key of this.#database.core.metaKeysInRange(prefix, `${prefix}\uffff`)) {
			const identity = this.#operationIdentity(key);
			if (!identity || identity.sessionId !== sessionId) continue;
			const raw = this.#database.core.metaGet(key);
			if (raw === undefined) continue;
			const operation = parsePersistedCliOperation(raw);
			if (operation) operations.push({ opRef: identity.opRef, operation });
		}
		operations.sort((left, right) => {
			if (left.operation.startedAt !== right.operation.startedAt)
				return left.operation.startedAt - right.operation.startedAt;
			const leftTerminal = left.operation.terminalAt ?? left.operation.startedAt;
			const rightTerminal = right.operation.terminalAt ?? right.operation.startedAt;
			if (leftTerminal !== rightTerminal) return leftTerminal - rightTerminal;
			return left.opRef.localeCompare(right.opRef);
		});
		return operations.map(({ operation }) => operation);
	}

	#trackTerminalOperation(record: CliOperationRecord): void {
		const opKey = `${record.sessionId}:${record.opRef}`;
		if (record.terminationUnconfirmed === true) return;
		if (!this.#operations.has(opKey) || this.#terminalOperations.has(opKey)) return;
		this.#terminalOperations.add(opKey);
		this.#trimTerminalOperations();
	}

	#trimTerminalOperations(): void {
		while (this.#terminalOperations.size > this.#maxCachedTerminalOperations) {
			const oldest = this.#terminalOperations.values().next().value;
			if (oldest === undefined) break;
			this.#terminalOperations.delete(oldest);
			this.#evictOperation(oldest);
		}
	}

	#evictOperation(opKey: string): void {
		const record = this.#operations.get(opKey);
		if (!record) return;
		if (record.status !== "terminal_ok" && record.status !== "failed") return;
		if (record.terminationUnconfirmed === true) return;
		this.#operations.delete(opKey);
		const history = this.#sessionOperations.get(record.sessionId);
		if (!history) return;
		const remaining = history.filter((operation) => operation !== record);
		if (remaining.length === 0) this.#sessionOperations.delete(record.sessionId);
		else this.#sessionOperations.set(record.sessionId, remaining);
	}

	#evictTerminalOperationsForSession(sessionId: string): void {
		const history = this.#sessionOperations.get(sessionId);
		if (!history) return;
		const remaining: CliOperationRecord[] = [];
		for (const record of history) {
			if ((record.status === "terminal_ok" || record.status === "failed") && record.terminationUnconfirmed !== true) {
				const opKey = `${record.sessionId}:${record.opRef}`;
				this.#terminalOperations.delete(opKey);
				this.#operations.delete(opKey);
			} else {
				remaining.push(record);
			}
		}
		if (remaining.length === 0) this.#sessionOperations.delete(sessionId);
		else this.#sessionOperations.set(sessionId, remaining);
	}

	#writeInterrupted(
		key: string,
		record: PersistedCliOperation,
		failure: { readonly code: string; readonly message: string; readonly phase?: string } = {
			code: this.#code("interrupted"),
			message: `${this.#engine} operation was interrupted by gateway restart`,
		},
	): void {
		const reconciled: PersistedCliOperation = {
			status: "failed",
			submitted: record.submitted === true,
			commandId: record.commandId,
			turnId: record.turnId,
			acceptedAt: record.acceptedAt,
			startedAt: record.startedAt,
			terminalAt: this.#now(),
			errorCode: failure.code,
			errorMessage: failure.message,
			...(failure.phase === undefined ? {} : { errorPhase: failure.phase }),
			...(record.repo === undefined ? {} : { repo: record.repo }),
			...(record.pid === undefined ? {} : { pid: record.pid }),
			...(record.producerToken === undefined ? {} : { producerToken: record.producerToken }),
		};
		const identity = record.submitted === true ? this.#operationIdentity(key) : undefined;
		try {
			// The terminal operation and the unmeasured pending-sample flag commit
			// together: a crash between them would make recovery skip the finished op.
			this.#database.transaction(() => {
				this.#database.core.metaSet(key, JSON.stringify(reconciled));
				if (!identity || this.#adapter.verifyCompactionEffect !== true) return;
				const pendingKey = this.#compactionSamplePendingKey(identity.sessionId);
				const state = parseCompactionSampleState(this.#database.core.metaGet(pendingKey));
				if (state !== undefined && !state.unmeasured) {
					this.#database.core.metaSet(pendingKey, serializeCompactionSampleState({ ...state, unmeasured: true }));
				}
			});
		} catch {
			/* store may already be closed during shutdown */
		}
	}

	async #reconcileInterruptedOperations(): Promise<void> {
		await inspectCliModelOverrides(this.#engine, this.#database, this.#gjcAgentDir, this.#log);
		reconcileCliMonitorOverrides(this.#engine, this.#database, this.#gjcAgentDir, this.#log);
		const core = this.#database.core;
		const keys = this.#operationMetaKeys();
		const unresolvedOpRefs = new Set<string>();
		for (const key of keys) {
			const raw = core.metaGet(key);
			if (raw === undefined) continue;
			const record = parsePersistedCliOperation(raw);
			if (!record || !persistedOperationNeedsProducerFence(record)) continue;
			const flaggedTerminal = record.terminationUnconfirmed === true;
			if (!flaggedTerminal && record.submitted === false && record.pid === undefined) {
				this.#writeInterrupted(key, record, {
					code: this.#code("not_submitted"),
					message: `${this.#engine} operation was not submitted before gateway restart`,
					phase: "submission",
				});
				continue;
			}
			if (record.pid === undefined) {
				if (flaggedTerminal) this.#clearPersistedUnconfirmedFlag(key, record);
				else this.#writeInterrupted(key, record);
				continue;
			}
			const identity = this.#operationIdentity(key);
			if (!identity) {
				if (flaggedTerminal) this.#clearPersistedUnconfirmedFlag(key, record);
				else this.#writeInterrupted(key, record);
				continue;
			}
			const fence: ProducerFence = {
				key,
				metaKey: key,
				sessionId: identity.sessionId,
				opRef: identity.opRef,
				pid: record.pid,
				startedAt: record.startedAt,
				...(record.producerToken === undefined ? {} : { producerToken: record.producerToken }),
			};
			const outcome = await this.#fenceProducer(record, fence);
			if (outcome === "unresolved") {
				this.#producerFences.set(key, fence);
				unresolvedOpRefs.add(identity.opRef);
			} else if (flaggedTerminal) {
				this.#clearPersistedUnconfirmedFlag(key, record);
			} else {
				this.#interruptResolvedRecord(key, record);
			}
		}
		this.#prunePersistedTerminalOperations();
		await this.#cleanupOrphanStagedImages(unresolvedOpRefs);
	}

	#cliTempBaseDir(): string {
		return this.#gatewayHome
			? homeLayout(resolve(this.#gatewayHome)).cliTempDir(this.#engine)
			: join(this.#workspace, `.${this.#engine}-tmp`);
	}

	async #cleanupOrphanStagedImages(keepOpRefs: ReadonlySet<string>): Promise<void> {
		const baseDir = this.#cliTempBaseDir();
		let entries: string[];
		try {
			entries = await readdir(baseDir);
		} catch {
			return;
		}
		for (const name of entries) {
			const separator = name.indexOf("~");
			const opRef = separator > 0 ? name.slice(0, separator) : name;
			if (keepOpRefs.has(opRef)) continue;
			await rm(join(baseDir, name), { recursive: true, force: true }).catch(() => {});
		}
	}

	async #settleProducerFence(key: string, fence: ProducerFence): Promise<"terminated" | "gone" | "unresolved"> {
		if (fence.metaKey === undefined) {
			if (fence.child && fence.childExited === true) {
				this.#completeProducerFenceResolution(key, fence);
				return "terminated";
			}
			if (fence.child && !this.#hasInjectedProcessControl) return "unresolved";
			const pseudo: PersistedCliOperation = {
				status: "in_flight",
				submitted: true,
				commandId: "",
				turnId: "",
				acceptedAt: fence.startedAt,
				startedAt: fence.startedAt,
				pid: fence.pid,
				...(fence.producerToken === undefined ? {} : { producerToken: fence.producerToken }),
			};
			const outcome = await this.#fenceProducer(pseudo, fence);
			if (outcome === "unresolved") return "unresolved";
			this.#completeProducerFenceResolution(key, fence);
			return outcome;
		}
		const record = this.#readPersistedOperationAtKey(fence.metaKey);
		if (!record || !persistedOperationNeedsProducerFence(record)) {
			if (this.#producerFences.get(key) === fence) this.#producerFences.delete(key);
			return "gone";
		}
		if (fence.child) {
			if (fence.childExited === true) {
				this.#completeProducerFenceResolution(key, fence, record);
				return "terminated";
			}
			if (!this.#hasInjectedProcessControl) return "unresolved";
		}
		const outcome = await this.#fenceProducer(record, fence);
		if (outcome === "unresolved") return "unresolved";
		this.#completeProducerFenceResolution(key, fence, record);
		return outcome;
	}

	async #settleProducerFences(sessionId?: string): Promise<void> {
		if (this.#producerFences.size === 0) return;
		for (const [key, fence] of [...this.#producerFences]) {
			if (sessionId !== undefined && fence.sessionId !== sessionId) continue;
			await this.#settleProducerFence(key, fence);
		}
	}

	#readPersistedOperationAtKey(key: string): PersistedCliOperation | undefined {
		let raw: string | undefined;
		try {
			raw = this.#database.core.metaGet(key);
		} catch {
			return undefined;
		}
		return raw === undefined ? undefined : parsePersistedCliOperation(raw);
	}

	#clearPersistedUnconfirmedFlag(key: string, record: PersistedCliOperation): void {
		const rest: Record<string, unknown> = { ...record };
		delete rest.terminationUnconfirmed;
		try {
			this.#database.core.metaSet(key, JSON.stringify(rest));
		} catch {
			/* store may already be closed during shutdown */
		}
	}

	#interruptResolvedRecord(key: string, record: PersistedCliOperation): void {
		if (record.submitted === false) {
			this.#writeInterrupted(key, record, {
				code: this.#code("not_submitted"),
				message: `${this.#engine} operation was not submitted before gateway restart`,
				phase: "submission",
			});
			return;
		}
		this.#writeInterrupted(key, record);
	}

	#completeProducerFenceResolution(key: string, fence: ProducerFence, persistedRecord?: PersistedCliOperation): void {
		if (fence.metaKey === undefined) {
			if (this.#producerFences.get(key) === fence) this.#producerFences.delete(key);
			return;
		}
		const inventoryKey = fence.opRef === undefined ? undefined : `${fence.sessionId}:${fence.opRef}`;
		const inMemory = inventoryKey === undefined ? undefined : this.#operations.get(inventoryKey);
		const record = persistedRecord ?? this.#readPersistedOperationAtKey(fence.metaKey);
		if (inMemory) {
			inMemory.terminationUnconfirmed = false;
			if (inMemory.status === "terminal_ok" || inMemory.status === "failed") {
				this.#persistOp(inMemory, { bestEffort: true });
			} else if (record) {
				this.#interruptResolvedRecord(fence.metaKey, record);
			}
		} else if (record?.terminationUnconfirmed === true) {
			this.#clearPersistedUnconfirmedFlag(fence.metaKey, record);
		} else if (record) {
			this.#interruptResolvedRecord(fence.metaKey, record);
		}
		if (this.#producerFences.get(key) === fence) this.#producerFences.delete(key);
	}

	#markUnconfirmedProducer(record: CliOperationRecord, child: CliSpawnedProcess): void {
		if (record.pid === undefined) record.pid = child.pid;
		record.terminationUnconfirmed = true;
		this.#persistOp(record, { bestEffort: true });
		this.#armUnconfirmedProducerFence(record, child);
	}

	#armUnconfirmedProducerFence(record: CliOperationRecord, child: CliSpawnedProcess): void {
		const metaKey = this.#operationMetaKey(record.sessionId, record.opRef);
		const existing = this.#producerFences.get(metaKey);
		if (existing?.child === child) return;
		const fence: ProducerFence = {
			key: metaKey,
			metaKey,
			sessionId: record.sessionId,
			opRef: record.opRef,
			pid: child.pid,
			startedAt: record.startedAt,
			...(record.producerToken === undefined ? {} : { producerToken: record.producerToken }),
			child,
			childExited: false,
		};
		this.#producerFences.set(metaKey, fence);
		const resolve = () => this.#resolveLiveChildFence(metaKey, fence);
		void child.exited.then(resolve, resolve);
	}

	#armRuntimeChildFence(sessionId: string, child: CliSpawnedProcess, producerToken?: string): void {
		const key = `${this.#engine}_process:${sessionId}:${child.pid}:${randomUUID()}`;
		const fence: ProducerFence = {
			key,
			sessionId,
			pid: child.pid,
			startedAt: this.#now(),
			...(producerToken === undefined ? {} : { producerToken }),
			child,
			childExited: false,
		};
		this.#producerFences.set(key, fence);
		const resolve = () => this.#resolveLiveChildFence(key, fence);
		void child.exited.then(resolve, resolve);
	}

	#resolveLiveChildFence(key: string, fence: ProducerFence): void {
		if (this.#producerFences.get(key) !== fence) return;
		fence.childExited = true;
		const persisted = fence.metaKey === undefined ? undefined : this.#readPersistedOperationAtKey(fence.metaKey);
		this.#completeProducerFenceResolution(key, fence, persisted);
	}

	#sessionProducerFence(sessionId: string): ProducerFence | undefined {
		for (const fence of this.#producerFences.values()) {
			if (fence.sessionId === sessionId) return fence;
		}
		return undefined;
	}

	async #producerIdentityMatches(
		snapshot: CliProducerSnapshot,
		record: PersistedCliOperation,
	): Promise<"match" | "mismatch" | "unreadable"> {
		if (record.producerToken !== undefined) {
			const env = await snapshot.env(this.#producerTokenEnv);
			if (env.outcome === "unreadable") return "unreadable";
			if (env.outcome === "absent") return "mismatch";
			return env.value === record.producerToken ? "match" : "mismatch";
		}
		return this.#isTurnCommand(snapshot.command) ? "match" : "mismatch";
	}

	async #inspectVerifiedProducer(
		record: PersistedCliOperation,
		expected: { readonly pid: number; readonly identity: string; readonly command: string },
	): Promise<"live" | "gone" | "unresolved"> {
		const inspection = await this.#processControl.inspect(expected.pid);
		if (inspection.outcome === "gone") return "gone";
		if (inspection.outcome === "unreadable") return "unresolved";
		const identity = await this.#producerIdentityMatches(inspection.snapshot, record);
		if (identity === "unreadable") return "unresolved";
		if (
			identity === "mismatch" ||
			inspection.snapshot.identity !== expected.identity ||
			inspection.snapshot.command !== expected.command
		) {
			return "gone";
		}
		return "live";
	}

	async #waitForProducerExit(
		record: PersistedCliOperation,
		expected: { readonly pid: number; readonly identity: string; readonly command: string },
		timeoutMs: number,
	): Promise<"exited" | "gone" | "unreadable" | "timeout"> {
		const deadline = this.#now() + timeoutMs;
		for (;;) {
			const inspection = await this.#processControl.inspect(expected.pid);
			if (inspection.outcome === "gone") return "exited";
			if (inspection.outcome === "unreadable") return "unreadable";
			const identity = await this.#producerIdentityMatches(inspection.snapshot, record);
			if (identity === "unreadable") return "unreadable";
			if (
				identity === "mismatch" ||
				inspection.snapshot.identity !== expected.identity ||
				inspection.snapshot.command !== expected.command
			) {
				return "gone";
			}
			const remaining = deadline - this.#now();
			if (remaining <= 0) return "timeout";
			await this.#sleep(Math.min(PRODUCER_EXIT_POLL_MS, remaining));
		}
	}

	async #fenceProducer(
		record: PersistedCliOperation,
		fence: ProducerFence,
	): Promise<"terminated" | "gone" | "unresolved"> {
		const pid = record.pid;
		if (pid === undefined) return "gone";
		// A reason from an earlier attempt must not outlive it: manual-stop guidance
		// is only valid for a producer this attempt verified.
		const previousReason = fence.unresolvedReason;
		fence.unresolvedReason = undefined;
		const initial = await this.#processControl.inspect(pid);
		if (initial.outcome === "gone") return "gone";
		if (initial.outcome === "unreadable") return "unresolved";
		const identity = await this.#producerIdentityMatches(initial.snapshot, record);
		if (identity === "unreadable") return "unresolved";
		if (identity === "mismatch") return "gone";
		if (
			fence.identity !== undefined &&
			(fence.identity !== initial.snapshot.identity || fence.command !== initial.snapshot.command)
		) {
			return "gone";
		}
		const expected = {
			pid,
			identity: initial.snapshot.identity,
			command: initial.snapshot.command,
		};
		fence.identity = expected.identity;
		fence.command = expected.command;
		const handle = this.#processControl.openOwnershipHandle(pid);
		if (handle === undefined) {
			const current = await this.#processControl.inspect(pid);
			if (current.outcome === "gone") return "gone";
			if (current.outcome === "unreadable") {
				fence.unresolvedReason = `inspect_unreadable:${current.reason}`;
				return "unresolved";
			}
			const currentIdentity = await this.#producerIdentityMatches(current.snapshot, record);
			if (currentIdentity === "unreadable") {
				fence.unresolvedReason = "identity_env_unreadable";
				return "unresolved";
			}
			if (
				currentIdentity === "mismatch" ||
				current.snapshot.identity !== expected.identity ||
				current.snapshot.command !== expected.command
			) {
				return "gone";
			}
			fence.unresolvedReason = "ownership_handle_unavailable";
			if (previousReason !== "ownership_handle_unavailable") {
				const line = `${this.#engine}_producer_fence_unresolved session=${fence.sessionId} pid=${pid} reason=ownership_handle_unavailable; stop pid ${pid} manually`;
				if (this.#log) this.#log(line);
				else console.error(line);
			}
			return "unresolved";
		}
		try {
			for (const [signal, graceMs] of [
				["SIGTERM", PRODUCER_TERM_GRACE_MS],
				["SIGKILL", PRODUCER_KILL_GRACE_MS],
			] as const) {
				const verified = await this.#inspectVerifiedProducer(record, expected);
				if (verified === "gone") return "gone";
				if (verified === "unresolved") return "unresolved";
				const signalled = await signalProducerThroughHandle(handle, this.#processControl, pid, signal);
				if (signalled === "gone") return "gone";
				if (signalled === "failed") {
					fence.unresolvedReason = "signal_failed";
					return "unresolved";
				}
				const waited = await this.#waitForProducerExit(record, expected, graceMs);
				if (waited === "exited") return "terminated";
				if (waited === "gone") return "gone";
				if (waited === "unreadable") return "unresolved";
			}
			return "unresolved";
		} finally {
			handle.close();
		}
	}

	#isTurnCommand(command: string): boolean {
		const { executable } = this.#client;
		return (
			this.#adapter.isTurnCommand(command) &&
			(command === executable || command.startsWith(`${executable} `) || command.includes(` ${executable} `))
		);
	}

	#touchActivity(sessionId: string, state: string): void {
		this.#sessionActivity.set(sessionId, { state, at: this.#now() });
	}

	#buildTurnEnv(originKey: string, epoch: number): CliTurnEnvironment | undefined {
		const prefix = "work/task/";
		let lane: ReturnType<typeof installLaneGuard> | undefined;
		if (originKey.startsWith(prefix)) {
			if (!this.#gatewayHome) throw new Error("work session requires gateway home for lane tools");
			lane = installLaneGuard(this.#gatewayHome, originKey.slice(prefix.length));
		}
		if (!this.#gatewayHome) return undefined;
		const token = sessionPrincipalToken(this.#database, originKey, epoch);
		this.#onSessionPrincipalDelivered?.();
		return {
			env: {
				...(lane?.env ?? {}),
				[SESSION_PRINCIPAL_ENV]: token,
			},
			unsetEnv: lane?.unsetEnv ?? [],
		};
	}

	#buildArgs(input: {
		readonly conversationId?: string;
		readonly model?: string;
		readonly effort?: string;
		readonly staged?: StagedImages;
	}): string[] {
		const addDirs = new Set<string>();
		if (this.#gatewayHome) addDirs.add(join(resolve(this.#gatewayHome), "memory"));
		for (const dir of this.#addDirs) if (isAbsolute(dir)) addDirs.add(dir);
		if (input.staged?.dir) addDirs.add(input.staged.dir);
		return this.#adapter.buildArgs({
			...(input.conversationId ? { conversationId: input.conversationId } : {}),
			...(input.model ? { model: input.model } : {}),
			...(input.effort ? { effort: input.effort } : {}),
			addDirs: [...addDirs],
			imagePaths: input.staged?.paths ?? [],
		});
	}

	async #stageImages(opRef: string, images?: readonly PromptImage[]): Promise<StagedImages> {
		if (!images || images.length === 0) return { paths: [] };
		const turnDir = join(this.#cliTempBaseDir(), `${opRef}~${randomUUID()}`);
		await mkdir(turnDir, { recursive: true, mode: 0o700 });
		try {
			const paths: string[] = [];
			for (let i = 0; i < images.length; i++) {
				const img = images[i];
				if (!img) continue;
				const filePath = join(turnDir, `image-${i + 1}.${imageExtension(img.mimeType)}`);
				await writeFile(filePath, Buffer.from(img.data, "base64"), { mode: 0o600 });
				paths.push(filePath);
			}
			return { dir: turnDir, paths };
		} catch (error) {
			await rm(turnDir, { recursive: true, force: true }).catch(() => {});
			throw error;
		}
	}

	#emitToTails(sessionId: string, relay: TailHandle | undefined, frame: TailFrame): void {
		if (relay instanceof CliTailHandle && !relay.isClosed) {
			relay.emitFrame(frame);
			return;
		}
		const bucket = this.#tails.get(sessionId);
		if (!bucket) return;
		for (const handle of bucket) {
			if (!handle.isClosed) handle.emitFrame(frame);
		}
	}

	async #drainTails(sessionId: string, relay: TailHandle | undefined): Promise<void> {
		if (relay instanceof CliTailHandle) {
			await relay.drain();
			return;
		}
		const bucket = this.#tails.get(sessionId);
		if (!bucket) return;
		await Promise.all([...bucket].map((handle) => handle.drain()));
	}

	/** Clears the launch controller only while it still belongs to this launch. */
	#clearPendingLaunch(sessionId: string, launch: AbortController): void {
		if (this.#pendingLaunches.get(sessionId) === launch) this.#pendingLaunches.delete(sessionId);
	}

	/** Finalizes a launch that ended before its prompt was submitted. */
	#failPendingLaunch(
		record: CliOperationRecord,
		translator: CliTurnFrameTranslator,
		conversationId: string | undefined,
		relay: TailHandle | undefined,
		code: string,
		message: string,
	): void {
		record.status = "failed";
		record.submitted = false;
		record.terminalAt = this.#now();
		record.errorCode = code;
		record.errorMessage = message;
		for (const frame of translator.push({
			event: "result",
			conversationId: conversationId ?? "",
			status: "ERROR",
			response: "",
			error: message,
			finishedReason: code,
		})) {
			this.#emitToTails(record.sessionId, relay, frame);
		}
	}

	/**
	 * Finalizes a pending launch cancelled by host termination or session close:
	 * resolves the operation without ever writing the prompt, and removes any
	 * staged image directory.
	 */
	async #finishCancelledLaunch(
		record: CliOperationRecord,
		translator: CliTurnFrameTranslator,
		conversationId: string | undefined,
		relay: TailHandle | undefined,
		launch: AbortController,
		stagedDir?: string,
	): Promise<void> {
		this.#clearPendingLaunch(record.sessionId, launch);
		this.#pendingStarts.delete(record.sessionId);
		this.#failPendingLaunch(
			record,
			translator,
			conversationId,
			relay,
			this.#code("launch_cancelled"),
			`${this.#engine} host termination cancelled the pending launch`,
		);
		this.#persistOp(record, { bestEffort: true });
		if (stagedDir) await rm(stagedDir, { recursive: true, force: true }).catch(() => {});
		await this.#drainTails(record.sessionId, relay);
		record.resolveCompletion();
	}

	/** Fails a launch closed when its durable pre-submission metadata could not be persisted. */
	async #failPreSubmissionPersist(
		record: CliOperationRecord,
		translator: CliTurnFrameTranslator,
		conversationId: string | undefined,
		relay: TailHandle | undefined,
		launch: AbortController,
		error: unknown,
		stagedDir?: string,
	): Promise<void> {
		this.#clearPendingLaunch(record.sessionId, launch);
		this.#pendingStarts.delete(record.sessionId);
		record.status = "failed";
		record.submitted = false;
		record.terminalAt = this.#now();
		record.errorCode = this.#code("persist_failed");
		record.errorPhase = "submission";
		record.errorMessage =
			sanitizeDiagnostic(error instanceof Error ? error.message : String(error)) ||
			`${this.#engine} operation persistence failed`;
		this.#persistOp(record, { bestEffort: true });
		for (const frame of translator.push({
			event: "result",
			conversationId: conversationId ?? "",
			status: "ERROR",
			response: "",
			error: record.errorMessage,
			finishedReason: record.errorCode,
		})) {
			this.#emitToTails(record.sessionId, relay, frame);
		}
		if (stagedDir) await rm(stagedDir, { recursive: true, force: true }).catch(() => {});
		await this.#drainTails(record.sessionId, relay);
		record.resolveCompletion();
	}

	async #runPerTurn(
		record: CliOperationRecord,
		promptText: string,
		repo: string,
		conversationId: string | undefined,
		model: string | undefined,
		effort: string | undefined,
		staged: StagedImages,
		turnEnv: CliTurnEnvironment | undefined,
		relay: TailHandle | undefined,
		launch: AbortController,
	): Promise<void> {
		const args = this.#buildArgs({ conversationId, model, effort, staged });
		const stagedDir = staged.dir;
		const turnDecoder = this.#adapter.createDecoder();
		const translator = this.#newTranslator(record);
		if (launch.signal.aborted) {
			await this.#finishCancelledLaunch(record, translator, conversationId, relay, launch, stagedDir);
			return;
		}
		let child: CliSpawnedProcess;
		try {
			const producerToken = record.producerToken ?? randomUUID();
			record.producerToken = producerToken;
			child = await this.#client.spawnTurn(args, {
				cwd: repo,
				env: { ...(turnEnv?.env ?? {}), [this.#producerTokenEnv]: producerToken },
				unsetEnv: turnEnv?.unsetEnv,
				signal: launch.signal,
			});
		} catch (error) {
			if (launch.signal.aborted) {
				await this.#finishCancelledLaunch(record, translator, conversationId, relay, launch, stagedDir);
				return;
			}
			this.#clearPendingLaunch(record.sessionId, launch);
			this.#pendingStarts.delete(record.sessionId);
			record.status = "failed";
			record.submitted = false;
			record.terminalAt = this.#now();
			record.errorCode = this.#code("spawn_failed");
			record.errorPhase = "submission";
			record.errorMessage =
				sanitizeDiagnostic(error instanceof Error ? error.message : String(error)) || "spawn failed";
			this.#persistOp(record, { bestEffort: true });
			for (const frame of translator.push({
				event: "result",
				conversationId: conversationId ?? "",
				status: "ERROR",
				response: "",
				error: record.errorMessage,
				finishedReason: record.errorCode,
			})) {
				this.#emitToTails(record.sessionId, relay, frame);
			}
			record.resolveCompletion();
			if (stagedDir) await rm(stagedDir, { recursive: true, force: true }).catch(() => {});
			return;
		}

		if (launch.signal.aborted) {
			const confirmed = await this.#terminatePerTurnChild(child);
			if (!confirmed) this.#markUnconfirmedProducer(record, child);
			await this.#finishCancelledLaunch(record, translator, conversationId, relay, launch, stagedDir);
			return;
		}

		this.#pendingStarts.delete(record.sessionId);
		this.#clearPendingLaunch(record.sessionId, launch);
		record.pid = child.pid;
		record.status = "in_flight";
		record.submitted = true;
		try {
			this.#persistOp(record);
		} catch (error) {
			const confirmed = await this.#terminatePerTurnChild(child);
			if (!confirmed) this.#markUnconfirmedProducer(record, child);
			await this.#failPreSubmissionPersist(record, translator, conversationId, relay, launch, error, stagedDir);
			return;
		}
		const active: ActiveTurnState = {
			opRef: record.opRef,
			child,
			startedAt: record.startedAt,
			lastActivityAt: this.#now(),
		};
		record.lastActivityAt = active.lastActivityAt;
		this.#activeTurns.set(record.sessionId, active);
		this.#touchActivity(record.sessionId, "running");

		let sawResult = false;
		let accumulatedResponse = "";
		let stderrText = "";

		try {
			if (child.stdin && typeof child.stdin !== "number") {
				child.stdin.write(this.#adapter.encodePrompt(promptText));
				await child.stdin.flush();
				await child.stdin.end();
			}

			const stderrPromise =
				child.stderr instanceof ReadableStream ? new Response(child.stderr).text() : Promise.resolve("");

			if (child.stdout instanceof ReadableStream) {
				const reader = child.stdout.getReader();
				const decoder = new TextDecoder();
				let buffer = "";
				while (true) {
					const { done, value } = await reader.read();
					if (done) break;
					buffer += decoder.decode(value, { stream: true });
					let nl = buffer.indexOf("\n");
					while (nl >= 0) {
						const line = buffer.slice(0, nl);
						buffer = buffer.slice(nl + 1);
						this.#handleStreamLine(
							turnDecoder,
							line,
							record,
							active,
							translator,
							relay,
							() => accumulatedResponse,
							(text) => {
								accumulatedResponse = text;
							},
							() => {
								sawResult = true;
							},
						);
						nl = buffer.indexOf("\n");
					}
				}
				buffer += decoder.decode();
				if (buffer.trim().length > 0) {
					this.#handleStreamLine(
						turnDecoder,
						buffer,
						record,
						active,
						translator,
						relay,
						() => accumulatedResponse,
						(text) => {
							accumulatedResponse = text;
						},
						() => {
							sawResult = true;
						},
					);
				}
			}

			const [exitCode, stderr] = await Promise.all([child.exited, stderrPromise]);
			stderrText = stderr.trim();

			if (!sawResult) {
				if (!this.#adapter.alwaysReportsResult && exitCode === 0 && accumulatedResponse.length > 0) {
					record.status = "terminal_ok";
					record.replyText = accumulatedResponse;
					record.stopReason = "end_turn";
					record.terminalAt = this.#now();
					for (const frame of translator.push({
						event: "result",
						conversationId: this.#getCliConversationId(record.sessionId) ?? "",
						status: "SUCCESS",
						response: accumulatedResponse,
					})) {
						this.#emitToTails(record.sessionId, relay, frame);
					}
				} else {
					// A trailing stdout error event can be a non-fatal reconnect warning; the
					// process-level stderr reason explains a no-result exit and must win.
					const reported = stderrText || turnDecoder.lastError || "";
					const missingCode = this.#forgetMissingConversation(record, reported);
					record.status = "failed";
					record.terminalAt = this.#now();
					record.errorCode = missingCode ?? this.#code(`exit_${exitCode}`);
					record.errorMessage = sanitizeDiagnostic(reported) || `${this.#engine} exited with code ${exitCode}`;
					for (const frame of translator.push({
						event: "result",
						conversationId: this.#getCliConversationId(record.sessionId) ?? "",
						status: "ERROR",
						response: "",
						error: record.errorMessage,
						finishedReason: record.errorCode,
					})) {
						this.#emitToTails(record.sessionId, relay, frame);
					}
				}
			}
		} catch (error) {
			if (!sawResult) {
				record.status = "failed";
				record.terminalAt = this.#now();
				record.errorCode = this.#code("stream_error");
				record.errorMessage =
					sanitizeDiagnostic(error instanceof Error ? error.message : String(error)) || `${this.#engine} stream error`;
				for (const frame of translator.push({
					event: "result",
					conversationId: this.#getCliConversationId(record.sessionId) ?? "",
					status: "ERROR",
					response: "",
					error: record.errorMessage,
					finishedReason: record.errorCode,
				})) {
					this.#emitToTails(record.sessionId, relay, frame);
				}
			}
			// Keep the session fenced until the child's exit is confirmed.
			const confirmed = await this.#terminatePerTurnChild(child);
			if (!confirmed) this.#markUnconfirmedProducer(record, child);
		} finally {
			this.#pendingStarts.delete(record.sessionId);
			this.#clearPendingLaunch(record.sessionId, launch);
			if (this.#activeTurns.get(record.sessionId) === active) {
				this.#activeTurns.delete(record.sessionId);
			}
			this.#touchActivity(record.sessionId, "idle");
			this.#settleUnrecordedTurnSample(record);
			this.#persistOp(record, { bestEffort: true });
			await this.#drainTails(record.sessionId, relay);
			if (stagedDir) await rm(stagedDir, { recursive: true, force: true }).catch(() => {});
			record.resolveCompletion();
		}
	}

	async #terminatePerTurnChild(child: CliSpawnedProcess): Promise<boolean> {
		const TIMED_OUT = Symbol("timed-out");
		const waitForExit = async (timeoutMs: number): Promise<boolean> => {
			let timer: ReturnType<typeof setTimeout> | undefined;
			try {
				const outcome = await Promise.race([
					child.exited,
					new Promise<typeof TIMED_OUT>((resolve) => {
						timer = setTimeout(() => resolve(TIMED_OUT), timeoutMs);
						timer.unref?.();
					}),
				]);
				return outcome !== TIMED_OUT;
			} catch {
				return true;
			} finally {
				if (timer !== undefined) clearTimeout(timer);
			}
		};
		try {
			child.kill("SIGTERM");
		} catch {
			/* already exited */
		}
		if (await waitForExit(PRODUCER_TERM_GRACE_MS)) return true;
		try {
			child.kill("SIGKILL");
		} catch {
			/* already exited */
		}
		return await waitForExit(PRODUCER_KILL_GRACE_MS);
	}

	async #runPersistentTurn(
		record: CliOperationRecord,
		promptText: string,
		repo: string,
		conversationId: string | undefined,
		model: string | undefined,
		effort: string | undefined,
		turnEnv: CliTurnEnvironment | undefined,
		relay: TailHandle | undefined,
		launch: AbortController,
	): Promise<void> {
		const modelKey = `${model ?? ""}:${effort ?? ""}`;
		const translator = this.#newTranslator(record);
		if (launch.signal.aborted) {
			await this.#finishCancelledLaunch(record, translator, conversationId, relay, launch);
			return;
		}
		let worker = this.#persistentWorkers.get(record.sessionId);
		if (worker && (worker.closed || worker.modelKey !== modelKey)) {
			const retired = await this.#closePersistentWorker(record.sessionId);
			if (!retired) {
				this.#clearPendingLaunch(record.sessionId, launch);
				this.#pendingStarts.delete(record.sessionId);
				record.status = "failed";
				record.submitted = false;
				record.terminalAt = this.#now();
				record.errorCode = this.#code("worker_retire_unconfirmed");
				record.errorMessage = `previous ${this.#engine} persistent worker did not exit after termination`;
				for (const frame of translator.push({
					event: "result",
					conversationId: conversationId ?? "",
					status: "ERROR",
					response: "",
					error: record.errorMessage,
					finishedReason: record.errorCode,
				})) {
					this.#emitToTails(record.sessionId, relay, frame);
				}
				this.#persistOp(record, { bestEffort: true });
				await this.#drainTails(record.sessionId, relay);
				record.resolveCompletion();
				return;
			}
			worker = undefined;
		}
		if (!worker && launch.signal.aborted) {
			await this.#finishCancelledLaunch(record, translator, conversationId, relay, launch);
			return;
		}
		let spawnedWorker = false;
		if (!worker) {
			const args = this.#buildArgs({ conversationId, model, effort });
			let child: CliSpawnedProcess;
			const producerToken = record.producerToken ?? randomUUID();
			record.producerToken = producerToken;
			try {
				child = await this.#client.spawnTurn(args, {
					cwd: repo,
					env: { ...(turnEnv?.env ?? {}), [this.#producerTokenEnv]: producerToken },
					unsetEnv: turnEnv?.unsetEnv,
					signal: launch.signal,
				});
			} catch (error) {
				if (launch.signal.aborted) {
					await this.#finishCancelledLaunch(record, translator, conversationId, relay, launch);
					return;
				}
				this.#clearPendingLaunch(record.sessionId, launch);
				this.#pendingStarts.delete(record.sessionId);
				record.status = "failed";
				record.submitted = false;
				record.terminalAt = this.#now();
				record.errorCode = this.#code("spawn_failed");
				record.errorPhase = "submission";
				record.errorMessage =
					sanitizeDiagnostic(error instanceof Error ? error.message : String(error)) || "spawn failed";
				for (const frame of translator.push({
					event: "result",
					conversationId: conversationId ?? "",
					status: "ERROR",
					response: "",
					error: record.errorMessage,
					finishedReason: record.errorCode,
				})) {
					this.#emitToTails(record.sessionId, relay, frame);
				}
				this.#persistOp(record, { bestEffort: true });
				await this.#drainTails(record.sessionId, relay);
				record.resolveCompletion();
				return;
			}
			if (launch.signal.aborted) {
				const confirmed = await this.#terminatePerTurnChild(child);
				if (!confirmed) this.#markUnconfirmedProducer(record, child);
				await this.#finishCancelledLaunch(record, translator, conversationId, relay, launch);
				return;
			}
			worker = {
				sessionId: record.sessionId,
				repo,
				child,
				decoder: this.#adapter.createDecoder(),
				modelKey,
				producerToken,
				closed: false,
				recycleAfterTurn: false,
				lastUsedAt: this.#now(),
			};
			spawnedWorker = true;
		}

		record.pid = worker.child.pid;
		record.producerToken = worker.producerToken;
		record.status = "in_flight";
		record.submitted = true;
		try {
			this.#persistOp(record);
		} catch (error) {
			if (spawnedWorker) await this.#terminatePersistentWorker(worker, record);
			await this.#failPreSubmissionPersist(record, translator, conversationId, relay, launch, error);
			return;
		}
		if (spawnedWorker) {
			this.#persistentWorkers.set(record.sessionId, worker);
			this.#pumpPersistentWorker(worker);
		}
		worker.lastUsedAt = this.#now();
		const active: ActiveTurnState = {
			opRef: record.opRef,
			child: worker.child,
			startedAt: record.startedAt,
			lastActivityAt: this.#now(),
		};
		record.lastActivityAt = active.lastActivityAt;
		this.#pendingStarts.delete(record.sessionId);
		this.#clearPendingLaunch(record.sessionId, launch);
		this.#activeTurns.set(record.sessionId, active);
		this.#touchActivity(record.sessionId, "running");

		let resolveTurn!: () => void;
		const turnDone = new Promise<void>((res) => {
			resolveTurn = res;
		});
		worker.activeTurn = {
			op: record,
			translator,
			relay,
			resolveTurn,
			lastActivityAt: this.#now(),
			sawResult: false,
			lastText: "",
		};

		try {
			if (worker.child.stdin && typeof worker.child.stdin !== "number") {
				worker.child.stdin.write(this.#adapter.encodePrompt(promptText));
				await worker.child.stdin.flush();
			} else {
				throw new Error(`persistent ${this.#engine} worker stdin is unavailable`);
			}
			await turnDone;
		} catch (error) {
			if (record.status === "in_flight") {
				record.status = "failed";
				record.terminalAt = this.#now();
				record.errorCode = this.#code("persistent_write_failed");
				record.errorMessage =
					sanitizeDiagnostic(error instanceof Error ? error.message : String(error)) || "persistent worker failed";
				for (const frame of translator.push({
					event: "result",
					conversationId: conversationId ?? "",
					status: "ERROR",
					response: "",
					error: record.errorMessage,
					finishedReason: record.errorCode,
				})) {
					this.#emitToTails(record.sessionId, relay, frame);
				}
			}
			// A failed write/flush may have partially delivered the prompt while the
			// worker is still alive. Detach the turn so late output cannot be
			// attributed to it, then retire the worker and retain a session fence
			// until its exit is confirmed.
			if (worker.activeTurn?.op === record) worker.activeTurn = undefined;
			await this.#terminatePersistentWorker(worker, record);
		} finally {
			this.#pendingStarts.delete(record.sessionId);
			this.#clearPendingLaunch(record.sessionId, launch);
			worker.lastUsedAt = this.#now();
			if (worker.recycleAfterTurn && !worker.closed) {
				if (worker.activeTurn?.op === record) worker.activeTurn = undefined;
				await this.#closePersistentWorker(record.sessionId, record);
			} else if (!worker.closed && worker.activeTurn === undefined && this.#client.hasQueuedWaiters) {
				// A turn is already queued for a pool slot. Retire this now-idle
				// worker so its resident slot releases and the waiter can start.
				await this.#closePersistentWorker(record.sessionId, record);
			}
			if (this.#activeTurns.get(record.sessionId) === active) {
				this.#activeTurns.delete(record.sessionId);
			}
			this.#touchActivity(record.sessionId, "idle");
			this.#settleUnrecordedTurnSample(record);
			this.#persistOp(record, { bestEffort: true });
			await this.#drainTails(record.sessionId, relay);
			record.resolveCompletion();
		}
	}

	#pumpPersistentWorker(worker: PersistentWorker): void {
		void this.#drainPersistentStderr(worker);
		void (async () => {
			try {
				if (worker.child.stdout instanceof ReadableStream) {
					const reader = worker.child.stdout.getReader();
					const decoder = new TextDecoder();
					let buffer = "";
					while (true) {
						const { done, value } = await reader.read();
						if (done) break;
						buffer += decoder.decode(value, { stream: true });
						let nl = buffer.indexOf("\n");
						while (nl >= 0) {
							const line = buffer.slice(0, nl);
							buffer = buffer.slice(nl + 1);
							this.#handlePersistentLine(worker, line);
							nl = buffer.indexOf("\n");
						}
					}
				}
			} catch {
				/* stream errors fall through to worker cleanup */
			} finally {
				// stdout EOF/error does not guarantee the subprocess exited; retire the worker
				// and retain the session fence until its exit is confirmed.
				const conversationId = this.#getCliConversationId(worker.sessionId) ?? "";
				await this.#terminatePersistentWorker(worker, worker.activeTurn?.op);
				const turn = worker.activeTurn;
				if (turn && !turn.sawResult) {
					turn.op.status = "failed";
					turn.op.terminalAt = this.#now();
					turn.op.errorCode = this.#code("worker_exited");
					turn.op.errorMessage = `persistent ${this.#engine} worker exited before turn result`;
					for (const frame of turn.translator.push({
						event: "result",
						conversationId,
						status: "ERROR",
						response: "",
						error: turn.op.errorMessage,
						finishedReason: turn.op.errorCode,
					})) {
						this.#emitToTails(worker.sessionId, turn.relay, frame);
					}
					worker.activeTurn = undefined;
					turn.resolveTurn();
				}
			}
		})();
	}

	async #drainPersistentStderr(worker: PersistentWorker): Promise<void> {
		if (!(worker.child.stderr instanceof ReadableStream)) return;
		const stream = worker.child.stderr;
		try {
			const reader = stream.getReader();
			try {
				while (true) {
					const { done } = await reader.read();
					if (done) break;
				}
			} finally {
				reader.releaseLock();
			}
		} catch {
			/* worker stderr closed or errored */
		}
	}

	#handlePersistentLine(worker: PersistentWorker, line: string): void {
		for (const event of worker.decoder.push(line)) {
			if (event.conversationId) this.#setCliConversationId(worker.sessionId, event.conversationId);
			const turn = worker.activeTurn;
			if (!turn) continue;
			this.#trackTurnAddedBytes(turn.op, event);
			const active = this.#activeTurns.get(worker.sessionId);
			if (active) active.lastActivityAt = this.#now();
			turn.lastActivityAt = this.#now();
			turn.op.lastActivityAt = turn.lastActivityAt;

			for (const frame of turn.translator.push(event)) {
				if (frame.kind === "message_end" && frame.assistantText !== undefined) {
					turn.lastText = frame.assistantText;
				}
				this.#emitToTails(worker.sessionId, turn.relay, frame);
			}
			if (event.event === "result") {
				turn.sawResult = true;
				this.#finalizeFromResult(turn.op, event, turn.lastText);
				worker.activeTurn = undefined;
				turn.resolveTurn();
			}
		}
	}

	/** Retires the least-recently-used idle resident worker or reports none available. */
	async #reclaimIdlePersistentWorker(): Promise<boolean> {
		let candidate: PersistentWorker | undefined;
		for (const worker of this.#persistentWorkers.values()) {
			if (worker.closed || worker.activeTurn !== undefined) continue;
			if (this.#activeTurns.has(worker.sessionId) || this.#pendingStarts.has(worker.sessionId)) continue;
			if (candidate === undefined || worker.lastUsedAt < candidate.lastUsedAt) candidate = worker;
		}
		if (candidate === undefined) return false;
		return await this.#closePersistentWorker(candidate.sessionId);
	}

	async #closePersistentWorker(sessionId: string, ownerOp?: CliOperationRecord): Promise<boolean> {
		const worker = this.#persistentWorkers.get(sessionId);
		if (!worker) return true;
		return await this.#terminatePersistentWorker(worker, ownerOp);
	}

	#matchingWorkerOperation(worker: PersistentWorker): CliOperationRecord | undefined {
		const history = this.#sessionOperations.get(worker.sessionId);
		if (!history) return undefined;
		for (let i = history.length - 1; i >= 0; i--) {
			const op = history[i];
			if (!op || op.producerToken !== worker.producerToken) continue;
			if (op.status === "terminal_ok" || op.status === "in_flight" || op.status === "accepted") return op;
		}
		return undefined;
	}

	async #terminatePersistentWorker(worker: PersistentWorker, ownerOp?: CliOperationRecord): Promise<boolean> {
		worker.closed = true;
		try {
			if (worker.child.stdin && typeof worker.child.stdin !== "number") {
				await worker.child.stdin.end();
			}
		} catch {
			/* ignore */
		}
		const confirmed = await this.#terminatePerTurnChild(worker.child);
		if (this.#persistentWorkers.get(worker.sessionId) === worker) {
			this.#persistentWorkers.delete(worker.sessionId);
		}
		if (!confirmed) {
			const op = ownerOp ?? worker.activeTurn?.op ?? this.#matchingWorkerOperation(worker);
			if (op) this.#markUnconfirmedProducer(op, worker.child);
			else this.#armRuntimeChildFence(worker.sessionId, worker.child, worker.producerToken);
		}
		return confirmed;
	}

	#handleStreamLine(
		decoder: CliTurnDecoder,
		line: string,
		record: CliOperationRecord,
		active: ActiveTurnState,
		translator: CliTurnFrameTranslator,
		relay: TailHandle | undefined,
		getAssistantText: () => string,
		onAssistantText: (text: string) => void,
		onResult: () => void,
	): void {
		for (const decoded of decoder.push(line)) {
			let event = decoded;
			this.#trackTurnAddedBytes(record, event);
			active.lastActivityAt = this.#now();
			record.lastActivityAt = active.lastActivityAt;
			this.#touchActivity(record.sessionId, "running");
			if (event.event === "result" && event.status !== "SUCCESS" && event.error !== undefined) {
				const code = this.#forgetMissingConversation(record, event.error);
				if (code !== undefined) event = { ...event, conversationId: "", finishedReason: code };
			}
			if (event.conversationId) this.#setCliConversationId(record.sessionId, event.conversationId);
			for (const frame of translator.push(event)) {
				if (frame.kind === "message_end" && frame.assistantText !== undefined) {
					onAssistantText(frame.assistantText);
				}
				this.#emitToTails(record.sessionId, relay, frame);
			}
			if (event.event === "result") {
				onResult();
				this.#finalizeFromResult(record, event, getAssistantText());
			}
		}
	}

	/**
	 * Drops a native conversation the CLI no longer holds (its own retention
	 * deleted it), which would otherwise fail every later turn of the session. The
	 * prompt never reached a model, so the operation settles as a submission
	 * failure and its bounded retry starts a fresh conversation. That one holds
	 * nothing, so a session with a known context size is reported empty: the drop
	 * makes the retry carry the persona and bootstrap again. A session whose size
	 * was never known stays unknown, which resends the persona by itself.
	 */
	#forgetMissingConversation(record: CliOperationRecord, error: string): string | undefined {
		const conversationId = this.#getCliConversationId(record.sessionId);
		if (!conversationId || !this.#adapter.isMissingConversation?.(error, conversationId)) return undefined;
		const payload = this.#operationPayload(record, { submitted: false, errorPhase: "submission" });
		this.#database.transaction(() => {
			this.#database.core.metaDelete(this.#conversationMetaKey(record.sessionId));
			this.#database.core.metaDelete(this.#conversationPolicyMetaKey(record.sessionId));
			this.#database.core.metaSet(this.#operationMetaKey(record.sessionId, record.opRef), JSON.stringify(payload));
		});
		this.#log?.(`${this.#engine}_conversation_missing session=${record.sessionId} action=start_fresh`);
		record.submitted = false;
		record.errorPhase = "submission";
		if (this.#lastContextUsage(record.sessionId)) record.contextUsage = { percent: 0, tokens: 0 };
		return this.#code("conversation_missing");
	}

	#trackTurnAddedBytes(record: CliOperationRecord, event: CliStreamEvent): void {
		const tracker = record.turnAddedBytes;
		if (!tracker || event.event !== "step_update") return;
		if (event.stepType === "agent_response") {
			if (event.textDelta !== undefined) tracker.assistantTextBytes += Buffer.byteLength(event.textDelta, "utf8");
			return;
		}
		if (event.stepType !== "tool" || event.toolInfo === undefined) return;
		const parametersBytes = contentBytes(event.toolInfo.parameters);
		const outputBytes = contentBytes(event.toolInfo.output);
		if (parametersBytes > 0)
			tracker.toolParameterBytes.set(
				event.stepIndex,
				Math.max(tracker.toolParameterBytes.get(event.stepIndex) ?? 0, parametersBytes),
			);
		if (outputBytes > 0)
			tracker.toolOutputBytes.set(
				event.stepIndex,
				Math.max(tracker.toolOutputBytes.get(event.stepIndex) ?? 0, outputBytes),
			);
	}

	#trackedTurnBytes(record: CliOperationRecord, responseText: string | undefined): number {
		const tracker = record.turnAddedBytes;
		if (!tracker) return 0;
		let bytes =
			tracker.promptBytes +
			Math.max(tracker.assistantTextBytes, responseText === undefined ? 0 : Buffer.byteLength(responseText, "utf8"));
		for (const value of tracker.toolParameterBytes.values()) bytes += value;
		for (const value of tracker.toolOutputBytes.values()) bytes += value;
		return bytes;
	}

	#accumulatePendingSampleBytes(sessionId: string, bytes: number): boolean {
		if (bytes <= 0) return true;
		const pendingKey = this.#compactionSamplePendingKey(sessionId);
		let priorRaw: string | undefined;
		try {
			priorRaw = this.#database.core.metaGet(pendingKey);
		} catch {
			return false;
		}
		const prior = parseCompactionSampleState(priorRaw);
		if (prior === undefined) return true;
		try {
			this.#database.core.metaSet(
				pendingKey,
				serializeCompactionSampleState({ bytes: prior.bytes + bytes, unmeasured: prior.unmeasured }),
			);
			return true;
		} catch {
			return false;
		}
	}

	/** Durably carries a turn without a token sample forward to the next sampled turn. */
	#accumulateUnsampledTurnBytes(record: CliOperationRecord, responseText?: string): boolean {
		if (!record.turnAddedBytes) return true;
		const bytes = this.#trackedTurnBytes(record, responseText);
		return this.#accumulatePendingSampleBytes(record.sessionId, bytes);
	}

	/** Stream/exit paths that end without a result event still owe their growth. */
	#settleUnrecordedTurnSample(record: CliOperationRecord): void {
		if (this.#adapter.verifyCompactionEffect !== true) return;
		if (record.sampleSettled || !record.submitted) return;
		if (!record.turnAddedBytes) {
			record.sampleSettled = true;
			return;
		}
		let pendingRaw: string | undefined;
		try {
			pendingRaw = this.#database.core.metaGet(this.#compactionSamplePendingKey(record.sessionId));
		} catch {
			return;
		}
		if (pendingRaw === undefined) {
			record.sampleSettled = true;
			return;
		}
		record.sampleSettled = this.#accumulateUnsampledTurnBytes(record);
	}

	#finalizeFromResult(
		record: CliOperationRecord,
		event: Extract<CliStreamEvent, { readonly event: "result" }>,
		fallbackText: string,
	): void {
		record.terminalAt = this.#now();
		if (event.status === "SUCCESS") {
			record.status = "terminal_ok";
			record.replyText = event.response.trim() || fallbackText;
			record.stopReason = event.finishedReason ?? "end_turn";
		} else {
			record.status = "failed";
			record.errorCode = event.finishedReason ?? this.#code("turn_failed");
			record.errorMessage = event.error ?? `${this.#engine} turn ended with status ${event.status}`;
		}
		if (this.#adapter.verifyCompactionEffect === true) {
			if (event.usage?.totalTokens !== undefined) {
				const pendingKey = this.#compactionSamplePendingKey(record.sessionId);
				const pendingState = parseCompactionSampleState(this.#database.core.metaGet(pendingKey));
				if (pendingState === undefined) {
					record.contextUsage = { percent: event.usage.contextPercent ?? 0, tokens: event.usage.totalTokens };
					record.sampleSettled = true;
				} else {
					const currentBytes = this.#trackedTurnBytes(record, event.response ?? "");
					const turnTokensAdded = estimateTurnTokensFromBytes(pendingState.bytes + currentBytes);
					record.contextUsage = {
						percent: event.usage.contextPercent ?? 0,
						tokens: event.usage.totalTokens,
						...(turnTokensAdded === 0 ? {} : { turnTokensAdded }),
						...(pendingState.unmeasured ? { turnGrowthUnmeasured: true } : {}),
					};
					record.sampleSettled = true;
					if (this.#persistOp(record, { bestEffort: true, atomicMetaDeleteKey: pendingKey })) return;
					// The corrected reading did not become durable: keep the marker and
					// carry this turn's growth forward with the retained accumulator.
					delete record.contextUsage;
					record.sampleSettled = this.#accumulatePendingSampleBytes(record.sessionId, currentBytes);
				}
			} else {
				record.sampleSettled = this.#accumulateUnsampledTurnBytes(record, event.response ?? "");
			}
		} else if (event.usage?.totalTokens !== undefined) {
			record.contextUsage = { percent: event.usage.contextPercent ?? 0, tokens: event.usage.totalTokens };
		}
		this.#persistOp(record, { bestEffort: true });
	}
}
