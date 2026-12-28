import { createHash } from "node:crypto";
import type { LogLevel } from "@gajae-gateway/log";
import { RelayStreamUnwrittenError, type SessionRelayStream } from "./broker";
import { isSessionGoneCode } from "./gjc-contract";
import { runtimeErrorOfLine, sanitizeDiagnostic } from "./rebind";

/**
 * Relay-owned session transport.
 *
 * One resident `gjc sdk serve --stdio --session <id>` relay per bound session
 * is the ONLY channel for a persona turn. Commands (`turn.prompt`,
 * `turn.steer`, `turn.result`) go down its stdin as `control_request` /
 * `query_request` frames; the host answers on stdout by request id. Because
 * the prompt was submitted on this connection, the host streams the turn's
 * own content (`event/message_end`, `event/tool_execution_*`, `agent_start`,
 * `agent_end`) directly to it, stamped with the turn's commandId/turnId.
 *
 * Nothing here polls, pages, or cursors. Content arrives once, in order, and
 * is attributed by correlation; the checks that used to reconstruct that from
 * three overlapping snapshot sources (turn floors, ring high-water marks,
 * text-hash dedupe, timestamp fences) do not exist any more.
 * Work observers additionally negotiate session content for activity-only
 * observation after reconnect; uncorrelated copies never become turn output.
 */

export const HELLO_CAPABILITIES = ["tool_activity_v2"] as const;

/** A fresh connection is not the original invocation's content recipient. */
const OBSERVER_CAPABILITIES = ["turn_stream", "session_host_observer_v1"] as const;
const SESSION_CONTENT_KINDS: ReadonlySet<string> = new Set([
	"message_update",
	"message_end",
	"tool_execution_start",
	"tool_execution_update",
	"tool_execution_end",
]);

/** Frame kinds the actor keys on (host `AgentSessionEvent` names plus lifecycle). */
export type TailEventKind =
	| "agent_start"
	| "agent_end"
	| "agent_failed"
	| "message_end"
	| "tool_execution_start"
	| "tool_execution_update"
	| "tool_execution_end"
	| "activity"
	| "progress"
	| "notice"
	| "unknown";

/**
 * Host event names the gateway knowingly carries no semantics for. They are
 * expected traffic, so they must never be reported as unrecognized:
 * `unknown_runtime_event` is reserved for a genuine relay/protocol gap.
 */
const PROGRESS_EVENT_KINDS: ReadonlySet<string> = new Set(["message_update"]);

/**
 * gjc >= 0.17.5 relays every lifecycle frame twice: the top-level form
 * (`{type:"agent_start", commandId, turnId}`) that this gateway decodes, and a
 * ring-sequenced mirror (`{type:"event", kind:"agent_start", payload:{...},
 * generation, seq}`) carrying the same fields inside `payload`. Decoding both
 * would apply every start/end/activity twice, so the mirror is recognised and
 * dropped. `bash_folded` is a host notice that a running foreground command was
 * moved to the background (a steer interrupted it); the turn's own frames carry
 * everything the gateway delivers.
 */
const MIRRORED_EVENT_KINDS: ReadonlySet<string> = new Set([
	"agent_start",
	"agent_end",
	"agent_failed",
	"activity",
	"bash_folded",
]);

export interface TailFrame {
	readonly kind: TailEventKind;
	readonly rawKind: string;
	/** Gateway turn identity captured before asynchronous delivery. */
	readonly receiptOpRef?: string;
	/** Host correlation, present on every frame the host attributes to a turn. */
	readonly commandId?: string;
	readonly turnId?: string;
	/**
	 * True when the correlation came only from provisional first-frame adoption
	 * rather than an authoritative seed or correlate. Provisional adoption cannot
	 * independently prove a recovered operation's execution ended.
	 */
	readonly correlationProvisional?: boolean;
	/** Stable host identity of the underlying message/tool call, when it carries one. */
	readonly eventId?: string;
	readonly payload: Record<string, unknown>;
	/** Assistant speech of a `message_end` frame. */
	readonly assistantText?: string;
	/** User-message candidate; the owning actor verifies it against this turn's injected steers. */
	readonly steerEcho: boolean;
	readonly idle: boolean;
}

export interface TurnCorrelation {
	readonly commandId?: string;
	readonly turnId?: string;
}

export interface TailAttachInput {
	readonly sessionId: string;
	readonly brokerGeneration: number;
	readonly repo: string;
	/** Caller-owned origin identity for grep-stable observability. */
	readonly originKey?: string;
	/** Cancels attachment only; the returned handle remains owned by its caller. */
	readonly signal?: AbortSignal;
	/**
	 * Only current tails may queue for capacity. `passive` observer tails only use
	 * free capacity: they never evict an existing handle or wait for a slot.
	 */
	priority?: "current" | "retired" | "immediate" | "passive";
	/** Lifecycle-only notification; no content stream capabilities required. */
	onObserverLifecycle?: (
		kind: "agent_start" | "agent_end" | "agent_failed",
		correlated: boolean,
	) => void | Promise<void>;
	onClosed?: () => void;
	/** Synchronous correlation-validated non-idle ingress, before ordered frame delivery. */
	onTurnActivity?: () => void;
	onFrame?: (frame: TailFrame) => void | Promise<void>;
	/**
	 * Live session content observed without invocation correlation (e.g. after
	 * reconnect). Observation only: never turn output, receipt, or end proof.
	 * Called at ingress, not after the turn-frame delivery queue drains.
	 */
	onSessionActivity?: () => void;
	onReverseRequest?: (input: {
		id: string;
		connectionId: string;
		capability: string;
		leaseId: string;
		payload: { method: string; payload: unknown };
	}) => void | Promise<void>;
	onStall?: (input: { sessionId: string; brokerGeneration: number; elapsedMs: number }) => void | Promise<void>;
	/** The relay died mid-turn; frames emitted while it was down are lost (best-effort content). It reopens. */
	onRelayLost?: (input: { sessionId: string; brokerGeneration: number; opRef?: string }) => void | Promise<void>;
	/** The relay could not be kept open (repeated immediate deaths); the handle is closed and will not reopen. */
	onRelayDead?: (input: { sessionId: string; brokerGeneration: number; opRef?: string }) => void | Promise<void>;
	onDiagnostic?: (line: string, level?: LogLevel) => void;
}

export interface RelayRequestOptions {
	readonly timeoutMs?: number;
	/** Continuation cursor of a paged query, sent as the top-level `cursor` of `query_request` (as gjc's CLI does). */
	readonly cursor?: string;
	/** Called synchronously after exact-envelope validation and before the stream write. */
	readonly beforeWrite?: () => void;
	/** Called synchronously when exact-envelope validation proves the request was not written. */
	readonly onPayloadTooLarge?: (error: RelayPayloadTooLargeError) => void;
	/** Alternative turn.prompt text with only rebuilt context removed. */
	readonly promptTextWithoutRebuild?: string;
	/** Called after the alternative frame passes validation, before beforeWrite. */
	readonly onRebuildOmitted?: () => void;
}

export type RelayResponse = {
	readonly ok: boolean;
	/** The host's `result` as sent: controls answer records or bare values (`model.profile.set` answers a boolean). */
	readonly result?: unknown;
	/** Paged queries answer `page: { items, complete, continuationCursor | cursor }` instead of `result`. */
	readonly page?: Record<string, unknown>;
	readonly error?: { readonly code?: string; readonly message?: string };
};

export interface TailHandle {
	readonly sessionId: string;
	readonly brokerGeneration: number;
	/** Connected transport incarnation; undefined before hello, during gaps, and after close. */
	readonly connectionEpoch: number | undefined;
	/** Resolves once the host hello was exchanged on the relay. */
	readonly ready: Promise<void>;
	/** Sends `control_request` and resolves with its `control_response`. */
	control(operation: string, input: Record<string, unknown>, options?: RelayRequestOptions): Promise<RelayResponse>;
	/** Sends `query_request` and resolves with its `query_response`. */
	query(name: string, input: Record<string, unknown>, options?: RelayRequestOptions): Promise<RelayResponse>;
	/** Sends a `reverse_response` to answer a host's `reverse_request`. */
	sendReverseResponse(input: {
		id: string;
		connectionId: string;
		leaseId: string;
		result?: unknown;
		error?: { code: string; message: string };
	}): Promise<void>;
	/**
	 * Names the turn whose content this handle delivers. Frames with a different
	 * correlation are dropped; uncorrelated observer content is not turn evidence.
	 */
	beginTurn(opRef: string, correlation?: TurnCorrelation): void;
	/** Observers resist TTL reaping but remain capacity-evictable. */
	setObserving(observing: boolean): void;
	/** Adds host correlation learned after beginTurn (from the accept receipt or agent_start). */
	correlate(opRef: string, correlation: TurnCorrelation): void;
	setTurnRunning(running: boolean): void;
	close(): Promise<void>;
}

export type TailStream = SessionRelayStream;
export type TailStreamSpawner = (sessionId: string) => TailStream;

export interface TailRunnerOptions {
	readonly stream: TailStreamSpawner;
	/** Default session workspace. */
	readonly repo: string;
	readonly maxTailProcesses?: number;
	readonly idleTtlMs?: number;
	readonly stallTimeoutMs?: number;
	readonly requestTimeoutMs?: number;
	readonly helloTimeoutMs?: number;
	readonly now?: () => number;
	readonly sleep?: (ms: number) => Promise<void>;
	readonly log?: (line: string, level?: LogLevel) => void;
}

const DEFAULT_MAX_TAIL_PROCESSES = 64;
const DEFAULT_IDLE_TTL_MS = 60_000;
const DEFAULT_STALL_TIMEOUT_MS = 120_000;
const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;
const HELLO_TIMEOUT_MS = 15_000;
const STREAM_REOPEN_GIVE_UP = 6;
const REOPEN_BASE_BACKOFF_MS = 250;
const UNKNOWN_KIND_DIAGNOSTIC_CAP = 20;
export const MAX_RELAY_REQUEST_FRAME_BYTES = 262_144;

/** Serializes one SDK request and rejects it before any stream write if it exceeds the wire limit. */
export function serializeRelayRequestFrame(sessionId: string, frame: Record<string, unknown>): string {
	const serialized = JSON.stringify(frame);
	const frameBytes = Buffer.byteLength(serialized, "utf8");
	if (frameBytes > MAX_RELAY_REQUEST_FRAME_BYTES)
		throw new RelayPayloadTooLargeError(sessionId, frameBytes, MAX_RELAY_REQUEST_FRAME_BYTES);
	return serialized;
}

export class TailCapacityError extends Error {
	constructor() {
		super("tail capacity is reserved for current-generation work");
		this.name = "TailCapacityError";
	}
}

export class RelayClosedError extends Error {
	readonly code = "relay_closed";
	/** False only when the request frame provably never reached the stream: nothing was submitted. */
	readonly requestWritten: boolean;
	constructor(sessionId: string, detail: string, requestWritten: boolean) {
		super(`relay for ${sessionId} closed before the host answered: ${detail}`);
		this.name = "RelayClosedError";
		this.requestWritten = requestWritten;
	}
}

/** A request exceeded the frame limit and was conclusively never submitted. */
export class RelayPayloadTooLargeError extends Error {
	readonly code = "prompt_too_large";
	constructor(
		readonly sessionId: string,
		readonly frameBytes: number,
		readonly maxBytes = MAX_RELAY_REQUEST_FRAME_BYTES,
	) {
		super(`relay request frame is ${frameBytes} bytes; limit is ${maxBytes}`);
		this.name = "RelayPayloadTooLargeError";
	}
}

/** The relay failed before the request frame was written, so the host never saw it. */
export function isUnwrittenRelayRequest(error: unknown): boolean {
	return (
		error instanceof RelayPayloadTooLargeError ||
		(error instanceof RelayClosedError && !error.requestWritten) ||
		error instanceof RelayHelloError
	);
}

/** A relay never completed its hello handshake before a prompt could be sent. */
export class RelayHelloError extends Error {
	readonly code = "relay_hello_missing";
	readonly elapsedMs: number;
	readonly childState: "stream_ended" | "stream_open";

	constructor(elapsedMs: number, childState: "stream_ended" | "stream_open") {
		super(`relay hello did not arrive within ${elapsedMs}ms (${childState})`);
		this.name = "RelayHelloError";
		this.elapsedMs = elapsedMs;
		this.childState = childState;
	}
}

/**
 * `gjc sdk serve` refused to attach: it printed one SDK error envelope and
 * exited. `endpoint_stale` / `not_found` mean the broker no longer serves this
 * session id - the same condition the CLI reports as `session_unavailable`,
 * so callers classify it identically (release the bound turn, rebind).
 */
export class RelayRefusedError extends Error {
	readonly code: string;
	constructor(sessionId: string, code: string, message: string | undefined) {
		super(`relay for ${sessionId} refused: ${code}${message ? ` - ${message}` : ""}`);
		this.name = "RelayRefusedError";
		this.code = isSessionGoneCode(code) ? "session_unavailable" : code;
	}
}

export class RelayRequestTimeoutError extends Error {
	readonly code = "relay_timeout";
	constructor(sessionId: string, id: string, timeoutMs: number) {
		super(`relay request ${id} on ${sessionId} received no response within ${timeoutMs}ms`);
		this.name = "RelayRequestTimeoutError";
	}
}

/** A relay transport failure: the request may or may not have reached the host; it says nothing about the operation. */
export function isRelayTransportFailure(error: unknown): boolean {
	return error instanceof RelayClosedError || error instanceof RelayRequestTimeoutError;
}

/** Supervises the resident relays: capacity, idle reaping, and stall alarms. */
export class TailRunner {
	readonly #stream: TailStreamSpawner;
	readonly #repo: string;
	readonly #maxTailProcesses: number;
	readonly #idleTtlMs: number;
	#stallTimeoutMs: number;
	readonly #requestTimeoutMs: number;
	#helloTimeoutMs: number;
	readonly #now: () => number;
	readonly #sleep: (ms: number) => Promise<void>;
	readonly #log: (line: string, level?: LogLevel) => void;
	readonly #handles = new Set<ManagedTailHandle>();
	readonly #heartbeatHandles = new Set<ManagedTailHandle>();
	#sharedHeartbeatTimer: ReturnType<typeof setInterval> | undefined;
	readonly #waiters: Array<(() => void) | undefined> = [];
	#waiterHead = 0;
	#reservedSlots = 0;
	#lastSaturationAlertAt: number | undefined;

	constructor(options: TailRunnerOptions) {
		this.#stream = options.stream;
		this.#repo = options.repo;
		this.#maxTailProcesses = positiveInteger(options.maxTailProcesses, DEFAULT_MAX_TAIL_PROCESSES, "maxTailProcesses");
		this.#idleTtlMs = positiveInteger(options.idleTtlMs, DEFAULT_IDLE_TTL_MS, "idleTtlMs");
		this.#stallTimeoutMs = positiveInteger(options.stallTimeoutMs, DEFAULT_STALL_TIMEOUT_MS, "stallTimeoutMs");
		this.#requestTimeoutMs = positiveInteger(options.requestTimeoutMs, DEFAULT_REQUEST_TIMEOUT_MS, "requestTimeoutMs");
		this.#helloTimeoutMs = positiveInteger(options.helloTimeoutMs, HELLO_TIMEOUT_MS, "helloTimeoutMs");
		this.#now = options.now ?? (() => Date.now());
		this.#sleep = options.sleep ?? ((ms: number) => Bun.sleep(ms));
		this.#log = options.log ?? ((line: string, level?: LogLevel) => console[level ?? "info"](line));
	}

	get activeCount(): number {
		return this.#handles.size;
	}

	/** Slots currently free for a passive attach that must not evict or wait. */
	get availableSlots(): number {
		return Math.max(0, this.#maxTailProcesses - this.#handles.size - this.#reservedSlots);
	}

	now(): number {
		return this.#now();
	}

	get stallTimeoutMs(): number {
		return this.#stallTimeoutMs;
	}

	setStallTimeoutMs(timeoutMs: number): void {
		this.#stallTimeoutMs = positiveInteger(timeoutMs, DEFAULT_STALL_TIMEOUT_MS, "stallTimeoutMs");
	}

	get requestTimeoutMs(): number {
		return this.#requestTimeoutMs;
	}

	get helloTimeoutMs(): number {
		return this.#helloTimeoutMs;
	}

	get streamSpawner(): TailStreamSpawner {
		return this.#stream;
	}

	sleep(ms: number): Promise<void> {
		return this.#sleep(ms);
	}

	/**
	 * Opens the session's relay. When all slots are running, this waits without
	 * changing durable inbound state; callers retain their bound turn.
	 */
	async attach(input: TailAttachInput): Promise<TailHandle> {
		const { signal } = input;
		try {
			await this.#acquireSlot(input.priority ?? "current", signal);
		} catch (error) {
			// An aborted caller may have consumed a wake-up before reserving a slot.
			if (signal?.aborted) this.notifyEvictable();
			throw error;
		}
		let reserved = true;
		let handle: ManagedTailHandle | undefined;
		let onAbort: (() => void) | undefined;
		try {
			signal?.throwIfAborted();
			handle = new ManagedTailHandle(this, { ...input, repo: input.repo || this.#repo });
			this.#reservedSlots--;
			reserved = false;
			this.#handles.add(handle);
			let ready = handle.ready;
			if (signal) {
				const aborted = new Promise<never>((_resolve, reject) => {
					onAbort = () => reject(signal.reason);
					signal.addEventListener("abort", onAbort, { once: true });
				});
				ready = Promise.race([ready, aborted]);
			}
			handle.start();
			await ready;
			signal?.throwIfAborted();
			return handle;
		} catch (error) {
			await handle?.close();
			throw error;
		} finally {
			if (onAbort) signal?.removeEventListener("abort", onAbort);
			if (reserved) {
				this.#reservedSlots--;
				this.notifyEvictable();
			}
		}
	}

	/** Test/loop seam: checks exact threshold, so 119.9 seconds never emits a 120s alarm. */
	checkStalls(now = this.#now()): void {
		for (const handle of this.#handles) handle.checkStall(now);
	}

	/** Reaps only idle handles; an active turn is never evicted for capacity. */
	async reapIdle(now = this.#now()): Promise<number> {
		const idle = [...this.#handles].filter(
			(handle) => handle.idleSince !== undefined && now - handle.idleSince >= this.#idleTtlMs,
		);
		for (const handle of idle) await handle.close();
		return idle.length;
	}

	/** An authenticated control reply is the only affirmative compaction observation. */
	recordCompactionReceipt(input: {
		readonly sessionId: string;
		readonly originKey: string;
		readonly result: unknown;
	}): void {
		const receipt = recordOf(input.result);
		const outcome = receipt?.started === true ? "started" : receipt?.skipped === true ? "skipped" : "received";
		this.#log(
			`compaction_event sessionId=${input.sessionId} originKey=${input.originKey} source=control_receipt result=${outcome}`,
		);
	}

	async #acquireSlot(priority: NonNullable<TailAttachInput["priority"]>, signal?: AbortSignal): Promise<void> {
		signal?.throwIfAborted();
		await this.reapIdle();
		signal?.throwIfAborted();
		while (this.#handles.size + this.#reservedSlots >= this.#maxTailProcesses) {
			if (priority === "passive") {
				this.#logSaturation();
				throw new TailCapacityError();
			}
			let evictable: ManagedTailHandle | undefined;
			let oldestIdle = Number.POSITIVE_INFINITY;
			for (const handle of this.#handles) {
				if (handle.running) continue;
				const idleSince = handle.idleSince ?? Number.POSITIVE_INFINITY;
				if (evictable === undefined || idleSince < oldestIdle) {
					evictable = handle;
					oldestIdle = idleSince;
				}
			}
			if (evictable) {
				await evictable.close();
				signal?.throwIfAborted();
				continue;
			}
			this.#logSaturation();
			if (priority !== "current") throw new TailCapacityError();
			signal?.throwIfAborted();
			await new Promise<void>((resolve, reject) => {
				let settled = false;
				const wake = () => {
					if (settled) return;
					settled = true;
					signal?.removeEventListener("abort", onAbort);
					resolve();
				};
				const onAbort = () => {
					if (settled) return;
					settled = true;
					signal?.removeEventListener("abort", onAbort);
					const queued = this.#waiters.indexOf(wake, this.#waiterHead);
					if (queued !== -1) this.#waiters[queued] = undefined;
					reject(signal?.reason);
				};
				this.#waiters.push(wake);
				signal?.addEventListener("abort", onAbort, { once: true });
			});
			signal?.throwIfAborted();
		}
		// Reserve before yielding back to attach: eviction's release can wake a
		// second waiter before the first caller has installed its new handle.
		this.#reservedSlots++;
	}

	#wakeNextWaiter(): void {
		while (this.#waiterHead < this.#waiters.length) {
			const wake = this.#waiters[this.#waiterHead];
			this.#waiters[this.#waiterHead++] = undefined;
			if (this.#waiterHead > 64 && this.#waiterHead * 2 >= this.#waiters.length) {
				this.#waiters.splice(0, this.#waiterHead);
				this.#waiterHead = 0;
			}
			if (wake) {
				wake();
				return;
			}
		}
		if (this.#waiterHead > 0) {
			this.#waiters.length = 0;
			this.#waiterHead = 0;
		}
	}

	notifyEvictable(): void {
		this.#wakeNextWaiter();
	}

	registerHeartbeat(handle: ManagedTailHandle): void {
		this.#heartbeatHandles.add(handle);
		if (this.#sharedHeartbeatTimer) return;
		this.#sharedHeartbeatTimer = setInterval(() => {
			const now = this.#now();
			for (const candidate of this.#heartbeatHandles) candidate.tickHeartbeat(now);
		}, 3000);
		this.#sharedHeartbeatTimer.unref?.();
	}

	unregisterHeartbeat(handle: ManagedTailHandle): void {
		this.#heartbeatHandles.delete(handle);
		if (this.#heartbeatHandles.size === 0 && this.#sharedHeartbeatTimer) {
			clearInterval(this.#sharedHeartbeatTimer);
			this.#sharedHeartbeatTimer = undefined;
		}
	}

	release(handle: ManagedTailHandle): void {
		this.#handles.delete(handle);
		this.unregisterHeartbeat(handle);
		this.#wakeNextWaiter();
	}

	#logSaturation(): void {
		const now = this.#now();
		if (this.#lastSaturationAlertAt !== undefined && now - this.#lastSaturationAlertAt < 60_000) return;
		this.#lastSaturationAlertAt = now;
		this.#log(`tail_saturation active=${this.#handles.size} limit=${this.#maxTailProcesses}`, "warn");
	}
}

type PendingRequest = {
	readonly kind: "control_response" | "query_response";
	readonly resolve: (response: RelayResponse) => void;
	readonly reject: (error: Error) => void;
	readonly timer: ReturnType<typeof setTimeout>;
};

class ManagedTailHandle implements TailHandle {
	readonly sessionId: string;
	readonly brokerGeneration: number;
	readonly repo: string;
	readonly #runner: TailRunner;
	readonly #input: TailAttachInput;
	readonly ready: Promise<void>;
	#readyResolve: () => void = () => {};
	#readyReject: (error: unknown) => void = () => {};
	#ready = false;
	#closed = false;
	#running = false;
	#observing = false;
	#lastObserverLifecycle?: { key: string; positioned: boolean };
	#lastEventAt: number;
	#idleSince: number | undefined;
	#stallReported = false;
	#unknownDiagnostics = 0;
	#stream: TailStream | undefined;
	#connectionId: string | undefined;
	#connectionEpoch = 0;
	#helloResolve: (() => void) | undefined;
	#refusal: RelayRefusedError | undefined;
	#reopenFailures = 0;
	#lostOpRef?: string;
	#requestSeq = 0;
	readonly #pending = new Map<string, PendingRequest>();
	/** Ordered delivery: a later frame's side effects wait on the earlier one's. */
	#deliveries: Promise<void> = Promise.resolve();
	#opRef: string | undefined;
	#correlation: TurnCorrelation = {};
	#authoritativeCorrelation = false;
	readonly #previousCommandIds = new Set<string>();
	readonly #previousTurnIds = new Set<string>();
	#droppedForeign = 0;
	#streamWithRegisteredProviders: TailStream | undefined;
	/** Map of capability -> leaseId for active provider leases */
	#providerLeases = new Map<string, string>();
	/** Map of leaseId -> expiresAt for tracking lease expiry */
	#leaseExpiryTimes = new Map<string, number>();

	constructor(runner: TailRunner, input: TailAttachInput) {
		this.#runner = runner;
		this.#input = input;
		this.sessionId = input.sessionId;
		this.brokerGeneration = input.brokerGeneration;
		this.repo = input.repo;
		this.#lastEventAt = runner.now();
		this.ready = new Promise<void>((resolve, reject) => {
			this.#readyResolve = resolve;
			this.#readyReject = reject;
		});
		this.ready.catch(() => {});
	}

	get turnRunning(): boolean {
		return this.#running;
	}

	get connectionEpoch(): number | undefined {
		return !this.#closed && this.#stream && this.#connectionId ? this.#connectionEpoch : undefined;
	}

	get running(): boolean {
		return this.#running;
	}

	get idleSince(): number | undefined {
		return this.#observing ? undefined : this.#idleSince;
	}

	setObserving(observing: boolean): void {
		this.#observing = observing;
	}

	start(): void {
		void this.#run();
	}

	beginTurn(opRef: string, correlation: TurnCorrelation = {}): void {
		if (this.#opRef !== opRef) {
			if (this.#correlation.commandId) {
				this.#previousCommandIds.add(this.#correlation.commandId);
				if (this.#previousCommandIds.size > 256)
					this.#previousCommandIds.delete(this.#previousCommandIds.values().next().value!);
			}
			if (this.#correlation.turnId) {
				this.#previousTurnIds.add(this.#correlation.turnId);
				if (this.#previousTurnIds.size > 256)
					this.#previousTurnIds.delete(this.#previousTurnIds.values().next().value!);
			}
		}
		this.#opRef = opRef;
		this.#correlation = { ...correlation };
		this.#authoritativeCorrelation = correlation.commandId !== undefined || correlation.turnId !== undefined;
		this.#droppedForeign = 0;
		// Register providers only on the turn-owning relay, and only once per relay
		if (this.#stream && this.#stream !== this.#streamWithRegisteredProviders) {
			this.#registerProviders(this.#stream);
		}
	}

	correlate(opRef: string, correlation: TurnCorrelation): void {
		if (this.#opRef !== opRef) return;
		if (correlation.commandId !== undefined || correlation.turnId !== undefined) this.#authoritativeCorrelation = true;
		this.#correlation = {
			...(this.#correlation.commandId ? { commandId: this.#correlation.commandId } : {}),
			...(this.#correlation.turnId ? { turnId: this.#correlation.turnId } : {}),
			...(correlation.commandId ? { commandId: correlation.commandId } : {}),
			...(correlation.turnId ? { turnId: correlation.turnId } : {}),
		};
	}

	setTurnRunning(running: boolean): void {
		if (this.#closed) return;
		const wasRunning = this.#running;
		this.#running = running;
		this.#stallReported = false;
		// A stall is silence DURING a turn: the clock starts at the turn start.
		this.#lastEventAt = this.#runner.now();
		if (running) this.#idleSince = undefined;
		else this.#idleSince ??= this.#runner.now();
		if (wasRunning && !running) this.#runner.notifyEvictable();
	}

	checkStall(now: number): void {
		if (this.#closed || !this.#running || this.#stallReported) return;
		const elapsedMs = now - this.#lastEventAt;
		if (elapsedMs < this.#runner.stallTimeoutMs) return;
		this.#stallReported = true;
		void this.#input.onStall?.({ sessionId: this.sessionId, brokerGeneration: this.brokerGeneration, elapsedMs });
	}

	control(operation: string, input: Record<string, unknown>, options?: RelayRequestOptions): Promise<RelayResponse> {
		return this.#request("control_request", "control_response", { operation, input, confirm: false }, options);
	}

	query(name: string, input: Record<string, unknown>, options?: RelayRequestOptions): Promise<RelayResponse> {
		return this.#request(
			"query_request",
			"query_response",
			{ query: name, input, ...(options?.cursor ? { cursor: options.cursor } : {}) },
			options,
		);
	}

	async sendReverseResponse(input: {
		id: string;
		connectionId: string;
		leaseId: string;
		result?: unknown;
		error?: { code: string; message: string };
	}): Promise<void> {
		if (this.#closed) throw new RelayClosedError(this.sessionId, "handle closed", false);
		await this.ready;
		const stream = this.#stream;
		if (!stream) throw new RelayClosedError(this.sessionId, "relay not open", false);
		const frame: Record<string, unknown> = {
			type: "reverse_response",
			id: input.id,
			connectionId: input.connectionId,
			leaseId: input.leaseId,
		};
		if (input.error) {
			frame.ok = false;
			frame.error = input.error;
		} else {
			frame.ok = true;
			if (input.result !== undefined) {
				frame.result = input.result;
			}
		}
		// Serialize first: a bad result is the caller's error and must not retire a healthy stream.
		const serialized = JSON.stringify(frame);
		try {
			stream.write(serialized);
		} catch (error) {
			this.#retireStream(stream);
			throw new RelayClosedError(
				this.sessionId,
				sanitizeDiagnostic(messageOf(error)) || "write_failed",
				!(error instanceof RelayStreamUnwrittenError),
			);
		}
	}

	async #request(
		type: "control_request" | "query_request",
		responseType: "control_response" | "query_response",
		body: Record<string, unknown>,
		options?: RelayRequestOptions,
	): Promise<RelayResponse> {
		if (this.#closed) throw new RelayClosedError(this.sessionId, "handle closed", false);
		await this.ready;
		const stream = this.#stream;
		const connectionId = this.#connectionId;
		if (!stream || !connectionId) throw new RelayClosedError(this.sessionId, "relay not open", false);
		// A rejected optional payload must not grow the fallback frame's ID (e.g. 9 → 10).
		const id = `gw-${this.brokerGeneration}-${this.#requestSeq + 1}`;
		let serialized: string;
		let rebuildOmitted = false;
		try {
			try {
				serialized = serializeRelayRequestFrame(this.sessionId, { type, id, connectionId, ...body });
			} catch (error) {
				if (
					!(error instanceof RelayPayloadTooLargeError) ||
					type !== "control_request" ||
					body.operation !== "turn.prompt" ||
					options?.promptTextWithoutRebuild === undefined
				)
					throw error;
				serialized = serializeRelayRequestFrame(this.sessionId, {
					type,
					id,
					connectionId,
					...body,
					input: { ...(body.input as Record<string, unknown>), text: options.promptTextWithoutRebuild },
				});
				rebuildOmitted = true;
			}
		} catch (error) {
			if (error instanceof RelayPayloadTooLargeError) options?.onPayloadTooLarge?.(error);
			throw error;
		}
		this.#requestSeq++;
		if (rebuildOmitted) options?.onRebuildOmitted?.();
		options?.beforeWrite?.();
		const timeoutMs = options?.timeoutMs ?? this.#runner.requestTimeoutMs;
		return await new Promise<RelayResponse>((resolve, reject) => {
			const timer = setTimeout(() => {
				this.#pending.delete(id);
				reject(new RelayRequestTimeoutError(this.sessionId, id, timeoutMs));
			}, timeoutMs);
			this.#pending.set(id, { kind: responseType, resolve, reject, timer });
			try {
				stream.write(serialized);
			} catch (error) {
				clearTimeout(timer);
				this.#pending.delete(id);
				this.#retireStream(stream);
				// Only the stream's own pre-write refusal proves the host never saw the
				// frame; a throw after stdin.write (e.g. its flush) may follow delivery.
				reject(
					new RelayClosedError(
						this.sessionId,
						sanitizeDiagnostic(messageOf(error)) || "write_failed",
						!(error instanceof RelayStreamUnwrittenError),
					),
				);
			}
		});
	}

	/**
	 * A failed write leaves the transport in an unknown state, so the stream is
	 * retired: its epoch ends now and the run loop reopens a fresh connection.
	 * This keeps RelayClosedError an honest "this epoch is dead" signal.
	 */
	#retireStream(stream: TailStream): void {
		if (this.#stream !== stream) return;
		this.#stream = undefined;
		this.#connectionId = undefined;
		stream.close();
	}

	#failPending(detail: string): void {
		for (const [id, pending] of this.#pending) {
			clearTimeout(pending.timer);
			this.#pending.delete(id);
			pending.reject(new RelayClosedError(this.sessionId, detail, true));
		}
	}

	async #run(): Promise<void> {
		while (!this.#closed) {
			let stream: TailStream;
			try {
				stream = this.#runner.streamSpawner(this.sessionId);
			} catch (error) {
				if (!this.#ready) {
					this.#ready = true;
					this.#readyReject(error);
					await this.close();
					return;
				}
				this.#input.onDiagnostic?.(
					`tail_stream_spawn_failed session=${this.sessionId} detail=${sanitizeDiagnostic(messageOf(error)) || "sdk_error"}`,
					"error",
				);
				this.#reopenFailures += 1;
				if (!(await this.#backoff())) return;
				continue;
			}
			this.#stream = stream;
			this.#refusal = undefined;
			const openedAt = this.#runner.now();
			let streamEnded = false;
			const hello = new Promise<void>((resolve) => {
				this.#helloResolve = resolve;
			});
			const helloTimer = setTimeout(() => {
				this.#helloResolve?.();
			}, this.#runner.helloTimeoutMs);
			try {
				const consume = (async () => {
					try {
						for await (const line of stream.lines) {
							if (this.#closed) break;
							this.#receiveLine(line);
						}
					} finally {
						this.#lostOpRef = this.#opRef;
						streamEnded = true;
						// The relay ended: whether or not hello arrived, nobody is waiting on it any more.
						// If stream ended without hello or refusal, this resolves the hello promise and fails immediately.
						this.#helloResolve?.();
					}
				})();
				stream.write(
					JSON.stringify({
						type: "hello",
						protocolVersion: 3,
						capabilities: [...HELLO_CAPABILITIES, ...(this.#input.onSessionActivity ? OBSERVER_CAPABILITIES : [])],
					}),
				);
				await hello;
				clearTimeout(helloTimer);
				if (this.#refusal) throw this.#refusal;
				if (!this.#connectionId) {
					const elapsedMs = this.#runner.now() - openedAt;
					const childState = streamEnded ? "stream_ended" : "stream_open";
					throw new RelayHelloError(elapsedMs, childState);
				}
				if (this.#opRef && this.#streamWithRegisteredProviders !== stream) this.#registerProviders(stream);
				if (!this.#ready) {
					this.#ready = true;
					this.#readyResolve();
				}
				// A relay that says hello and then dies within seconds still counts
				// toward give-up: the streak resets only after a relay lived 5 s.
				await consume;
			} catch (error) {
				clearTimeout(helloTimer);
				if (!this.#ready) {
					this.#ready = true;
					this.#readyReject(error);
					stream.close();
					this.#stream = undefined;
					await this.close();
					return;
				}
				this.#input.onDiagnostic?.(
					`tail_stream_error session=${this.sessionId} detail=${sanitizeDiagnostic(messageOf(error)) || "sdk_error"}`,
					"error",
				);
			} finally {
				this.#helloResolve = undefined;
				this.#stream = undefined;
				this.#connectionId = undefined;
				stream.close();
				this.#failPending("relay ended");
			}
			if (this.#closed) return;
			// A relay that ends is a lost observer for the running turn: whatever the
			// host streamed while it was down is gone (content is best-effort by
			// host contract). The actor reconciles through status and the
			// transcript; this handle only reopens so later commands have a channel.
			if (this.#running || this.#observing) {
				this.#input.onDiagnostic?.(`tail_relay_lost session=${this.sessionId} opRef=${this.#opRef ?? "-"}`, "warn");
				await this.#input.onRelayLost?.({
					sessionId: this.sessionId,
					brokerGeneration: this.brokerGeneration,
					opRef: this.#lostOpRef,
				});
			}
			const sinceOpen = this.#runner.now() - openedAt;
			this.#reopenFailures = sinceOpen < 5_000 ? this.#reopenFailures + 1 : 0;
			if (!(await this.#backoff())) return;
		}
	}

	/** Exponential backoff between reopen attempts; false once the relay is declared dead. */
	async #backoff(): Promise<boolean> {
		if (this.#reopenFailures >= STREAM_REOPEN_GIVE_UP) {
			this.#input.onDiagnostic?.(`tail_stream_dead session=${this.sessionId} reopens=${this.#reopenFailures}`, "error");
			await this.close();
			await this.#input.onRelayDead?.({
				sessionId: this.sessionId,
				brokerGeneration: this.brokerGeneration,
				opRef: this.#lostOpRef,
			});
			return false;
		}
		const backoff = Math.min(30_000, REOPEN_BASE_BACKOFF_MS * 2 ** this.#reopenFailures);
		this.#input.onDiagnostic?.(`tail_stream_reopen session=${this.sessionId} backoffMs=${backoff}`, "warn");
		await this.#runner.sleep(backoff);
		return !this.#closed;
	}

	#receiveLine(line: string): void {
		const trimmed = line.trim();
		if (!trimmed) return;
		// gjc >= 0.18 renders the serve refusal in text mode as
		// `ERROR {"code":"broker_unavailable",…}` on stderr, then exits.
		const rendered = trimmed.startsWith("ERROR {") ? runtimeErrorOfLine(trimmed) : undefined;
		if (rendered) {
			if (!this.#connectionId && !this.#refusal) {
				this.#refusal = new RelayRefusedError(
					this.sessionId,
					sanitizeDiagnostic(rendered.code ?? "") || "relay_refused",
					rendered.message ? sanitizeDiagnostic(rendered.message).slice(0, 200) : undefined,
				);
				this.#helloResolve?.();
			}
			return;
		}
		let parsed: unknown;
		try {
			parsed = JSON.parse(trimmed);
		} catch {
			// gjc <= 0.16.x prints the serve refusal as an uncaught-exception text
			// line (`[Uncaught Exception] Error: endpoint_stale: session … is not
			// live`) instead of a JSON envelope; the code is still the first token.
			const textual = /(?:^|\s)Error:\s+([a-z_]{3,64}):\s+(.*)$/i.exec(trimmed);
			if (textual && !this.#connectionId && !this.#refusal) {
				this.#refusal = new RelayRefusedError(
					this.sessionId,
					sanitizeDiagnostic(textual[1]!.toLowerCase()) || "relay_refused",
					sanitizeDiagnostic(textual[2] ?? "").slice(0, 200) || undefined,
				);
				this.#helloResolve?.();
			}
			return;
		}
		const frame = recordOf(parsed);
		if (!frame) return;
		if (frame.ok === false && typeof frame.type !== "string") {
			// The serve CLI's own refusal envelope: it will exit right after this.
			const error = recordOf(frame.error);
			const code = typeof error?.code === "string" ? error.code : "relay_refused";
			this.#refusal = new RelayRefusedError(
				this.sessionId,
				sanitizeDiagnostic(code) || "relay_refused",
				typeof error?.message === "string" ? sanitizeDiagnostic(error.message).slice(0, 200) : undefined,
			);
			this.#helloResolve?.();
			return;
		}
		if (typeof frame.type !== "string") return;
		if (frame.type === "hello") {
			if (typeof frame.connectionId === "string" && frame.connectionId.length > 0) {
				this.#connectionId = frame.connectionId;
				this.#connectionEpoch++;
				this.#helloResolve?.();
			}
			return;
		}
		if (frame.type === "control_response" || frame.type === "query_response") {
			const id = typeof frame.id === "string" ? frame.id : undefined;
			const pending = id ? this.#pending.get(id) : undefined;
			if (!pending) return;
			clearTimeout(pending.timer);
			this.#pending.delete(id!);
			pending.resolve(decodeResponse(frame));
			return;
		}
		if (frame.type === "reverse_request") {
			const id = typeof frame.id === "string" ? frame.id : undefined;
			const connectionId = typeof frame.connectionId === "string" ? frame.connectionId : undefined;
			const leaseId = typeof frame.leaseId === "string" ? frame.leaseId : undefined;
			const capability = typeof frame.capability === "string" ? frame.capability : undefined;
			const payload = recordOf(frame.payload);
			if (id && connectionId && leaseId && capability && payload) {
				const method = typeof payload.method === "string" ? payload.method : undefined;
				if (method) {
					void this.#input.onReverseRequest?.({
						id,
						connectionId,
						leaseId,
						capability,
						payload: { method, payload: payload.payload },
					});
				}
			}
			return;
		}
		if (frame.type === "register_provider_result") {
			this.#handleRegisterProviderResult(frame);
			return;
		}
		if (frame.type === "lease_state") {
			this.#handleLeaseState(frame);
			return;
		}
		if (frame.type === "transport_error") {
			this.#input.onDiagnostic?.(
				`tail_transport_error session=${this.sessionId} code=${sanitizeDiagnostic(String(frame.code ?? "unknown"))}`,
				"error",
			);
			return;
		}
		if (this.#input.onObserverLifecycle) {
			const positioned = frame.type === "event";
			const kind = positioned ? frame.kind : frame.type;
			const payload = positioned ? recordOf(frame.payload) : frame;
			if ((kind === "agent_start" || kind === "agent_end" || kind === "agent_failed") && payload) {
				const commandId = payload.commandId ?? frame.commandId;
				const turnId = payload.turnId ?? frame.turnId;
				const correlated = commandId !== undefined || turnId !== undefined;
				const key = JSON.stringify([kind, commandId, turnId]);
				const last = this.#lastObserverLifecycle;
				// The host broadcasts raw + positioned copies of one lifecycle boundary.
				if (last?.key === key && last.positioned !== positioned) this.#lastObserverLifecycle = undefined;
				else {
					this.#lastObserverLifecycle = { key, positioned };
					// Admit at receipt; the actor captures its observer identity now.
					void Promise.resolve(this.#input.onObserverLifecycle?.(kind, correlated)).catch((error: unknown) =>
						this.#input.onDiagnostic?.(
							`agent_run_observer_lost origin=${this.#input.originKey ?? "-"} session=${this.sessionId} reason=callback_failed detail=${sanitizeDiagnostic(messageOf(error))}`,
							"warn",
						),
					);
				}
			}
		}
		for (const decoded of decodeStreamFrame(frame)) this.#accept(decoded);
	}

	#accept(frame: TailFrame): void {
		frame = { ...frame, receiptOpRef: this.#opRef };
		if (frame.kind === "unknown" && this.#unknownDiagnostics < UNKNOWN_KIND_DIAGNOSTIC_CAP) {
			this.#unknownDiagnostics++;
			this.#input.onDiagnostic?.(`unknown_runtime_event session=${this.sessionId} kind=${frame.rawKind}`, "warn");
		}
		const correlated = frame.commandId !== undefined || frame.turnId !== undefined;
		if (!correlated) {
			// The SDK sends content to the original submitting connection, or an
			// uncorrelated copy to explicitly negotiated session observers. Never
			// invent an attempt correlation for that copy, even on a running handle.
			if (this.#opRef && SESSION_CONTENT_KINDS.has(frame.rawKind)) {
				try {
					this.#input.onSessionActivity?.();
				} catch {
					this.#input.onDiagnostic?.(`tail_session_activity_failed session=${this.sessionId}`, "warn");
				}
			}
			// Lifecycle/idle broadcasts still reach the actor as a status hint.
			if (!frame.idle) return;
		} else if (!this.#matchesTurn(frame)) {
			if (this.#droppedForeign++ === 0)
				this.#input.onDiagnostic?.(
					`tail_frame_foreign session=${this.sessionId} kind=${frame.rawKind} commandId=${frame.commandId ?? "-"} turnId=${frame.turnId ?? "-"} expected=${this.#correlation.commandId ?? "-"}/${this.#correlation.turnId ?? "-"}`,
					"warn",
				);
			return;
		} else if (!this.#authoritativeCorrelation) {
			frame = { ...frame, correlationProvisional: true };
		}
		// Only the turn's own activity moves the stall clock: hello, request
		// replies, unrelated notifications and uncorrelated lifecycle/idle
		// broadcasts (which reach every relay on the session) say nothing about
		// the turn. A stray uncorrelated end during a stall must not restart it.
		if (correlated) {
			this.#lastEventAt = this.#runner.now();
			this.#stallReported = false;
		}
		if (!frame.idle) this.#input.onTurnActivity?.();
		this.#deliveries = this.#deliveries
			.then(async () => {
				if (this.#closed || frame.receiptOpRef !== this.#opRef) return;
				await this.#input.onFrame?.(frame);
			})
			.catch((error: unknown) => {
				this.#input.onDiagnostic?.(
					`tail_frame_delivery_failed session=${this.sessionId} detail=${sanitizeDiagnostic(messageOf(error)) || "sdk_error"}`,
					"error",
				);
			});
	}

	/**
	 * A frame belongs to the turn when its correlation matches what the accept
	 * receipt / agent_start named. Before any correlation is known (the receipt
	 * has not landed yet) the first correlated frame after beginTurn adopts it:
	 * this connection only ever owns the one turn it submitted.
	 */
	#matchesTurn(frame: TailFrame): boolean {
		if (this.#opRef === undefined) return false;
		const known = this.#correlation;
		if (known.commandId === undefined && known.turnId === undefined) {
			// History prevents provisional adoption, not an authoritative receipt
			// from naming the current turn. Once known, correlation matching wins.
			if (
				(frame.commandId && this.#previousCommandIds.has(frame.commandId)) ||
				(frame.turnId && this.#previousTurnIds.has(frame.turnId))
			)
				return false;
			this.#correlation = {
				...(frame.commandId ? { commandId: frame.commandId } : {}),
				...(frame.turnId ? { turnId: frame.turnId } : {}),
			};
			return true;
		}
		// Every id both sides know must agree; a contradiction on either is a
		// foreign turn even when the other id happens to match.
		let compared = 0;
		if (known.commandId !== undefined && frame.commandId !== undefined) {
			if (known.commandId !== frame.commandId) return false;
			compared++;
		}
		if (known.turnId !== undefined && frame.turnId !== undefined) {
			if (known.turnId !== frame.turnId) return false;
			compared++;
		}
		return compared > 0;
	}

	#registerProviders(stream: TailStream): void {
		if (!this.#connectionId) return;
		this.#streamWithRegisteredProviders = stream;
		// Register for 'permission' capability with an ask-user method
		const permissionId = `gw-perm-${this.brokerGeneration}-${this.sessionId}`;
		stream.write(
			JSON.stringify({
				type: "register_provider",
				id: permissionId,
				connectionId: this.#connectionId,
				capability: "permission",
				definitions: { methods: ["request"] },
			}),
		);
		// Do not advertise `ui`: GJC treats any UI provider registration as support
		// for `ui.elicit`, which this gateway does not handle. Selector asks use the
		// permission provider when the transport supports interactive panels.
		// Start heartbeat timer to keep leases alive
		this.#startHeartbeat();
	}

	#startHeartbeat(): void {
		this.#runner.registerHeartbeat(this);
	}

	tickHeartbeat(now: number): void {
		if (this.#closed || !this.#stream) {
			this.#runner.unregisterHeartbeat(this);
			return;
		}
		// Send heartbeat for each active lease that is not expired
		for (const [leaseId, expiresAt] of this.#leaseExpiryTimes.entries()) {
			if (expiresAt <= now) {
				// Lease is expired, remove it
				this.#leaseExpiryTimes.delete(leaseId);
				for (const [cap, lid] of this.#providerLeases.entries()) {
					if (lid === leaseId) {
						this.#providerLeases.delete(cap);
					}
				}
				continue;
			}
			// Send heartbeat if lease will expire in less than 2 seconds
			if (expiresAt - now < 2000) {
				try {
					this.#stream?.write(
						JSON.stringify({
							type: "provider_heartbeat",
							leaseId,
						}),
					);
				} catch (_error) {
					// Stream write failed; will be handled by stream error handlers
				}
			}
		}
	}

	#handleLeaseState(frame: Record<string, unknown>): void {
		const leaseId = typeof frame.leaseId === "string" ? frame.leaseId : undefined;
		if (!leaseId) return;
		const expiresAt = typeof frame.leaseExpiresAt === "string" ? new Date(frame.leaseExpiresAt).getTime() : undefined;
		if (!expiresAt || Number.isNaN(expiresAt)) return;
		const active = frame.active === true;
		if (active) {
			// Store the expiry time for this lease
			this.#leaseExpiryTimes.set(leaseId, expiresAt);
		} else {
			// Lease is no longer active, remove it
			this.#leaseExpiryTimes.delete(leaseId);
			for (const [cap, lid] of this.#providerLeases.entries()) {
				if (lid === leaseId) {
					this.#providerLeases.delete(cap);
				}
			}
		}
	}

	#handleRegisterProviderResult(frame: Record<string, unknown>): void {
		const leaseId = typeof frame.leaseId === "string" ? frame.leaseId : undefined;
		const capability = typeof frame.capability === "string" ? frame.capability : undefined;
		if (!leaseId || !capability) return;
		const expiresAt = typeof frame.leaseExpiresAt === "string" ? new Date(frame.leaseExpiresAt).getTime() : undefined;
		if (!expiresAt || Number.isNaN(expiresAt)) return;
		// Store the lease ID and expiry time
		this.#providerLeases.set(capability, leaseId);
		this.#leaseExpiryTimes.set(leaseId, expiresAt);
	}

	async #releaseAllLeases(): Promise<void> {
		if (!this.#stream || this.#closed) return;
		try {
			for (const [, leaseId] of this.#providerLeases.entries()) {
				try {
					this.#stream.write(
						JSON.stringify({
							type: "lease_release",
							leaseId,
						}),
					);
				} catch (_error) {
					// Ignore errors, stream may already be closed
				}
			}
		} finally {
			this.#providerLeases.clear();
			this.#leaseExpiryTimes.clear();
		}
	}

	async close(): Promise<void> {
		if (this.#closed) return;
		this.#closed = true;
		this.#input.onClosed?.();
		this.#runner.unregisterHeartbeat(this);
		// Release all active leases
		await this.#releaseAllLeases();
		this.#stream?.close();
		this.#stream = undefined;
		this.#failPending("handle closed");
		if (!this.#ready) {
			this.#ready = true;
			this.#readyReject(new Error(`tail ${this.sessionId} was closed before readiness`));
		}
		this.#runner.release(this);
	}
}

function decodeResponse(frame: Record<string, unknown>): RelayResponse {
	const error = recordOf(frame.error);
	return {
		ok: frame.ok === true,
		...(frame.result !== undefined ? { result: frame.result } : {}),
		...(recordOf(frame.page) ? { page: recordOf(frame.page) } : {}),
		...(error
			? {
					error: {
						...(typeof error.code === "string" ? { code: error.code } : {}),
						...(typeof error.message === "string" ? { message: error.message } : {}),
					},
				}
			: {}),
	};
}

/**
 * Host frames relayed by `gjc sdk serve --stdio`: lifecycle (`agent_start`,
 * `agent_end`, `agent_failed`, `activity`) and turn content wrapped as
 * `{type:"event", kind, payload:{event_type, event}, commandId, turnId}`.
 */
export function decodeStreamFrame(frame: Record<string, unknown>): readonly TailFrame[] {
	const type = typeof frame.type === "string" ? frame.type : "";
	const correlation = {
		...(typeof frame.commandId === "string" ? { commandId: frame.commandId } : {}),
		...(typeof frame.turnId === "string" ? { turnId: frame.turnId } : {}),
	};
	if (type === "event" && typeof frame.kind === "string") {
		if (MIRRORED_EVENT_KINDS.has(frame.kind)) return [];
		const wrapper = recordOf(frame.payload) ?? {};
		const event = recordOf(wrapper.event) ?? wrapper;
		return [decodeEvent(frame.kind, event, correlation)];
	}
	if (type === "agent_start" || type === "agent_end" || type === "agent_failed") {
		const { type: _type, commandId: _c, turnId: _t, ...payload } = frame;
		return [
			{
				kind: type,
				rawKind: type,
				...correlation,
				payload,
				steerEcho: false,
				idle: type !== "agent_start",
			},
		];
	}
	if (type === "activity") {
		const { type: _type, ...payload } = frame;
		const idle = [payload.state, payload.status, payload.activity].some((value) => value === "idle");
		return [{ kind: "activity", rawKind: "activity", payload, steerEcho: false, idle }];
	}
	// Notifications-extension frames (identity_header, action_needed,
	// turn_stream, tool_activity, reasoning_summary, context_update): the owned
	// content stream already carries everything the gateway delivers.
	return [];
}

export function decodeStreamLine(line: string): readonly TailFrame[] {
	const trimmed = line.trim();
	if (!trimmed) return [];
	let parsed: unknown;
	try {
		parsed = JSON.parse(trimmed);
	} catch {
		return [];
	}
	const frame = recordOf(parsed);
	if (!frame || typeof frame.type !== "string") return [];
	return decodeStreamFrame(frame);
}

function decodeEvent(kind: string, event: Record<string, unknown>, correlation: TurnCorrelation): TailFrame {
	if (kind === "message_end") {
		const message = recordOf(event.message) ?? {};
		const role = typeof message.role === "string" ? message.role : "";
		const text = role === "assistant" ? contentText(message.content) : undefined;
		const id = typeof message.id === "string" ? message.id : undefined;
		return {
			kind: "message_end",
			rawKind: "message_end",
			...correlation,
			...(id ? { eventId: id } : {}),
			payload: { role, ...(message.content === undefined ? {} : { content: message.content }) },
			...(text ? { assistantText: text } : {}),
			steerEcho: role === "user",
			idle: false,
		};
	}
	if (kind === "tool_execution_start" || kind === "tool_execution_update" || kind === "tool_execution_end") {
		const toolCallId = typeof event.toolCallId === "string" ? event.toolCallId : undefined;
		return {
			kind,
			rawKind: kind,
			...correlation,
			...(toolCallId ? { eventId: `${kind}:${toolCallId}` } : {}),
			payload: {
				...(typeof event.toolName === "string" ? { toolName: event.toolName } : {}),
				...(event.args === undefined ? {} : { args: event.args }),
				...(typeof event.intent === "string" ? { intent: event.intent } : {}),
				...(kind === "tool_execution_start" ? { toolCallStarted: true } : {}),
				...(kind === "tool_execution_end" && event.isError === true ? { isError: true } : {}),
			},
			steerEcho: false,
			idle: false,
		};
	}
	// gjc streams only its awaited-jobs hold notices (`awaited-jobs-wait`,
	// `awaited-jobs-resume`) as turn content; the source names the transition.
	if (kind === "notice") {
		return {
			kind: "notice",
			rawKind: kind,
			...correlation,
			payload: typeof event.source === "string" ? { source: event.source } : {},
			steerEcho: false,
			idle: false,
		};
	}
	// message_update (streaming deltas): known progress, no semantics. Anything
	// else is a frame this gateway does not understand and must be diagnosed.
	return {
		kind: PROGRESS_EVENT_KINDS.has(kind) ? "progress" : "unknown",
		rawKind: kind,
		...correlation,
		payload: {},
		steerEcho: false,
		idle: false,
	};
}

/**
 * The chat-visible text of a content array. Only `text` blocks are speech:
 * a `thinking` block also carries `.text`, and joining it in would ship the
 * model's private reasoning to the channel as if the persona had said it.
 */
function contentText(content: unknown): string | undefined {
	if (typeof content === "string") return content;
	if (!Array.isArray(content)) return undefined;
	const parts = content.flatMap((block) => {
		if (typeof block === "string") return [block];
		const record = recordOf(block);
		if (!record || typeof record.text !== "string") return [];
		return record.type === undefined || record.type === "text" ? [record.text] : [];
	});
	return parts.join("");
}

function messageOf(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}

function recordOf(value: unknown): Record<string, unknown> | undefined {
	return typeof value === "object" && value !== null && !Array.isArray(value)
		? (value as Record<string, unknown>)
		: undefined;
}

function positiveInteger(value: number | undefined, fallback: number, name: string): number {
	const result = value ?? fallback;
	if (!Number.isSafeInteger(result) || result <= 0) throw new Error(`${name} must be a positive integer`);
	return result;
}

/**
 * Identity of one INTERIM delivery of a persona turn: the inbound trigger,
 * the part's exact text, and its index. The terminal path hashes the final
 * answer the same way to recognise a slot the owned stream already shipped.
 */
export function deterministicInterimDeliveryId(
	originKey: string,
	triggerMessageId: string,
	text: string,
	part: number,
): string {
	const digest = createHash("sha256").update(`${originKey}|${triggerMessageId}|${part}|`).update(text).digest("hex");
	return `gw-i-${digest.slice(0, 32)}`;
}

/**
 * Identity of the turn's ONE terminal reply slot per part: the inbound trigger
 * and the part index, never the text. A regenerated or reconciled second answer
 * for the same trigger hashes to the same row and is dropped by the ledger.
 */
export function deterministicTerminalDeliveryId(originKey: string, triggerMessageId: string, part: number): string {
	return `gw-t-${createHash("sha256").update(`${originKey}|${triggerMessageId}|${part}`).digest("hex").slice(0, 32)}`;
}

/**
 * Identity of a terminal part posted to ANOTHER conversation ([POST:]): the
 * turn's part slot plus the target origin, so the row can never collide with
 * the same slot's reply in the current room or with a post to another target.
 */
export function deterministicPostDeliveryId(
	originKey: string,
	targetOriginKey: string,
	triggerMessageId: string,
	part: number,
): string {
	return `gw-po-${createHash("sha256").update(`${originKey}|${targetOriginKey}|${triggerMessageId}|${part}`).digest("hex").slice(0, 32)}`;
}

/**
 * Identity of a [POST:] part that appeared only in mid-work speech and is
 * posted when the turn ends: keyed on the text, like an interim part, so a
 * second terminal pass over the same held part collides in the ledger.
 */
export function deterministicHeldPostDeliveryId(
	originKey: string,
	targetOriginKey: string,
	triggerMessageId: string,
	text: string,
): string {
	const digest = createHash("sha256")
		.update(`${originKey}|${targetOriginKey}|${triggerMessageId}|held|`)
		.update(text)
		.digest("hex");
	return `gw-ph-${digest.slice(0, 32)}`;
}

/**
 * Identity of a refused-target [POST:] body retained from mid-work speech and
 * delivered locally at the turn's end: keyed on text so crash recovery cannot
 * send the same deferred body twice.
 */
export function deterministicHeldLocalDeliveryId(originKey: string, triggerMessageId: string, text: string): string {
	const digest = createHash("sha256").update(`${originKey}|${triggerMessageId}|held-local|`).update(text).digest("hex");
	return `gw-hl-${digest.slice(0, 32)}`;
}

/**
 * Identity of a thread-root summon's mirrored copy posted to its parent channel
 * root (auto-mirror, never a model-written [POST:]): keyed ONLY on the summon
 * thread's origin and the target root, never on trigger message, part index, or
 * text. A restart redelivery, a definitive-failure retry, and every follow-up
 * turn in the same thread hash to this one row, so the ledger's ordinary
 * idempotent INSERT OR IGNORE (OutboxGroup#create) keeps it to exactly one post
 * for the lifetime of that (thread, target) pair.
 */
export function deterministicSummonMirrorDeliveryId(originKey: string, targetOriginKey: string): string {
	return `gw-sm-${createHash("sha256").update(`${originKey}|${targetOriginKey}|summon-mirror`).digest("hex").slice(0, 32)}`;
}

/**
 * Identity of a cross-post delivery's daily-capture memory intent, committed
 * atomically alongside its outbox row and context. A retry of the same delivery
 * id resolves this same intent and schedules it instead of duplicating it.
 */
export function deterministicPostMemoryIntentId(deliveryId: string): string {
	return `post-daily-capture:${deliveryId}`;
}
