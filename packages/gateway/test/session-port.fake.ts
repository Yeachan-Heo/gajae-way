import { createHash } from "node:crypto";
import {
	type BrokerSession,
	type CliResult,
	GjcCliError,
	OpRefRejectedError,
	type SendReceipt,
	type StatusReport,
} from "@gajae-gateway/subsession";
import type { GjcModelSelection, GjcServiceTier } from "../src/config";
import { RelayStreamUnwrittenError, type SessionRelayStream } from "../src/orchestrator/broker";
import type { FailedTurnEvidence } from "../src/orchestrator/failed-turn-evidence";
import type { SessionContainmentStatus } from "../src/orchestrator/session-cgroup";
import type {
	RunningHostJob,
	SessionAbortInput,
	SessionAbortOutcome,
	SessionActivity,
	SessionBindInput,
	SessionBinding,
	SessionCompactionResult,
	SessionExitReceipt,
	SessionExitReceiptFilter,
	SessionLiveness,
	SessionPort,
	SessionRequestInput,
	SessionRequestResult,
	SessionSendInput,
	SessionSteerInput,
	TerminateHostOutcome,
	WorkerOutputInput,
	WorkerOutputResult,
} from "../src/orchestrator/session-port";
import { BrokerSessionPort, isDeliverableReply, parseWorkerOutputResponse } from "../src/orchestrator/session-port";
import {
	RelayClosedError,
	type RelayRequestOptions,
	type RelayResponse,
	type TailAttachInput,
	type TailFrame,
	type TailHandle,
	TailRunner,
	type TailStreamSpawner,
	type TurnCorrelation,
} from "../src/orchestrator/tail-runner";
import type { Store } from "../src/store";
import type { BrokerAuthority } from "../src/store/groups/bindings";

/** Initializes only a fresh test DB; never adopts legacy bindings or writes a GJC profile. */
export function initializeTestBrokerAuthority(database: Store, canonicalAgentDir: string): BrokerAuthority {
	const authority = { canonicalAgentDir, identity: `gjc:${canonicalAgentDir}` };
	database.transaction((tx) =>
		database.bindings.initializeAuthority(tx, authority, database.inspectBrokerAuthority().populated),
	);
	return authority;
}

/** Opt-in durable ownership for fake-backed harnesses; call before inserting app data. */
export function attachTestBrokerOwnership<T extends SessionPort>(
	database: Store,
	port: T,
	canonicalAgentDir: string,
): T {
	const authority = initializeTestBrokerAuthority(database, canonicalAgentDir);
	const bind = port.bind.bind(port);
	const resume = port.resume.bind(port);
	port.bind = async (input) => {
		database.bindings.assertAuthority(authority);
		const binding = await bind(input);
		if (binding.originKey !== input.originKey || binding.repo !== input.repo || binding.epoch !== input.epoch)
			throw new Error("test session binding does not match its creation request");
		if (!database.transaction((tx) => database.bindings.recordOwnedBinding(tx, { ...binding, authority })))
			throw new Error("test session binding lost to a durable epoch change");
		return binding;
	};
	port.resume = async (input) => {
		// Resume is not creation: seeded unknown IDs must never acquire provenance.
		database.bindings.assertOwnedSession(input.sessionId, input.repo, authority);
		const binding = await resume(input);
		if (
			binding.sessionId !== input.sessionId ||
			binding.repo !== input.repo ||
			binding.originKey !== input.originKey ||
			binding.epoch !== input.epoch
		)
			throw new Error("test session resume changed its binding identity");
		database.bindings.assertOwnedSession(binding.sessionId, binding.repo, authority);
		return binding;
	};
	return port;
}

/** Explicit successful gateway creation fixture, separate from the command spy under test. */
export async function createOwnedSessionFixture(
	database: Store,
	authority: BrokerAuthority,
	binding: { sessionId: string; originKey: string; epoch: number; repo: string },
): Promise<SessionBinding> {
	const run = async (args: readonly string[]): Promise<CliResult> => {
		if (args.includes("session.create"))
			return {
				exitCode: 0,
				stdout: JSON.stringify({ ok: true, result: { sessionId: binding.sessionId } }),
				stderr: "",
			};
		if (args.includes("inspect"))
			return {
				exitCode: 0,
				stdout: JSON.stringify({
					ok: true,
					result: {
						session: { sessionId: binding.sessionId, live: true, deleted: false, locator: { cwd: binding.repo } },
					},
				}),
				stderr: "",
			};
		throw new Error(`unexpected creation fixture command ${args.join(" ")}`);
	};
	const port = new BrokerSessionPort({
		gatewayHome: authority.canonicalAgentDir,
		database,
		authority,
		cli: run,
		tailRunner: new TailRunner({ stream: noRelay, repo: binding.repo }),
	});
	// Creation hands the host its principal credential; seed the matching delivery
	// marker for fixtures whose binding was recorded without going through broker create.
	database.core.metaSet(`session_principal_delivered:${binding.originKey}`, `${binding.epoch}:${binding.sessionId}`);
	return await port.bind(binding);
}

/** Fixture ports never open a relay; the command spy under test is the CLI runner. */
export function noRelay(sessionId: string): never {
	throw new Error(`test fixture opened a relay for ${sessionId}`);
}

/** What gjc answers when the session itself refuses a steer (`ok:false` envelope): a decision, not a transport failure. */
export function steerRefused(message = "no running turn"): GjcCliError {
	return new GjcCliError(`gjc sdk turn.steer reported failure: ${JSON.stringify({ code: "busy", message })}`, 0, "", {
		code: "busy",
		refused: true,
		message,
	});
}

export class ScriptedSessionPort implements SessionPort {
	availableTailSlots?: () => number;
	readonly sends: SessionSendInput[] = [];
	readonly sendAttempts: SessionSendInput[] = [];
	readonly steers: SessionSteerInput[] = [];
	readonly workerOutputReads: WorkerOutputInput[] = [];
	readonly #workerOutputFixtures = new Map<string, CliResult>();
	readonly binds: SessionBindInput[] = [];
	readonly resumes: Array<{ sessionId: string; repo: string; originKey: string; epoch: number }> = [];
	readonly inspections: Array<{ sessionId: string; repo: string }> = [];
	readonly models: Array<{ sessionId: string; repo: string; selection: GjcModelSelection }> = [];
	readonly clearedModels: Array<{ sessionId: string; repo: string }> = [];
	readonly serviceTiers: Array<{ sessionId: string; repo: string; tier: GjcServiceTier }> = [];
	readonly closes: Array<{ sessionId: string; repo: string; ifIdle?: boolean }> = [];
	readonly principalChecks: Array<{ sessionId: string; repo: string; originKey: string; epoch: number }> = [];
	/** Live progress fingerprint returned to startup stalled-evidence revalidation. */
	busyProgressSample?: (input: {
		sessionId: string;
		repo: string;
		opRef?: string;
	}) => string | undefined | Promise<string | undefined>;
	/** Injects a principal readiness failure for the next check. */
	principalCheckFailure?: (input: {
		sessionId: string;
		repo: string;
		originKey: string;
		epoch: number;
	}) => Error | undefined;
	/** Per-session close attempts: errors preserve the live host; undefined succeeds. */
	readonly closeOutcomes = new Map<string, Array<Error | undefined>>();
	readonly statusReads: Array<{ sessionId: string; repo: string; opRef: string; relayUsed: boolean }> = [];
	readonly #sessions = new Map<string, string>();
	readonly #sessionStates = new Map<string, BrokerSession>();
	readonly #exitedHosts = new Set<string>();
	readonly #resumeFailures = new Map<string, Error>();
	readonly #operations = new Map<string, Operation>();
	readonly #transcripts = new Map<string, string[]>();
	readonly #tails = new Map<string, Set<ScriptedTailHandle>>();
	readonly #tailFrames = new Map<string, TailFrame[]>();
	/** Relay that submitted each op (undefined: a throwaway send relay, so nobody observes the content). */
	readonly #owner = new Map<string, ScriptedTailHandle | undefined>();
	readonly #abortOutcomes = new Map<string, SessionAbortOutcome>();
	readonly #chains = new Map<string, Promise<void>>();
	readonly onSend?: (input: SessionSendInput, port: ScriptedSessionPort) => void | Promise<void>;
	readonly onSteer?: (input: SessionSteerInput, port: ScriptedSessionPort) => void | Promise<void>;
	readonly onAbort?: (
		input: SessionAbortInput,
		port: ScriptedSessionPort,
	) => boolean | SessionAbortOutcome | void | Promise<boolean | SessionAbortOutcome | void>;
	readonly #onBind:
		| ((
				input: SessionBindInput,
		  ) => string | { readonly sessionId: string } | Promise<string | { readonly sessionId: string }>)
		| undefined;
	readonly #sessionIdForBind: ((input: SessionBindInput) => string) | undefined;

	constructor(
		options: {
			onSend?: (input: SessionSendInput, port: ScriptedSessionPort) => void | Promise<void>;
			onSteer?: (input: SessionSteerInput, port: ScriptedSessionPort) => void | Promise<void>;
			onAbort?: (
				input: SessionAbortInput,
				port: ScriptedSessionPort,
			) => boolean | SessionAbortOutcome | void | Promise<boolean | SessionAbortOutcome | void>;
			onBind?: (
				input: SessionBindInput,
			) => string | { readonly sessionId: string } | Promise<string | { readonly sessionId: string }>;
			sessionIdForBind?: (input: SessionBindInput) => string;
		} = {},
	) {
		this.onSend = options.onSend;
		this.onSteer = options.onSteer;
		this.onAbort = options.onAbort;
		this.#onBind = options.onBind;
		this.#sessionIdForBind = options.sessionIdForBind;
	}

	async bind(input: SessionBindInput): Promise<SessionBinding> {
		this.binds.push(input);
		const cacheKey = this.#onBind ? `${input.originKey}#${input.epoch}` : input.originKey;
		const supplied = await this.#onBind?.(input);
		const sessionId =
			this.#sessions.get(cacheKey) ??
			(typeof supplied === "string" ? supplied : supplied?.sessionId) ??
			this.#sessionIdForBind?.(input) ??
			`session-${this.#sessions.size + 1}`;
		this.#sessions.set(cacheKey, sessionId);
		this.#exitedHosts.delete(sessionId);
		this.#sessionStates.set(sessionId, {
			sessionId,
			repo: input.repo,
			live: true,
			deleted: false,
		});
		if (input.model) this.models.push({ sessionId, repo: input.repo, selection: input.model });
		return {
			sessionId,
			originKey: input.originKey,
			epoch: input.epoch,
			repo: input.repo,
			...(input.model ? { startupModelApplied: true } : {}),
		};
	}

	async inspect(input: { sessionId: string; repo: string }): Promise<BrokerSession | undefined> {
		this.inspections.push(input);
		return this.#sessionStates.get(input.sessionId);
	}

	readonly #hostDescendants = new Map<string, number>();
	readonly #writerExclusionOverrides = new Map<string, boolean>();
	readonly #writerContainment = new Map<string, boolean>();

	async close(input: { sessionId: string; repo: string; ifIdle?: boolean }): Promise<void> {
		this.closes.push(input);
		const outcome = this.closeOutcomes.get(input.sessionId)?.shift();
		if (outcome) throw outcome;
		const state = this.#sessionStates.get(input.sessionId);
		if (state) this.#sessionStates.set(input.sessionId, { ...state, live: false });
		this.#exitedHosts.add(input.sessionId);
	}

	/** Models a lingering writer descendant/process-group member after host exit. */
	setHostDescendants(sessionId: string, count: number): void {
		if (count <= 0) this.#hostDescendants.delete(sessionId);
		else this.#hostDescendants.set(sessionId, count);
	}

	/** Explicit override for positive writer exclusion, independent of broker liveness. */
	setHostWritersExcluded(sessionId: string, excluded: boolean | undefined): void {
		if (excluded === undefined) this.#writerExclusionOverrides.delete(sessionId);
		else this.#writerExclusionOverrides.set(sessionId, excluded);
	}

	/** Models proof of an OS-enforced containment/termination boundary for a session's writers. */
	setHostWritersContainmentProven(sessionId: string, proven: boolean): void {
		if (proven) this.#writerContainment.set(sessionId, true);
		else this.#writerContainment.delete(sessionId);
	}

	/** Host-level containment capability; available by default so existing fixtures reclaim. */
	#containmentStatus: SessionContainmentStatus = {
		available: true,
		provider: "cgroup",
		platform: process.platform,
		reason: "cgroup",
	};

	setSessionContainmentStatus(status: SessionContainmentStatus): void {
		this.#containmentStatus = status;
	}

	async sessionContainmentStatus(): Promise<SessionContainmentStatus> {
		return this.#containmentStatus;
	}

	/** Background jobs each scripted host reports as running; an Error makes the read fail. */
	readonly hostJobs = new Map<string, readonly RunningHostJob[] | Error>();
	/** Explicit undefined models incomplete context evidence, rather than the default idle state. */
	readonly hostTurnRunning = new Map<string, boolean | undefined | Error>();
	readonly hostQueueEmpty = new Map<string, boolean | Error>();
	/** Injects tail activity while a caller is awaiting the running-job probe. */
	beforeRunningJobs?: (input: { sessionId: string; repo: string }) => void | Promise<void>;
	/** Injects operation changes while a caller is awaiting host inspection. */
	beforeTerminateHost?: (input: { sessionId: string; repo: string }) => void | Promise<void>;

	async runningJobs(input: { sessionId: string; repo: string }): Promise<readonly RunningHostJob[]> {
		await this.beforeRunningJobs?.(input);
		if (this.#sessionStates.get(input.sessionId)?.live !== true) throw new Error("scripted host unavailable");
		const jobs = this.hostJobs.get(input.sessionId) ?? [];
		if (jobs instanceof Error) throw jobs;
		return jobs;
	}

	async turnRunning(input: { sessionId: string; repo: string; relay?: TailHandle }): Promise<boolean | undefined> {
		if (this.#sessionStates.get(input.sessionId)?.live !== true) throw new Error("scripted host unavailable");
		if (this.hostTurnRunning.has(input.sessionId)) {
			const running = this.hostTurnRunning.get(input.sessionId);
			if (running instanceof Error) throw running;
			return running;
		}
		return [...this.#operations.values()].some((op) => op.sessionId === input.sessionId && op.state === "in_flight");
	}

	async queueEmpty(input: { sessionId: string; repo: string; relay?: TailHandle }): Promise<boolean> {
		if (this.#sessionStates.get(input.sessionId)?.live !== true) throw new Error("scripted host unavailable");
		const empty = this.hostQueueEmpty.get(input.sessionId) ?? true;
		if (empty instanceof Error) throw empty;
		return empty;
	}

	/** Ends the host of a retired session; a live seeded session is "terminated", anything else "already_gone". */
	async terminateHost(input: {
		sessionId: string;
		repo: string;
		shouldTerminate?: () => boolean | Promise<boolean>;
	}): Promise<TerminateHostOutcome> {
		await this.beforeTerminateHost?.({ sessionId: input.sessionId, repo: input.repo });
		const state = this.#sessionStates.get(input.sessionId);
		if (!state || state.live === false) return { outcome: "already_gone" };
		if (input.shouldTerminate) {
			try {
				if (!(await input.shouldTerminate())) return { outcome: "refused", reason: "termination_guard_rejected" };
			} catch (error) {
				return { outcome: "refused", reason: `termination_guard_failed:${String(error)}` };
			}
		}
		await this.close(input);
		return { outcome: "terminated", pid: 40_000 + this.closes.length };
	}

	readonly #activity = new Map<string, SessionActivity>();

	/** What `session inspect` reports the host doing (`at` = when it entered that state). */
	setActivity(sessionId: string, state: string, at: number = Date.now()): void {
		this.#activity.set(sessionId, { state, at });
	}

	readonly #hostIncarnations = new Map<string, string>();

	readonly #exitReceipts: SessionExitReceipt[] = [];
	readonly acknowledgedExitReceipts: string[] = [];

	/** Seeds a durable broker exit receipt for a session host incarnation. */
	setExitReceipt(sessionId: string, patch: Partial<SessionExitReceipt> = {}): SessionExitReceipt {
		const receipt: SessionExitReceipt = {
			version: 1,
			receiptId: patch.receiptId ?? `receipt-${sessionId}-${this.#exitReceipts.length + 1}`,
			sessionId,
			endpointGeneration: patch.endpointGeneration ?? 1,
			pid: patch.pid ?? 1001,
			...(patch.hostIncarnation === undefined ? {} : { hostIncarnation: patch.hostIncarnation }),
			...(patch.processIncarnation === undefined ? {} : { processIncarnation: patch.processIncarnation }),
			...(patch.endpointIncarnation === undefined ? {} : { endpointIncarnation: patch.endpointIncarnation }),
			...(patch.locator === undefined ? {} : { locator: patch.locator }),
			...(patch.endpointMtimeMs === undefined ? {} : { endpointMtimeMs: patch.endpointMtimeMs }),
			...(patch.endpointFileId === undefined ? {} : { endpointFileId: patch.endpointFileId }),
			...(patch.lifecycleRequestId === undefined ? {} : { lifecycleRequestId: patch.lifecycleRequestId }),
			reason: patch.reason ?? "host_unregistered",
			endedAt: patch.endedAt ?? Date.now(),
			...(patch.indexSeq === undefined ? {} : { indexSeq: patch.indexSeq }),
			...(patch.acknowledgedAt === undefined ? {} : { acknowledgedAt: patch.acknowledgedAt }),
		};
		this.#exitReceipts.push(receipt);
		return receipt;
	}

	clearExitReceipts(): void {
		this.#exitReceipts.length = 0;
		this.acknowledgedExitReceipts.length = 0;
	}

	async exitReceipt(input: SessionExitReceiptFilter): Promise<SessionExitReceipt | undefined> {
		const matches = this.#exitReceipts.filter((receipt) => {
			if (receipt.sessionId !== input.sessionId) return false;
			if (this.acknowledgedExitReceipts.includes(receipt.receiptId)) return false;
			if (input.receiptId !== undefined && receipt.receiptId !== input.receiptId) return false;
			if (input.endpointGeneration !== undefined && receipt.endpointGeneration !== input.endpointGeneration)
				return false;
			if (input.pid !== undefined && receipt.pid !== input.pid) return false;
			if (input.hostIncarnation !== undefined && receipt.hostIncarnation !== input.hostIncarnation) return false;
			if (input.processIncarnation !== undefined && receipt.processIncarnation !== input.processIncarnation)
				return false;
			if (input.endpointIncarnation !== undefined && receipt.endpointIncarnation !== input.endpointIncarnation)
				return false;
			return true;
		});
		return matches[matches.length - 1];
	}

	async acknowledgeExitReceipt(input: { sessionId: string; repo: string; receiptId: string }): Promise<boolean> {
		const receipt = this.#exitReceipts.find(
			(candidate) => candidate.sessionId === input.sessionId && candidate.receiptId === input.receiptId,
		);
		if (!receipt) return false;
		if (!this.acknowledgedExitReceipts.includes(receipt.receiptId))
			this.acknowledgedExitReceipts.push(receipt.receiptId);
		return true;
	}

	/** The host process identity `session inspect` reports; a revived host gets a new one. */
	setHostIncarnation(sessionId: string, hostIncarnation: string): void {
		this.#hostIncarnations.set(sessionId, hostIncarnation);
	}

	/** Broker liveness from the scripted state table; an unseeded id is disowned, like an id the broker never indexed. */
	async liveness(input: { sessionId: string; repo: string }): Promise<SessionLiveness> {
		const state = this.#sessionStates.get(input.sessionId);
		if (!state) return { live: undefined, disowned: true };
		const activity = this.#activity.get(input.sessionId);
		const hostIncarnation = this.#hostIncarnations.get(input.sessionId);
		return {
			live: state.live,
			disowned: false,
			...(activity ? { activity } : {}),
			...(hostIncarnation ? { hostIncarnation } : {}),
		};
	}

	async hostExited(input: { sessionId: string; repo: string }): Promise<boolean> {
		return this.#exitedHosts.has(input.sessionId);
	}

	async hostWritersContainmentProven(input: {
		sessionId: string;
		repo: string;
		paths?: readonly string[];
	}): Promise<boolean> {
		return this.#writerContainment.get(input.sessionId) === true;
	}

	/** Session-id batches whose reclaimed containment boundary was released, in order. */
	readonly releasedSessionContainment: string[][] = [];

	async releaseSessionContainment(input: { sessionIds: readonly string[] }): Promise<void> {
		this.releasedSessionContainment.push([...input.sessionIds]);
	}

	async hostWritersExcluded(input: { sessionId: string; repo: string; paths?: readonly string[] }): Promise<boolean> {
		const override = this.#writerExclusionOverrides.get(input.sessionId);
		if (override !== undefined) return override;
		if ((this.#hostDescendants.get(input.sessionId) ?? 0) > 0) return false;
		const jobs = this.hostJobs.get(input.sessionId);
		if (jobs instanceof Error || (jobs !== undefined && jobs.length > 0)) return false;
		return await this.hostExited(input);
	}

	/** Explicit process-exit evidence, independent of broker liveness. */
	setHostExited(sessionId: string, exited: boolean): void {
		if (exited) this.#exitedHosts.add(sessionId);
		else this.#exitedHosts.delete(sessionId);
	}

	async resume(input: { sessionId: string; repo: string; originKey: string; epoch: number }): Promise<SessionBinding> {
		this.resumes.push(input);
		const failure = this.#resumeFailures.get(input.sessionId);
		if (failure) throw failure;
		const state = this.#sessionStates.get(input.sessionId);
		if (!state || state.deleted || state.repo !== input.repo)
			throw new Error(`scripted saved authority unavailable for ${input.sessionId}`);
		this.#exitedHosts.delete(input.sessionId);
		this.#sessionStates.set(input.sessionId, { ...state, live: true });
		return { sessionId: input.sessionId, originKey: input.originKey, epoch: input.epoch, repo: input.repo };
	}

	async ensureSessionPrincipal(input: {
		sessionId: string;
		repo: string;
		originKey: string;
		epoch: number;
	}): Promise<void> {
		this.principalChecks.push(input);
		const failure = this.principalCheckFailure?.(input);
		if (failure) throw failure;
	}

	async send(input: SessionSendInput): Promise<SendReceipt> {
		this.sendAttempts.push(input);
		input.beforeWrite?.();
		if (this.#operations.has(input.opRef))
			throw new OpRefRejectedError(input.opRef, "client_ref_conflict", { code: "client_ref_conflict" });
		this.sends.push(input);
		const correlation = { commandId: `command-${input.opRef}`, turnId: `turn-${input.opRef}` };
		this.#operations.set(input.opRef, {
			sessionId: input.sessionId,
			state: "in_flight",
			text: "",
			startedAt: Date.now(),
			...correlation,
		});
		// The relay that submitted the prompt owns the turn: it is the only
		// handle that receives this operation's content frames.
		this.#owner.set(input.opRef, input.relay instanceof ScriptedTailHandle ? input.relay : undefined);
		input.relay?.correlate(input.opRef, correlation);
		// Acceptance is independent of terminal completion, just like SDK send.
		// A response-script failure after acceptance is a failed operation, not a
		// fabricated send refusal that invites a duplicate prompt.
		void Promise.resolve()
			.then(() => this.onSend?.(input, this))
			.catch((error: unknown) => {
				this.fail(input.opRef, error instanceof Error ? error.message : String(error));
			});
		return { sessionId: input.sessionId, operationRef: input.opRef, ...correlation } as SendReceipt;
	}

	readonly aborts: SessionAbortInput[] = [];

	/**
	 * Aborts the in-flight turn and owned work like gjc's owned terminal abort.
	 * Outcomes are recorded and replayed by idempotency key, like gjc's durable
	 * abort records. `onAbort` can return false to model a definitive no-effect
	 * reply while the turn keeps running; void acknowledges the callback's own
	 * scripted turn change.
	 */
	async abortTurn(input: SessionAbortInput): Promise<SessionAbortOutcome> {
		this.aborts.push(input);
		const key = `${input.sessionId}\u0000${input.opRef}\u0000${input.abortSeq}`;
		const recorded = this.#abortOutcomes.get(key);
		if (recorded) return { ...recorded };
		let outcome: SessionAbortOutcome;
		if (this.onAbort) {
			const scripted = await this.onAbort(input, this);
			if (scripted === false) outcome = { aborted: false };
			else if (scripted === true || scripted === undefined) outcome = { aborted: true, ownedWork: "stopped" };
			else outcome = scripted;
		} else {
			const opRef = this.#inFlightOpRef(input.sessionId);
			if (!opRef) outcome = { aborted: false };
			else {
				this.fail(opRef, "cancelled", { code: "cancelled" });
				outcome = { aborted: true, ownedWork: "stopped" };
			}
		}
		this.#abortOutcomes.set(key, { ...outcome });
		return { ...outcome };
	}

	/** Like gjc, an accepted steer is echoed on the running turn's tail as a user row. */
	async steer(input: SessionSteerInput): Promise<void> {
		input.beforeWrite?.();
		this.steers.push(input);
		await this.onSteer?.(input, this);
		if (this.#inFlightOpRef(input.sessionId))
			this.emitSteerEcho(input.sessionId, input.text, `steer-${input.clientRef}`);
	}

	/** Session controls/queries the caller routed over a live relay handle instead of the CLI (issue #316). */
	readonly relayedRequests: string[] = [];

	async setModel({
		relay,
		...input
	}: {
		sessionId: string;
		repo: string;
		selection: GjcModelSelection;
		relay?: TailHandle;
	}): Promise<{ readonly changed: boolean }> {
		if (relay) this.relayedRequests.push("setModel");
		this.models.push(input);
		return { changed: true };
	}

	async clearModel({
		relay,
		...input
	}: {
		sessionId: string;
		repo: string;
		relay?: TailHandle;
	}): Promise<{ readonly changed: boolean }> {
		if (relay) this.relayedRequests.push("clearModel");
		this.clearedModels.push(input);
		return { changed: true };
	}

	async setServiceTier({
		relay,
		...input
	}: {
		sessionId: string;
		repo: string;
		tier: GjcServiceTier;
		relay?: TailHandle;
	}): Promise<{ readonly changed: boolean }> {
		if (relay) this.relayedRequests.push("setServiceTier");
		this.serviceTiers.push(input);
		return { changed: true };
	}

	/** When set, status omits startedAt (older gjc reports), exercising the batch acceptedAt floor. */
	omitStartedAt = false;

	readonly failureEvidence = new Map<string, FailedTurnEvidence>();
	readonly failureEvidenceProbes: Array<{
		sessionId: string;
		repo: string;
		startedAtMs: number;
		terminalAtMs: number;
	}> = [];
	readonly failedTransportCauseMap = new Map<
		string,
		{
			kind: string;
			nativeErrorCode?: string;
			http2RstCode?: number;
			status?: number;
			requestBytes?: number;
			retryMaxAttempts?: number;
			endpointClass?: string;
		}
	>();

	setFailedTurnEvidence(
		sessionId: string,
		reason: FailedTurnEvidence["reason"],
		retryAfterMs?: number,
		refusalCategory?: string,
	): void {
		this.failureEvidence.set(sessionId, {
			reason,
			...(retryAfterMs === undefined ? {} : { retryAfterMs }),
			...(refusalCategory === undefined ? {} : { refusalCategory }),
		});
	}

	setFailedTransportCause(
		sessionId: string,
		cause: {
			kind: string;
			nativeErrorCode?: string;
			http2RstCode?: number;
			status?: number;
			requestBytes?: number;
			retryMaxAttempts?: number;
			endpointClass?: string;
		},
	): void {
		this.failedTransportCauseMap.set(sessionId, cause);
	}

	async failedTurnEvidence(input: { sessionId: string; repo: string; startedAtMs: number; terminalAtMs: number }) {
		this.failureEvidenceProbes.push(input);
		return this.failureEvidence.get(input.sessionId);
	}

	async failedTransportCause(input: { sessionId: string; repo: string; startedAtMs: number; terminalAtMs: number }) {
		return this.failedTransportCauseMap.get(input.sessionId);
	}

	async busyProgress(input: { sessionId: string; repo: string; opRef?: string }): Promise<string | undefined> {
		return await this.busyProgressSample?.(input);
	}

	async status(input: { sessionId: string; repo: string; opRef: string; relay?: unknown }): Promise<StatusReport> {
		const relayUsed = input.relay !== undefined;
		this.statusReads.push({ sessionId: input.sessionId, repo: input.repo, opRef: input.opRef, relayUsed });
		const operation = this.#operations.get(input.opRef);
		if (!operation || operation.sessionId !== input.sessionId)
			return { operationRef: input.opRef, status: { status: "unknown" }, summaryCompleted: false };
		const shouldOmit = this.omitStartedAt || operation.omitStartedAtForOp;
		const startedAt = shouldOmit ? {} : { startedAt: operation.startedAt };
		return {
			operationRef: input.opRef,
			status:
				operation.state === "terminal_ok"
					? {
							status: "terminal_ok",
							...startedAt,
							commandId: operation.commandId,
							turnId: operation.turnId,
							clientRef: input.opRef,
							terminalAt: operation.terminalAt,
							receiptState: operation.receiptState ?? "present",
							outcome: operation.terminalOutcome ?? { reason: "end_turn" },
						}
					: operation.state === "failed"
						? {
								status: "failed",
								...startedAt,
								clientRef: input.opRef,
								commandId: operation.commandId,
								turnId: operation.turnId,
								terminalAt: operation.terminalAt,
								error: {
									...(operation.errorCode ? { code: operation.errorCode } : {}),
									...(operation.error === undefined ? {} : { message: operation.error }),
								},
								...(operation.failureOutcome ? { outcome: operation.failureOutcome } : {}),
							}
						: { status: "in_flight", ...startedAt, commandId: operation.commandId, turnId: operation.turnId },
			summaryCompleted: operation.state !== "in_flight",
		};
	}

	/** Raw query envelopes run through the same evidence parser as production. */
	setWorkerOutputFixture(opRef: string, response: CliResult): void {
		this.#workerOutputFixtures.set(opRef, response);
	}

	async fetchWorkerOutput(input: WorkerOutputInput): Promise<WorkerOutputResult> {
		this.workerOutputReads.push(input);
		const fixture = this.#workerOutputFixtures.get(input.opRef);
		if (fixture) return parseWorkerOutputResponse(input, fixture, Date.now());
		const operation = this.#operations.get(input.opRef);
		const shouldOmit = operation && (this.omitStartedAt || operation.omitStartedAtForOp);
		const result =
			!operation || operation.sessionId !== input.sessionId
				? { status: "unknown" }
				: {
						kind: "prompt",
						clientRef: input.opRef,
						...(operation.commandId ? { commandId: operation.commandId } : {}),
						...(operation.turnId ? { turnId: operation.turnId } : {}),
						status: operation.state,
						...(shouldOmit ? {} : { startedAt: operation.startedAt }),
						...(operation.terminalAt === undefined ? {} : { terminalAt: operation.terminalAt }),
						...(operation.state === "terminal_ok"
							? {
									receiptState: "present",
									content: {
										version: 1,
										type: "text",
										text: operation.text,
										byteLength: new TextEncoder().encode(operation.text).length,
										truncated: false,
									},
								}
							: {}),
					};
		return parseWorkerOutputResponse(
			input,
			{
				exitCode: 0,
				stdout: JSON.stringify({ ok: true, result }),
				stderr: "",
			},
			Date.now(),
		);
	}

	readonly #assistantRows = new Map<string, Array<{ text: string; at: number; stopReason?: string }>>();

	/** Scripts a transcript assistant row; a session with scripted rows answers fetchAssistantSince from them only. */
	appendAssistant(sessionId: string, text: string, at: number = Date.now(), stopReason?: string): void {
		const rows = this.#assistantRows.get(sessionId) ?? [];
		rows.push({ text, at, stopReason });
		this.#assistantRows.set(sessionId, rows);
	}

	/** Same turn-interval rule as the broker port: an assistant row must fall between `notBeforeMs` and `notAfterMs`. */
	async fetchAssistantSince(input: {
		sessionId: string;
		repo: string;
		notBeforeMs: number;
		notAfterMs?: number;
		preferSpoken?: boolean;
		strictLowerBound?: boolean;
		deliverable?: (text: string) => boolean;
	}) {
		const rows = this.#assistantRows.get(input.sessionId);
		if (rows) {
			const eligible = rows.filter(
				(row) =>
					(input.strictLowerBound ? row.at >= input.notBeforeMs : row.at + 2_000 >= input.notBeforeMs) &&
					(input.notAfterMs === undefined || row.at <= input.notAfterMs),
			);
			const deliverable = input.deliverable ?? isDeliverableReply;
			const chosen =
				(input.preferSpoken ? eligible.filter((row) => deliverable(row.text)).at(-1) : undefined) ?? eligible.at(-1);
			return chosen ? { text: chosen.text, pages: 1, complete: true, stopReason: chosen.stopReason } : undefined;
		}
		const operation = [...this.#operations.values()]
			.reverse()
			.find((entry) => entry.sessionId === input.sessionId && entry.state === "terminal_ok");
		if (
			!operation ||
			operation.terminalAt === undefined ||
			(input.strictLowerBound
				? operation.terminalAt < input.notBeforeMs
				: operation.terminalAt + 2_000 < input.notBeforeMs) ||
			(input.notAfterMs !== undefined && operation.terminalAt > input.notAfterMs)
		)
			return undefined;
		return { text: operation.text, pages: 1, complete: true };
	}

	async fetchLastAssistant(input: { sessionId: string; repo: string }) {
		const operation = [...this.#operations.values()].reverse().find((entry) => entry.sessionId === input.sessionId);
		if (!operation || operation.state !== "terminal_ok")
			throw new Error("scripted session has no terminal assistant output");
		return { text: operation.text, pages: 1, complete: true };
	}

	async attachTail(input: TailAttachInput): Promise<TailHandle> {
		const handles = this.#tails.get(input.sessionId) ?? new Set<ScriptedTailHandle>();
		let handle!: ScriptedTailHandle;
		handle = new ScriptedTailHandle(input, () => handles.delete(handle));
		handles.add(handle);
		this.#tails.set(input.sessionId, handles);
		return handle;
	}

	/** Test-only accessor to get tail handles for a session. */
	getTailHandles(sessionId: string): ReadonlySet<ScriptedTailHandle> {
		return this.#tails.get(sessionId) ?? new Set();
	}

	async runCompaction(_input: {
		sessionId: string;
		repo: string;
		originKey: string;
	}): Promise<SessionCompactionResult> {
		return { status: "unavailable" };
	}

	/** Counts running-server stall heartbeats so a started server can be asserted on. */
	stallChecks = 0;

	checkStalls(_now?: number): void {
		this.stallChecks++;
	}

	setStallTimeoutMs(_timeoutMs: number): void {}

	async runExclusive<T>(key: string, work: () => Promise<T>): Promise<T> {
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
		const relay = await this.attachTail({ sessionId: input.sessionId, brokerGeneration: 0, repo: input.repo });
		relay.beginTurn(input.opRef);
		let receipt: SendReceipt;
		try {
			receipt = await this.send({ ...input, relay });
		} catch (error) {
			// Same contract as BrokerSessionPort.request: an op-ref the runtime already
			// accepted is observed under that clientRef, never re-prompted.
			const known = this.#operations.get(input.opRef);
			if (!(error instanceof OpRefRejectedError) || known?.sessionId !== input.sessionId) {
				await relay.close();
				throw error;
			}
			receipt = { sessionId: input.sessionId, operationRef: input.opRef } as SendReceipt;
		}
		for (let attempts = 0; attempts < 10_000; attempts++) {
			const status = await this.status({ sessionId: input.sessionId, repo: input.repo, opRef: input.opRef });
			if (status.status.status === "terminal_ok") {
				await relay.close();
				return {
					receipt,
					status,
					assistant: await this.fetchLastAssistant({ sessionId: input.sessionId, repo: input.repo }),
				};
			}
			if (status.status.status === "failed") {
				await relay.close();
				throw new Error(status.status.error?.message ?? "scripted failure");
			}
			await Bun.sleep(1);
		}
		await relay.close();
		throw new Error("scripted request did not settle");
	}

	/**
	 * An assistant message the host streams to the turn's owner relay. Without
	 * an explicit opRef the session's in-flight operation is the turn.
	 * `eventId: null` emits a frame with NO stable message id.
	 */
	emitAssistant(
		sessionId: string,
		text: string,
		eventId: string | null = `event-${crypto.randomUUID()}`,
		opRef?: string,
	): void {
		const transcript = this.#transcripts.get(sessionId) ?? [];
		transcript.push(text);
		this.#transcripts.set(sessionId, transcript);
		const ref = opRef ?? this.#inFlightOpRef(sessionId);
		this.#emit(sessionId, ref, {
			kind: "message_end",
			rawKind: "message_end",
			...(eventId === null ? {} : { eventId }),
			payload: { role: "assistant", content: [{ text }] },
			assistantText: text,
			steerEcho: false,
			idle: false,
		});
	}

	/** Marks the operation terminal_ok with `text` as its durable answer, then emits only the lifecycle end frame. */
	completeWithoutAnswerFrame(
		opRef: string,
		text: string,
		terminal: { readonly outcome?: Record<string, string>; readonly receiptState?: "missing" } = {},
	): void {
		const operation = this.#operations.get(opRef);
		if (!operation) throw new Error(`unknown scripted operation ${opRef}`);
		operation.state = "terminal_ok";
		operation.text = text;
		if (terminal.outcome) operation.terminalOutcome = terminal.outcome;
		if (terminal.receiptState) operation.receiptState = terminal.receiptState;
		operation.terminalAt = Date.now();
		this.#emit(operation.sessionId, opRef, {
			kind: "agent_end",
			rawKind: "agent_end",
			payload: { outcome: { reason: "end_turn" } },
			steerEcho: false,
			idle: true,
		});
	}

	/** gjc's awaited-jobs hold boundary notice, streamed to the turn's owner relay. */
	emitNotice(sessionId: string, source: "awaited-jobs-wait" | "awaited-jobs-resume", opRef?: string): void {
		this.#emit(sessionId, opRef ?? this.#inFlightOpRef(sessionId), {
			kind: "notice",
			rawKind: "notice",
			payload: { source },
			steerEcho: false,
			idle: false,
		});
	}

	/** The user/steer row the host echoes on message_end: attribution evidence, never chat output. */
	emitSteerEcho(sessionId: string, text: string, eventId = `steer-${crypto.randomUUID()}`): void {
		this.#emit(sessionId, this.#inFlightOpRef(sessionId), {
			kind: "message_end",
			rawKind: "message_end",
			eventId,
			payload: { role: "user", content: [{ type: "text", text }] },
			steerEcho: true,
			idle: false,
		});
	}

	emitTool(
		sessionId: string,
		tool?: { readonly toolName: string; readonly intent?: string; readonly args?: unknown },
	): void {
		this.#emit(sessionId, this.#inFlightOpRef(sessionId), {
			kind: "tool_execution_start",
			rawKind: "tool_execution_start",
			payload: tool ? { ...tool, toolCallStarted: true } : { toolCallStarted: true },
			steerEcho: false,
			idle: false,
		});
	}

	emitToolEnd(sessionId: string, toolName: string): void {
		this.#emit(sessionId, this.#inFlightOpRef(sessionId), {
			kind: "tool_execution_end",
			rawKind: "tool_execution_end",
			payload: { toolName },
			steerEcho: false,
			idle: false,
		});
	}

	emitTurnEnd(sessionId: string, opRef: string, kind: "agent_end" | "agent_failed"): void {
		const operation = this.#operations.get(opRef);
		const frame: TailFrame = {
			kind,
			rawKind: kind,
			commandId: operation?.commandId ?? `command-${opRef}`,
			turnId: operation?.turnId ?? `turn-${opRef}`,
			payload: kind === "agent_end" ? { outcome: { reason: "end_turn" } } : { error: { code: "sdk_failed" } },
			steerEcho: false,
			idle: true,
		};
		for (const tail of this.#tails.get(sessionId) ?? []) {
			if (tail.opRef === opRef) tail.emit(frame);
		}
	}

	emitActivity(sessionId: string, progress: { readonly toolCalls: number; readonly outputTokens: number }): void {
		// Correlated to the in-flight turn: progress counters attributed to a turn
		// only reach the relay that owns it, like every other turn frame.
		this.#emit(sessionId, this.#inFlightOpRef(sessionId), {
			kind: "activity",
			rawKind: "activity",
			payload: { toolCalls: progress.toolCalls, outputTokens: progress.outputTokens },
			steerEcho: false,
			idle: false,
		});
	}

	async emitPermissionRequest(sessionId: string): Promise<void> {
		const tail = [...(this.#tails.get(sessionId) ?? [])].find((candidate) => candidate.running);
		if (!tail) throw new Error(`no running scripted tail for ${sessionId}`);
		await tail.emitPermissionRequest();
	}

	complete(opRef: string, text: string): void {
		const operation = this.#operations.get(opRef);
		if (!operation) throw new Error(`unknown scripted operation ${opRef}`);
		operation.state = "terminal_ok";
		operation.text = text;
		operation.terminalAt = Date.now();
		this.emitAssistant(operation.sessionId, text, `final-${opRef}`, opRef);
		this.#emit(operation.sessionId, opRef, {
			kind: "agent_end",
			rawKind: "agent_end",
			payload: { outcome: { reason: "end_turn" } },
			steerEcho: false,
			idle: true,
		});
	}

	/**
	 * A scripted terminal failure. `detail` carries what the runtime reports next
	 * to the (possibly redacted) message: its bounded code and terminal outcome
	 * classifiers, which are the whole diagnosis for a post-start failure (#244).
	 */
	fail(opRef: string, error: string | undefined = "scripted failure", detail: ScriptedFailureDetail = {}): void {
		const operation = this.#operations.get(opRef);
		if (!operation) throw new Error(`unknown scripted operation ${opRef}`);
		operation.state = "failed";
		operation.error = error;
		if (detail.code !== undefined) operation.errorCode = detail.code;
		if (detail.outcome !== undefined) operation.failureOutcome = detail.outcome;
		if (detail.omitStartedAt !== undefined) operation.omitStartedAtForOp = detail.omitStartedAt;
		operation.terminalAt = Date.now();
		this.#emit(operation.sessionId, opRef, {
			kind: "agent_failed",
			rawKind: "agent_failed",
			payload: {
				error: { ...(detail.code ? { code: detail.code } : {}), ...(error === undefined ? {} : { message: error }) },
			},
			steerEcho: false,
			idle: true,
		});
	}

	emitStall(sessionId: string, elapsedMs = 120_000): void {
		for (const tail of this.#tails.get(sessionId) ?? []) tail.stall(elapsedMs);
	}

	/** The relay that owns `opRef` dies mid-turn: its content is lost, the turn settles by status. */
	loseRelay(opRef: string): void {
		this.#owner.get(opRef)?.lose();
	}

	/** The relay that owns `opRef` is declared dead: closed, never reopened; the turn settles by CLI status. */
	killRelay(opRef: string): void {
		this.#owner.get(opRef)?.die();
	}

	/** Handles currently attached to a session. */
	tailsOf(sessionId: string): readonly ScriptedTailHandle[] {
		return [...(this.#tails.get(sessionId) ?? [])];
	}

	/** Patches a bound session's state, or seeds one the port never bound (a session left on disk by an earlier runtime). */
	setSessionState(
		sessionId: string,
		patch: Partial<Pick<BrokerSession, "repo" | "live" | "deleted" | "activityState">>,
	): void {
		const current = this.#sessionStates.get(sessionId) ?? { sessionId, repo: "", live: false, deleted: false };
		this.#sessionStates.set(sessionId, { ...current, ...patch });
	}

	failResume(sessionId: string, message = "scripted resume impossible"): void {
		this.#resumeFailures.set(sessionId, new Error(message));
	}

	/**
	 * Seed an operation the port never sent. `terminalOutcome` overrides the
	 * canonical successful `end_turn` stop so a test can model a turn that ended
	 * without completing (refusal, max_tokens, cancellation).
	 */
	seedOperation(
		opRef: string,
		sessionId: string,
		state: Operation["state"] = "in_flight",
		text = "",
		terminalOutcome?: Record<string, string>,
	): void {
		const existing = this.#operations.get(opRef);
		const now = Date.now();
		this.#operations.set(opRef, {
			sessionId,
			state,
			text,
			startedAt: existing?.startedAt ?? now,
			...(terminalOutcome ? { terminalOutcome } : {}),
			...(state !== "in_flight" ? { terminalAt: now } : {}),
		});
	}

	/** The host lost the operation (killed, or its record gone): status reads `unknown` from now on. */
	forgetOperation(opRef: string): void {
		this.#operations.delete(opRef);
	}

	seedAcceptedSend(input: SessionSendInput, state: Operation["state"] = "in_flight", text = ""): void {
		this.sendAttempts.push(input);
		input.beforeWrite?.();
		this.sends.push(input);
		const now = Date.now();
		this.#operations.set(input.opRef, {
			sessionId: input.sessionId,
			state,
			text,
			startedAt: now,
			...(state !== "in_flight" ? { terminalAt: now } : {}),
		});
	}

	transcript(sessionId: string): readonly string[] {
		return this.#transcripts.get(sessionId) ?? [];
	}

	tailFrames(sessionId: string): readonly TailFrame[] {
		return this.#tailFrames.get(sessionId) ?? [];
	}

	/** The session's most recent in-flight operation, the turn an un-attributed emit belongs to. */
	#inFlightOpRef(sessionId: string): string | undefined {
		return [...this.#operations.entries()]
			.reverse()
			.find(([, entry]) => entry.sessionId === sessionId && entry.state === "in_flight")?.[0];
	}

	/**
	 * Host delivery contract: a frame correlated to an operation reaches ONLY
	 * the relay that submitted it (stamped with that op's commandId/turnId);
	 * an uncorrelated frame (activity) reaches every relay on the session.
	 */
	#emit(sessionId: string, opRef: string | undefined, frame: TailFrame): void {
		const operation = opRef ? this.#operations.get(opRef) : undefined;
		const stamped: TailFrame = operation
			? {
					...frame,
					...(operation.commandId ? { commandId: operation.commandId } : {}),
					...(operation.turnId ? { turnId: operation.turnId } : {}),
				}
			: frame;
		const frames = this.#tailFrames.get(sessionId) ?? [];
		frames.push(stamped);
		this.#tailFrames.set(sessionId, frames);
		if (!opRef) {
			for (const tail of this.#tails.get(sessionId) ?? []) tail.emit(stamped);
			return;
		}
		if (!this.#owner.has(opRef)) {
			// Seeded/recovered operation: nobody submitted it on a relay this
			// process holds, so no handle receives its content (as in production).
			return;
		}
		this.#owner.get(opRef)?.emit(stamped);
	}
}

/**
 * Test-only SDK port that completes each accepted operation from a response
 * function. It keeps all turn behavior behind SessionPort rather than reviving
 * a deleted spawn-per-turn transport seam.
 */
export function respondingSessionPort(
	respond: (input: SessionSendInput, port: ScriptedSessionPort) => string | Promise<string>,
	options: { readonly sessionIdForBind?: (input: SessionBindInput) => string } = {},
): ScriptedSessionPort {
	return new ScriptedSessionPort({
		...options,
		onSend: async (input, port) => port.complete(input.opRef, await respond(input, port)),
	});
}

export type SessionPortResponder = (
	sessionId: string,
	text: string,
	systemPreamble?: string,
	onProgress?: (progress: { readonly toolCalls: number; readonly outputTokens: number }) => void,
	options?: { readonly onAssistantText?: (text: string) => void },
) => string | Promise<string>;

/**
 * Adapts concise response scripts onto a real ScriptedSessionPort. The callback
 * shape preserves test readability while the exercised transport is the SDK
 * SessionPort contract, including tails, status, and terminal bodies.
 */
export function sessionPortFromResponder(options: {
	readonly respond: SessionPortResponder;
	readonly bind?: (
		originKey: string,
		epoch: number,
		input: SessionBindInput,
	) => string | { readonly sessionId: string } | Promise<string | { readonly sessionId: string }>;
}): ScriptedSessionPort {
	return new ScriptedSessionPort({
		onBind: (input) => options.bind?.(input.originKey, input.epoch, input) ?? `session-${input.epoch}`,
		onSend: async (input, port) => {
			try {
				const text = await options.respond(
					input.sessionId,
					input.text,
					input.systemPreamble,
					(progress) => port.emitActivity(input.sessionId, progress),
					{ onAssistantText: (text) => port.emitAssistant(input.sessionId, text) },
				);
				port.complete(input.opRef, text);
			} catch (error) {
				port.fail(input.opRef, error instanceof Error ? error.message : String(error));
			}
		},
	});
}

/**
 * A response script completes an accepted SDK operation through the same
 * ScriptedSessionPort status and tail surface used by recovery tests.
 */
export function sessionPortFromScript(script: {
	readonly bind?: (
		originKey: string,
		epoch: number,
		input: SessionBindInput,
	) => string | { readonly sessionId: string } | Promise<string | { readonly sessionId: string }>;
	readonly respond: SessionPortResponder;
	readonly onSteer?: (input: SessionSteerInput, port: ScriptedSessionPort) => void | Promise<void>;
}): ScriptedSessionPort {
	return new ScriptedSessionPort({
		onBind: (input) => script.bind?.(input.originKey, input.epoch, input) ?? `session-${input.epoch}`,
		onSteer: script.onSteer,
		onSend: (input, port) => {
			void (async () => {
				try {
					const text = await script.respond(
						input.sessionId,
						input.text,
						input.systemPreamble,
						(progress) => port.emitActivity(input.sessionId, progress),
						{ onAssistantText: (text) => port.emitAssistant(input.sessionId, text) },
					);
					port.complete(input.opRef, text);
				} catch (error) {
					port.fail(input.opRef, error instanceof Error ? error.message : String(error));
				}
			})();
		},
	});
}

/** What the runtime reports alongside a failed turn's message. */
export type ScriptedFailureDetail = {
	readonly code?: string;
	readonly outcome?: Record<string, string>;
	readonly omitStartedAt?: boolean;
};

type Operation = {
	readonly sessionId: string;
	state: "in_flight" | "terminal_ok" | "failed";
	text: string;
	error?: string;
	errorCode?: string;
	failureOutcome?: Record<string, string>;
	readonly startedAt: number;
	terminalAt?: number;
	/** Terminal stop facts for a `terminal_ok` turn that did not complete. */
	terminalOutcome?: Record<string, string>;
	/** A run that ended without writing its receipt (e.g. it yielded to awaited jobs). */
	receiptState?: "missing";
	readonly commandId?: string;
	readonly turnId?: string;
	omitStartedAtForOp?: boolean;
};

/** Same fencing as ManagedTailHandle: only frames correlated to the turn it was told about are delivered. */
export class ScriptedTailHandle implements TailHandle {
	readonly sessionId: string;
	readonly brokerGeneration: number;
	readonly ready = Promise.resolve();
	readonly #input: TailAttachInput;
	readonly #remove: () => void;
	/** Same contract as ManagedTailHandle: frames deliver in order, outside the caller's turn. */
	#flush: Promise<void> = Promise.resolve();
	#opRef: string | undefined;
	#correlation: TurnCorrelation = {};
	#authoritativeCorrelation = false;
	readonly #previousCommandIds = new Set<string>();
	readonly #previousTurnIds = new Set<string>();
	#running = false;
	#closed = false;
	#connectionLost = false;
	#connectionEpoch = 1;

	constructor(input: TailAttachInput, remove: () => void) {
		this.#input = input;
		this.#remove = remove;
		this.sessionId = input.sessionId;
		this.brokerGeneration = input.brokerGeneration;
	}

	get opRef(): string | undefined {
		return this.#opRef;
	}

	get running(): boolean {
		return this.#running;
	}

	get connectionEpoch(): number | undefined {
		return this.#closed || this.#connectionLost ? undefined : this.#connectionEpoch;
	}

	async control(
		_operation: string,
		_input: Record<string, unknown>,
		_options?: RelayRequestOptions,
	): Promise<RelayResponse> {
		throw new RelayClosedError(this.sessionId, "scripted relays carry no raw controls; use the port methods", false);
	}

	async query(_name: string, _input: Record<string, unknown>, _options?: RelayRequestOptions): Promise<RelayResponse> {
		throw new RelayClosedError(this.sessionId, "scripted relays carry no raw queries; use the port methods", false);
	}

	beginTurn(opRef: string, correlation: TurnCorrelation = {}): void {
		if (this.#closed) return;
		if (this.#opRef !== opRef) {
			if (this.#correlation.commandId) this.#previousCommandIds.add(this.#correlation.commandId);
			if (this.#correlation.turnId) this.#previousTurnIds.add(this.#correlation.turnId);
		}
		this.#opRef = opRef;
		this.#correlation = { ...correlation };
		this.#authoritativeCorrelation = correlation.commandId !== undefined || correlation.turnId !== undefined;
	}

	correlate(opRef: string, correlation: TurnCorrelation): void {
		if (this.#opRef !== opRef) return;
		if (correlation.commandId !== undefined || correlation.turnId !== undefined) this.#authoritativeCorrelation = true;
		this.#correlation = { ...this.#correlation, ...correlation };
	}

	setTurnRunning(running: boolean): void {
		this.#running = running;
	}

	setObserving(_observing: boolean): void {}

	emit(frame: TailFrame): void {
		if (this.#closed) return;
		frame = { ...frame, receiptOpRef: this.#opRef };
		const kind = frame.kind;
		if (kind === "agent_start" || kind === "agent_end" || kind === "agent_failed") {
			void this.#input.onObserverLifecycle?.(kind, frame.commandId !== undefined || frame.turnId !== undefined);
		}
		if (frame.commandId !== undefined || frame.turnId !== undefined) {
			if (this.#opRef === undefined) return;
			const known = this.#correlation;
			if (known.commandId === undefined && known.turnId === undefined) {
				if (
					(frame.commandId && this.#previousCommandIds.has(frame.commandId)) ||
					(frame.turnId && this.#previousTurnIds.has(frame.turnId))
				)
					return;
				this.#correlation = {
					...(frame.commandId ? { commandId: frame.commandId } : {}),
					...(frame.turnId ? { turnId: frame.turnId } : {}),
				};
			} else if (
				(known.commandId !== undefined && frame.commandId !== undefined && known.commandId !== frame.commandId) ||
				(known.turnId !== undefined && frame.turnId !== undefined && known.turnId !== frame.turnId) ||
				!(
					(known.commandId !== undefined && frame.commandId !== undefined) ||
					(known.turnId !== undefined && frame.turnId !== undefined)
				)
			)
				return;
			if (!this.#authoritativeCorrelation) frame = { ...frame, correlationProvisional: true };
		} else if (!frame.idle) return;
		if (!frame.idle) this.#input.onTurnActivity?.();
		this.#flush = this.#flush.then(async () => {
			if (this.#closed || frame.receiptOpRef !== this.#opRef) return;
			await this.#input.onFrame?.(frame);
		});
		this.#flush.catch(() => {});
	}

	stall(elapsedMs: number): void {
		if (!this.#closed)
			void this.#input.onStall?.({ sessionId: this.sessionId, brokerGeneration: this.brokerGeneration, elapsedMs });
	}

	async emitPermissionRequest(): Promise<void> {
		await this.#input.onReverseRequest?.({
			id: `permission-${crypto.randomUUID()}`,
			connectionId: "connection-scripted",
			capability: "permission",
			leaseId: "lease-scripted",
			payload: { method: "permission.request", payload: {} },
		});
	}

	/** Simulates the relay reconnecting on its own under a new connection epoch. */
	reconnect(): void {
		if (this.#closed) return;
		this.#connectionEpoch++;
		this.#connectionLost = false;
	}

	/** Simulates the stream disappearing between polls: no connection epoch, no lost/dead notice. */
	disconnect(): void {
		if (!this.#closed) this.#connectionLost = true;
	}

	/** Simulates the relay process dying under a running turn. */
	lose(): void {
		if (this.#closed) return;
		this.#connectionEpoch++;
		void this.#input.onRelayLost?.({
			sessionId: this.sessionId,
			brokerGeneration: this.brokerGeneration,
			opRef: this.#opRef,
		});
	}

	/** Capture a transport notification now, then admit its callback later. */
	captureDeathNotice(): () => void {
		const input = { sessionId: this.sessionId, brokerGeneration: this.brokerGeneration, opRef: this.#opRef };
		return () => {
			void this.#input.onRelayDead?.(input);
		};
	}

	/**
	 * Simulates the relay giving up (six immediate deaths): the handle closes and
	 * will not reopen. Fires even on an already-closed handle: production's
	 * give-up runs on the runner's own loop and can land after the actor let
	 * the handle go, which is exactly the late notice the actor must fence.
	 */
	die(): void {
		void this.close();
		void this.#input.onRelayDead?.({
			sessionId: this.sessionId,
			brokerGeneration: this.brokerGeneration,
			opRef: this.#opRef,
		});
	}

	async sendReverseResponse(_input: {
		id: string;
		connectionId: string;
		leaseId: string;
		result?: unknown;
		error?: { code: string; message: string };
	}): Promise<void> {
		if (this.#closed) throw new RelayClosedError(this.sessionId, "handle closed", false);
		// Scripted handles do not send reverse responses
	}

	async close(): Promise<void> {
		if (this.#closed) return;
		this.#closed = true;
		this.#remove();
		this.#input.onClosed?.();
	}
}

/**
 * A scripted `gjc sdk serve --stdio` host for BrokerSessionPort tests: answers
 * hello, routes each control/query request to `respond`, and records what the
 * gateway wrote. Push host-initiated frames with `host()`.
 */
export type ScriptedRelayRequest = {
	readonly type: "control_request" | "query_request";
	readonly operation: string;
	readonly input: Record<string, unknown>;
	readonly cursor?: string;
};
export type ScriptedRelayReply =
	| { readonly ok: true; readonly result?: unknown; readonly page?: Record<string, unknown> }
	| { readonly ok: false; readonly error: { readonly code: string; readonly message?: string } };

export function scriptedRelay(
	respond: (request: ScriptedRelayRequest) => ScriptedRelayReply | Promise<ScriptedRelayReply>,
) {
	const requests: ScriptedRelayRequest[] = [];
	const streams: ScriptedRelayStream[] = [];
	const spawn: TailStreamSpawner = (sessionId) => {
		const stream = new ScriptedRelayStream(sessionId, `connection:${streams.length + 1}`, async (frame) => {
			const request: ScriptedRelayRequest = {
				type: frame.type as ScriptedRelayRequest["type"],
				operation: String(frame.type === "control_request" ? frame.operation : frame.query),
				input: (frame.input as Record<string, unknown>) ?? {},
				...(typeof frame.cursor === "string" ? { cursor: frame.cursor } : {}),
			};
			requests.push(request);
			const reply = await respond(request);
			const responseType = frame.type === "control_request" ? "control_response" : "query_response";
			return { type: responseType, id: frame.id, ...reply };
		});
		streams.push(stream);
		return stream;
	};
	return { spawn, requests, streams };
}

export class ScriptedRelayStream implements SessionRelayStream {
	readonly lines: AsyncIterable<string>;
	readonly written: Record<string, unknown>[] = [];
	closed = false;
	#queue: Array<string | null> = [];
	#waiters: Array<(line: string | null) => void> = [];

	constructor(
		readonly sessionId: string,
		readonly connectionId: string,
		private readonly respond: (frame: Record<string, unknown>) => Promise<Record<string, unknown>>,
	) {
		const next = () =>
			new Promise<string | null>((resolve) => {
				const queued = this.#queue.shift();
				if (queued !== undefined) resolve(queued);
				else this.#waiters.push(resolve);
			});
		this.lines = {
			[Symbol.asyncIterator]: () => ({
				next: async () => {
					const line = await next();
					return line === null ? { done: true, value: undefined } : { done: false, value: line };
				},
			}),
		};
	}

	host(frame: Record<string, unknown>): void {
		const line = JSON.stringify(frame);
		const waiter = this.#waiters.shift();
		if (waiter) waiter(line);
		else this.#queue.push(line);
	}

	write(line: string): void {
		if (this.closed) throw new RelayStreamUnwrittenError("relay closed");
		const frame = JSON.parse(line) as Record<string, unknown>;
		this.written.push(frame);
		if (frame.type === "hello") {
			this.host({ type: "hello", protocolVersion: 3, connectionId: this.connectionId });
			return;
		}
		if (frame.type === "register_provider") {
			// Mock response to register_provider
			const leaseId = `lease-${frame.id}`;
			this.host({
				type: "register_provider_result",
				id: frame.id,
				leaseId,
				capability: frame.capability,
				leaseExpiresAt: new Date(Date.now() + 5000).toISOString(),
			});
			return;
		}
		if (frame.type === "provider_heartbeat") {
			// Silently accept heartbeats
			return;
		}
		if (frame.type === "lease_release") {
			// Silently accept lease releases
			return;
		}
		if (frame.type === "control_request" || frame.type === "query_request")
			void this.respond(frame).then((response) => this.host(response));
	}

	close(): void {
		if (this.closed) return;
		this.closed = true;
		const waiter = this.#waiters.shift();
		if (waiter) waiter(null);
		else this.#queue.push(null);
	}
}

/** The endpoint authority a fake broker indexes for `sessionId`, shaped like a gjc `session.list` row's. */
export function fakeCloseAuthority(sessionId: string): { endpointGeneration: number; endpointIncarnation: string } {
	return { endpointGeneration: 1, endpointIncarnation: createHash("sha256").update(sessionId).digest("hex") };
}

/**
 * Answers the port's close-authority lookup (`raw global --op session.list` with
 * `resolveSessionId`) for a fake CLI, or returns undefined for any other command.
 */
export function answerCloseAuthorityLookup(args: readonly string[]): CliResult | undefined {
	if (!args.includes("session.list")) return undefined;
	const { resolveSessionId } = JSON.parse(args[args.indexOf("--json-input") + 1] ?? "{}") as {
		resolveSessionId?: string;
	};
	const sessions = resolveSessionId ? [{ sessionId: resolveSessionId, ...fakeCloseAuthority(resolveSessionId) }] : [];
	return {
		exitCode: 0,
		stdout: JSON.stringify({ type: "broker_response", ok: true, result: { sessions } }),
		stderr: "",
	};
}
