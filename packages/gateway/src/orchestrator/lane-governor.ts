import { existsSync, lstatSync, readdirSync, readFileSync, realpathSync, renameSync, rmSync } from "node:fs";
import { basename, dirname, join, resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";
import type { LogLevel } from "@gajae-gateway/log";
import { type LaneCapacityDetail, ProtocolError } from "@gajae-gateway/protocol";
import { type LaneJobRecord, parseLaneJobRecord } from "@gajae-gateway/subsession";
import { DEFAULT_WORK_IDLE_RETIRE_MS, DEFAULT_WORK_MAX_LANES } from "../config";
import type { Store } from "../store";
import { runGit, stripGitNewline } from "./git-command";
import { sanitizeDiagnostic } from "./rebind";
import type { SessionPort } from "./session-port";
import { currentSweep, inSweep, SweepLimiter, sweepControl } from "./sweep-limiter";

export const WORK_LANE_PREFIX = "work/task/";

/** Lane-job states after which a bound session is dead weight and may be retired by the sweep. */
const TERMINAL_JOB_STATES = new Set(["done", "aborted"]);
/**
 * Attempt end states the gateway recorded WITHOUT broker proof that the
 * operation stopped: a reaped wait (`attempt_ended`), a crash-left attempt
 * (`terminal_uncertain`), and a local `failed` (any exception on the request
 * path, including a status/transport error after an accepted send). Retiring
 * such a lane needs runtime evidence; only `completed` is broker-proven.
 */
/**
 * How long a dead-session sweep probe may wait for a slot in the shared gjc
 * command pool: one reconcile period. Its 10s timeout starts once it has the slot.
 */
export const DEAD_SWEEP_PROBE_QUEUE_MS = 60_000;
/** Total time one retirement may spend fetching refs to prove lane commits saved. */
const DEFAULT_RETIRE_PROOF_TIMEOUT_MS = 15_000;
const UNPROVEN_END_STATES = new Set(["attempt_ended", "terminal_uncertain", "terminal_missing_receipt", "failed"]);

/**
 * Durable identity of one work lane job. The jobId is INJECTIVE: each
 * UTF-8 byte of the exact name becomes two hex digits, so distinct names
 * (Foo/foo, a.b/a_b) always map to distinct ids while staying within the
 * [a-z0-9-] jobId alphabet. 64-byte names cap at 128 hex chars + the prefix,
 * inside the schema's id length bound.
 */
export function laneJobIdentity(workName: string): { jobId: string; laneKey: string } {
	return { jobId: `lanejob-${Buffer.from(workName, "utf8").toString("hex")}`, laneKey: `work-${workName}` };
}

export function managedLaneBranchName(workName: string): string {
	return `work/${Buffer.from(workName, "utf8").toString("hex")}`;
}

export function managedLaneRepositoryPath(laneRoot: string, workName: string): string {
	return join(resolve(laneRoot), "repositories", Buffer.from(workName, "utf8").toString("hex"));
}

export function managedLaneWorktreePath(laneRoot: string, workName: string): string {
	const lanesDir = join(resolve(laneRoot), "lanes");
	// Follow a symlinked lanes directory so session bind cwd matches the host's
	// canonical path and worktree paths stay stable across calls (#975).
	const canonicalLanesDir = existsSync(lanesDir) ? canonicalPathIncludingMissing(lanesDir) : lanesDir;
	return join(canonicalLanesDir, Buffer.from(workName, "utf8").toString("hex"));
}

export function workSessionKey(name: string): string {
	return `${WORK_LANE_PREFIX}${name}`;
}

export interface ActiveLane {
	readonly name: string;
	readonly sessionKey: string;
	readonly sessionId: string;
	readonly lastActivityAt: string | null;
	readonly idleMs: number;
	/** Lane-job state; `unknown` when no job row exists, `corrupt` when the row cannot be parsed. */
	readonly state: string;
	/**
	 * True while the lane must not be retired: the durable job has an attempt
	 * without a recorded end, or the job record is corrupt and cannot prove
	 * there is none. Missing evidence is never "settled".
	 */
	readonly attemptOpen: boolean;
}

export type LaneRetireOutcome =
	| {
			readonly retired: true;
			readonly sessionKey: string;
			readonly sessionId: string;
			readonly closed: boolean;
			readonly forced?: boolean;
			/** Work left on disk because ignored files are present or cleanup failed after the session closed. */
			readonly worktreeKept?: string;
	  }
	| { readonly retired: false; readonly sessionKey: string; readonly reason: string };

export type SweepReason = "idle" | "job_done" | "job_aborted";

/** What a sweep observed when it nominated a lane; re-proven under the lane lock. */
export interface SweepNomination {
	readonly sessionId: string;
	readonly reason: SweepReason;
	/** The sweep's clock; the locked recheck evaluates fresh state at this time or later. */
	readonly now: number;
}

export type LaneForceRetireReason = "session_dead" | "session_disowned" | "operator_retired" | "operator_abandoned";
type ForceRetireSettlement = (name: string, opRef: string, reason: LaneForceRetireReason, endedAt: string) => boolean;

export interface LaneGovernorOptions {
	readonly database: Store;
	readonly sessionPort: SessionPort;
	/** Configured lane root used to prove managed repository ownership before deletion. */
	readonly laneRoot?: string;
	readonly maxLanes?: number;
	readonly idleRetireMs?: number;
	readonly now?: () => number;
	readonly log?: (line: string, level?: LogLevel) => void;
	/** Overall deadline for the origin fetch proofs one retirement runs. */
	readonly retireProofTimeoutMs?: number;
	/** Process-wide sweep read bound shared with the other sweep drivers; a private one when omitted. */
	readonly sweep?: SweepLimiter;
}

/**
 * Gateway-owned admission and retirement for asynchronous work lanes.
 *
 * Every lane is a bound `work/task/<name>` origin hosted by the private broker,
 * so the gateway can count, cap, and close them. Retirement is `session.close`
 * plus an epoch bump: the saved session stays in the broker index (deleting it
 * would trip gjc's global cleanup fence) while the next start/run for that
 * name creates a fresh session instead of resuming a stale one.
 */
export class LaneGovernor {
	readonly #database: Store;
	readonly #port: SessionPort;
	readonly #sweep: SweepLimiter;
	readonly #laneRoot: string | undefined;
	readonly maxLanes: number;
	readonly idleRetireMs: number;
	readonly #now: () => number;
	readonly #log: (line: string, level?: LogLevel) => void;
	readonly #retireProofTimeoutMs: number;
	#recoveryGate?: () => Promise<void>;
	#capacityReleased?: () => void;
	#forceRetireSettlement?: ForceRetireSettlement;
	#stopped = false;
	readonly #mutations = new Set<Promise<LaneRetireOutcome>>();

	constructor(options: LaneGovernorOptions) {
		this.#database = options.database;
		this.#port = options.sessionPort;
		this.#sweep = options.sweep ?? new SweepLimiter();
		this.#laneRoot = options.laneRoot === undefined ? undefined : resolve(options.laneRoot);
		this.maxLanes = positiveInteger(options.maxLanes, DEFAULT_WORK_MAX_LANES, "maxLanes");
		this.idleRetireMs = positiveInteger(options.idleRetireMs, DEFAULT_WORK_IDLE_RETIRE_MS, "idleRetireMs");
		this.#now = options.now ?? (() => Date.now());
		this.#log = options.log ?? ((line, level) => console[level ?? "info"](line));
		this.#retireProofTimeoutMs = positiveInteger(
			options.retireProofTimeoutMs,
			DEFAULT_RETIRE_PROOF_TIMEOUT_MS,
			"retireProofTimeoutMs",
		);
	}

	/** Installed by the sole attempt owner; recovery registration precedes retirement. */
	setCapacityReleased(notify: () => void): void {
		this.#capacityReleased = notify;
	}

	/** Installed by the sole attempt owner; recovery registration precedes retirement. */
	setRecoveryGate(gate: () => Promise<void>): void {
		this.#recoveryGate = gate;
		this.#stopped = false;
	}

	/** Installed by the attempt owner so forced retirement settles history and runtime atomically. */
	setForceRetireSettlement(settle: ForceRetireSettlement): void {
		this.#forceRetireSettlement = settle;
	}

	async stop(): Promise<void> {
		this.#stopped = true;
		await Promise.allSettled([...this.#mutations]);
	}

	activeLanes(now = this.#now()): ActiveLane[] {
		return this.#database.bindings.workLaneRows().map((row) => {
			const name = row.origin_key.slice(WORK_LANE_PREFIX.length);
			const job = this.#job(name);
			const activityMs = row.last_activity_at ? Date.parse(row.last_activity_at) : Number.NaN;
			return {
				name,
				sessionKey: row.origin_key,
				sessionId: row.gjc_session_id,
				lastActivityAt: row.last_activity_at,
				idleMs: Number.isFinite(activityMs) ? Math.max(0, now - activityMs) : Number.POSITIVE_INFINITY,
				state: job === "corrupt" ? "corrupt" : (job?.state ?? "unknown"),
				attemptOpen: job === "corrupt" || (job?.attempts.some((attempt) => attempt.endedAt === undefined) ?? false),
			};
		});
	}

	/**
	 * A name that already owns a bound lane is always admitted (it resumes its
	 * own session). A new name past the cap is refused with the idlest lanes as
	 * retirement candidates, so the caller frees a slot deliberately.
	 * Quarantined lanes do not count against maxLanes.
	 */
	assertAdmission(name: string): void {
		const { jobId } = laneJobIdentity(name);
		if (this.#database.bindings.isQuarantined("work", jobId))
			throw new ProtocolError("verb_failed", "work lane belongs to a quarantined broker authority", {
				reasonCode: "broker_authority_quarantined",
				jobId,
				name,
			});
		const allLanes = this.activeLanes();
		// Filter out quarantined lanes from capacity count
		const lanes = allLanes.filter(
			(lane) => !this.#database.bindings.isQuarantined("work", laneJobIdentity(lane.name).jobId),
		);
		if (lanes.some((lane) => lane.name === name)) return;
		if (lanes.length < this.maxLanes) return;
		const detail: LaneCapacityDetail = {
			maxLanes: this.maxLanes,
			active: lanes.length,
			candidates: [...lanes]
				.sort((left, right) => right.idleMs - left.idleMs)
				.map((lane) => ({
					name: lane.name,
					idleMs: Number.isFinite(lane.idleMs) ? lane.idleMs : -1,
					state: lane.state,
				})),
		};
		throw new ProtocolError(
			"lane_capacity",
			`work lanes are at capacity (${lanes.length}/${this.maxLanes}); retire one with work.retire before starting ${name}`,
			detail,
		);
	}

	/**
	 * Serialized with the lane's short mutation lock, never its response wait.
	 * The binding identity observed
	 * by the caller (sweep snapshot, operator view) is re-proven under the lock:
	 * a lane that was reused or rebound meanwhile is left alone.
	 *
	 * `expected` carries the nominating snapshot: the session id it selected and
	 * the predicate it selected on. Both are re-proven under the lock; a lane
	 * reused on the same session (no longer idle, job no longer terminal) or
	 * rebound to a new one is left alone.
	 */
	retire(name: string, reason: string, expected?: SweepNomination): Promise<LaneRetireOutcome> {
		if (this.#database.bindings.isQuarantined("work", laneJobIdentity(name).jobId))
			return Promise.resolve({
				retired: false,
				sessionKey: workSessionKey(name),
				reason: "broker_authority_quarantined",
			});
		if (this.#stopped)
			return Promise.resolve({ retired: false, sessionKey: workSessionKey(name), reason: "gateway is stopping" });
		const task = (async () => {
			await this.#recoveryGate?.();
			if (this.#stopped)
				return { retired: false as const, sessionKey: workSessionKey(name), reason: "gateway is stopping" };
			return this.#retire(name, reason, expected);
		})();
		this.#mutations.add(task);
		void task.then(
			() => this.#mutations.delete(task),
			() => this.#mutations.delete(task),
		);
		return task;
	}

	#retire(name: string, reason: string, expected?: SweepNomination): Promise<LaneRetireOutcome> {
		const sessionKey = workSessionKey(name);
		if (this.#database.bindings.isQuarantined("work", laneJobIdentity(name).jobId))
			return Promise.resolve({ retired: false, sessionKey, reason: "broker_authority_quarantined" });
		// Refuse an unsettled lane now rather than queuing retirement behind its
		// turn; the same check repeats under the lock because a run may start
		// before we acquire it.
		const preflight = this.activeLanes().find((candidate) => candidate.name === name);
		if (preflight?.attemptOpen) return Promise.resolve(unsettled(sessionKey, preflight));
		return this.#port.runExclusive(sessionKey, async () => {
			if (this.#database.bindings.isQuarantined("work", laneJobIdentity(name).jobId))
				return { retired: false, sessionKey, reason: "broker_authority_quarantined" };
			if (this.#stopped) return { retired: false, sessionKey, reason: "gateway is stopping" };
			const lane = this.activeLanes(expected ? Math.max(expected.now, this.#now()) : undefined).find(
				(candidate) => candidate.name === name,
			);
			if (!lane) return { retired: false, sessionKey, reason: "no bound lane for that name" };
			if (expected && lane.sessionId !== expected.sessionId)
				return { retired: false, sessionKey, reason: `lane was rebound to ${lane.sessionId} since it was selected` };
			if (lane.attemptOpen) return unsettled(sessionKey, lane);
			if (expected && this.#sweepReason(lane) !== expected.reason)
				return { retired: false, sessionKey, reason: `lane no longer qualifies for ${expected.reason} retirement` };
			const job = this.#job(name);
			const record = job === "corrupt" ? undefined : job;
			// Try job record repo first, then owned binding repo, then process.cwd() fallback.
			// In broker mode: if there's no job record and no owned binding, the lane is an orphan.
			// In singleton mode: process.cwd() is safe (no broker enforcing repo matching).
			let repo = record?.lane.worktreePath;
			if (!repo) {
				repo = this.#database.bindings.workLaneRepoBySessionId(lane.sessionId);
			}
			if (!repo) {
				// No job record and no owned binding repo.
				// Check if we're in broker mode: if so, this is an orphan.
				// If not, fall back to process.cwd() (safe in singleton mode).
				if (this.#database.bindings.isBrokerMode()) {
					// Broker mode: cannot close safely without knowing the repo.
					this.#log(`lane_retire_failed name=${name} session=${lane.sessionId} reason=orphan_no_repo_found`);
					return { retired: false, sessionKey, reason: "orphan lane: no job record and no owned binding repo" };
				}
				// Singleton mode: safe to use process.cwd().
				repo = process.cwd();
			}
			// The ledger's last attempt ended, but only the broker knows whether
			// its operation actually reached a terminal state: a timed-out wait
			// or a crash-left attempt may still be running.
			// A sweep-nominated retirement probes the broker as sweep reads; an operator's does not.
			const probe = <T>(read: () => Promise<T>): Promise<T> => (expected ? this.#sweep.run(read) : read());
			const runtime = await probe(() => this.#runtimeSettled(record, lane.sessionId, repo));
			if (!runtime.settled) return { retired: false, sessionKey, reason: runtime.reason };
			// Only a non-forced operator retirement (no sweep nomination) deletes the
			// runtime-created worktree and branch. Unattended sweep/force retirement keeps
			// the durable lane path and its unpushed commits resumable.
			const repositoryPath = record?.lane.repositoryPath ?? record?.lane.repository;
			let cleanup: LaneWorktreeCleanup | undefined;
			let keptWorktreeReason: string | undefined;
			if (!expected && record?.lane.worktreePath && repositoryPath) {
				const removeRepository = record.lane.repositoryPath !== undefined;
				cleanup = {
					worktreePath: record.lane.worktreePath,
					repository: repositoryPath,
					removeRepository,
					branches: laneBranches(name, record),
					survivors: [],
					proofDeadlineAt: Date.now() + this.#retireProofTimeoutMs,
				};
				// Plain retire never deletes ignored files other than gjc runtime state: when
				// any other ignored file is present, retire normally and keep the worktree,
				// branch and repository. Decide before the close so no refusal or late discovery
				// can leave a closed-session binding.
				const ignored = await ignoredCheckoutFiles(cleanup.worktreePath);
				if (ignored) {
					keptWorktreeReason = ignoredKeptReason(cleanup, ignored);
					cleanup = undefined;
				}
			}
			if (cleanup) {
				const removable = cleanup;
				let survivors: readonly ProofSource[] = [];
				if (removable.removeRepository) {
					try {
						assertManagedRepositoryPath(this.#laneRoot, name, removable.repository);
					} catch (error) {
						const detail = sanitizeDiagnostic(diagnostic(error));
						this.#log(`lane_worktree_cleanup_failed name=${name} session=${lane.sessionId} reason=${detail}`, "error");
						return { retired: false, sessionKey, reason: `worktree cleanup failed: ${detail}` };
					}
					survivors = await survivorSources(removable.repository, record?.lane.repository);
				}
				cleanup = { ...removable, survivors };
				// Every check that can refuse runs before the session closes, so a refusal keeps
				// the lane bound to its open session rather than stranding it on a closed one.
				const refusal = await preRetireWorktreeCheck(cleanup);
				if (refusal) {
					this.#log(`lane_retire_refused name=${name} session=${lane.sessionId} reason=${sanitizeDiagnostic(refusal)}`);
					return { retired: false, sessionKey, reason: refusal };
				}
			}
			let closed = false;
			try {
				await this.#port.close({ sessionId: lane.sessionId, repo });
				closed = true;
			} catch (error) {
				// An unconfirmed close must not release the slot: a worker that is
				// still alive would then be uncounted, which is the exact failure
				// this governor exists to prevent. Only broker liveness proving the
				// session gone lets the binding clear.
				const detail = sanitizeDiagnostic(diagnostic(error));
				const liveness = await probe(() => this.#safeLiveness(lane.sessionId, repo));
				if (liveness.live !== false && !liveness.disowned) {
					this.#log(
						`lane_close_failed name=${name} session=${lane.sessionId} detail=${detail} action=retained`,
						"error",
					);
					return {
						retired: false,
						sessionKey,
						reason: `session.close failed and the session is not proven gone: ${detail}`,
					};
				}
				this.#log(
					`lane_close_failed name=${name} session=${lane.sessionId} detail=${detail} action=session_gone`,
					"error",
				);
			}
			// A settled attempt can still own an open checks cycle. Left open, the checks
			// poller keeps re-steering red checks into a fresh session after retirement.
			// Settle it only once the session is closed or proven gone: a retained lane
			// must keep its checks monitoring.
			const lastAttempt = record?.attempts.at(-1);
			if (record?.state === "awaiting_checks" && lastAttempt) {
				const endedAt = new Date(this.#now()).toISOString();
				if (!this.#forceRetireSettlement?.(name, lastAttempt.opRef, "operator_retired", endedAt)) {
					const detail = "awaiting_checks cycle could not be settled";
					this.#log(`lane_retire_failed name=${name} opRef=${lastAttempt.opRef} reason=${detail}`);
					return { retired: false, sessionKey, reason: detail };
				}
			}
			// Anything cleanup refuses or fails to finish after the close (a commit racing the
			// removal) keeps the work on disk while the retirement completes, so no binding is
			// left pointing at a closed session.
			let worktreeKept = keptWorktreeReason;
			if (cleanup) {
				try {
					await this.#cleanupWorktree(name, lane.sessionId, cleanup);
				} catch (error) {
					const detail = sanitizeDiagnostic(error instanceof Error ? error.message : String(error));
					worktreeKept = `worktree cleanup failed: ${detail}`;
					this.#log(`lane_worktree_cleanup_kept name=${name} session=${lane.sessionId} reason=${detail}`, "error");
				}
			}

			this.#database.transaction((tx) => this.#database.bindings.rotateEpoch(tx, sessionKey));
			this.#capacityReleased?.();
			this.#log(`lane_retired name=${name} session=${lane.sessionId} reason=${reason} closed=${closed}`, "info");
			return {
				retired: true,
				sessionKey,
				sessionId: lane.sessionId,
				closed,
				...(worktreeKept === undefined ? {} : { worktreeKept }),
			};
		});
	}

	/**
	 * Retires lanes whose job is terminal or that have been quiet past the idle
	 * ceiling. The snapshot only nominates; `retire` re-proves the binding
	 * identity and eligibility under the lane lock before closing anything.
	 * Per-lane errors are caught and logged; one lane's failure does not abort the sweep.
	 * Dead/disowned lane reconciliation is handled separately via retireAllDead().
	 */
	async sweep(now = this.#now()): Promise<number> {
		if (this.#stopped) return 0;
		let retired = 0;
		for (const lane of this.activeLanes(now)) {
			const reason = this.#sweepReason(lane);
			if (!reason) continue;
			try {
				const outcome = await this.retire(lane.name, reason, { sessionId: lane.sessionId, reason, now });
				if (outcome.retired) retired++;
			} catch (error) {
				const detail = sanitizeDiagnostic(diagnostic(error));
				this.#log(`lane_retire_failed name=${lane.name} session=${lane.sessionId} reason=${detail}`);
			}
		}
		return retired;
	}

	/**
	 * Force-retire a lane whose session is provably dead or disowned by the broker.
	 * Unlike normal retire, this skips attempt-state checks and requires liveness
	 * proof that the session is gone. If successful, closes as host_lost and rebinds
	 * the epoch with reason operator_force. For the dead-session sweep (`deadSweep`)
	 * each proof gets the sweep's queue budget and the proof taken under the lock
	 * must say dead or disowned, so the sweep never takes the operator-abandonment path.
	 */
	forceRetire(name: string, deadSweep = false): Promise<LaneRetireOutcome> {
		const sweep = currentSweep();
		if (sweep) return sweepControl(() => this.#forceRetireOutsideSweep(name, deadSweep, sweep));
		return this.#forceRetireOutsideSweep(name, deadSweep);
	}

	#forceRetireOutsideSweep(name: string, deadSweep: boolean, sweep?: SweepLimiter): Promise<LaneRetireOutcome> {
		if (this.#database.bindings.isQuarantined("work", laneJobIdentity(name).jobId))
			return Promise.resolve({
				retired: false,
				sessionKey: workSessionKey(name),
				reason: "broker_authority_quarantined",
			});
		if (this.#stopped)
			return Promise.resolve({ retired: false, sessionKey: workSessionKey(name), reason: "gateway is stopping" });
		const task = (async () => {
			try {
				await this.#recoveryGate?.();
				if (this.#stopped)
					return { retired: false as const, sessionKey: workSessionKey(name), reason: "gateway is stopping" };
				return await this.#forceRetire(name, deadSweep, sweep);
			} catch (error) {
				const detail = sanitizeDiagnostic(diagnostic(error));
				this.#log(`lane_force_retire_failed name=${name} reason=${detail}`);
				return { retired: false as const, sessionKey: workSessionKey(name), reason: detail };
			}
		})();
		this.#mutations.add(task);
		void task.then(
			() => this.#mutations.delete(task),
			() => this.#mutations.delete(task),
		);
		return task;
	}

	#forceRetire(name: string, deadSweep: boolean, sweep?: SweepLimiter): Promise<LaneRetireOutcome> {
		const sessionKey = workSessionKey(name);
		if (this.#database.bindings.isQuarantined("work", laneJobIdentity(name).jobId))
			return Promise.resolve({ retired: false, sessionKey, reason: "broker_authority_quarantined" });
		// Unlike normal retire, we check the lane exists but do NOT check if an attempt is open.
		// We will only close if liveness proves the session is dead/disowned.
		const preflight = this.activeLanes().find((candidate) => candidate.name === name);
		if (!preflight) return Promise.resolve({ retired: false, sessionKey, reason: "no bound lane for that name" });
		return this.#port.runExclusive(sessionKey, () =>
			sweep
				? sweep.run(() => this.#forceRetireLocked(name, sessionKey, deadSweep))
				: this.#forceRetireLocked(name, sessionKey, deadSweep),
		);
	}

	async #forceRetireLocked(name: string, sessionKey: string, deadSweep: boolean): Promise<LaneRetireOutcome> {
		const probeQueueMs = deadSweep ? DEAD_SWEEP_PROBE_QUEUE_MS : undefined;
		if (this.#database.bindings.isQuarantined("work", laneJobIdentity(name).jobId))
			return { retired: false, sessionKey, reason: "broker_authority_quarantined" };
		if (this.#stopped) return { retired: false, sessionKey, reason: "gateway is stopping" };
		const lane = this.activeLanes().find((candidate) => candidate.name === name);
		if (!lane) return { retired: false, sessionKey, reason: "no bound lane for that name" };
		const job = this.#job(name);
		const record = job === "corrupt" ? undefined : job;
		let repo = record?.lane.worktreePath;
		if (!repo) {
			repo = this.#database.bindings.workLaneRepoBySessionId(lane.sessionId);
		}
		if (!repo) {
			if (this.#database.bindings.isBrokerMode()) {
				this.#log(`lane_retire_failed name=${name} session=${lane.sessionId} reason=orphan_no_repo_found`);
				return { retired: false, sessionKey, reason: "orphan lane: no job record and no owned binding repo" };
			}
			repo = process.cwd();
		}
		// For force retire, we must have broker liveness proof that the session is dead or disowned,
		// OR the session must be live but idle with an open attempt (operator abandonment).
		const liveness = await this.#safeLiveness(lane.sessionId, repo, probeQueueMs);
		if (deadSweep && liveness.live !== false && !liveness.disowned)
			return { retired: false, sessionKey, reason: "session is not proven dead or disowned" };
		const isIdleEnough = lane.idleMs >= this.idleRetireMs;
		const isOpenAttempt = lane.attemptOpen;

		// For abandonment, we need broker evidence:
		// 1. Session activity state is idle
		// 2. Op status from broker is unknown with receiptState unknown (not in_flight, not accepted)
		// 3. No background jobs (async tasks, bash) still running in the session host
		const lastAttempt = record?.attempts.at(-1);
		let canRetireAsAbandonment = false;
		let brokerActivityIdle = false;
		let opStatusUnknown = false;
		let runningJobsEmpty = true;
		if (liveness.live === true && !liveness.disowned && isIdleEnough && isOpenAttempt && lastAttempt) {
			// Check broker activity state
			try {
				const brokerSession = await this.#port.inspect({ sessionId: lane.sessionId, repo });
				if (brokerSession) {
					brokerActivityIdle = brokerSession.activityState === "idle";
				}
			} catch (error) {
				const detail = sanitizeDiagnostic(diagnostic(error));
				this.#log(`lane_broker_inspect_failed name=${name} session=${lane.sessionId} reason=${detail}`);
				// Conservative: cannot confirm idle, refuse abandonment
				brokerActivityIdle = false;
			}

			// Check op status from broker
			try {
				const status = await this.#port.status({
					sessionId: lane.sessionId,
					repo,
					opRef: lastAttempt.opRef,
				});
				const promptStatus = status.status.status;
				const receiptState = status.status.receiptState;
				// Unknown status with unknown receipt = safe to abandon
				opStatusUnknown = promptStatus === "unknown" && (receiptState === undefined || receiptState === "unknown");
			} catch (error) {
				const detail = sanitizeDiagnostic(diagnostic(error));
				this.#log(`lane_status_check_failed name=${name} opRef=${lastAttempt.opRef} reason=${detail}`);
				// Conservative: cannot confirm status unknown, refuse abandonment
				opStatusUnknown = false;
			}

			// Check for running background jobs (async tasks, bash) that would be terminated by close
			if (brokerActivityIdle && opStatusUnknown && this.#port.runningJobs) {
				try {
					const jobs = await this.#port.runningJobs({ sessionId: lane.sessionId, repo });
					runningJobsEmpty = jobs.length === 0;
					if (!runningJobsEmpty) {
						this.#log(
							`lane_abandonment_refused name=${name} session=${lane.sessionId} reason=running_jobs count=${jobs.length}`,
						);
					}
				} catch (error) {
					const detail = sanitizeDiagnostic(diagnostic(error));
					this.#log(`lane_running_jobs_check_failed name=${name} session=${lane.sessionId} reason=${detail}`);
					// Conservative: cannot confirm jobs are empty, refuse abandonment
					runningJobsEmpty = false;
				}
			}

			// Allow abandonment only if all broker conditions and job status are met
			canRetireAsAbandonment = brokerActivityIdle && opStatusUnknown && runningJobsEmpty;
		}

		// Allow retiring if:
		// 1. Session is dead/disowned (normal case), OR
		// 2. Session is live but idle with broker confirmation (operator abandonment), OR
		// 3. Session is live but idle with an attempt already settled as operator_abandoned (may be retrying close after transient failure)
		//    But only if there are no running jobs to protect independent background work.
		const sessionIsDeadOrDisowned = liveness.live === false || liveness.disowned;
		// For retry-after-transient-close-failure, only allow if the attempt was settled as operator_abandoned,
		// not for other end reasons like session_dead or session_disowned from a reaped wait or other failure.
		// Do not require isIdleEnough for retry: settlement's activity update has made the lane appear newly active.
		// Instead, revalidate current liveness and running jobs; the abandonment intent is persisted in the terminal reason.
		let isAlreadySettledAbandon = false;
		let retryRunningJobsEmpty = true;
		if (lastAttempt && lastAttempt.endedAt && liveness.live === true && !liveness.disowned) {
			// Check if the attempt was settled with operator_abandoned reason
			const runtime = this.#database.work.workAttemptGet(lastAttempt.opRef);
			if (runtime && runtime.terminal?.reasonCode === "operator_abandoned") {
				// Before allowing retry, verify no new running jobs have started since settlement
				if (this.#port.runningJobs) {
					try {
						const jobs = await this.#port.runningJobs({ sessionId: lane.sessionId, repo });
						retryRunningJobsEmpty = jobs.length === 0;
						if (!retryRunningJobsEmpty) {
							this.#log(
								`lane_retry_abandon_refused name=${name} session=${lane.sessionId} reason=running_jobs count=${jobs.length}`,
							);
						}
					} catch (error) {
						const detail = sanitizeDiagnostic(diagnostic(error));
						this.#log(`lane_retry_running_jobs_check_failed name=${name} session=${lane.sessionId} reason=${detail}`);
						// Conservative: cannot confirm jobs are empty, refuse retry
						retryRunningJobsEmpty = false;
					}
				}
				isAlreadySettledAbandon = retryRunningJobsEmpty;
			}
		}

		if (!sessionIsDeadOrDisowned && !canRetireAsAbandonment && !isAlreadySettledAbandon) {
			this.#log(`lane_force_retire_rejected name=${name} session=${lane.sessionId} reason=session_still_live`);
			return {
				retired: false,
				sessionKey,
				reason: "session is still live; cannot force retire",
			};
		}

		// Session is confirmed dead, disowned, or idle+open (operator abandonment).
		// The attempt owner closes the history and runtime row together before we retire the binding.
		// A completed attempt may also own an unresolved checks cycle that must end
		// when its lane is force-retired.
		if (lastAttempt && (!lastAttempt.endedAt || record?.state === "awaiting_checks")) {
			let settleReason: LaneForceRetireReason;
			if (canRetireAsAbandonment) {
				// Operator force-retired an idle open attempt (broker status unknown)
				settleReason = "operator_abandoned";
			} else if (liveness.disowned) {
				settleReason = "session_disowned";
			} else {
				settleReason = "session_dead";
			}
			const endedAt = new Date(this.#now()).toISOString();
			if (!this.#forceRetireSettlement?.(name, lastAttempt.opRef, settleReason, endedAt)) {
				const detail = "work attempt could not be settled";
				this.#log(`lane_force_retire_failed name=${name} opRef=${lastAttempt.opRef} reason=${detail}`);
				return { retired: false, sessionKey, reason: detail };
			}
		}
		// Forced retirement is unattended; preserve the durable worktree and
		// branch so its commits and the stored worktree path remain resumable.
		// Close the session and rebind the epoch.
		let closed = false;
		try {
			await sweepControl(async () => await this.#port.close({ sessionId: lane.sessionId, repo }));
			closed = true;
		} catch (error) {
			const detail = sanitizeDiagnostic(diagnostic(error));
			this.#log(`lane_close_failed name=${name} session=${lane.sessionId} detail=${detail} action=force_close`);
			// On close failure, do a fresh liveness check before proceeding with rotateEpoch.
			// Only proceed if we can confirm the host is dead/disowned; otherwise preserve the binding.
			const closeFailureLiveness = await this.#safeLiveness(lane.sessionId, repo, probeQueueMs);
			if (closeFailureLiveness.live !== false && !closeFailureLiveness.disowned) {
				// Host may still be live or liveness is unknown; must not rotate epoch without confirmation it is dead/disowned.
				return { retired: false, sessionKey, reason: `session close failed: ${detail}` };
			}
			// For dead/disowned sessions confirmed by fresh liveness check, proceed with rotation.
		}
		this.#database.transaction((tx) => this.#database.bindings.rotateEpoch(tx, sessionKey));
		this.#capacityReleased?.();
		const logReason = canRetireAsAbandonment ? "operator_abandoned" : "operator_force";
		this.#log(`lane_retired name=${name} session=${lane.sessionId} reason=${logReason} closed=${closed}`);
		return { retired: true, sessionKey, sessionId: lane.sessionId, closed, forced: true };
	}

	/**
	 * Retire all lanes whose sessions are provably dead or disowned.
	 * Returns count and names of lanes successfully retired.
	 */
	async retireAllDead(now = this.#now()): Promise<{ count: number; names: string[] }> {
		if (this.#stopped) return { count: 0, names: [] };
		const retired: string[] = [];
		for (const lane of this.activeLanes(now)) {
			if (this.#database.bindings.isQuarantined("work", laneJobIdentity(lane.name).jobId)) continue;
			const job = this.#job(lane.name);
			const record = job === "corrupt" ? undefined : job;
			let repo = record?.lane.worktreePath;
			if (!repo) {
				repo = this.#database.bindings.workLaneRepoBySessionId(lane.sessionId);
			}
			if (!repo) {
				if (this.#database.bindings.isBrokerMode()) {
					continue; // Skip orphan lanes
				}
				repo = process.cwd();
			}
			const liveness = await this.#safeLiveness(lane.sessionId, repo, DEAD_SWEEP_PROBE_QUEUE_MS);
			if (liveness.live !== false && !liveness.disowned) continue; // Session is still live
			try {
				const outcome = await this.forceRetire(lane.name, true);
				if (outcome.retired) retired.push(lane.name);
			} catch (error) {
				const detail = sanitizeDiagnostic(diagnostic(error));
				this.#log(`lane_retire_failed name=${lane.name} session=${lane.sessionId} reason=${detail}`);
			}
		}
		return { count: retired.length, names: retired };
	}

	/** The sweep predicate, evaluated on a fresh lane view; undefined when the lane must stay. */
	#sweepReason(lane: ActiveLane): SweepReason | undefined {
		if (lane.attemptOpen) return undefined;
		if (TERMINAL_JOB_STATES.has(lane.state)) return `job_${lane.state}` as SweepReason;
		return lane.idleMs >= this.idleRetireMs ? "idle" : undefined;
	}

	/**
	 * Runtime terminality for the ledger's last attempt. `endedAt` is the
	 * gateway's observation, not the broker's: `attempt_ended` (reaped wait)
	 * and `terminal_uncertain` (crash-left) attempts may still be running. They
	 * are settled only when `status` reports a terminal op, or reports an
	 * unknown op on a session the broker says is dead (nothing can be running).
	 * Status errors (e.g. session_unavailable) are also treated as proof the
	 * session is gone: consult liveness and settle if dead/disowned.
	 */
	async #runtimeSettled(
		job: LaneJobRecord | undefined,
		sessionId: string,
		repo: string,
	): Promise<{ readonly settled: true } | { readonly settled: false; readonly reason: string }> {
		const last = job?.attempts.at(-1);
		if (!last || last.sessionId !== sessionId || !UNPROVEN_END_STATES.has(last.endState ?? ""))
			return { settled: true };
		let status: string;
		let statusError: string | undefined;
		try {
			status = (await this.#port.status({ sessionId, repo, opRef: last.opRef })).status.status;
		} catch (error) {
			// Status unavailable (e.g., session_unavailable) means the broker says
			// the session is gone. Treat it the same as unknown: check liveness.
			statusError = sanitizeDiagnostic(diagnostic(error));
			status = "unknown";
		}
		if (status === "terminal_ok" || status === "failed") return { settled: true };
		if (status === "unknown") {
			const liveness = await this.#liveness(sessionId, repo);
			if (liveness.live === false || liveness.disowned) return { settled: true };
		}
		const detail = statusError ? `status error: ${statusError}` : status;
		return {
			settled: false,
			reason: `attempt ${last.opRef} ended ${last.endState} in the ledger but the broker reports ${detail}`,
		};
	}

	async #liveness(
		sessionId: string,
		repo: string,
		queueTimeoutMs?: number,
	): Promise<{ live: boolean | undefined; disowned: boolean }> {
		if (!this.#port.liveness) return { live: undefined, disowned: false };
		return await this.#port.liveness({ sessionId, repo, queueTimeoutMs });
	}

	/**
	 * Safe liveness probe: catches errors and logs them instead of throwing.
	 * Errors are conservative: assume session is still alive (live: undefined).
	 */
	async #safeLiveness(
		sessionId: string,
		repo: string,
		queueTimeoutMs?: number,
	): Promise<{ live: boolean | undefined; disowned: boolean }> {
		try {
			return await this.#liveness(sessionId, repo, queueTimeoutMs);
		} catch (error) {
			const detail = sanitizeDiagnostic(diagnostic(error));
			this.#log(`liveness_probe_failed session=${sessionId} repo=${repo} reason=${detail}`);
			// Conservative: assume session still alive if we can't probe.
			return { live: undefined, disowned: false };
		}
	}

	/** Cleans up a runtime-created worktree and its branch. Throws when a check refuses or git fails. */
	async #cleanupWorktree(name: string, sessionId: string, cleanup: LaneWorktreeCleanup): Promise<void> {
		const { worktreePath, repository, removeRepository } = cleanup;
		if (removeRepository) assertManagedRepositoryPath(this.#laneRoot, name, repository);

		// A previous cleanup can have removed the managed bare repository before
		// the binding epoch was rotated. Treat that state as already cleaned up.
		if (!existsSync(repository)) {
			if (existsSync(worktreePath)) {
				throw new Error(`${removeRepository ? "managed " : ""}repository is missing while the worktree still exists`);
			}
			return;
		}
		// Re-prove the worktree holds nothing unkept right before deleting it.
		const refusal = await preRetireWorktreeCheck(cleanup);
		if (refusal) throw new Error(refusal);

		const pruneIfUnregistered = async (stderr: string): Promise<void> => {
			// External deletion leaves a stale administrative worktree record. Prune
			// only after confirming the path is absent, then verify it is unregistered.
			const pruneResult = await runGit(["worktree", "prune"], { cwd: repository });
			if (pruneResult.exitCode !== 0) {
				const pruneError = pruneResult.stderr.trim() || "unknown error";
				throw new Error(`git worktree prune failed: ${pruneError}`);
			}
			const listResult = await runGit(["worktree", "list", "--porcelain"], { cwd: repository });
			if (listResult.exitCode !== 0) {
				const listError = listResult.stderr.trim() || "unknown error";
				throw new Error(`git worktree list failed: ${listError}`);
			}
			const canonicalWorktreePath = canonicalPathIncludingMissing(worktreePath);
			const stillRegistered = listResult.stdout.split(/\r?\n/).some((line) => {
				if (!line.startsWith("worktree ")) return false;
				try {
					return canonicalPathIncludingMissing(line.slice("worktree ".length)) === canonicalWorktreePath;
				} catch {
					// If a listed path cannot be canonicalized, do not delete the repository.
					return true;
				}
			});
			if (stillRegistered) throw new Error(`worktree remains registered after pruning: ${stderr}`);
		};

		let adminDir: string | undefined;
		let quarantinedWorktree: string | undefined;
		let quarantinedAdmin: string | undefined;
		let capturedHead: string | undefined;
		let headRef: string | undefined;
		try {
			if (existsSync(worktreePath)) {
				const admin = await linkedWorktreeAdmin(worktreePath);
				if (!admin.ok) throw new Error(`worktree cleanup failed: ${admin.reason}`);
				adminDir = admin.dir;
				if (existsSync(join(adminDir, "locked")))
					throw new Error(
						`worktree cleanup failed: worktree ${worktreePath} is locked; kept the worktree and repository`,
					);

				// Atomically move the checkout out of its public path. Writers that race past the
				// precheck either land in the fenced tree (and are re-checked below) or recreate the
				// original path, which is never deleted.
				const fencedWorktree = uniqueSiblingPath(worktreePath, "retire-worktree");
				try {
					renameSync(worktreePath, fencedWorktree);
				} catch (error) {
					throw new Error(
						`worktree cleanup failed: could not fence worktree ${worktreePath}: ${sanitizeDiagnostic(diagnostic(error))}`,
					);
				}
				quarantinedWorktree = fencedWorktree;

				const dirty = await dirtyCheckout(fencedWorktree, worktreePath);
				if (dirty) throw new Error(keptWorkReason(cleanup, [dirty], true));
				// Non-forced removal refuses untracked gjc runtime state that the dirty check discounts.
				// Delete that state only; any other ignored file refuses while the fenced tree can still be restored.
				await removeGjcRuntimeState(fencedWorktree, worktreePath);

				// Move the linked-worktree metadata out of git's registry. This fences Git writers
				// (including a detached-HEAD commit) before the final worktree HEAD is captured.
				const fencedAdmin = uniqueSiblingPath(adminDir, "retire-admin");
				try {
					renameSync(adminDir, fencedAdmin);
				} catch (error) {
					throw new Error(
						`worktree cleanup failed: could not fence worktree metadata ${adminDir}: ${sanitizeDiagnostic(diagnostic(error))}`,
					);
				}
				quarantinedAdmin = fencedAdmin;

				const head = await captureWorktreeHead(fencedAdmin, repository);
				if (!head.ok) throw new Error(`worktree cleanup failed: could not capture final worktree HEAD: ${head.reason}`);
				capturedHead = head.sha;
				if (capturedHead !== undefined) {
					const recorded = await createRetireHeadRef(repository, capturedHead);
					if (!recorded.ok)
						throw new Error(`worktree cleanup failed: could not record final worktree HEAD: ${recorded.reason}`);
					headRef = recorded.ref;
				}

				if (existsSync(worktreePath))
					throw new Error(
						`worktree cleanup failed: worktree path ${worktreePath} was recreated during retirement; kept it, fenced worktree ${fencedWorktree}, and repository ${repository}`,
					);

				// Unregister using git without --force; the checkout is no longer at this path, so
				// git only drops the already-fenced metadata and never sees ignored files here.
				const removeResult = await runGit(["worktree", "remove", worktreePath], { cwd: repository });
				if (removeResult.exitCode !== 0) {
					const stderr = removeResult.stderr.trim() || "unknown error";
					if (existsSync(worktreePath)) throw new Error(`git worktree remove failed: ${stderr}`);
					await pruneIfUnregistered(stderr);
				}
				if (existsSync(worktreePath))
					throw new Error(
						`worktree cleanup failed: worktree path ${worktreePath} was recreated during retirement; kept it, fenced worktree ${fencedWorktree}, and repository ${repository}`,
					);
				rmSync(fencedWorktree, { recursive: true, force: true });
				quarantinedWorktree = undefined;
				if (existsSync(fencedAdmin)) rmSync(fencedAdmin, { recursive: true, force: true });
				quarantinedAdmin = undefined;
			} else {
				const removeResult = await runGit(["worktree", "remove", worktreePath], { cwd: repository });
				if (removeResult.exitCode !== 0) {
					const stderr = removeResult.stderr.trim() || "unknown error";
					if (existsSync(worktreePath)) throw new Error(`git worktree remove failed: ${stderr}`);
					await pruneIfUnregistered(stderr);
				}
			}

			// The worktree is gone; re-prove the branch tip and the captured final worktree HEAD
			// before deleting anything.
			const refsBeforeCheck = await nonRemoteRefs(repository);
			const keptAfter = await unkeptLaneWork(cleanup, { inspectPath: undefined, head: capturedHead });
			if (keptAfter) throw new Error(keptAfter);
			const settled = await nonRemoteRefs(repository);
			if (!sameRefMap(refsBeforeCheck, settled))
				throw new Error("repository refs changed during retirement; kept the lane branch");
			if (existsSync(worktreePath))
				throw new Error(
					`worktree cleanup failed: worktree path ${worktreePath} appeared during retirement; kept the repository`,
				);

			// Delete the branch only at the tip just proven saved, never by force: a comparison
			// failure means a commit landed after the check and the branch must stay.
			const branchName = managedLaneBranchName(name);
			const branchRef = `refs/heads/${branchName}`;
			const branchTip = settled.get(branchRef);
			if (branchTip !== undefined) {
				const branchResult = await runGit(["update-ref", "-d", branchRef, branchTip], { cwd: repository }).catch(
					(error: unknown) => ({
						exitCode: -1,
						stdout: "",
						stderr: error instanceof Error ? error.message : String(error),
					}),
				);
				if (branchResult.exitCode !== 0) {
					const stderr = branchResult.stderr.trim() || "unknown error";
					if (removeRepository) throw new Error(`lane branch moved or could not be deleted: ${stderr}`);
					this.#log(
						`lane_branch_delete_failed name=${name} session=${sessionId} branch=${branchName} detail=${stderr}`,
						"warn",
					);
				}
			}
			if (!removeRepository) {
				if (headRef !== undefined && capturedHead !== undefined)
					await deleteRetireHeadRef(repository, headRef, capturedHead);
				return;
			}
			const beforeRemove = await nonRemoteRefs(repository);
			const expected = new Map(settled);
			expected.delete(branchRef);
			if (!sameRefMap(beforeRemove, expected))
				throw new Error("repository refs changed while removing the lane; kept the repository");
			if (existsSync(worktreePath))
				throw new Error(
					`worktree cleanup failed: worktree path ${worktreePath} appeared during retirement; kept the repository`,
				);
			rmSync(repository, { recursive: true, force: true });
		} catch (error) {
			const notes: string[] = [];
			if (
				quarantinedAdmin !== undefined &&
				existsSync(quarantinedAdmin) &&
				adminDir !== undefined &&
				!existsSync(adminDir)
			) {
				try {
					renameSync(quarantinedAdmin, adminDir);
				} catch (restoreError) {
					notes.push(
						`could not restore worktree metadata ${adminDir} from ${quarantinedAdmin}: ${sanitizeDiagnostic(diagnostic(restoreError))}`,
					);
				}
			}
			if (quarantinedWorktree !== undefined && existsSync(quarantinedWorktree)) {
				if (existsSync(worktreePath)) {
					notes.push(`kept fenced worktree ${quarantinedWorktree} because ${worktreePath} exists`);
				} else {
					try {
						renameSync(quarantinedWorktree, worktreePath);
					} catch (restoreError) {
						notes.push(
							`could not restore worktree ${worktreePath} from ${quarantinedWorktree}: ${sanitizeDiagnostic(diagnostic(restoreError))}`,
						);
					}
				}
			}
			if (notes.length > 0) throw new Error(`${diagnostic(error)}; ${notes.join("; ")}`);
			throw error;
		}
	}

	/** `undefined` when no job row exists; `"corrupt"` when one exists but cannot be trusted. */
	#job(name: string): LaneJobRecord | "corrupt" | undefined {
		const json = this.#database.work.laneJobJson(laneJobIdentity(name).jobId);
		// A row that exists with an empty body is damage, not absence.
		if (json === undefined) return undefined;
		try {
			return parseLaneJobRecord(json);
		} catch {
			return "corrupt";
		}
	}
}

function assertManagedRepositoryPath(laneRoot: string | undefined, name: string, repository: string): void {
	if (laneRoot === undefined) throw new Error("configured lane root is unavailable for managed repository cleanup");
	const expectedPath = managedLaneRepositoryPath(laneRoot, name);
	if (resolve(repository) !== expectedPath) throw new Error("managed repository path does not match its lane name");
	if (!existsSync(repository)) return;

	const repositoryStat = lstatSync(repository);
	if (!repositoryStat.isDirectory() || repositoryStat.isSymbolicLink())
		throw new Error("managed repository path is not a real directory");
	const canonicalLaneRoot = realpathSync(laneRoot);
	const canonicalRepositoryRoot = realpathSync(join(laneRoot, "repositories"));
	const canonicalRepository = realpathSync(repository);
	const expectedCanonicalPath = join(canonicalRepositoryRoot, Buffer.from(name, "utf8").toString("hex"));
	const laneRootPrefix = canonicalLaneRoot.endsWith(sep) ? canonicalLaneRoot : `${canonicalLaneRoot}${sep}`;
	const repositoryRootPrefix = canonicalRepositoryRoot.endsWith(sep)
		? canonicalRepositoryRoot
		: `${canonicalRepositoryRoot}${sep}`;
	if (
		!canonicalRepository.startsWith(laneRootPrefix) ||
		!canonicalRepositoryRoot.startsWith(laneRootPrefix) ||
		canonicalRepository !== expectedCanonicalPath ||
		!canonicalRepository.startsWith(repositoryRootPrefix)
	)
		throw new Error("managed repository path escapes its configured lane root");
}

function canonicalPathIncludingMissing(target: string): string {
	let current = resolve(target);
	const missing: string[] = [];
	while (true) {
		try {
			return resolve(realpathSync(current), ...missing.reverse());
		} catch (error) {
			const code = typeof error === "object" && error !== null && "code" in error ? error.code : undefined;
			if (code !== "ENOENT" && code !== "ENOTDIR") throw error;
			const parent = dirname(current);
			if (parent === current) throw error;
			missing.push(basename(current));
			current = parent;
		}
	}
}

function positiveInteger(value: number | undefined, fallback: number, name: string): number {
	if (value === undefined) return fallback;
	if (!Number.isInteger(value) || value < 1) throw new Error(`${name} must be a positive integer`);
	return value;
}

function unsettled(sessionKey: string, lane: ActiveLane): LaneRetireOutcome {
	return {
		retired: false,
		sessionKey,
		reason:
			lane.state === "corrupt"
				? `lane job record for ${sessionKey} is corrupt; reconcile it before retiring`
				: `attempt still open on ${sessionKey}; let it end first`,
	};
}

/**
 * Untracked paths that gjc itself writes into a session's cwd, the lane worktree:
 * per-session state under `.gjc/_session-<id>/` and SDK lifecycle state under the
 * default state root `.gjc/state/sdk/`. They are runtime state, not task work. The
 * rest of `.gjc/`, such as skills, stays work.
 */
function gjcSessionRuntimePath(path: string): boolean {
	return /^\.gjc\/_session-[^/]+\//.test(path) || path.startsWith(".gjc/state/sdk/");
}

async function checkoutHead(worktreePath: string): Promise<string | undefined> {
	const result = await runGit(["-C", worktreePath, "rev-parse", "HEAD"]).catch(() => undefined);
	const head = result?.exitCode === 0 ? result.stdout.trim() : "";
	return /^[0-9a-f]{40,64}$/.test(head) ? head : undefined;
}
const RETIRE_PROOF_PREFIX = "refs/retire-proof/";
const RETIRE_HEAD_PREFIX = "refs/retire-head/";

/** The worktree, repository and branch names a retire cleanup would delete. */
type LaneWorktreeCleanup = {
	readonly worktreePath: string;
	readonly repository: string;
	readonly removeRepository: boolean;
	readonly branches: readonly string[];
	/** Repositories that survive a managed clone's removal, resolved before the session closes. */
	readonly survivors: readonly ProofSource[];
	/** Epoch millis after which proof fetches stop; shared by every proof round of one retirement. */
	readonly proofDeadlineAt: number;
};

function uniqueSiblingPath(target: string, label: string): string {
	const parent = dirname(target);
	const stem = basename(target);
	while (true) {
		const candidate = join(parent, `.${stem}.${label}-${crypto.randomUUID().replace(/-/g, "")}`);
		if (!existsSync(candidate)) return candidate;
	}
}

type LinkedWorktreeAdmin =
	| { readonly ok: true; readonly dir: string }
	| { readonly ok: false; readonly reason: string };

/** Resolves the linked-worktree metadata directory inside the common repository, or refuses. */
async function linkedWorktreeAdmin(worktreePath: string): Promise<LinkedWorktreeAdmin> {
	const gitDir = await runGit(["-C", worktreePath, "rev-parse", "--absolute-git-dir"]).catch((error: unknown) => ({
		exitCode: -1,
		stdout: "",
		stderr: sanitizeDiagnostic(diagnostic(error)),
	}));
	if (gitDir.exitCode !== 0) {
		return {
			ok: false,
			reason: `git rev-parse --absolute-git-dir failed: ${sanitizeDiagnostic(gitDir.stderr.trim() || `exit ${gitDir.exitCode}`)}`,
		};
	}
	const commonDir = await runGit(["-C", worktreePath, "rev-parse", "--git-common-dir"]).catch((error: unknown) => ({
		exitCode: -1,
		stdout: "",
		stderr: sanitizeDiagnostic(diagnostic(error)),
	}));
	if (commonDir.exitCode !== 0) {
		return {
			ok: false,
			reason: `git rev-parse --git-common-dir failed: ${sanitizeDiagnostic(commonDir.stderr.trim() || `exit ${commonDir.exitCode}`)}`,
		};
	}
	const dir = resolve(worktreePath, stripGitNewline(gitDir.stdout));
	const common = resolve(worktreePath, stripGitNewline(commonDir.stdout));
	try {
		const stat = lstatSync(dir);
		if (!stat.isDirectory() || stat.isSymbolicLink())
			return { ok: false, reason: `linked-worktree metadata ${dir} is not a real directory` };
		const canonicalDir = realpathSync(dir);
		const canonicalCommon = realpathSync(common);
		const worktreesRoot = join(canonicalCommon, "worktrees");
		if (canonicalDir === canonicalCommon || !pathWithin(canonicalDir, worktreesRoot) || canonicalDir === worktreesRoot)
			return { ok: false, reason: `linked-worktree metadata ${dir} is outside the repository worktree registry` };
		return { ok: true, dir: canonicalDir };
	} catch (error) {
		return { ok: false, reason: `cannot resolve linked-worktree metadata: ${sanitizeDiagnostic(diagnostic(error))}` };
	}
}

type CapturedWorktreeHead =
	| { readonly ok: true; readonly sha: string | undefined }
	| { readonly ok: false; readonly reason: string };

/** Reads the final worktree HEAD from fenced metadata, resolving symbolic HEAD via the common repository. */
async function captureWorktreeHead(adminDir: string, repository: string): Promise<CapturedWorktreeHead> {
	let raw: string;
	try {
		raw = readFileSync(join(adminDir, "HEAD"), "utf8").trim();
	} catch (error) {
		return { ok: false, reason: sanitizeDiagnostic(diagnostic(error)) };
	}
	if (/^[0-9a-f]{40,64}$/.test(raw)) return { ok: true, sha: raw };
	const symbolic = /^ref:\s*(\S+)$/.exec(raw);
	if (!symbolic?.[1]) return { ok: false, reason: `unrecognized worktree HEAD record at ${join(adminDir, "HEAD")}` };
	const resolved = await runGit(["rev-parse", "--verify", "--quiet", `${symbolic[1]}^{commit}`], {
		cwd: repository,
	}).catch((error: unknown) => ({ exitCode: -1, stdout: "", stderr: sanitizeDiagnostic(diagnostic(error)) }));
	const sha = resolved.stdout.trim();
	if (resolved.exitCode !== 0 || !/^[0-9a-f]{40,64}$/.test(sha))
		return {
			ok: false,
			reason: `cannot resolve worktree HEAD ${symbolic[1]}: ${sanitizeDiagnostic(resolved.stderr.trim() || `exit ${resolved.exitCode}`)}`,
		};
	return { ok: true, sha };
}

type RetireHeadRef = { readonly ok: true; readonly ref: string } | { readonly ok: false; readonly reason: string };

/** Durably captures the final worktree HEAD in a common-repository ref for post-removal proof. */
async function createRetireHeadRef(repository: string, sha: string): Promise<RetireHeadRef> {
	const ref = `${RETIRE_HEAD_PREFIX}${crypto.randomUUID().replace(/-/g, "")}`;
	const created = await runGit(["update-ref", ref, sha], { cwd: repository }).catch((error: unknown) => ({
		exitCode: -1,
		stdout: "",
		stderr: sanitizeDiagnostic(diagnostic(error)),
	}));
	if (created.exitCode !== 0)
		return {
			ok: false,
			reason: sanitizeDiagnostic(created.stderr.trim() || `git update-ref exited ${created.exitCode}`),
		};
	return { ok: true, ref };
}

async function deleteRetireHeadRef(repository: string, ref: string, sha: string): Promise<void> {
	const deleted = await runGit(["update-ref", "-d", ref, sha], { cwd: repository }).catch((error: unknown) => ({
		exitCode: -1,
		stdout: "",
		stderr: sanitizeDiagnostic(diagnostic(error)),
	}));
	if (deleted.exitCode !== 0)
		throw new Error(
			`could not delete temporary worktree HEAD ref ${ref}: ${sanitizeDiagnostic(deleted.stderr.trim() || `git update-ref exited ${deleted.exitCode}`)}`,
		);
}

function laneBranches(name: string, record: LaneJobRecord | undefined): string[] {
	const branches = [managedLaneBranchName(name)];
	const recorded = record?.lane.branch;
	if (recorded && !branches.includes(recorded)) branches.push(recorded);
	return branches;
}

/**
 * Every check that can refuse a cleanup without a race. Runs before the session closes and
 * again inside cleanup; returns a refusal reason or undefined when removal may proceed.
 */
async function preRetireWorktreeCheck(cleanup: LaneWorktreeCleanup): Promise<string | undefined> {
	if (!existsSync(cleanup.repository)) {
		if (existsSync(cleanup.worktreePath)) {
			return `worktree cleanup failed: ${cleanup.removeRepository ? "managed " : ""}repository is missing while the worktree still exists`;
		}
		return undefined;
	}
	const probe = await runGit(["-C", cleanup.repository, "rev-parse", "--git-dir"]).catch((error: unknown) => ({
		exitCode: -1,
		stdout: "",
		stderr: sanitizeDiagnostic(diagnostic(error)),
	}));
	if (probe.exitCode !== 0) {
		const detail = probe.stderr.trim() || `git rev-parse exited ${probe.exitCode}`;
		return `worktree cleanup failed: repository ${cleanup.repository} is not readable: ${sanitizeDiagnostic(detail)}`;
	}
	return unkeptLaneWork(cleanup);
}

type LaneWorktreeView = {
	/** The checkout directory a check inspects, when it is still present at a fenced path. */
	readonly inspectPath: string | undefined;
	/** Final worktree HEAD captured in a common-repository ref before the checkout was removed. */
	readonly head?: string;
};

function keptWorkReason(
	cleanup: LaneWorktreeCleanup,
	reasons: readonly string[],
	worktreePresent = existsSync(cleanup.worktreePath),
): string {
	const branches = cleanup.branches.join(", ");
	const keptAt = worktreePresent
		? `worktree ${cleanup.worktreePath} (repository ${cleanup.repository}, branch ${branches})`
		: `repository ${cleanup.repository} and branch ${branches} (worktree ${cleanup.worktreePath} already removed)`;
	return `retire keeps ${keptAt}: ${reasons.join("; ")}`;
}

/**
 * Refuses deleting a worktree that holds uncommitted changes or commits no surviving
 * source ref contains. `undefined` when deletion keeps nothing.
 */
async function unkeptLaneWork(
	cleanup: LaneWorktreeCleanup,
	view: LaneWorktreeView = { inspectPath: cleanup.worktreePath },
): Promise<string | undefined> {
	const reasons: string[] = [];
	if (view.inspectPath !== undefined) {
		const dirty = await dirtyCheckout(view.inspectPath, cleanup.worktreePath);
		if (dirty) reasons.push(dirty);
	}
	const unlanded = await unlandedLaneCommits(cleanup, view);
	if (unlanded) reasons.push(unlanded);
	if (reasons.length === 0) return undefined;
	return keptWorkReason(cleanup, reasons);
}

/**
 * A repository that outlives a managed clone's removal. `url` is what the proof fetches;
 * `label` is the sanitized identifier that refusal reasons carry instead of the raw URL.
 */
type ProofSource = { readonly url: string; readonly label: string };

/**
 * The managed clone's origin fetch and push URLs plus the local source repository the lane
 * was created from: the repositories that outlive the clone's removal.
 */
async function survivorSources(repository: string, sourceRepository: string | undefined): Promise<ProofSource[]> {
	if (!existsSync(repository)) return [];
	const sources: ProofSource[] = [];
	const add = (url: string, label: string) => {
		if (!sources.some((source) => source.url === url)) sources.push({ url, label });
	};
	for (const args of [
		["remote", "get-url", "--all", "origin"],
		["remote", "get-url", "--push", "--all", "origin"],
	]) {
		const result = await runGit(args, { cwd: repository }).catch(() => undefined);
		if (result?.exitCode !== 0) continue;
		for (const raw of result.stdout.split(/\r?\n/)) {
			const value = raw.trim();
			if (!value) continue;
			const url = isRemoteGitUrl(value) ? value : resolve(repository, value);
			add(url, `origin ${originLabel(url)}`);
		}
	}
	if (sourceRepository && !isRemoteGitUrl(sourceRepository)) {
		// A checkout subdirectory is not fetchable; fetch from its top level like lane creation does.
		const path = resolve(sourceRepository);
		const top = await runGit(["-C", path, "rev-parse", "--show-toplevel"]).catch(() => undefined);
		const root = top?.exitCode === 0 && top.stdout.trim() ? resolve(top.stdout.trim()) : path;
		add(root, `source repository ${originLabel(root)}`);
	}
	return sources;
}

/** An origin identifier safe to return: no userinfo, query or fragment, and no control characters. */
function originLabel(url: string): string {
	if (/^[a-zA-Z][a-zA-Z0-9+.-]*:\/\//.test(url)) {
		try {
			const parsed = new URL(url);
			if (parsed.protocol === "file:") return sanitizeDiagnostic(fileURLToPath(parsed));
			return sanitizeDiagnostic(`${parsed.protocol}//${parsed.host}${parsed.pathname}`);
		} catch {
			return "[unparseable origin url]";
		}
	}
	if (/^[^/]+@[^/]+:/.test(url)) {
		// scp-like user@host:path; drop the userinfo.
		return sanitizeDiagnostic(url.slice(url.indexOf("@") + 1));
	}
	return sanitizeDiagnostic(url);
}

/** The filesystem path a fetch URL names, or undefined for a network URL. */
function localFetchPath(url: string, repository: string): string | undefined {
	if (/^file:\/\//i.test(url)) {
		try {
			return fileURLToPath(url);
		} catch {
			return undefined;
		}
	}
	return isRemoteGitUrl(url) ? undefined : resolve(repository, url);
}

function canonicalPath(path: string): string {
	try {
		return realpathSync(path);
	} catch {
		return resolve(path);
	}
}

function pathWithin(path: string, root: string): boolean {
	return path === root || path.startsWith(root.endsWith(sep) ? root : `${root}${sep}`);
}

/**
 * A refusal when a survivor is the managed repository or lane worktree that cleanup deletes,
 * or lives inside either. A lane can rewrite the shared origin to `.`, the worktree path or an
 * `insteadOf` alias of them; fetching such a source would "prove" commits saved in the very
 * repository about to be removed. Compares canonical paths and git common directories of both
 * the configured URL and the URL after `insteadOf` rewriting.
 */
async function selfReferentialSurvivor(cleanup: LaneWorktreeCleanup): Promise<string | undefined> {
	const deleted = [
		{ root: canonicalPath(cleanup.repository), what: "managed repository" },
		{ root: canonicalPath(cleanup.worktreePath), what: "lane worktree" },
	];
	for (const source of cleanup.survivors) {
		const urls = [source.url];
		if (!source.url.startsWith("-")) {
			const rewritten = await runGit(["ls-remote", "--get-url", source.url], { cwd: cleanup.repository }).catch(
				() => undefined,
			);
			const effective = rewritten?.exitCode === 0 ? rewritten.stdout.trim() : "";
			if (effective && effective !== source.url) urls.push(effective);
		}
		for (const url of urls) {
			const path = localFetchPath(url, cleanup.repository);
			if (path === undefined) continue;
			const candidates = [canonicalPath(path)];
			if (existsSync(path)) {
				const common = await runGit(["-C", path, "rev-parse", "--git-common-dir"]).catch(() => undefined);
				const dir = common?.exitCode === 0 ? common.stdout.trim() : "";
				if (dir) candidates.push(canonicalPath(resolve(path, dir)));
			}
			for (const { root, what } of deleted) {
				if (candidates.some((candidate) => pathWithin(candidate, root)))
					return `${source.label} resolves to the ${what} that retire deletes`;
			}
		}
	}
	return undefined;
}

function isRemoteGitUrl(value: string): boolean {
	return /^[a-zA-Z][a-zA-Z0-9+.-]*:\/\//.test(value) || /^[^/]+@[^/]+:/.test(value);
}

/**
 * Commits reachable in `repository` at `shas`, minus every commit reachable from a ref of a
 * surviving source. For a managed clone the tool fetches those sources' refs into a temporary
 * namespace, so nothing inside the clone that cleanup deletes can prove a commit saved. An
 * unreachable source is an error rather than an empty proof.
 */
async function fetchProofShas(
	repository: string,
	survivors: readonly ProofSource[],
	deadlineAt: number,
): Promise<{ readonly shas: string[]; readonly errors: string[]; readonly survived: number }> {
	if (survivors.length === 0) return { shas: [], errors: ["no origin remote to verify against"], survived: 0 };
	const namespace = `${RETIRE_PROOF_PREFIX}${crypto.randomUUID().replace(/-/g, "")}/`;
	const shas = new Set<string>();
	const errors: string[] = [];
	let survived = 0;
	try {
		for (const [index, { url, label }] of survivors.entries()) {
			const remaining = deadlineAt - Date.now();
			if (remaining <= 0) {
				errors.push(`${label}: proof time budget exhausted before this origin could be checked`);
				continue;
			}
			const base = `${namespace}${index}/`;
			const refspecs = isRemoteGitUrl(url)
				? [`+refs/heads/*:${base}heads/*`, `+refs/tags/*:${base}tags/*`]
				: [`+refs/*:${base}*`];
			const fetched = await runGit(["fetch", "--no-tags", "--no-write-fetch-head", "--", url, ...refspecs], {
				cwd: repository,
				timeoutMs: remaining,
			}).catch((error: unknown) => ({ exitCode: -1, failure: error }));
			// Fetch stderr can echo the raw URL and its credentials; reasons carry only the label.
			if (fetched.exitCode !== 0) {
				const timedOut =
					"failure" in fetched &&
					fetched.failure instanceof ProtocolError &&
					(fetched.failure.detail as { reasonCode?: string } | undefined)?.reasonCode === "git_command_timeout";
				errors.push(
					`${label}: ${timedOut ? `git fetch timed out after ${remaining}ms` : `git fetch exited ${fetched.exitCode}`}`,
				);
				continue;
			}
			survived++;
		}
		const listed = await runGit(["for-each-ref", "--format=%(objectname)", namespace], { cwd: repository });
		if (listed.exitCode !== 0) errors.push(`git for-each-ref exited ${listed.exitCode}: ${listed.stderr.trim()}`);
		else {
			for (const line of listed.stdout.split(/\r?\n/)) {
				const sha = line.trim();
				if (/^[0-9a-f]{40,64}$/.test(sha)) shas.add(sha);
			}
		}
	} finally {
		await deleteProofRefs(repository, namespace);
	}
	return { shas: [...shas], errors, survived };
}

async function deleteProofRefs(repository: string, namespace: string): Promise<void> {
	const listed = await runGit(["for-each-ref", "--format=%(refname)", namespace], { cwd: repository }).catch(
		() => undefined,
	);
	if (listed?.exitCode !== 0) return;
	const refs = listed.stdout.split(/\r?\n/).filter(Boolean);
	if (refs.length === 0) return;
	await runGit(["update-ref", "--stdin"], {
		cwd: repository,
		input: `${refs.map((ref) => `delete ${ref}`).join("\n")}\n`,
	}).catch(() => undefined);
}

/** Commits reachable from the lane's worktree or branches but from no surviving ref. */
async function unlandedLaneCommits(
	cleanup: LaneWorktreeCleanup,
	view: LaneWorktreeView = { inspectPath: cleanup.worktreePath },
): Promise<string | undefined> {
	const { repository } = cleanup;
	try {
		// A missing repository is reported by cleanup itself, not as an unlanded commit.
		if (!existsSync(repository)) return undefined;
		const head = view.head ?? (view.inspectPath !== undefined ? await checkoutHead(view.inspectPath) : undefined);
		if (cleanup.removeRepository) {
			// Everything the clone keeps is a tip, so a commit parked in its local branch, tag or
			// stash after the lane made it is still caught. Remote-tracking refs are not tips.
			const tips = new Set<string>();
			if (head) tips.add(head);
			for (const sha of (await nonRemoteRefs(repository)).values()) tips.add(sha);
			if (tips.size === 0) return undefined;
			const selfReference = await selfReferentialSurvivor(cleanup);
			if (selfReference) return `cannot verify that lane commits exist in a surviving repository: ${selfReference}`;
			const proof = await fetchProofShas(repository, cleanup.survivors, cleanup.proofDeadlineAt);
			if (proof.survived === 0)
				return `cannot verify that lane commits exist in a surviving repository: ${proof.errors.join("; ")}`;
			const input = `${[...tips, ...proof.shas.map((sha) => `^${sha}`)].join("\n")}\n`;
			const listed = await runGit(["rev-list", "--stdin"], { cwd: repository, input });
			if (listed.exitCode !== 0) throw new Error(listed.stderr.trim() || `git rev-list exited ${listed.exitCode}`);
			const commits = listed.stdout.split(/\r?\n/).filter(Boolean);
			if (commits.length === 0) return undefined;
			const named = commits
				.slice(0, 10)
				.map((sha) => sha.slice(0, 12))
				.join(", ");
			const more = commits.length > 10 ? `, and ${commits.length - 10} more` : "";
			const unchecked = proof.errors.length > 0 ? `; could not check ${proof.errors.join("; ")}` : "";
			return `${commits.length} unlanded commit(s) not reachable from any surviving source repository or origin: ${named}${more}${unchecked}`;
		}
		const tips = new Set<string>();
		if (head) tips.add(head);
		const excluded = new Set(cleanup.branches);
		if (view.inspectPath !== undefined && existsSync(view.inspectPath)) {
			const current = await runGit(["symbolic-ref", "--quiet", "--short", "HEAD"], {
				cwd: view.inspectPath,
			}).catch(() => undefined);
			const branch = current?.exitCode === 0 ? current.stdout.trim() : "";
			if (branch) excluded.add(branch);
		}
		for (const branch of cleanup.branches) {
			const tip = await runGit(["rev-parse", "--verify", "--quiet", `refs/heads/${branch}^{commit}`], {
				cwd: repository,
			});
			if (tip.exitCode !== 0) continue;
			const sha = tip.stdout.trim();
			if (/^[0-9a-f]{40,64}$/.test(sha)) tips.add(sha);
		}
		if (tips.size === 0) return undefined;
		const args = ["rev-list", ...tips, "--not"];
		for (const branch of excluded) args.push(`--exclude=${branch}`);
		args.push("--branches", "--tags", "--remotes");
		const listed = await runGit(args, { cwd: repository });
		if (listed.exitCode !== 0) throw new Error(listed.stderr.trim() || `git rev-list exited ${listed.exitCode}`);
		const commits = listed.stdout.split(/\r?\n/).filter(Boolean);
		if (commits.length === 0) return undefined;
		const named = commits
			.slice(0, 10)
			.map((sha) => sha.slice(0, 12))
			.join(", ");
		const more = commits.length > 10 ? `, and ${commits.length - 10} more` : "";
		return `${commits.length} unlanded commit(s) not reachable from any other local branch, tag or remote-tracking ref: ${named}${more}`;
	} catch (error) {
		return `cannot verify that lane commits exist in another ref: ${sanitizeDiagnostic(diagnostic(error))}`;
	}
}

/** Non-remote refs of a repository, excluding the temporary retire proof namespace. */
async function nonRemoteRefs(repository: string): Promise<Map<string, string>> {
	const listed = await runGit(["for-each-ref", "--format=%(objectname)%09%(refname)"], { cwd: repository });
	if (listed.exitCode !== 0) throw new Error(listed.stderr.trim() || `git for-each-ref exited ${listed.exitCode}`);
	const refs = new Map<string, string>();
	for (const line of listed.stdout.split(/\r?\n/)) {
		if (!line) continue;
		const [sha, ref] = line.split("\t");
		if (!sha || !ref) continue;
		if (ref.startsWith("refs/remotes/") || ref.startsWith(RETIRE_PROOF_PREFIX) || ref.startsWith(RETIRE_HEAD_PREFIX))
			continue;
		refs.set(ref, sha);
	}
	return refs;
}

function sameRefMap(left: Map<string, string>, right: Map<string, string>): boolean {
	if (left.size !== right.size) return false;
	for (const [ref, sha] of left) if (right.get(ref) !== sha) return false;
	return true;
}

/**
 * Ignored files (except gjc runtime state) currently in the worktree, or undefined when
 * there are none or the checkout cannot be read (the removal check then refuses it).
 */
async function ignoredCheckoutFiles(worktreePath: string): Promise<string[] | undefined> {
	if (!existsSync(worktreePath)) return undefined;
	const status = await runGit([
		"-C",
		worktreePath,
		"status",
		"--porcelain=v1",
		"-z",
		"--ignored=traditional",
		"--untracked-files=all",
	]).catch(() => undefined);
	if (status?.exitCode !== 0) return undefined;
	const ignored: string[] = [];
	const entries = status.stdout.split("\0");
	for (let index = 0; index < entries.length; index++) {
		const entry = entries[index];
		if (!entry) continue;
		const code = entry.slice(0, 2);
		if (code === "??" || code === "!!") {
			const path = entry.slice(3);
			if (code === "!!" && !gjcSessionRuntimePath(path)) ignored.push(path);
			continue;
		}
		if (code.includes("R") || code.includes("C")) index++;
	}
	return ignored.length === 0 ? undefined : ignored;
}

/** Quotes and escapes a worktree path so terminal control characters render inert. */
function escapedPath(path: string): string {
	return JSON.stringify(path).replace(/[\p{C}]/gu, (character) => {
		const code = character.codePointAt(0) ?? 0;
		return `\\u${code.toString(16).padStart(4, "0")}`;
	});
}

function ignoredKeptReason(cleanup: LaneWorktreeCleanup, ignored: readonly string[]): string {
	// Ignored names are worktree content; quote and escape them so they cannot drive a terminal.
	const examples = ignored.slice(0, 5).map(escapedPath);
	const more = ignored.length > examples.length ? `, and ${ignored.length - examples.length} more` : "";
	return `ignored files present: ${ignored.length} ignored path(s) in worktree ${cleanup.worktreePath} (repository ${cleanup.repository}, branch ${cleanup.branches.join(", ")}); kept worktree, branch and repository: ${examples.join(", ")}${more}`;
}

/**
 * Deletes untracked gjc runtime state from a checkout so a non-forced `git worktree remove`
 * agrees with the dirty check, which discounts exactly these paths. Any other ignored file
 * appearing after the pre-close check refuses before removal so it is never deleted.
 */
async function removeGjcRuntimeState(worktreePath: string, reportedPath = worktreePath): Promise<void> {
	if (!existsSync(worktreePath)) return;
	const status = await runGit([
		"-C",
		worktreePath,
		"status",
		"--porcelain=v1",
		"-z",
		"--ignored=traditional",
		"--untracked-files=all",
	]);
	if (status.exitCode !== 0) throw new Error(status.stderr.trim() || `git status exited ${status.exitCode}`);
	const blocking: string[] = [];
	const entries = status.stdout.split("\0");
	for (let index = 0; index < entries.length; index++) {
		const entry = entries[index];
		if (!entry) continue;
		const code = entry.slice(0, 2);
		if (code === "??" || code === "!!") {
			const path = entry.slice(3);
			if (gjcSessionRuntimePath(path)) {
				rmSync(join(worktreePath, path), { recursive: true, force: true });
				continue;
			}
			if (code === "!!") blocking.push(path);
			continue;
		}
		if (code.includes("R") || code.includes("C")) index++;
	}
	if (blocking.length > 0) {
		const named = blocking
			.slice(0, 5)
			.map((path) => path)
			.join(", ");
		const more = blocking.length > 5 ? `, and ${blocking.length - 5} more` : "";
		throw new Error(
			`ignored files present: ${blocking.length} ignored path(s) in worktree ${reportedPath} appeared during cleanup; kept the worktree: ${named}${more}`,
		);
	}
}

type CheckoutReadout =
	| { readonly ok: false; readonly reason: string }
	| { readonly ok: true; readonly changes: string[] };

async function readCheckout(repo: string): Promise<CheckoutReadout> {
	let root: string;
	try {
		root = realpathSync(repo);
	} catch (error) {
		const code = typeof error === "object" && error !== null && "code" in error ? error.code : undefined;
		if (code === "ENOENT" || code === "ENOTDIR") return { ok: true, changes: [] };
		return { ok: false, reason: diagnostic(error) };
	}
	let uninspectable: string | undefined;
	try {
		const probe = await runGit(["-C", repo, "rev-parse", "--show-toplevel"]);
		if (probe.exitCode !== 0) uninspectable = probe.stderr.trim() || `git rev-parse exited ${probe.exitCode}`;
		// Remove only git's terminating newline: a worktree path may end in whitespace.
		else if (realpathSync(stripGitNewline(probe.stdout)) !== root)
			uninspectable = "the directory is not its own worktree root";
	} catch (error) {
		return { ok: false, reason: diagnostic(error) };
	}
	if (uninspectable !== undefined) {
		const leftovers = workEntries(root);
		if (leftovers === 0) return { ok: true, changes: [] };
		const contents =
			leftovers === undefined
				? "its contents cannot be listed"
				: `it holds ${leftovers} entry(ies) besides .git and gjc runtime state`;
		return { ok: false, reason: `${uninspectable}; ${contents}` };
	}
	let status: Awaited<ReturnType<typeof runGit>>;
	try {
		status = await runGit(["-C", repo, "status", "--porcelain=v1", "-z", "--untracked-files=all"]);
	} catch (error) {
		return { ok: false, reason: diagnostic(error) };
	}
	if (status.exitCode !== 0)
		return { ok: false, reason: status.stderr.trim() || `git status exited ${status.exitCode}` };
	// `-z` entries are `XY path`; a rename or copy carries its source path as the next entry.
	const entries = status.stdout.split("\0");
	const changes: string[] = [];
	for (let index = 0; index < entries.length; index++) {
		const entry = entries[index];
		if (!entry) continue;
		const code = entry.slice(0, 2);
		if (code.includes("R") || code.includes("C")) index++;
		if (code === "??" && gjcSessionRuntimePath(entry.slice(3))) continue;
		changes.push(entry);
	}
	return { ok: true, changes };
}

/**
 * Held reason when the task checkout may hold work, or undefined when its release is proven
 * safe. Only three outcomes release:
 * - the worktree directory is absent: resolution fails with ENOENT or ENOTDIR;
 * - `git status` on that exact worktree root succeeds and shows no change;
 * - git cannot inspect the directory, and the directory holds nothing that can be task work:
 *   no entry besides git metadata (`.git`) and gjc's own session runtime state under `.gjc`,
 *   as when a destroyed repository left a worktree directory behind.
 * Every other outcome holds the lane with a diagnostic, including an inaccessible ancestor,
 * unsafe ownership, a dangling `.git` pointer beside files, and an unreadable directory.
 * An untracked file that gjc wrote as session runtime state is not a change; a tracked
 * change on such a path still is. Ignored files are not changes here; plain retire handles
 * them separately by keeping the worktree when any are present.
 */
export async function dirtyCheckout(repo: string, reportedRepo = repo): Promise<string | undefined> {
	const readout = await readCheckout(repo);
	if (!readout.ok) return `dirty checkout check failed at ${reportedRepo}: ${sanitizeDiagnostic(readout.reason)}`;
	if (readout.changes.length === 0) return undefined;
	return `dirty checkout at ${reportedRepo}: ${readout.changes.length} tracked or untracked change(s); commit or remove them before the lane is released or abandoned`;
}

/**
 * Count of entries in `root` that can hold task work, or undefined when the directory cannot be
 * listed. Git metadata and gjc's own session runtime state under `.gjc` are not work; the rest
 * of `.gjc`, such as skills, is, exactly as `gjcSessionRuntimePath` decides for a readable
 * checkout. A `.gjc` that is not a real directory is work, since it may be a symlink or a file.
 */
function workEntries(root: string): number | undefined {
	let names: string[];
	try {
		names = readdirSync(root);
	} catch {
		return undefined;
	}
	let count = 0;
	for (const name of names) {
		if (name === ".git") continue;
		if (name === ".gjc" && gjcRuntimeOnly(join(root, name), ".gjc")) continue;
		count++;
	}
	return count;
}

/**
 * True when `directory` holds nothing but gjc's session runtime state, the untracked state a
 * readable checkout discounts. `lstat` never follows a symlink, so a link in a directory position
 * holds the lane rather than pointing at work. Inside the discounted runtime paths, entries are
 * skipped by path exactly as `gjcSessionRuntimePath` skips them for a readable checkout. The walk
 * is bounded so that a pathological tree holds the lane instead of stalling the sweep.
 */
function gjcRuntimeOnly(directory: string, relative: string, budget = { remaining: 512 }): boolean {
	let stat: ReturnType<typeof lstatSync>;
	try {
		stat = lstatSync(directory);
	} catch {
		return false;
	}
	if (!stat.isDirectory()) return false;
	let names: string[];
	try {
		names = readdirSync(directory);
	} catch {
		return false;
	}
	for (const name of names) {
		const child = `${relative}/${name}`;
		if (gjcSessionRuntimePath(child)) continue;
		if (--budget.remaining < 0) return false;
		if (!gjcRuntimeOnly(join(directory, name), child, budget)) return false;
	}
	return true;
}

function diagnostic(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}
