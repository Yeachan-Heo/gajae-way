import { existsSync, lstatSync, mkdirSync, readdirSync, readFileSync, realpathSync, renameSync } from "node:fs";
import { readdir, readFile, readlink, rm } from "node:fs/promises";
import { basename, dirname, join, resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";
import type { LogLevel } from "@gajae-gateway/log";
import { type LaneCapacityDetail, ProtocolError } from "@gajae-gateway/protocol";
import { type LaneJobRecord, parseLaneJobRecord } from "@gajae-gateway/subsession";
import { DEFAULT_WORK_IDLE_RETIRE_MS, DEFAULT_WORK_MAX_LANES } from "../config";
import type { Store } from "../store";
import { isGitRemoteUrl, isScpLikeGitUrl, killGroup, runGit, stripGitNewline } from "./git-command";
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
			if (record?.lane.worktreePath && repositoryPath) {
				// Restore a checkout or metadata quarantined by an interrupted cleanup before any
				// retirement path can rotate or remove the binding that points at it.
				const recovered = await recoverInterruptedRetirement(record.lane.worktreePath, repositoryPath);
				if (!recovered.ok) {
					const detail = sanitizeDiagnostic(recovered.reason);
					this.#log(`lane_worktree_cleanup_failed name=${name} session=${lane.sessionId} reason=${detail}`, "error");
					return { retired: false, sessionKey, reason: `worktree cleanup failed: ${detail}` };
				}
			}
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
				const ignored = await ignoredCheckoutFiles(cleanup.worktreePath, cleanup.repository);
				if (ignored.ok && ignored.ignored.length > 0) {
					keptWorktreeReason = ignoredKeptReason(cleanup, ignored.ignored);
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
					survivors = await survivorSources({ cwd: removable.repository }, record?.lane.repository);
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
		const repositoryPath = record?.lane.repositoryPath ?? record?.lane.repository;
		if (record?.lane.worktreePath && repositoryPath) {
			const recovered = await recoverInterruptedRetirement(record.lane.worktreePath, repositoryPath);
			if (!recovered.ok) {
				const detail = sanitizeDiagnostic(recovered.reason);
				this.#log(`lane_worktree_cleanup_failed name=${name} session=${lane.sessionId} reason=${detail}`, "error");
				return { retired: false, sessionKey, reason: `worktree cleanup failed: ${detail}` };
			}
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

		const recovered = await recoverInterruptedRetirement(worktreePath, repository);
		if (!recovered.ok) throw new Error(`worktree cleanup failed: ${sanitizeDiagnostic(recovered.reason)}`);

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
		let unreachableCommits: readonly string[] = [];
		try {
			if (existsSync(worktreePath)) {
				const admin = await linkedWorktreeAdmin(worktreePath, repository);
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

				const writerRefusal = await drainWorktreeWriters(fencedWorktree, worktreePath);
				if (writerRefusal) throw new Error(keptWorkReason(cleanup, [writerRefusal], true));

				const dirty = await dirtyCheckout(fencedWorktree, worktreePath, [fencedWorktree, repository]);
				if (dirty) throw new Error(keptWorkReason(cleanup, [dirty], true));
				// Non-forced removal refuses untracked gjc runtime state that the dirty check discounts.
				// Delete that state only; any other ignored file refuses while the fenced tree can still be restored.
				await removeGjcRuntimeState(
					{
						label: "",
						workTree: fencedWorktree,
						originalWorkTree: worktreePath,
						ownedRoots: [fencedWorktree, repository],
					},
					worktreePath,
				);

				// Move the linked-worktree metadata out of git's registry. This fences Git writers
				// (including a detached-HEAD commit) before the final worktree HEAD is captured.
				// Keep the quarantine at the same depth below the common repository so its
				// relative `commondir` stays valid, outside the worktrees registry git prunes.
				const commonDir = dirname(dirname(adminDir));
				const adminQuarantineRoot = join(commonDir, ".retire-admin");
				const fencedAdmin = join(
					adminQuarantineRoot,
					`.${basename(adminDir)}.retire-admin-${crypto.randomUUID().replace(/-/g, "")}`,
				);
				try {
					mkdirSync(adminQuarantineRoot, { recursive: true });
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

				// Prove nested repositories while their checkout and metadata still exist: their
				// object stores live under the managed repository or the fenced worktree and are
				// deleted below. A late writer is fenced by re-checking the complete checkout
				// immediately before deletion.
				const fencedRoot: CheckoutRoot = {
					label: "",
					workTree: fencedWorktree,
					originalWorkTree: worktreePath,
					gitDir: fencedAdmin,
					adminRemap: { from: adminDir, to: fencedAdmin },
					ownedRoots: [fencedWorktree, repository],
				};
				const nestedRefusal = await unkeptNestedRepositories(cleanup, fencedRoot);
				if (nestedRefusal) throw new Error(keptWorkReason(cleanup, [nestedRefusal], true));
				const finalDirty = await dirtyCheckoutRootAtHead(fencedRoot, worktreePath, capturedHead);
				if (finalDirty) throw new Error(keptWorkReason(cleanup, [finalDirty], true));
				const finalIgnored = await inspectIgnoredFiles(fencedRoot);
				if (!finalIgnored.ok)
					throw new Error(
						keptWorkReason(cleanup, [`worktree inspection failed: ${sanitizeDiagnostic(finalIgnored.reason)}`], true),
					);
				if (finalIgnored.ignored.length > 0)
					throw new Error(keptWorkReason(cleanup, [ignoredCleanupReason(finalIgnored.ignored, worktreePath)], true));
				const lateWriter = await drainWorktreeWriters(fencedWorktree, worktreePath);
				if (lateWriter) throw new Error(keptWorkReason(cleanup, [lateWriter], true));
				if (existsSync(worktreePath))
					throw new Error(
						`worktree cleanup failed: worktree path ${worktreePath} was recreated during retirement; kept it, fenced worktree ${fencedWorktree}, and repository ${repository}`,
					);

				await rm(fencedWorktree, { recursive: true, force: true });
				quarantinedWorktree = undefined;
				if (existsSync(fencedAdmin)) await rm(fencedAdmin, { recursive: true, force: true });
				quarantinedAdmin = undefined;
			} else {
				const registered = await registeredWorktreeAdmin(repository, worktreePath);
				if (!registered.ok) throw new Error(`worktree cleanup failed: ${registered.reason}`);
				if (registered.dir !== undefined) {
					const head = await captureWorktreeHead(registered.dir, repository);
					if (!head.ok)
						throw new Error(
							`worktree cleanup failed: could not capture registered worktree HEAD before pruning: ${head.reason}`,
						);
					if (head.sha === undefined)
						throw new Error("worktree cleanup failed: registered worktree HEAD could not be resolved before pruning");
					capturedHead = head.sha;
					const recorded = await createRetireHeadRef(repository, capturedHead);
					if (!recorded.ok)
						throw new Error(`worktree cleanup failed: could not record registered worktree HEAD: ${recorded.reason}`);
					headRef = recorded.ref;
				} else {
					const unreachable = await unreachableCommitShas({ cwd: repository });
					if (!unreachable.ok)
						throw new Error(`worktree cleanup failed: could not recover unreachable commits: ${unreachable.reason}`);
					unreachableCommits = unreachable.shas;
				}
				const removeResult = await runGit(["worktree", "remove", worktreePath], { cwd: repository });
				if (removeResult.exitCode !== 0) {
					const stderr = removeResult.stderr.trim() || "unknown error";
					if (existsSync(worktreePath)) throw new Error(`git worktree remove failed: ${stderr}`);
					await pruneIfUnregistered(stderr);
				}
			}

			// The worktree is gone; re-prove the branch tip and the captured final worktree HEAD
			// before deleting anything.
			const refsBeforeCheck = await nonRemoteRefs({ cwd: repository });
			const keptAfter = await unkeptLaneWork(cleanup, {
				inspectPath: undefined,
				head: capturedHead,
				unreachableCommits,
			});
			if (keptAfter) throw new Error(keptAfter);
			const settled = await nonRemoteRefs({ cwd: repository });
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
			const beforeRemove = await nonRemoteRefs({ cwd: repository });
			const expected = new Map(settled);
			expected.delete(branchRef);
			if (!sameRefMap(beforeRemove, expected))
				throw new Error("repository refs changed while removing the lane; kept the repository");
			if (existsSync(worktreePath))
				throw new Error(
					`worktree cleanup failed: worktree path ${worktreePath} appeared during retirement; kept the repository`,
				);
			await rm(repository, { recursive: true, force: true });
		} catch (error) {
			const notes: string[] = [];
			if (
				quarantinedAdmin !== undefined &&
				existsSync(quarantinedAdmin) &&
				adminDir !== undefined &&
				!existsSync(adminDir)
			) {
				try {
					if (!existsSync(dirname(adminDir))) mkdirSync(dirname(adminDir), { recursive: true });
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

/** Resolves the linked-worktree metadata directory inside the expected repository, or refuses. */
async function linkedWorktreeAdmin(worktreePath: string, expectedRepository?: string): Promise<LinkedWorktreeAdmin> {
	try {
		const stat = lstatSync(worktreePath);
		if (!stat.isDirectory() || stat.isSymbolicLink())
			return { ok: false, reason: `worktree path ${worktreePath} is not a real directory` };
	} catch (error) {
		return {
			ok: false,
			reason: `cannot inspect worktree path ${worktreePath}: ${sanitizeDiagnostic(diagnostic(error))}`,
		};
	}
	let expectedCommon: string | undefined;
	if (expectedRepository !== undefined) {
		const repoCommon = await runGit(["-C", expectedRepository, "rev-parse", "--git-common-dir"]).catch(
			(error: unknown) => ({ exitCode: -1, stdout: "", stderr: sanitizeDiagnostic(diagnostic(error)) }),
		);
		if (repoCommon.exitCode !== 0)
			return {
				ok: false,
				reason: `git rev-parse --git-common-dir failed for expected repository: ${sanitizeDiagnostic(repoCommon.stderr.trim() || `exit ${repoCommon.exitCode}`)}`,
			};
		try {
			expectedCommon = realpathSync(resolve(expectedRepository, stripGitNewline(repoCommon.stdout)));
		} catch (error) {
			return {
				ok: false,
				reason: `cannot resolve expected repository common directory: ${sanitizeDiagnostic(diagnostic(error))}`,
			};
		}
	}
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
		if (expectedCommon !== undefined && canonicalCommon !== expectedCommon)
			return {
				ok: false,
				reason: `linked-worktree metadata ${canonicalDir} belongs to repository ${canonicalCommon}, not expected repository ${expectedCommon}`,
			};
		const worktreesRoot = join(canonicalCommon, "worktrees");
		if (
			canonicalDir === canonicalCommon ||
			!pathWithin(canonicalDir, worktreesRoot) ||
			canonicalDir === worktreesRoot ||
			dirname(canonicalDir) !== worktreesRoot
		)
			return { ok: false, reason: `linked-worktree metadata ${dir} is outside the repository worktree registry` };
		let recordedRaw: string;
		try {
			recordedRaw = readFileSync(join(canonicalDir, "gitdir"), "utf8");
		} catch (error) {
			return {
				ok: false,
				reason: `cannot inspect linked-worktree registration ${canonicalDir}: ${sanitizeDiagnostic(diagnostic(error))}`,
			};
		}
		const recordedPath = resolve(canonicalDir, stripGitNewline(recordedRaw));
		const canonicalWorktree = canonicalPathIncludingMissing(worktreePath);
		if (basename(recordedPath) !== ".git" || canonicalPathIncludingMissing(dirname(recordedPath)) !== canonicalWorktree)
			return {
				ok: false,
				reason: `linked-worktree metadata ${canonicalDir} is not registered to exact worktree path ${worktreePath}`,
			};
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
	const recovered = await recoverInterruptedRetirement(cleanup.worktreePath, cleanup.repository);
	if (!recovered.ok) return `worktree cleanup failed: ${sanitizeDiagnostic(recovered.reason)}`;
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
	if (existsSync(cleanup.worktreePath)) {
		const admin = await linkedWorktreeAdmin(cleanup.worktreePath, cleanup.repository);
		if (!admin.ok) return `worktree cleanup failed: ${admin.reason}`;
	}
	if (!existsSync(cleanup.worktreePath)) {
		const registered = await registeredWorktreeAdmin(cleanup.repository, cleanup.worktreePath);
		if (!registered.ok) return `worktree cleanup failed: ${registered.reason}`;
		if (registered.dir !== undefined) {
			const head = await captureWorktreeHead(registered.dir, cleanup.repository);
			if (!head.ok)
				return `worktree cleanup failed: could not capture registered worktree HEAD before pruning: ${head.reason}`;
			if (head.sha === undefined)
				return "worktree cleanup failed: registered worktree HEAD could not be resolved before pruning";
			return unkeptLaneWork(cleanup, { inspectPath: undefined, head: head.sha });
		}
		// A legacy cleanup could remove the worktree and its admin registration before deleting
		// the repository. With neither a checkout nor an admin HEAD, only dangling commits in
		// the object store can retain detached work; recover and prove them instead of deleting.
		const unreachable = await unreachableCommitShas({ cwd: cleanup.repository });
		if (!unreachable.ok) return `worktree cleanup failed: could not recover unreachable commits: ${unreachable.reason}`;
		return unkeptLaneWork(cleanup, { inspectPath: undefined, unreachableCommits: unreachable.shas });
	}
	return unkeptLaneWork(cleanup);
}

type LaneWorktreeView = {
	/** The checkout directory a check inspects, when it is still present at a fenced path. */
	readonly inspectPath: string | undefined;
	/** Final worktree HEAD captured in a common-repository ref before the checkout was removed. */
	readonly head?: string;
	/** Unreachable commits recovered when a legacy worktree and its admin HEAD are absent. */
	readonly unreachableCommits?: readonly string[];
	/** Linked-worktree metadata moved to a fenced sibling while the checkout is inspected. */
	readonly fencedAdmin?: { readonly original: string; readonly dir: string };
};

/** Shared Git command handle for a repository or a linked worktree. */
type RepositoryHandle = {
	readonly cwd: string;
	/** Explicit git dir when metadata was fenced away from its recorded path. */
	readonly gitDir?: string;
	/** Explicit worktree paired with gitDir. */
	readonly workTree?: string;
};

function repositoryGitArgs(handle: RepositoryHandle, args: readonly string[]): string[] {
	if (handle.gitDir === undefined) return ["-C", handle.cwd, ...args];
	return [
		"--git-dir",
		handle.gitDir,
		...(handle.workTree === undefined ? [] : ["--work-tree", handle.workTree]),
		...args,
	];
}

async function runRepositoryGit(
	handle: RepositoryHandle,
	args: readonly string[],
	options: { readonly timeoutMs?: number; readonly input?: string } = {},
) {
	if (handle.gitDir !== undefined)
		return await runGit(repositoryGitArgs(handle, args), { cwd: handle.cwd, ...options });
	return await runGit(args, { cwd: handle.cwd, ...options });
}

/** Runs a worktree-local command (status/rev-parse), keeping `-C` for unfenced checkouts. */
async function runCheckoutGit(root: CheckoutRoot, args: readonly string[]) {
	if (root.gitDir === undefined) return await runGit(["-C", root.workTree, ...args]);
	return await runRepositoryGit(checkoutHandle(root), args);
}

/** A checkout root being verified, including any nested gitlink repositories. */
type CheckoutRoot = {
	readonly label: string;
	readonly workTree: string;
	readonly originalWorkTree: string;
	readonly gitDir?: string;
	readonly adminRemap?: { readonly from: string; readonly to: string };
	/** Directories owned by this lane that nested worktrees and their metadata must remain inside. */
	readonly ownedRoots?: readonly string[];
	/** Symlink-free gitlink path from the top-level checkout, used to revalidate containment. */
	readonly relativePath?: string;
};

type CheckoutTreeNode = {
	readonly root: CheckoutRoot;
	readonly parentRelative?: string;
	readonly expectedHead?: string;
};

function checkoutHandle(root: CheckoutRoot): RepositoryHandle {
	if (root.gitDir === undefined) return { cwd: root.workTree };
	return { cwd: root.workTree, gitDir: root.gitDir, workTree: root.workTree };
}

function checkoutRootFromView(cleanup: LaneWorktreeCleanup, view: LaneWorktreeView): CheckoutRoot | undefined {
	if (view.inspectPath === undefined) return undefined;
	return {
		label: "",
		workTree: view.inspectPath,
		originalWorkTree: cleanup.worktreePath,
		ownedRoots: [view.inspectPath, cleanup.repository],
		...(view.fencedAdmin === undefined
			? {}
			: {
					gitDir: view.fencedAdmin.dir,
					adminRemap: { from: view.fencedAdmin.original, to: view.fencedAdmin.dir },
				}),
	};
}

type RegisteredWorktreeAdmin =
	| { readonly ok: true; readonly dir: string | undefined }
	| { readonly ok: false; readonly reason: string };

/** Finds the linked-worktree metadata directory registered for `worktreePath`, even when the checkout is gone. */
type UnreachableCommits =
	| { readonly ok: true; readonly shas: readonly string[] }
	| { readonly ok: false; readonly reason: string };

/** Recovers dangling commit ids from a repository whose worktree and admin HEAD are both gone. */
async function unreachableCommitShas(handle: RepositoryHandle): Promise<UnreachableCommits> {
	const result = await runRepositoryGit(handle, ["fsck", "--unreachable", "--no-reflogs", "--no-progress"]).catch(
		(error: unknown) => ({ exitCode: -1, stdout: "", stderr: sanitizeDiagnostic(diagnostic(error)) }),
	);
	if (result.exitCode !== 0)
		return {
			ok: false,
			reason: `git fsck exited ${result.exitCode}: ${sanitizeDiagnostic(result.stderr.trim() || "unknown error")}`,
		};
	const shas: string[] = [];
	for (const line of result.stdout.split(/\r?\n/)) {
		const match = /^(?:unreachable|dangling) commit ([0-9a-f]{40,64})$/.exec(line.trim());
		if (match?.[1]) shas.push(match[1]);
	}
	return { ok: true, shas };
}

async function registeredWorktreeAdmin(repository: string, worktreePath: string): Promise<RegisteredWorktreeAdmin> {
	const common = await runGit(["-C", repository, "rev-parse", "--git-common-dir"]).catch((error: unknown) => ({
		exitCode: -1,
		stdout: "",
		stderr: sanitizeDiagnostic(diagnostic(error)),
	}));
	if (common.exitCode !== 0) {
		return {
			ok: false,
			reason: `git rev-parse --git-common-dir failed: ${sanitizeDiagnostic(common.stderr.trim() || `exit ${common.exitCode}`)}`,
		};
	}
	const commonDir = resolve(repository, stripGitNewline(common.stdout));
	const worktreesRoot = join(commonDir, "worktrees");
	if (!existsSync(worktreesRoot)) return { ok: true, dir: undefined };
	let entries: string[];
	try {
		entries = readdirSync(worktreesRoot);
	} catch (error) {
		return { ok: false, reason: `cannot inspect ${worktreesRoot}: ${sanitizeDiagnostic(diagnostic(error))}` };
	}
	const target = canonicalPathIncludingMissing(worktreePath);
	const matches: string[] = [];
	for (const name of entries) {
		if (name.startsWith(".")) continue;
		const dir = join(worktreesRoot, name);
		try {
			if (!lstatSync(dir).isDirectory()) continue;
		} catch {
			continue;
		}
		let recordedRaw: string;
		try {
			recordedRaw = readFileSync(join(dir, "gitdir"), "utf8");
		} catch (error) {
			return {
				ok: false,
				reason: `cannot inspect worktree registration ${dir}: ${sanitizeDiagnostic(diagnostic(error))}`,
			};
		}
		const recorded = resolve(dir, stripGitNewline(recordedRaw));
		if (canonicalPathIncludingMissing(dirname(recorded)) === target) matches.push(dir);
	}
	if (matches.length > 1) return { ok: false, reason: `multiple worktree registrations exist for ${worktreePath}` };
	return { ok: true, dir: matches[0] };
}

/** Restores checkout/metadata copies left by an interrupted retirement before starting another pass. */
async function recoverInterruptedRetirement(
	worktreePath: string,
	repository: string,
): Promise<{ readonly ok: true } | { readonly ok: false; readonly reason: string }> {
	try {
		const parent = dirname(worktreePath);
		const prefix = `.${basename(worktreePath)}.retire-worktree-`;
		let names: string[] = [];
		try {
			names = readdirSync(parent).filter((name) => name.startsWith(prefix));
		} catch (error) {
			const code = typeof error === "object" && error !== null && "code" in error ? error.code : undefined;
			if (code !== "ENOENT" && code !== "ENOTDIR") throw error;
		}
		if (names.length > 1)
			return { ok: false, reason: `multiple interrupted worktree copies exist for ${worktreePath}` };
		const fencedName = names[0];
		if (fencedName !== undefined) {
			const fenced = join(parent, fencedName);
			if (existsSync(worktreePath))
				return {
					ok: false,
					reason: `interrupted retirement copy ${fenced} cannot be restored because ${worktreePath} exists`,
				};
			renameSync(fenced, worktreePath);
		}
		if (!existsSync(repository)) return { ok: true };
		const common = await runGit(["-C", repository, "rev-parse", "--git-common-dir"]).catch((error: unknown) => ({
			exitCode: -1,
			stdout: "",
			stderr: sanitizeDiagnostic(diagnostic(error)),
		}));
		if (common.exitCode !== 0)
			return {
				ok: false,
				reason: `git rev-parse --git-common-dir failed: ${sanitizeDiagnostic(common.stderr.trim() || `exit ${common.exitCode}`)}`,
			};
		const commonDir = resolve(repository, stripGitNewline(common.stdout));
		const worktreesRoot = join(commonDir, "worktrees");
		const target = canonicalPathIncludingMissing(worktreePath);
		const matches: Array<{ readonly dir: string; readonly destination: string }> = [];
		const quarantineRoots = [worktreesRoot, join(commonDir, ".retire-admin")];
		for (const quarantineRoot of quarantineRoots) {
			if (!existsSync(quarantineRoot)) continue;
			let entries: string[];
			try {
				entries = readdirSync(quarantineRoot);
			} catch (error) {
				return { ok: false, reason: `cannot inspect ${quarantineRoot}: ${sanitizeDiagnostic(diagnostic(error))}` };
			}
			for (const name of entries) {
				const match = /^\.(.+)\.retire-admin-([0-9a-f]{32})$/.exec(name);
				if (!match?.[1]) continue;
				const dir = join(quarantineRoot, name);
				try {
					if (!lstatSync(dir).isDirectory()) continue;
				} catch {
					continue;
				}
				let raw: string;
				try {
					raw = readFileSync(join(dir, "gitdir"), "utf8");
				} catch (error) {
					return {
						ok: false,
						reason: `cannot inspect interrupted worktree metadata ${dir}: ${sanitizeDiagnostic(diagnostic(error))}`,
					};
				}
				const recorded = resolve(dir, stripGitNewline(raw));
				if (canonicalPathIncludingMissing(dirname(recorded)) !== target) continue;
				matches.push({ dir, destination: join(worktreesRoot, match[1]) });
			}
		}
		if (matches.length > 1)
			return { ok: false, reason: `multiple interrupted worktree metadata copies exist for ${worktreePath}` };
		const match = matches[0];
		if (match) {
			if (existsSync(match.destination))
				return {
					ok: false,
					reason: `interrupted worktree metadata ${match.dir} cannot be restored because ${match.destination} exists`,
				};
			if (!existsSync(worktreesRoot)) mkdirSync(worktreesRoot, { recursive: true });
			renameSync(match.dir, match.destination);
		}
		return { ok: true };
	} catch (error) {
		return { ok: false, reason: sanitizeDiagnostic(diagnostic(error)) };
	}
}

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
	const root = checkoutRootFromView(cleanup, view);
	if (view.inspectPath !== undefined) {
		const dirty = await dirtyCheckoutRoot(
			root ?? {
				label: "",
				workTree: view.inspectPath,
				originalWorkTree: cleanup.worktreePath,
				ownedRoots: [view.inspectPath, cleanup.repository],
			},
			cleanup.worktreePath,
		);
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
async function survivorSources(handle: RepositoryHandle, sourceRepository: string | undefined): Promise<ProofSource[]> {
	if (!existsSync(handle.cwd)) return [];
	const sources: ProofSource[] = [];
	const add = (url: string, label: string) => {
		if (!sources.some((source) => source.url === url)) sources.push({ url, label });
	};
	for (const args of [
		["remote", "get-url", "--all", "origin"],
		["remote", "get-url", "--push", "--all", "origin"],
	]) {
		const result = await runRepositoryGit(handle, args).catch(() => undefined);
		if (result?.exitCode !== 0) continue;
		for (const raw of result.stdout.split(/\r?\n/)) {
			const value = raw.trim();
			if (!value) continue;
			const url = isGitRemoteUrl(value) ? value : resolve(handle.cwd, value);
			add(url, `origin ${originLabel(url)}`);
		}
	}
	if (sourceRepository && !isGitRemoteUrl(sourceRepository)) {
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
	if (isScpLikeGitUrl(url)) {
		// scp-like [user@]host:path; drop the userinfo when present.
		const at = url.indexOf("@");
		return sanitizeDiagnostic(at >= 0 ? url.slice(at + 1) : url);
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
	return isGitRemoteUrl(url) ? undefined : resolve(repository, url);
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
async function selfReferentialSurvivor(
	handle: RepositoryHandle,
	survivors: readonly ProofSource[],
	cleanup: LaneWorktreeCleanup,
): Promise<string | undefined> {
	const deleted = [
		{ root: canonicalPath(cleanup.repository), what: "managed repository" },
		{ root: canonicalPath(cleanup.worktreePath), what: "lane worktree" },
	];
	for (const source of survivors) {
		const urls = [source.url];
		if (!source.url.startsWith("-")) {
			const rewritten = await runRepositoryGit(handle, ["ls-remote", "--get-url", source.url]).catch(() => undefined);
			const effective = rewritten?.exitCode === 0 ? rewritten.stdout.trim() : "";
			if (effective && effective !== source.url) urls.push(effective);
		}
		for (const url of urls) {
			const path = localFetchPath(url, handle.cwd);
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

/**
 * Commits reachable in `repository` at `shas`, minus every commit reachable from a ref of a
 * surviving source. For a managed clone the tool fetches those sources' refs into a temporary
 * namespace, so nothing inside the clone that cleanup deletes can prove a commit saved. An
 * unreachable source is an error rather than an empty proof.
 */
async function fetchProofShas(
	handle: RepositoryHandle,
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
			const refspecs = isGitRemoteUrl(url)
				? [`+refs/heads/*:${base}heads/*`, `+refs/tags/*:${base}tags/*`]
				: [`+refs/*:${base}*`];
			const fetched = await runRepositoryGit(
				handle,
				["fetch", "--no-tags", "--no-write-fetch-head", "--", url, ...refspecs],
				{ timeoutMs: remaining },
			).catch((error: unknown) => ({ exitCode: -1, failure: error }));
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
		const listed = await runRepositoryGit(handle, ["for-each-ref", "--format=%(objectname)", namespace]);
		if (listed.exitCode !== 0) errors.push(`git for-each-ref exited ${listed.exitCode}: ${listed.stderr.trim()}`);
		else {
			for (const line of listed.stdout.split(/\r?\n/)) {
				const sha = line.trim();
				if (/^[0-9a-f]{40,64}$/.test(sha)) shas.add(sha);
			}
		}
	} finally {
		await deleteProofRefs(handle, namespace);
	}
	return { shas: [...shas], errors, survived };
}

async function deleteProofRefs(handle: RepositoryHandle, namespace: string): Promise<void> {
	const listed = await runRepositoryGit(handle, ["for-each-ref", "--format=%(refname)", namespace]).catch(
		() => undefined,
	);
	if (listed?.exitCode !== 0) return;
	const refs = listed.stdout.split(/\r?\n/).filter(Boolean);
	if (refs.length === 0) return;
	await runRepositoryGit(handle, ["update-ref", "--stdin"], {
		input: `${refs.map((ref) => `delete ${ref}`).join("\n")}\n`,
	}).catch(() => undefined);
}

async function unlandedRepositoryCommits(
	cleanup: LaneWorktreeCleanup,
	handle: RepositoryHandle,
	head: string | undefined,
	survivors: readonly ProofSource[],
	extraTips: readonly string[] = [],
): Promise<string | undefined> {
	// Everything the clone keeps is a tip, so a commit parked in its local branch, tag or
	// stash after the lane made it is still caught. Remote-tracking refs are not tips.
	const tips = new Set<string>();
	if (head) tips.add(head);
	for (const sha of extraTips) tips.add(sha);
	for (const sha of (await nonRemoteRefs(handle)).values()) tips.add(sha);
	if (tips.size === 0) return undefined;
	const selfReference = await selfReferentialSurvivor(handle, survivors, cleanup);
	if (selfReference) return `cannot verify that lane commits exist in a surviving repository: ${selfReference}`;
	const proof = await fetchProofShas(handle, survivors, cleanup.proofDeadlineAt);
	if (proof.survived === 0)
		return `cannot verify that lane commits exist in a surviving repository: ${proof.errors.join("; ")}`;
	const input = `${[...tips, ...proof.shas.map((sha) => `^${sha}`)].join("\n")}\n`;
	const listed = await runRepositoryGit(handle, ["rev-list", "--stdin"], { input });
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

/** Commits reachable from the lane's worktree or branches but from no surviving ref. */
async function unlandedLaneCommits(
	cleanup: LaneWorktreeCleanup,
	view: LaneWorktreeView = { inspectPath: cleanup.worktreePath },
): Promise<string | undefined> {
	const { repository } = cleanup;
	try {
		// A missing repository is reported by cleanup itself, not as an unlanded commit.
		if (!existsSync(repository)) return undefined;
		const superprojectHandle: RepositoryHandle = { cwd: repository };
		const root = checkoutRootFromView(cleanup, view);
		const head = view.head ?? (root !== undefined ? await checkoutHeadFromRoot(root) : undefined);
		const recovered = view.unreachableCommits ?? [];
		if (cleanup.removeRepository) {
			const unlanded = await unlandedRepositoryCommits(cleanup, superprojectHandle, head, cleanup.survivors, recovered);
			if (unlanded) return unlanded;
		} else {
			const tips = new Set<string>();
			if (head) tips.add(head);
			for (const sha of recovered) tips.add(sha);
			const excluded = new Set(cleanup.branches);
			if (root !== undefined && existsSync(root.workTree)) {
				const current = await runCheckoutGit(root, ["symbolic-ref", "--quiet", "--short", "HEAD"]).catch(
					() => undefined,
				);
				const branch = current?.exitCode === 0 ? current.stdout.trim() : "";
				if (branch) excluded.add(branch);
			}
			for (const branch of cleanup.branches) {
				const tip = await runRepositoryGit(superprojectHandle, [
					"rev-parse",
					"--verify",
					"--quiet",
					`refs/heads/${branch}^{commit}`,
				]);
				if (tip.exitCode !== 0) continue;
				const sha = tip.stdout.trim();
				if (/^[0-9a-f]{40,64}$/.test(sha)) tips.add(sha);
			}
			if (tips.size > 0) {
				const args = ["rev-list", ...tips, "--not"];
				for (const branch of excluded) args.push(`--exclude=${branch}`);
				args.push("--branches", "--tags", "--remotes");
				const listed = await runRepositoryGit(superprojectHandle, args);
				if (listed.exitCode !== 0) throw new Error(listed.stderr.trim() || `git rev-list exited ${listed.exitCode}`);
				const commits = listed.stdout.split(/\r?\n/).filter(Boolean);
				if (commits.length > 0) {
					const named = commits
						.slice(0, 10)
						.map((sha) => sha.slice(0, 12))
						.join(", ");
					const more = commits.length > 10 ? `, and ${commits.length - 10} more` : "";
					return `${commits.length} unlanded commit(s) not reachable from any other local branch, tag or remote-tracking ref: ${named}${more}`;
				}
			}
		}
		if (root !== undefined) {
			const nested = await unkeptNestedRepositories(cleanup, root);
			if (nested) return nested;
		}
		return undefined;
	} catch (error) {
		return `cannot verify that lane commits exist in another ref: ${sanitizeDiagnostic(diagnostic(error))}`;
	}
}

/** Non-remote refs of a repository, including any lane/user refs in retirement namespaces. */
async function nonRemoteRefs(handle: RepositoryHandle): Promise<Map<string, string>> {
	const listed = await runRepositoryGit(handle, ["for-each-ref", "--format=%(objectname)%09%(refname)"]);
	if (listed.exitCode !== 0) throw new Error(listed.stderr.trim() || `git for-each-ref exited ${listed.exitCode}`);
	const refs = new Map<string, string>();
	for (const line of listed.stdout.split(/\r?\n/)) {
		if (!line) continue;
		const [sha, ref] = line.split("\t");
		if (!sha || !ref) continue;
		if (ref.startsWith("refs/remotes/")) continue;
		refs.set(ref, sha);
	}
	return refs;
}

/** Resolves the submodule gitdir path recorded by its `.git` file, including fenced-admin remapping. */
function remapGitDir(path: string, remap: CheckoutRoot["adminRemap"]): string {
	if (remap === undefined) return path;
	const canonical = canonicalPathIncludingMissing(path);
	const from = canonicalPathIncludingMissing(remap.from);
	if (!pathWithin(canonical, from)) return canonical;
	const relativePath = canonical === from ? "" : canonical.slice(from.length).replace(/^[/\\]/, "");
	return relativePath ? join(remap.to, relativePath) : remap.to;
}

async function checkoutHeadFromRoot(root: CheckoutRoot): Promise<string | undefined> {
	const result = await runCheckoutGit(root, ["rev-parse", "HEAD"]).catch(() => undefined);
	const head = result?.exitCode === 0 ? result.stdout.trim() : "";
	return /^[0-9a-f]{40,64}$/.test(head) ? head : undefined;
}

type GitlinkEntry = { readonly path: string; readonly sha: string };

async function gitlinkEntries(
	root: CheckoutRoot,
): Promise<{ readonly ok: true; readonly entries: GitlinkEntry[] } | { readonly ok: false; readonly reason: string }> {
	const listed = await runRepositoryGit(checkoutHandle(root), ["ls-files", "--stage", "-z"]).catch(
		(error: unknown) => ({
			exitCode: -1,
			stdout: "",
			stderr: sanitizeDiagnostic(diagnostic(error)),
		}),
	);
	if (listed.exitCode !== 0) {
		return {
			ok: false,
			reason: `git ls-files failed for ${root.originalWorkTree}: ${sanitizeDiagnostic(listed.stderr.trim() || `exit ${listed.exitCode}`)}`,
		};
	}
	const entries: GitlinkEntry[] = [];
	for (const raw of listed.stdout.split("\0")) {
		if (!raw) continue;
		const tab = raw.indexOf("\t");
		if (tab < 0) continue;
		const [mode, sha, stage] = raw.slice(0, tab).split(" ");
		if (mode !== "160000" || stage !== "0") continue;
		const path = raw.slice(tab + 1);
		if (!sha || !/^[0-9a-f]{40,64}$/.test(sha))
			return { ok: false, reason: `gitlink ${path} in ${root.originalWorkTree} has an invalid commit id` };
		entries.push({ path, sha });
	}
	return { ok: true, entries };
}

type ResolvedSubmodule =
	| { readonly ok: true; readonly root: CheckoutRoot | undefined }
	| { readonly ok: false; readonly reason: string };

function canonicalContainmentRoots(root: CheckoutRoot): string[] {
	const roots = new Set<string>();
	for (const candidate of [root.workTree, ...(root.ownedRoots ?? [])]) {
		try {
			roots.add(canonicalPathIncludingMissing(candidate));
		} catch {
			// An unresolvable root cannot contain a validated path.
		}
	}
	return [...roots];
}

function pathWithinAny(target: string, roots: readonly string[]): boolean {
	return roots.some((root) => pathWithin(target, root));
}

function safeSubmoduleSegments(relPath: string): string[] | undefined {
	if (!relPath || relPath.startsWith("/") || relPath.startsWith("\\")) return undefined;
	const segments = relPath.split(/[\\/]/);
	if (segments.some((segment) => !segment || segment === "." || segment === "..")) return undefined;
	return segments;
}

async function resolveSubmoduleRoot(
	parentRoot: CheckoutRoot,
	relPath: string,
	adminRemap: CheckoutRoot["adminRemap"],
): Promise<ResolvedSubmodule> {
	const label = parentRoot.label ? `${parentRoot.label}/${relPath}` : relPath;
	const segments = safeSubmoduleSegments(relPath);
	if (segments === undefined) return { ok: false, reason: `submodule path ${relPath} escapes its checkout` };
	const subPath = resolve(parentRoot.workTree, relPath);
	if (!pathWithin(subPath, parentRoot.workTree) || subPath === parentRoot.workTree)
		return { ok: false, reason: `submodule path ${relPath} escapes its checkout` };
	let stat: ReturnType<typeof lstatSync> | undefined;
	let current = parentRoot.workTree;
	try {
		for (const segment of segments) {
			current = join(current, segment);
			stat = lstatSync(current);
			if (stat.isSymbolicLink()) return { ok: false, reason: `submodule ${label} path traverses a symlink` };
		}
	} catch (error) {
		const code = typeof error === "object" && error !== null && "code" in error ? error.code : undefined;
		if (code === "ENOENT" || code === "ENOTDIR") return { ok: true, root: undefined };
		return { ok: false, reason: `cannot inspect submodule ${label}: ${sanitizeDiagnostic(diagnostic(error))}` };
	}
	if (stat === undefined || !stat.isDirectory())
		return { ok: false, reason: `submodule ${label} is not a real directory` };
	let canonicalParent: string;
	let canonicalSubPath: string;
	try {
		canonicalParent = realpathSync(parentRoot.workTree);
		canonicalSubPath = realpathSync(subPath);
	} catch (error) {
		return { ok: false, reason: `cannot resolve submodule ${label}: ${sanitizeDiagnostic(diagnostic(error))}` };
	}
	if (canonicalSubPath === canonicalParent || !pathWithin(canonicalSubPath, canonicalParent))
		return { ok: false, reason: `submodule ${label} escapes its checkout` };
	if (!pathWithinAny(canonicalSubPath, canonicalContainmentRoots(parentRoot)))
		return { ok: false, reason: `submodule ${label} escapes the lane-owned tree` };
	const dotGit = join(subPath, ".git");
	let dotStat: ReturnType<typeof lstatSync>;
	try {
		dotStat = lstatSync(dotGit);
	} catch (error) {
		const code = typeof error === "object" && error !== null && "code" in error ? error.code : undefined;
		if (code !== "ENOENT" && code !== "ENOTDIR")
			return {
				ok: false,
				reason: `cannot inspect submodule ${label} git metadata: ${sanitizeDiagnostic(diagnostic(error))}`,
			};
		let names: string[];
		try {
			names = readdirSync(subPath);
		} catch (listError) {
			return { ok: false, reason: `cannot inspect submodule ${label}: ${sanitizeDiagnostic(diagnostic(listError))}` };
		}
		if (names.length === 0) return { ok: true, root: undefined };
		return { ok: false, reason: `submodule ${label} has files but no git metadata` };
	}
	if (dotStat.isSymbolicLink() || (!dotStat.isDirectory() && !dotStat.isFile()))
		return { ok: false, reason: `submodule ${label} has invalid git metadata` };
	let gitDir: string;
	if (dotStat.isDirectory()) {
		try {
			const canonicalDotGit = realpathSync(dotGit);
			const canonicalDotGitStat = lstatSync(canonicalDotGit);
			if (!canonicalDotGitStat.isDirectory() || canonicalDotGitStat.isSymbolicLink())
				return { ok: false, reason: `submodule ${label} git metadata is not a real directory` };
			if (!pathWithin(canonicalDotGit, canonicalSubPath))
				return { ok: false, reason: `submodule ${label} git metadata is outside its checkout` };
			gitDir = canonicalDotGit;
		} catch (error) {
			return {
				ok: false,
				reason: `cannot resolve submodule ${label} git metadata: ${sanitizeDiagnostic(diagnostic(error))}`,
			};
		}
	} else {
		let raw: string;
		try {
			raw = readFileSync(dotGit, "utf8");
		} catch (error) {
			return {
				ok: false,
				reason: `cannot read submodule ${label} git metadata: ${sanitizeDiagnostic(diagnostic(error))}`,
			};
		}
		const line = stripGitNewline(raw);
		if (!line.startsWith("gitdir: "))
			return { ok: false, reason: `submodule ${label} .git file is not a gitdir pointer` };
		const recorded = line.slice("gitdir: ".length);
		if (!recorded) return { ok: false, reason: `submodule ${label} .git file has no gitdir path` };
		const remapped = remapGitDir(resolve(subPath, recorded), adminRemap);
		let gitStat: ReturnType<typeof lstatSync>;
		try {
			gitStat = lstatSync(remapped);
		} catch (error) {
			return {
				ok: false,
				reason: `submodule ${label} git metadata is missing: ${sanitizeDiagnostic(diagnostic(error))}`,
			};
		}
		if (!gitStat.isDirectory() || gitStat.isSymbolicLink())
			return { ok: false, reason: `submodule ${label} git metadata is not a real directory` };
		try {
			gitDir = realpathSync(remapped);
		} catch (error) {
			return {
				ok: false,
				reason: `cannot resolve submodule ${label} git metadata: ${sanitizeDiagnostic(diagnostic(error))}`,
			};
		}
	}
	if (!pathWithinAny(gitDir, canonicalContainmentRoots(parentRoot)))
		return { ok: false, reason: `submodule ${label} git metadata is outside the lane-owned tree` };
	const childRoot: CheckoutRoot = {
		label,
		workTree: subPath,
		originalWorkTree: join(parentRoot.originalWorkTree, relPath),
		gitDir,
		ownedRoots: parentRoot.ownedRoots ?? [parentRoot.workTree],
		relativePath: parentRoot.relativePath ? `${parentRoot.relativePath}/${relPath}` : relPath,
		...(adminRemap === undefined ? {} : { adminRemap }),
	};
	const probe = await runRepositoryGit(checkoutHandle(childRoot), ["rev-parse", "--show-toplevel"]).catch(
		(error: unknown) => ({ exitCode: -1, stdout: "", stderr: sanitizeDiagnostic(diagnostic(error)) }),
	);
	if (probe.exitCode !== 0)
		return {
			ok: false,
			reason: `submodule ${label} cannot be inspected: ${sanitizeDiagnostic(probe.stderr.trim() || `git rev-parse exited ${probe.exitCode}`)}`,
		};
	let probeRoot: string;
	try {
		probeRoot = canonicalPathIncludingMissing(stripGitNewline(probe.stdout));
	} catch (error) {
		return { ok: false, reason: `cannot resolve submodule ${label} root: ${sanitizeDiagnostic(diagnostic(error))}` };
	}
	const currentSubPath = canonicalPathIncludingMissing(subPath);
	if (probeRoot !== currentSubPath || currentSubPath !== canonicalSubPath)
		return { ok: false, reason: `submodule ${label} is not its own worktree root` };
	return { ok: true, root: childRoot };
}

async function collectCheckoutTree(
	root: CheckoutRoot,
	parent: { readonly parentRelative?: string; readonly expectedHead?: string } = {},
	budget = { remaining: 256 },
): Promise<
	{ readonly ok: true; readonly nodes: CheckoutTreeNode[] } | { readonly ok: false; readonly reason: string }
> {
	if (budget.remaining-- <= 0) return { ok: false, reason: "checkout contains too many nested repositories to verify" };
	const nodes: CheckoutTreeNode[] = [{ root, ...parent }];
	const links = await gitlinkEntries(root);
	if (!links.ok) return links;
	for (const link of links.entries) {
		const resolved = await resolveSubmoduleRoot(root, link.path, root.adminRemap);
		if (!resolved.ok) return resolved;
		if (resolved.root === undefined) continue;
		const nested = await collectCheckoutTree(
			resolved.root,
			{ parentRelative: link.path, expectedHead: link.sha },
			budget,
		);
		if (!nested.ok) return nested;
		nodes.push(...nested.nodes);
	}
	return { ok: true, nodes };
}

/** Nested repositories whose object stores will be deleted must prove their commits survive elsewhere. */
async function unkeptNestedRepositories(cleanup: LaneWorktreeCleanup, root: CheckoutRoot): Promise<string | undefined> {
	try {
		const tree = await collectCheckoutTree(root);
		if (!tree.ok) return `cannot verify nested repository state: ${tree.reason}`;
		const deletedRoots = [
			...(cleanup.removeRepository ? [cleanup.repository] : []),
			cleanup.worktreePath,
			root.workTree,
			...(root.gitDir === undefined ? [] : [root.gitDir]),
		];
		if (root.gitDir === undefined) {
			const admin = await linkedWorktreeAdmin(root.workTree, cleanup.repository);
			if (admin.ok) deletedRoots.push(admin.dir);
		}
		const normalizedRoots = deletedRoots.map((entry) => canonicalPathIncludingMissing(entry));
		for (const node of tree.nodes.slice(1)) {
			const gitDirPath = node.root.gitDir ?? join(node.root.workTree, ".git");
			const canonicalGitDir = canonicalPathIncludingMissing(gitDirPath);
			if (!normalizedRoots.some((entry) => pathWithin(canonicalGitDir, entry))) continue;
			const handle = checkoutHandle(node.root);
			const headResult = await runRepositoryGit(handle, ["rev-parse", "--verify", "HEAD"]).catch((error: unknown) => ({
				exitCode: -1,
				stdout: "",
				stderr: sanitizeDiagnostic(diagnostic(error)),
			}));
			const nestedHead = headResult.stdout.trim();
			if (headResult.exitCode !== 0 || !/^[0-9a-f]{40,64}$/.test(nestedHead))
				return `submodule ${node.root.label}: cannot verify nested repository HEAD: ${sanitizeDiagnostic(headResult.stderr.trim() || `git rev-parse exited ${headResult.exitCode}`)}`;
			const survivors = await survivorSources(handle, undefined);
			const unlanded = await unlandedRepositoryCommits(cleanup, handle, nestedHead, survivors);
			if (unlanded) return `submodule ${node.root.label}: ${unlanded}`;
		}
		return undefined;
	} catch (error) {
		return `cannot verify nested repository state: ${sanitizeDiagnostic(diagnostic(error))}`;
	}
}

function sameRefMap(left: Map<string, string>, right: Map<string, string>): boolean {
	if (left.size !== right.size) return false;
	for (const [ref, sha] of left) if (right.get(ref) !== sha) return false;
	return true;
}

type IgnoredCheckoutResult =
	| { readonly ok: true; readonly ignored: string[] }
	| { readonly ok: false; readonly reason: string };

/** Ignored files (except gjc runtime state) in the checkout and every initialized submodule. */
async function inspectIgnoredFiles(root: CheckoutRoot): Promise<IgnoredCheckoutResult> {
	if (!existsSync(root.workTree)) return { ok: true, ignored: [] };
	const tree = await collectCheckoutTree(root);
	if (!tree.ok) return tree;
	const ignored: string[] = [];
	for (const node of tree.nodes) {
		if (!existsSync(node.root.workTree)) continue;
		const status = await runCheckoutGit(node.root, [
			"status",
			"--porcelain=v1",
			"-z",
			"--ignored=traditional",
			"--untracked-files=all",
			"--ignore-submodules=all",
		]).catch((error: unknown) => ({
			exitCode: -1,
			stdout: "",
			stderr: sanitizeDiagnostic(diagnostic(error)),
		}));
		if (status.exitCode !== 0)
			return {
				ok: false,
				reason: `git status --ignored failed for ${node.root.originalWorkTree}: ${sanitizeDiagnostic(status.stderr.trim() || `exit ${status.exitCode}`)}`,
			};
		const entries = status.stdout.split("\0");
		for (let index = 0; index < entries.length; index++) {
			const entry = entries[index];
			if (!entry) continue;
			const code = entry.slice(0, 2);
			if (code === "??" || code === "!!") {
				const path = entry.slice(3);
				if (code === "!!" && !gjcSessionRuntimePath(path))
					ignored.push(node.root.label ? `${node.root.label}/${path}` : path);
				continue;
			}
			if (code.includes("R") || code.includes("C")) index++;
		}
	}
	return { ok: true, ignored };
}

async function ignoredCheckoutFiles(worktreePath: string, repository?: string): Promise<IgnoredCheckoutResult> {
	return await inspectIgnoredFiles({
		label: "",
		workTree: worktreePath,
		originalWorkTree: worktreePath,
		ownedRoots: repository === undefined ? [worktreePath] : [worktreePath, repository],
	});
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

function ignoredCleanupReason(ignored: readonly string[], reportedPath: string): string {
	const examples = ignored.slice(0, 5).map(escapedPath);
	const more = ignored.length > examples.length ? `, and ${ignored.length - examples.length} more` : "";
	return `ignored files present: ${ignored.length} ignored path(s) in worktree ${reportedPath} appeared during cleanup; kept the worktree: ${examples.join(", ")}${more}`;
}

/** Re-proves a checkout node is a real, symlink-free path inside its lane-owned roots. */
function validateCheckoutContainment(topRoot: CheckoutRoot, nodeRoot: CheckoutRoot): string {
	let topStat: ReturnType<typeof lstatSync>;
	try {
		topStat = lstatSync(topRoot.workTree);
	} catch (error) {
		throw new Error(`cannot inspect checkout ${topRoot.originalWorkTree}: ${sanitizeDiagnostic(diagnostic(error))}`);
	}
	if (topStat.isSymbolicLink() || !topStat.isDirectory())
		throw new Error(`checkout ${topRoot.originalWorkTree} is not a real directory`);
	let canonicalTop: string;
	try {
		canonicalTop = realpathSync(topRoot.workTree);
	} catch (error) {
		throw new Error(`cannot resolve checkout ${topRoot.originalWorkTree}: ${sanitizeDiagnostic(diagnostic(error))}`);
	}
	const laneRoots = canonicalContainmentRoots(topRoot);
	if (!pathWithinAny(canonicalTop, laneRoots))
		throw new Error(`checkout ${topRoot.originalWorkTree} is outside the lane-owned tree`);
	const relative = nodeRoot.relativePath ?? "";
	const segments = relative ? relative.split(/[\\/]/) : [];
	let current = topRoot.workTree;
	for (const segment of segments) {
		if (!segment || segment === "." || segment === "..")
			throw new Error(`nested checkout ${nodeRoot.label} escapes the lane checkout`);
		current = join(current, segment);
		let stat: ReturnType<typeof lstatSync>;
		try {
			stat = lstatSync(current);
		} catch (error) {
			throw new Error(`cannot inspect nested checkout ${nodeRoot.label}: ${sanitizeDiagnostic(diagnostic(error))}`);
		}
		if (stat.isSymbolicLink()) throw new Error(`nested checkout ${nodeRoot.label} path traverses a symlink`);
		if (!stat.isDirectory()) throw new Error(`nested checkout ${nodeRoot.label} is not a real directory`);
	}
	let canonicalNode: string;
	try {
		canonicalNode = realpathSync(current);
	} catch (error) {
		throw new Error(`cannot resolve nested checkout ${nodeRoot.label}: ${sanitizeDiagnostic(diagnostic(error))}`);
	}
	if ((segments.length > 0 && canonicalNode === canonicalTop) || !pathWithin(canonicalNode, canonicalTop))
		throw new Error(`nested checkout ${nodeRoot.label} escapes the lane checkout`);
	if (!pathWithinAny(canonicalNode, laneRoots))
		throw new Error(`nested checkout ${nodeRoot.label} escapes the lane-owned tree`);
	if (nodeRoot.gitDir !== undefined) {
		let gitStat: ReturnType<typeof lstatSync>;
		try {
			gitStat = lstatSync(nodeRoot.gitDir);
		} catch (error) {
			throw new Error(
				`cannot inspect git metadata for ${nodeRoot.label || "checkout"}: ${sanitizeDiagnostic(diagnostic(error))}`,
			);
		}
		if (gitStat.isSymbolicLink() || !gitStat.isDirectory())
			throw new Error(`git metadata for ${nodeRoot.label || "checkout"} is not a real directory`);
		let canonicalGitDir: string;
		try {
			canonicalGitDir = realpathSync(nodeRoot.gitDir);
		} catch (error) {
			throw new Error(
				`cannot resolve git metadata for ${nodeRoot.label || "checkout"}: ${sanitizeDiagnostic(diagnostic(error))}`,
			);
		}
		if (canonicalGitDir !== nodeRoot.gitDir)
			throw new Error(`git metadata path changed for ${nodeRoot.label || "checkout"}`);
		if (!pathWithinAny(canonicalGitDir, laneRoots))
			throw new Error(`git metadata for ${nodeRoot.label || "checkout"} is outside the lane-owned tree`);
	}
	return canonicalNode;
}

/** Re-resolves one runtime-state path, refusing symlinked components or escape from the checkout. */
function resolveRuntimeRemovalTarget(
	topRoot: CheckoutRoot,
	nodeRoot: CheckoutRoot,
	runtimePath: string,
): string | undefined {
	const canonicalNode = validateCheckoutContainment(topRoot, nodeRoot);
	const trimmed = runtimePath.replace(/[/\\]+$/, "");
	if (!trimmed || trimmed.startsWith("/") || trimmed.startsWith("\\"))
		throw new Error(`runtime state path ${runtimePath} is not relative to its checkout`);
	const segments = trimmed.split(/[\\/]/);
	if (segments.some((segment) => !segment || segment === "." || segment === ".."))
		throw new Error(`runtime state path ${runtimePath} escapes its checkout`);
	let current = nodeRoot.workTree;
	for (const segment of segments) {
		current = join(current, segment);
		let stat: ReturnType<typeof lstatSync>;
		try {
			stat = lstatSync(current);
		} catch (error) {
			const code = typeof error === "object" && error !== null && "code" in error ? error.code : undefined;
			if (code === "ENOENT" || code === "ENOTDIR") return undefined;
			throw new Error(
				`cannot inspect runtime state path ${runtimePath} in worktree ${topRoot.originalWorkTree}: ${sanitizeDiagnostic(diagnostic(error))}`,
			);
		}
		if (stat.isSymbolicLink())
			throw new Error(`runtime state path ${runtimePath} in worktree ${topRoot.originalWorkTree} traverses a symlink`);
	}
	let canonicalTarget: string;
	try {
		canonicalTarget = realpathSync(current);
	} catch (error) {
		const code = typeof error === "object" && error !== null && "code" in error ? error.code : undefined;
		if (code === "ENOENT" || code === "ENOTDIR") return undefined;
		throw new Error(
			`cannot resolve runtime state path ${runtimePath} in worktree ${topRoot.originalWorkTree}: ${sanitizeDiagnostic(diagnostic(error))}`,
		);
	}
	if (!pathWithin(canonicalTarget, canonicalNode))
		throw new Error(`runtime state path ${runtimePath} escapes its checkout`);
	if (!pathWithinAny(canonicalTarget, canonicalContainmentRoots(topRoot)))
		throw new Error(`runtime state path ${runtimePath} is outside the lane-owned tree`);
	return current;
}

/**
 * Deletes untracked gjc runtime state from a checkout so a non-forced `git worktree remove`
 * agrees with the dirty check, which discounts exactly these paths. Any non-runtime change
 * appearing after the earlier check refuses before removal so it is never deleted.
 */
async function removeGjcRuntimeState(root: CheckoutRoot, reportedPath = root.workTree): Promise<void> {
	const tree = await collectCheckoutTree(root);
	if (!tree.ok) throw new Error(`worktree cleanup failed: ${sanitizeDiagnostic(tree.reason)}`);
	const candidates: { readonly node: CheckoutRoot; readonly path: string }[] = [];
	const blockingIgnored: string[] = [];
	const blockingOther: string[] = [];
	for (const node of tree.nodes) {
		let worktreeStat: ReturnType<typeof lstatSync>;
		try {
			worktreeStat = lstatSync(node.root.workTree);
		} catch (error) {
			const code = typeof error === "object" && error !== null && "code" in error ? error.code : undefined;
			if (code === "ENOENT" || code === "ENOTDIR") continue;
			throw new Error(
				`cannot inspect worktree ${node.root.originalWorkTree}: ${sanitizeDiagnostic(diagnostic(error))}`,
			);
		}
		if (worktreeStat.isSymbolicLink() || !worktreeStat.isDirectory())
			throw new Error(`worktree ${node.root.originalWorkTree} is not a real directory`);
		validateCheckoutContainment(root, node.root);
		const status = await runCheckoutGit(node.root, [
			"status",
			"--porcelain=v1",
			"-z",
			"--ignored=traditional",
			"--untracked-files=all",
			"--ignore-submodules=all",
		]).catch((error: unknown) => ({
			exitCode: -1,
			stdout: "",
			stderr: sanitizeDiagnostic(diagnostic(error)),
		}));
		if (status.exitCode !== 0) throw new Error(status.stderr.trim() || `git status exited ${status.exitCode}`);
		const entries = status.stdout.split("\0");
		for (let index = 0; index < entries.length; index++) {
			const entry = entries[index];
			if (!entry) continue;
			const code = entry.slice(0, 2);
			if (code === "??" || code === "!!") {
				const path = entry.slice(3);
				const label = node.root.label ? `${node.root.label}/${path}` : path;
				if (gjcSessionRuntimePath(path)) {
					candidates.push({ node: node.root, path });
					continue;
				}
				if (code === "!!") blockingIgnored.push(label);
				else blockingOther.push(label);
				continue;
			}
			if (code.includes("R") || code.includes("C")) index++;
			blockingOther.push(node.root.label ? `${node.root.label}: ${entry}` : entry);
		}
	}
	if (blockingIgnored.length > 0) throw new Error(ignoredCleanupReason(blockingIgnored, reportedPath));
	if (blockingOther.length > 0) {
		const named = blockingOther.slice(0, 5).join(", ");
		const more = blockingOther.length > 5 ? `, and ${blockingOther.length - 5} more` : "";
		throw new Error(
			`checkout changed during cleanup: ${blockingOther.length} tracked or untracked change(s) in worktree ${reportedPath} appeared after the final check; kept the worktree: ${named}${more}`,
		);
	}
	if (candidates.length === 0) return;
	// Validate every planned removal before deleting any runtime state.
	for (const candidate of candidates) resolveRuntimeRemovalTarget(root, candidate.node, candidate.path);
	const writerRefusal = await drainWorktreeWriters(root.workTree, root.originalWorkTree);
	if (writerRefusal) throw new Error(writerRefusal);
	for (const candidate of candidates) {
		// Revalidate synchronously immediately before each removal; no writer can run between check and rm.
		const target = resolveRuntimeRemovalTarget(root, candidate.node, candidate.path);
		if (target !== undefined) await rm(target, { recursive: true, force: true });
	}
}

type CheckoutReadout =
	| { readonly ok: false; readonly reason: string }
	| { readonly ok: true; readonly changes: string[] };

async function readCheckoutNode(node: CheckoutTreeNode): Promise<CheckoutReadout> {
	let root: string;
	try {
		root = realpathSync(node.root.workTree);
	} catch (error) {
		const code = typeof error === "object" && error !== null && "code" in error ? error.code : undefined;
		if (code === "ENOENT" || code === "ENOTDIR") return { ok: true, changes: [] };
		return { ok: false, reason: diagnostic(error) };
	}
	let uninspectable: string | undefined;
	try {
		const probe = await runCheckoutGit(node.root, ["rev-parse", "--show-toplevel"]);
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
		status = await runCheckoutGit(node.root, [
			"status",
			"--porcelain=v1",
			"-z",
			"--untracked-files=all",
			"--ignore-submodules=all",
		]);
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

async function inspectCheckoutChanges(root: CheckoutRoot): Promise<CheckoutReadout> {
	const tree = await collectCheckoutTree(root);
	if (!tree.ok) return tree;
	const changes: string[] = [];
	for (const [index, node] of tree.nodes.entries()) {
		const readout = await readCheckoutNode(node);
		if (!readout.ok) return readout;
		if (index === 0) {
			changes.push(...readout.changes);
			continue;
		}
		const headResult = await runRepositoryGit(checkoutHandle(node.root), ["rev-parse", "--verify", "HEAD"]).catch(
			(error: unknown) => ({ exitCode: -1, stdout: "", stderr: sanitizeDiagnostic(diagnostic(error)) }),
		);
		const head = headResult.stdout.trim();
		if (headResult.exitCode !== 0 || !/^[0-9a-f]{40,64}$/.test(head))
			return {
				ok: false,
				reason: `submodule ${node.root.label} HEAD cannot be read: ${sanitizeDiagnostic(headResult.stderr.trim() || `git rev-parse exited ${headResult.exitCode}`)}`,
			};
		if (node.expectedHead !== undefined && head !== node.expectedHead) changes.push(`M ${node.root.label}`);
		for (const change of readout.changes) changes.push(`${node.root.label}: ${change}`);
	}
	return { ok: true, changes };
}

async function dirtyCheckoutRoot(root: CheckoutRoot, reportedRepo: string): Promise<string | undefined> {
	const readout = await inspectCheckoutChanges(root);
	if (!readout.ok) return `dirty checkout check failed at ${reportedRepo}: ${sanitizeDiagnostic(readout.reason)}`;
	if (readout.changes.length === 0) return undefined;
	return `dirty checkout at ${reportedRepo}: ${readout.changes.length} tracked or untracked change(s); commit or remove them before the lane is released or abandoned`;
}

/**
 * Re-checks the top worktree against its captured HEAD instead of the moving branch ref,
 * so an external branch update during cleanup is handled by the commit proof rather than
 * masquerading as a checkout file change. Nested repositories still use their own HEAD.
 */
async function dirtyCheckoutRootAtHead(
	root: CheckoutRoot,
	reportedRepo: string,
	head: string | undefined,
): Promise<string | undefined> {
	if (head === undefined) return await dirtyCheckoutRoot(root, reportedRepo);
	try {
		const tree = await collectCheckoutTree(root);
		if (!tree.ok) return `dirty checkout check failed at ${reportedRepo}: ${sanitizeDiagnostic(tree.reason)}`;
		const changes: string[] = [];
		const handle = checkoutHandle(root);
		for (const args of [
			["diff", "--ignore-submodules=all", "--name-only", "-z", head, "--"],
			["diff", "--ignore-submodules=all", "--cached", "--name-only", "-z", head, "--"],
		]) {
			const listed = await runRepositoryGit(handle, args).catch((error: unknown) => ({
				exitCode: -1,
				stdout: "",
				stderr: sanitizeDiagnostic(diagnostic(error)),
			}));
			if (listed.exitCode !== 0)
				return `dirty checkout check failed at ${reportedRepo}: ${sanitizeDiagnostic(listed.stderr.trim() || `git diff exited ${listed.exitCode}`)}`;
			for (const name of listed.stdout.split("\0")) if (name) changes.push(name);
		}
		const untracked = await runRepositoryGit(handle, ["ls-files", "--others", "--exclude-standard", "-z"]).catch(
			(error: unknown) => ({ exitCode: -1, stdout: "", stderr: sanitizeDiagnostic(diagnostic(error)) }),
		);
		if (untracked.exitCode !== 0)
			return `dirty checkout check failed at ${reportedRepo}: ${sanitizeDiagnostic(untracked.stderr.trim() || `git ls-files exited ${untracked.exitCode}`)}`;
		for (const name of untracked.stdout.split("\0")) {
			if (!name || gjcSessionRuntimePath(name)) continue;
			changes.push(name);
		}
		for (const node of tree.nodes.slice(1)) {
			const readout = await readCheckoutNode(node);
			if (!readout.ok) return `dirty checkout check failed at ${reportedRepo}: ${sanitizeDiagnostic(readout.reason)}`;
			const headResult = await runRepositoryGit(checkoutHandle(node.root), ["rev-parse", "--verify", "HEAD"]).catch(
				(error: unknown) => ({ exitCode: -1, stdout: "", stderr: sanitizeDiagnostic(diagnostic(error)) }),
			);
			const nestedHead = headResult.stdout.trim();
			if (headResult.exitCode !== 0 || !/^[0-9a-f]{40,64}$/.test(nestedHead))
				return `dirty checkout check failed at ${reportedRepo}: submodule ${node.root.label} HEAD cannot be read: ${sanitizeDiagnostic(headResult.stderr.trim() || `git rev-parse exited ${headResult.exitCode}`)}`;
			if (node.expectedHead !== undefined && nestedHead !== node.expectedHead) changes.push(`M ${node.root.label}`);
			for (const change of readout.changes) changes.push(`${node.root.label}: ${change}`);
		}
		if (changes.length === 0) return undefined;
		return `dirty checkout at ${reportedRepo}: ${changes.length} tracked or untracked change(s); commit or remove them before the lane is released or abandoned`;
	} catch (error) {
		return `dirty checkout check failed at ${reportedRepo}: ${sanitizeDiagnostic(diagnostic(error))}`;
	}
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
export async function dirtyCheckout(
	repo: string,
	reportedRepo = repo,
	ownedRoots: readonly string[] = [repo],
): Promise<string | undefined> {
	return await dirtyCheckoutRoot({ label: "", workTree: repo, originalWorkTree: repo, ownedRoots }, reportedRepo);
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

type WorktreeWriterScan =
	| { readonly ok: true; readonly pids: number[] }
	| { readonly ok: false; readonly reason: string };

const TASK_WRITER_DRAIN_MS = 2_000;

function spawnLsofWriterScan(root: string) {
	return Bun.spawn(["lsof", "-nP", "-t", "+D", root], {
		env: { ...process.env },
		stdout: "pipe",
		stderr: "pipe",
		detached: true,
	});
}

/** Runs lsof without blocking the event loop and kills its process group at the deadline. */
async function darwinLsofWriterScan(root: string, timeoutMs: number): Promise<WorktreeWriterScan> {
	if (timeoutMs <= 0) return { ok: false, reason: "lsof scan timed out before starting" };
	let child: ReturnType<typeof spawnLsofWriterScan>;
	try {
		child = spawnLsofWriterScan(root);
	} catch (error) {
		return { ok: false, reason: `cannot start lsof: ${sanitizeDiagnostic(diagnostic(error))}` };
	}
	let timer: ReturnType<typeof setTimeout> | undefined;
	const expired = new Promise<"timeout">((resolve) => {
		timer = setTimeout(() => resolve("timeout"), timeoutMs);
	});
	const completed = Promise.all([
		child.exited,
		new Response(child.stdout).text(),
		new Response(child.stderr).text(),
	]).then(([exitCode, stdout]) => ({ exitCode, stdout }));
	try {
		const outcome = await Promise.race([completed, expired]);
		if (outcome === "timeout") {
			killGroup(child.pid);
			await child.exited;
			completed.catch(() => undefined);
			return { ok: false, reason: `lsof timed out after ${timeoutMs}ms while inspecting ${root}` };
		}
		if (outcome.exitCode === 1) return { ok: true, pids: [] };
		if (outcome.exitCode !== 0) return { ok: false, reason: `lsof exited ${outcome.exitCode}` };
		const pids: number[] = [];
		for (const line of outcome.stdout.split(/\r?\n/)) {
			const pid = Number(line.trim());
			if (Number.isSafeInteger(pid) && pid > 0 && pid !== process.pid) pids.push(pid);
		}
		return { ok: true, pids };
	} finally {
		clearTimeout(timer);
	}
}

/**
 * Scans a Linux procfs tree asynchronously for processes holding cwd, open fds,
 * or memory mappings under `normalizedRoots`, checking `deadlineAt` between I/O
 * steps so the main event loop stays responsive (#1047).
 */
export async function scanLinuxProcWriters(
	normalizedRoots: readonly string[],
	deadlineAt: number,
	procRoot = "/proc",
	selfPid = process.pid,
): Promise<WorktreeWriterScan> {
	const affects = (candidate: string): boolean => {
		const target = candidate.endsWith(" (deleted)") ? candidate.slice(0, -" (deleted)".length) : candidate;
		return normalizedRoots.some((root) => pathWithin(target, root));
	};
	let entries: string[];
	try {
		entries = await readdir(procRoot);
	} catch (error) {
		return { ok: false, reason: `cannot read ${procRoot}: ${sanitizeDiagnostic(diagnostic(error))}` };
	}
	const matched = new Set<number>();
	for (const name of entries) {
		if (Date.now() >= deadlineAt) return { ok: false, reason: `writer scan timed out after ${TASK_WRITER_DRAIN_MS}ms` };
		if (!/^\d+$/.test(name)) continue;
		const pid = Number(name);
		if (!Number.isSafeInteger(pid) || pid <= 0 || pid === selfPid) continue;
		let found = false;
		try {
			if (affects(await readlink(join(procRoot, `${pid}`, "cwd")))) found = true;
		} catch {
			// The process exited or is not readable; neither is a writer we can fence.
		}
		if (!found) {
			if (Date.now() >= deadlineAt)
				return { ok: false, reason: `writer scan timed out after ${TASK_WRITER_DRAIN_MS}ms` };
			try {
				for (const fd of await readdir(join(procRoot, `${pid}`, "fd"))) {
					if (Date.now() >= deadlineAt)
						return { ok: false, reason: `writer scan timed out after ${TASK_WRITER_DRAIN_MS}ms` };
					try {
						if (affects(await readlink(join(procRoot, `${pid}`, "fd", fd)))) {
							found = true;
							break;
						}
					} catch {
						// An fd that vanished during the scan cannot still be a writer.
					}
				}
			} catch {
				// Unreadable fd table; rely on the next scan or fail closed there.
			}
		}
		if (!found) {
			if (Date.now() >= deadlineAt)
				return { ok: false, reason: `writer scan timed out after ${TASK_WRITER_DRAIN_MS}ms` };
			try {
				const maps = await readFile(join(procRoot, `${pid}`, "maps"), "utf8");
				for (const line of maps.split(/\r?\n/)) {
					const match = /^\S+\s+\S+\s+\S+\s+\S+\s+\S+\s+(.*)$/.exec(line);
					if (match?.[1] && affects(match[1].trim())) {
						found = true;
						break;
					}
				}
			} catch {
				// Maps are optional evidence; cwd and open files cover ordinary writers.
			}
		}
		if (found) matched.add(pid);
	}
	return { ok: true, pids: [...matched] };
}

async function scanWorktreeWriters(roots: readonly string[], deadlineAt: number): Promise<WorktreeWriterScan> {
	const normalizedRoots = roots.flatMap((root) => {
		try {
			return [realpathSync(root)];
		} catch {
			return [resolve(root)];
		}
	});
	if (process.platform === "linux") return await scanLinuxProcWriters(normalizedRoots, deadlineAt);
	if (process.platform === "darwin") {
		const matched = new Set<number>();
		for (const root of normalizedRoots) {
			const remaining = deadlineAt - Date.now();
			if (remaining <= 0) return { ok: false, reason: `writer scan timed out after ${TASK_WRITER_DRAIN_MS}ms` };
			const result = await darwinLsofWriterScan(root, remaining);
			if (!result.ok) return result;
			for (const pid of result.pids) matched.add(pid);
		}
		return { ok: true, pids: [...matched] };
	}
	return { ok: false, reason: `active worktree process inspection is unavailable on ${process.platform}` };
}

/** Waits briefly for task-owned processes still holding the fenced checkout, then refuses deletion. */
async function drainWorktreeWriters(fencedPath: string, originalPath: string): Promise<string | undefined> {
	const deadline = Date.now() + TASK_WRITER_DRAIN_MS;
	while (true) {
		const scan = await scanWorktreeWriters([fencedPath, originalPath], deadline);
		if (!scan.ok) return `could not verify task writers left the worktree: ${sanitizeDiagnostic(scan.reason)}`;
		if (scan.pids.length === 0) return undefined;
		if (Date.now() >= deadline)
			return `task process(es) ${scan.pids.join(", ")} still reference the worktree; kept the checkout`;
		await Bun.sleep(25);
	}
}

function diagnostic(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}
