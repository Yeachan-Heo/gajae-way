import { createHash } from "node:crypto";
import { constants, existsSync, lstatSync, realpathSync, rmSync, type Stats, statfsSync, statSync } from "node:fs";
import { lstat, mkdir, mkdtemp, open, readdir, readFile, readlink, rename, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import { acquirePathGuard, type PathGuard } from "@gajae-gateway/home";
import type { LogLevel } from "@gajae-gateway/log";
import { type LaneCapacityDetail, ProtocolError } from "@gajae-gateway/protocol";
import { type LaneJobRecord, parseLaneJobRecord } from "@gajae-gateway/subsession";
import {
	DEFAULT_WORK_ATTEMPT_ENDED_RECLAIM_AFTER_MS,
	DEFAULT_WORK_DONE_RECLAIM_GRACE_MS,
	DEFAULT_WORK_IDLE_RETIRE_MS,
	DEFAULT_WORK_LOW_DISK_FREE_BYTES,
	DEFAULT_WORK_LOW_DISK_FREE_RATIO,
	DEFAULT_WORK_MAX_LANES,
} from "../config";
import type { Store } from "../store";
import { credentialFreeIntegrationUrl, integrationProofUrl, runGit } from "./git-command";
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
const UNPROVEN_END_STATES = new Set(["attempt_ended", "terminal_uncertain", "terminal_missing_receipt", "failed"]);
/** Deadline for the fresh-remote fetch that proves a lane's work landed on its integration base. */
const RECLAIM_REMOTE_FETCH_TIMEOUT_MS = 10_000;
/** Strict byte cap for proof Git output; exceeding it fails closed and retains the worktree. */
const RECLAIM_PROOF_MAX_OUTPUT_BYTES = 4 * 1024 * 1024;
/** Hard object-storage cap for the proof fetch's disposable repository; exceeding it retains the lane. */
const RECLAIM_PROOF_MAX_FETCH_BYTES = 64 * 1024 * 1024;
/** Shared bounds for direct raw worktree reads; exhaustion fails closed and retains the worktree. */
const RECLAIM_WORKTREE_MAX_BYTES = 16 * 1024 * 1024;
const RECLAIM_WORKTREE_MAX_ENTRIES = 20_000;
const RECLAIM_WORKTREE_BUDGET_MS = 2_000;
/** Do not repeat an expensive cleanliness/landing proof for an unchanged retained candidate every tick. */
const RECLAIM_PROOF_RETRY_MS = 5 * 60_000;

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

/** A reclaim intent authorizes grace bypass and crash finalization only for its exact record snapshot. */
function currentReclaimIntent(record: LaneJobRecord): { readonly headSha: string } | undefined {
	if (
		record.reclaimIntentAt === undefined ||
		record.reclaimHeadSha === undefined ||
		record.reclaimIntentState !== record.state ||
		record.reclaimIntentUpdatedAt !== record.updatedAt
	)
		return undefined;
	return { headSha: record.reclaimHeadSha };
}

function reclaimSnapshotKey(record: LaneJobRecord): string {
	return JSON.stringify([
		record.jobId,
		record.state,
		record.updatedAt,
		record.integrationRef ?? null,
		record.baselineSha ?? null,
		record.reclaimIntentAt ?? null,
		record.reclaimIntentState ?? null,
		record.reclaimIntentUpdatedAt ?? null,
		record.reclaimHeadSha ?? null,
		record.doneHeadSha ?? null,
		record.lane.branch,
		record.lane.worktreePath,
		record.lane.repositoryPath ?? null,
		record.attempts.map((attempt) => `${attempt.opRef}:${attempt.endedAt ?? ""}`),
	]);
}

interface ReclaimOutcome {
	readonly reclaimed: boolean;
	readonly eligible: boolean;
	readonly bytes: number;
	readonly dirty: boolean;
	readonly unprovenLanding: boolean;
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
	/** Service checkout that managed worktrees must never resolve inside. */
	readonly serviceDirectory?: string;
	readonly maxLanes?: number;
	readonly idleRetireMs?: number;
	readonly doneReclaimGraceMs?: number;
	readonly attemptEndedReclaimAfterMs?: number;
	readonly lowDiskFreeBytes?: number;
	readonly lowDiskFreeRatio?: number;
	readonly proofFetchMaxBytes?: number;
	readonly censusMaxEntries?: number;
	readonly statfs?: (path: string) => { blocks: number; bavail: number; bsize: number };
	readonly now?: () => number;
	readonly log?: (line: string, level?: LogLevel) => void;
	/** Process-wide sweep read bound shared with the other sweep drivers; a private one when omitted. */
	readonly sweep?: SweepLimiter;
}

export interface LaneDiskSnapshot {
	readonly path: string;
	/** Allocated bytes below `path/lanes`; null when the walk failed. */
	readonly totalBytes: number | null;
	/** Bytes still eligible for safe reclamation after the latest pass. */
	readonly reclaimableBytes: number | null;
	readonly filesystemFreeBytes: number | null;
	readonly filesystemTotalBytes: number | null;
	readonly dirtyAttemptEnded: number;
	/** Clean stale `attempt_ended` lanes retained because integration-base landing is not proven; not a push-state claim. */
	readonly unprovenLandingAttemptEnded: number;
	readonly lowFreeDisk: boolean;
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
	readonly #serviceDirectory: string | undefined;
	readonly maxLanes: number;
	readonly idleRetireMs: number;
	readonly #now: () => number;
	readonly #log: (line: string, level?: LogLevel) => void;
	#recoveryGate?: () => Promise<void>;
	#capacityReleased?: () => void;
	#forceRetireSettlement?: ForceRetireSettlement;
	#stopped = false;
	readonly #mutations = new Set<Promise<unknown>>();
	readonly #doneReclaimGraceMs: number;
	readonly #attemptEndedReclaimAfterMs: number;
	readonly #lowDiskFreeBytes: number;
	readonly #lowDiskFreeRatio: number;
	readonly #proofFetchMaxBytes: number;
	readonly #censusMaxEntries: number;
	readonly #statfs: NonNullable<LaneGovernorOptions["statfs"]>;
	#laneDiskSnapshot: LaneDiskSnapshot | null = null;
	#reclaimPass: Promise<number> | undefined;
	#fenceRecoveryPass: Promise<number> | undefined;
	readonly #reclaimMemo = new Map<
		string,
		{ readonly snapshotKey: string; readonly retryAt: number; readonly outcome: ReclaimOutcome }
	>();

	constructor(options: LaneGovernorOptions) {
		this.#database = options.database;
		this.#port = options.sessionPort;
		this.#censusMaxEntries = positiveInteger(options.censusMaxEntries, CENSUS_MAX_ENTRIES, "censusMaxEntries");
		this.#statfs = options.statfs ?? statfsSync;
		this.#sweep = options.sweep ?? new SweepLimiter();
		this.#laneRoot = options.laneRoot === undefined ? undefined : resolve(options.laneRoot);
		this.#serviceDirectory =
			options.serviceDirectory === undefined ? undefined : canonicalPathIncludingMissing(options.serviceDirectory);
		this.maxLanes = positiveInteger(options.maxLanes, DEFAULT_WORK_MAX_LANES, "maxLanes");
		this.idleRetireMs = positiveInteger(options.idleRetireMs, DEFAULT_WORK_IDLE_RETIRE_MS, "idleRetireMs");
		this.#doneReclaimGraceMs = positiveInteger(
			options.doneReclaimGraceMs,
			DEFAULT_WORK_DONE_RECLAIM_GRACE_MS,
			"doneReclaimGraceMs",
		);
		this.#attemptEndedReclaimAfterMs = positiveInteger(
			options.attemptEndedReclaimAfterMs,
			DEFAULT_WORK_ATTEMPT_ENDED_RECLAIM_AFTER_MS,
			"attemptEndedReclaimAfterMs",
		);
		this.#lowDiskFreeBytes = positiveInteger(
			options.lowDiskFreeBytes,
			DEFAULT_WORK_LOW_DISK_FREE_BYTES,
			"lowDiskFreeBytes",
		);
		this.#lowDiskFreeRatio = options.lowDiskFreeRatio ?? DEFAULT_WORK_LOW_DISK_FREE_RATIO;
		if (!Number.isFinite(this.#lowDiskFreeRatio) || this.#lowDiskFreeRatio <= 0 || this.#lowDiskFreeRatio > 1)
			throw new RangeError("lowDiskFreeRatio must be greater than 0 and at most 1");
		this.#proofFetchMaxBytes = positiveInteger(
			options.proofFetchMaxBytes,
			RECLAIM_PROOF_MAX_FETCH_BYTES,
			"proofFetchMaxBytes",
		);
		this.#now = options.now ?? (() => Date.now());
		this.#log = options.log ?? ((line, level) => console[level ?? "info"](line));
	}

	get laneDiskSnapshot(): LaneDiskSnapshot | null {
		return this.#laneDiskSnapshot;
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
			// Clearing the binding or deleting the worktree requires positive proof
			// that the exact session host and its writer jobs/descendants are gone;
			// broker liveness=false/disowned alone can leave a live host process.
			if (!(await probe(() => this.#sessionWritersExcluded(this.#laneSessionIds(record, lane.sessionId), repo)))) {
				this.#log(
					`lane_retire_refused name=${name} session=${lane.sessionId} reason=session_writers_not_excluded`,
					"warn",
				);
				return { retired: false, sessionKey, reason: "session host or writers are not proven exited" };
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
			// Only a non-forced operator retirement (no sweep nomination) deletes the
			// runtime-created worktree and branch. Unattended sweep/force retirement keeps
			// the durable lane path and its unpushed commits resumable.
			const repositoryPath = record?.lane.repositoryPath ?? record?.lane.repository;
			if (!expected && record?.lane.worktreePath && repositoryPath) {
				try {
					await this.#cleanupWorktree(
						name,
						lane.sessionId,
						record.lane.worktreePath,
						repositoryPath,
						record.lane.repositoryPath !== undefined,
					);
				} catch (error) {
					const detail = sanitizeDiagnostic(error instanceof Error ? error.message : String(error));
					this.#log(`lane_worktree_cleanup_failed name=${name} session=${lane.sessionId} reason=${detail}`, "error");
					return { retired: false, sessionKey, reason: `worktree cleanup failed: ${detail}` };
				}
			}

			this.#database.transaction((tx) => this.#database.bindings.rotateEpoch(tx, sessionKey));
			this.#capacityReleased?.();
			this.#log(`lane_retired name=${name} session=${lane.sessionId} reason=${reason} closed=${closed}`, "info");
			return { retired: true, sessionKey, sessionId: lane.sessionId, closed };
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

	/** Removes only stale, terminal, gateway-managed worktrees under the existing maintenance tick. */
	reclaimTerminalWorktrees(now = this.#now()): Promise<number> {
		if (this.#stopped || this.#laneRoot === undefined) return Promise.resolve(0);
		if (this.#reclaimPass) return this.#reclaimPass;
		const task = this.#reclaimTerminalWorktrees(now);
		this.#reclaimPass = task;
		this.#mutations.add(task);
		void task.then(
			() => {
				this.#mutations.delete(task);
				if (this.#reclaimPass === task) this.#reclaimPass = undefined;
			},
			() => {
				this.#mutations.delete(task);
				if (this.#reclaimPass === task) this.#reclaimPass = undefined;
			},
		);
		return task;
	}

	/** Restores modes journaled by an interrupted fence before any resume or reclaim step. */
	recoverFenceJournals(): Promise<number> {
		if (this.#stopped || this.#laneRoot === undefined) return Promise.resolve(0);
		if (this.#fenceRecoveryPass) return this.#fenceRecoveryPass;
		const task = this.#recoverFenceJournals();
		this.#fenceRecoveryPass = task;
		this.#mutations.add(task);
		void task.then(
			() => {
				this.#mutations.delete(task);
				if (this.#fenceRecoveryPass === task) this.#fenceRecoveryPass = undefined;
			},
			() => {
				this.#mutations.delete(task);
				if (this.#fenceRecoveryPass === task) this.#fenceRecoveryPass = undefined;
			},
		);
		return task;
	}

	async #recoverFenceJournals(): Promise<number> {
		const laneRoot = this.#laneRoot;
		if (!laneRoot) return 0;
		const directory = reclaimFenceJournalDirectory(laneRoot);
		let entries: string[];
		try {
			entries = await readdir(directory);
		} catch (error) {
			if (isMissingPath(error)) return 0;
			throw error;
		}
		let restored = 0;
		let failure: string | undefined;
		for (const entry of entries) {
			if (!entry.endsWith(RECLAIM_FENCE_JOURNAL_SUFFIX)) continue;
			const stem = entry.slice(0, -RECLAIM_FENCE_JOURNAL_SUFFIX.length);
			const name = managedLaneNameFromDirectory(stem);
			if (name === undefined) continue;
			const worktreePath = managedLaneWorktreePath(laneRoot, name);
			const journalPath = join(directory, entry);
			const outcome = await this.#port.runExclusive(workSessionKey(name), async () => {
				if (this.#stopped) return "stopped" as const;
				return restoreFenceJournal(journalPath, worktreePath);
			});
			if (outcome === "stopped") break;
			if (outcome === "missing") continue;
			if (outcome === "invalid") {
				this.#log(`lane_reclaim_fence_journal_invalid name=${name}`, "error");
				failure ??= `lane ${name} has an invalid worktree fence journal`;
				continue;
			}
			if (outcome === "failed") {
				this.#log(`lane_reclaim_fence_restore_failed name=${name}`, "warn");
				failure ??= `lane ${name} worktree fence restore failed`;
				continue;
			}
			this.#log(`lane_reclaim_fence_restored name=${name}`, "info");
			restored++;
		}
		if (failure !== undefined) throw new Error(failure);
		return restored;
	}

	async #reclaimTerminalWorktrees(now: number): Promise<number> {
		const laneRoot = this.#laneRoot;
		if (!laneRoot || this.#stopped) return 0;
		await this.recoverFenceJournals();
		if (this.#stopped) return 0;
		const lanesPath = join(laneRoot, "lanes");
		const eligiblePaths: string[] = [];
		const seenNames = new Set<string>();
		let dirtyAttemptEnded = 0;
		let unprovenLandingAttemptEnded = 0;
		let reclaimed = 0;
		const skipped: ReclaimOutcome = {
			reclaimed: false,
			eligible: false,
			bytes: 0,
			dirty: false,
			unprovenLanding: false,
		};
		for (const row of this.#database.work.laneJobRows()) {
			if (!row.lane_key.startsWith("work-")) continue;
			const name = row.lane_key.slice("work-".length);
			if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(name)) continue;
			seenNames.add(name);
			if (this.#stopped) break;
			try {
				let cacheable = false;
				let candidateSnapshotKey: string | undefined;
				const outcome = await this.#port.runExclusive(workSessionKey(name), async () => {
					if (this.#stopped || this.#database.bindings.isQuarantined("work", laneJobIdentity(name).jobId))
						return skipped;
					const record = this.#job(name);
					if (!record || record === "corrupt" || record.reclaimedAt !== undefined) return skipped;
					const reclaimIntent = currentReclaimIntent(record);
					const graceMs =
						record.state === "done"
							? this.#doneReclaimGraceMs
							: record.state === "attempt_ended"
								? this.#attemptEndedReclaimAfterMs
								: undefined;
					const graceExpired = graceMs !== undefined && now - Date.parse(record.updatedAt) >= graceMs;
					if (graceMs === undefined || (reclaimIntent === undefined && !graceExpired)) return skipped;
					if (record.attempts.some((attempt) => attempt.endedAt === undefined)) {
						this.#log(`lane_reclaim_skipped name=${name} reason=attempt_open`, "warn");
						return skipped;
					}
					if (this.activeLanes().some((lane) => lane.name === name)) {
						this.#log(`lane_reclaim_skipped name=${name} reason=live`, "info");
						return skipped;
					}
					const repositoryPath = record.lane.repositoryPath;
					const worktreePath = record.lane.worktreePath;
					if (!repositoryPath || !this.#managedLanePaths(name, record)) {
						this.#log(`lane_reclaim_skipped name=${name} reason=unmanaged_path`, "warn");
						return skipped;
					}
					try {
						assertManagedRepositoryPath(laneRoot, name, repositoryPath);
						assertManagedWorktreeLocation(laneRoot, name, worktreePath, this.#serviceDirectory);
					} catch (error) {
						this.#log(
							`lane_reclaim_skipped name=${name} reason=path_validation detail=${sanitizeDiagnostic(diagnostic(error))}`,
							"warn",
						);
						return skipped;
					}
					const snapshotKey = reclaimSnapshotKey(record);
					candidateSnapshotKey = snapshotKey;
					const memo = this.#reclaimMemo.get(name);
					if (memo?.snapshotKey === snapshotKey && now < memo.retryAt) return memo.outcome;
					if (memo) this.#reclaimMemo.delete(name);
					if (!existsSync(worktreePath)) {
						// A missing worktree's per-worktree index may be the only record of
						// staged work. Only a persisted reclaim intent that names the exact
						// proven HEAD can finalize an already-authorized removal; its branch
						// must still point at that commit. Without that identity proof the
						// registration and index are preserved for manual recovery.
						if (reclaimIntent === undefined) {
							this.#log(`lane_reclaim_skipped name=${name} reason=missing_worktree_needs_recovery`, "warn");
							return skipped;
						}
						let gitHome: string | undefined;
						let branchGuard: PathGuard | undefined;
						try {
							gitHome = await mkdtemp(join(tmpdir(), "lane-reclaim-git-"));
							const env = isolatedGitEnv(gitHome);
							branchGuard = await acquirePathGuard(branchRefLockPath(repositoryPath, record.lane.branch));
							if (!branchGuard) {
								this.#log(`lane_reclaim_skipped name=${name} reason=git_locked`, "warn");
								return skipped;
							}
							const branchHead = await isolatedRunGit(
								["rev-parse", "--verify", "--quiet", `refs/heads/${record.lane.branch}^{commit}`],
								{ cwd: repositoryPath, env },
							);
							if (branchHead.exitCode !== 0 || branchHead.stdout.trim() !== reclaimIntent.headSha) {
								this.#log(`lane_reclaim_skipped name=${name} reason=missing_worktree_identity_changed`, "warn");
								return skipped;
							}
							const quarantinePath = reclaimQuarantinePath(worktreePath);
							let quarantineInfo: Awaited<ReturnType<typeof lstat>> | undefined;
							try {
								quarantineInfo = await lstat(quarantinePath);
							} catch (error) {
								if (!isMissingPath(error)) throw error;
							}
							if (quarantineInfo !== undefined) {
								if (!quarantineInfo.isDirectory() || quarantineInfo.isSymbolicLink()) {
									this.#log(`lane_reclaim_failed name=${name} reason=worktree_quarantine_invalid`, "error");
									return skipped;
								}
							}
							let worktreeRegistered: boolean;
							try {
								worktreeRegistered = !(await worktreeIsUnregistered(repositoryPath, worktreePath, env));
							} catch (error) {
								this.#log(
									`lane_reclaim_failed name=${name} reason=git_worktree_verify_failed detail=${sanitizeDiagnostic(diagnostic(error))}`,
									"error",
								);
								return skipped;
							}
							const restoreQuarantine = async (): Promise<void> => {
								// Restoring without a Git worktree registration would leave a
								// checkout whose .git pointer is dangling; never do that.
								if (!worktreeRegistered || quarantineInfo === undefined || existsSync(worktreePath)) return;
								try {
									await rename(quarantinePath, worktreePath);
								} catch (error) {
									this.#log(
										`lane_reclaim_failed name=${name} reason=worktree_restore_failed detail=${sanitizeDiagnostic(diagnostic(error))}`,
										"error",
									);
								}
							};
							// Positive writer exclusion and a fresh content/index revalidation
							// are required before crash-finalization deletes quarantined bytes.
							if (
								!(await this.#sessionWritersExcluded(this.#laneSessionIds(record), worktreePath, [
									worktreePath,
									quarantinePath,
								]))
							) {
								this.#log(`lane_reclaim_skipped name=${name} reason=session_writers_not_excluded`, "warn");
								await restoreQuarantine();
								return skipped;
							}
							if (quarantineInfo !== undefined) {
								const quarantineBudget = new ReclaimWorktreeBudget();
								if (!worktreeRegistered) {
									// Crash after `git worktree remove` removed the admin registration but
									// before the quarantined bytes were deleted: the .git pointer is gone,
									// so Git cleanliness cannot run. Finish the already-proven clean
									// reclaim only when the raw bytes still match the persisted HEAD.
									const bytes = await quarantinedWorktreeBytesMatchCommit(
										quarantinePath,
										repositoryPath,
										reclaimIntent.headSha,
										quarantineBudget,
									);
									if (bytes.status === "error") {
										this.#log(`lane_reclaim_skipped name=${name} reason=git_status_failed`, "warn");
										return skipped;
									}
									if (bytes.status === "exhausted") {
										this.#log(
											`lane_reclaim_skipped name=${name} reason=cleanliness_budget_exhausted detail=${bytes.detail}`,
											"warn",
										);
										return skipped;
									}
									if (bytes.status === "dirty") {
										this.#log(`lane_reclaim_skipped name=${name} reason=dirty`, "warn");
										return skipped;
									}
								} else {
									const quarantineCleanliness = await independentWorktreeCleanliness(
										quarantinePath,
										repositoryPath,
										quarantineBudget,
									);
									if (quarantineCleanliness.status === "error") {
										this.#log(`lane_reclaim_skipped name=${name} reason=git_status_failed`, "warn");
										await restoreQuarantine();
										return skipped;
									}
									if (quarantineCleanliness.status === "exhausted") {
										this.#log(
											`lane_reclaim_skipped name=${name} reason=cleanliness_budget_exhausted detail=${quarantineCleanliness.detail}`,
											"warn",
										);
										await restoreQuarantine();
										return skipped;
									}
									if (quarantineCleanliness.status === "dirty") {
										this.#log(`lane_reclaim_skipped name=${name} reason=dirty`, "warn");
										await restoreQuarantine();
										return skipped;
									}
									if (quarantineCleanliness.headSha !== reclaimIntent.headSha) {
										this.#log(`lane_reclaim_skipped name=${name} reason=missing_worktree_identity_changed`, "warn");
										await restoreQuarantine();
										return skipped;
									}
								}
								try {
									await rm(quarantinePath, { recursive: true, force: true });
								} catch (error) {
									this.#log(
										`lane_reclaim_failed name=${name} reason=worktree_quarantine_remove_failed detail=${sanitizeDiagnostic(diagnostic(error))}`,
										"error",
									);
									return skipped;
								}
								if (existsSync(quarantinePath)) {
									this.#log(`lane_reclaim_failed name=${name} reason=worktree_quarantine_remains`, "error");
									return skipped;
								}
							}
							let stillRegistered = !(await worktreeIsUnregistered(repositoryPath, worktreePath, env));
							// If stale registration remains after external deletion (interrupted git worktree remove),
							// prune it and verify it was unregistered.
							if (stillRegistered) {
								const pruneResult = await isolatedRunGit(["worktree", "prune"], {
									cwd: repositoryPath,
									env,
								});
								if (pruneResult.exitCode !== 0) {
									this.#log(
										`lane_reclaim_failed name=${name} reason=git_worktree_prune_failed detail=${sanitizeDiagnostic(pruneResult.stderr.trim() || "unknown error")}`,
										"error",
									);
									return skipped;
								}
								stillRegistered = !(await worktreeIsUnregistered(repositoryPath, worktreePath, env));
								if (stillRegistered) {
									this.#log(
										`lane_reclaim_failed name=${name} reason=missing_worktree_still_registered_after_prune`,
										"error",
									);
									return skipped;
								}
							}
							if (!this.#markReclaimed(name, record, now)) {
								this.#log(`lane_reclaim_failed name=${name} reason=job_changed_after_remove`, "error");
								return skipped;
							}
							this.#log(
								`lane_worktree_reclaimed name=${name} state=${record.state} reclaimed_at=${new Date(now).toISOString()}`,
								"info",
							);
							return { reclaimed: true, eligible: true, bytes: 0, dirty: false, unprovenLanding: false };
						} catch (error) {
							this.#log(
								`lane_reclaim_failed name=${name} reason=git_worktree_verify_failed detail=${sanitizeDiagnostic(diagnostic(error))}`,
								"error",
							);
							return skipped;
						} finally {
							await branchGuard?.release();
							if (gitHome !== undefined) await rm(gitHome, { recursive: true, force: true });
						}
					}
					// Lock the worktree HEAD and lane branch before reading or proving HEAD so
					// an external Git writer cannot commit a new unmerged HEAD between proof
					// and removal.
					let gitHome: string | undefined;
					let guard: Awaited<ReturnType<typeof acquireWorktreeWriterGuard>> | undefined;
					try {
						gitHome = await mkdtemp(join(tmpdir(), "lane-reclaim-git-"));
						const env = isolatedGitEnv(gitHome);
						guard = await acquireWorktreeWriterGuard(worktreePath, repositoryPath, record.lane.branch, env);
						if (!guard.ok) {
							this.#log(
								`lane_reclaim_skipped name=${name} reason=${guard.reason === "locked" ? "git_locked" : "git_status_failed"}`,
								"warn",
							);
							return skipped;
						}
						// Never trust the worker-controlled index, filters, attributes, or index
						// flags: compare the raw worktree against HEAD without invoking filters.
						const worktreeBudget = new ReclaimWorktreeBudget();
						const cleanliness = await independentWorktreeCleanliness(worktreePath, repositoryPath, worktreeBudget);
						if (cleanliness.status === "error") {
							this.#log(`lane_reclaim_skipped name=${name} reason=git_status_failed`, "warn");
							return skipped;
						}
						if (cleanliness.status === "exhausted") {
							this.#log(
								`lane_reclaim_skipped name=${name} reason=cleanliness_budget_exhausted detail=${cleanliness.detail}`,
								"warn",
							);
							cacheable = true;
							return skipped;
						}
						if (cleanliness.status === "dirty") {
							this.#log(`lane_reclaim_skipped name=${name} reason=dirty`, "warn");
							cacheable = true;
							return {
								reclaimed: false,
								eligible: false,
								bytes: 0,
								dirty: record.state === "attempt_ended",
								unprovenLanding: false,
							};
						}
						const headSha = cleanliness.headSha;
						// Prove the lane's durable work branch, not just whatever commit is
						// currently checked out: a worktree parked on the baseline or detached
						// must not authorize removing an unlanded branch tip.
						const branchTip = await resolveLaneBranchTip(record.lane.branch, repositoryPath, env);
						if (branchTip === undefined) {
							this.#log(`lane_reclaim_skipped name=${name} reason=lane_branch_unresolved`, "warn");
							return skipped;
						}
						if (branchTip !== headSha) {
							this.#log(`lane_reclaim_skipped name=${name} reason=lane_branch_head_mismatch`, "warn");
							return skipped;
						}
						if (reclaimIntent !== undefined && !graceExpired && branchTip !== reclaimIntent.headSha) {
							this.#log(`lane_reclaim_skipped name=${name} reason=reclaim_intent_head_changed`, "warn");
							return skipped;
						}
						const needsLandingProof =
							record.state === "attempt_ended" || (record.state === "done" && record.doneHeadSha !== headSha);
						if (needsLandingProof) {
							// A lane is reclaimable-as-merged only when its work provably landed on
							// the integration base (issuecomment-6960912321): see #laneMergedIntoBase.
							// A done lane whose clean HEAD moved past its green-checked SHA (or a
							// legacy done record with no recorded SHA) gets the same proof before
							// removal, so a local commit made after completion is never stranded.
							const merged = await this.#laneMergedIntoBase(name, record, headSha, repositoryPath);
							if (!merged.ok) {
								this.#log(`lane_reclaim_skipped name=${name} reason=${merged.reason}`, "warn");
								cacheable = true;
								return {
									reclaimed: false,
									eligible: false,
									bytes: 0,
									dirty: false,
									unprovenLanding: record.state === "attempt_ended",
								};
							}
						}
						const filterOverrides = await worktreeFilterOverrides(worktreePath, env);
						if (filterOverrides === undefined) {
							this.#log(`lane_reclaim_skipped name=${name} reason=git_config_unreadable`, "warn");
							return skipped;
						}
						// Make tracked files read-only as a best-effort pre-filter, then move the
						// whole worktree off its path before the final verification. Clearing write
						// bits alone cannot exclude a same-UID writer that chmods and rewrites a
						// tracked file while assume-unchanged/skip-worktree hides it from Git
						// status; the atomic path cutover makes path-based writes fail, and the
						// post-move raw scan re-checks the bytes underneath the quarantined path.
						const fenceJournalPath = reclaimFenceJournalPath(laneRoot, worktreePath);
						const fenced = await fenceWorktreeWrites(worktreePath, fenceJournalPath);
						if (fenced === undefined) {
							this.#log(`lane_reclaim_skipped name=${name} reason=worktree_fence_failed`, "warn");
							return skipped;
						}
						let quarantinePath: string | undefined;
						let restoreOnExit = true;
						try {
							// Re-check immediately before deletion and require the proven HEAD to
							// still be the worktree HEAD.
							const finalCleanliness = await independentWorktreeCleanliness(
								worktreePath,
								repositoryPath,
								worktreeBudget,
							);
							if (finalCleanliness.status === "error") {
								this.#log(`lane_reclaim_skipped name=${name} reason=git_status_failed`, "warn");
								return skipped;
							}
							if (finalCleanliness.status === "exhausted") {
								this.#log(
									`lane_reclaim_skipped name=${name} reason=cleanliness_budget_exhausted detail=${finalCleanliness.detail}`,
									"warn",
								);
								cacheable = true;
								return skipped;
							}
							if (finalCleanliness.status === "dirty") {
								this.#log(`lane_reclaim_skipped name=${name} reason=dirty`, "warn");
								cacheable = true;
								return {
									reclaimed: false,
									eligible: false,
									bytes: 0,
									dirty: record.state === "attempt_ended",
									unprovenLanding: false,
								};
							}
							if (finalCleanliness.headSha !== headSha) {
								this.#log(`lane_reclaim_skipped name=${name} reason=git_head_changed`, "warn");
								return skipped;
							}
							const finalBranchTip = await resolveLaneBranchTip(record.lane.branch, repositoryPath, env);
							if (finalBranchTip !== branchTip) {
								this.#log(`lane_reclaim_skipped name=${name} reason=lane_branch_head_changed`, "warn");
								return skipped;
							}
							const candidateQuarantine = reclaimQuarantinePath(worktreePath);
							if (existsSync(candidateQuarantine)) {
								this.#log(`lane_reclaim_skipped name=${name} reason=worktree_quarantine_exists`, "warn");
								return skipped;
							}
							// Persist the snapshot-bound intent before the path cutover so a crash
							// after quarantine can never strand the checkout without recovery proof.
							if (!this.#markReclaimIntent(name, record, now, branchTip)) {
								this.#log(`lane_reclaim_failed name=${name} reason=job_changed_after_intent`, "error");
								return skipped;
							}
							try {
								await rename(worktreePath, candidateQuarantine);
							} catch (error) {
								this.#log(
									`lane_reclaim_skipped name=${name} reason=worktree_move_failed detail=${sanitizeDiagnostic(diagnostic(error))}`,
									"warn",
								);
								return skipped;
							}
							quarantinePath = candidateQuarantine;
							// Positively exclude the exact session host and its writer
							// jobs/descendants; broker liveness alone is not process-exit proof.
							if (
								!(await this.#sessionWritersExcluded(this.#laneSessionIds(record), worktreePath, [
									worktreePath,
									quarantinePath,
								]))
							) {
								this.#log(`lane_reclaim_skipped name=${name} reason=session_writers_not_excluded`, "warn");
								return skipped;
							}
							// The original worktree path no longer exists; re-verify the raw bytes
							// underneath the quarantined path AFTER writer exclusion. Any write
							// that raced earlier scans, including chmod plus hidden-index-flag
							// edits, is detected here and the worktree is moved back and retained.
							const movedCleanliness = await independentWorktreeCleanliness(
								quarantinePath,
								repositoryPath,
								worktreeBudget,
							);
							if (movedCleanliness.status === "error") {
								this.#log(`lane_reclaim_skipped name=${name} reason=git_status_failed`, "warn");
								return skipped;
							}
							if (movedCleanliness.status === "exhausted") {
								this.#log(
									`lane_reclaim_skipped name=${name} reason=cleanliness_budget_exhausted detail=${movedCleanliness.detail}`,
									"warn",
								);
								cacheable = true;
								return skipped;
							}
							if (movedCleanliness.status === "dirty") {
								this.#log(`lane_reclaim_skipped name=${name} reason=dirty`, "warn");
								cacheable = true;
								return {
									reclaimed: false,
									eligible: false,
									bytes: 0,
									dirty: record.state === "attempt_ended",
									unprovenLanding: false,
								};
							}
							if (movedCleanliness.headSha !== headSha) {
								this.#log(`lane_reclaim_skipped name=${name} reason=git_head_changed`, "warn");
								return skipped;
							}
							const movedBranchTip = await resolveLaneBranchTip(record.lane.branch, repositoryPath, env);
							if (movedBranchTip !== branchTip) {
								this.#log(`lane_reclaim_skipped name=${name} reason=lane_branch_head_changed`, "warn");
								return skipped;
							}
							if (existsSync(worktreePath)) {
								this.#log(`lane_reclaim_failed name=${name} reason=worktree_remains`, "error");
								return skipped;
							}
							const removed = await isolatedRunGit([...filterOverrides, "worktree", "remove", "--", worktreePath], {
								cwd: repositoryPath,
								env,
							});
							if (removed.exitCode !== 0) {
								const detail = sanitizeDiagnostic(removed.stderr.trim() || "unknown error");
								this.#log(
									`lane_reclaim_failed name=${name} reason=git_worktree_remove_failed detail=${detail}`,
									"error",
								);
								cacheable = true;
								return skipped;
							}
							// Git removed only the registration (the original path is absent);
							// the quarantined bytes now own the destructive delete.
							restoreOnExit = false;
							try {
								if (existsSync(worktreePath) || !(await worktreeIsUnregistered(repositoryPath, worktreePath, env))) {
									this.#log(`lane_reclaim_failed name=${name} reason=worktree_remains`, "error");
									return skipped;
								}
							} catch (error) {
								this.#log(
									`lane_reclaim_failed name=${name} reason=git_worktree_verify_failed detail=${sanitizeDiagnostic(diagnostic(error))}`,
									"error",
								);
								return skipped;
							}
							try {
								await rm(quarantinePath, { recursive: true, force: true });
							} catch (error) {
								this.#log(
									`lane_reclaim_failed name=${name} reason=worktree_remove_failed detail=${sanitizeDiagnostic(diagnostic(error))}`,
									"error",
								);
								return skipped;
							}
							if (existsSync(quarantinePath)) {
								this.#log(`lane_reclaim_failed name=${name} reason=worktree_remains`, "error");
								return skipped;
							}
							quarantinePath = undefined;
							if (existsSync(worktreePath)) {
								this.#log(`lane_reclaim_failed name=${name} reason=worktree_remains`, "error");
								return skipped;
							}
							if (!this.#markReclaimed(name, record, now)) {
								this.#log(`lane_reclaim_failed name=${name} reason=job_changed_after_remove`, "error");
								return skipped;
							}
							const at = new Date(now).toISOString();
							this.#log(`lane_worktree_reclaimed name=${name} state=${record.state} reclaimed_at=${at}`, "info");
							return { reclaimed: true, eligible: true, bytes: 0, dirty: false, unprovenLanding: false };
						} finally {
							if (restoreOnExit && quarantinePath !== undefined) {
								try {
									await rename(quarantinePath, worktreePath);
									quarantinePath = undefined;
								} catch (error) {
									this.#log(
										`lane_reclaim_failed name=${name} reason=worktree_restore_failed detail=${sanitizeDiagnostic(diagnostic(error))}`,
										"error",
									);
								}
							}
							const restored = await restoreWorktreeWrites(fenced);
							if (restored) await removeFenceJournal(fenceJournalPath);
							else this.#log(`lane_reclaim_failed name=${name} reason=worktree_fence_restore_failed`, "error");
						}
					} finally {
						if (guard?.ok) await guard.release();
						if (gitHome !== undefined) await rm(gitHome, { recursive: true, force: true });
					}
				});
				if (cacheable && !outcome.reclaimed) {
					const finalRecord = this.#job(name);
					const memoKey =
						finalRecord && finalRecord !== "corrupt" ? reclaimSnapshotKey(finalRecord) : candidateSnapshotKey;
					if (memoKey !== undefined)
						this.#reclaimMemo.set(name, { snapshotKey: memoKey, retryAt: now + RECLAIM_PROOF_RETRY_MS, outcome });
				}
				if (outcome.reclaimed) this.#reclaimMemo.delete(name);
				if (outcome.eligible) eligiblePaths.push(managedLaneWorktreePath(laneRoot, name));
				if (outcome.reclaimed) reclaimed++;
				if (outcome.dirty) dirtyAttemptEnded++;
				if (outcome.unprovenLanding) unprovenLandingAttemptEnded++;
			} catch (error) {
				this.#log(`lane_reclaim_failed name=${name} reason=${sanitizeDiagnostic(diagnostic(error))}`, "error");
			}
		}
		for (const name of this.#reclaimMemo.keys()) if (!seenNames.has(name)) this.#reclaimMemo.delete(name);
		let tree: LaneTreeBytes | undefined;
		try {
			// A fresh gateway probes capacity before its first worktree exists.
			await mkdir(lanesPath, { recursive: true, mode: 0o700 });
			// Scan the same canonical lanes directory identity lane creation uses, so a
			// supported symlinked `lanes` directory is measured rather than rejected.
			const canonicalLanesPath = canonicalPathIncludingMissing(lanesPath);
			tree = await scanLaneTree(canonicalLanesPath, this.#censusMaxEntries);
		} catch (error) {
			this.#log(`lane_disk_scan_failed path=${lanesPath} reason=${sanitizeDiagnostic(diagnostic(error))}`, "warn");
		}
		let filesystemFreeBytes: number | null = null;
		let filesystemTotalBytes: number | null = null;
		try {
			// Probe the filesystem that holds the worktrees (`lanes`), not the
			// lane root's parent: the two can be different mounts, and a full
			// lane mount must never report healthy headroom (issue #834 review).
			const stats = this.#statfs(lanesPath);
			filesystemFreeBytes = stats.bavail * stats.bsize;
			filesystemTotalBytes = stats.blocks * stats.bsize;
		} catch {
			// Missing headroom evidence is exposed as low, never guessed healthy.
		}
		const lowFreeDisk =
			filesystemFreeBytes === null ||
			filesystemTotalBytes === null ||
			filesystemFreeBytes < this.#lowDiskFreeBytes ||
			filesystemFreeBytes < filesystemTotalBytes * this.#lowDiskFreeRatio;
		this.#laneDiskSnapshot = {
			path: lanesPath,
			totalBytes: tree?.totalBytes ?? null,
			reclaimableBytes:
				tree === undefined || tree.totalBytes === null
					? null
					: eligiblePaths.reduce((sum, path) => sum + (tree.worktrees.get(resolve(path)) ?? 0), 0),
			filesystemFreeBytes,
			filesystemTotalBytes,
			dirtyAttemptEnded,
			unprovenLandingAttemptEnded,
			lowFreeDisk,
		};
		return reclaimed;
	}

	#laneSessionIds(record: LaneJobRecord | undefined, ...extra: readonly string[]): string[] {
		const ids = new Set<string>(extra);
		if (record !== undefined) {
			for (const sessionId of record.sessions) ids.add(sessionId);
			for (const attempt of record.attempts) ids.add(attempt.sessionId);
		}
		return [...ids].filter((sessionId) => sessionId.length > 0);
	}

	/**
	 * Positive writer exclusion before a binding is cleared, a worktree is removed,
	 * or quarantined bytes are deleted. Broker liveness alone never proves the host
	 * process exited: the port must prove the exact session host (and its writer
	 * jobs/descendants) can no longer write.
	 */
	async #sessionWritersExcluded(
		sessionIds: readonly string[],
		repo: string,
		paths: readonly string[] = [],
	): Promise<boolean> {
		if (sessionIds.length === 0) return false;
		for (const sessionId of sessionIds) {
			try {
				if (this.#port.hostWritersExcluded) {
					if ((await this.#port.hostWritersExcluded({ sessionId, repo, paths })) !== true) return false;
				} else if (this.#port.hostExited) {
					if ((await this.#port.hostExited({ sessionId, repo })) !== true) return false;
				} else {
					return false;
				}
			} catch {
				return false;
			}
		}
		return true;
	}

	#managedLanePaths(name: string, record: LaneJobRecord): boolean {
		return (
			this.#laneRoot !== undefined &&
			resolve(record.lane.worktreePath) === managedLaneWorktreePath(this.#laneRoot, name) &&
			record.lane.repositoryPath !== undefined &&
			resolve(record.lane.repositoryPath) === managedLaneRepositoryPath(this.#laneRoot, name)
		);
	}

	#markReclaimIntent(name: string, expected: LaneJobRecord, now: number, headSha: string): boolean {
		const current = this.#job(name);
		if (
			!current ||
			current === "corrupt" ||
			current.reclaimedAt !== undefined ||
			current.state !== expected.state ||
			current.updatedAt !== expected.updatedAt ||
			current.attempts.some((attempt) => attempt.endedAt === undefined) ||
			this.activeLanes().some((lane) => lane.name === name)
		)
			return false;
		if (currentReclaimIntent(current)?.headSha === headSha) return true;
		const intentRecord: LaneJobRecord = {
			...current,
			reclaimIntentAt: new Date(now).toISOString(),
			reclaimIntentState: current.state,
			reclaimIntentUpdatedAt: current.updatedAt,
			reclaimHeadSha: headSha,
		};
		const { laneKey } = laneJobIdentity(name);
		this.#database.transaction((tx) =>
			this.#database.work.putLaneJob(tx, {
				jobId: intentRecord.jobId,
				laneKey,
				state: intentRecord.state,
				createdAt: intentRecord.createdAt,
				updatedAt: intentRecord.updatedAt,
				lane: intentRecord.lane,
				json: JSON.stringify(intentRecord),
			}),
		);
		return true;
	}

	#markReclaimed(name: string, expected: LaneJobRecord, now: number): boolean {
		const current = this.#job(name);
		if (
			!current ||
			current === "corrupt" ||
			current.reclaimedAt !== undefined ||
			current.state !== expected.state ||
			current.updatedAt !== expected.updatedAt ||
			current.attempts.some((attempt) => attempt.endedAt === undefined) ||
			this.activeLanes().some((lane) => lane.name === name)
		)
			return false;
		const at = new Date(now).toISOString();
		const {
			reclaimIntentAt: _reclaimIntentAt,
			reclaimIntentState: _reclaimIntentState,
			reclaimIntentUpdatedAt: _reclaimIntentUpdatedAt,
			reclaimHeadSha: _reclaimHeadSha,
			...rest
		} = current;
		const reclaimedRecord: LaneJobRecord = { ...rest, updatedAt: at, reclaimedAt: at };
		const { laneKey } = laneJobIdentity(name);
		this.#database.transaction((tx) =>
			this.#database.work.putLaneJob(tx, {
				jobId: reclaimedRecord.jobId,
				laneKey,
				state: reclaimedRecord.state,
				createdAt: reclaimedRecord.createdAt,
				updatedAt: reclaimedRecord.updatedAt,
				lane: reclaimedRecord.lane,
				json: JSON.stringify(reclaimedRecord),
			}),
		);
		return true;
	}

	/**
	 * Merged signal for reclaiming an expired `attempt_ended` lane (issue #833,
	 * issuecomment-6960912321/6966669378/6967618377).
	 *
	 * The integration base is the lane's OWN recorded integration ref
	 * (`integrationRef`, persisted by `work.start` from the exact ref the base
	 * resolved through). Legacy records that predate `integrationRef` fail
	 * closed: current branch pointers are mutable and a different branch that
	 * happens to remain at `baselineSha` is not durable proof of the original
	 * integration branch. Its remote tip is fetched from exactly that branch
	 * ref into a scratch namespace
	 * (`+refs/heads/<base>:refs/remotes/origin-fresh/HEAD`), never from a
	 * guessed `origin/HEAD` or first tracking ref, and the lane counts as
	 * merged only when one of these holds, checked in order:
	 *
	 * 1. the lane head is an ancestor of the base tip (regular merge), or
	 * 2. every lane-only commit is single-parent and has an exact counterpart
	 *    on the base (rebase/cherry-pick), or
	 * 3. the combined lane changes exactly match a base commit (squash).
	 *
	 * Anything else — including a clean push to the lane's own remote branch —
	 * fails closed: the worktree keeps its commits and stays resumable. A lane
	 * whose base cannot be identified (SHA/tag base, legacy record) has no
	 * recorded integration ref and is never validated against an unrelated
	 * branch: it fails closed with `integration_ref_unrecorded`. Every git
	 * failure also fails closed with a distinct logged reason.
	 */
	async #laneMergedIntoBase(
		name: string,
		record: LaneJobRecord,
		headSha: string,
		repositoryPath: string,
	): Promise<{ readonly ok: true } | { readonly ok: false; readonly reason: string }> {
		// New records persist the configured source origin after credential
		// cleanup; validate it here too, because a local path is safe provenance
		// only when it is a bare repository. Legacy records without
		// integrationUrl recover only a persisted remote URL, never a local path.
		let origin: string | undefined;
		if (record.integrationUrl !== undefined) {
			origin = await integrationProofUrl(record.integrationUrl, {
				timeoutMs: RECLAIM_REMOTE_FETCH_TIMEOUT_MS,
				allowMissingLocal: true,
			});
			if (!origin) return { ok: false, reason: "integration_url_untrusted" };
		} else {
			origin = record.lane.repository === undefined ? undefined : remoteIntegrationUrl(record.lane.repository);
			if (!origin) return { ok: false, reason: "remote_url_missing" };
		}
		// The integration ref is the lane's OWN record: what `work.start`
		// selected (persisted as `integrationRef`). The remote's default branch is
		// not a substitute: lanes land on `dev` while `main` stays behind, so only
		// the lane's own ref can prove landing. There is NO remote-ref fallback:
		// guessing from `origin/HEAD` or the first tracking ref either stalls
		// eligible lanes forever or "proves" a lane merged onto an unrelated
		// branch. No recorded ref (SHA/tag base, legacy record) fails closed.
		// Read lane objects, never the worker's configuration, hooks, or ref overrides.
		const cwd = await mkdtemp(join(tmpdir(), "lane-proof-"));
		try {
			const env = {
				PATH: process.env.PATH,
				HOME: cwd,
				GIT_CONFIG_NOSYSTEM: "1",
				GIT_CONFIG_GLOBAL: "/dev/null",
				GIT_ALLOW_PROTOCOL: "file:git:https:ssh",
				GIT_SSH_COMMAND: "ssh -F /dev/null -o BatchMode=yes",
				GIT_ALTERNATE_OBJECT_DIRECTORIES: join(repositoryPath, "objects"),
			};
			const recordedBase = record.integrationRef;
			if (recordedBase === undefined) return { ok: false, reason: "integration_ref_unrecorded" };
			const fetchRef = `refs/heads/${recordedBase}`;
			const resolved = await isolatedRunGit(["rev-parse", "--verify", "--quiet", `${fetchRef}^{commit}`], {
				cwd: repositoryPath,
				env,
				maxOutputBytes: RECLAIM_PROOF_MAX_OUTPUT_BYTES,
			});
			if (resolved.exitCode !== 0) return { ok: false, reason: "base_ref_unresolved" };
			const git = (
				args: string[],
				timeoutMs?: number,
				commandEnv: Record<string, string | undefined> = env,
				limits: { readonly storageLimit?: { readonly directory: string; readonly maxBytes: number } } = {},
			) =>
				runGit(["-c", "core.hooksPath=/dev/null", "-c", "core.attributesFile=/dev/null", ...args], {
					cwd,
					env: commandEnv,
					maxOutputBytes: RECLAIM_PROOF_MAX_OUTPUT_BYTES,
					...(timeoutMs === undefined ? {} : { timeoutMs }),
					...limits,
				});
			const init = await git(["init", "--bare", "--template="]);
			if (init.exitCode !== 0) return { ok: false, reason: "proof_init_failed" };
			// HTTPS uses the gateway user's global credential helpers; SSH uses the
			// trusted gateway agent socket and known_hosts. Git repo/config overrides
			// stay blocked and the scratch cwd remains the proof repository.
			const sshOrigin = /^ssh:\/\//i.test(origin) || /^[^/@:\s]+@[^/:\s]+:.+/.test(origin);
			const fetchEnv = /^https:\/\//i.test(origin)
				? {
						...env,
						HOME: process.env.HOME,
						XDG_CONFIG_HOME: process.env.XDG_CONFIG_HOME,
						GIT_CONFIG_GLOBAL: process.env.GIT_CONFIG_GLOBAL,
					}
				: sshOrigin
					? {
							...env,
							...(process.env.HOME === undefined ? {} : { HOME: process.env.HOME }),
							...(process.env.SSH_AUTH_SOCK === undefined ? {} : { SSH_AUTH_SOCK: process.env.SSH_AUTH_SOCK }),
						}
					: env;
			const fetch = await git(
				[
					"-c",
					"fetch.unpackLimit=0",
					"-c",
					"transfer.unpackLimit=0",
					"fetch",
					"--no-tags",
					"--no-recurse-submodules",
					"--",
					origin,
					`+${fetchRef}:refs/remotes/origin-fresh/HEAD`,
				],
				RECLAIM_REMOTE_FETCH_TIMEOUT_MS,
				fetchEnv,
				{ storageLimit: { directory: cwd, maxBytes: this.#proofFetchMaxBytes } },
			);
			if (fetch.exitCode !== 0) return { ok: false, reason: "remote_unreachable" };
			const base = await git(["rev-parse", "--verify", "--quiet", "refs/remotes/origin-fresh/HEAD^{commit}"]);
			const baseSha = base.stdout.trim();
			if (base.exitCode !== 0 || !/^[0-9a-f]{40}$/.test(baseSha)) return { ok: false, reason: "base_ref_unresolved" };
			if (baseSha === headSha) return { ok: true };
			const ancestor = await git(["merge-base", "--is-ancestor", headSha, baseSha]);
			if (ancestor.exitCode === 0) return { ok: true };
			const mergeBase = await git(["merge-base", headSha, baseSha]);
			const mergeBaseSha = mergeBase.stdout.trim();
			if (mergeBase.exitCode !== 0 || !/^[0-9a-f]{40}$/.test(mergeBaseSha))
				return { ok: false, reason: "head_not_in_base_history" };
			const patch = [
				"--patch",
				"--binary",
				"--full-index",
				"--no-textconv",
				"--no-ext-diff",
				"--no-renames",
				"--ignore-submodules=none",
			];
			// `git log --patch` omits merge diffs by default on every supported Git
			// version, leaving merge commits as empty entries without a newer flag.
			const log = ["log", "--format=%x00", "--no-notes", ...patch];
			const baseLog = await git([...log, "--no-merges", `${mergeBaseSha}..${baseSha}`]);
			const laneLog = await git([...log, `${baseSha}..${headSha}`]);
			if (baseLog.exitCode !== 0 || laneLog.exitCode !== 0) return { ok: false, reason: "git_log_failed" };
			const known = new Map<string, string[]>();
			for (const change of commitChanges(baseLog.stdout)) {
				const key = changeKey(change);
				if (!key) continue;
				const candidates = known.get(key) ?? [];
				candidates.push(change);
				known.set(key, candidates);
			}
			const published = async (change: string) => {
				const candidates = known.get(changeKey(change)) ?? [];
				if (candidates.includes(change)) return true;
				for (const candidate of candidates) {
					if (await matchesReplayedBlobs(change, candidate, git)) return true;
				}
				return false;
			};
			const laneDiff = await git(["diff", ...patch, mergeBaseSha, headSha]);
			if (laneDiff.exitCode !== 0) return { ok: false, reason: "lane_diff_failed" };
			if (await published(laneDiff.stdout)) return { ok: true };
			// Keep merge commits as empty entries: only a whole-lane comparison
			// can account for changes introduced during conflict resolution.
			const laneCommits = commitChanges(laneLog.stdout);
			let allPublished = laneCommits.length > 0;
			for (const change of laneCommits) {
				if (!(await published(change))) {
					allPublished = false;
					break;
				}
			}
			if (allPublished) return { ok: true };
			this.#log(`lane_reclaim_merged_check name=${name} lane_commits=${laneCommits.length}`, "info");
			return { ok: false, reason: "work_not_merged_into_base" };
		} catch (error) {
			if (error instanceof ProtocolError) {
				const reasonCode = (error.detail as { readonly reasonCode?: string } | undefined)?.reasonCode;
				if (reasonCode === "git_command_output_limit") return { ok: false, reason: "proof_output_limit" };
				if (reasonCode === "git_command_storage_limit") return { ok: false, reason: "proof_fetch_limit" };
				if (reasonCode === "git_command_timeout") return { ok: false, reason: "proof_timeout" };
			}
			throw error;
		} finally {
			await rm(cwd, { recursive: true, force: true });
		}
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
		if (!(await this.#sessionWritersExcluded(this.#laneSessionIds(record, lane.sessionId), repo))) {
			this.#log(
				`lane_force_retire_refused name=${name} session=${lane.sessionId} reason=session_writers_not_excluded`,
				"warn",
			);
			return { retired: false, sessionKey, reason: "session host or writers are not proven exited" };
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

	/** Cleans up a runtime-created worktree and its branch. Throws on error (issue #480). */
	async #cleanupWorktree(
		name: string,
		sessionId: string,
		worktreePath: string,
		repository: string,
		removeRepository: boolean,
	): Promise<void> {
		if (removeRepository) assertManagedRepositoryPath(this.#laneRoot, name, repository);

		// A previous cleanup can have removed the managed bare repository before
		// the binding epoch was rotated. Treat that state as already cleaned up.
		if (removeRepository && !existsSync(repository)) {
			if (existsSync(worktreePath)) throw new Error("managed repository is missing while the worktree still exists");
			return;
		}
		const gitHome = await mkdtemp(join(tmpdir(), "lane-cleanup-git-"));
		try {
			const env = isolatedGitEnv(gitHome);
			// Remove the worktree using git worktree remove --force
			const removeResult = await isolatedRunGit(["worktree", "remove", "--force", "--", worktreePath], {
				cwd: repository,
				env,
			});

			if (removeResult.exitCode !== 0) {
				const stderr = removeResult.stderr.trim() || "unknown error";
				if (existsSync(worktreePath)) throw new Error(`git worktree remove failed: ${stderr}`);

				// External deletion leaves a stale administrative worktree record. Prune
				// only after confirming the path is absent, then verify it is unregistered.
				const pruneResult = await isolatedRunGit(["worktree", "prune"], { cwd: repository, env });
				if (pruneResult.exitCode !== 0) {
					const pruneError = pruneResult.stderr.trim() || "unknown error";
					throw new Error(`git worktree prune failed: ${pruneError}`);
				}
				const listResult = await isolatedRunGit(["worktree", "list", "--porcelain"], {
					cwd: repository,
					env,
				});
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
			}

			// Delete the branch using git branch -D
			const branchName = managedLaneBranchName(name);
			// Branch deletion failure (including its deadline) is non-fatal; only log it
			const branchResult = await isolatedRunGit(["branch", "-D", branchName], {
				cwd: repository,
				env,
			}).catch((error: unknown) => ({
				exitCode: -1,
				stdout: "",
				stderr: error instanceof Error ? error.message : String(error),
			}));
			if (branchResult.exitCode !== 0) {
				const stderr = branchResult.stderr.trim() || "unknown error";
				this.#log(
					`lane_branch_delete_failed name=${name} session=${sessionId} branch=${branchName} detail=${stderr}`,
					"warn",
				);
			}
		} finally {
			await rm(gitHome, { recursive: true, force: true });
		}
		if (removeRepository) rmSync(repository, { recursive: true, force: true });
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

interface LaneTreeBytes {
	readonly totalBytes: number | null;
	readonly worktrees: ReadonlyMap<string, number>;
}

/**
 * The census repeats every maintenance tick, and lane content is
 * attacker-influenced (a worker can create any regular tree), so the walk is
 * bounded: a global entry budget, a depth cap, and a wall-clock budget. Any
 * budget exhaustion marks the WHOLE census unknown (`totalBytes: null`) — a
 * partial number is never reported as complete. `withFileTypes` dirents never
 * follow symlinks: a symlinked tree is counted as the link itself, one entry.
 */
const CENSUS_MAX_ENTRIES = 20_000;
const CENSUS_MAX_DEPTH = 32;
const CENSUS_BUDGET_MS = 2_000;

async function scanLaneTree(path: string, maxEntries: number): Promise<LaneTreeBytes> {
	let rootStat: Awaited<ReturnType<typeof lstat>>;
	try {
		rootStat = await lstat(path);
	} catch (error) {
		if (isMissingPath(error)) return { totalBytes: 0, worktrees: new Map() };
		throw error;
	}
	if (!rootStat.isDirectory() || rootStat.isSymbolicLink()) throw new Error("lane root is not a real directory");
	const deadline = Date.now() + CENSUS_BUDGET_MS;
	let visited = 0;
	let exhausted = false;
	const worktrees = new Map<string, number>();
	// Iterative stack of pending directories; `owner` is the resolved top-level
	// entry the directory's contents accumulate on ("" = the census root).
	type Frame = { readonly dir: string; readonly depth: number; readonly owner: string };
	let rootBytes = allocatedBytes(rootStat);
	const stack: Frame[] = [{ dir: path, depth: 0, owner: "" }];
	const owners = new Map<string, number>([["", 0]]);
	while (stack.length > 0) {
		if (visited >= maxEntries || Date.now() > deadline) {
			exhausted = true;
			break;
		}
		const frame = stack.pop()!;
		const entries = await readdir(frame.dir, { withFileTypes: true }).catch(() => undefined);
		if (entries === undefined) {
			exhausted = true;
			break;
		}
		for (const entry of entries) {
			if (visited >= maxEntries || Date.now() > deadline) {
				exhausted = true;
				break;
			}
			visited++;
			const entryPath = join(frame.dir, entry.name);
			let stat: Awaited<ReturnType<typeof lstat>>;
			try {
				stat = await lstat(entryPath);
			} catch (error) {
				if (isMissingPath(error)) continue;
				throw error;
			}
			const bytes = allocatedBytes(stat);
			rootBytes += bytes;
			owners.set(frame.owner, (owners.get(frame.owner) ?? 0) + bytes);
			if (stat.isDirectory() && !stat.isSymbolicLink()) {
				if (frame.depth >= CENSUS_MAX_DEPTH) {
					exhausted = true;
					break;
				}
				// A top-level directory is one managed worktree; everything below
				// it, the directory's own allocation included, accumulates on it.
				const owner = frame.owner === "" ? resolve(entryPath) : frame.owner;
				if (!owners.has(owner)) owners.set(owner, 0);
				owners.set(owner, (owners.get(owner) ?? 0) + bytes);
				stack.push({ dir: entryPath, depth: frame.depth + 1, owner });
			}
		}
		if (exhausted) break;
	}
	if (exhausted) return { totalBytes: null, worktrees: new Map() };
	for (const [owner, bytes] of owners) {
		if (owner !== "") worktrees.set(owner, bytes);
	}
	return { totalBytes: rootBytes, worktrees };
}

function allocatedBytes(stat: Awaited<ReturnType<typeof lstat>>): number {
	const blocks = typeof stat.blocks === "bigint" ? Number(stat.blocks) : stat.blocks;
	const size = typeof stat.size === "bigint" ? Number(stat.size) : stat.size;
	return Number.isFinite(blocks) ? blocks * 512 : size;
}

function isMissingPath(error: unknown): boolean {
	return typeof error === "object" && error !== null && "code" in error && error.code === "ENOENT";
}

async function worktreeIsUnregistered(
	repositoryPath: string,
	worktreePath: string,
	env?: Record<string, string | undefined>,
): Promise<boolean> {
	const result =
		env === undefined
			? await runGit(["worktree", "list", "--porcelain"], { cwd: repositoryPath })
			: await isolatedRunGit(["worktree", "list", "--porcelain"], { cwd: repositoryPath, env });
	if (result.exitCode !== 0) throw new Error(result.stderr.trim() || "git worktree list failed");
	const expected = canonicalPathIncludingMissing(worktreePath);
	for (const line of result.stdout.split(/\r?\n/)) {
		if (!line.startsWith("worktree ")) continue;
		if (canonicalPathIncludingMissing(line.slice("worktree ".length)) === expected) return false;
	}
	return true;
}

function assertManagedWorktreeLocation(
	laneRoot: string,
	name: string,
	worktreePath: string,
	serviceDirectory?: string,
): void {
	if (resolve(worktreePath) !== managedLaneWorktreePath(laneRoot, name))
		throw new Error("managed worktree path does not match its lane name");
	const lanesRoot = join(laneRoot, "lanes");
	// Creation canonicalizes a symlinked `lanes` directory and rejects only a
	// target inside the service checkout; validate the same resolved identity.
	const lanesStat = statSync(lanesRoot);
	if (!lanesStat.isDirectory()) throw new Error("lane directory is not a real directory");
	const canonicalLanesRoot = realpathSync(lanesRoot);
	const canonicalLanesStat = lstatSync(canonicalLanesRoot);
	if (!canonicalLanesStat.isDirectory() || canonicalLanesStat.isSymbolicLink())
		throw new Error("lane directory is not a real directory");
	const expectedCanonicalPath = join(canonicalLanesRoot, Buffer.from(name, "utf8").toString("hex"));
	if (serviceDirectory !== undefined) {
		const canonicalService = canonicalPathIncludingMissing(serviceDirectory);
		const servicePrefix = canonicalService.endsWith(sep) ? canonicalService : `${canonicalService}${sep}`;
		if (expectedCanonicalPath === canonicalService || expectedCanonicalPath.startsWith(servicePrefix))
			throw new Error("managed worktree path is inside the service directory");
	}
	if (canonicalPathIncludingMissing(worktreePath) !== expectedCanonicalPath)
		throw new Error("managed worktree path escapes its configured lane root");
	try {
		const worktreeStat = lstatSync(worktreePath);
		if (!worktreeStat.isDirectory() || worktreeStat.isSymbolicLink())
			throw new Error("managed worktree path is not a real directory");
		if (realpathSync(worktreePath) !== expectedCanonicalPath)
			throw new Error("managed worktree path resolves outside its lane identity");
	} catch (error) {
		if (!isMissingPath(error)) throw error;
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

type WorktreeCleanliness =
	| { readonly status: "clean"; readonly headSha: string }
	| { readonly status: "dirty" }
	| { readonly status: "error" }
	| { readonly status: "exhausted"; readonly detail: ReclaimWorktreeBudgetDetail };

type ReclaimWorktreeBudgetDetail = "bytes" | "entries" | "time";

class ReclaimWorktreeBudgetExhausted extends Error {
	constructor(readonly detail: ReclaimWorktreeBudgetDetail) {
		super(`worktree comparison budget exhausted (${detail})`);
	}
}

/** Shared cumulative byte, entry, and monotonic-time budget for raw worktree comparisons. */
export class ReclaimWorktreeBudget {
	#bytes = 0;
	#entries = 0;
	#elapsedMs = 0;
	#activeSince: number | undefined;

	begin(): void {
		if (this.#activeSince !== undefined) return;
		this.#activeSince = performance.now();
		this.#checkTime();
	}

	end(): void {
		if (this.#activeSince === undefined) return;
		this.#elapsedMs += performance.now() - this.#activeSince;
		this.#activeSince = undefined;
	}

	#elapsed(): number {
		return this.#elapsedMs + (this.#activeSince === undefined ? 0 : performance.now() - this.#activeSince);
	}

	#checkTime(): void {
		if (this.#elapsed() > RECLAIM_WORKTREE_BUDGET_MS) throw new ReclaimWorktreeBudgetExhausted("time");
	}

	checkTime(): void {
		this.#checkTime();
	}

	remainingMs(): number {
		return Math.max(0, RECLAIM_WORKTREE_BUDGET_MS - this.#elapsed());
	}

	/**
	 * Races an awaited filesystem operation against the remaining scan deadline so
	 * a blocking or pathological entry can never hold reclamation past budget.
	 */
	async race<T>(operation: Promise<T>, onLate?: (value: T) => void | Promise<void>): Promise<T> {
		this.#checkTime();
		const remaining = this.remainingMs();
		if (remaining <= 0) throw new ReclaimWorktreeBudgetExhausted("time");
		let timer: ReturnType<typeof setTimeout> | undefined;
		const deadline = new Promise<never>((_, reject) => {
			timer = setTimeout(() => reject(new ReclaimWorktreeBudgetExhausted("time")), remaining);
		});
		try {
			return await Promise.race([operation, deadline]);
		} catch (error) {
			operation
				.then(
					(value) => (onLate === undefined ? undefined : Promise.resolve(onLate(value)).catch(() => undefined)),
					() => undefined,
				)
				.catch(() => undefined);
			throw error;
		} finally {
			if (timer !== undefined) clearTimeout(timer);
		}
	}

	consumeEntries(count: number): void {
		if (!Number.isSafeInteger(count) || count < 0) throw new Error("invalid worktree entry count");
		this.#entries += count;
		if (this.#entries > RECLAIM_WORKTREE_MAX_ENTRIES) throw new ReclaimWorktreeBudgetExhausted("entries");
		this.#checkTime();
	}

	checkFileSize(size: number): void {
		if (!Number.isFinite(size) || size < 0 || this.#bytes + size > RECLAIM_WORKTREE_MAX_BYTES)
			throw new ReclaimWorktreeBudgetExhausted("bytes");
		this.#checkTime();
	}

	consumeBytes(count: number): void {
		this.#bytes += count;
		if (this.#bytes > RECLAIM_WORKTREE_MAX_BYTES) throw new ReclaimWorktreeBudgetExhausted("bytes");
		this.#checkTime();
	}
}

const ISOLATED_GIT_CONFIG_ARGS = [
	"-c",
	"core.hooksPath=/dev/null",
	"-c",
	"core.fsmonitor=false",
	"-c",
	"core.attributesFile=/dev/null",
] as const;

/** Minimal environment for gateway Git children that must never see gateway secrets or user config. */
function isolatedGitEnv(home: string): Record<string, string | undefined> {
	return {
		PATH: process.env.PATH,
		HOME: home,
		GIT_CONFIG_NOSYSTEM: "1",
		GIT_CONFIG_GLOBAL: "/dev/null",
		GIT_OPTIONAL_LOCKS: "0",
	};
}

function isolatedRunGit(
	args: string[],
	options: {
		readonly cwd: string;
		readonly env?: Record<string, string | undefined>;
		readonly maxOutputBytes?: number;
		readonly timeoutMs?: number;
	},
): ReturnType<typeof runGit> {
	return runGit([...ISOLATED_GIT_CONFIG_ARGS, ...args], {
		cwd: options.cwd,
		...(options.env === undefined ? {} : { env: options.env }),
		...(options.maxOutputBytes === undefined ? {} : { maxOutputBytes: options.maxOutputBytes }),
		...(options.timeoutMs === undefined ? {} : { timeoutMs: options.timeoutMs }),
	});
}

function reclaimQuarantinePath(worktreePath: string): string {
	return join(dirname(worktreePath), `.${basename(worktreePath)}.reclaim`);
}

const RECLAIM_FENCE_DIRECTORY = "reclaim-fences";
const RECLAIM_FENCE_JOURNAL_SUFFIX = ".json";
const RECLAIM_FENCE_JOURNAL_VERSION = 1;

function reclaimFenceJournalDirectory(laneRoot: string): string {
	return join(resolve(laneRoot), RECLAIM_FENCE_DIRECTORY);
}

function reclaimFenceJournalPath(laneRoot: string, worktreePath: string): string {
	return join(reclaimFenceJournalDirectory(laneRoot), `${basename(worktreePath)}${RECLAIM_FENCE_JOURNAL_SUFFIX}`);
}

function managedLaneNameFromDirectory(directoryName: string): string | undefined {
	if (directoryName.length === 0 || directoryName.length % 2 !== 0 || !/^[0-9a-f]+$/.test(directoryName))
		return undefined;
	const name = Buffer.from(directoryName, "hex").toString("utf8");
	if (Buffer.from(name, "utf8").toString("hex") !== directoryName) return undefined;
	return /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(name) ? name : undefined;
}

type FencedWorktreeFile = {
	readonly path: string;
	readonly relativePath: string;
	readonly mode: number;
	readonly dev: number;
	readonly ino: number;
};

type FenceJournalEntry = {
	readonly path: string;
	readonly mode: number;
	readonly dev: number;
	readonly ino: number;
};

type FenceJournal = {
	readonly worktreePath: string;
	readonly entries: readonly FenceJournalEntry[];
};

function parseFenceJournal(raw: string): FenceJournal | undefined {
	let value: unknown;
	try {
		value = JSON.parse(raw);
	} catch {
		return undefined;
	}
	if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
	const record = value as Record<string, unknown>;
	if (record.version !== RECLAIM_FENCE_JOURNAL_VERSION) return undefined;
	if (typeof record.worktreePath !== "string" || !isAbsolute(record.worktreePath)) return undefined;
	if (!Array.isArray(record.entries)) return undefined;
	const entries: FenceJournalEntry[] = [];
	for (const item of record.entries) {
		if (typeof item !== "object" || item === null || Array.isArray(item)) return undefined;
		const entry = item as Record<string, unknown>;
		if (typeof entry.path !== "string" || entry.path.length === 0 || isAbsolute(entry.path)) return undefined;
		if (
			typeof entry.mode !== "number" ||
			!Number.isInteger(entry.mode) ||
			entry.mode < 0 ||
			entry.mode > 0o777 ||
			typeof entry.dev !== "number" ||
			!Number.isFinite(entry.dev) ||
			entry.dev < 0 ||
			typeof entry.ino !== "number" ||
			!Number.isFinite(entry.ino) ||
			entry.ino < 0
		)
			return undefined;
		entries.push({ path: entry.path, mode: entry.mode, dev: entry.dev, ino: entry.ino });
	}
	return { worktreePath: record.worktreePath, entries };
}

async function syncDirectory(path: string): Promise<void> {
	try {
		const handle = await open(path, "r");
		try {
			await handle.sync();
		} finally {
			await handle.close();
		}
	} catch (error) {
		const code = (error as NodeJS.ErrnoException).code;
		if (code !== "EINVAL" && code !== "ENOTSUP" && code !== "EISDIR" && code !== "EPERM") throw error;
	}
}

async function writeFenceJournal(
	journalPath: string,
	worktreePath: string,
	files: readonly FencedWorktreeFile[],
): Promise<void> {
	const directory = dirname(journalPath);
	const tempPath = `${journalPath}.tmp`;
	await mkdir(directory, { recursive: true, mode: 0o700 });
	try {
		const handle = await open(tempPath, "w", 0o600);
		try {
			await handle.writeFile(
				JSON.stringify({
					version: RECLAIM_FENCE_JOURNAL_VERSION,
					worktreePath,
					entries: files.map((file) => ({
						path: file.relativePath,
						mode: file.mode,
						dev: file.dev,
						ino: file.ino,
					})),
				}),
				"utf8",
			);
			await handle.sync();
		} finally {
			await handle.close();
		}
		await rename(tempPath, journalPath);
		try {
			await syncDirectory(directory);
		} catch (error) {
			await rm(journalPath, { force: true }).catch(() => undefined);
			throw error;
		}
	} catch (error) {
		await rm(tempPath, { force: true }).catch(() => undefined);
		throw error;
	}
}

async function removeFenceJournal(journalPath: string): Promise<void> {
	try {
		await rm(journalPath, { force: true });
	} catch {
		/* Best-effort cleanup after the original modes were restored. */
	}
}

function resolveFenceJournalEntryPath(root: string, relativePath: string): string | undefined {
	if (relativePath.length === 0 || isAbsolute(relativePath)) return undefined;
	const resolvedRoot = resolve(root);
	const target = resolve(resolvedRoot, relativePath);
	const prefix = resolvedRoot.endsWith(sep) ? resolvedRoot : `${resolvedRoot}${sep}`;
	return target.startsWith(prefix) ? target : undefined;
}

async function restoreFenceJournal(
	journalPath: string,
	worktreePath: string,
): Promise<"missing" | "restored" | "failed" | "invalid"> {
	let raw: string;
	try {
		raw = await readFile(journalPath, "utf8");
	} catch (error) {
		return isMissingPath(error) ? "missing" : "failed";
	}
	const journal = parseFenceJournal(raw);
	if (journal === undefined) return "invalid";
	if (resolve(journal.worktreePath) !== resolve(worktreePath)) return "invalid";
	const quarantinePath = reclaimQuarantinePath(worktreePath);
	const root = existsSync(worktreePath) ? worktreePath : existsSync(quarantinePath) ? quarantinePath : undefined;
	if (root === undefined) {
		await removeFenceJournal(journalPath);
		return "restored";
	}
	const targets: FencedWorktreeFile[] = [];
	for (const entry of journal.entries) {
		const path = resolveFenceJournalEntryPath(root, entry.path);
		if (path === undefined) return "invalid";
		targets.push({ path, relativePath: entry.path, mode: entry.mode, dev: entry.dev, ino: entry.ino });
	}
	if (!(await restoreWorktreeWrites(targets))) return "failed";
	await removeFenceJournal(journalPath);
	return "restored";
}

/**
 * Removes write permission from every regular file under the worktree as a
 * best-effort pre-filter before the atomic path cutover and post-move raw scan.
 * A durable journal of affected identities and original modes is persisted
 * before the first chmod, so process death during the mutation cannot leave a
 * resumable lane read-only. A same-UID writer can still chmod, so this is not
 * the exclusion boundary. Returns undefined when any entry cannot be fenced or
 * changes underneath us; callers retain the worktree instead of trusting Git
 * status.
 */
async function fenceWorktreeWrites(root: string, journalPath: string): Promise<FencedWorktreeFile[] | undefined> {
	const budget = new ReclaimWorktreeBudget();
	const fenced: FencedWorktreeFile[] = [];
	const touched: FencedWorktreeFile[] = [];
	let journalWritten = false;
	let completed = false;
	budget.begin();
	try {
		const resolvedRoot = resolve(root);
		const stack = [resolvedRoot];
		while (stack.length > 0) {
			budget.checkTime();
			const directory = stack.pop();
			if (directory === undefined) break;
			const names = await budget.race(readdir(directory));
			budget.consumeEntries(names.length);
			for (const name of names) {
				budget.checkTime();
				if (name === ".git") continue;
				const abs = join(directory, name);
				let stat: Awaited<ReturnType<typeof lstat>>;
				try {
					stat = await budget.race(lstat(abs));
				} catch (error) {
					if (error instanceof ReclaimWorktreeBudgetExhausted) throw error;
					if (isMissingPath(error)) continue;
					return undefined;
				}
				if (stat.isSymbolicLink()) continue;
				if (stat.isDirectory()) {
					stack.push(abs);
					continue;
				}
				if (!stat.isFile()) continue;
				let handle: Awaited<ReturnType<typeof open>> | undefined;
				let timedOut = false;
				try {
					handle = await budget.race(open(abs, WORKTREE_READ_FLAGS), (late) => late.close().catch(() => undefined));
					const opened = await budget.race(handle.stat());
					if (!opened.isFile() || !statIdentityMatches(opened, stat)) return undefined;
					const originalMode = opened.mode & 0o777;
					if ((originalMode & 0o222) === 0) continue;
					const relativePath = relative(resolvedRoot, abs);
					if (
						relativePath.length === 0 ||
						isAbsolute(relativePath) ||
						relativePath === ".." ||
						relativePath.startsWith(`..${sep}`)
					)
						return undefined;
					fenced.push({ path: abs, relativePath, mode: originalMode, dev: opened.dev, ino: opened.ino });
				} catch (error) {
					if (error instanceof ReclaimWorktreeBudgetExhausted) {
						timedOut = true;
						throw error;
					}
					return undefined;
				} finally {
					if (handle !== undefined) {
						if (timedOut) void handle.close().catch(() => undefined);
						else await handle.close().catch(() => undefined);
					}
				}
			}
		}
		if (fenced.length === 0) {
			completed = true;
			return fenced;
		}
		if (existsSync(journalPath)) return undefined;
		await writeFenceJournal(journalPath, resolvedRoot, fenced);
		journalWritten = true;
		for (const file of fenced) {
			let handle: Awaited<ReturnType<typeof open>> | undefined;
			let timedOut = false;
			touched.push(file);
			try {
				handle = await budget.race(open(file.path, WORKTREE_READ_FLAGS), (late) => late.close().catch(() => undefined));
				const opened = await budget.race(handle.stat());
				if (!opened.isFile() || !statIdentityMatches(opened, file) || (opened.mode & 0o777) !== file.mode)
					return undefined;
				await budget.race(handle.chmod(file.mode & ~0o222));
				const after = await budget.race(handle.stat());
				if (!after.isFile() || !statIdentityMatches(opened, after) || (after.mode & 0o222) !== 0) return undefined;
			} catch (error) {
				if (error instanceof ReclaimWorktreeBudgetExhausted) {
					timedOut = true;
					throw error;
				}
				return undefined;
			} finally {
				if (handle !== undefined) {
					if (timedOut) void handle.close().catch(() => undefined);
					else await handle.close().catch(() => undefined);
				}
			}
		}
		completed = true;
		return fenced;
	} catch {
		return undefined;
	} finally {
		budget.end();
		if (!completed) {
			const restored = await restoreWorktreeWrites(touched);
			if (journalWritten && restored) await removeFenceJournal(journalPath);
		}
	}
}

/** Best-effort restoration of original file modes when a fenced worktree is retained. */
async function restoreWorktreeWrites(fenced: readonly FencedWorktreeFile[]): Promise<boolean> {
	let complete = true;
	for (const file of fenced) {
		let handle: Awaited<ReturnType<typeof open>> | undefined;
		try {
			handle = await open(file.path, WORKTREE_READ_FLAGS);
			const stat = await handle.stat();
			if (!stat.isFile() || !statIdentityMatches(stat, file)) continue;
			if ((stat.mode & 0o777) !== file.mode) await handle.chmod(file.mode);
		} catch (error) {
			const code = (error as NodeJS.ErrnoException | undefined)?.code;
			/* Missing or replaced entries are resolved without touching them. */
			if (code !== "ENOENT" && code !== "ENOTDIR" && code !== "ELOOP" && code !== "EISDIR") complete = false;
		} finally {
			if (handle !== undefined) await handle.close().catch(() => undefined);
		}
	}
	return complete;
}

/**
 * Config overrides that neutralize worker-configured clean/process filters for
 * the one Git command (`worktree remove`) whose own dirty-worktree guard runs
 * status. Returns undefined when the repository config cannot be inspected.
 */
async function worktreeFilterOverrides(
	worktreePath: string,
	env: Record<string, string | undefined>,
): Promise<string[] | undefined> {
	const configured = await isolatedRunGit(
		["config", "--includes", "--null", "--get-regexp", "^filter\\..*\\.(clean|process)$"],
		{ cwd: worktreePath, env, maxOutputBytes: RECLAIM_PROOF_MAX_OUTPUT_BYTES },
	);
	if (configured.exitCode === 1) return [];
	if (configured.exitCode !== 0) return undefined;
	const drivers = new Set<string>();
	for (const record of configured.stdout.split("\0")) {
		if (record.length === 0) continue;
		const newline = record.indexOf("\n");
		const key = newline === -1 ? record : record.slice(0, newline);
		const suffix = key.endsWith(".clean") ? ".clean" : key.endsWith(".process") ? ".process" : undefined;
		if (suffix !== undefined) drivers.add(key.slice(0, -suffix.length));
	}
	const overrides: string[] = [];
	for (const driver of drivers) {
		overrides.push("-c", `${driver}.clean=`, "-c", `${driver}.process=`, "-c", `${driver}.required=false`);
	}
	return overrides;
}

/** Only a persisted remote URL (never a local checkout path) is merge-proof provenance. */
function remoteIntegrationUrl(value: string): string | undefined {
	if (isAbsolute(value) || /^[A-Za-z]:[\\/]/.test(value) || value.startsWith("\\\\")) return undefined;
	const cleaned = credentialFreeIntegrationUrl(value);
	if (cleaned === undefined) return undefined;
	try {
		const url = new URL(cleaned);
		if (url.protocol === "file:" || !url.hostname) return undefined;
		return cleaned;
	} catch {
		return /^[^/@:\s]+@[^/:\s]+:.+/.test(cleaned) ? cleaned : undefined;
	}
}

function branchRefLockPath(repositoryPath: string, branch: string): string {
	const canonicalRepository = realpathSync(repositoryPath);
	const headsRoot = join(canonicalRepository, "refs", "heads");
	const refPath = resolve(headsRoot, branch);
	const prefix = headsRoot.endsWith(sep) ? headsRoot : `${headsRoot}${sep}`;
	if (!refPath.startsWith(prefix) || refPath === headsRoot) throw new Error("lane branch ref escapes its repository");
	return `${refPath}.lock`;
}

type WorktreeWriterGuard =
	| { readonly ok: true; readonly release: () => Promise<void> }
	| { readonly ok: false; readonly reason: "locked" | "unverifiable" };

async function resolveLaneBranchTip(
	branch: string,
	repositoryPath: string,
	env: Record<string, string | undefined>,
): Promise<string | undefined> {
	const result = await isolatedRunGit(["rev-parse", "--verify", "--quiet", `refs/heads/${branch}^{commit}`], {
		cwd: repositoryPath,
		env,
		maxOutputBytes: RECLAIM_PROOF_MAX_OUTPUT_BYTES,
	});
	const sha = result.stdout.trim();
	return result.exitCode === 0 && /^(?:[0-9a-f]{40}|[0-9a-f]{64})$/.test(sha) ? sha : undefined;
}

/** Holds the worktree HEAD and lane branch locks so no external writer can move HEAD or the lane branch during reclamation. */
async function acquireWorktreeWriterGuard(
	worktreePath: string,
	repositoryPath: string,
	laneBranch: string,
	env: Record<string, string | undefined>,
): Promise<WorktreeWriterGuard> {
	const gitDirResult = await isolatedRunGit(["rev-parse", "--absolute-git-dir"], {
		cwd: worktreePath,
		env,
		maxOutputBytes: RECLAIM_PROOF_MAX_OUTPUT_BYTES,
	});
	if (gitDirResult.exitCode !== 0) return { ok: false, reason: "unverifiable" };
	const rawGitDir = gitDirResult.stdout.trim();
	if (!rawGitDir) return { ok: false, reason: "unverifiable" };
	let canonicalGitDir: string;
	try {
		canonicalGitDir = canonicalPathIncludingMissing(rawGitDir);
	} catch {
		return { ok: false, reason: "unverifiable" };
	}
	const worktreesRoot = canonicalPathIncludingMissing(join(repositoryPath, "worktrees"));
	const worktreesPrefix = worktreesRoot.endsWith(sep) ? worktreesRoot : `${worktreesRoot}${sep}`;
	if (!canonicalGitDir.startsWith(worktreesPrefix)) return { ok: false, reason: "unverifiable" };
	const symbolic = await isolatedRunGit(["symbolic-ref", "--quiet", "HEAD"], {
		cwd: worktreePath,
		env,
		maxOutputBytes: RECLAIM_PROOF_MAX_OUTPUT_BYTES,
	});
	const locks: string[] = [];
	const addLock = (lock: string) => {
		if (!locks.includes(lock)) locks.push(lock);
	};
	// Always lock the recorded lane branch: a detached or switched worktree HEAD
	// must not leave the durable lane branch ref free to move while it is proven.
	try {
		addLock(branchRefLockPath(repositoryPath, laneBranch));
	} catch {
		return { ok: false, reason: "unverifiable" };
	}
	if (symbolic.exitCode === 0) {
		const ref = symbolic.stdout.trim();
		if (!ref.startsWith("refs/heads/")) return { ok: false, reason: "unverifiable" };
		try {
			addLock(branchRefLockPath(repositoryPath, ref.slice("refs/heads/".length)));
		} catch {
			return { ok: false, reason: "unverifiable" };
		}
	} else if (symbolic.exitCode !== 1) {
		return { ok: false, reason: "unverifiable" };
	}
	addLock(join(canonicalGitDir, "HEAD.lock"));
	const held: PathGuard[] = [];
	try {
		for (const lock of locks) {
			const guard = await acquirePathGuard(lock);
			if (!guard) {
				for (const acquired of held.reverse()) await acquired.release();
				return { ok: false, reason: "locked" };
			}
			held.push(guard);
		}
	} catch (error) {
		for (const acquired of held.reverse()) await acquired.release();
		throw error;
	}
	return {
		ok: true,
		release: async () => {
			for (const acquired of held.reverse()) await acquired.release();
		},
	};
}

function blobOid(data: Buffer, algorithm: string): string {
	const hash = createHash(algorithm);
	hash.update(`blob ${data.length}\0`);
	hash.update(data);
	return hash.digest("hex");
}

function statIdentityMatches(
	left: { readonly dev: number | bigint; readonly ino: number | bigint },
	right: { readonly dev: number | bigint; readonly ino: number | bigint },
): boolean {
	return left.dev === right.dev && left.ino === right.ino;
}

const WORKTREE_READ_FLAGS =
	constants.O_RDONLY |
	((constants as { readonly O_NOFOLLOW?: number }).O_NOFOLLOW ?? 0) |
	((constants as { readonly O_NONBLOCK?: number }).O_NONBLOCK ?? 0);

export async function fileBlobOid(
	path: string,
	expected: Stats,
	algorithm: string,
	budget: ReclaimWorktreeBudget,
): Promise<string | undefined> {
	budget.checkFileSize(expected.size);
	const hash = createHash(algorithm);
	hash.update(`blob ${expected.size}\0`);
	let handle: Awaited<ReturnType<typeof open>> | undefined;
	let timedOut = false;
	try {
		handle = await budget.race(open(path, WORKTREE_READ_FLAGS), (late) => late.close().catch(() => undefined));
		const opened = await budget.race(handle.stat());
		// O_NONBLOCK keeps a raced FIFO from blocking and O_NOFOLLOW refuses a
		// raced symlink; fstat then requires the same regular file that lstat saw.
		if (
			!opened.isFile() ||
			!statIdentityMatches(opened, expected) ||
			opened.size !== expected.size ||
			opened.mode !== expected.mode
		)
			return undefined;
		const buffer = Buffer.allocUnsafe(64 * 1024);
		let offset = 0;
		while (true) {
			budget.checkTime();
			const { bytesRead } = await budget.race(handle.read(buffer, 0, buffer.length, offset));
			if (bytesRead === 0) break;
			budget.consumeBytes(bytesRead);
			hash.update(buffer.subarray(0, bytesRead));
			offset += bytesRead;
		}
		const after = await budget.race(handle.stat());
		if (
			!after.isFile() ||
			!statIdentityMatches(opened, after) ||
			after.size !== opened.size ||
			after.mode !== opened.mode ||
			after.mtimeMs !== opened.mtimeMs ||
			after.ctimeMs !== opened.ctimeMs ||
			offset !== opened.size
		)
			return undefined;
	} catch (error) {
		if (error instanceof ReclaimWorktreeBudgetExhausted) {
			timedOut = true;
			throw error;
		}
		return undefined;
	} finally {
		if (handle !== undefined) {
			if (timedOut) void handle.close().catch(() => undefined);
			else await handle.close().catch(() => undefined);
		}
	}
	return hash.digest("hex");
}

async function budgetedRunGit(
	args: string[],
	options: {
		readonly cwd: string;
		readonly env?: Record<string, string | undefined>;
		readonly maxOutputBytes?: number;
	},
	budget: ReclaimWorktreeBudget,
): ReturnType<typeof runGit> {
	const remaining = budget.remainingMs();
	if (remaining <= 0) throw new ReclaimWorktreeBudgetExhausted("time");
	try {
		return await isolatedRunGit(args, { ...options, timeoutMs: Math.max(1, Math.ceil(remaining)) });
	} catch (error) {
		if (
			error instanceof ProtocolError &&
			(error.detail as { readonly reasonCode?: string } | undefined)?.reasonCode === "git_command_timeout"
		)
			throw new ReclaimWorktreeBudgetExhausted("time");
		throw error;
	}
}

type TreeEntry = {
	readonly kind: "file" | "symlink" | "gitlink";
	readonly executable: boolean;
	readonly oid: string;
};

function parseTreeEntries(stdout: string): Map<string, TreeEntry> {
	const entries = new Map<string, TreeEntry>();
	for (const record of stdout.split("\0")) {
		if (record.length === 0) continue;
		const tab = record.indexOf("\t");
		if (tab <= 0) throw new Error("malformed ls-tree record");
		const [mode, type, oid] = record.slice(0, tab).split(" ");
		const path = record.slice(tab + 1);
		if (!mode || !type || !oid || (oid.length !== 40 && oid.length !== 64) || !/^[0-9a-f]+$/.test(oid))
			throw new Error("malformed ls-tree entry");
		if (type === "commit" && mode === "160000") {
			entries.set(path, { kind: "gitlink", executable: false, oid });
			continue;
		}
		if (type !== "blob") throw new Error(`unsupported tree entry type ${type}`);
		if (mode === "120000") {
			entries.set(path, { kind: "symlink", executable: false, oid });
			continue;
		}
		if (mode === "100644" || mode === "100755") {
			entries.set(path, { kind: "file", executable: mode === "100755", oid });
			continue;
		}
		throw new Error(`unsupported tree entry mode ${mode}`);
	}
	return entries;
}

/**
 * Compares a worktree with its commit using raw filesystem content and the
 * commit's tree objects only. It never runs `git status` or any worker
 * configuration/attributes/filter/clean pipeline, so worker-controlled filters
 * cannot execute and assume-unchanged/skip-worktree flags cannot hide edits.
 */
async function worktreeMatchesCommit(
	root: string,
	commitSha: string,
	objectDir: string,
	env: Record<string, string | undefined>,
	depth: number,
	budget: ReclaimWorktreeBudget,
): Promise<boolean> {
	if (depth > 8) throw new Error("submodule nesting too deep");
	const topLevel = depth === 0;
	if (topLevel) budget.begin();
	try {
		const treeScratch = await budget.race(mkdtemp(join(tmpdir(), "lane-tree-")));
		try {
			const treeEnv = isolatedGitEnv(treeScratch);
			budget.checkTime();
			const init = await budgetedRunGit(["init", "--bare", "--template="], { cwd: treeScratch, env: treeEnv }, budget);
			if (init.exitCode !== 0) throw new Error(init.stderr.trim() || "proof init failed");
			budget.checkTime();
			const list = await budgetedRunGit(
				["ls-tree", "-r", "-z", "--full-tree", commitSha],
				{
					cwd: treeScratch,
					env: { ...treeEnv, GIT_ALTERNATE_OBJECT_DIRECTORIES: objectDir },
					maxOutputBytes: RECLAIM_PROOF_MAX_OUTPUT_BYTES,
				},
				budget,
			);
			if (list.exitCode !== 0) throw new Error(list.stderr.trim() || "ls-tree failed");
			const entries = parseTreeEntries(list.stdout);
			const algorithm = commitSha.length === 64 ? "sha256" : "sha1";
			const resolvedRoot = resolve(root);
			const seen = new Set<string>();
			const stack: { readonly dir: string; readonly rel: string }[] = [{ dir: resolvedRoot, rel: "" }];
			while (stack.length > 0) {
				budget.checkTime();
				const frame = stack.pop()!;
				const names = await budget.race(readdir(frame.dir));
				budget.consumeEntries(names.length);
				for (const name of names) {
					budget.checkTime();
					if (frame.rel === "" && name === ".git") continue;
					const rel = frame.rel === "" ? name : `${frame.rel}/${name}`;
					const abs = join(frame.dir, name);
					let stat: Awaited<ReturnType<typeof lstat>>;
					try {
						stat = await budget.race(lstat(abs));
					} catch (error) {
						if (error instanceof ReclaimWorktreeBudgetExhausted) throw error;
						if (isMissingPath(error)) continue;
						throw error;
					}
					const tracked = entries.get(rel);
					if (stat.isDirectory() && !stat.isSymbolicLink()) {
						if (tracked === undefined) {
							stack.push({ dir: abs, rel });
							continue;
						}
						if (tracked.kind !== "gitlink") return false;
						const subHead = await budgetedRunGit(
							["rev-parse", "--verify", "HEAD^{commit}"],
							{ cwd: abs, env, maxOutputBytes: RECLAIM_PROOF_MAX_OUTPUT_BYTES },
							budget,
						);
						if (subHead.exitCode !== 0 || subHead.stdout.trim() !== tracked.oid) return false;
						const subGitDir = await budgetedRunGit(
							["rev-parse", "--absolute-git-dir"],
							{ cwd: abs, env, maxOutputBytes: RECLAIM_PROOF_MAX_OUTPUT_BYTES },
							budget,
						);
						if (subGitDir.exitCode !== 0) return false;
						const subObjects = join(resolve(subGitDir.stdout.trim()), "objects");
						if (!(await worktreeMatchesCommit(abs, tracked.oid, subObjects, env, depth + 1, budget))) return false;
						seen.add(rel);
						continue;
					}
					if (tracked === undefined) return false;
					if (tracked.kind === "gitlink") return false;
					if (tracked.kind === "symlink") {
						if (!stat.isSymbolicLink()) return false;
						let target: string;
						try {
							target = await budget.race(readlink(abs));
						} catch (error) {
							if (error instanceof ReclaimWorktreeBudgetExhausted) throw error;
							return false;
						}
						let after: Awaited<ReturnType<typeof lstat>> | undefined;
						try {
							after = await budget.race(lstat(abs));
						} catch (error) {
							if (error instanceof ReclaimWorktreeBudgetExhausted) throw error;
							return false;
						}
						if (!after.isSymbolicLink() || !statIdentityMatches(stat, after)) return false;
						const data = Buffer.from(target, "utf8");
						budget.checkFileSize(data.length);
						budget.consumeBytes(data.length);
						if (blobOid(data, algorithm) !== tracked.oid) return false;
					} else {
						if (!stat.isFile() || stat.isSymbolicLink()) return false;
						if (Boolean(stat.mode & 0o100) !== tracked.executable) return false;
						budget.checkFileSize(stat.size);
						if ((await fileBlobOid(abs, stat, algorithm, budget)) !== tracked.oid) return false;
					}
					seen.add(rel);
				}
			}
			return seen.size === entries.size;
		} finally {
			await rm(treeScratch, { recursive: true, force: true });
		}
	} finally {
		if (topLevel) budget.end();
	}
}

function parseIndexEntries(stdout: string): Map<string, TreeEntry> | undefined {
	const entries = new Map<string, TreeEntry>();
	for (const record of stdout.split("\0")) {
		if (record.length === 0) continue;
		const tab = record.indexOf("\t");
		if (tab <= 0) throw new Error("malformed ls-files record");
		const [mode, oid, stage] = record.slice(0, tab).split(" ");
		const path = record.slice(tab + 1);
		if (!mode || !oid || !stage || (oid.length !== 40 && oid.length !== 64) || !/^[0-9a-f]+$/.test(oid))
			throw new Error("malformed ls-files entry");
		if (stage !== "0" || entries.has(path)) return undefined;
		if (mode === "160000") {
			entries.set(path, { kind: "gitlink", executable: false, oid });
			continue;
		}
		if (mode === "120000") {
			entries.set(path, { kind: "symlink", executable: false, oid });
			continue;
		}
		if (mode === "100644" || mode === "100755") {
			entries.set(path, { kind: "file", executable: mode === "100755", oid });
			continue;
		}
		throw new Error(`unsupported index entry mode ${mode}`);
	}
	return entries;
}

/**
 * Verifies the per-worktree index equals HEAD's tree. Index flags are not
 * consulted: any staged blob, mode, addition, deletion, or conflict stage is
 * a staged change even when the worktree bytes were restored to HEAD.
 */
async function indexMatchesCommit(
	worktreePath: string,
	commitSha: string,
	objectDir: string,
	env: Record<string, string | undefined>,
	budget: ReclaimWorktreeBudget,
): Promise<boolean> {
	const tree = await budgetedRunGit(
		["ls-tree", "-r", "-z", "--full-tree", commitSha],
		{
			cwd: worktreePath,
			env: { ...env, GIT_ALTERNATE_OBJECT_DIRECTORIES: objectDir },
			maxOutputBytes: RECLAIM_PROOF_MAX_OUTPUT_BYTES,
		},
		budget,
	);
	if (tree.exitCode !== 0) throw new Error(tree.stderr.trim() || "ls-tree failed");
	const expected = parseTreeEntries(tree.stdout);
	const index = await budgetedRunGit(["ls-files", "--stage", "-z"], { cwd: worktreePath, env }, budget);
	if (index.exitCode !== 0) throw new Error(index.stderr.trim() || "ls-files failed");
	const actual = parseIndexEntries(index.stdout);
	if (actual === undefined || actual.size !== expected.size) return false;
	for (const [path, entry] of expected) {
		const indexed = actual.get(path);
		if (indexed === undefined || indexed.kind !== entry.kind || indexed.executable !== entry.executable) return false;
		if (indexed.oid !== entry.oid) return false;
	}
	return true;
}

/**
 * Verifies only the raw quarantined worktree bytes against a commit tree when
 * Git already removed the worktree's admin registration (and with it the
 * per-worktree index and .git target).
 */
async function quarantinedWorktreeBytesMatchCommit(
	worktreePath: string,
	repositoryPath: string,
	commitSha: string,
	budget: ReclaimWorktreeBudget,
): Promise<WorktreeCleanliness> {
	let directory: string | undefined;
	try {
		directory = await budget.race(mkdtemp(join(tmpdir(), "lane-status-")), (late) =>
			rm(late, { recursive: true, force: true }).catch(() => undefined),
		);
		const env = isolatedGitEnv(directory);
		const objectDir = join(resolve(repositoryPath), "objects");
		const clean = await worktreeMatchesCommit(worktreePath, commitSha, objectDir, env, 0, budget);
		return clean ? { status: "clean", headSha: commitSha } : { status: "dirty" };
	} catch (error) {
		if (error instanceof ReclaimWorktreeBudgetExhausted) return { status: "exhausted", detail: error.detail };
		return { status: "error" };
	} finally {
		if (directory !== undefined) await rm(directory, { recursive: true, force: true });
	}
}

/**
 * Independent cleanliness check against HEAD using raw worktree content and
 * trusted Git plumbing only. Worker-controlled index flags, filters, and
 * attributes are never consulted.
 */
async function independentWorktreeCleanliness(
	worktreePath: string,
	repositoryPath: string,
	budget: ReclaimWorktreeBudget,
): Promise<WorktreeCleanliness> {
	let directory: string | undefined;
	try {
		directory = await budget.race(mkdtemp(join(tmpdir(), "lane-status-")), (late) =>
			rm(late, { recursive: true, force: true }).catch(() => undefined),
		);
		const env = isolatedGitEnv(directory);
		const head = await budgetedRunGit(
			["rev-parse", "--verify", "HEAD^{commit}"],
			{ cwd: worktreePath, env, maxOutputBytes: RECLAIM_PROOF_MAX_OUTPUT_BYTES },
			budget,
		);
		const headSha = head.stdout.trim();
		if (head.exitCode !== 0 || !/^(?:[0-9a-f]{40}|[0-9a-f]{64})$/.test(headSha)) return { status: "error" };
		const objectDir = join(resolve(repositoryPath), "objects");
		if (!(await worktreeMatchesCommit(worktreePath, headSha, objectDir, env, 0, budget))) return { status: "dirty" };
		if (!(await indexMatchesCommit(worktreePath, headSha, objectDir, env, budget))) return { status: "dirty" };
		return { status: "clean", headSha };
	} catch (error) {
		if (error instanceof ReclaimWorktreeBudgetExhausted) return { status: "exhausted", detail: error.detail };
		return { status: "error" };
	} finally {
		if (directory !== undefined) await rm(directory, { recursive: true, force: true });
	}
}

/** NUL separates commits; remove only leading log separators, never path whitespace. */
function commitChanges(stdout: string): string[] {
	return stdout
		.split("\0")
		.slice(1)
		.map((change) => change.replace(/^\n+/, ""));
}

// Candidate index only: a clean rebase can shift hunks and change both blobs.
function changeKey(patch: string): string {
	if (patch.includes("\uFFFD")) return "";
	return patch
		.replace(/^index [a-f0-9]{40}\.\.[a-f0-9]{40}(?=(?: \d+)?\n--- )/gm, "index")
		.replace(/^@@ -\d+(,\d+)? \+\d+(,\d+)? @@.*$/gm, "@@ -$1 +$2 @@");
}

// Matching context may refer to another copy of a repeated block. Replay the
// lane edit on the candidate's preimage and require its exact result. Git
// writes the temporary blobs inside the disposable proof repository.
async function matchesReplayedBlobs(
	lane: string,
	base: string,
	git: (args: string[]) => ReturnType<typeof runGit>,
): Promise<boolean> {
	const ids = /^index ([a-f0-9]{40})\.\.([a-f0-9]{40})(?=(?: \d+)?\n--- )/gm;
	const targets = [...base.matchAll(ids)];
	const edits = [...lane.matchAll(ids)];
	if (!edits.length || edits.length !== targets.length) return false;
	for (const [i, edit] of edits.entries()) {
		const target = targets[i];
		if (!target) return false;
		if (edit[1] === target[1]) {
			if (edit[2] !== target[2]) return false;
			continue;
		}
		const files: string[] = [];
		for (const oid of [target[1], edit[1], edit[2]]) {
			if (!oid) return false;
			const unpack = await git(["unpack-file", oid]);
			if (unpack.exitCode !== 0) return false;
			files.push(unpack.stdout.trim());
		}
		const merge = await git(["merge-file", "--", ...files]);
		if (merge.exitCode !== 0) return false;
		if (!files[0]) return false;
		const hash = await git(["hash-object", "--no-filters", "--", files[0]]);
		if (hash.exitCode !== 0 || hash.stdout.trim() !== target[2]) return false;
	}
	return true;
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

function diagnostic(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}
