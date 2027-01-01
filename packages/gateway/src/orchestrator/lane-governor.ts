import { createHash } from "node:crypto";
import {
	constants,
	existsSync,
	lstatSync,
	mkdirSync,
	readdirSync,
	readFileSync,
	realpathSync,
	renameSync,
	type Stats,
	statfsSync,
	statSync,
} from "node:fs";
import {
	copyFile,
	lstat,
	mkdir,
	mkdtemp,
	open,
	readdir,
	readFile,
	readlink,
	rename,
	rm,
	writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";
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
import {
	integrationProofUrl,
	isGitRemoteUrl,
	isScpLikeGitUrl,
	isSshIntegrationUrl,
	killGroup,
	remoteIntegrationUrl,
	runGit,
	stripGitNewline,
} from "./git-command";
import { sanitizeDiagnostic } from "./rebind";
import type { SessionContainmentStatus } from "./session-cgroup";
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

/** A port without a containment provider cannot authorize any reclaim deletion. */
function unsupportedWriterContainment(): SessionContainmentStatus {
	return {
		available: false,
		provider: "none",
		platform: process.platform,
		reason: "provider_unsupported",
	};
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
		record.reclaimDeletingAt ?? null,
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
	/** Overall deadline for the origin fetch proofs one retirement runs. */
	readonly retireProofTimeoutMs?: number;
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
	/**
	 * Whether this host can prove the OS-enforced writer-containment boundary a
	 * reclaim needs. When unavailable, every eligible terminal worktree is
	 * retained and the capability is reported instead of silently retried.
	 */
	readonly writerContainment: SessionContainmentStatus;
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
	readonly #retireProofTimeoutMs: number;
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
	#writerContainment: SessionContainmentStatus | null = null;
	#writerContainmentNoticeKey: string | undefined;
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
		this.#retireProofTimeoutMs = positiveInteger(
			options.retireProofTimeoutMs,
			DEFAULT_RETIRE_PROOF_TIMEOUT_MS,
			"retireProofTimeoutMs",
		);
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
					proofFetchMaxBytes: this.#proofFetchMaxBytes,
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
		// Capability first: an unavailable OS boundary is reported once and makes
		// every later writer gate fail closed for this pass.
		this.#writerContainment = await this.#writerContainmentStatus();
		this.#noteWriterContainment(this.#writerContainment);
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
			// A host without an OS writer-containment boundary can never authorize a
			// deletion. Skip the per-lane proof work (quarantine churn and remote
			// fetches) instead of retrying an impossible gate every sweep; the
			// capability notice above already states why nothing is reclaimed.
			if (this.#writerContainment?.available !== true) continue;
			try {
				let cacheable = false;
				let candidateSnapshotKey: string | undefined;
				const outcome = await this.#port.runExclusive(workSessionKey(name), async () => {
					if (this.#stopped || this.#database.bindings.isQuarantined("work", laneJobIdentity(name).jobId))
						return skipped;
					const record = this.#job(name);
					if (!record || record === "corrupt") return skipped;
					if (record.reclaimedAt !== undefined) {
						// The durable reclamation committed, so the session boundaries are no
						// longer crash evidence; retire them before they consume the fixed
						// containment-proof walk budget. A crash before this point retries here.
						await this.#releaseReclaimedSessionContainment(record);
						return skipped;
					}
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
							const reclaimDeleting = record.reclaimDeletingAt !== undefined;
							const restoreQuarantine = async (): Promise<void> => {
								// Restoring after the deletion phase, or without a Git worktree
								// registration, would leave a dangling or partial checkout; never
								// do that.
								if (reclaimDeleting || !worktreeRegistered || quarantineInfo === undefined || existsSync(worktreePath))
									return;
								try {
									await rename(quarantinePath, worktreePath);
								} catch (error) {
									this.#log(
										`lane_reclaim_failed name=${name} reason=worktree_restore_failed detail=${sanitizeDiagnostic(diagnostic(error))}`,
										"error",
									);
									return;
								}
								try {
									await removeReclaimAdminProof(worktreePath);
								} catch (error) {
									this.#log(
										`lane_reclaim_proof_cleanup_failed name=${name} detail=${sanitizeDiagnostic(diagnostic(error))}`,
										"warn",
									);
								}
							};
							// Positive writer exclusion, OS-enforced containment proof, and a
							// fresh content/index revalidation are required before
							// crash-finalization deletes quarantined bytes.
							if (
								!(await this.#sessionWritersExcluded(
									this.#laneSessionIds(record),
									worktreePath,
									[worktreePath, quarantinePath],
									{ requireOsContainment: true },
								))
							) {
								this.#log(`lane_reclaim_skipped name=${name} reason=${this.#writerGateReason()}`, "warn");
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
									const proof = await readReclaimAdminProof(worktreePath, repositoryPath);
									if (!proof.ok) {
										this.#log(
											`lane_reclaim_skipped name=${name} reason=reclaim_admin_proof_invalid detail=${sanitizeDiagnostic(proof.reason)}`,
											"warn",
										);
										return skipped;
									}
									const bytes = await quarantinedWorktreeBytesMatchCommit(
										quarantinePath,
										repositoryPath,
										reclaimIntent.headSha,
										quarantineBudget,
										reclaimDeleting,
										{
											currentRoot: quarantinePath,
											originalRoot: worktreePath,
											...(proof.proof === undefined
												? {}
												: {
														adminRemap: proof.proof.adminRemap,
														proofSubmodules: proof.proof.proofSubmodules,
													}),
										},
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
										{ currentRoot: quarantinePath, originalRoot: worktreePath },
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
								// Unregister the worktree before entering the persisted deletion
								// phase, matching normal reclamation. A registered worktree in the
								// deletion phase must stay recoverable instead of being stranded
								// if removal throws or the gateway exits before pruning.
								if (worktreeRegistered) {
									// Writers are excluded and the registration still owns the
									// submodule Git directories that removal deletes; revalidate
									// nested unpublished history before unregistering.
									const nestedHistory = await reclaimNestedRepositoryHistory(
										worktreePath,
										repositoryPath,
										this.#proofFetchMaxBytes,
										{ inspectPath: quarantinePath },
									);
									if (nestedHistory !== undefined) {
										this.#log(
											`lane_reclaim_skipped name=${name} reason=nested_repository_history detail=${sanitizeDiagnostic(nestedHistory)}`,
											"warn",
										);
										await restoreQuarantine();
										return skipped;
									}
									const recoveryFilterOverrides = await worktreeFilterOverrides(quarantinePath, env);
									if (recoveryFilterOverrides === undefined) {
										this.#log(`lane_reclaim_skipped name=${name} reason=git_config_unreadable`, "warn");
										return skipped;
									}
									const proof = await prepareReclaimAdminProof(repositoryPath, worktreePath, quarantinePath);
									if (!proof.ok) {
										this.#log(
											`lane_reclaim_failed name=${name} reason=reclaim_admin_proof_failed detail=${sanitizeDiagnostic(proof.reason)}`,
											"error",
										);
										return skipped;
									}
									const removed = await isolatedRunGit(
										[...recoveryFilterOverrides, "worktree", "remove", "--", worktreePath],
										{ cwd: repositoryPath, env },
									);
									if (removed.exitCode !== 0) {
										await removeReclaimAdminProof(worktreePath).catch(() => undefined);
										const detail = sanitizeDiagnostic(removed.stderr.trim() || "unknown error");
										this.#log(
											`lane_reclaim_failed name=${name} reason=git_worktree_remove_failed detail=${detail}`,
											"error",
										);
										return skipped;
									}
									let stillRegistered: boolean;
									try {
										stillRegistered = !(await worktreeIsUnregistered(repositoryPath, worktreePath, env));
									} catch (error) {
										this.#log(
											`lane_reclaim_failed name=${name} reason=git_worktree_verify_failed detail=${sanitizeDiagnostic(diagnostic(error))}`,
											"error",
										);
										return skipped;
									}
									if (stillRegistered) {
										this.#log(`lane_reclaim_failed name=${name} reason=worktree_remains`, "error");
										return skipped;
									}
									worktreeRegistered = false;
								}
								// Persist the destructive deletion phase before recursive removal so
								// a crash mid-removal can resume against the same expected tree.
								if (!this.#markReclaimDeleting(name, record, now, reclaimIntent.headSha)) {
									this.#log(`lane_reclaim_failed name=${name} reason=job_changed_after_intent`, "error");
									return skipped;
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
							try {
								await removeReclaimAdminProof(worktreePath);
							} catch (error) {
								this.#log(
									`lane_reclaim_proof_cleanup_failed name=${name} detail=${sanitizeDiagnostic(diagnostic(error))}`,
									"warn",
								);
							}
							if (!this.#markReclaimed(name, record, now)) {
								this.#log(`lane_reclaim_failed name=${name} reason=job_changed_after_remove`, "error");
								return skipped;
							}
							await this.#releaseReclaimedSessionContainment(record);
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
						const nestedHistory = await reclaimNestedRepositoryHistory(
							worktreePath,
							repositoryPath,
							this.#proofFetchMaxBytes,
						);
						if (nestedHistory !== undefined) {
							this.#log(
								`lane_reclaim_skipped name=${name} reason=nested_repository_history detail=${sanitizeDiagnostic(nestedHistory)}`,
								"warn",
							);
							cacheable = true;
							return {
								reclaimed: false,
								eligible: false,
								bytes: 0,
								dirty: false,
								unprovenLanding: false,
							};
						}
						const filterOverrides = await worktreeFilterOverrides(worktreePath, env);
						if (filterOverrides === undefined) {
							this.#log(`lane_reclaim_skipped name=${name} reason=git_config_unreadable`, "warn");
							return skipped;
						}
						// Move the whole worktree off its path BEFORE the final verification.
						// Clearing write bits alone cannot exclude a same-UID writer that chmods
						// and rewrites a tracked file while assume-unchanged/skip-worktree hides
						// it from Git status; the atomic path cutover makes path-based writes
						// fail, and the post-move raw scan re-checks the bytes underneath the
						// quarantined path. File modes are fenced only after writer exclusion
						// so an untrusted hardlink cannot make this gateway chmod an external
						// inode.
						const fenceJournalPath = reclaimFenceJournalPath(laneRoot, worktreePath);
						let quarantinePath: string | undefined;
						let restoreOnExit = true;
						let fenced: FencedWorktreeFile[] | undefined;
						let fenceCleared = false;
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
							// jobs/descendants under an OS-enforced containment/termination
							// boundary; broker liveness alone is not process-exit proof.
							if (
								!(await this.#sessionWritersExcluded(
									this.#laneSessionIds(record),
									worktreePath,
									[worktreePath, quarantinePath],
									{ requireOsContainment: true },
								))
							) {
								this.#log(`lane_reclaim_skipped name=${name} reason=${this.#writerGateReason()}`, "warn");
								return skipped;
							}
							// Writers are now excluded under the OS boundary. Fence modes only
							// here, and refuse hardlinked inodes instead of mutating an inode
							// shared with a path outside the worktree.
							const fenceFiles = await fenceWorktreeWrites(quarantinePath, fenceJournalPath, worktreePath);
							if (fenceFiles === undefined) {
								this.#log(`lane_reclaim_skipped name=${name} reason=worktree_fence_failed`, "warn");
								return skipped;
							}
							fenced = fenceFiles;
							// The original worktree path no longer exists; re-verify the raw bytes
							// underneath the quarantined path AFTER writer exclusion. Any write
							// that raced earlier scans, including chmod plus hidden-index-flag
							// edits, is detected here and the worktree is moved back and retained.
							const movedCleanliness = await independentWorktreeCleanliness(
								quarantinePath,
								repositoryPath,
								worktreeBudget,
								{ currentRoot: quarantinePath, originalRoot: worktreePath },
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
							// Writers are excluded, so any nested unpublished refs a lingering
							// worker created before termination are now stable. Revalidate before
							// unregistering the worktree, which deletes its submodule Git dirs.
							const movedNestedHistory = await reclaimNestedRepositoryHistory(
								worktreePath,
								repositoryPath,
								this.#proofFetchMaxBytes,
								{ inspectPath: quarantinePath },
							);
							if (movedNestedHistory !== undefined) {
								this.#log(
									`lane_reclaim_skipped name=${name} reason=nested_repository_history detail=${sanitizeDiagnostic(movedNestedHistory)}`,
									"warn",
								);
								cacheable = true;
								return {
									reclaimed: false,
									eligible: false,
									bytes: 0,
									dirty: false,
									unprovenLanding: false,
								};
							}
							// Restore modes while the quarantined files still exist, then clear
							// the journal. Deleting a fence-journaled path first would make an
							// unresolved inode look resolved via ENOENT.
							if (!(await restoreWorktreeWrites(quarantinePath, fenced))) {
								this.#log(`lane_reclaim_failed name=${name} reason=worktree_fence_restore_failed`, "error");
								return skipped;
							}
							await removeFenceJournal(fenceJournalPath);
							fenceCleared = true;
							const proof = await prepareReclaimAdminProof(repositoryPath, worktreePath, quarantinePath);
							if (!proof.ok) {
								this.#log(
									`lane_reclaim_failed name=${name} reason=reclaim_admin_proof_failed detail=${sanitizeDiagnostic(proof.reason)}`,
									"error",
								);
								return skipped;
							}
							const removed = await isolatedRunGit([...filterOverrides, "worktree", "remove", "--", worktreePath], {
								cwd: repositoryPath,
								env,
							});
							if (removed.exitCode !== 0) {
								await removeReclaimAdminProof(worktreePath).catch(() => undefined);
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
							// Persist the destructive deletion phase before recursive removal so
							// an interrupted delete can resume against the same expected tree.
							if (!this.#markReclaimDeleting(name, record, now, headSha)) {
								this.#log(`lane_reclaim_failed name=${name} reason=job_changed_after_intent`, "error");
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
							try {
								await removeReclaimAdminProof(worktreePath);
							} catch (error) {
								this.#log(
									`lane_reclaim_proof_cleanup_failed name=${name} detail=${sanitizeDiagnostic(diagnostic(error))}`,
									"warn",
								);
							}
							if (!this.#markReclaimed(name, record, now)) {
								this.#log(`lane_reclaim_failed name=${name} reason=job_changed_after_remove`, "error");
								return skipped;
							}
							await this.#releaseReclaimedSessionContainment(record);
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
								if (quarantinePath === undefined && existsSync(worktreePath)) {
									try {
										await removeReclaimAdminProof(worktreePath);
									} catch (error) {
										this.#log(
											`lane_reclaim_proof_cleanup_failed name=${name} detail=${sanitizeDiagnostic(diagnostic(error))}`,
											"warn",
										);
									}
								}
							}
							if (fenced !== undefined && !fenceCleared) {
								const restoreRoot = existsSync(worktreePath)
									? worktreePath
									: quarantinePath !== undefined && existsSync(quarantinePath)
										? quarantinePath
										: undefined;
								if (restoreRoot === undefined) {
									this.#log(`lane_reclaim_failed name=${name} reason=worktree_fence_restore_failed`, "error");
								} else {
									const restored = await restoreWorktreeWrites(restoreRoot, fenced);
									if (restored) await removeFenceJournal(fenceJournalPath);
									else this.#log(`lane_reclaim_failed name=${name} reason=worktree_fence_restore_failed`, "error");
								}
							}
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
			writerContainment: this.#writerContainment ?? unsupportedWriterContainment(),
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
	 * Best-effort retirement of the per-session cgroup boundaries of a durably
	 * reclaimed lane. The containment proof needs them until `reclaimedAt`
	 * commits; afterwards they are stale directories that every later proof walk
	 * must still visit. A refused removal keeps its durable record so a later
	 * reclamation pass retries instead of losing the evidence.
	 */
	async #releaseReclaimedSessionContainment(record: LaneJobRecord): Promise<void> {
		if (this.#port.releaseSessionContainment === undefined) return;
		try {
			await this.#port.releaseSessionContainment({ sessionIds: this.#laneSessionIds(record) });
		} catch (error) {
			this.#log(
				`lane_session_cgroup_release_failed jobId=${record.jobId} detail=${sanitizeDiagnostic(diagnostic(error))}`,
				"warn",
			);
		}
	}

	/**
	 * Whether this host can prove the OS-enforced writer-containment boundary
	 * reclamation requires. The port reports the capability; a port without it
	 * (or one that throws) is treated as unsupported, never as proof.
	 */
	async #writerContainmentStatus(): Promise<SessionContainmentStatus> {
		try {
			const status = await this.#port.sessionContainmentStatus?.();
			if (status !== undefined) return status;
		} catch {
			// An unreadable capability is not an available boundary.
		}
		return unsupportedWriterContainment();
	}

	/**
	 * Reports an unavailable boundary once per capability state. A host that cannot
	 * establish the boundary keeps every eligible worktree (fail closed), so the
	 * operator must see why reclamation is not making progress instead of inferring
	 * it from silence. The available state is not logged: this callback defaults to
	 * stdout, which is the protocol channel of a stdio server.
	 */
	#noteWriterContainment(status: SessionContainmentStatus): void {
		if (status.available) {
			this.#writerContainmentNoticeKey = undefined;
			return;
		}
		const key = `${status.provider}:${status.platform}:${status.reason}`;
		if (this.#writerContainmentNoticeKey === key) return;
		this.#writerContainmentNoticeKey = key;
		this.#log(
			`lane_reclaim_containment_unavailable provider=none platform=${status.platform} reason=${status.reason} ` +
				"impact=terminal_worktrees_retained docs=docs/runbooks/gajaeway-v1.md#os-writer-containment-for-lane-reclamation",
			"warn",
		);
	}

	#writerGateReason(): string {
		return this.#writerContainment?.available === false ? "os_containment_unavailable" : "session_writers_not_excluded";
	}

	/**
	 * Positive writer exclusion before a binding is cleared, a worktree is removed,
	 * or quarantined bytes are deleted. Broker liveness alone never proves the host
	 * process exited: the port must prove the exact session host (and its writer
	 * jobs/descendants) can no longer write. Reclamation additionally requires an
	 * explicit OS-enforced containment/termination boundary covering detached
	 * descendants; without that proof the worktree is retained fail-closed.
	 */
	async #sessionWritersExcluded(
		sessionIds: readonly string[],
		repo: string,
		paths: readonly string[] = [],
		options: { readonly requireOsContainment?: boolean } = {},
	): Promise<boolean> {
		if (sessionIds.length === 0) return false;
		if (options.requireOsContainment && this.#writerContainment?.available !== true) return false;
		if (options.requireOsContainment && !this.#port.hostWritersContainmentProven) return false;
		for (const sessionId of sessionIds) {
			try {
				if (
					options.requireOsContainment &&
					(await this.#port.hostWritersContainmentProven?.({ sessionId, repo, paths })) !== true
				)
					return false;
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

	#markReclaimDeleting(name: string, expected: LaneJobRecord, now: number, headSha: string): boolean {
		const current = this.#job(name);
		if (
			!current ||
			current === "corrupt" ||
			current.reclaimedAt !== undefined ||
			current.state !== expected.state ||
			current.updatedAt !== expected.updatedAt ||
			current.attempts.some((attempt) => attempt.endedAt === undefined) ||
			this.activeLanes().some((lane) => lane.name === name) ||
			currentReclaimIntent(current)?.headSha !== headSha
		)
			return false;
		if (current.reclaimDeletingAt !== undefined) return true;
		const deletingRecord: LaneJobRecord = {
			...current,
			reclaimDeletingAt: new Date(now).toISOString(),
		};
		const { laneKey } = laneJobIdentity(name);
		this.#database.transaction((tx) =>
			this.#database.work.putLaneJob(tx, {
				jobId: deletingRecord.jobId,
				laneKey,
				state: deletingRecord.state,
				createdAt: deletingRecord.createdAt,
				updatedAt: deletingRecord.updatedAt,
				lane: deletingRecord.lane,
				json: JSON.stringify(deletingRecord),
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
			reclaimDeletingAt: _reclaimDeletingAt,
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
	 * 1. the lane head is an ancestor of the freshly fetched integration-base
	 *    tip (regular merge), or
	 * 2. every lane-only commit is single-parent and has a patch-equivalent
	 *    counterpart on the base (rebase/cherry-pick), or
	 * 3. the combined lane changes exactly match a base commit (squash).
	 *
	 * HEAD merely being reachable from some remote-tracking ref, or from the
	 * lane's own branch, is NOT sufficient: only the recorded integration ref
	 * is fetched and compared. Anything else — including a clean push to the
	 * lane's own remote branch — fails closed: the worktree keeps its commits and stays resumable. A lane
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
				GIT_ALLOW_PROTOCOL: "file:git:http:https:ssh",
				// Keep batch mode (no interactive prompts) but allow the trusted gateway
				// user's SSH config (host aliases, ports, IdentityFile, ProxyJump).
				GIT_SSH_COMMAND: "ssh -o BatchMode=yes",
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
			// HTTPS uses the gateway user's trusted global credential helpers; SSH uses
			// the trusted gateway agent socket, known_hosts, and ~/.ssh/config.
			// Worker-controlled Git config stays isolated (/dev/null) and the scratch
			// cwd remains the proof repository.
			const sshOrigin = isSshIntegrationUrl(origin);
			const fetchEnv: Record<string, string | undefined> = { ...env };
			if (/^https?:\/\//i.test(origin)) {
				if (process.env.HOME !== undefined) fetchEnv.HOME = process.env.HOME;
				if (process.env.XDG_CONFIG_HOME !== undefined) fetchEnv.XDG_CONFIG_HOME = process.env.XDG_CONFIG_HOME;
				if (process.env.GIT_CONFIG_GLOBAL !== undefined) fetchEnv.GIT_CONFIG_GLOBAL = process.env.GIT_CONFIG_GLOBAL;
				else delete fetchEnv.GIT_CONFIG_GLOBAL;
			} else if (sshOrigin) {
				if (process.env.HOME !== undefined) fetchEnv.HOME = process.env.HOME;
				if (process.env.SSH_AUTH_SOCK !== undefined) fetchEnv.SSH_AUTH_SOCK = process.env.SSH_AUTH_SOCK;
				if (process.env.SSH_AGENT_PID !== undefined) fetchEnv.SSH_AGENT_PID = process.env.SSH_AGENT_PID;
			}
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

		const gitHome = await mkdtemp(join(tmpdir(), "lane-cleanup-git-"));
		try {
			const env = isolatedGitEnv(gitHome);
			const cleanupGit = (args: string[]) => isolatedRunGit(args, { cwd: repository, env });

			const pruneIfUnregistered = async (stderr: string): Promise<void> => {
				// External deletion leaves a stale administrative worktree record. Prune
				// only after confirming the path is absent, then verify it is unregistered.
				const pruneResult = await cleanupGit(["worktree", "prune"]);
				if (pruneResult.exitCode !== 0) {
					const pruneError = pruneResult.stderr.trim() || "unknown error";
					throw new Error(`git worktree prune failed: ${pruneError}`);
				}
				const listResult = await cleanupGit(["worktree", "list", "--porcelain"]);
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
					if (!head.ok)
						throw new Error(`worktree cleanup failed: could not capture final worktree HEAD: ${head.reason}`);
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
					const removeResult = await cleanupGit(["worktree", "remove", worktreePath]);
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
					const removeResult = await cleanupGit(["worktree", "remove", worktreePath]);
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
					const branchResult = await cleanupGit(["update-ref", "-d", branchRef, branchTip]).catch((error: unknown) => ({
						exitCode: -1,
						stdout: "",
						stderr: error instanceof Error ? error.message : String(error),
					}));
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
		} finally {
			await rm(gitHome, { recursive: true, force: true });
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

const ISOLATED_GIT_CONFIG = [
	["core.hooksPath", "/dev/null"],
	["core.fsmonitor", "false"],
	["core.attributesFile", "/dev/null"],
] as const;

/** Minimal environment for gateway Git children that must never see gateway secrets or user config. */
function isolatedGitEnv(home: string): Record<string, string | undefined> {
	const env: Record<string, string | undefined> = {
		PATH: process.env.PATH,
		HOME: home,
		GIT_CONFIG_NOSYSTEM: "1",
		GIT_CONFIG_GLOBAL: "/dev/null",
		GIT_OPTIONAL_LOCKS: "0",
		GIT_CONFIG_COUNT: String(ISOLATED_GIT_CONFIG.length),
	};
	ISOLATED_GIT_CONFIG.forEach(([key, value], index) => {
		env[`GIT_CONFIG_KEY_${index}`] = key;
		env[`GIT_CONFIG_VALUE_${index}`] = value;
	});
	return env;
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
	return runGit(args, {
		cwd: options.cwd,
		...(options.env === undefined ? {} : { env: options.env }),
		...(options.maxOutputBytes === undefined ? {} : { maxOutputBytes: options.maxOutputBytes }),
		...(options.timeoutMs === undefined ? {} : { timeoutMs: options.timeoutMs }),
	});
}

function reclaimQuarantinePath(worktreePath: string): string {
	return join(dirname(worktreePath), `.${basename(worktreePath)}.reclaim`);
}

const RECLAIM_ADMIN_PROOF_MANIFEST = "reclaim-admin.json";
const RECLAIM_ADMIN_PROOF_VERSION = 2;

function reclaimAdminProofPath(worktreePath: string): string {
	return join(dirname(worktreePath), `.${basename(worktreePath)}.reclaim-admin`);
}

function reclaimAdminProofTempPath(worktreePath: string): string {
	return `${reclaimAdminProofPath(worktreePath)}.tmp`;
}

async function removeReclaimAdminProof(worktreePath: string): Promise<void> {
	await rm(reclaimAdminProofTempPath(worktreePath), { recursive: true, force: true });
	await rm(reclaimAdminProofPath(worktreePath), { recursive: true, force: true });
}

async function copyReclaimProofTree(source: string, destination: string): Promise<string | undefined> {
	const sourceStat = await lstat(source);
	if (!sourceStat.isDirectory() || sourceStat.isSymbolicLink()) return "submodule metadata is not a real directory";
	await mkdir(destination, { recursive: true, mode: 0o700 });
	for (const entry of await readdir(source)) {
		const from = join(source, entry);
		const to = join(destination, entry);
		const stat = await lstat(from);
		if (stat.isSymbolicLink()) return `submodule metadata contains a symlink: ${entry}`;
		if (stat.isDirectory()) {
			const nested = await copyReclaimProofTree(from, to);
			if (nested !== undefined) return nested;
			continue;
		}
		if (!stat.isFile()) return `submodule metadata contains an unsupported entry: ${entry}`;
		await copyFile(from, to, constants.COPYFILE_EXCL);
	}
	return undefined;
}

/**
 * Copies the linked worktree's submodule Git directories outside the worktree
 * registration before `git worktree remove` deletes them, so crash recovery can
 * still verify quarantined submodule bytes against the persisted superproject
 * HEAD. The manifest records each initialized submodule's checkout-relative
 * path and snapshot location so recovery can also verify a submodule whose
 * `.git` pointer was partially deleted. Returns ok without a proof when the
 * worktree has no initialized submodules.
 */
async function prepareReclaimAdminProof(
	repositoryPath: string,
	worktreePath: string,
	checkoutPath: string,
): Promise<{ readonly ok: true } | { readonly ok: false; readonly reason: string }> {
	const admin = await registeredWorktreeAdmin(repositoryPath, worktreePath);
	if (!admin.ok) return { ok: false, reason: admin.reason };
	try {
		await removeReclaimAdminProof(worktreePath);
	} catch (error) {
		return { ok: false, reason: `cannot clear stale reclaim proof: ${sanitizeDiagnostic(diagnostic(error))}` };
	}
	if (admin.dir === undefined) return { ok: true };
	const modulesPath = join(admin.dir, "modules");
	let modulesStat: Awaited<ReturnType<typeof lstat>>;
	try {
		modulesStat = await lstat(modulesPath);
	} catch (error) {
		if (isMissingPath(error)) return { ok: true };
		return { ok: false, reason: `cannot inspect submodule metadata: ${sanitizeDiagnostic(diagnostic(error))}` };
	}
	if (!modulesStat.isDirectory() || modulesStat.isSymbolicLink())
		return { ok: false, reason: "submodule metadata is not a real directory" };
	let entries: string[];
	try {
		entries = await readdir(modulesPath);
	} catch (error) {
		return { ok: false, reason: `cannot read submodule metadata: ${sanitizeDiagnostic(diagnostic(error))}` };
	}
	if (entries.length === 0) return { ok: true };
	const adminDir = canonicalPathIncludingMissing(admin.dir);
	const checkoutRoot: CheckoutRoot = {
		label: "",
		workTree: checkoutPath,
		originalWorkTree: worktreePath,
		gitDir: admin.dir,
		ownedRoots: [checkoutPath, repositoryPath],
	};
	const tree = await collectCheckoutTree(checkoutRoot);
	if (!tree.ok) return { ok: false, reason: `cannot map submodule metadata: ${tree.reason}` };
	const submodules: Record<string, string> = {};
	for (const node of tree.nodes.slice(1)) {
		const relPath = node.root.relativePath;
		const gitDir = node.root.gitDir;
		if (relPath === undefined || gitDir === undefined) continue;
		const canonicalGitDir = canonicalPathIncludingMissing(gitDir);
		if (canonicalGitDir === adminDir || !pathWithin(canonicalGitDir, adminDir)) continue;
		const rel = relative(adminDir, canonicalGitDir);
		const segments = rel.split(sep);
		if (segments.length === 0 || segments.some((segment) => !segment || segment === "." || segment === ".."))
			return { ok: false, reason: `submodule ${relPath} metadata path is invalid` };
		submodules[relPath] = segments.join("/");
	}
	const proofPath = reclaimAdminProofPath(worktreePath);
	const tempPath = reclaimAdminProofTempPath(worktreePath);
	try {
		const copyError = await copyReclaimProofTree(modulesPath, join(tempPath, "modules"));
		if (copyError !== undefined) {
			await rm(tempPath, { recursive: true, force: true });
			return { ok: false, reason: copyError };
		}
		await writeFile(
			join(tempPath, RECLAIM_ADMIN_PROOF_MANIFEST),
			JSON.stringify({
				version: RECLAIM_ADMIN_PROOF_VERSION,
				adminDir,
				submodules,
			}),
			{ mode: 0o600 },
		);
		await rename(tempPath, proofPath);
		return { ok: true };
	} catch (error) {
		await rm(tempPath, { recursive: true, force: true }).catch(() => undefined);
		return { ok: false, reason: sanitizeDiagnostic(diagnostic(error)) };
	}
}

type ReclaimAdminProof = {
	readonly adminRemap: { readonly from: string; readonly to: string };
	readonly proofSubmodules: ReadonlyMap<string, string>;
};

async function readReclaimAdminProof(
	worktreePath: string,
	repositoryPath: string,
): Promise<
	{ readonly ok: true; readonly proof?: ReclaimAdminProof } | { readonly ok: false; readonly reason: string }
> {
	const proofPath = reclaimAdminProofPath(worktreePath);
	let proofStat: Awaited<ReturnType<typeof lstat>>;
	try {
		proofStat = await lstat(proofPath);
	} catch (error) {
		if (isMissingPath(error)) return { ok: true };
		return { ok: false, reason: `cannot inspect reclaim proof: ${sanitizeDiagnostic(diagnostic(error))}` };
	}
	if (!proofStat.isDirectory() || proofStat.isSymbolicLink())
		return { ok: false, reason: "reclaim proof is not a real directory" };
	const manifestPath = join(proofPath, RECLAIM_ADMIN_PROOF_MANIFEST);
	let manifestStat: Awaited<ReturnType<typeof lstat>>;
	try {
		manifestStat = await lstat(manifestPath);
	} catch (error) {
		return { ok: false, reason: `reclaim proof manifest is missing: ${sanitizeDiagnostic(diagnostic(error))}` };
	}
	if (!manifestStat.isFile() || manifestStat.isSymbolicLink())
		return { ok: false, reason: "reclaim proof manifest is not a real file" };
	let parsed: unknown;
	try {
		parsed = JSON.parse(await readFile(manifestPath, "utf8"));
	} catch (error) {
		return { ok: false, reason: `reclaim proof manifest is unreadable: ${sanitizeDiagnostic(diagnostic(error))}` };
	}
	if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed))
		return { ok: false, reason: "reclaim proof manifest is invalid" };
	const manifest = parsed as Record<string, unknown>;
	if (
		manifest.version !== RECLAIM_ADMIN_PROOF_VERSION ||
		typeof manifest.adminDir !== "string" ||
		!isAbsolute(manifest.adminDir)
	)
		return { ok: false, reason: "reclaim proof manifest is invalid" };
	const adminDir = canonicalPathIncludingMissing(manifest.adminDir);
	const repositoryDir = canonicalPathIncludingMissing(repositoryPath);
	if (adminDir === repositoryDir || !pathWithin(adminDir, repositoryDir) || basename(dirname(adminDir)) !== "worktrees")
		return { ok: false, reason: "reclaim proof admin path is outside the managed worktree registry" };
	let canonicalProof: string;
	try {
		canonicalProof = realpathSync(proofPath);
	} catch (error) {
		return { ok: false, reason: `cannot resolve reclaim proof: ${sanitizeDiagnostic(diagnostic(error))}` };
	}
	const proofSubmodules = new Map<string, string>();
	const manifestSubmodules = manifest.submodules;
	if (typeof manifestSubmodules !== "object" || manifestSubmodules === null || Array.isArray(manifestSubmodules))
		return { ok: false, reason: "reclaim proof manifest is invalid" };
	for (const [relPath, snapshotPath] of Object.entries(manifestSubmodules as Record<string, unknown>)) {
		const keySegments = proofRelativeSegments(relPath);
		if (keySegments === undefined || typeof snapshotPath !== "string")
			return { ok: false, reason: "reclaim proof manifest is invalid" };
		const segments = proofRelativeSegments(snapshotPath);
		if (segments === undefined || segments[0] !== "modules" || segments.length < 2)
			return { ok: false, reason: "reclaim proof manifest is invalid" };
		const target = resolve(canonicalProof, ...segments);
		if (target === canonicalProof || !pathWithin(target, canonicalProof))
			return { ok: false, reason: "reclaim proof manifest is invalid" };
		let resolvedTarget: string;
		try {
			const targetStat = await lstat(target);
			if (!targetStat.isDirectory() || targetStat.isSymbolicLink())
				return { ok: false, reason: "reclaim proof manifest is invalid" };
			resolvedTarget = realpathSync(target);
			const resolvedStat = lstatSync(resolvedTarget);
			if (!resolvedStat.isDirectory() || resolvedStat.isSymbolicLink())
				return { ok: false, reason: "reclaim proof manifest is invalid" };
		} catch {
			return { ok: false, reason: "reclaim proof manifest is invalid" };
		}
		if (!pathWithin(resolvedTarget, canonicalProof)) return { ok: false, reason: "reclaim proof manifest is invalid" };
		proofSubmodules.set(keySegments.join("/"), resolvedTarget);
	}
	return {
		ok: true,
		proof: { adminRemap: { from: adminDir, to: canonicalProof }, proofSubmodules },
	};
}

function proofRelativeSegments(value: string): string[] | undefined {
	if (!value || value.startsWith("/") || value.includes("\\")) return undefined;
	const segments = value.split("/");
	if (segments.some((segment) => !segment || segment === "." || segment === "..")) return undefined;
	return segments;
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
	if (journal.entries.length === 0) {
		await removeFenceJournal(journalPath);
		return "restored";
	}
	const quarantinePath = reclaimQuarantinePath(worktreePath);
	const root = existsSync(worktreePath) ? worktreePath : existsSync(quarantinePath) ? quarantinePath : undefined;
	// A missing tree leaves the journaled inode's original mode unresolved: an
	// external hardlink may still share that inode. Retain the journal instead
	// of claiming restoration and discarding the only recovery evidence.
	if (root === undefined) return "failed";
	const targets: FencedWorktreeFile[] = [];
	for (const entry of journal.entries) {
		const path = resolveFenceJournalEntryPath(root, entry.path);
		if (path === undefined) return "invalid";
		targets.push({ path, relativePath: entry.path, mode: entry.mode, dev: entry.dev, ino: entry.ino });
	}
	if (!(await restoreWorktreeWrites(root, targets))) return "failed";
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
async function fenceWorktreeWrites(
	root: string,
	journalPath: string,
	logicalWorktreePath: string = root,
): Promise<FencedWorktreeFile[] | undefined> {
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
					// A hardlinked inode is shared with paths outside this worktree;
					// changing its mode would mutate an untrusted external file. Fail
					// the fence closed instead of touching a shared inode.
					if (!opened.isFile() || !statIdentityMatches(opened, stat) || opened.nlink !== 1) return undefined;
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
		await writeFenceJournal(journalPath, resolve(logicalWorktreePath), fenced);
		journalWritten = true;
		for (const file of fenced) {
			let handle: Awaited<ReturnType<typeof open>> | undefined;
			let timedOut = false;
			touched.push(file);
			try {
				handle = await budget.race(open(file.path, WORKTREE_READ_FLAGS), (late) => late.close().catch(() => undefined));
				const opened = await budget.race(handle.stat());
				if (
					!opened.isFile() ||
					!statIdentityMatches(opened, file) ||
					opened.nlink !== 1 ||
					(opened.mode & 0o777) !== file.mode
				)
					return undefined;
				await budget.race(handle.chmod(file.mode & ~0o222));
				const after = await budget.race(handle.stat());
				if (!after.isFile() || !statIdentityMatches(opened, after) || after.nlink !== 1 || (after.mode & 0o222) !== 0)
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
		}
		completed = true;
		return fenced;
	} catch {
		return undefined;
	} finally {
		budget.end();
		if (!completed) {
			const restored = await restoreWorktreeWrites(resolve(root), touched);
			if (journalWritten && restored) await removeFenceJournal(journalPath);
		}
	}
}

/**
 * Restores original file modes at the current tree root. Missing, replaced, or
 * unreadable entries leave the original inode's mode unresolved: an external
 * hardlink may still share it, so the caller must retain the recovery journal.
 */
async function restoreWorktreeWrites(root: string, fenced: readonly FencedWorktreeFile[]): Promise<boolean> {
	let complete = true;
	for (const file of fenced) {
		const path = resolveFenceJournalEntryPath(root, file.relativePath);
		if (path === undefined) {
			complete = false;
			continue;
		}
		let handle: Awaited<ReturnType<typeof open>> | undefined;
		try {
			handle = await open(path, WORKTREE_READ_FLAGS);
			const stat = await handle.stat();
			if (!stat.isFile() || !statIdentityMatches(stat, file)) {
				complete = false;
				continue;
			}
			if ((stat.mode & 0o777) !== file.mode) await handle.chmod(file.mode);
			const after = await handle.stat();
			if (!after.isFile() || !statIdentityMatches(after, file) || (after.mode & 0o777) !== file.mode) complete = false;
		} catch {
			complete = false;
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
	// The worktree's `.git` pointer is worker-writable: bind the resolved admin
	// directory to the repository registry entry whose gitdir points back at this
	// exact lane path, so a repointed pointer cannot substitute another
	// worktree's clean HEAD/index for the lane's staged state.
	const registered = await registeredWorktreeAdmin(repositoryPath, worktreePath);
	if (!registered.ok || registered.dir === undefined) return { ok: false, reason: "unverifiable" };
	let canonicalRegistered: string;
	try {
		canonicalRegistered = realpathSync(registered.dir);
	} catch {
		return { ok: false, reason: "unverifiable" };
	}
	if (canonicalRegistered !== canonicalGitDir) return { ok: false, reason: "unverifiable" };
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

type CheckoutRelocation = {
	readonly currentRoot: string;
	readonly originalRoot: string;
	readonly adminRemap?: { readonly from: string; readonly to: string };
	readonly proofSubmodules?: ReadonlyMap<string, string>;
};

function relocatedOriginalPath(path: string, relocation: CheckoutRelocation | undefined): string | undefined {
	if (relocation === undefined) return resolve(path);
	const rel = relative(resolve(relocation.currentRoot), resolve(path));
	if (rel.length === 0) return resolve(relocation.originalRoot);
	if (rel.startsWith("..") || isAbsolute(rel)) return undefined;
	return join(resolve(relocation.originalRoot), rel);
}

function proofCheckoutGitDir(root: string, relocation: CheckoutRelocation | undefined): string | undefined {
	if (relocation === undefined) return undefined;
	const proofSubmodules = relocation.proofSubmodules;
	const proofRoot = relocation.adminRemap?.to;
	if (proofSubmodules === undefined || proofRoot === undefined) return undefined;
	const rel = relative(resolve(relocation.currentRoot), resolve(root));
	if (!rel || rel === ".." || rel.startsWith(`..${sep}`) || isAbsolute(rel)) return undefined;
	const target = proofSubmodules.get(rel.split(sep).join("/"));
	if (target === undefined) return undefined;
	try {
		const resolved = realpathSync(target);
		const stat = lstatSync(resolved);
		if (!stat.isDirectory() || stat.isSymbolicLink()) return undefined;
		if (!pathWithin(resolved, canonicalPathIncludingMissing(proofRoot))) return undefined;
		return resolved;
	} catch {
		return undefined;
	}
}

function fallbackCheckoutGitDir(root: string, relocation: CheckoutRelocation | undefined): string | undefined {
	const dotGit = join(root, ".git");
	let stat: ReturnType<typeof lstatSync>;
	try {
		stat = lstatSync(dotGit);
	} catch (error) {
		// Recursive quarantine deletion may remove a submodule's `.git` pointer
		// before the gateway exits; only then rely on the persisted proof map.
		return isMissingPath(error) ? proofCheckoutGitDir(root, relocation) : undefined;
	}
	try {
		if (stat.isDirectory() && !stat.isSymbolicLink()) return realpathSync(dotGit);
		if (!stat.isFile() || stat.isSymbolicLink()) return undefined;
		const raw = readFileSync(dotGit, "utf8");
		const line = stripGitNewline(raw);
		if (!line.startsWith("gitdir: ")) return undefined;
		const recorded = line.slice("gitdir: ".length);
		if (!recorded) return undefined;
		let candidate: string;
		if (isAbsolute(recorded)) candidate = recorded;
		else {
			const original = relocatedOriginalPath(root, relocation);
			if (original === undefined) return undefined;
			candidate = resolve(original, recorded);
		}
		const resolved = realpathSync(remapGitDir(candidate, relocation?.adminRemap));
		const gitStat = lstatSync(resolved);
		if (!gitStat.isDirectory() || gitStat.isSymbolicLink()) return undefined;
		return resolved;
	} catch {
		return undefined;
	}
}

async function resolveCheckoutGitDir(
	root: string,
	env: Record<string, string | undefined>,
	budget: ReclaimWorktreeBudget,
	relocation: CheckoutRelocation | undefined,
): Promise<string | undefined> {
	const probe = await budgetedRunGit(
		["rev-parse", "--absolute-git-dir"],
		{ cwd: root, env, maxOutputBytes: RECLAIM_PROOF_MAX_OUTPUT_BYTES },
		budget,
	);
	if (probe.exitCode === 0 && probe.stdout.trim()) return probe.stdout.trim();
	return fallbackCheckoutGitDir(root, relocation);
}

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
 * Untracked gjc session runtime paths are discounted like `dirtyCheckout`;
 * tracked changes at those paths still compare against the commit.
 */
async function worktreeMatchesCommit(
	root: string,
	commitSha: string,
	objectDir: string,
	env: Record<string, string | undefined>,
	depth: number,
	budget: ReclaimWorktreeBudget,
	allowMissing = false,
	relocation?: CheckoutRelocation,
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
							if (gjcSessionRuntimePath(`${rel}/`) && !hasTrackedEntryUnder(entries, rel)) continue;
							stack.push({ dir: abs, rel });
							continue;
						}
						if (tracked.kind !== "gitlink") return false;
						const subGitDir = await resolveCheckoutGitDir(abs, env, budget, relocation);
						if (subGitDir === undefined) return false;
						const subHead = await budgetedRunGit(
							["--git-dir", subGitDir, "--work-tree", abs, "rev-parse", "--verify", "HEAD^{commit}"],
							{ cwd: abs, env, maxOutputBytes: RECLAIM_PROOF_MAX_OUTPUT_BYTES },
							budget,
						);
						if (subHead.exitCode !== 0 || subHead.stdout.trim() !== tracked.oid) return false;
						const subObjects = join(resolve(subGitDir), "objects");
						if (
							!(await worktreeMatchesCommit(
								abs,
								tracked.oid,
								subObjects,
								env,
								depth + 1,
								budget,
								allowMissing,
								relocation,
							))
						)
							return false;
						seen.add(rel);
						continue;
					}
					if (tracked === undefined) {
						if (gjcSessionRuntimePath(rel)) continue;
						return false;
					}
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
			return allowMissing || seen.size === entries.size;
		} finally {
			await rm(treeScratch, { recursive: true, force: true });
		}
	} finally {
		if (topLevel) budget.end();
	}
}

function hasTrackedEntryUnder(entries: Map<string, TreeEntry>, directory: string): boolean {
	const prefix = `${directory}/`;
	for (const path of entries.keys()) if (path.startsWith(prefix)) return true;
	return false;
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
 * Verifies the per-worktree index equals HEAD's tree, including every
 * initialized submodule index. Index flags are not consulted: any staged blob,
 * mode, addition, deletion, or conflict stage is a staged change even when the
 * worktree bytes were restored to HEAD.
 */
async function indexMatchesCommit(
	worktreePath: string,
	commitSha: string,
	objectDir: string,
	env: Record<string, string | undefined>,
	budget: ReclaimWorktreeBudget,
	depth = 0,
	gitArgs: readonly string[] = [],
	relocation?: CheckoutRelocation,
): Promise<boolean> {
	if (depth > 8) throw new Error("submodule nesting too deep");
	const topLevel = depth === 0;
	if (topLevel) budget.begin();
	try {
		const tree = await budgetedRunGit(
			[...gitArgs, "ls-tree", "-r", "-z", "--full-tree", commitSha],
			{
				cwd: worktreePath,
				env: { ...env, GIT_ALTERNATE_OBJECT_DIRECTORIES: objectDir },
				maxOutputBytes: RECLAIM_PROOF_MAX_OUTPUT_BYTES,
			},
			budget,
		);
		if (tree.exitCode !== 0) throw new Error(tree.stderr.trim() || "ls-tree failed");
		const expected = parseTreeEntries(tree.stdout);
		const index = await budgetedRunGit([...gitArgs, "ls-files", "--stage", "-z"], { cwd: worktreePath, env }, budget);
		if (index.exitCode !== 0) throw new Error(index.stderr.trim() || "ls-files failed");
		const actual = parseIndexEntries(index.stdout);
		if (actual === undefined || actual.size !== expected.size) return false;
		const resolvedRoot = resolve(worktreePath);
		for (const [path, entry] of expected) {
			const indexed = actual.get(path);
			if (indexed === undefined || indexed.kind !== entry.kind || indexed.executable !== entry.executable) return false;
			if (indexed.oid !== entry.oid) return false;
			if (entry.kind !== "gitlink") continue;
			// An uninitialized or replaced submodule must not pass as a clean index.
			const segments = safeSubmoduleSegments(path);
			if (segments === undefined) return false;
			const subPath = resolve(resolvedRoot, ...segments);
			if (subPath === resolvedRoot || !pathWithin(subPath, resolvedRoot)) return false;
			let stat: Awaited<ReturnType<typeof lstat>>;
			try {
				stat = await budget.race(lstat(subPath));
			} catch (error) {
				if (error instanceof ReclaimWorktreeBudgetExhausted) throw error;
				return false;
			}
			if (!stat.isDirectory() || stat.isSymbolicLink()) return false;
			const subGitDir = await resolveCheckoutGitDir(subPath, env, budget, relocation);
			if (subGitDir === undefined) return false;
			const childGitArgs = ["--git-dir", subGitDir, "--work-tree", subPath];
			const subHead = await budgetedRunGit(
				[...childGitArgs, "rev-parse", "--verify", "HEAD^{commit}"],
				{ cwd: subPath, env, maxOutputBytes: RECLAIM_PROOF_MAX_OUTPUT_BYTES },
				budget,
			);
			if (subHead.exitCode !== 0 || subHead.stdout.trim() !== entry.oid) return false;
			const subObjects = join(resolve(subGitDir), "objects");
			if (!(await indexMatchesCommit(subPath, entry.oid, subObjects, env, budget, depth + 1, childGitArgs, relocation)))
				return false;
		}
		return true;
	} finally {
		if (topLevel) budget.end();
	}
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
	allowMissing = false,
	relocation?: CheckoutRelocation,
): Promise<WorktreeCleanliness> {
	let directory: string | undefined;
	try {
		directory = await budget.race(mkdtemp(join(tmpdir(), "lane-status-")), (late) =>
			rm(late, { recursive: true, force: true }).catch(() => undefined),
		);
		const env = isolatedGitEnv(directory);
		const objectDir = join(resolve(repositoryPath), "objects");
		const clean = await worktreeMatchesCommit(
			worktreePath,
			commitSha,
			objectDir,
			env,
			0,
			budget,
			allowMissing,
			relocation,
		);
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
	relocation?: CheckoutRelocation,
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
		if (!(await worktreeMatchesCommit(worktreePath, headSha, objectDir, env, 0, budget, false, relocation)))
			return { status: "dirty" };
		if (!(await indexMatchesCommit(worktreePath, headSha, objectDir, env, budget, 0, [], relocation)))
			return { status: "dirty" };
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
	/** Byte cap for objects a proof fetch may add to the temporary proof repository. */
	readonly proofFetchMaxBytes: number;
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
	/**
	 * Runs with gateway hook/filter overrides so a worker-controlled repository
	 * config cannot execute commands during reclamation proofs.
	 */
	readonly isolated?: boolean;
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
	options: {
		readonly timeoutMs?: number;
		readonly input?: string;
		readonly env?: Record<string, string | undefined>;
		readonly storageLimit?: { readonly directory: string; readonly maxBytes: number };
	} = {},
) {
	// Repository config is worker-controlled in a lane, so every ref-writing proof
	// command must override its hooks, fsmonitor, and attributes explicitly, and
	// may only use transports the trusted proof paths allow.
	const overrides =
		handle.isolated === true ? ISOLATED_GIT_CONFIG.flatMap(([key, value]) => ["-c", `${key}=${value}`]) : [];
	const env =
		options.env ??
		(handle.isolated === true
			? {
					...process.env,
					GIT_ALLOW_PROTOCOL: "file:git:http:https:ssh",
					GIT_SSH_COMMAND: "ssh -o BatchMode=yes",
				}
			: undefined);
	const runOptions = { cwd: handle.cwd, ...options, ...(env === undefined ? {} : { env }) };
	if (handle.gitDir !== undefined) return await runGit([...overrides, ...repositoryGitArgs(handle, args)], runOptions);
	return await runGit([...overrides, ...args], runOptions);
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
 * Fetches every surviving source's refs into the gateway-owned scratch proof
 * repository and returns the commits they publish. The inspected repository is
 * never written to: its config (hooks, proxy commands, credential helpers) and
 * refs belong to the worker, so the proof uses its own config and reads the
 * inspected objects only as alternates.
 */
async function fetchProofShas(
	handle: RepositoryHandle,
	survivors: readonly ProofSource[],
	deadlineAt: number,
	maxBytes: number,
	envFor: (origin: string) => Record<string, string | undefined>,
): Promise<{ readonly shas: string[]; readonly errors: string[]; readonly survived: number }> {
	if (survivors.length === 0) return { shas: [], errors: ["no origin remote to verify against"], survived: 0 };
	const namespace = `${RETIRE_PROOF_PREFIX}${crypto.randomUUID().replace(/-/g, "")}/`;
	const shas = new Set<string>();
	const errors: string[] = [];
	let survived = 0;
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
			{
				timeoutMs: remaining,
				env: envFor(url),
				storageLimit: { directory: handle.cwd, maxBytes },
			},
		).catch((error: unknown) => ({ exitCode: -1, failure: error }));
		// Fetch stderr can echo the raw URL and its credentials; reasons carry only the label.
		if (fetched.exitCode !== 0) {
			const failureCode =
				"failure" in fetched && fetched.failure instanceof ProtocolError
					? (fetched.failure.detail as { reasonCode?: string } | undefined)?.reasonCode
					: undefined;
			errors.push(
				`${label}: ${
					failureCode === "git_command_timeout"
						? `git fetch timed out after ${remaining}ms`
						: failureCode === "git_command_storage_limit"
							? `git fetch exceeded the proof storage budget of ${maxBytes} bytes`
							: `git fetch exited ${fetched.exitCode}`
				}`,
			);
			continue;
		}
		survived++;
	}
	const listed = await runRepositoryGit(handle, ["for-each-ref", "--format=%(objectname)", namespace], {
		env: envFor(""),
	});
	if (listed.exitCode !== 0) errors.push(`git for-each-ref exited ${listed.exitCode}: ${listed.stderr.trim()}`);
	else {
		for (const line of listed.stdout.split(/\r?\n/)) {
			const sha = line.trim();
			if (/^[0-9a-f]{40,64}$/.test(sha)) shas.add(sha);
		}
	}
	return { shas: [...shas], errors, survived };
}

/** Isolated config for the scratch proof repository, with the inspected objects readable. */
function proofScratchEnv(scratch: string, objects: string): Record<string, string | undefined> {
	return {
		...isolatedGitEnv(scratch),
		GIT_ALTERNATE_OBJECT_DIRECTORIES: objects,
		GIT_ALLOW_PROTOCOL: "file:git:http:https:ssh",
		GIT_SSH_COMMAND: "ssh -o BatchMode=yes",
	};
}

/** Trusted transport auth only; the inspected repository's own config is never loaded. */
function proofFetchEnv(base: Record<string, string | undefined>, origin: string): Record<string, string | undefined> {
	const env = { ...base };
	if (/^https?:\/\//i.test(origin)) {
		if (process.env.HOME !== undefined) env.HOME = process.env.HOME;
		if (process.env.XDG_CONFIG_HOME !== undefined) env.XDG_CONFIG_HOME = process.env.XDG_CONFIG_HOME;
		if (process.env.GIT_CONFIG_GLOBAL !== undefined) env.GIT_CONFIG_GLOBAL = process.env.GIT_CONFIG_GLOBAL;
		else delete env.GIT_CONFIG_GLOBAL;
	} else if (isSshIntegrationUrl(origin)) {
		if (process.env.HOME !== undefined) env.HOME = process.env.HOME;
		if (process.env.SSH_AUTH_SOCK !== undefined) env.SSH_AUTH_SOCK = process.env.SSH_AUTH_SOCK;
		if (process.env.SSH_AGENT_PID !== undefined) env.SSH_AGENT_PID = process.env.SSH_AGENT_PID;
	}
	return env;
}

/** Object directory of the inspected repository, read without writing to it. */
async function inspectedObjectDirectory(handle: RepositoryHandle): Promise<string | undefined> {
	const listed = await runRepositoryGit(handle, ["rev-parse", "--git-path", "objects"]).catch(() => undefined);
	if (listed?.exitCode !== 0) return undefined;
	const path = stripGitNewline(listed.stdout).trim();
	return path.length === 0 ? undefined : resolve(handle.cwd, path);
}

/**
 * Every commit reachable from a reflog entry, including commits a reset or a
 * detached checkout displaced. Removing a nested Git directory deletes those
 * reflogs along with their only objects, so they count as tips that must
 * survive elsewhere.
 */
async function reflogTips(handle: RepositoryHandle): Promise<{ readonly shas: string[] } | { readonly error: string }> {
	const listed = await runRepositoryGit(handle, ["rev-list", "--walk-reflogs", "--all", "--format=%H"]).catch(
		(error: unknown) => ({ exitCode: -1, stdout: "", stderr: sanitizeDiagnostic(diagnostic(error)) }),
	);
	if (listed.exitCode !== 0)
		return { error: `git reflog listing exited ${listed.exitCode}: ${sanitizeDiagnostic(listed.stderr.trim())}` };
	const shas = new Set<string>();
	for (const match of listed.stdout.matchAll(/\b[0-9a-f]{40,64}\b/g)) shas.add(match[0]);
	return { shas: [...shas] };
}

async function unlandedRepositoryCommits(
	cleanup: LaneWorktreeCleanup,
	handle: RepositoryHandle,
	head: string | undefined,
	survivors: readonly ProofSource[],
	extraTips: readonly string[] = [],
): Promise<string | undefined> {
	// Everything the clone keeps is a tip, so a commit parked in its local branch, tag,
	// stash or reflog after the lane made it is still caught. Remote-tracking refs are
	// not tips.
	const tips = new Set<string>();
	if (head) tips.add(head);
	for (const sha of extraTips) tips.add(sha);
	for (const sha of (await nonRemoteRefs(handle)).values()) tips.add(sha);
	const reflog = await reflogTips(handle);
	if ("error" in reflog) return `cannot verify that lane commits exist in a surviving repository: ${reflog.error}`;
	for (const sha of reflog.shas) tips.add(sha);
	if (tips.size === 0) return undefined;
	const selfReference = await selfReferentialSurvivor(handle, survivors, cleanup);
	if (selfReference) return `cannot verify that lane commits exist in a surviving repository: ${selfReference}`;
	const objects = await inspectedObjectDirectory(handle);
	if (objects === undefined)
		return "cannot verify that lane commits exist in a surviving repository: inspected object store is unreadable";
	const scratch = await mkdtemp(join(tmpdir(), "gajaeway-lane-proof-"));
	try {
		const baseEnv = proofScratchEnv(scratch, objects);
		// A gateway-owned repository keeps worker hooks, proxy commands, credential
		// helpers, and refs out of the proof entirely.
		const init = await runGit(["init", "--bare", "--template="], { cwd: scratch, env: baseEnv });
		if (init.exitCode !== 0)
			return `cannot verify that lane commits exist in a surviving repository: proof repository could not be initialized`;
		const proof = await fetchProofShas(
			{ cwd: scratch },
			survivors,
			cleanup.proofDeadlineAt,
			cleanup.proofFetchMaxBytes,
			(origin) => proofFetchEnv(baseEnv, origin),
		);
		if (proof.survived === 0)
			return `cannot verify that lane commits exist in a surviving repository: ${proof.errors.join("; ")}`;
		const input = `${[...tips, ...proof.shas.map((sha) => `^${sha}`)].join("\n")}\n`;
		const listed = await runGit(["rev-list", "--stdin"], { cwd: scratch, env: baseEnv, input });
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
	} finally {
		await rm(scratch, { recursive: true, force: true });
	}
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
			else if (root.originalWorkTree !== root.workTree) {
				// A relocated lane checkout (quarantine) is no longer registered under its
				// inspected path, but its admin directory still owns the submodule Git
				// directories that worktree removal will delete.
				const registered = await registeredWorktreeAdmin(cleanup.repository, root.originalWorkTree);
				if (registered.ok && registered.dir !== undefined) deletedRoots.push(registered.dir);
			}
		}
		const normalizedRoots = deletedRoots.map((entry) => canonicalPathIncludingMissing(entry));
		for (const node of tree.nodes.slice(1)) {
			const gitDirPath = node.root.gitDir ?? join(node.root.workTree, ".git");
			const canonicalGitDir = canonicalPathIncludingMissing(gitDirPath);
			if (!normalizedRoots.some((entry) => pathWithin(canonicalGitDir, entry))) continue;
			const handle: RepositoryHandle = { ...checkoutHandle(node.root), isolated: true };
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

/** Refuses reclamation when a nested repository's unpublished refs/commits would be deleted. */
async function reclaimNestedRepositoryHistory(
	worktreePath: string,
	repositoryPath: string,
	proofFetchMaxBytes: number,
	options: { readonly inspectPath?: string } = {},
): Promise<string | undefined> {
	const inspectPath = options.inspectPath ?? worktreePath;
	const root: CheckoutRoot = {
		label: "",
		workTree: inspectPath,
		originalWorkTree: worktreePath,
		ownedRoots: [inspectPath, repositoryPath],
	};
	const cleanup: LaneWorktreeCleanup = {
		worktreePath,
		repository: repositoryPath,
		removeRepository: false,
		branches: [],
		survivors: [],
		proofDeadlineAt: Date.now() + RECLAIM_REMOTE_FETCH_TIMEOUT_MS,
		proofFetchMaxBytes,
	};
	return await unkeptNestedRepositories(cleanup, root);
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
