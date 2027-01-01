import { chmod, mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { homedir, uptime } from "node:os";
import { dirname, join } from "node:path";
import { type FileLock, tryLockFile } from "@gajae-gateway/home";

export const HEALTHCHECK_PROBE_TIMEOUT_MS = 20_000;
export const HEALTHCHECK_FAILURE_THRESHOLD = 2;
export const HEALTHCHECK_RESTART_WINDOW_MS = 60 * 60_000;
export const HEALTHCHECK_MAX_RESTARTS_PER_WINDOW = 3;
/** Delay after the first restart; after the second, and before the third. */
export const HEALTHCHECK_RESTART_BACKOFF_MS = [5 * 60_000, 20 * 60_000] as const;
const HEALTHCHECK_LOCK_RETRY_MS = 25;

export interface HealthcheckState {
	readonly consecutiveFailures: number;
	/** Epoch milliseconds of restarts still inside the rolling window, oldest first. */
	readonly restartTimes: readonly number[];
	readonly lastSuccessAt: number | null;
	/** Wall-clock time of the last persisted decision, when the state records it. */
	readonly observedAtMs: number | null;
	/** Monotonic uptime at the last persisted decision, when it was observable. */
	readonly observedUptimeMs: number | null;
}

export type HealthcheckDecision =
	| { readonly action: "healthy"; readonly state: HealthcheckState }
	| {
			readonly action: "wait";
			readonly state: HealthcheckState;
			readonly failures: number;
			readonly threshold: number;
	  }
	| {
			readonly action: "restart";
			readonly state: HealthcheckState;
			readonly restartIndex: number;
			readonly nextAllowedAtMs: number | null;
	  }
	| {
			readonly action: "suppress_backoff";
			readonly state: HealthcheckState;
			readonly nextAllowedAtMs: number;
	  }
	| {
			readonly action: "suppress_circuit";
			readonly state: HealthcheckState;
			readonly retryAtMs: number;
	  }
	| {
			readonly action: "suppress_invalid_state";
			readonly reason: string;
	  }
	| {
			readonly action: "inconclusive";
			readonly reason: string;
	  };

export type HealthcheckPolicyDecision = Exclude<
	HealthcheckDecision,
	{ action: "suppress_invalid_state" } | { action: "inconclusive" }
>;

export function defaultHealthcheckStatePath(env: NodeJS.ProcessEnv = process.env): string {
	const stateHome = env.XDG_STATE_HOME || join(env.HOME || homedir(), ".local", "state");
	return join(stateHome, "gajaeway-healthcheck.json");
}

function validState(value: unknown): HealthcheckState | undefined {
	if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
	const row = value as Record<string, unknown>;
	if (
		typeof row.consecutiveFailures !== "number" ||
		!Number.isSafeInteger(row.consecutiveFailures) ||
		row.consecutiveFailures < 0
	)
		return undefined;
	if (
		!Array.isArray(row.restartTimes) ||
		!row.restartTimes.every((entry) => typeof entry === "number" && Number.isFinite(entry))
	)
		return undefined;
	if (row.lastSuccessAt !== null && (typeof row.lastSuccessAt !== "number" || !Number.isFinite(row.lastSuccessAt)))
		return undefined;
	if (row.observedAtMs !== undefined && (typeof row.observedAtMs !== "number" || !Number.isFinite(row.observedAtMs)))
		return undefined;
	if (
		row.observedUptimeMs !== undefined &&
		(typeof row.observedUptimeMs !== "number" || !Number.isFinite(row.observedUptimeMs))
	)
		return undefined;
	return {
		consecutiveFailures: row.consecutiveFailures,
		restartTimes: (row.restartTimes as number[]).slice(-HEALTHCHECK_MAX_RESTARTS_PER_WINDOW),
		lastSuccessAt: row.lastSuccessAt as number | null,
		observedAtMs: (row.observedAtMs as number | undefined) ?? null,
		observedUptimeMs: (row.observedUptimeMs as number | undefined) ?? null,
	};
}

export type HealthcheckStateLoad =
	| { readonly kind: "absent"; readonly state: HealthcheckState }
	| { readonly kind: "valid"; readonly state: HealthcheckState }
	| { readonly kind: "invalid"; readonly reason: string };

function emptyHealthcheckState(): HealthcheckState {
	return { consecutiveFailures: 0, restartTimes: [], lastSuccessAt: null, observedAtMs: null, observedUptimeMs: null };
}

export async function loadHealthcheckState(path: string): Promise<HealthcheckStateLoad> {
	let raw: string;
	try {
		raw = await readFile(path, "utf8");
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT") return { kind: "absent", state: emptyHealthcheckState() };
		return {
			kind: "invalid",
			reason: `unreadable healthcheck state: ${error instanceof Error ? error.message : String(error)}`,
		};
	}
	let parsed: unknown;
	try {
		parsed = JSON.parse(raw);
	} catch {
		return { kind: "invalid", reason: "invalid healthcheck state JSON" };
	}
	const state = validState(parsed);
	if (!state) return { kind: "invalid", reason: "invalid healthcheck state schema" };
	return { kind: "valid", state };
}

export async function saveHealthcheckState(path: string, state: HealthcheckState): Promise<void> {
	await mkdir(dirname(path), { recursive: true, mode: 0o700 });
	const temporary = `${path}.${process.pid}.tmp`;
	await writeFile(temporary, JSON.stringify(state, null, 2), { mode: 0o600 });
	try {
		await chmod(temporary, 0o600);
	} catch {
		// Best effort on platforms without POSIX mode changes.
	}
	await rename(temporary, path);
}

function recentRestarts(restartTimes: readonly number[], nowMs: number): number[] {
	// Retain timestamps after a backward wall-clock jump: dropping future-dated
	// restarts would shorten persisted history and replenish the restart budget
	// once the clock returns. Future records stay in the rolling window until the
	// clock passes them, conservatively preserving the cap and cooldown.
	return restartTimes.filter((at) => nowMs - at < HEALTHCHECK_RESTART_WINDOW_MS);
}

function reconcileRestartTimes(previous: HealthcheckState, nowMs: number, monotonicMs: number | null): number[] {
	if (previous.observedAtMs === null) return recentRestarts(previous.restartTimes, nowMs);
	const wallDelta = nowMs - previous.observedAtMs;
	let elapsedMs: number;
	if (monotonicMs !== null && previous.observedUptimeMs !== null && monotonicMs >= previous.observedUptimeMs) {
		// Monotonic uptime is immune to wall-clock steps, so it is the durable
		// elapsed basis between healthcheck invocations on the same boot.
		elapsedMs = monotonicMs - previous.observedUptimeMs;
	} else if (wallDelta >= 0 && wallDelta <= HEALTHCHECK_RESTART_WINDOW_MS) {
		elapsedMs = wallDelta;
	} else {
		// No comparable monotonic baseline or an unverifiable wall-clock jump:
		// fail closed by not aging restart history across the discontinuity.
		elapsedMs = 0;
	}
	// Rebase timestamps into the new wall-clock frame by the discrepancy between
	// wall time and monotonic elapsed time. A forward jump that skipped an hour
	// therefore cannot expire recent restarts or replenish the restart budget.
	const shift = wallDelta - elapsedMs;
	return recentRestarts(
		previous.restartTimes.map((at) => at + shift),
		nowMs,
	);
}

function restartBackoffMs(priorRestartsInWindow: number): number {
	if (priorRestartsInWindow <= 0) return 0;
	return (
		HEALTHCHECK_RESTART_BACKOFF_MS[Math.min(priorRestartsInWindow - 1, HEALTHCHECK_RESTART_BACKOFF_MS.length - 1)] ?? 0
	);
}

/**
 * Stateful liveness policy. Consecutive failures still gate a restart, but the
 * rolling restart window and per-restart cooldown put a hard ceiling on how
 * often a healthcheck timer can kill and restart the gateway (#998).
 */
export function decideHealthcheck(
	previous: HealthcheckState,
	ok: boolean,
	nowMs: number,
	monotonicMs: number | null = null,
): HealthcheckPolicyDecision {
	const restarts = reconcileRestartTimes(previous, nowMs, monotonicMs);
	const observed = { observedAtMs: nowMs, observedUptimeMs: monotonicMs };
	if (ok) {
		return {
			action: "healthy",
			state: { consecutiveFailures: 0, restartTimes: restarts, lastSuccessAt: nowMs, ...observed },
		};
	}
	const failures = previous.consecutiveFailures + 1;
	if (failures < HEALTHCHECK_FAILURE_THRESHOLD) {
		return {
			action: "wait",
			state: {
				consecutiveFailures: failures,
				restartTimes: restarts,
				lastSuccessAt: previous.lastSuccessAt,
				...observed,
			},
			failures,
			threshold: HEALTHCHECK_FAILURE_THRESHOLD,
		};
	}
	if (restarts.length >= HEALTHCHECK_MAX_RESTARTS_PER_WINDOW) {
		const oldest = restarts[0] ?? nowMs;
		return {
			action: "suppress_circuit",
			state: {
				consecutiveFailures: failures,
				restartTimes: restarts,
				lastSuccessAt: previous.lastSuccessAt,
				...observed,
			},
			retryAtMs: oldest + HEALTHCHECK_RESTART_WINDOW_MS,
		};
	}
	const lastRestart = restarts.at(-1);
	const backoff = restartBackoffMs(restarts.length);
	if (lastRestart !== undefined && nowMs - lastRestart < backoff) {
		return {
			action: "suppress_backoff",
			state: {
				consecutiveFailures: failures,
				restartTimes: restarts,
				lastSuccessAt: previous.lastSuccessAt,
				...observed,
			},
			nextAllowedAtMs: lastRestart + backoff,
		};
	}
	const nextRestarts = [...restarts, nowMs];
	const nextIndex = nextRestarts.length;
	const attempted = [...restarts, nowMs].length;
	const nextAllowedAtMs = attempted >= HEALTHCHECK_MAX_RESTARTS_PER_WINDOW ? null : nowMs + restartBackoffMs(attempted);
	return {
		action: "restart",
		state: {
			consecutiveFailures: 0,
			restartTimes: nextRestarts,
			lastSuccessAt: previous.lastSuccessAt,
			...observed,
		},
		restartIndex: nextIndex,
		nextAllowedAtMs,
	};
}

export type HealthcheckProbeResult =
	| { readonly outcome: "healthy" }
	| { readonly outcome: "failed" }
	| { readonly outcome: "inconclusive"; readonly reason: string };

export interface RunHealthcheckOptions {
	readonly statePath: string;
	readonly probe: () => Promise<HealthcheckProbeResult>;
	readonly restart: () => Promise<void> | void;
	readonly timeoutMs?: number;
	readonly now?: () => number;
	/** Test seam for monotonic uptime milliseconds; defaults to OS uptime. */
	readonly monotonicNow?: () => number;
	readonly dryRun?: boolean;
	/** How long overlapping invocations wait for the state lock before failing. */
	readonly lockTimeoutMs?: number;
	readonly log?: (line: string) => void;
}

export interface RunHealthcheckResult {
	readonly decision: HealthcheckDecision;
	readonly restarted: boolean;
	readonly message: string | null;
}

export async function runHealthcheck(options: RunHealthcheckOptions): Promise<RunHealthcheckResult> {
	if (options.dryRun) return runHealthcheckUnlocked(options);
	const timeoutMs = options.timeoutMs ?? HEALTHCHECK_PROBE_TIMEOUT_MS;
	const lock = await acquireHealthcheckLock(options.statePath, options.lockTimeoutMs ?? timeoutMs + 60_000);
	try {
		return await runHealthcheckUnlocked(options);
	} finally {
		await lock.release();
	}
}

async function acquireHealthcheckLock(statePath: string, timeoutMs: number): Promise<FileLock> {
	await mkdir(dirname(statePath), { recursive: true, mode: 0o700 });
	const lockPath = `${statePath}.lock`;
	const deadline = Date.now() + Math.max(0, timeoutMs);
	for (;;) {
		const lock = await tryLockFile(lockPath);
		if (lock) return lock;
		const remainingMs = deadline - Date.now();
		if (remainingMs <= 0) throw new Error(`healthcheck lock timed out after ${timeoutMs}ms: ${lockPath}`);
		await new Promise((resolve) => setTimeout(resolve, Math.min(HEALTHCHECK_LOCK_RETRY_MS, remainingMs)));
	}
}

async function runHealthcheckUnlocked(options: RunHealthcheckOptions): Promise<RunHealthcheckResult> {
	const now = options.now ?? Date.now;
	const timeoutMs = options.timeoutMs ?? HEALTHCHECK_PROBE_TIMEOUT_MS;
	const log = options.log ?? ((line: string) => console.log(line));
	const loaded = await loadHealthcheckState(options.statePath);
	if (loaded.kind === "invalid") {
		const decision: HealthcheckDecision = { action: "suppress_invalid_state", reason: loaded.reason };
		const message = `healthcheck state ${options.statePath} is invalid (${loaded.reason}); refusing automatic restart until repaired`;
		if (options.dryRun) {
			log(`dry-run: ${message}`);
			return { decision, restarted: false, message };
		}
		log(message);
		return { decision, restarted: false, message };
	}
	const previous = loaded.state;
	let probe: HealthcheckProbeResult;
	try {
		probe = await options.probe();
	} catch {
		probe = { outcome: "failed" };
	}
	if (probe.outcome === "inconclusive") {
		const decision: HealthcheckDecision = { action: "inconclusive", reason: probe.reason };
		const message = `${options.dryRun ? "dry-run: " : ""}healthcheck inconclusive: ${probe.reason}; leaving persisted healthcheck state unchanged`;
		log(message);
		return { decision, restarted: false, message };
	}
	const ok = probe.outcome === "healthy";
	const nowMs = now();
	const monotonic = (options.monotonicNow ?? (() => uptime() * 1000))();
	const decision = decideHealthcheck(previous, ok, nowMs, Number.isFinite(monotonic) ? monotonic : null);
	if (options.dryRun) {
		const message =
			decision.action === "restart"
				? `dry-run: would restart gateway (attempt ${decision.restartIndex} in window)`
				: decision.action === "suppress_backoff"
					? `dry-run: restart suppressed until ${new Date(decision.nextAllowedAtMs).toISOString()} (cooldown)`
					: decision.action === "suppress_circuit"
						? `dry-run: restart suppressed until ${new Date(decision.retryAtMs).toISOString()} (circuit open)`
						: decision.action === "wait"
							? `dry-run: gateway did not answer status within ${timeoutMs}ms (attempt ${decision.failures}, threshold ${decision.threshold})`
							: null;
		if (message) log(message);
		return { decision, restarted: false, message };
	}
	await saveHealthcheckState(options.statePath, decision.state);
	let message: string | null = null;
	switch (decision.action) {
		case "healthy":
			break;
		case "wait":
			message = `gateway did not answer status within ${timeoutMs}ms (attempt ${decision.failures}, threshold ${decision.threshold})`;
			break;
		case "suppress_backoff":
			message = `healthcheck restart suppressed: cooldown until ${new Date(decision.nextAllowedAtMs).toISOString()}`;
			break;
		case "suppress_circuit":
			message = `healthcheck restart suppressed: circuit open until ${new Date(decision.retryAtMs).toISOString()} (${HEALTHCHECK_MAX_RESTARTS_PER_WINDOW} restarts in ${Math.round(HEALTHCHECK_RESTART_WINDOW_MS / 60_000)}m)`;
			break;
		case "restart":
			message = `gateway unanswered for ${HEALTHCHECK_FAILURE_THRESHOLD} consecutive probes; restarting gateway (restart ${decision.restartIndex} in window)`;
			break;
	}
	if (message) log(message);
	let restarted = false;
	if (decision.action === "restart") {
		await options.restart();
		restarted = true;
	}
	return { decision, restarted, message };
}
