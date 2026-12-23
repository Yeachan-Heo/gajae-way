import { GATEWAY_STARTING_GRACE_MS } from "@gajae-gateway/protocol";
import { renderExitReport } from "./exit-report";
import { mainThreadActivityBuffer, readMainThreadOperation } from "./main-thread-activity";

/** A main thread that serviced no timer for this long is wedged, not busy (#615). */
export const LIVENESS_STALL_MS = 120_000;
const BEAT_MS = 1_000;
/** Sub-threshold lag visible in the journal before a stall forces a SIGKILL (#1047). */
export const EVENT_LOOP_LAG_LOG_MS = 5_000;
/** At most one event_loop_lag line per interval, even under repeated blocks (#1047). */
export const EVENT_LOOP_LAG_RATE_LIMIT_MS = 60_000;

export interface LivenessWatchdogOptions {
	readonly stallMs?: number;
	readonly beatMs?: number;
	/** Zero disables sub-threshold lag logging. */
	readonly lagLogMs?: number;
	readonly lagLogIntervalMs?: number;
	/** Persisted synchronously by the worker before SIGKILL for next-boot attribution. */
	readonly exitMarkerPath?: string;
}

export interface StartupWatchdogOptions {
	readonly deadlineMs?: number;
	readonly onTimeout: () => void;
	/** Persisted synchronously by the worker before SIGKILL if the main thread is blocked. */
	readonly exitMarkerPath?: string;
}

const STARTUP_KILL_GRACE_MS = 100;

const STARTUP_WORKER_SOURCE = `
const { writeFileSync, writeSync } = require("node:fs");
self.onmessage = ({ data }) => {
	const control = new Int32Array(data.control);
	setTimeout(() => {
		if (Atomics.load(control, 0) !== 0) return;
		try {
			writeSync(2, data.line);
		} catch {}
		if (data.exitMarkerPath && data.exitMarker) {
			try {
				writeFileSync(data.exitMarkerPath, data.exitMarker, { mode: 0o600 });
			} catch {}
		}
		process.kill(data.pid, "SIGKILL");
	}, data.deadlineMs + data.graceMs);
};
`;

/**
 * End-to-end boot deadline: a pre-listener boot that never settles (for example,
 * an unresponsive filesystem wait during monitor activation) leaves the lease
 * held and no socket bound. The daemon exits on expiry so the service manager
 * can restart it; the status probe independently fails past the same grace.
 * The timer runs off-thread so a synchronous pre-listener event-loop stall is
 * still bounded; the main timer reports the failure while responsive.
 */
export function installStartupWatchdog(options: StartupWatchdogOptions): () => void {
	const deadlineMs = options.deadlineMs ?? GATEWAY_STARTING_GRACE_MS;
	const detail = `gateway startup exceeded ${deadlineMs}ms; exiting for supervisor restart`;
	const control = new SharedArrayBuffer(4);
	const state = new Int32Array(control);
	const worker = new Worker(URL.createObjectURL(new Blob([STARTUP_WORKER_SOURCE], { type: "application/javascript" })));
	worker.postMessage({
		control,
		pid: process.pid,
		deadlineMs,
		graceMs: STARTUP_KILL_GRACE_MS,
		line: renderExitReport("boot_failure", detail, 1),
		...(options.exitMarkerPath
			? {
					exitMarkerPath: options.exitMarkerPath,
					exitMarker: JSON.stringify({ pid: process.pid, exitCause: "boot_failure", stopReason: detail }),
				}
			: {}),
	});
	let disposed = false;
	let timer: ReturnType<typeof setTimeout> | undefined;
	const dispose = () => {
		if (disposed) return;
		disposed = true;
		if (timer !== undefined) clearTimeout(timer);
		Atomics.store(state, 0, 2);
		worker.terminate();
	};
	timer = setTimeout(() => {
		if (disposed || Atomics.load(state, 0) !== 0) return;
		// Keep control at 0 while the handler runs: the worker stays able to SIGKILL
		// if synchronous reporting never returns. dispose() (the explicit cancel)
		// sets 2 and terminates the worker.
		try {
			options.onTimeout();
		} finally {
			dispose();
		}
	}, deadlineMs);
	return dispose;
}

interface WatchdogState {
	seenBeat: number;
	checkedAt: number;
	stalledMs: number;
}

/** Advances the worker's awake-time budget using a supplied clock sample. */
export function advanceWatchdogState(state: WatchdogState, currentBeat: number, now: number, checkMs: number): void {
	state.stalledMs += Math.min(Math.max(0, now - state.checkedAt), 2 * checkMs);
	state.checkedAt = now;
	if (currentBeat !== state.seenBeat) {
		state.seenBeat = currentBeat;
		state.stalledMs = 0;
	}
}

// Inline source keeps the watchdog working in a `bun build --compile` binary,
// which embeds no separate worker entrypoint. Serialize the state transition so
// the worker and deterministic clock test exercise the same implementation.
const WORKER_SOURCE = `
const { writeFileSync, writeSync } = require("node:fs");
const advanceWatchdogState = (${advanceWatchdogState.toString()});
const readMainThreadOperation = (${readMainThreadOperation.toString()});
self.onmessage = ({ data }) => {
	const beat = new Int32Array(data.buffer);
	const state = { seenBeat: Atomics.load(beat, 0), checkedAt: Date.now(), stalledMs: 0 };
	let lastLagLogAt = -Infinity;
	const operationDetail = (now) => {
		const op = readMainThreadOperation(data.activity, now);
		return op
			? "last_operation=" + op.name + " operation_ms=" + op.durationMs
			: "last_operation=none operation_ms=0";
	};
	setInterval(() => {
		const now = Date.now();
		advanceWatchdogState(state, Atomics.load(beat, 0), now, data.checkMs);
		if (state.stalledMs >= data.stallMs) {
			const detail = data.detailPrefix + "; " + operationDetail(now);
			try {
				writeSync(2, "gateway_exit cause=event_loop_stalled detail=" + detail + "\\n");
			} catch {}
			if (data.exitMarkerPath) {
				try {
					writeFileSync(
						data.exitMarkerPath,
						JSON.stringify({ pid: data.pid, exitCause: "event_loop_stalled", stopReason: detail }),
						{ mode: 0o600 },
					);
				} catch {}
			}
			process.kill(data.pid, "SIGKILL");
			return;
		}
		if (data.lagLogMs > 0 && state.stalledMs >= data.lagLogMs && now - lastLagLogAt >= data.lagLogIntervalMs) {
			try {
				writeSync(2, "event_loop_lag lag_ms=" + state.stalledMs + " " + operationDetail(now) + "\\n");
			} catch {}
			lastLagLogAt = now;
		}
	}, data.checkMs);
};
`;

/**
 * Off-thread liveness watchdog. The main thread bumps a shared counter on a
 * timer; a worker thread SIGKILLs the process once the counter stops moving
 * for `stallMs`. A wedged main thread (a synchronous child wait, a stuck
 * native call) runs no JavaScript at all, so no in-loop timer can notice it,
 * and a process that never exits is never restarted by `Restart=always`.
 * SIGKILL, because the SIGTERM handler is JavaScript on the wedged thread.
 */
export function installLivenessWatchdog(options: LivenessWatchdogOptions = {}): () => void {
	const stallMs = options.stallMs ?? LIVENESS_STALL_MS;
	const beatMs = options.beatMs ?? BEAT_MS;
	const buffer = new SharedArrayBuffer(4);
	const beat = new Int32Array(buffer);
	const worker = new Worker(URL.createObjectURL(new Blob([WORKER_SOURCE], { type: "application/javascript" })));
	worker.unref();
	const timer = setInterval(() => Atomics.add(beat, 0, 1), beatMs);
	timer.unref();
	const detailPrefix = `main thread serviced no timer for ${stallMs}ms`;
	worker.postMessage({
		buffer,
		activity: mainThreadActivityBuffer(),
		pid: process.pid,
		stallMs,
		checkMs: Math.max(1, Math.min(beatMs, Math.floor(stallMs / 4))),
		lagLogMs: options.lagLogMs ?? EVENT_LOOP_LAG_LOG_MS,
		lagLogIntervalMs: options.lagLogIntervalMs ?? EVENT_LOOP_LAG_RATE_LIMIT_MS,
		detailPrefix,
		...(options.exitMarkerPath ? { exitMarkerPath: options.exitMarkerPath } : {}),
	});
	let disposed = false;
	return () => {
		if (disposed) return;
		disposed = true;
		clearInterval(timer);
		worker.terminate();
	};
}
