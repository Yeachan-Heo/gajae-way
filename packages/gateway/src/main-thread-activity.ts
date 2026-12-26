/**
 * Shared-memory record of the last synchronous operation entered on the main
 * thread. The liveness watchdog's worker runs off-thread, so it can still read
 * this while the main thread is blocked, but it cannot see the main thread's
 * JavaScript stack: Bun's `bun:jsc` sampling profiler is per-isolate and a
 * worker's profiler records no main-thread frames. Recording the entered
 * operation name and start time is the reliable cross-thread alternative
 * (#1047).
 *
 * Only static operation names may be passed here. Never pass message text,
 * command arguments, paths, or credentials: the value is written to stderr on
 * a stall and persisted in restart history.
 */

/**
 * Shared buffer layout:
 * - Int32 index 0: main-thread beat counter (owned by the watchdog)
 * - Int32 index 1: operation name byte length (0 means no operation active)
 * - BigInt64 index 2 (byte offset 16): operation start time in epoch ms
 * - bytes 24..120: ASCII operation name (at most 96 bytes)
 */
const NAME_LENGTH_INDEX = 1;
const NAME_OFFSET = 24;
const MAX_NAME_BYTES = 96;
const BUFFER_BYTES = 128;

interface OperationFrame {
	readonly name: string;
	readonly startedAt: number;
}

let activityBuffer: SharedArrayBuffer | undefined;
const operationStack: OperationFrame[] = [];
const encoder = new TextEncoder();

/** Buffer shared with the off-thread watchdog. */
export function mainThreadActivityBuffer(): SharedArrayBuffer {
	activityBuffer ??= new SharedArrayBuffer(BUFFER_BYTES);
	return activityBuffer;
}

function normalizeOperationName(name: string): string {
	const safe = name.replace(/[^A-Za-z0-9_.:/-]/g, "_");
	return (safe.length > 0 ? safe : "unknown").slice(0, MAX_NAME_BYTES);
}

function publishOperation(frame: OperationFrame | undefined): void {
	const buffer = mainThreadActivityBuffer();
	const meta = new Int32Array(buffer, 0, 2);
	const started = new BigInt64Array(buffer, 0, 16);
	Atomics.store(meta, NAME_LENGTH_INDEX, 0);
	if (frame === undefined) {
		Atomics.store(started, 2, 0n);
		return;
	}
	const bytes = new Uint8Array(buffer, NAME_OFFSET, MAX_NAME_BYTES);
	const written = encoder.encodeInto(frame.name, bytes).written;
	Atomics.store(started, 2, BigInt(frame.startedAt));
	// Publish the length last so a reader never sees a partial name.
	Atomics.store(meta, NAME_LENGTH_INDEX, written);
}

/**
 * Marks the start of a synchronous main-thread operation. Call the returned
 * function (in a `finally`) when it returns. Synchronous scopes only: nesting is
 * tracked on a stack and the previous operation is restored on exit.
 */
export function beginMainThreadOperation(name: string): () => void {
	const frame: OperationFrame = { name: normalizeOperationName(name), startedAt: Date.now() };
	operationStack.push(frame);
	publishOperation(frame);
	let ended = false;
	return () => {
		if (ended) return;
		ended = true;
		const index = operationStack.lastIndexOf(frame);
		if (index === -1) return;
		operationStack.splice(index, 1);
		publishOperation(operationStack.at(-1));
	};
}

/** Runs a synchronous operation while advertising its name to the watchdog. */
export function withMainThreadOperation<T>(name: string, operation: () => T): T {
	const end = beginMainThreadOperation(name);
	try {
		return operation();
	} finally {
		end();
	}
}

/**
 * Reads the currently active main-thread operation from a shared activity
 * buffer. Self-contained so the watchdog worker can embed it via `toString`.
 */
export function readMainThreadOperation(
	buffer: SharedArrayBuffer,
	nowMs: number,
): { readonly name: string; readonly durationMs: number } | undefined {
	const meta = new Int32Array(buffer, 0, 2);
	const length = Atomics.load(meta, 1);
	if (length <= 0) return undefined;
	const bytes = new Uint8Array(buffer, 24, Math.min(length, 96));
	let name = "";
	for (let index = 0; index < bytes.length; index++) name += String.fromCharCode(bytes[index] ?? 0);
	const started = new BigInt64Array(buffer, 0, 16);
	const startedAt = Number(Atomics.load(started, 2));
	if (startedAt <= 0) return undefined;
	return { name, durationMs: Math.max(0, Math.floor(nowMs - startedAt)) };
}
