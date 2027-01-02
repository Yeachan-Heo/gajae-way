import type { CliSpawnedProcess } from "./cli-client";
import type { CliStreamEvent } from "./cli-stream";
import type { CliTurnAdapter } from "./cli-turn-adapter";

export type CliResultEvent = Extract<CliStreamEvent, { readonly event: "result" }>;

/** What a CLI engine's sessions can do; callers ask this instead of the engine's name. */
export interface EngineCapabilities {
	/** Text can be added to a running turn. */
	readonly steer: boolean;
	/** The gateway can have a conversation compacted. */
	readonly compact: boolean;
}

export type RunEnd =
	/** `processAlive`: the process outlived its grace period and must be ended. */
	| { readonly kind: "result"; readonly result: CliResultEvent; readonly processAlive: boolean }
	/** The process exited without reporting a result. */
	| { readonly kind: "no_result"; readonly exitCode: number; readonly reported: string }
	/** Output could not be read to its end. */
	| { readonly kind: "failed"; readonly error: unknown };

/**
 * What a host reports. Output carries the run it belongs to; output of no
 * submitted run is `unattributed` and must never be delivered as a run's answer.
 */
export type HostEvent =
	| { readonly type: "output"; readonly runId: string; readonly event: CliStreamEvent }
	/** A result is known, but the run ends only when its process is done and may still replace it. */
	| { readonly type: "run_reported"; readonly runId: string; readonly result: CliResultEvent }
	| { readonly type: "run_ended"; readonly runId: string; readonly end: RunEnd }
	| { readonly type: "unattributed"; readonly event: CliStreamEvent }
	/** A resident process closed its output; it accepts no further runs. */
	| { readonly type: "closed" };

/**
 * The I/O of one CLI process: writes prompts and attributes output to runs.
 * It owns no durable state and never signals the process; the session port does.
 */
export interface EngineHost {
	/** Writes one prompt as run `runId`; rejects when the process may not have received it whole. */
	submit(runId: string, prompt: string): Promise<void>;
	/** Adds text to the current run; absent when the process takes one prompt only. */
	steer?(text: string): Promise<void>;
	closeInput(): Promise<void>;
}

/** How long a finished per-turn process may take to exit after its result. */
const DEFAULT_RESULT_GRACE_MS = 10_000;
/** How long output is still read after a per-turn process exited; a surviving child can hold the pipe open. */
const EXITED_OUTPUT_GRACE_MS = 2_000;

export function engineCapabilities(adapter: CliTurnAdapter): EngineCapabilities {
	return { steer: adapter.transport === "persistent", compact: adapter.compaction !== undefined };
}

/** Passes decoded text on until the stream ends or `released` settles. */
async function readText(stream: unknown, onText: (text: string) => void, released?: Promise<void>): Promise<void> {
	if (!(stream instanceof ReadableStream)) return;
	const reader = (stream as ReadableStream<Uint8Array>).getReader();
	const decoder = new TextDecoder();
	// Cancelling ends the pending read. Racing every read against `released` instead would
	// leave one more handler on it per chunk, for as long as a resident process lives.
	void released?.then(() => reader.cancel()).catch(() => {});
	for (;;) {
		const next = await reader.read();
		if (next.done) break;
		onText(decoder.decode(next.value, { stream: true }));
	}
	onText(decoder.decode());
}

/** Splits streamed text into lines; `flush` passes on an unterminated last one. */
function lineSplitter(onLine: (line: string) => void): { push(text: string): void; flush(): void } {
	let buffer = "";
	return {
		push(text) {
			const lines = (buffer + text).split("\n");
			buffer = lines.pop() ?? "";
			for (const line of lines) onLine(line);
		},
		flush() {
			if (buffer.trim().length > 0) onLine(buffer);
			buffer = "";
		},
	};
}

async function writeInput(child: CliSpawnedProcess, text: string): Promise<void> {
	if (!child.stdin || typeof child.stdin === "number") throw new Error("CLI process stdin is unavailable");
	child.stdin.write(text);
	await child.stdin.flush();
}

async function endInput(child: CliSpawnedProcess): Promise<void> {
	if (child.stdin && typeof child.stdin !== "number") await child.stdin.end();
}

/** A process that runs one prompt. The run ends with the process, with the last result it reported. */
function perTurnHost(
	adapter: CliTurnAdapter,
	child: CliSpawnedProcess,
	onEvent: (event: HostEvent) => void,
): EngineHost {
	const decoder = adapter.createDecoder();

	async function run(runId: string): Promise<RunEnd> {
		let result: CliResultEvent | undefined;
		let stderr = "";
		let exited = false;
		let timer: ReturnType<typeof setTimeout> | undefined;
		const { promise: released, resolve: release } = Promise.withResolvers<void>();
		const releaseAfter = (ms: number): void => {
			clearTimeout(timer);
			timer = setTimeout(release, ms);
		};
		const onExit = (): void => {
			exited = true;
			releaseAfter(EXITED_OUTPUT_GRACE_MS);
		};
		void child.exited.then(onExit, onExit);
		const lines = lineSplitter((line) => {
			for (const event of decoder.push(line)) {
				if (event.event !== "result") {
					onEvent({ type: "output", runId, event });
					continue;
				}
				// A resumed conversation first reports background work its last process
				// left behind. Only a run that has answered can have follow-ups of its own.
				if (event.autonomous && !result) {
					onEvent({ type: "unattributed", event });
					continue;
				}
				// A failed or empty follow-up must not replace the reply before it.
				if (result?.status === "SUCCESS" && (event.status !== "SUCCESS" || !event.response.trim())) continue;
				result = event;
				onEvent({ type: "run_reported", runId, result });
			}
		});
		try {
			const stderrDone = readText(child.stderr, (text) => (stderr += text), released);
			// A stdout failure leaves this unawaited; it must not surface as an unhandled rejection.
			stderrDone.catch(() => {});
			await readText(
				child.stdout,
				(text) => {
					lines.push(text);
					if (result && !exited) releaseAfter(adapter.resultGraceMs ?? DEFAULT_RESULT_GRACE_MS);
				},
				released,
			);
			lines.flush();
			await stderrDone;
			if (result) {
				await Promise.race([child.exited, released]);
				return { kind: "result", result, processAlive: !exited };
			}
			const exitCode = await child.exited;
			// A trailing stdout error event can be a non-fatal reconnect warning; the
			// process-level stderr reason explains a no-result exit and must win.
			return { kind: "no_result", exitCode, reported: stderr.trim() || decoder.lastError || "" };
		} catch (error) {
			return { kind: "failed", error };
		} finally {
			clearTimeout(timer);
		}
	}

	return {
		async submit(runId, prompt) {
			await writeInput(child, adapter.encodePrompt(prompt));
			await endInput(child);
			void run(runId).then((end) => onEvent({ type: "run_ended", runId, end }));
		},
		closeInput: () => endInput(child),
	};
}

/** A process that stays up between runs. Each run ends with its result. */
function residentHost(
	adapter: CliTurnAdapter,
	child: CliSpawnedProcess,
	onEvent: (event: HostEvent) => void,
): EngineHost {
	const decoder = adapter.createDecoder();
	let current: string | undefined;
	const lines = lineSplitter((line) => {
		for (const event of decoder.push(line)) {
			const runId = current;
			if (runId === undefined || (event.event === "result" && event.autonomous)) {
				onEvent({ type: "unattributed", event });
			} else if (event.event === "result") {
				current = undefined;
				onEvent({ type: "run_ended", runId, end: { kind: "result", result: event, processAlive: true } });
			} else {
				onEvent({ type: "output", runId, event });
			}
		}
	});
	// An undrained stderr pipe would block the process once it fills.
	void readText(child.stderr, () => {}).catch(() => {});
	void readText(child.stdout, lines.push)
		.catch(() => {})
		.then(() => onEvent({ type: "closed" }));

	return {
		async submit(runId, prompt) {
			current = runId;
			try {
				await writeInput(child, adapter.encodePrompt(prompt));
			} catch (error) {
				// Late output of a half-written prompt belongs to no run.
				current = undefined;
				throw error;
			}
		},
		steer: (text) => writeInput(child, adapter.encodePrompt(text)),
		closeInput: () => endInput(child),
	};
}

/** Attaches to a process the port just launched. */
export function attachEngineHost(
	adapter: CliTurnAdapter,
	child: CliSpawnedProcess,
	resident: boolean,
	onEvent: (event: HostEvent) => void,
): EngineHost {
	return resident ? residentHost(adapter, child, onEvent) : perTurnHost(adapter, child, onEvent);
}
