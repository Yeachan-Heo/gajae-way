import { realpath } from "node:fs/promises";
import { sep } from "node:path";
import { ActionGuard } from "../../guard/action-guard";

export interface ScriptRunDetail {
	readonly exitCode: number | null;
	readonly expired: boolean;
	readonly truncated: boolean;
}

export async function startScript(
	command: readonly string[],
	intervalMs: number,
	scriptRoot: string,
	fire: (output: string, complete: boolean, detail: ScriptRunDetail) => void,
	overlap: "skip" | "queue" = "skip",
	timeoutMs = 30_000,
): Promise<() => void> {
	if (!command.length) throw new Error("script command is required");
	const root = await realpath(scriptRoot);
	const executable = await realpath(command[0]!);
	if (!(executable === root || executable.startsWith(`${root}${sep}`)))
		throw new Error("script executable is outside allowlist");
	const guard = new ActionGuard();
	const cmd = [executable, ...command.slice(1)];
	const verdict = guard.checkCommand(cmd);
	if ("refused" in verdict) throw new Error(verdict.reason);
	let running = false;
	let stopped = false;
	let queued = false;
	let activeChild: ReturnType<typeof Bun.spawn> | null = null;
	const killActiveChild = (child: ReturnType<typeof Bun.spawn> | null) => {
		if (!child) return;
		try {
			child.kill();
		} catch {
			// Process may have already exited.
		}
	};
	const run = async () => {
		if (stopped) return;
		if (running) {
			if (overlap === "queue") queued = true;
			return;
		}
		running = true;
		try {
			const child = Bun.spawn({
				cmd,
				stdout: "pipe",
				stderr: "ignore",
				env: { PATH: process.env.PATH ?? "", HOME: process.env.HOME ?? "" },
			});
			activeChild = child;
			if (stopped) {
				killActiveChild(child);
				return;
			}
			let expired = false;
			const timer = setTimeout(() => {
				expired = true;
				killActiveChild(child);
			}, timeoutMs);
			try {
				const limit = 64 * 1024;
				const [captured, code] = await Promise.all([readBoundedStdout(child.stdout, limit), child.exited]);
				if (!stopped)
					fire(captured.text, !expired && code === 0 && !captured.truncated, {
						exitCode: code,
						expired,
						truncated: captured.truncated,
					});
			} finally {
				clearTimeout(timer);
				if (activeChild === child) activeChild = null;
			}
		} finally {
			running = false;
			if (queued && !stopped) {
				queued = false;
				void run();
			}
		}
	};
	void run();
	const timer = setInterval(() => void run(), intervalMs);
	return () => {
		stopped = true;
		clearInterval(timer);
		killActiveChild(activeChild);
	};
}

/** Reads at most `limit` characters from a stream, cancelling early so runaway scripts never OOM the gateway. */
async function readBoundedStdout(
	stream: ReadableStream<Uint8Array> | null | undefined,
	limit: number,
): Promise<{ readonly text: string; readonly truncated: boolean }> {
	if (!stream) return { text: "", truncated: false };
	const reader = stream.getReader();
	const decoder = new TextDecoder();
	let text = "";
	let truncated = false;
	try {
		for (;;) {
			const { value, done } = await reader.read();
			if (done) break;
			if (!value || value.byteLength === 0) continue;
			text += decoder.decode(value, { stream: true });
			if (text.length > limit) {
				text = text.slice(0, limit);
				truncated = true;
				await reader.cancel().catch(() => {});
				break;
			}
		}
		if (!truncated) {
			text += decoder.decode();
			if (text.length > limit) {
				text = text.slice(0, limit);
				truncated = true;
			}
		}
	} finally {
		reader.releaseLock();
	}
	return { text, truncated };
}
