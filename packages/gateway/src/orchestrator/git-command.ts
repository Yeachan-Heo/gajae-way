import type { Dirent } from "node:fs";
import { lstat, readdir } from "node:fs/promises";
import { isAbsolute, join } from "node:path";
import { ProtocolError } from "@gajae-gateway/protocol";

/** Deadline for one local git command on the work-lane path (rev-parse, status, clone/fetch from a local path, worktree add). */
export const GIT_COMMAND_TIMEOUT_MS = 120_000;

export interface GitCommandResult {
	readonly exitCode: number;
	readonly stdout: string;
	readonly stderr: string;
}

export interface GitCommandOptions {
	readonly cwd?: string;
	readonly timeoutMs?: number;
	readonly env?: Record<string, string | undefined>;
	/** Strict combined stdout/stderr byte cap; exceeding it kills the process group and throws. */
	readonly maxOutputBytes?: number;
	/**
	 * Hard object/storage cap for writes under `directory`: a POSIX per-file
	 * `ulimit -f` plus a directory-byte monitor. Exceeding either kills the
	 * process group and fails closed with `git_command_storage_limit`.
	 */
	readonly storageLimit?: { readonly directory: string; readonly maxBytes: number };
}

/** Trusted, credential-free repository URL or absolute local path for integration proof. */
export function credentialFreeIntegrationUrl(value: string): string | undefined {
	if (isAbsolute(value)) return value;
	try {
		const url = new URL(value);
		if (url.password || (url.protocol !== "ssh:" && url.username) || url.search || url.hash) return undefined;
		return value;
	} catch {
		return /^[^/@:\s]+@[^/:\s]+:.+/.test(value) ? value : undefined;
	}
}

/**
 * Runs `git` asynchronously under a hard deadline (#615).
 *
 * `Bun.spawnSync` parks the whole event loop until the child exits, so one git
 * command that never returns (a hook, fsmonitor, filter, or credential helper
 * stuck on the network) silenced every socket, timer and log line while the
 * process stayed alive. An abort signal alone is not enough either: it kills
 * only `git`, and a helper it spawned (`git-remote-https`, `ssh`, a hook) keeps
 * the pipes open, so reading them never finishes. The child therefore leads its
 * own process group, the deadline SIGKILLs that whole group, and the result
 * never waits on pipes past the deadline.
 */
export async function runGit(args: readonly string[], options: GitCommandOptions = {}): Promise<GitCommandResult> {
	const timeoutMs = options.timeoutMs ?? GIT_COMMAND_TIMEOUT_MS;
	const storageLimit = options.storageLimit;
	const spawnArgs =
		storageLimit === undefined
			? ["git", ...args]
			: [
					"/bin/sh",
					"-c",
					'ulimit -f "$1" || exit 125; shift; exec git "$@"',
					"gajaeway-git",
					String(Math.max(1, Math.ceil(storageLimit.maxBytes / 512))),
					...args,
				];
	const child = Bun.spawn(spawnArgs, {
		...(options.cwd === undefined ? {} : { cwd: options.cwd }),
		env: { ...(options.env ?? process.env), GIT_TERMINAL_PROMPT: "0" },
		stdin: "ignore",
		stdout: "pipe",
		stderr: "pipe",
		detached: true,
	});
	let storageExceeded = false;
	let storageMonitorStopped = false;
	let storageMonitor: Promise<void> | undefined;
	if (storageLimit !== undefined) {
		storageMonitor = (async () => {
			while (!storageMonitorStopped) {
				await new Promise((resolve) => setTimeout(resolve, 20));
				if (storageMonitorStopped) return;
				let bytes: number;
				try {
					bytes = await directoryByteSize(storageLimit.directory);
				} catch {
					continue;
				}
				if (bytes > storageLimit.maxBytes) {
					storageExceeded = true;
					killGroup(child.pid);
					return;
				}
			}
		})();
	}
	let timer: ReturnType<typeof setTimeout> | undefined;
	const expired = new Promise<"timeout">((resolve) => {
		timer = setTimeout(() => resolve("timeout"), timeoutMs);
	});
	const maxOutputBytes = options.maxOutputBytes;
	let totalBytes = 0;
	let overflow = false;
	const readStream = async (stream: ReadableStream<Uint8Array>, decoder: TextDecoder): Promise<string> => {
		let text = "";
		const reader = stream.getReader();
		try {
			while (true) {
				const { done, value } = await reader.read();
				if (done) break;
				if (!value) continue;
				totalBytes += value.byteLength;
				if (maxOutputBytes !== undefined && totalBytes > maxOutputBytes) {
					overflow = true;
					killGroup(child.pid);
					await reader.cancel().catch(() => undefined);
					break;
				}
				text += decoder.decode(value, { stream: true });
			}
			if (!overflow) text += decoder.decode();
		} finally {
			reader.releaseLock();
		}
		return text;
	};
	const completed = Promise.all([
		child.exited,
		readStream(child.stdout, new TextDecoder()),
		readStream(child.stderr, new TextDecoder()),
	]).then(([exitCode, stdout, stderr]) => ({ exitCode, stdout, stderr }));
	const command = subcommand(args);
	try {
		const outcome = await Promise.race([completed, expired]);
		if (outcome !== "timeout") {
			if (overflow) {
				throw new ProtocolError("verb_failed", `git ${command} exceeded ${maxOutputBytes} bytes of output`, {
					reasonCode: "git_command_output_limit",
					command,
					maxOutputBytes,
				});
			}
			if (storageLimit !== undefined && outcome.exitCode !== 0 && !storageExceeded) {
				try {
					if ((await directoryByteSize(storageLimit.directory)) >= storageLimit.maxBytes) storageExceeded = true;
				} catch {
					/* The directory could not be measured; keep the fetch failure. */
				}
			}
			if (storageExceeded) {
				throw new ProtocolError("verb_failed", `git ${command} exceeded ${storageLimit?.maxBytes} bytes of storage`, {
					reasonCode: "git_command_storage_limit",
					command,
					maxBytes: storageLimit?.maxBytes,
				});
			}
			return outcome;
		}
	} finally {
		clearTimeout(timer);
		storageMonitorStopped = true;
		if (storageMonitor !== undefined) await storageMonitor;
	}
	killGroup(child.pid);
	// SIGKILL cannot be ignored: reap git itself so no zombie or live child outlives the call.
	await child.exited;
	completed.catch(() => undefined);
	throw new ProtocolError("verb_failed", `git ${command} timed out after ${timeoutMs}ms`, {
		reasonCode: "git_command_timeout",
		command,
		timeoutMs,
	});
}

/** Recursive logical byte total for regular files below `root`; unreadable entries are ignored. */
export async function directoryByteSize(root: string): Promise<number> {
	let total = 0;
	const pending = [root];
	while (pending.length > 0) {
		const directory = pending.pop();
		if (directory === undefined) break;
		let entries: Dirent[];
		try {
			entries = await readdir(directory, { withFileTypes: true });
		} catch {
			continue;
		}
		for (const entry of entries) {
			const path = join(directory, entry.name);
			if (entry.isDirectory()) {
				pending.push(path);
				continue;
			}
			if (entry.isSymbolicLink()) continue;
			try {
				const info = await lstat(path);
				if (info.isFile()) total += info.size;
			} catch {
				/* A temporary file may disappear while the child exits. */
			}
		}
	}
	return total;
}

/** The git subcommand, past any leading `-C <dir>` / `-c <key=value>` globals. */
function subcommand(args: readonly string[]): string {
	let index = 0;
	while (args[index] === "-C" || args[index] === "-c") index += 2;
	return args[index] ?? "git";
}

/** SIGKILLs a detached child's whole process group, falling back to the child alone. */
export function killGroup(pid: number): void {
	try {
		process.kill(-pid, "SIGKILL");
	} catch {
		try {
			process.kill(pid, "SIGKILL");
		} catch {
			/* Already gone. */
		}
	}
}
