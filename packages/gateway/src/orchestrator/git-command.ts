import type { Dirent } from "node:fs";
import { lstat, readdir, realpath } from "node:fs/promises";
import { isAbsolute, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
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
	/** Text written to git's stdin, for `--stdin` modes. Without it stdin is closed. */
	readonly input?: string;
}

/** Trusted, credential-free repository URL or absolute local path for integration proof. */
export function credentialFreeIntegrationUrl(value: string): string | undefined {
	if (isAbsolute(value)) return value;
	// scp-like remotes carry no password and at most a username, and URL parsing
	// misreads `host:path` as a scheme with an empty host, so the shared parser
	// decides this form instead.
	if (isScpLikeGitUrl(value)) return value;
	try {
		const url = new URL(value);
		if (url.password || (url.protocol !== "ssh:" && url.username) || url.search || url.hash) return undefined;
		return value;
	} catch {
		return undefined;
	}
}

function localIntegrationPath(value: string): string | undefined {
	if (isAbsolute(value)) return value;
	if (/^[A-Za-z]:[\\/]/.test(value) || value.startsWith("\\\\")) return value;
	if (!/^file:/i.test(value)) return undefined;
	try {
		const url = new URL(value);
		if (url.protocol !== "file:") return undefined;
		if (url.hostname && url.hostname !== "localhost") return undefined;
		return fileURLToPath(url);
	} catch {
		return undefined;
	}
}

/**
 * A local path is only safe landing provenance when it names a bare repository:
 * a non-bare local checkout can contain a local merge that was never pushed to
 * the intended upstream. Both work.start persistence and reclaim proof use
 * this same contract.
 */
async function isBareLocalRepository(path: string, timeoutMs: number): Promise<"bare" | "unsafe" | "missing"> {
	let canonical: string;
	try {
		const info = await lstat(path);
		if (!info.isDirectory() || info.isSymbolicLink()) return "unsafe";
		canonical = await realpath(path);
		const names = new Set((await readdir(canonical, { withFileTypes: true })).map((entry) => entry.name));
		if (names.has(".git")) return "unsafe";
		const [head, objects, refs] = await Promise.all([
			lstat(join(canonical, "HEAD")),
			lstat(join(canonical, "objects")),
			lstat(join(canonical, "refs")),
		]);
		if (!head.isFile() || !objects.isDirectory() || !refs.isDirectory()) return "unsafe";
	} catch (error) {
		return (error as NodeJS.ErrnoException).code === "ENOENT" ? "missing" : "unsafe";
	}
	const env = {
		PATH: process.env.PATH,
		HOME: process.env.HOME,
		GIT_CONFIG_NOSYSTEM: "1",
		GIT_CONFIG_GLOBAL: "/dev/null",
	};
	try {
		const bare = await runGit(["-C", canonical, "rev-parse", "--is-bare-repository"], { timeoutMs, env });
		if (bare.exitCode !== 0 || bare.stdout.trim() !== "true") return "unsafe";
		const gitDir = await runGit(["-C", canonical, "rev-parse", "--absolute-git-dir"], { timeoutMs, env });
		if (gitDir.exitCode !== 0) return "unsafe";
		return resolve(await realpath(gitDir.stdout.trim())) === canonical ? "bare" : "unsafe";
	} catch {
		return "unsafe";
	}
}

/**
 * Validates a persisted integration URL for landing proof. Remote URLs must be
 * credential-free; scp-like remotes are accepted with or without a username.
 * Local paths (including file: URLs) are accepted only when they name a bare
 * repository.
 */
export async function integrationProofUrl(
	value: string,
	options: { readonly timeoutMs?: number; readonly allowMissingLocal?: boolean } = {},
): Promise<string | undefined> {
	const cleaned = credentialFreeIntegrationUrl(value);
	if (cleaned === undefined) return undefined;
	const local = localIntegrationPath(cleaned);
	if (local !== undefined) {
		const state = await isBareLocalRepository(local, options.timeoutMs ?? GIT_COMMAND_TIMEOUT_MS);
		if (state === "bare") return cleaned;
		// Persistence requires an existing bare repository. Proof may let a
		// missing path reach the isolated fetch so it reports remote_unreachable;
		// anything present must still be a bare repository.
		return state === "missing" && options.allowMissingLocal === true ? cleaned : undefined;
	}
	if (isScpLikeGitUrl(cleaned)) return cleaned;
	try {
		const url = new URL(cleaned);
		if (url.protocol === "file:" || !url.hostname) return undefined;
		return cleaned;
	} catch {
		return undefined;
	}
}

/**
 * Only a persisted remote URL (never a local checkout path) is merge-proof
 * provenance. scp-like remotes are remote URLs with or without a username.
 */
export function remoteIntegrationUrl(value: string): string | undefined {
	if (isAbsolute(value) || /^[A-Za-z]:[\\/]/.test(value) || value.startsWith("\\\\")) return undefined;
	const cleaned = credentialFreeIntegrationUrl(value);
	if (cleaned === undefined) return undefined;
	if (isScpLikeGitUrl(cleaned)) return cleaned;
	try {
		const url = new URL(cleaned);
		if (url.protocol === "file:" || !url.hostname) return undefined;
		return cleaned;
	} catch {
		return undefined;
	}
}

/** True for the SSH transports that may use the trusted gateway SSH config and agent. */
export function isSshIntegrationUrl(value: string): boolean {
	return /^ssh:\/\//i.test(value) || isScpLikeGitUrl(value);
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
		stdin: options.input === undefined ? "ignore" : new TextEncoder().encode(options.input),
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
			storageMonitorStopped = true;
			if (storageMonitor !== undefined) {
				await storageMonitor;
				storageMonitor = undefined;
			}
			if (storageLimit !== undefined && !storageExceeded) {
				try {
					if ((await directoryByteSize(storageLimit.directory)) > storageLimit.maxBytes) storageExceeded = true;
				} catch {
					/* The directory could not be measured; keep the command outcome. */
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

/**
 * Removes git's single terminating newline from a path or ref it printed. Only the newline:
 * a worktree path may end in a space or a tab, and `trim()` would silently shorten it.
 */
export function stripGitNewline(text: string): string {
	return text.replace(/\r?\n$/u, "");
}

const GIT_SCHEME_URL = /^[a-zA-Z][a-zA-Z0-9+.-]*:\/\//;
const WINDOWS_DRIVE_PATH = /^[A-Za-z]:/;
const GIT_SCP_LIKE_URL = /^(?:[^/@:\s]+@)?[^/:\\\s]+:.+/;

/** True for scp-like remotes, including supported `host:path` without a username. */
export function isScpLikeGitUrl(value: string): boolean {
	return !WINDOWS_DRIVE_PATH.test(value) && !GIT_SCHEME_URL.test(value) && GIT_SCP_LIKE_URL.test(value);
}

/** True for transport URLs and scp-like remotes, excluding Windows drive paths. */
export function isGitRemoteUrl(value: string): boolean {
	if (WINDOWS_DRIVE_PATH.test(value)) return false;
	return GIT_SCHEME_URL.test(value) || GIT_SCP_LIKE_URL.test(value);
}

/** The git subcommand, past any leading global options. */
function subcommand(args: readonly string[]): string {
	let index = 0;
	while (index < args.length) {
		const arg = args[index];
		if (arg === undefined) break;
		if (arg === "-C" || arg === "-c" || arg === "--git-dir" || arg === "--work-tree") {
			index += 2;
			continue;
		}
		if (arg.startsWith("--git-dir=") || arg.startsWith("--work-tree=")) {
			index++;
			continue;
		}
		break;
	}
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
