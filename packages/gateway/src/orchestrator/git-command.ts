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
	/** Text written to git's stdin, for `--stdin` modes. Without it stdin is closed. */
	readonly input?: string;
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
	const child = Bun.spawn(["git", ...args], {
		...(options.cwd === undefined ? {} : { cwd: options.cwd }),
		env: { ...process.env, GIT_TERMINAL_PROMPT: "0" },
		stdin: options.input === undefined ? "ignore" : new TextEncoder().encode(options.input),
		stdout: "pipe",
		stderr: "pipe",
		detached: true,
	});
	let timer: ReturnType<typeof setTimeout> | undefined;
	const expired = new Promise<"timeout">((resolve) => {
		timer = setTimeout(() => resolve("timeout"), timeoutMs);
	});
	const completed = Promise.all([
		child.exited,
		new Response(child.stdout).text(),
		new Response(child.stderr).text(),
	]).then(([exitCode, stdout, stderr]) => ({ exitCode, stdout, stderr }));
	try {
		const outcome = await Promise.race([completed, expired]);
		if (outcome !== "timeout") return outcome;
	} finally {
		clearTimeout(timer);
	}
	killGroup(child.pid);
	// SIGKILL cannot be ignored: reap git itself so no zombie or live child outlives the call.
	await child.exited;
	completed.catch(() => undefined);
	const command = subcommand(args);
	throw new ProtocolError("verb_failed", `git ${command} timed out after ${timeoutMs}ms`, {
		reasonCode: "git_command_timeout",
		command,
		timeoutMs,
	});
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
