import { readdir, readFile } from "node:fs/promises";
import { listDarwinChildPids } from "@gajae-gateway/home";
import { killGroup } from "./git-command";

/** Bytes of a completion-check command's stdout kept as its unmet-conditions output. */
const STDOUT_LIMIT_BYTES = 65_536;
/** Bytes of stderr kept for the gateway's own diagnostic line. */
const STDERR_LIMIT_BYTES = 4_096;
/** Bound on the async `ps` listing before falling back to a bounded procfs walk (#1047). */
const PS_LIST_TIMEOUT_MS = 5_000;
/** Bound on the procfs fallback used when the process listing cannot complete. */
const PROC_LIST_TIMEOUT_MS = 1_000;

export interface CompletionCheckInput {
	/** Lane name, as given to `work.start`. */
	readonly name: string;
	/** The lane's session key, `work/task/<name>`. */
	readonly laneKey: string;
	readonly sessionId: string;
	/** The lane worktree; the command runs with this as its working directory. */
	readonly worktree: string;
	/** The attempt that just completed. */
	readonly opRef: string;
	/** Aborted when the gateway stops observing the attempt; the command is killed. */
	readonly signal?: AbortSignal;
}

/**
 * What a completion check concluded. Only `failed` asks for more work; every
 * `unavailable` cause is the check's own problem and never the lane's.
 */
export type CompletionCheckOutcome =
	| { readonly kind: "passed" }
	/** `output` is the command's raw stdout, cut at a fixed bound when `overflow` is set. */
	| { readonly kind: "failed"; readonly output: string; readonly overflow: boolean }
	| { readonly kind: "waiting" }
	| {
			readonly kind: "unavailable";
			readonly cause: "timeout" | "spawn_failed" | "abnormal_exit" | "aborted";
			readonly exitCode?: number;
			readonly detail?: string;
	  };

export interface CompletionCheckClient {
	/** Decides whether a completed attempt may settle. Must not throw. */
	check(input: CompletionCheckInput): Promise<CompletionCheckOutcome>;
}

export interface DescendantListOptions {
	readonly argv?: readonly string[];
	readonly timeoutMs?: number;
	/** Root of Linux procfs used by the fallback; production uses `/proc`. */
	readonly procRoot?: string;
	/** Bound on the fallback walk when the async listing is incomplete. */
	readonly procTimeoutMs?: number;
}

export interface CompletionCheckOptions {
	/** Process listing used to locate detached descendants; production defaults to `ps`. */
	readonly processListing?: DescendantListOptions;
}

/**
 * Production client: runs the operator's command without a shell, in the lane
 * worktree, with the gateway environment plus the lane's identity.
 *
 * Exit 0 passes, 1 fails with stdout as the unmet conditions, 3 waits on a
 * person. Any other exit, a timeout, or a command that cannot start is
 * `unavailable`, which callers treat as "settle as if no check ran".
 *
 * Like `runGit`, the command leads its own process group and the deadline
 * SIGKILLs that whole group, so a helper it spawned cannot hold the pipes open
 * past the deadline.
 */
export function commandCompletionCheck(
	argv: readonly string[],
	timeoutMs: number,
	options: CompletionCheckOptions = {},
): CompletionCheckClient {
	return {
		async check(input) {
			if (input.signal?.aborted) return { kind: "unavailable", cause: "aborted" };
			// The deadline and the abort listener exist before the spawn, so an abort
			// that lands during the spawn still ends the call without waiting it out.
			let timer: ReturnType<typeof setTimeout> | undefined;
			let onAbort: (() => void) | undefined;
			const interrupted = new Promise<"timeout" | "aborted">((resolve) => {
				timer = setTimeout(() => resolve("timeout"), timeoutMs);
				onAbort = () => resolve("aborted");
				input.signal?.addEventListener("abort", onAbort, { once: true });
			});
			const clear = () => {
				clearTimeout(timer);
				if (onAbort) input.signal?.removeEventListener("abort", onAbort);
			};
			if (input.signal?.aborted) {
				clear();
				return { kind: "unavailable", cause: "aborted" };
			}
			let child: ReturnType<typeof spawnCheck>;
			try {
				child = spawnCheck(argv, input);
			} catch (error) {
				clear();
				return { kind: "unavailable", cause: "spawn_failed", detail: errorMessage(error) };
			}
			const completed = Promise.all([
				child.exited,
				readBounded(child.stdout, STDOUT_LIMIT_BYTES),
				readBounded(child.stderr, STDERR_LIMIT_BYTES),
			]).then(([exitCode, stdout, stderr]) => ({ exitCode, stdout, stderr }));
			let result: Awaited<typeof completed> | "timeout" | "aborted";
			try {
				result = await Promise.race([completed, interrupted]);
			} catch (error) {
				await terminate(child, options.processListing);
				await child.exited;
				return { kind: "unavailable", cause: "abnormal_exit", detail: errorMessage(error) };
			} finally {
				clear();
			}
			if (result === "timeout" || result === "aborted") {
				await terminate(child, options.processListing);
				// SIGKILL cannot be ignored: reap the command so nothing outlives the call.
				await child.exited;
				completed.catch(() => undefined);
				return { kind: "unavailable", cause: result };
			}
			const { exitCode, stdout, stderr } = result;
			if (exitCode === 0) return { kind: "passed" };
			if (exitCode === 1) return { kind: "failed", output: stdout.text, overflow: stdout.overflow };
			if (exitCode === 3) return { kind: "waiting" };
			return {
				kind: "unavailable",
				cause: "abnormal_exit",
				exitCode,
				...(stderr.text ? { detail: stderr.text } : {}),
			};
		},
	};
}

function spawnCheck(argv: readonly string[], input: CompletionCheckInput) {
	return Bun.spawn([...argv], {
		cwd: input.worktree,
		env: checkEnvironment(input),
		stdin: "ignore",
		stdout: "pipe",
		stderr: "pipe",
		detached: true,
	});
}

/**
 * Variables a check may inherit. The gateway environment is deliberately not
 * forwarded (#803 review): a check often loads repository content, and the
 * gateway holds credentials there. Operators that need more pass it through an
 * explicit wrapper argv, e.g. `/usr/bin/env HOME=/home/check <cmd>`.
 */
const CHECK_ENV_ALLOWLIST = ["PATH", "LANG", "LC_ALL", "LC_CTYPE", "TZ", "TMPDIR", "TERM", "SHELL"] as const;

function checkEnvironment(input: CompletionCheckInput): Record<string, string> {
	const env: Record<string, string> = {};
	for (const key of CHECK_ENV_ALLOWLIST) {
		const value = process.env[key];
		if (value !== undefined) env[key] = value;
	}
	env.GAJAEWAY_LANE_KEY = input.laneKey;
	env.GAJAEWAY_LANE_NAME = input.name;
	env.GAJAEWAY_SESSION_ID = input.sessionId;
	env.GAJAEWAY_WORKTREE = input.worktree;
	env.GAJAEWAY_OP_REF = input.opRef;
	return env;
}

/**
 * SIGKILLs the command's process group and every process descending from it.
 * The descendant list is taken first: a child that called `setsid` leaves the
 * group but is still parented to the command until the group kill lands.
 * A descendant that both detaches and is reparented before this snapshot
 * escapes; closing that needs the containment scope in the PR discussion.
 */
async function terminate(child: { readonly pid: number }, listing: DescendantListOptions = {}): Promise<void> {
	const descendants = await allDescendants(child.pid, listing);
	// The command and its group die even when the tree is unknown; an unknown
	// tree is logged because a detached child may have survived.
	killGroup(child.pid);
	if (descendants === undefined) {
		console.error(`completion_check_descendants_unknown pid=${child.pid}`);
		return;
	}
	for (const pid of descendants) {
		try {
			process.kill(pid, "SIGKILL");
		} catch {
			/* Already gone. */
		}
	}
}

/**
 * Complete descendant list, or undefined when neither the process listing nor
 * a platform fallback can determine it.
 */
async function allDescendants(
	root: number,
	options: DescendantListOptions = {},
): Promise<readonly number[] | undefined> {
	const snapshot = await snapshotDescendants(root, options);
	if (snapshot.complete) return snapshot.pids;
	const deadline = Date.now() + (options.procTimeoutMs ?? PROC_LIST_TIMEOUT_MS);
	if (process.platform === "linux") return procDescendants(root, deadline, options.procRoot ?? "/proc");
	if (process.platform === "darwin") return darwinDescendants(root, deadline);
	return undefined;
}

interface DescendantSnapshot {
	readonly pids: readonly number[];
	/** False when the process table could not be read completely. */
	readonly complete: boolean;
}

/**
 * Reads the process tree asynchronously under a hard deadline so a contended
 * process table can never park the gateway's main event loop (#1047).
 */
async function snapshotDescendants(root: number, options: DescendantListOptions = {}): Promise<DescendantSnapshot> {
	const argv = options.argv ?? ["ps", "-A", "-o", "pid=,ppid="];
	const timeoutMs = options.timeoutMs ?? PS_LIST_TIMEOUT_MS;
	let child: ReturnType<typeof Bun.spawn>;
	try {
		child = Bun.spawn([...argv], {
			stdin: "ignore",
			stdout: "pipe",
			stderr: "ignore",
			detached: true,
		});
	} catch {
		return { pids: [], complete: false };
	}
	let timer: ReturnType<typeof setTimeout> | undefined;
	const expired = new Promise<"timeout">((resolve) => {
		timer = setTimeout(() => resolve("timeout"), timeoutMs);
	});
	const completed = Promise.all([
		child.exited,
		child.stdout && typeof child.stdout !== "number" ? new Response(child.stdout).text() : Promise.resolve(""),
	]).then(([exitCode, stdout]) => ({ exitCode, stdout }));
	let outcome: Awaited<typeof completed> | "timeout";
	try {
		outcome = await Promise.race([completed, expired]);
	} finally {
		clearTimeout(timer);
	}
	if (outcome === "timeout") {
		killGroup(child.pid);
		await child.exited;
		completed.catch(() => undefined);
		return { pids: [], complete: false };
	}
	if (outcome.exitCode !== 0) return { pids: [], complete: false };
	const children = new Map<number, number[]>();
	for (const line of outcome.stdout.split("\n")) {
		const [pidText, ppidText] = line.trim().split(/\s+/);
		const pid = Number(pidText);
		const ppid = Number(ppidText);
		if (!Number.isInteger(pid) || !Number.isInteger(ppid)) continue;
		const siblings = children.get(ppid);
		if (siblings) siblings.push(pid);
		else children.set(ppid, [pid]);
	}
	const found: number[] = [];
	const queue = [root];
	for (let next = queue.shift(); next !== undefined; next = queue.shift()) {
		for (const pid of children.get(next) ?? []) {
			if (found.includes(pid)) continue;
			found.push(pid);
			queue.push(pid);
		}
	}
	return { pids: found, complete: true };
}

/**
 * Linux procfs fallback for an incomplete process listing. Reading each
 * process's direct children avoids scanning the whole uncontended process
 * table. At the deadline the descendants found so far are returned.
 */
async function procDescendants(root: number, deadline: number, procRoot: string): Promise<number[]> {
	const seen = new Set<number>([root]);
	const queue = [root];
	const found: number[] = [];
	for (let next = queue.shift(); next !== undefined && Date.now() < deadline; next = queue.shift()) {
		for (const pid of await procChildrenOf(next, deadline, procRoot)) {
			if (seen.has(pid)) continue;
			seen.add(pid);
			found.push(pid);
			queue.push(pid);
		}
	}
	return found;
}

/** Runs one filesystem read, abandoning it at `deadline` so one slow read cannot exceed the walk. */
async function readBeforeDeadline<T>(operation: Promise<T>, deadline: number): Promise<DeadlineRead<T>> {
	const remaining = deadline - Date.now();
	if (remaining <= 0) return { kind: "timeout" };
	let timer: ReturnType<typeof setTimeout> | undefined;
	const expired = new Promise<DeadlineRead<T>>((resolve) => {
		timer = setTimeout(() => resolve({ kind: "timeout" }), remaining);
	});
	try {
		return await Promise.race([
			operation.then(
				(value): DeadlineRead<T> => ({ kind: "value", value }),
				(): DeadlineRead<T> => ({ kind: "failed" }),
			),
			expired,
		]);
	} finally {
		clearTimeout(timer);
	}
}

type DeadlineRead<T> =
	| { readonly kind: "value"; readonly value: T }
	| { readonly kind: "failed" }
	| { readonly kind: "timeout" };

async function procChildrenOf(pid: number, deadline: number, procRoot: string): Promise<readonly number[]> {
	const tasks = await readBeforeDeadline(readdir(`${procRoot}/${pid}/task`), deadline);
	if (tasks.kind !== "value") return [];
	const children = new Set<number>();
	for (const tid of [...tasks.value].sort()) {
		if (Date.now() >= deadline) break;
		const read = await readBeforeDeadline(readFile(`${procRoot}/${pid}/task/${tid}/children`, "utf8"), deadline);
		if (read.kind === "timeout") break;
		if (read.kind === "failed") {
			/* The task exited mid-scan; sibling threads may still list children. */
			continue;
		}
		for (const token of read.value.trim().split(/\s+/)) {
			if (!token) continue;
			const child = Number(token);
			if (Number.isSafeInteger(child) && child > 0) children.add(child);
		}
	}
	return [...children];
}

/** Darwin fallback: libproc direct children, returning undefined when it cannot answer. */
function darwinDescendants(root: number, deadline: number): readonly number[] | undefined {
	const seen = new Set<number>([root]);
	const queue = [root];
	const found: number[] = [];
	for (let next = queue.shift(); next !== undefined && Date.now() < deadline; next = queue.shift()) {
		const children = listDarwinChildPids(next);
		if (children === undefined) return undefined;
		for (const pid of children) {
			if (seen.has(pid)) continue;
			seen.add(pid);
			found.push(pid);
			queue.push(pid);
		}
	}
	return found;
}

export async function descendantsOf(root: number, options: DescendantListOptions = {}): Promise<number[]> {
	const descendants = await allDescendants(root, options);
	if (descendants === undefined) throw new Error("cannot determine descendant processes");
	return [...descendants];
}

function errorMessage(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}

/** Keeps the first `limit` bytes and drains the rest, so a chatty command can neither block nor grow memory. */
async function readBounded(
	stream: ReadableStream<Uint8Array>,
	limit: number,
): Promise<{ readonly text: string; readonly overflow: boolean }> {
	const chunks: Uint8Array[] = [];
	let size = 0;
	let overflow = false;
	const reader = stream.getReader();
	for (;;) {
		const { done, value } = await reader.read();
		if (done) break;
		const room = limit - size;
		if (value.byteLength > room) overflow = true;
		if (room <= 0) continue;
		const kept = value.byteLength > room ? value.subarray(0, room) : value;
		chunks.push(kept);
		size += kept.byteLength;
	}
	return { text: Buffer.concat(chunks).toString("utf8"), overflow };
}
