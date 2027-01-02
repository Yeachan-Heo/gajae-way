import { createHash } from "node:crypto";
import { readdir, readFile } from "node:fs/promises";
import { openProcessOwnershipHandle } from "@gajae-gateway/home";

/**
 * Every process a turn starts inherits this variable, so one that left the
 * process tree can still be found. Codex can drop variables whose name contains
 * TOKEN, KEY or SECRET from its shell commands, hence the plain name.
 */
export const TURN_MARK_ENV = "GAJAEWAY_CLI_TURN";

const TERM_GRACE_MS = 2_000;
const KILL_GRACE_MS = 1_000;
const POLL_MS = 50;

/** The value of the mark: derived from the producer token, which itself stays private to the CLI. */
export function turnMark(producerToken: string): string {
	return createHash("sha256").update(producerToken).digest("hex").slice(0, 32);
}

export interface ProcessRow {
	readonly pid: number;
	readonly parent: number;
	/** Start time. With the PID it names one process, also after the PID is reused. */
	readonly started: string;
	readonly marked: boolean;
}

export interface DescendantControl {
	/** Every running process, or undefined when the list cannot be read completely. */
	list(mark: string): Promise<readonly ProcessRow[] | undefined>;
	/** Signals the process only while it is still the one that started at `started`. */
	signal(pid: number, started: string, signal: "SIGTERM" | "SIGKILL"): Promise<void>;
}

/** What a stopped turn started besides its CLI process: its children, and whatever carries its mark. */
export class TurnDescendants {
	readonly #held = new Map<number, string>();
	#ending: Promise<boolean> | undefined;

	constructor(
		readonly control: DescendantControl,
		readonly mark: string,
		readonly now: () => number,
		readonly sleep: (ms: number) => Promise<void>,
	) {}

	/** Notes the children of a CLI process that is about to end, while they still point to it. */
	async hold(root: number): Promise<void> {
		const rows = await this.control.list(this.mark);
		if (rows) this.#collect(rows, root);
	}

	/** Ends them all. False when one is still running or the processes cannot be listed. */
	end(): Promise<boolean> {
		this.#ending ??= this.#end().finally(() => {
			this.#ending = undefined;
		});
		return this.#ending;
	}

	async #end(): Promise<boolean> {
		for (const [signal, graceMs] of [
			["SIGTERM", TERM_GRACE_MS],
			["SIGKILL", KILL_GRACE_MS],
		] as const) {
			const signalled = new Set<string>();
			const deadline = this.now() + graceMs;
			for (;;) {
				const rows = await this.control.list(this.mark);
				if (!rows) return false;
				this.#collect(rows);
				if (this.#held.size === 0) return true;
				for (const [pid, started] of this.#held) {
					const key = `${pid}:${started}`;
					if (signalled.has(key)) continue;
					signalled.add(key);
					await this.control.signal(pid, started, signal);
				}
				if (this.now() >= deadline) break;
				await this.sleep(POLL_MS);
			}
		}
		return false;
	}

	/** Forgets what has ended and adds what the rest, or `root`, has started since. */
	#collect(rows: readonly ProcessRow[], root?: number): void {
		const running = new Map(rows.map((row) => [row.pid, row]));
		for (const [pid, started] of this.#held) if (running.get(pid)?.started !== started) this.#held.delete(pid);
		for (const row of rows) if (row.marked && row.pid !== root) this.#add(row);
		const children = new Map<number, ProcessRow[]>();
		for (const row of rows) {
			const siblings = children.get(row.parent);
			if (siblings) siblings.push(row);
			else children.set(row.parent, [row]);
		}
		const queue = [...this.#held.keys(), ...(root === undefined ? [] : [root])];
		for (let parent = queue.pop(); parent !== undefined; parent = queue.pop())
			for (const row of children.get(parent) ?? []) if (this.#add(row)) queue.push(row.pid);
	}

	#add(row: ProcessRow): boolean {
		if (row.pid <= 1 || row.pid === process.pid || this.#held.has(row.pid)) return false;
		this.#held.set(row.pid, row.started);
		return true;
	}
}

interface StatRow {
	readonly parent: number;
	readonly started: string;
}

/** undefined: the process has ended. Throws when it cannot be told. */
async function linuxStat(pid: number): Promise<StatRow | undefined> {
	let text: string;
	try {
		text = await readFile(`/proc/${pid}/stat`, "utf8");
	} catch (error) {
		const code = (error as NodeJS.ErrnoException).code;
		if (code === "ENOENT" || code === "ESRCH") return undefined;
		throw error;
	}
	// The command in parentheses may itself hold spaces and parentheses.
	const fields = text.slice(text.lastIndexOf(")") + 2).split(" ");
	const started = fields[19];
	if (!started) throw new Error(`unexpected /proc/${pid}/stat`);
	return fields[0] === "Z" || fields[0] === "X" ? undefined : { parent: Number(fields[1]), started };
}

async function linuxMarked(pid: number, mark: string): Promise<boolean> {
	try {
		return (await readFile(`/proc/${pid}/environ`, "utf8")).split("\0").includes(`${TURN_MARK_ENV}=${mark}`);
	} catch {
		// Ended, or another user's process, which a turn cannot have started without changing user.
		return false;
	}
}

async function ps(args: readonly string[]): Promise<string | undefined> {
	const child = Bun.spawn(["ps", ...args], {
		stdin: "ignore",
		stdout: "pipe",
		stderr: "ignore",
		env: { ...process.env, LC_ALL: "C" },
		timeout: 5_000,
	});
	const [output, exitCode] = await Promise.all([new Response(child.stdout).text(), child.exited]);
	return exitCode === 0 ? output : undefined;
}

async function psRows(mark: string): Promise<readonly ProcessRow[] | undefined> {
	// -E adds the environment to the command. macOS leaves it out for its own binaries.
	const output = await ps(["-A", "-ww", "-E", "-o", "pid=,ppid=,stat=,lstart=,command="]);
	if (output === undefined) return undefined;
	const rows: ProcessRow[] = [];
	for (const line of output.split("\n")) {
		const match = line.match(/^\s*(\d+)\s+(\d+)\s+(\S+)\s+(\S+\s+\S+\s+\d+\s+[\d:]+\s+\d+)(.*)$/);
		if (!match || match[3]?.startsWith("Z")) continue;
		rows.push({
			pid: Number(match[1]),
			parent: Number(match[2]),
			started: match[4] ?? "",
			marked: ` ${match[5]} `.includes(` ${TURN_MARK_ENV}=${mark} `),
		});
	}
	return rows;
}

export const systemDescendantControl: DescendantControl = {
	async list(mark) {
		try {
			if (process.platform !== "linux") return await psRows(mark);
			const rows: ProcessRow[] = [];
			for (const name of await readdir("/proc")) {
				if (!/^\d+$/.test(name)) continue;
				const pid = Number(name);
				const stat = await linuxStat(pid);
				if (stat) rows.push({ pid, ...stat, marked: await linuxMarked(pid, mark) });
			}
			return rows;
		} catch {
			return undefined;
		}
	},
	async signal(pid, started, signal) {
		// Pinned before the check, so the signal cannot reach a process that reuses the PID.
		// macOS has no such handle; there the check is the last step before the signal.
		const handle = openProcessOwnershipHandle(pid);
		try {
			const current =
				process.platform === "linux"
					? (await linuxStat(pid))?.started
					: (await ps(["-o", "lstart=", "-p", String(pid)]))?.trim();
			if (current !== started) return;
			if (handle) handle.signal(signal);
			else process.kill(pid, signal);
		} catch {
			// It has ended, or it stays in the list and the caller reports it.
		} finally {
			handle?.close();
		}
	},
};
