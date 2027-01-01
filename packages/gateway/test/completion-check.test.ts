import { afterEach, expect, test } from "bun:test";
import { existsSync } from "node:fs";
import { chmod, mkdir, mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
	type CompletionCheckInput,
	commandCompletionCheck,
	descendantSnapshot,
	descendantsOf,
} from "../src/orchestrator/completion-check";
import { hookPid, pidAlive, untilGone } from "./fixtures/git-hang";

const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

async function scratch(): Promise<string> {
	const directory = await realpath(await mkdtemp(join(tmpdir(), "gajaeway-completion-check-")));
	cleanups.push(() => rm(directory, { recursive: true, force: true }));
	return directory;
}
/** Writes an executable /bin/sh check into `directory` and returns its path. */
async function script(directory: string, body: string): Promise<string> {
	const path = join(directory, "check.sh");
	await writeFile(path, `#!/bin/sh\n${body}\n`);
	await chmod(path, 0o755);
	return path;
}
/** Shell that publishes a pid atomically, so a reader never sees an empty file. */
function recordPid(pid: string, file: string): string {
	return `echo ${pid} > ${JSON.stringify(`${file}.tmp`)} && mv ${JSON.stringify(`${file}.tmp`)} ${JSON.stringify(file)}`;
}
/** Unblocks an abandoned FIFO reader when the scratch directory is removed. */
function unblockFifo(path: string): void {
	cleanups.push(async () => {
		const writer = Bun.spawn(["sh", "-c", 'exec 3>"$1"', "sh", path], {
			stdout: "ignore",
			stderr: "ignore",
		});
		await Promise.race([writer.exited, new Promise((resolve) => setTimeout(resolve, 500))]);
		writer.kill();
	});
}
function lane(worktree: string, signal?: AbortSignal): CompletionCheckInput {
	return {
		name: "a",
		laneKey: "work/task/a",
		sessionId: "11111111-1111-4111-8111-111111111111",
		worktree,
		opRef: "work-a-1",
		...(signal ? { signal } : {}),
	};
}

/** A sleep in its own session; macOS has no setsid binary, so detach through perl. */
function detachedSleep(): string | undefined {
	const setsid = Bun.which("setsid");
	if (setsid) return `${setsid} sleep 30`;
	if (Bun.which("perl")) return `perl -MPOSIX -e 'POSIX::setsid(); exec "sleep", "30"'`;
	return undefined;
}

test("completion check maps exit 0 to passed", async () => {
	const directory = await scratch();
	const check = commandCompletionCheck([await script(directory, "echo ignored; exit 0")], 5_000);
	expect(await check.check(lane(directory))).toEqual({ kind: "passed" });
});

test("completion check maps exit 1 to failed with the command's stdout", async () => {
	const directory = await scratch();
	const check = commandCompletionCheck(
		[await script(directory, 'echo "$1: tests not run"; echo noise >&2; exit 1'), "C2"],
		5_000,
	);
	expect(await check.check(lane(directory))).toEqual({
		kind: "failed",
		output: "C2: tests not run\n",
		overflow: false,
	});
});

test("completion check keeps a bounded prefix of an oversized output and flags it", async () => {
	const directory = await scratch();
	// 200 000 bytes of stdout, well past the 64 KiB bound; the exit code still decides the outcome.
	const body = "i=0; while [ $i -lt 2000 ]; do printf '%0100d' 0; i=$((i+1)); done; exit 1";
	const outcome = await commandCompletionCheck([await script(directory, body)], 10_000).check(lane(directory));
	if (outcome.kind !== "failed") throw new Error(`unexpected outcome ${outcome.kind}`);
	expect(outcome.overflow).toBe(true);
	expect(Buffer.byteLength(outcome.output)).toBe(65_536);
});

test("completion check maps exit 3 to waiting", async () => {
	const directory = await scratch();
	const check = commandCompletionCheck([await script(directory, "exit 3")], 5_000);
	expect(await check.check(lane(directory))).toEqual({ kind: "waiting" });
});

test("completion check reports any other exit as abnormal with its code and stderr", async () => {
	const directory = await scratch();
	const check = commandCompletionCheck([await script(directory, "echo usage error >&2; exit 2")], 5_000);
	expect(await check.check(lane(directory))).toEqual({
		kind: "unavailable",
		cause: "abnormal_exit",
		exitCode: 2,
		detail: "usage error\n",
	});
});

test("completion check kills a hung command and its helper at the deadline", async () => {
	const directory = await scratch();
	const pidFile = join(directory, "helper.pid");
	// The helper inherits the pipes: only a process-group kill ends it with the command.
	// The deadline is generous enough that a loaded machine still writes the pid first.
	const body = `sleep 30 &\n${recordPid("$!", pidFile)}\nwait`;
	const pending = commandCompletionCheck([await script(directory, body)], 3_000).check(lane(directory));
	const helper = await hookPid(pidFile);
	expect(await pending).toEqual({ kind: "unavailable", cause: "timeout" });
	expect(await untilGone(helper)).toBe(true);
});

test("completion check treats a missing executable as a spawn failure", async () => {
	const directory = await scratch();
	const outcome = await commandCompletionCheck([join(directory, "absent")], 5_000).check(lane(directory));
	expect(outcome).toMatchObject({ kind: "unavailable", cause: "spawn_failed" });
});

test("completion check treats a missing worktree as a spawn failure", async () => {
	const directory = await scratch();
	const check = commandCompletionCheck([await script(directory, "exit 0")], 5_000);
	const outcome = await check.check(lane(join(directory, "gone")));
	expect(outcome).toMatchObject({ kind: "unavailable", cause: "spawn_failed" });
});

test("completion check runs in the lane worktree with the lane's identity in its environment", async () => {
	const directory = await scratch();
	const worktree = join(directory, "worktree");
	await Bun.write(join(worktree, ".keep"), "");
	const body =
		'printf \'%s\\n\' "$PWD" "$GAJAEWAY_LANE_KEY" "$GAJAEWAY_LANE_NAME" "$GAJAEWAY_SESSION_ID" "$GAJAEWAY_WORKTREE" "$GAJAEWAY_OP_REF"; exit 1';
	const outcome = await commandCompletionCheck([await script(directory, body)], 5_000).check(lane(worktree));
	if (outcome.kind !== "failed") throw new Error(`unexpected outcome ${outcome.kind}`);
	expect(outcome.output.trimEnd().split("\n")).toEqual([
		worktree,
		"work/task/a",
		"a",
		"11111111-1111-4111-8111-111111111111",
		worktree,
		"work-a-1",
	]);
});

test("completion check never starts the command for an already aborted signal", async () => {
	const directory = await scratch();
	const ran = join(directory, "ran");
	const check = commandCompletionCheck([await script(directory, `touch ${JSON.stringify(ran)}`)], 5_000);
	expect(await check.check(lane(directory, AbortSignal.abort()))).toEqual({ kind: "unavailable", cause: "aborted" });
	expect(existsSync(ran)).toBe(false);
});

test("completion check inherits only its allowlisted environment, never gateway secrets", async () => {
	const directory = await scratch();
	const body = [
		'if [ -n "$GAJAEWAY_TEST_SECRET" ]; then echo leaked; fi',
		"printf 'path=%s\\n' \"${PATH:+set}\"",
		"exit 1",
	].join("\n");
	process.env.GAJAEWAY_TEST_SECRET = "must-not-reach-the-check";
	try {
		const outcome = await commandCompletionCheck([await script(directory, body)], 5_000).check(lane(directory));
		if (outcome.kind !== "failed") throw new Error(`unexpected outcome ${outcome.kind}`);
		expect(outcome.output).not.toContain("leaked");
		expect(outcome.output).toContain("path=set");
	} finally {
		delete process.env.GAJAEWAY_TEST_SECRET;
	}
});

test("completion check kills a descendant that left the command's process group", async () => {
	const detached = detachedSleep();
	if (!detached) return;
	const directory = await scratch();
	const pidFile = join(directory, "escaped.pid");
	const body = `${detached} &\n${recordPid("$!", pidFile)}\nwait`;
	const pending = commandCompletionCheck([await script(directory, body)], 3_000).check(lane(directory));
	const escaped = await hookPid(pidFile);
	expect(await pending).toEqual({ kind: "unavailable", cause: "timeout" });
	expect(await untilGone(escaped)).toBe(true);
});

test("completion check kills a detached descendant even when the process listing times out", async () => {
	const detached = detachedSleep();
	if (!detached) return;
	const directory = await scratch();
	const listingDirectory = await scratch();
	const hungPidFile = join(listingDirectory, "hung-ps.pid");
	const hungPs = await script(listingDirectory, `${recordPid("$$", hungPidFile)}\nsleep 30`);
	const pidFile = join(directory, "escaped.pid");
	const body = `${detached} &\n${recordPid("$!", pidFile)}\nwait`;
	const pending = commandCompletionCheck([await script(directory, body)], 3_000, {
		processListing: { argv: [hungPs], timeoutMs: 150 },
	}).check(lane(directory));
	const escaped = await hookPid(pidFile);
	expect(await pending).toEqual({ kind: "unavailable", cause: "timeout" });
	expect(await untilGone(escaped)).toBe(true);
});

test("completion check keeps cleanup but reports an incomplete descendant snapshot during termination", async () => {
	if (process.platform !== "linux") return;
	const detached = detachedSleep();
	if (!detached) return;
	const directory = await scratch();
	const listingDirectory = await scratch();
	const procRoot = join(directory, "proc");
	const failedPs = await script(listingDirectory, "exit 1");
	const pidFile = join(directory, "check.pid");
	const escapedFile = join(directory, "escaped.pid");
	const body = `${detached} &\n${recordPid("$!", escapedFile)}\n${recordPid("$$", pidFile)}\nsleep 30`;
	const abort = new AbortController();
	const pending = commandCompletionCheck([await script(directory, body)], 60_000, {
		processListing: { argv: [failedPs], timeoutMs: 1_000, procRoot, procTimeoutMs: 200 },
	}).check(lane(directory, abort.signal));
	const checkPid = await hookPid(pidFile);
	const escaped = await hookPid(escapedFile);
	cleanups.push(async () => {
		for (const pid of [escaped, checkPid]) {
			try {
				process.kill(pid, "SIGKILL");
			} catch {
				/* Already gone. */
			}
		}
	});
	// A proc tree whose only incomplete read is the unreadable sibling task
	// entry; the detached descendant's own task tree is readable.
	const taskRoot = join(procRoot, String(checkPid), "task");
	await mkdir(join(taskRoot, "1"), { recursive: true });
	await writeFile(join(taskRoot, "1", "children"), `${escaped}\n`);
	await mkdir(join(taskRoot, "2", "children"), { recursive: true });
	const escapedTaskRoot = join(procRoot, String(escaped), "task", "1");
	await mkdir(escapedTaskRoot, { recursive: true });
	await writeFile(join(escapedTaskRoot, "children"), "");
	const errors: string[] = [];
	const originalError = console.error;
	console.error = (...values: unknown[]) => void errors.push(values.map(String).join(" "));
	let outcome: Awaited<typeof pending>;
	try {
		abort.abort();
		outcome = await pending;
	} finally {
		console.error = originalError;
	}
	expect(outcome).toEqual({
		kind: "unavailable",
		cause: "aborted",
		detail: "descendant containment incomplete found=1",
		containment: "incomplete",
	});
	expect(await untilGone(escaped)).toBe(true);
	expect(errors.some((line) => line.includes("completion_check_descendants_incomplete"))).toBe(true);
});

test("completion check reconciles an incomplete first scan within the termination budget", async () => {
	if (process.platform !== "linux") return;
	const detached = detachedSleep();
	if (!detached) return;
	const directory = await scratch();
	const listingDirectory = await scratch();
	const procRoot = join(directory, "proc");
	const pidFile = join(directory, "check.pid");
	const escapedFile = join(directory, "escaped.pid");
	const countFile = join(listingDirectory, "ps-count");
	const ps = await script(
		listingDirectory,
		[
			`n=$(cat ${JSON.stringify(countFile)} 2>/dev/null || echo 0)`,
			"n=$((n+1))",
			`echo "$n" > ${JSON.stringify(countFile)}`,
			'if [ "$n" -eq 1 ]; then exit 1; fi',
			`check=$(cat ${JSON.stringify(pidFile)})`,
			`escaped=$(cat ${JSON.stringify(escapedFile)})`,
			'printf "%s 1\\n%s %s\\n" "$check" "$escaped" "$check"',
		].join("\n"),
	);
	const body = `${detached} &\n${recordPid("$!", escapedFile)}\n${recordPid("$$", pidFile)}\nsleep 30`;
	const abort = new AbortController();
	const pending = commandCompletionCheck([await script(directory, body)], 60_000, {
		processListing: { argv: [ps], timeoutMs: 1_000, procRoot, procTimeoutMs: 200 },
	}).check(lane(directory, abort.signal));
	const checkPid = await hookPid(pidFile);
	const escaped = await hookPid(escapedFile);
	cleanups.push(async () => {
		for (const pid of [escaped, checkPid]) {
			try {
				process.kill(pid, "SIGKILL");
			} catch {
				/* Already gone. */
			}
		}
	});
	const errors: string[] = [];
	const originalError = console.error;
	console.error = (...values: unknown[]) => void errors.push(values.map(String).join(" "));
	let outcome: Awaited<typeof pending>;
	try {
		abort.abort();
		outcome = await pending;
	} finally {
		console.error = originalError;
	}
	expect(outcome).toEqual({
		kind: "unavailable",
		cause: "aborted",
		detail: "descendant containment incomplete found=1",
		containment: "incomplete",
	});
	expect(await untilGone(escaped)).toBe(true);
	expect(await Bun.file(countFile).text()).toBe("2\n");
	expect(errors.some((line) => line.includes("completion_check_descendants_incomplete"))).toBe(true);
});

test("completion check uses the reconciliation snapshot when both scans are incomplete", async () => {
	if (process.platform !== "linux") return;
	const detached = detachedSleep();
	if (!detached) return;
	const directory = await scratch();
	const listingDirectory = await scratch();
	const procRoot = join(directory, "proc");
	const pidFile = join(directory, "check.pid");
	const escapedFile = join(directory, "escaped.pid");
	const countFile = join(listingDirectory, "ps-count");
	const ps = await script(
		listingDirectory,
		[
			`n=$(cat ${JSON.stringify(countFile)} 2>/dev/null || echo 0)`,
			"n=$((n+1))",
			`echo "$n" > ${JSON.stringify(countFile)}`,
			'if [ "$n" -eq 1 ]; then exit 1; fi',
			`check=$(cat ${JSON.stringify(pidFile)})`,
			`escaped=$(cat ${JSON.stringify(escapedFile)})`,
			`mkdir -p ${procRoot}/"$check"/task/1`,
			`echo "$escaped" > ${procRoot}/"$check"/task/1/children`,
			"exit 1",
		].join("\n"),
	);
	const body = `${detached} &\n${recordPid("$!", escapedFile)}\n${recordPid("$$", pidFile)}\nsleep 30`;
	const abort = new AbortController();
	const pending = commandCompletionCheck([await script(directory, body)], 60_000, {
		processListing: { argv: [ps], timeoutMs: 1_000, procRoot, procTimeoutMs: 200 },
	}).check(lane(directory, abort.signal));
	const checkPid = await hookPid(pidFile);
	const escaped = await hookPid(escapedFile);
	cleanups.push(async () => {
		for (const pid of [escaped, checkPid]) {
			try {
				process.kill(pid, "SIGKILL");
			} catch {
				/* Already gone. */
			}
		}
	});
	const taskRoot = join(procRoot, String(checkPid), "task");
	await mkdir(join(taskRoot, "1"), { recursive: true });
	await writeFile(join(taskRoot, "1", "children"), "");
	await mkdir(join(taskRoot, "2"), { recursive: true });
	const blocked = join(taskRoot, "2", "children");
	expect(Bun.spawnSync(["mkfifo", blocked]).exitCode).toBe(0);
	unblockFifo(blocked);
	const errors: string[] = [];
	const originalError = console.error;
	console.error = (...values: unknown[]) => void errors.push(values.map(String).join(" "));
	let outcome: Awaited<typeof pending>;
	try {
		abort.abort();
		outcome = await pending;
	} finally {
		console.error = originalError;
	}
	expect(outcome).toEqual({
		kind: "unavailable",
		cause: "aborted",
		detail: "descendant containment incomplete found=1",
		containment: "incomplete",
	});
	expect(await untilGone(escaped)).toBe(true);
	expect(await Bun.file(countFile).text()).toBe("2\n");
	expect(errors.some((line) => line.includes("completion_check_descendants_incomplete"))).toBe(true);
});

test("completion check still kills a descendant only the first incomplete scan found", async () => {
	if (process.platform !== "linux") return;
	const detached = detachedSleep();
	if (!detached) return;
	const directory = await scratch();
	const listingDirectory = await scratch();
	const procRoot = join(directory, "proc");
	const pidFile = join(directory, "check.pid");
	const escapedFile = join(directory, "escaped.pid");
	const countFile = join(listingDirectory, "ps-count");
	const ps = await script(
		listingDirectory,
		[
			`n=$(cat ${JSON.stringify(countFile)} 2>/dev/null || echo 0)`,
			"n=$((n+1))",
			`echo "$n" > ${JSON.stringify(countFile)}`,
			'if [ "$n" -eq 1 ]; then exit 1; fi',
			`check=$(cat ${JSON.stringify(pidFile)})`,
			`rm -r ${procRoot}/"$check"/task/1`,
			"exit 1",
		].join("\n"),
	);
	const body = `${detached} &\n${recordPid("$!", escapedFile)}\n${recordPid("$$", pidFile)}\nsleep 30`;
	const abort = new AbortController();
	const pending = commandCompletionCheck([await script(directory, body)], 60_000, {
		processListing: { argv: [ps], timeoutMs: 1_000, procRoot, procTimeoutMs: 200 },
	}).check(lane(directory, abort.signal));
	const checkPid = await hookPid(pidFile);
	const escaped = await hookPid(escapedFile);
	cleanups.push(async () => {
		for (const pid of [escaped, checkPid]) {
			try {
				process.kill(pid, "SIGKILL");
			} catch {
				/* Already gone. */
			}
		}
	});
	const taskRoot = join(procRoot, String(checkPid), "task");
	await mkdir(join(taskRoot, "1"), { recursive: true });
	await writeFile(join(taskRoot, "1", "children"), `${escaped}\n`);
	await mkdir(join(taskRoot, "2", "children"), { recursive: true });
	const errors: string[] = [];
	const originalError = console.error;
	console.error = (...values: unknown[]) => void errors.push(values.map(String).join(" "));
	let outcome: Awaited<typeof pending>;
	try {
		abort.abort();
		outcome = await pending;
	} finally {
		console.error = originalError;
	}
	expect(outcome).toEqual({
		kind: "unavailable",
		cause: "aborted",
		detail: "descendant containment incomplete found=1",
		containment: "incomplete",
	});
	expect(await untilGone(escaped)).toBe(true);
	expect(await Bun.file(countFile).text()).toBe("2\n");
	expect(errors.some((line) => line.includes("completion_check_descendants_incomplete"))).toBe(true);
});

test("completion check still kills a known descendant that a complete second scan omits", async () => {
	if (process.platform !== "linux") return;
	const detached = detachedSleep();
	if (!detached) return;
	const directory = await scratch();
	const listingDirectory = await scratch();
	const procRoot = join(directory, "proc");
	const pidFile = join(directory, "check.pid");
	const escapedFile = join(directory, "escaped.pid");
	const countFile = join(listingDirectory, "ps-count");
	// The second listing is complete but no longer shows the descendant under the
	// command, as when its intermediate parent exited between the scans.
	const ps = await script(
		listingDirectory,
		[
			`n=$(cat ${JSON.stringify(countFile)} 2>/dev/null || echo 0)`,
			"n=$((n+1))",
			`echo "$n" > ${JSON.stringify(countFile)}`,
			'if [ "$n" -eq 1 ]; then exit 1; fi',
			`printf '%s 1\\n%s 1\\n' "$(cat ${JSON.stringify(pidFile)})" "$(cat ${JSON.stringify(escapedFile)})"`,
		].join("\n"),
	);
	const body = `${detached} &\n${recordPid("$!", escapedFile)}\n${recordPid("$$", pidFile)}\nsleep 30`;
	const abort = new AbortController();
	const pending = commandCompletionCheck([await script(directory, body)], 60_000, {
		processListing: { argv: [ps], timeoutMs: 1_000, procRoot, procTimeoutMs: 200 },
	}).check(lane(directory, abort.signal));
	const checkPid = await hookPid(pidFile);
	const escaped = await hookPid(escapedFile);
	cleanups.push(async () => {
		for (const pid of [escaped, checkPid]) {
			try {
				process.kill(pid, "SIGKILL");
			} catch {
				/* Already gone. */
			}
		}
	});
	const taskRoot = join(procRoot, String(checkPid), "task");
	await mkdir(join(taskRoot, "1"), { recursive: true });
	await writeFile(join(taskRoot, "1", "children"), `${escaped}\n`);
	await mkdir(join(taskRoot, "2", "children"), { recursive: true });
	const originalError = console.error;
	console.error = () => {};
	let outcome: Awaited<typeof pending>;
	try {
		abort.abort();
		outcome = await pending;
	} finally {
		console.error = originalError;
	}
	expect(await Bun.file(countFile).text()).toBe("2\n");
	expect(outcome).toMatchObject({ containment: "incomplete" });
	expect(await untilGone(escaped)).toBe(true);
});

test("completion check bounds termination to one shared deadline when the first scan exhausts it", async () => {
	if (process.platform !== "linux") return;
	const directory = await scratch();
	const listingDirectory = await scratch();
	const procRoot = join(directory, "proc");
	const pidFile = join(directory, "check.pid");
	const countFile = join(listingDirectory, "ps-count");
	const hungPs = await script(
		listingDirectory,
		[
			`n=$(cat ${JSON.stringify(countFile)} 2>/dev/null || echo 0)`,
			"n=$((n+1))",
			`echo "$n" > ${JSON.stringify(countFile)}`,
			"sleep 30",
		].join("\n"),
	);
	const body = `${recordPid("$$", pidFile)}\nsleep 30`;
	const abort = new AbortController();
	const pending = commandCompletionCheck([await script(directory, body)], 60_000, {
		processListing: { argv: [hungPs], timeoutMs: 150, procRoot, procTimeoutMs: 150 },
	}).check(lane(directory, abort.signal));
	const checkPid = await hookPid(pidFile);
	cleanups.push(async () => {
		try {
			process.kill(checkPid, "SIGKILL");
		} catch {
			/* Already gone. */
		}
	});
	const taskRoot = join(procRoot, String(checkPid), "task");
	await mkdir(join(taskRoot, "1"), { recursive: true });
	await writeFile(join(taskRoot, "1", "children"), "");
	await mkdir(join(taskRoot, "2"), { recursive: true });
	const blocked = join(taskRoot, "2", "children");
	expect(Bun.spawnSync(["mkfifo", blocked]).exitCode).toBe(0);
	unblockFifo(blocked);
	const errors: string[] = [];
	const originalError = console.error;
	console.error = (...values: unknown[]) => void errors.push(values.map(String).join(" "));
	const startedAt = Date.now();
	let outcome: Awaited<typeof pending>;
	try {
		abort.abort();
		outcome = await pending;
	} finally {
		console.error = originalError;
	}
	expect(Date.now() - startedAt).toBeLessThan(800);
	expect(await Bun.file(countFile).text()).toBe("1\n");
	expect(outcome).toEqual({
		kind: "unavailable",
		cause: "aborted",
		detail: "descendant containment incomplete found=0",
		containment: "incomplete",
	});
	expect(errors.some((line) => line.includes("completion_check_descendants_incomplete"))).toBe(true);
});

test("completion check caps a reconciliation retry at the shared termination deadline", async () => {
	if (process.platform !== "linux") return;
	const directory = await scratch();
	const listingDirectory = await scratch();
	const procRoot = join(directory, "proc");
	const pidFile = join(directory, "check.pid");
	const countFile = join(listingDirectory, "ps-count");
	const ps = await script(
		listingDirectory,
		[
			`n=$(cat ${JSON.stringify(countFile)} 2>/dev/null || echo 0)`,
			"n=$((n+1))",
			`echo "$n" > ${JSON.stringify(countFile)}`,
			'if [ "$n" -eq 1 ]; then exit 1; fi',
			"sleep 30",
		].join("\n"),
	);
	const body = `${recordPid("$$", pidFile)}\nsleep 30`;
	const abort = new AbortController();
	const pending = commandCompletionCheck([await script(directory, body)], 60_000, {
		processListing: { argv: [ps], timeoutMs: 150, procRoot, procTimeoutMs: 300 },
	}).check(lane(directory, abort.signal));
	const checkPid = await hookPid(pidFile);
	cleanups.push(async () => {
		try {
			process.kill(checkPid, "SIGKILL");
		} catch {
			/* Already gone. */
		}
	});
	const taskRoot = join(procRoot, String(checkPid), "task");
	await mkdir(join(taskRoot, "1"), { recursive: true });
	await writeFile(join(taskRoot, "1", "children"), "");
	await mkdir(join(taskRoot, "2"), { recursive: true });
	const blocked = join(taskRoot, "2", "children");
	expect(Bun.spawnSync(["mkfifo", blocked]).exitCode).toBe(0);
	unblockFifo(blocked);
	const errors: string[] = [];
	const originalError = console.error;
	console.error = (...values: unknown[]) => void errors.push(values.map(String).join(" "));
	const startedAt = Date.now();
	let outcome: Awaited<typeof pending>;
	try {
		abort.abort();
		outcome = await pending;
	} finally {
		console.error = originalError;
	}
	expect(Date.now() - startedAt).toBeLessThan(650);
	expect(await Bun.file(countFile).text()).toBe("2\n");
	expect(outcome).toEqual({
		kind: "unavailable",
		cause: "aborted",
		detail: "descendant containment incomplete found=0",
		containment: "incomplete",
	});
	expect(errors.some((line) => line.includes("completion_check_descendants_incomplete"))).toBe(true);
});

test("completion check reports incomplete containment when a listing omits the root during termination", async () => {
	if (process.platform !== "linux") return;
	const directory = await scratch();
	const listingDirectory = await scratch();
	const procRoot = join(directory, "proc");
	const ps = await script(listingDirectory, "printf '200 1\\n'");
	const pidFile = join(directory, "check.pid");
	const body = `${recordPid("$$", pidFile)}\nsleep 30`;
	const abort = new AbortController();
	const pending = commandCompletionCheck([await script(directory, body)], 60_000, {
		processListing: { argv: [ps], timeoutMs: 1_000, procRoot, procTimeoutMs: 200 },
	}).check(lane(directory, abort.signal));
	const checkPid = await hookPid(pidFile);
	cleanups.push(async () => {
		try {
			process.kill(checkPid, "SIGKILL");
		} catch {
			/* Already gone. */
		}
	});
	const errors: string[] = [];
	const originalError = console.error;
	console.error = (...values: unknown[]) => void errors.push(values.map(String).join(" "));
	let outcome: Awaited<typeof pending>;
	try {
		abort.abort();
		outcome = await pending;
	} finally {
		console.error = originalError;
	}
	expect(outcome).toEqual({
		kind: "unavailable",
		cause: "aborted",
		detail: "descendant containment incomplete found=0",
		containment: "incomplete",
	});
	expect(await untilGone(checkPid)).toBe(true);
	expect(errors.some((line) => line.includes("completion_check_descendants_incomplete"))).toBe(true);
});

test("a process listing without its root is not a complete descendant snapshot", async () => {
	const directory = await scratch();
	const ps = await script(directory, "printf '200 1\\n'");
	const snapshot = await descendantSnapshot(100, { argv: [ps], timeoutMs: 1_000, procTimeoutMs: 0 });
	expect(snapshot).toEqual({ pids: [], complete: false });
});

test("completion check kills a running command when its signal aborts", async () => {
	const directory = await scratch();
	const pidFile = join(directory, "check.pid");
	const abort = new AbortController();
	const body = `${recordPid("$$", pidFile)}\nsleep 30`;
	const pending = commandCompletionCheck([await script(directory, body)], 60_000).check(lane(directory, abort.signal));
	const pid = await hookPid(pidFile);
	expect(pidAlive(pid)).toBe(true);
	abort.abort();
	expect(await pending).toEqual({ kind: "unavailable", cause: "aborted" });
	expect(await untilGone(pid)).toBe(true);
});

test("procfs fallback bounds a thread read at its deadline and keeps partial descendants", async () => {
	if (process.platform !== "linux") return;
	const directory = await scratch();
	const procRoot = join(directory, "proc");
	const taskRoot = join(procRoot, "100", "task");
	await mkdir(join(taskRoot, "1"), { recursive: true });
	await writeFile(join(taskRoot, "1", "children"), "101\n");
	await mkdir(join(taskRoot, "2"), { recursive: true });
	const blocked = join(taskRoot, "2", "children");
	expect(Bun.spawnSync(["mkfifo", blocked]).exitCode).toBe(0);
	cleanups.push(async () => {
		// Pair with any abandoned FIFO read so its threadpool open can finish.
		const writer = Bun.spawn(["sh", "-c", 'exec 3>"$1"', "sh", blocked], {
			stdout: "ignore",
			stderr: "ignore",
		});
		await Promise.race([writer.exited, new Promise((resolve) => setTimeout(resolve, 500))]);
		writer.kill();
	});
	const failedPs = await script(directory, "exit 1");
	const startedAt = Date.now();
	const snapshot = await descendantSnapshot(100, {
		argv: [failedPs],
		timeoutMs: 1_000,
		procRoot,
		procTimeoutMs: 100,
	});
	expect(snapshot).toEqual({ pids: [101], complete: false });
	expect(Date.now() - startedAt).toBeLessThan(1_000);
});

test("descendantsOf runs asynchronously without blocking timers and bounds a hung listing (#1047)", async () => {
	const directory = await scratch();
	const slowPs = await script(directory, "sleep 0.12\nprintf '100 1\\n101 100\\n102 101\\n200 1\\n'");
	let ticks = 0;
	const ticker = setInterval(() => {
		ticks++;
	}, 15);
	try {
		const found = await descendantsOf(100, { argv: [slowPs], timeoutMs: 5_000 });
		expect(found).toEqual([101, 102]);
		expect(ticks).toBeGreaterThanOrEqual(2);
	} finally {
		clearInterval(ticker);
	}

	const hungPidFile = join(directory, "hung-ps.pid");
	const hungPs = await script(directory, `${recordPid("$$", hungPidFile)}\nsleep 30`);
	const startedAt = Date.now();
	const timedOut = await descendantsOf(100, { argv: [hungPs], timeoutMs: 150 });
	expect(timedOut).toEqual([]);
	expect(Date.now() - startedAt).toBeLessThan(3_000);
	if (existsSync(hungPidFile)) {
		const pid = await hookPid(hungPidFile);
		expect(await untilGone(pid)).toBe(true);
	}
});
