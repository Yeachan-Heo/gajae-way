import { expect, spyOn, test } from "bun:test";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { CliRunner } from "@gajae-gateway/subsession";
import {
	BrokerSessionPort,
	type ProcessTableRow,
	parseRunningJobs,
	readProcessRows,
	WORK_LANE_SCOPE_ENV,
	workLaneScopeToken,
} from "../src/orchestrator/session-port";
import { TailRunner } from "../src/orchestrator/tail-runner";
import { Store } from "../src/store";
import { noRelay } from "./session-port.fake";

/**
 * The safety property of ending a retired session's host: the gateway may only
 * signal a pid that (a) the broker reports for THAT session and (b) `ps` shows
 * to be a `sdk session-host-internal`. A real child process stands in for the
 * host so the SIGTERM path is exercised for real, not mocked.
 */
async function harness(
	pidFor: (sessionId: string) => number | undefined,
	live = true,
	inspectErrorCode?: string,
	omitPid = false,
	sessionFields: Record<string, unknown> = {},
	inspectExitCode = 0,
	originKeyFor?: (sessionId: string) => string | undefined,
	processRows?: () => Promise<readonly ProcessTableRow[] | undefined>,
) {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-terminate-"));
	const database = await Store.open(join(home, "gateway.db"));
	const authority = { canonicalAgentDir: home, identity: `gjc:${home}` };
	database.transaction((tx) =>
		database.bindings.initializeAuthority(tx, authority, database.inspectBrokerAuthority().populated),
	);
	const run: CliRunner = async (args) => {
		if (args.includes("inspect")) {
			const sessionId = args[args.indexOf("inspect") + 1]!;
			const pid = pidFor(sessionId);
			if (inspectErrorCode)
				return {
					exitCode: 0,
					stdout: JSON.stringify({ ok: false, error: { code: inspectErrorCode, message: "inspect unavailable" } }),
					stderr: "",
				};
			if (pid === undefined && !omitPid)
				return {
					exitCode: 1,
					stdout: JSON.stringify({ ok: false, error: { code: "session_unavailable", message: "gone" } }),
					stderr: "",
				};
			return {
				exitCode: inspectExitCode,
				stdout: JSON.stringify({ ok: true, result: { session: { sessionId, live, pid, ...sessionFields } } }),
				stderr: "",
			};
		}
		throw new Error(`unexpected command ${args.join(" ")}`);
	};
	const repo = join(home, "workspace");
	const port = new BrokerSessionPort({
		database,
		authority,
		cli: run,
		tailRunner: new TailRunner({ stream: noRelay, repo }),
		sleep: async () => {},
		...(processRows === undefined ? {} : { processRows }),
	});
	// The port refuses any session it does not own (#assertOwned): register the
	// ids these tests will name, exactly as bind() would have.
	for (const sessionId of ["s-1", "s-2", "s-3", "s-4", "s-5", "s-6", "s-7", "s-8", "s-9", "s-10"]) {
		const owned = database.transaction((tx) =>
			database.bindings.recordOwnedBinding(tx, {
				authority,
				sessionId,
				originKey: originKeyFor?.(sessionId) ?? `loopback/loopback/${sessionId}`,
				epoch: 0,
				repo,
			}),
		);
		if (!owned) throw new Error(`could not register ownership of ${sessionId}`);
	}
	return {
		port,
		repo,
		home,
		authority,
		async close() {
			database.close();
			await rm(home, { recursive: true, force: true });
		},
	};
}

/**
 * A long-lived child whose argv looks like a gjc session host; it exits on
 * SIGTERM. A shell no-op loop carries the tag in its own argv, so
 * `ps -o command=` shows it (`sleep` rejects extra arguments and exits at once).
 */
function fakeHost(argvTag: string, ignoreTerm = false, delayedTerm = false) {
	const loop = delayedTerm
		? "trap 'sleep 2; exit 0' TERM; while :; do sleep 1; done"
		: ignoreTerm
			? "trap '' TERM; while :; do sleep 1; done"
			: "while :; do sleep 1; done";
	return Bun.spawn(["sh", "-c", loop, argvTag], { stdout: "ignore", stderr: "ignore" });
}

test("a live session host reported by the broker is SIGTERMed and exits", async () => {
	const child = fakeHost("sdk session-host-internal");
	const h = await harness(() => child.pid);
	try {
		const outcome = await h.port.terminateHost({ sessionId: "s-1", repo: h.repo });
		expect(outcome).toEqual({ outcome: "terminated", pid: child.pid });
		expect(await child.exited).not.toBe(0); // signalled, not a clean exit
	} finally {
		child.kill();
		await h.close();
	}
});

test("a session host that ignores SIGTERM is escalated and confirmed exited", async () => {
	const child = fakeHost("sdk session-host-internal", true);
	const h = await harness(() => child.pid);
	try {
		expect(await h.port.terminateHost({ sessionId: "s-1", repo: h.repo })).toEqual({
			outcome: "terminated",
			pid: child.pid,
		});
		expect(await child.exited).not.toBe(0);
	} finally {
		child.kill();
		await h.close();
	}
});

test("a signaled host stays tracked when escalation is canceled until its process exits", async () => {
	const child = fakeHost("sdk session-host-internal", false, true);
	const h = await harness(() => child.pid);
	let guardCalls = 0;
	try {
		expect(
			await h.port.terminateHost({
				sessionId: "s-1",
				repo: h.repo,
				shouldTerminate: () => ++guardCalls === 1,
			}),
		).toEqual({ outcome: "terminating", pid: child.pid });
		expect(guardCalls).toBe(2);
		expect(await Promise.race([child.exited.then(() => "exited"), Bun.sleep(100).then(() => "alive")])).toBe("alive");
		expect(await h.port.terminateHost({ sessionId: "s-1", repo: h.repo, shouldTerminate: () => false })).toEqual({
			outcome: "terminating",
			pid: child.pid,
		});
		expect(guardCalls).toBe(2);
		expect(await child.exited).toBe(0);
		expect(await h.port.terminateHost({ sessionId: "s-1", repo: h.repo, shouldTerminate: () => false })).toEqual({
			outcome: "already_gone",
		});
	} finally {
		child.kill();
		await h.close();
	}
});

test("a signaled host is force-retired after a canceled escalation outlives its grace", async () => {
	const child = fakeHost("sdk session-host-internal", true);
	const h = await harness(() => child.pid);
	let guardCalls = 0;
	try {
		expect(
			await h.port.terminateHost({
				sessionId: "s-1",
				repo: h.repo,
				shouldTerminate: () => ++guardCalls === 1,
			}),
		).toEqual({ outcome: "terminating", pid: child.pid });
		expect(guardCalls).toBe(2);
		await Bun.sleep(1_100);
		expect(await h.port.terminateHost({ sessionId: "s-1", repo: h.repo, shouldTerminate: () => false })).toEqual({
			outcome: "terminated",
			pid: child.pid,
		});
		expect(guardCalls).toBe(2);
		expect(await child.exited).not.toBe(0);
	} finally {
		child.kill();
		await h.close();
	}
});

test("a pid that is not a session host is never signalled - broker, daemon, or anything else", async () => {
	for (const tag of ["sdk broker-internal", "sdk daemon-internal", "some-other-program"]) {
		const child = fakeHost(tag);
		const h = await harness(() => child.pid);
		try {
			const outcome = await h.port.terminateHost({ sessionId: "s-2", repo: h.repo });
			expect(outcome.outcome).toBe("not_a_host");
			// Still running: nothing was sent.
			expect(child.killed).toBe(false);
			expect(await Promise.race([child.exited, Bun.sleep(150).then(() => "alive")])).toBe("alive");
		} finally {
			child.kill();
			await h.close();
		}
	}
});

test("broker absence alone does not prove a session host process is gone", async () => {
	const gone = await harness(() => undefined);
	try {
		expect(await gone.port.terminateHost({ sessionId: "s-3", repo: gone.repo })).toEqual({
			outcome: "refused",
			reason: "inspect_failed:session_gone_without_process_identity",
		});
	} finally {
		await gone.close();
	}
	const child = fakeHost("sdk session-host-internal");
	const notLive = await harness(() => child.pid, false);
	try {
		expect(await notLive.port.terminateHost({ sessionId: "s-4", repo: notLive.repo })).toEqual({
			outcome: "refused",
			reason: "session_not_live_but_process_live",
		});
		expect(child.killed).toBe(false);
	} finally {
		child.kill();
		await notLive.close();
	}
});

test("a transient inspect envelope refuses termination without killing the live host", async () => {
	const child = fakeHost("sdk session-host-internal");
	const h = await harness(() => child.pid, true, "broker_unavailable");
	try {
		expect(await h.port.terminateHost({ sessionId: "s-6", repo: h.repo })).toEqual({
			outcome: "refused",
			reason: "inspect_failed:broker_unavailable",
		});
		expect(child.killed).toBe(false);
	} finally {
		child.kill();
		await h.close();
	}
});

test("hostExited rejects live:false for a live pid and never signals even a non-host process", async () => {
	for (const tag of ["sdk session-host-internal", "some-other-program"]) {
		const child = fakeHost(tag);
		const h = await harness(() => child.pid, false);
		try {
			expect(await h.port.hostExited({ sessionId: "s-1", repo: h.repo })).toBe(false);
			expect(child.killed).toBe(false);
			expect(await Promise.race([child.exited, Bun.sleep(50).then(() => "alive")])).toBe("alive");
		} finally {
			child.kill();
			await child.exited;
			await h.close();
		}
	}
});

test("hostExited proves an exited pid gone independently of broker liveness", async () => {
	const child = fakeHost("sdk session-host-internal");
	const pid = child.pid;
	child.kill();
	await child.exited;
	for (const live of [true, false]) {
		const h = await harness(() => pid, live);
		try {
			expect(await h.port.hostExited({ sessionId: "s-1", repo: h.repo })).toBe(true);
		} finally {
			await h.close();
		}
	}
});

/** A real zombie: a parent that never reaps its exited child. Resolves with the zombie's pid. */
async function zombieHost(): Promise<{ readonly pid: number; readonly parent: ReturnType<typeof Bun.spawn> }> {
	const parent = Bun.spawn(["perl", "-e", '$|=1; my $p = fork(); if ($p == 0) { exit 0 } print "$p\\n"; sleep 30'], {
		stdout: "pipe",
		stderr: "ignore",
	});
	const reader = (parent.stdout as ReadableStream<Uint8Array>).getReader();
	const { value } = await reader.read();
	reader.releaseLock();
	const pid = Number(new TextDecoder().decode(value).trim());
	// Wait until ps reports it as a zombie.
	for (let i = 0; i < 100; i++) {
		const ps = Bun.spawnSync(["ps", "-o", "stat=", "-p", String(pid)]);
		if (ps.stdout.toString().trim().startsWith("Z")) break;
		await Bun.sleep(10);
	}
	return { pid, parent };
}

test("a zombie host counts as exited: hostExited is true and terminateHost sends no signal", async () => {
	const zombie = await zombieHost();
	try {
		expect(
			Bun.spawnSync(["ps", "-o", "stat=", "-p", String(zombie.pid)])
				.stdout.toString()
				.trim(),
		).toStartWith("Z");
		for (const live of [true, false]) {
			const h = await harness(() => zombie.pid, live);
			try {
				expect(await h.port.hostExited({ sessionId: "s-1", repo: h.repo })).toBe(true);
				expect(await h.port.terminateHost({ sessionId: "s-1", repo: h.repo })).toEqual({ outcome: "already_gone" });
			} finally {
				await h.close();
			}
		}
		// Its unreaped parent is still running and was never touched.
		expect(await Promise.race([zombie.parent.exited, Bun.sleep(50).then(() => "alive")])).toBe("alive");
	} finally {
		zombie.parent.kill();
		await zombie.parent.exited;
	}
});

test("a zombie leader with live threads (Linux Zl) is not exit evidence; other zombie states are", async () => {
	const pid = 4242;
	const h = await harness(() => pid, false);
	let stat = "Zl";
	const spawn = spyOn(Bun, "spawn").mockImplementation((() => ({
		stdout: new Response(`${pid}     1  ${pid} ${stat}    Fri Nov 13 11:40:54 2026     [host] <defunct>\n`).body,
		stderr: new Response("").body,
		exited: Promise.resolve(0),
	})) as unknown as typeof Bun.spawn);
	try {
		for (const [state, exited] of [
			["Zl", false],
			["Zsl", false],
			["Zl+", false],
			["Z", true],
			["Z+", true],
			["Zs", true],
			["ZN", true],
		] as const) {
			stat = state;
			expect([state, await h.port.hostExited({ sessionId: "s-1", repo: h.repo })]).toEqual([state, exited]);
		}
		stat = "Zl";
		expect(await h.port.terminateHost({ sessionId: "s-1", repo: h.repo })).toEqual({
			outcome: "refused",
			reason: "process_inspection_failed:ps_zombie_threads",
		});
	} finally {
		spawn.mockRestore();
		await h.close();
	}
});

test("hostExited never treats an ambiguous or mismatched row's exited pid as the session's exit", async () => {
	// Several state roots can claim one session; the broker projects one representative row
	// (`ambiguous: true`). Its dead pid says nothing about the other, possibly live, host.
	const dead = fakeHost("sdk session-host-internal");
	const pid = dead.pid;
	dead.kill();
	await dead.exited;
	const other = fakeHost("sdk session-host-internal");
	try {
		for (const fields of [{ ambiguous: true }, { sessionId: "s-2" }, { sessionId: undefined }]) {
			const h = await harness(() => pid, false, undefined, false, fields);
			try {
				expect(await h.port.hostExited({ sessionId: "s-1", repo: h.repo })).toBe(false);
			} finally {
				await h.close();
			}
		}
		expect(other.killed).toBe(false);
		const exclusive = await harness(() => pid, false, undefined, false, { ambiguous: false });
		try {
			expect(await exclusive.port.hostExited({ sessionId: "s-1", repo: exclusive.repo })).toBe(true);
		} finally {
			await exclusive.close();
		}
	} finally {
		other.kill();
		await other.exited;
	}
});

test("hostExited needs a valid host pid in a successful inspect envelope", async () => {
	// A nonzero inspect exit is a failed invocation even when stdout carries an ok-shaped row.
	const dead = fakeHost("sdk session-host-internal");
	const deadPid = dead.pid;
	dead.kill();
	await dead.exited;
	const failed = await harness(() => deadPid, false, undefined, false, {}, 1);
	try {
		expect(await failed.port.hostExited({ sessionId: "s-1", repo: failed.repo })).toBe(false);
	} finally {
		await failed.close();
	}
	for (const pid of [undefined, 0, 1, -1, 1.5, Number.MAX_SAFE_INTEGER + 1]) {
		const h = await harness(() => pid, false, undefined, true);
		try {
			expect(await h.port.hostExited({ sessionId: "s-1", repo: h.repo })).toBe(false);
		} finally {
			await h.close();
		}
	}
});

test("hostExited rejects session absence and transient inspect envelopes without signaling", async () => {
	const child = fakeHost("sdk session-host-internal");
	try {
		for (const code of ["session_unavailable", "broker_unavailable"]) {
			const h = await harness(() => child.pid, false, code);
			try {
				expect(await h.port.hostExited({ sessionId: "s-1", repo: h.repo })).toBe(false);
				expect(child.killed).toBe(false);
			} finally {
				await h.close();
			}
		}
		const gone = await harness(() => undefined);
		try {
			expect(await gone.port.hostExited({ sessionId: "s-1", repo: gone.repo })).toBe(false);
		} finally {
			await gone.close();
		}
	} finally {
		child.kill();
		await child.exited;
	}
});

test("hostExited returns false when the OS process probe is unreadable", async () => {
	const h = await harness(() => process.pid, false);
	const spawn = spyOn(Bun, "spawn").mockImplementation(() => {
		throw new Error("ps unavailable");
	});
	try {
		expect(await h.port.hostExited({ sessionId: "s-1", repo: h.repo })).toBe(false);
		expect(spawn).toHaveBeenCalledTimes(1);
		expect(spawn.mock.calls[0]?.[0]).toEqual([
			"ps",
			"-o",
			"pid=,ppid=,pgid=,stat=,lstart=,command=",
			"-p",
			String(process.pid),
		]);
	} finally {
		spawn.mockRestore();
		await h.close();
	}
});

test("a rejected final termination guard leaves the session host running", async () => {
	const child = fakeHost("sdk session-host-internal");
	const h = await harness(() => child.pid);
	try {
		expect(await h.port.terminateHost({ sessionId: "s-7", repo: h.repo, shouldTerminate: async () => false })).toEqual({
			outcome: "refused",
			reason: "termination_guard_rejected",
		});
		expect(child.killed).toBe(false);
	} finally {
		child.kill();
		await h.close();
	}
});

test("a pid that already exited is already gone, not an error", async () => {
	const child = fakeHost("sdk session-host-internal");
	const pid = child.pid;
	child.kill();
	await child.exited;
	const h = await harness(() => pid);
	try {
		expect(await h.port.terminateHost({ sessionId: "s-5", repo: h.repo })).toEqual({ outcome: "already_gone" });
	} finally {
		await h.close();
	}
});

test("an already-dead host is reported gone without invoking the signal guard", async () => {
	const child = fakeHost("sdk session-host-internal");
	const pid = child.pid;
	child.kill();
	await child.exited;
	const h = await harness(() => pid);
	try {
		let guardCalls = 0;
		expect(
			await h.port.terminateHost({
				sessionId: "s-8",
				repo: h.repo,
				shouldTerminate: () => {
					guardCalls++;
					return false;
				},
			}),
		).toEqual({ outcome: "already_gone" });
		expect(guardCalls).toBe(0);
	} finally {
		await h.close();
	}
});

// #41: the host's running background jobs are read before it is ended. Shape
// captured from a live gjc 0.17.2 `runtime.jobs.list` query response.
function shellQuote(value: string): string {
	return `'${value.replaceAll("'", "'\\''")}'`;
}

async function waitPidFile(path: string): Promise<number> {
	const deadline = Date.now() + 3_000;
	while (Date.now() < deadline) {
		try {
			const pid = Number((await readFile(path, "utf8")).trim());
			if (Number.isSafeInteger(pid) && pid > 1) return pid;
		} catch {
			/* Wait for the detached child to publish its pid. */
		}
		await Bun.sleep(25);
	}
	return 0;
}

/**
 * Host runners can carry ambient same-UID non-dumpable processes (for example
 * systemd's `(sd-pam)`). Fail-closed writer scans correctly flag any
 * uninspectable process, so these integration tests restrict the process table
 * to processes created during the test while production still scans all rows.
 */
async function newProcessRowSource(): Promise<() => Promise<readonly ProcessTableRow[] | undefined>> {
	const baseline = await readProcessRows();
	if (baseline === undefined) throw new Error("process table unavailable");
	const baselinePids = new Set(baseline.map((row) => row.pid));
	return async () => (await readProcessRows())?.filter((row) => !baselinePids.has(row.pid));
}

async function waitPidGone(pid: number): Promise<boolean> {
	const deadline = Date.now() + 3_000;
	while (Date.now() < deadline) {
		const probe = Bun.spawnSync(["ps", "-o", "stat=", "-p", String(pid)], { stdout: "pipe", stderr: "ignore" });
		const stat = probe.stdout.toString().trim();
		if (probe.exitCode !== 0 || stat.length === 0 || stat.startsWith("Z")) return true;
		await Bun.sleep(25);
	}
	return false;
}

test("hostWritersExcluded sees detached reparented descendants by scope and worktree reference", async () => {
	const setsid = Bun.which("setsid");
	const envBin = Bun.which("env");
	const sleepBin = Bun.which("sleep");
	if (!setsid || !envBin || !sleepBin) return; // macOS has no setsid; Linux CI covers this case.
	const processRows = await newProcessRowSource();
	for (const mode of ["scope", "cwd"] as const) {
		const sessionId = mode === "scope" ? "s-9" : "s-10";
		const originKey = `work/task/detached-${mode}`;
		const dead = Bun.spawn(["/bin/sh", "-c", "exit 0"]);
		await dead.exited;
		const h = await harness(
			() => dead.pid,
			false,
			undefined,
			false,
			{},
			0,
			(id) => (id === sessionId ? originKey : undefined),
			processRows,
		);
		try {
			await mkdir(h.repo, { recursive: true });
			const pidFile = join(h.home, `detached-${mode}.pid`);
			const inner = `echo $$ > ${shellQuote(pidFile)}; exec ${shellQuote(sleepBin)} 30`;
			// The descendant calls setsid, drops its environment in cwd mode, and is
			// reparented once the producer exits; it retains only the worktree cwd.
			const child = `${shellQuote(setsid)} ${shellQuote(envBin)} -i PATH=/usr/bin:/bin /bin/sh -c ${shellQuote(inner)} >/dev/null 2>&1 & exit 0`;
			// In scope mode keep the inherited scope token but move cwd outside the worktree.
			const scopedInner = `cd ${shellQuote(h.home)}; ${inner}`;
			const command =
				mode === "scope"
					? `${shellQuote(setsid)} /bin/sh -c ${shellQuote(scopedInner)} >/dev/null 2>&1 & exit 0`
					: child;
			const env: Record<string, string> = {};
			for (const [key, value] of Object.entries(process.env)) if (value !== undefined) env[key] = value;
			env[WORK_LANE_SCOPE_ENV] = workLaneScopeToken(h.authority.canonicalAgentDir, originKey);
			const producer = Bun.spawn(["/bin/sh", "-c", command], {
				cwd: mode === "cwd" ? h.repo : h.home,
				env,
				stdout: "ignore",
				stderr: "ignore",
			});
			await producer.exited;
			const childPid = await waitPidFile(pidFile);
			expect(childPid).toBeGreaterThan(1);
			try {
				expect(await h.port.hostWritersExcluded({ sessionId, repo: h.repo, paths: [h.repo] })).toBe(false);
			} finally {
				try {
					process.kill(childPid, "SIGKILL");
				} catch {
					/* Already gone. */
				}
				expect(await waitPidGone(childPid)).toBe(true);
			}
			expect(await h.port.hostWritersExcluded({ sessionId, repo: h.repo, paths: [h.repo] })).toBe(true);
		} finally {
			await h.close();
		}
	}
});

test("hostWritersExcluded refuses inaccessible procfs rather than assuming no writer remains", async () => {
	if (process.platform !== "linux") return;
	const sessionId = "s-9";
	const originKey = "work/task/non-dumpable-writer";
	const processRows = await newProcessRowSource();
	const dead = Bun.spawn(["/bin/sh", "-c", "exit 0"]);
	await dead.exited;
	const h = await harness(
		() => dead.pid,
		false,
		undefined,
		false,
		{},
		0,
		(id) => (id === sessionId ? originKey : undefined),
		processRows,
	);
	let childPid = 0;
	try {
		await mkdir(h.repo, { recursive: true });
		const target = join(h.repo, "uncommitted.txt");
		await writeFile(target, "work\n");
		const pidFile = join(h.home, "non-dumpable.pid");
		const script = join(h.home, "non-dumpable.ts");
		await writeFile(
			script,
			[
				'import { dlopen, FFIType } from "bun:ffi";',
				'import { openSync, writeFileSync } from "node:fs";',
				'const libc = dlopen("libc.so.6", { prctl: { args: [FFIType.i32, FFIType.u64, FFIType.u64, FFIType.u64, FFIType.u64], returns: FFIType.i32 } });',
				"if (libc.symbols.prctl(4, 0, 0, 0, 0) !== 0) process.exit(2);",
				'globalThis.retained = openSync(process.env.GW_TARGET, "r+");',
				"writeFileSync(process.env.GW_PIDFILE, String(process.pid));",
				"setInterval(() => {}, 1000);",
			].join("\n"),
		);
		const child = Bun.spawn([process.execPath, script], {
			cwd: h.repo,
			env: {
				PATH: process.env.PATH ?? "",
				GW_TARGET: target,
				GW_PIDFILE: pidFile,
			},
			stdout: "ignore",
			stderr: "ignore",
		});
		childPid = await waitPidFile(pidFile);
		expect(childPid).toBeGreaterThan(1);
		expect(await h.port.hostWritersExcluded({ sessionId, repo: h.repo, paths: [h.repo] })).toBe(false);
		process.kill(childPid, "SIGKILL");
		expect(await waitPidGone(childPid)).toBe(true);
		childPid = 0;
		await child.exited;
		expect(await h.port.hostWritersExcluded({ sessionId, repo: h.repo, paths: [h.repo] })).toBe(true);
	} finally {
		if (childPid > 1) {
			try {
				process.kill(childPid, "SIGKILL");
			} catch {
				/* Already gone. */
			}
		}
		await h.close();
	}
});

test("runtime.jobs.list: running jobs are parsed; an unreadable answer throws instead of reading as none", () => {
	const page = (running: unknown[]) =>
		JSON.stringify({
			type: "query_response",
			ok: true,
			page: {
				items: [{ running, recent: [], delivery: { queued: 0, delivering: false, pendingJobIds: [] } }],
				complete: true,
			},
		});
	expect(parseRunningJobs(page([]))).toEqual([]);
	expect(
		parseRunningJobs(page([{ id: "0-Review", type: "task", status: "running", label: "review", startTime: 1 }])),
	).toEqual([{ id: "0-Review", type: "task", label: "review" }]);
	expect(() => parseRunningJobs(JSON.stringify({ ok: false, error: { code: "resource_gone" } }))).toThrow();
	expect(() => parseRunningJobs(JSON.stringify({ ok: true, page: { items: [null], complete: true } }))).toThrow();
});
