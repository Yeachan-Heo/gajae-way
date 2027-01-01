import { expect, test } from "bun:test";
import { closeSync, constants, openSync } from "node:fs";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { advanceWatchdogState, installStartupWatchdog } from "../src/liveness-watchdog";

const watchdogModule = join(import.meta.dir, "../src/liveness-watchdog.ts");
const activityModule = join(import.meta.dir, "../src/main-thread-activity.ts");

type ChildWatchdogOptions = {
	readonly stallMs?: number;
	readonly beatMs?: number;
	readonly lagLogMs?: number;
	readonly lagLogIntervalMs?: number;
	readonly exitMarkerPath?: string;
};

/** Runs a child that installs the watchdog and then executes `body`. */
async function runChild(
	body: string,
	whileRunning?: (child: Bun.Subprocess) => Promise<void>,
	options: ChildWatchdogOptions = {},
) {
	const installOptions = JSON.stringify({ stallMs: 400, beatMs: 50, ...options });
	const script = `
		const { installLivenessWatchdog } = await import(${JSON.stringify(watchdogModule)});
		installLivenessWatchdog(${installOptions});
		${body}
	`;
	const child = Bun.spawn([process.execPath, "--eval", script], { stdout: "pipe", stderr: "pipe" });
	const deadline = setTimeout(() => child.kill("SIGKILL"), 15_000);
	const [exitCode, stdout, stderr] = await Promise.all([
		child.exited,
		new Response(child.stdout).text(),
		new Response(child.stderr).text(),
		whileRunning?.(child),
	]);
	clearTimeout(deadline);
	return { exitCode, signalCode: child.signalCode, stdout, stderr };
}

test("#615: a main thread wedged in a synchronous child wait is SIGKILLed with one exit line", async () => {
	const startedAt = Date.now();
	// Bun.spawnSync parks the event loop in epoll exactly like the live hang.
	const result = await runChild(`
		setTimeout(() => {
			Bun.spawnSync(["sleep", "6.15"]);
			console.log("survived");
		}, 200);
	`);
	// The wedged child's own child is orphaned by the SIGKILL; reap it here.
	Bun.spawnSync(["pkill", "-f", "sleep 6.15"]);
	expect(result.signalCode).toBe("SIGKILL");
	expect(result.stdout).not.toContain("survived");
	expect(result.stderr).toContain(
		"gateway_exit cause=event_loop_stalled detail=main thread serviced no timer for 400ms",
	);
	expect(result.stderr).toContain("last_operation=none operation_ms=0");
	expect(Date.now() - startedAt).toBeLessThan(6_000);
});

test("the watchdog persists its exit cause before SIGKILL for next-boot restart history", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-watchdog-marker-"));
	const markerPath = join(directory, "gateway.pending-exit.json");
	try {
		const result = await runChild(
			`
			setTimeout(() => {
				Bun.spawnSync(["sleep", "6.15"]);
			}, 200);
		`,
			undefined,
			{ exitMarkerPath: markerPath },
		);
		Bun.spawnSync(["pkill", "-f", "sleep 6.15"]);
		expect(result.signalCode).toBe("SIGKILL");
		const marker = JSON.parse(await readFile(markerPath, "utf8")) as {
			pid: number;
			exitCause: string;
			stopReason: string;
		};
		expect(marker.exitCause).toBe("event_loop_stalled");
		expect(marker.pid).toBeGreaterThan(0);
		expect(marker.stopReason).toContain("main thread serviced no timer for 400ms");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("a stall records the last-entered operation and still exits", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-watchdog-operation-"));
	const markerPath = join(directory, "gateway.pending-exit.json");
	const startedAt = Date.now();
	try {
		const result = await runChild(
			`
			const { withMainThreadOperation } = await import(${JSON.stringify(activityModule)});
			setTimeout(() => {
				withMainThreadOperation("test.blocking_sync", () => {
					Bun.spawnSync(["sleep", "6.15"]);
				});
			}, 200);
		`,
			undefined,
			{ exitMarkerPath: markerPath },
		);
		Bun.spawnSync(["pkill", "-f", "sleep 6.15"]);
		expect(result.signalCode).toBe("SIGKILL");
		expect(result.stdout).not.toContain("survived");
		expect(result.stderr).toContain("gateway_exit cause=event_loop_stalled");
		expect(result.stderr).toContain("last_operation=test.blocking_sync");
		const duration = /operation_ms=(\d+)/.exec(result.stderr);
		expect(duration).not.toBeNull();
		expect(Number(duration?.[1])).toBeGreaterThan(100);
		expect(Date.now() - startedAt).toBeLessThan(6_000);
		const marker = JSON.parse(await readFile(markerPath, "utf8")) as {
			pid: number;
			exitCause: string;
			stopReason: string;
		};
		expect(marker.exitCause).toBe("event_loop_stalled");
		expect(marker.stopReason).toContain("last_operation=test.blocking_sync");
		expect(marker.stopReason).toMatch(/operation_ms=\d+/);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("sub-threshold lag is logged while blocked and rate-limited", async () => {
	const result = await runChild(
		`
		const { withMainThreadOperation } = await import(${JSON.stringify(activityModule)});
		const block = () => {
			withMainThreadOperation("test.lag_block", () => {
				Bun.spawnSync(["sleep", "0.3"]);
			});
		};
		setTimeout(() => {
			block();
			setTimeout(() => {
				block();
				setTimeout(() => console.log("done"), 100);
			}, 100);
		}, 100);
	`,
		undefined,
		{ stallMs: 5000, lagLogMs: 100, lagLogIntervalMs: 1000 },
	);
	expect(result.exitCode).toBe(0);
	expect(result.signalCode).toBeNull();
	expect(result.stdout).toContain("done");
	expect(result.stderr).not.toContain("gateway_exit");
	expect(result.stderr.match(/event_loop_lag/g)?.length).toBe(1);
	expect(result.stderr).toContain("last_operation=test.lag_block");
	expect(result.stderr).toMatch(/event_loop_lag lag_ms=\d+ last_operation=test\.lag_block operation_ms=\d+/);
});

test("a serviced event loop is never killed and the watchdog does not hold the process open", async () => {
	const result = await runChild(`
		let ticks = 0;
		const timer = setInterval(() => {
			if (++ticks === 30) {
				clearInterval(timer);
				console.log("done");
			}
		}, 50);
	`);
	expect(result.signalCode).toBeNull();
	expect(result.exitCode).toBe(0);
	expect(result.stdout).toContain("done");
	expect(result.stderr).not.toContain("event_loop_stalled");
});

test("the startup watchdog fires on a never-settling boot and can be disposed", async () => {
	let fired = 0;
	const neverSettling = new Promise<void>(() => {});
	const outcome = await Promise.race([
		neverSettling.then(() => "settled"),
		new Promise<string>((resolve) => {
			const dispose = installStartupWatchdog({
				deadlineMs: 20,
				onTimeout: () => {
					dispose();
					fired++;
					resolve("timed_out");
				},
			});
		}),
	]);
	expect(outcome).toBe("timed_out");
	expect(fired).toBe(1);

	const cancelled = installStartupWatchdog({
		deadlineMs: 20,
		onTimeout: () => {
			fired++;
		},
	});
	cancelled();
	await Bun.sleep(50);
	expect(fired).toBe(1);
});

test("the startup watchdog kills a pre-listener event-loop stall from off-thread", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-startup-watchdog-"));
	const markerPath = join(directory, "gateway.pending-exit.json");
	try {
		const startedAt = Date.now();
		const script = `
			const { installStartupWatchdog } = await import(${JSON.stringify(watchdogModule)});
			installStartupWatchdog({
				deadlineMs: 200,
				onTimeout: () => {
					console.log("timed_out");
					process.exit(99);
				},
				exitMarkerPath: ${JSON.stringify(markerPath)},
			});
			Bun.spawnSync(["sleep", "5.4321"]);
			console.log("survived");
		`;
		const child = Bun.spawn([process.execPath, "--eval", script], { stdout: "pipe", stderr: "pipe" });
		const deadline = setTimeout(() => child.kill("SIGKILL"), 15_000);
		const [, stdout, stderr] = await Promise.all([
			child.exited,
			new Response(child.stdout).text(),
			new Response(child.stderr).text(),
		]);
		clearTimeout(deadline);
		Bun.spawnSync(["pkill", "-f", "sleep 5.4321"]);
		expect(child.signalCode).toBe("SIGKILL");
		expect(stdout).not.toContain("survived");
		expect(stderr).toContain("gateway_exit cause=boot_failure code=1 detail=gateway startup exceeded 200ms");
		expect(Date.now() - startedAt).toBeLessThan(5_000);
		const marker = JSON.parse(await readFile(markerPath, "utf8")) as {
			pid: number;
			exitCause: string;
			stopReason: string;
		};
		expect(marker.exitCause).toBe("boot_failure");
		expect(marker.stopReason).toContain("gateway startup exceeded 200ms");
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("lag logging cannot block the watchdog worker when stderr backpressures", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-watchdog-stderr-block-"));
	const fifoPath = join(directory, "stderr.fifo");
	const markerPath = join(directory, "gateway.pending-exit.json");
	let readFd: number | undefined;
	let writeFd: number | undefined;
	try {
		const mkfifo = Bun.spawnSync(["mkfifo", fifoPath]);
		expect(mkfifo.exitCode).toBe(0);
		readFd = openSync(fifoPath, constants.O_RDONLY | constants.O_NONBLOCK);
		writeFd = openSync(fifoPath, constants.O_WRONLY);
		const script = `
			const { writeSync } = await import("node:fs");
			const { installLivenessWatchdog } = await import(${JSON.stringify(watchdogModule)});
			const { withMainThreadOperation } = await import(${JSON.stringify(activityModule)});
			installLivenessWatchdog({
				stallMs: 400,
				beatMs: 50,
				lagLogMs: 100,
				lagLogIntervalMs: 1000,
				exitMarkerPath: ${JSON.stringify(markerPath)},
			});
			setTimeout(() => {
				withMainThreadOperation("test.blocked_stderr", () => {
					writeSync(2, Buffer.alloc(512 * 1024, 65));
				});
			}, 50);
		`;
		const startedAt = Date.now();
		const child = Bun.spawn([process.execPath, "--eval", script], { stdout: "pipe", stderr: writeFd });
		const deadline = setTimeout(() => child.kill("SIGKILL"), 5_000);
		const [, stdout] = await Promise.all([child.exited, new Response(child.stdout).text()]);
		clearTimeout(deadline);
		expect(child.signalCode).toBe("SIGKILL");
		expect(Date.now() - startedAt).toBeLessThan(3_000);
		expect(stdout).not.toContain("survived");
		const marker = JSON.parse(await readFile(markerPath, "utf8")) as {
			pid: number;
			exitCause: string;
			stopReason: string;
		};
		expect(marker.exitCause).toBe("event_loop_stalled");
		expect(marker.stopReason).toContain("test.blocked_stderr");
	} finally {
		if (readFd !== undefined) closeSync(readFd);
		if (writeFd !== undefined) closeSync(writeFd);
		await rm(directory, { recursive: true, force: true });
	}
});

test("the startup watchdog reports a tracked boot operation when stalled past the deadline", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-startup-watchdog-operation-"));
	const markerPath = join(directory, "gateway.pending-exit.json");
	try {
		const startedAt = Date.now();
		const script = `
			const { installStartupWatchdog } = await import(${JSON.stringify(watchdogModule)});
			const { withMainThreadOperation } = await import(${JSON.stringify(activityModule)});
			installStartupWatchdog({
				deadlineMs: 200,
				onTimeout: () => {
					console.log("timed_out");
					process.exit(99);
				},
				exitMarkerPath: ${JSON.stringify(markerPath)},
			});
			withMainThreadOperation("sqlite.migrate", () => {
				Bun.spawnSync(["sleep", "5.4321"]);
			});
			console.log("survived");
		`;
		const child = Bun.spawn([process.execPath, "--eval", script], { stdout: "pipe", stderr: "pipe" });
		const deadline = setTimeout(() => child.kill("SIGKILL"), 15_000);
		const [, stdout, stderr] = await Promise.all([
			child.exited,
			new Response(child.stdout).text(),
			new Response(child.stderr).text(),
		]);
		clearTimeout(deadline);
		Bun.spawnSync(["pkill", "-f", "sleep 5.4321"]);
		expect(child.signalCode).toBe("SIGKILL");
		expect(stdout).not.toContain("survived");
		expect(stderr).toContain("gateway_exit cause=boot_failure code=1 detail=gateway startup exceeded 200ms");
		expect(stderr).toContain("last_operation=sqlite.migrate");
		expect(stderr).toMatch(/operation_ms=\d+/);
		expect(Date.now() - startedAt).toBeLessThan(5_000);
		const marker = JSON.parse(await readFile(markerPath, "utf8")) as {
			pid: number;
			exitCause: string;
			stopReason: string;
		};
		expect(marker.exitCause).toBe("boot_failure");
		expect(marker.stopReason).toContain("gateway startup exceeded 200ms");
		expect(marker.stopReason).toContain("last_operation=sqlite.migrate");
		expect(marker.stopReason).toMatch(/operation_ms=\d+/);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});

test("the startup watchdog kills a timeout handler stuck in synchronous reporting", async () => {
	const startedAt = Date.now();
	const script = `
		const { installStartupWatchdog } = await import(${JSON.stringify(watchdogModule)});
		installStartupWatchdog({
			deadlineMs: 50,
			onTimeout: () => {
				console.log("timeout_handler_started");
				Bun.spawnSync(["sleep", "5.4321"]);
				console.log("survived");
			},
		});
		setTimeout(() => {}, 10_000);
	`;
	const child = Bun.spawn([process.execPath, "--eval", script], { stdout: "pipe", stderr: "pipe" });
	const deadline = setTimeout(() => child.kill("SIGKILL"), 15_000);
	const [, stdout, stderr] = await Promise.all([
		child.exited,
		new Response(child.stdout).text(),
		new Response(child.stderr).text(),
	]);
	clearTimeout(deadline);
	Bun.spawnSync(["pkill", "-f", "sleep 5.4321"]);
	expect(child.signalCode).toBe("SIGKILL");
	expect(stdout).not.toContain("survived");
	expect(stderr).toContain("gateway_exit cause=boot_failure");
	expect(Date.now() - startedAt).toBeLessThan(5_000);
});

test("a whole-process suspension longer than the deadline is not a stall", () => {
	const stallMs = 400;
	const checkMs = 50;
	const state = { seenBeat: 0, checkedAt: 0, stalledMs: 0 };

	// The worker gets the first check after resume, before the main-thread beat
	// timer. Its injected clock sees a 1.5s wall-clock gap, but only awake time
	// counts toward the 400ms deadline.
	advanceWatchdogState(state, 0, 1_500, checkMs);
	expect(state.stalledMs).toBe(2 * checkMs);
	expect(state.stalledMs).toBeLessThan(stallMs);

	// Once the main thread services its timer, the next worker check resets the
	// budget. A genuinely wedged main thread still accumulates the full deadline.
	advanceWatchdogState(state, 1, 1_550, checkMs);
	expect(state.stalledMs).toBe(0);
	for (let now = 1_600; now <= 1_950; now += checkMs) {
		advanceWatchdogState(state, 1, now, checkMs);
	}
	expect(state.stalledMs).toBe(stallMs);
});
