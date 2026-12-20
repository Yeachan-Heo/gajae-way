import { afterEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
	GATEWAY_RESTART_HISTORY_LIMIT,
	gatewayPendingExitMarkerPath,
	gatewayRestartHistoryPath,
	readGatewayRestartHistory,
	recordGatewayStart,
	recordGatewayStop,
} from "../src/restart-history";

let home = "";
afterEach(async () => {
	if (home) await rm(home, { recursive: true, force: true });
	home = "";
});

async function tempHome(): Promise<string> {
	home = await mkdtemp(join(tmpdir(), "gajaeway-restart-history-"));
	return home;
}

test("records starts and stops with bounded stop reasons, newest last", async () => {
	const dir = await tempHome();
	const first = recordGatewayStart(dir, {
		bootId: "boot-1",
		pid: 101,
		startedAt: "2026-12-17T00:00:00.000Z",
		now: Date.parse("2026-12-17T00:00:00.000Z"),
	});
	expect(first.previous).toBeUndefined();
	expect(readGatewayRestartHistory(dir)).toEqual([
		{
			bootId: "boot-1",
			pid: 101,
			startedAt: "2026-12-17T00:00:00.000Z",
			stoppedAt: null,
			exitCause: "running",
			stopReason: null,
		},
	]);
	expect(
		recordGatewayStop(dir, {
			pid: 101,
			exitCause: "owner_restart",
			stopReason: `owner /restart\n${"x".repeat(400)}`,
			now: Date.parse("2026-12-17T00:01:00.000Z"),
		}),
	).toBe(true);
	const [stopped] = readGatewayRestartHistory(dir);
	expect(stopped).toMatchObject({
		bootId: "boot-1",
		stoppedAt: "2026-12-17T00:01:00.000Z",
		exitCause: "owner_restart",
	});
	expect(stopped?.stopReason?.startsWith("owner /restart x")).toBe(true);
	expect(stopped?.stopReason?.length).toBe(300);
});

test("fatal stop reasons are sanitized before persistence and when reading legacy history", async () => {
	const dir = await tempHome();
	const secret = "sk_live_1234567890abcdef";
	recordGatewayStart(dir, {
		bootId: "boot-secret",
		pid: 101,
		startedAt: "2026-12-17T00:00:00.000Z",
		now: Date.parse("2026-12-17T00:00:00.000Z"),
	});
	expect(
		recordGatewayStop(dir, {
			pid: 101,
			exitCause: "uncaught_exception",
			stopReason: `fatal Authorization: Bearer ${secret} password=hunter2supersecret`,
			now: Date.parse("2026-12-17T00:01:00.000Z"),
		}),
	).toBe(true);
	const raw = await readFile(gatewayRestartHistoryPath(dir), "utf8");
	expect(raw).not.toContain(secret);
	expect(raw).not.toContain("hunter2supersecret");
	const [stored] = readGatewayRestartHistory(dir);
	expect(stored?.stopReason).not.toContain(secret);
	expect(stored?.stopReason).toContain("[redacted]");

	await writeFile(
		gatewayRestartHistoryPath(dir),
		JSON.stringify([
			{
				bootId: "legacy-secret",
				pid: 102,
				startedAt: "2026-12-17T00:00:00.000Z",
				stoppedAt: "2026-12-17T00:02:00.000Z",
				exitCause: "uncaught_exception",
				stopReason: `Authorization: Bearer ${secret}`,
			},
		]),
		"utf8",
	);
	const [legacy] = readGatewayRestartHistory(dir);
	expect(legacy?.stopReason).not.toContain(secret);
	expect(legacy?.stopReason).toContain("[redacted]");
});

test("restart history redacts absolute paths from new and existing stop reasons", async () => {
	const dir = await tempHome();
	recordGatewayStart(dir, {
		bootId: "boot-path",
		pid: 101,
		startedAt: "2026-12-17T00:00:00.000Z",
		now: Date.parse("2026-12-17T00:00:00.000Z"),
	});
	const executablePath = "/Users/alice/.gajaeway/bin/gjc";
	expect(
		recordGatewayStop(dir, {
			pid: 101,
			exitCause: "boot_failure",
			stopReason: `spawn ${executablePath} ENOENT`,
			now: Date.parse("2026-12-17T00:01:00.000Z"),
		}),
	).toBe(true);
	expect(await readFile(gatewayRestartHistoryPath(dir), "utf8")).not.toContain(executablePath);
	const [stored] = readGatewayRestartHistory(dir);
	expect(stored?.stopReason).toContain("[path]");
	expect(stored?.stopReason).not.toContain(executablePath);

	await writeFile(
		gatewayRestartHistoryPath(dir),
		JSON.stringify([
			{
				bootId: "legacy-path",
				pid: 102,
				startedAt: "2026-12-17T00:00:00.000Z",
				stoppedAt: "2026-12-17T00:02:00.000Z",
				exitCause: "boot_failure",
				stopReason: `pinned executable missing at ${executablePath}`,
			},
		]),
		"utf8",
	);
	const [legacy] = readGatewayRestartHistory(dir);
	expect(legacy?.stopReason).toContain("[path]");
	expect(legacy?.stopReason).not.toContain(executablePath);
});

test("a still-running predecessor is surfaced as unclean_exit at next boot and old history is bounded", async () => {
	const dir = await tempHome();
	const total = GATEWAY_RESTART_HISTORY_LIMIT + 3;
	for (let index = 0; index < total; index++) {
		const startedAt = new Date(Date.UTC(2026, 11, 1, 0, index)).toISOString();
		recordGatewayStart(dir, { bootId: `boot-${index}`, pid: 100 + index, startedAt, now: Date.parse(startedAt) });
		if (index < total - 2) {
			recordGatewayStop(dir, {
				pid: 100 + index,
				exitCause: "signal",
				stopReason: "SIGTERM",
				now: Date.parse(startedAt) + 1_000,
			});
		}
	}
	const history = readGatewayRestartHistory(dir);
	expect(history).toHaveLength(GATEWAY_RESTART_HISTORY_LIMIT);
	expect(history[0]?.bootId).toBe(`boot-${total - GATEWAY_RESTART_HISTORY_LIMIT}`);
	const predecessor = history.at(-2);
	expect(predecessor?.bootId).toBe(`boot-${total - 2}`);
	expect(predecessor?.exitCause).toBe("unclean_exit");
	expect(predecessor?.stopReason).toContain("without recording a stop");
	expect(history.at(-1)).toMatchObject({ bootId: `boot-${total - 1}`, exitCause: "running" });
});

test("a liveness-watchdog exit marker attributes the predecessor as event_loop_stalled", async () => {
	const dir = await tempHome();
	recordGatewayStart(dir, {
		bootId: "boot-before-watchdog",
		pid: 101,
		startedAt: "2026-12-17T00:00:00.000Z",
		now: Date.parse("2026-12-17T00:00:00.000Z"),
	});
	const markerPath = gatewayPendingExitMarkerPath(dir);
	await writeFile(
		markerPath,
		JSON.stringify({
			pid: 101,
			exitCause: "event_loop_stalled",
			stopReason: "main thread serviced no timer for 120000ms; SIGKILL for supervisor restart",
		}),
		"utf8",
	);
	const next = recordGatewayStart(dir, {
		bootId: "boot-after-watchdog",
		pid: 102,
		startedAt: "2026-12-17T00:05:00.000Z",
		now: Date.parse("2026-12-17T00:05:00.000Z"),
	});
	expect(next.previous).toMatchObject({
		bootId: "boot-before-watchdog",
		exitCause: "event_loop_stalled",
	});
	expect(next.previous?.stopReason).toContain("main thread serviced no timer");
	expect(readGatewayRestartHistory(dir).at(-2)?.exitCause).toBe("event_loop_stalled");
	await expect(readFile(markerPath, "utf8")).rejects.toThrow();
});

test("a watchdog marker survives a failed history replacement and attributes the retry", async () => {
	const dir = await tempHome();
	recordGatewayStart(dir, {
		bootId: "boot-before-watchdog",
		pid: 101,
		startedAt: "2026-12-17T00:00:00.000Z",
		now: Date.parse("2026-12-17T00:00:00.000Z"),
	});
	const markerPath = gatewayPendingExitMarkerPath(dir);
	await writeFile(
		markerPath,
		JSON.stringify({
			pid: 101,
			exitCause: "event_loop_stalled",
			stopReason: "main thread serviced no timer for 120000ms; SIGKILL for supervisor restart",
		}),
		"utf8",
	);
	const historyPath = gatewayRestartHistoryPath(dir);
	const savedHistory = await readFile(historyPath, "utf8");
	await rm(historyPath);
	await mkdir(historyPath);
	expect(() =>
		recordGatewayStart(dir, {
			bootId: "boot-after-failed-write",
			pid: 102,
			startedAt: "2026-12-17T00:05:00.000Z",
			now: Date.parse("2026-12-17T00:05:00.000Z"),
		}),
	).toThrow();
	expect(await readFile(markerPath, "utf8")).toContain("event_loop_stalled");
	await rm(historyPath, { recursive: true, force: true });
	await writeFile(historyPath, savedHistory, "utf8");
	const next = recordGatewayStart(dir, {
		bootId: "boot-after-watchdog",
		pid: 102,
		startedAt: "2026-12-17T00:05:00.000Z",
		now: Date.parse("2026-12-17T00:05:00.000Z"),
	});
	expect(next.previous).toMatchObject({
		bootId: "boot-before-watchdog",
		exitCause: "event_loop_stalled",
	});
	await expect(readFile(markerPath, "utf8")).rejects.toThrow();
});

test("a second stop is a no-op and a corrupt history file is treated as absent", async () => {
	const dir = await tempHome();
	recordGatewayStart(dir, { bootId: "boot-1", pid: 101, startedAt: "2026-12-17T00:00:00.000Z" });
	expect(recordGatewayStop(dir, { pid: 101, exitCause: "shutdown", stopReason: "test" })).toBe(true);
	expect(recordGatewayStop(dir, { pid: 101, exitCause: "signal", stopReason: "ignored" })).toBe(false);
	expect(readGatewayRestartHistory(dir)[0]?.exitCause).toBe("shutdown");

	await writeFile(gatewayRestartHistoryPath(dir), "{not-json", "utf8");
	expect(readGatewayRestartHistory(dir)).toEqual([]);
	await writeFile(gatewayRestartHistoryPath(dir), JSON.stringify([{ nonsense: true }, null]), "utf8");
	expect(readGatewayRestartHistory(dir)).toEqual([]);
});
