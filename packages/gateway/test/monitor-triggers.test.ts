import { expect, spyOn, test } from "bun:test";
import { createHmac } from "node:crypto";
import * as nodeFs from "node:fs";
import * as nodeFsPromises from "node:fs/promises";
import { chmod, mkdtemp, realpath, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { GatewayStoppingMarker } from "@gajae-gateway/home";
import { CATCH_ALL_EVENT_ORIGIN, originKey } from "@gajae-gateway/protocol";
import { MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry } from "../src/monitors/registry";
import { MonitorRuntime } from "../src/monitors/runtime";
import { cronMatches, cronSlotsBetween, nextCronFire, startCron } from "../src/monitors/triggers/cron";
import { startScript } from "../src/monitors/triggers/script";
import { startWatcher } from "../src/monitors/triggers/watcher";
import { startWebhook } from "../src/monitors/triggers/webhook";
import { startStdioServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { sessionPortFromScript } from "./session-port.fake";

test("startup waits for initial cron admissions but not recovery authoring", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-cron-startup-"));
	const database = await Store.open(join(home, "gateway.db"));
	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: "startup-catch-up",
		trigger: { kind: "cron", schedule: "* * * * *", timezone: "Etc/UTC" },
		eventTypes: ["startup.tick"],
	});
	const now = new Date(Math.floor(Date.parse(monitor.createdAt) / 60_000) * 60_000 + 180_000);
	const admissions: { monitorId: string; eventType: string; payload: unknown; slot: string }[] = [];
	let recovered: typeof admissions | undefined;
	const originalStart = MonitorRuntime.prototype.start;
	let catchUpRuntime: MonitorRuntime | undefined;
	// Keep the real runtime/cron path, but inject a deterministic startup clock.
	const start = spyOn(MonitorRuntime.prototype, "start").mockImplementation(() => {
		catchUpRuntime = new MonitorRuntime({} as never, registry, thisPropagator, { now: () => now });
		return originalStart.call(catchUpRuntime);
	});
	const thisPropagator = {
		submitSlot: (monitorId: string, eventType: string, payload: unknown, slotAt: Date) => {
			admissions.push({ monitorId, eventType, payload, slot: slotAt.toISOString() });
			return crypto.randomUUID();
		},
	} as unknown as MonitorPropagator;
	const pendingRecovery = Promise.withResolvers<void>();
	const reconcile = spyOn(MonitorPropagator.prototype, "reconcile").mockImplementation(() => {
		recovered = [...admissions];
		return pendingRecovery.promise;
	});
	let server: Awaited<ReturnType<typeof startUnixServer>> | undefined;
	try {
		server = await startUnixServer({
			config: {
				schemaVersion: 1,
				home,
				gjc: { agentDir: join(home, "agent") },
				configPath: join(home, "config.json"),
				socketPath: join(home, "gateway.sock"),
				dbPath: join(home, "gateway.db"),
				logVerbosity: "info",
			},
			database,
			sessionPort: sessionPortFromScript({ respond: async () => "[]" }),
			onStop: () => {},
		});
		expect(recovered).toEqual(
			[120_000, 60_000, 0].map((offset) => {
				const slot = new Date(now.getTime() - offset).toISOString();
				return { monitorId: monitor.monitorId, eventType: "startup.tick", payload: { at: slot }, slot };
			}),
		);
	} finally {
		pendingRecovery.resolve();
		await catchUpRuntime?.stop();
		await server?.stop();
		start.mockRestore();
		reconcile.mockRestore();
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("cron supports steps, lists, ranges, dow and injected clock", () => {
	const monday = new Date(2026, 0, 5, 10, 15);
	expect(cronMatches("*/5 10 1-10 1 1", monday)).toBe(true);
	expect(cronMatches("0,15,30 10 * * 1", monday)).toBe(true);
	let fired = 0;
	const stop = startCron(
		"15 10 * * 1",
		{
			cursor: () => new Date(2026, 0, 5, 10, 0),
			fire: () => {
				fired++;
				return true;
			},
			skipped: () => {},
		},
		{ now: () => monday },
	);
	stop();
	expect(fired).toBe(1);
});

test("cron matches and admits slots in the configured IANA timezone", () => {
	const slot = new Date("2026-08-27T12:00:00.000Z");
	const hostTimezone = Intl.DateTimeFormat().resolvedOptions().timeZone;
	const localClock = new Intl.DateTimeFormat("en-US", {
		timeZone: hostTimezone,
		hour: "2-digit",
		minute: "2-digit",
		hourCycle: "h23",
	})
		.format(slot)
		.split(":")
		.map(Number);
	const timezone = ["Etc/UTC", "Asia/Seoul", "America/New_York"].find((candidate) => {
		const candidateClock = new Intl.DateTimeFormat("en-US", {
			timeZone: candidate,
			hour: "2-digit",
			minute: "2-digit",
			hourCycle: "h23",
		})
			.format(slot)
			.split(":")
			.map(Number);
		return candidateClock[0] !== localClock[0] || candidateClock[1] !== localClock[1];
	});
	expect(timezone).toBeDefined();
	const [hour, minute] = new Intl.DateTimeFormat("en-US", {
		timeZone: timezone,
		hour: "2-digit",
		minute: "2-digit",
		hourCycle: "h23",
	})
		.format(slot)
		.split(":")
		.map(Number);
	const schedule = `${minute} ${hour} * * *`;
	const admitted: Date[] = [];

	expect(cronMatches(schedule, slot, timezone)).toBe(true);
	expect(
		cronSlotsBetween(
			schedule,
			new Date(slot.getTime() - 60_000),
			slot,
			8,
			(scheduled) => {
				admitted.push(scheduled);
				return true;
			},
			timezone,
		),
	).toBe(1);
	expect(admitted.map((scheduled) => scheduled.toISOString())).toEqual([slot.toISOString()]);
});

test("Seoul cron start claims the exact UTC slot for its configured wall-clock time", () => {
	const slot = new Date("2026-08-27T12:00:00.000Z");
	expect(cronMatches("0 21 * * *", slot, "Asia/Seoul")).toBe(true);
	const admitted: string[] = [];
	const stop = startCron(
		"0 21 * * *",
		{
			cursor: () => new Date(slot.getTime() - 60_000),
			fire: (scheduled) => {
				admitted.push(scheduled.toISOString());
				return true;
			},
			skipped: () => {},
		},
		{ now: () => slot, timezone: "Asia/Seoul" },
	);
	stop();
	expect(admitted).toEqual([slot.toISOString()]);
});

test("cron evaluates repeated DST wall-clock slots as distinct UTC instants", () => {
	const from = new Date("2026-11-01T05:00:00.000Z");
	const now = new Date("2026-11-01T07:00:00.000Z");
	const admitted: string[] = [];
	const count = cronSlotsBetween(
		"30 1 * * *",
		from,
		now,
		8,
		(slot) => {
			admitted.push(slot.toISOString());
			return true;
		},
		"America/New_York",
	);
	expect(count).toBe(2);
	expect(admitted).toEqual(["2026-11-01T05:30:00.000Z", "2026-11-01T06:30:00.000Z"]);
});

test("next cron fire reports the configured wall-clock time as a UTC instant", () => {
	expect(nextCronFire("0 21 * * *", new Date("2026-08-27T11:59:00.000Z"), "Asia/Seoul")?.toISOString()).toBe(
		"2026-08-27T12:00:00.000Z",
	);
	expect(nextCronFire("30 1 * * *", new Date("2026-11-01T05:40:00.000Z"), "America/New_York")?.toISOString()).toBe(
		"2026-11-01T06:30:00.000Z",
	);
	expect(nextCronFire("0 0 29 2 *", new Date("2026-03-01T00:00:00.000Z"), "Etc/UTC")?.toISOString()).toBe(
		"2028-02-29T00:00:00.000Z",
	);
	expect(nextCronFire("0 0 30 2 *", new Date("2026-03-01T00:00:00.000Z"), "Etc/UTC")).toBeNull();
});

test("cron timezone validation rejects invalid zones and defaults to the gateway local zone", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-cron-timezone-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const registry = new MonitorRegistry(database);
		expect(() =>
			registry.add({
				name: "invalid-zone",
				trigger: { kind: "cron", schedule: "0 21 * * *", timezone: "Not/A_Real_Zone" },
				eventTypes: ["cron.invalid"],
			}),
		).toThrow("not a valid IANA timezone");
		expect(() =>
			registry.add({
				name: "empty-zone",
				trigger: { kind: "cron", schedule: "0 21 * * *", timezone: "" },
				eventTypes: ["cron.empty-zone"],
			}),
		).toThrow("non-empty IANA timezone");
		expect(registry.list()).toHaveLength(0);

		const monitor = registry.add({
			name: "local-zone",
			trigger: { kind: "cron", schedule: "0 21 * * *" },
			eventTypes: ["cron.local"],
		});
		const timezone = new Intl.DateTimeFormat().resolvedOptions().timeZone;
		expect(monitor.trigger).toEqual({ kind: "cron", schedule: "0 21 * * *", timezone });
		expect(registry.get(monitor.monitorId)?.trigger).toEqual(monitor.trigger);
	} finally {
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("webhook admits before 202, rejects unknown routes, replay and oversized bodies", async () => {
	const events: string[] = [];
	const server = startWebhook({
		port: 0,
		monitors: () => [
			{ monitorId: "m", route: "secret", eventType: "changed", auth: { kind: "hmac" as const, secret: "key" } },
		],
		submit: () => {
			events.push("admitted");
			return "event";
		},
	});
	try {
		const base = `http://127.0.0.1:${server.port}`;
		expect((await fetch(`${base}/hook/missing`, { method: "POST" })).status).toBe(404);
		const bytes = new TextEncoder().encode(JSON.stringify({ x: 1 }));
		const timestamp = Math.floor(Date.now() / 1000);
		const nonce = "nonce";
		const signature = createHmac("sha256", "key").update(`${timestamp}.${nonce}.`).update(bytes).digest("hex");
		const request = () =>
			fetch(`${base}/hook/secret`, {
				method: "POST",
				body: bytes,
				headers: {
					"x-gajaeway-timestamp": String(timestamp),
					"x-gajaeway-nonce": nonce,
					"x-gajaeway-signature": signature,
				},
			});
		expect((await request()).status).toBe(202);
		expect(events).toEqual(["admitted"]);
		expect((await request()).status).toBe(401);
		expect((await fetch(`${base}/hook/secret`, { method: "POST", body: new Uint8Array(256 * 1024 + 1) })).status).toBe(
			413,
		);
	} finally {
		server.stop(true);
	}
});

test("webhook refuses non-loopback exposure without explicit opt-in", () => {
	expect(() => startWebhook({ bind: "0.0.0.0", port: 0, monitors: () => [], submit: () => "event" })).toThrow();
});

test("script checkpoint requires complete stdout and successful exit", async () => {
	const root = await mkdtemp(join(tmpdir(), "checkpoint-"));
	try {
		const script = join(root, "poll.sh");
		for (const [command, expected] of [
			["echo batch", true],
			["echo batch; exit 1", false],
			["printf 'batch%65536s' ''", false],
		] as const) {
			await writeFile(script, `#!/bin/sh\n${command}\n`, { mode: 0o755 });
			const results: boolean[] = [];
			const stop = await startScript([script], 100_000, root, (_, complete) => results.push(complete));
			for (let i = 0; i < 100 && !results.length; i++) await Bun.sleep(20);
			stop();
			expect(results).toEqual([expected]);
		}
	} finally {
		await rm(root, { recursive: true, force: true });
	}
});

test("watcher checkpoints debounce independently and ignore unrelated writes", async () => {
	const root = await realpath(await mkdtemp(join(tmpdir(), "checkpoint-")));
	const sources = new Set([join(root, "a"), join(root, "b")]);
	const paths: string[] = [];
	const stop = await startWatcher(
		root,
		[root],
		(path) => {
			paths.push(path);
			return path;
		},
		100,
		sources,
	);
	try {
		await Promise.all([...sources, join(root, "other")].map((path) => writeFile(path, "ready")));
		for (let i = 0; i < 100 && paths.length < 2; i++) await Bun.sleep(20);
		expect(paths.sort()).toEqual([...sources]);
	} finally {
		stop();
		await rm(root, { recursive: true, force: true });
	}
});

test("watcher checkpoints ignore pre-existing files and unrelated writes", async () => {
	const root = await realpath(await mkdtemp(join(tmpdir(), "checkpoint-stale-")));
	try {
		const stale = join(root, "a");
		const fresh = join(root, "b");
		await writeFile(stale, "already-present");
		const fired: string[] = [];
		const stop = await startWatcher(
			root,
			[root],
			(path) => {
				fired.push(path);
				return "receipt";
			},
			5,
			new Set([stale, fresh]),
		);
		try {
			await writeFile(join(root, "other"), "unrelated");
			await Bun.sleep(120);
			expect(fired).toEqual([]);
			await writeFile(fresh, "ready");
			for (let i = 0; i < 100 && fired.length < 1; i++) await Bun.sleep(10);
			expect(fired).toEqual([fresh]);
		} finally {
			stop();
		}
	} finally {
		await rm(root, { recursive: true, force: true });
	}
});

test("watcher checkpoint matching canonicalizes symlinked root spellings", async () => {
	const root = await realpath(await mkdtemp(join(tmpdir(), "checkpoint-real-")));
	const aliasParent = await mkdtemp(join(tmpdir(), "checkpoint-alias-"));
	const aliasRoot = join(aliasParent, "root");
	try {
		await symlink(root, aliasRoot);
		const declared = join(aliasRoot, "a");
		const fired: string[] = [];
		const stop = await startWatcher(
			root,
			[root],
			(path) => {
				fired.push(path);
				return "receipt";
			},
			5,
			new Set([declared]),
		);
		try {
			await Promise.all([writeFile(join(root, "a"), "ready"), writeFile(join(root, "other"), "ready")]);
			for (let i = 0; i < 100 && fired.length < 1; i++) await Bun.sleep(10);
			expect(fired).toEqual([declared]);
		} finally {
			stop();
		}
	} finally {
		await rm(root, { recursive: true, force: true });
		await rm(aliasParent, { recursive: true, force: true });
	}
});

test("watcher checkpoint matching follows case-insensitive volume semantics and ignores symlink leaves", async () => {
	const root = await realpath(await mkdtemp(join(tmpdir(), "checkpoint-case-")));
	try {
		const declared = join(root, "READY");
		const actualFile = join(root, "ready");
		const fired: string[] = [];
		const states: Record<string, "armed" | "settled"> = { [declared]: "armed" };
		const stop = await startWatcher(
			root,
			[root],
			(path) => {
				fired.push(path);
				return "receipt";
			},
			5,
			new Set([declared]),
			{
				get: (source) => states[source],
				set: (updates) => {
					Object.assign(states, updates);
				},
			},
			true,
		);
		try {
			await writeFile(actualFile, "ready");
			for (let i = 0; i < 100 && fired.length < 1; i++) await Bun.sleep(10);
			expect(fired).toEqual([declared]);
			expect(states).toEqual({ [declared]: "settled" });
		} finally {
			stop();
		}

		const declaredLink = join(root, "LINK");
		const link = join(root, "link");
		const target = join(root, "target");
		await writeFile(target, "target");
		const linkFired: string[] = [];
		const linkStates: Record<string, "armed" | "settled"> = { [declaredLink]: "armed" };
		const stopLink = await startWatcher(
			root,
			[root],
			(path) => {
				linkFired.push(path);
				return "receipt";
			},
			5,
			new Set([declaredLink]),
			{
				get: (source) => linkStates[source],
				set: (updates) => {
					Object.assign(linkStates, updates);
				},
			},
			true,
		);
		try {
			await symlink(target, link);
			await Bun.sleep(100);
			expect(linkFired).toEqual([]);
			expect(linkStates).toEqual({ [declaredLink]: "armed" });
		} finally {
			stopLink();
		}
	} finally {
		await rm(root, { recursive: true, force: true });
	}
});

test("watcher checkpoint matching stays exact on case-sensitive volumes", async () => {
	const root = await realpath(await mkdtemp(join(tmpdir(), "checkpoint-case-sensitive-")));
	try {
		const declared = join(root, "READY");
		const exact = join(root, "exact");
		const fired: string[] = [];
		const stop = await startWatcher(
			root,
			[root],
			(path) => {
				fired.push(path);
				return "receipt";
			},
			5,
			new Set([declared, exact]),
			undefined,
			false,
		);
		try {
			await writeFile(join(root, "ready"), "variant");
			await Bun.sleep(80);
			expect(fired).toEqual([]);
			await writeFile(exact, "exact");
			for (let i = 0; i < 100 && fired.length < 1; i++) await Bun.sleep(10);
			expect(fired).toEqual([exact]);
		} finally {
			stop();
		}
	} finally {
		await rm(root, { recursive: true, force: true });
	}
});

test("watcher exact matching does not recover a pre-existing case-variant checkpoint", async () => {
	const root = await realpath(await mkdtemp(join(tmpdir(), "checkpoint-case-exact-")));
	try {
		const declared = join(root, "READY");
		await writeFile(join(root, "ready"), "variant");
		const states: Record<string, "armed" | "settled"> = { [declared]: "armed" };
		const fired: string[] = [];
		const stop = await startWatcher(
			root,
			[root],
			(path) => {
				fired.push(path);
				return "receipt";
			},
			5,
			new Set([declared]),
			{
				get: (source) => states[source],
				set: (updates) => {
					Object.assign(states, updates);
				},
			},
			false,
		);
		try {
			await writeFile(join(root, "other"), "unrelated");
			await Bun.sleep(80);
			expect(fired).toEqual([]);
			expect(states).toEqual({ [declared]: "armed" });
		} finally {
			stop();
		}
	} finally {
		await rm(root, { recursive: true, force: true });
	}
});

test("watcher checkpoint matching folds Unicode normalization aliases on case-insensitive volumes", async () => {
	const root = await realpath(await mkdtemp(join(tmpdir(), "checkpoint-unicode-")));
	try {
		const declared = join(root, "caf\u00e9");
		const actualFile = join(root, "cafe\u0301");
		const fired: string[] = [];
		const states: Record<string, "armed" | "settled"> = { [declared]: "armed" };
		const stop = await startWatcher(
			root,
			[root],
			(path) => {
				fired.push(path);
				return "receipt";
			},
			5,
			new Set([declared]),
			{
				get: (source) => states[source],
				set: (updates) => {
					Object.assign(states, updates);
				},
			},
			true,
		);
		try {
			await writeFile(actualFile, "ready");
			for (let i = 0; i < 100 && fired.length < 1; i++) await Bun.sleep(10);
			expect(fired).toEqual([declared]);
			expect(states).toEqual({ [declared]: "settled" });
		} finally {
			stop();
		}
	} finally {
		await rm(root, { recursive: true, force: true });
	}
});

test("watcher startup recovery refuses armed checkpoints present after downtime", async () => {
	const root = await realpath(await mkdtemp(join(tmpdir(), "checkpoint-")));
	const rejected = join(root, "rejected");
	const admitted = join(root, "admitted");
	await Promise.all([writeFile(rejected, "ready"), writeFile(admitted, "ready")]);
	const states: Record<string, "armed" | "settled" | "refused"> = {
		[rejected]: "armed",
		[admitted]: "armed",
	};
	const eligibility = {
		get: (source: string) => states[source],
		set: (updates: Readonly<Record<string, "armed" | "settled" | "refused">>) => {
			Object.assign(states, updates);
		},
	};
	const fired: string[] = [];
	const refused: string[] = [];
	const stop = await startWatcher(
		root,
		[root],
		(path) => {
			fired.push(path);
			return "receipt";
		},
		5,
		new Set([rejected, admitted]),
		eligibility,
		undefined,
		undefined,
		(path) => {
			refused.push(path);
		},
	);
	try {
		expect(fired).toEqual([]);
		expect(refused.sort()).toEqual([admitted, rejected].sort());
		expect(states).toEqual({ [rejected]: "refused", [admitted]: "refused" });
	} finally {
		stop();
		await rm(root, { recursive: true, force: true });
	}
});

test("watcher startup scan preserves a checkpoint that settles during a pending lookup", async () => {
	const root = await realpath(await mkdtemp(join(tmpdir(), "checkpoint-startup-race-")));
	const source = join(root, "ready");
	const states: Record<string, "armed" | "settled" | "refused"> = { [source]: "armed" };
	const refused: string[] = [];
	const lookupStarted = Promise.withResolvers<void>();
	const releaseLookup = Promise.withResolvers<unknown>();
	const realLstat = nodeFsPromises.lstat;
	let sourceLookups = 0;
	const lstatSpy = spyOn(nodeFsPromises, "lstat").mockImplementation(((path: unknown, ...rest: unknown[]) => {
		if (String(path) === source) {
			sourceLookups++;
			if (sourceLookups === 2) {
				lookupStarted.resolve();
				return releaseLookup.promise;
			}
		}
		return (realLstat as (...args: unknown[]) => unknown)(path, ...rest);
	}) as never);
	try {
		const started = startWatcher(
			root,
			[root],
			() => "receipt",
			5,
			new Set([source]),
			{
				get: (path) => states[path],
				set: (updates) => {
					Object.assign(states, updates);
				},
			},
			undefined,
			undefined,
			(path) => {
				refused.push(path);
			},
		);
		await lookupStarted.promise;
		await writeFile(source, "ready");
		for (let i = 0; i < 200 && states[source] !== "settled"; i++) await Bun.sleep(10);
		expect(states[source]).toBe("settled");
		releaseLookup.resolve(await realLstat(source));
		const stop = await started;
		try {
			expect(refused).toEqual([]);
			expect(states[source]).toBe("settled");
		} finally {
			stop();
		}
	} finally {
		lstatSpy.mockRestore();
		await rm(root, { recursive: true, force: true });
	}
});

test("watcher settles a checkpoint only when its own interval was admitted", async () => {
	const root = await realpath(await mkdtemp(join(tmpdir(), "checkpoint-own-interval-")));
	const first = join(root, "first");
	const second = join(root, "second");
	const states: Record<string, "armed" | "settled" | "refused"> = { [first]: "armed", [second]: "armed" };
	const fired: string[] = [];
	const stop = await startWatcher(
		root,
		[root],
		(path) => {
			fired.push(path);
			return path === first
				? { receipt: "first-receipt", checkpointSource: first }
				: { receipt: "shared-receipt", checkpointSource: first };
		},
		5,
		new Set([first, second]),
		{
			get: (source) => states[source],
			set: (updates) => {
				Object.assign(states, updates);
			},
		},
	);
	try {
		await Promise.all([writeFile(first, "ready"), writeFile(second, "ready")]);
		for (let i = 0; i < 200 && (fired.length < 2 || states[first] !== "settled"); i++) await Bun.sleep(10);
		expect(fired.sort()).toEqual([first, second].sort());
		expect(states).toEqual({ [first]: "settled", [second]: "armed" });
	} finally {
		stop();
		await rm(root, { recursive: true, force: true });
	}
});

test("watcher closes its handle when checkpoint recovery fails", async () => {
	const root = await realpath(await mkdtemp(join(tmpdir(), "checkpoint-close-failure-")));
	const source = join(root, "ready");
	await writeFile(source, "ready");
	let closeCalls = 0;
	const realWatch = nodeFs.watch;
	const spy = spyOn(nodeFs, "watch").mockImplementation(((...args: Parameters<typeof nodeFs.watch>) => {
		const watcher = realWatch(...args);
		return {
			close: () => {
				closeCalls++;
				watcher.close();
			},
		} as unknown as ReturnType<typeof nodeFs.watch>;
	}) as never);
	const states: Record<string, "armed" | "settled" | "refused"> = { [source]: "armed" };
	try {
		await expect(
			startWatcher(
				root,
				[root],
				() => "receipt",
				5,
				new Set([source]),
				{
					get: (path) => states[path],
					set: (updates) => {
						Object.assign(states, updates);
					},
				},
				undefined,
				undefined,
				() => {
					throw new Error("recovery failed");
				},
			),
		).rejects.toThrow("recovery failed");
		expect(closeCalls).toBe(1);
	} finally {
		spy.mockRestore();
		await rm(root, { recursive: true, force: true });
	}
});

test("watcher and script honor allowlists and ActionGuard", async () => {
	const root = await mkdtemp(join(tmpdir(), "gajaeway-trigger-"));
	const outside = await mkdtemp(join(tmpdir(), "gajaeway-outside-"));
	try {
		const paths: string[] = [];
		const stop = await startWatcher(
			root,
			[root],
			(path) => {
				paths.push(path);
				return path;
			},
			5,
		);
		for (let i = 0; i < 100 && paths.length === 0; i++) {
			if (i % 10 === 0) await writeFile(join(root, `file-${i}`), "x");
			await Bun.sleep(20);
		}
		stop();
		expect(paths.length).toBeGreaterThanOrEqual(1);
		await expect(startWatcher(outside, [root], () => "receipt")).rejects.toThrow();
		await symlink(join(outside, "target"), join(root, "link"));
		const script = join(root, "echo.sh");
		await writeFile(script, "#!/bin/sh\necho payload\n");
		await chmod(script, 0o755);
		const output: string[] = [];
		const stopScript = await startScript([script], 100_000, root, (text) => output.push(text));
		for (let i = 0; i < 100 && output.length === 0; i++) await Bun.sleep(20);
		stopScript();
		expect(output[0]).toContain("payload");
		await expect(startScript([script, "rm -rf /"], 1, root, () => {})).rejects.toThrow();
		const gjc = join(root, "gjc");
		await writeFile(gjc, "#!/bin/sh\nexit 0\n");
		await chmod(gjc, 0o755);
		const alias = join(root, "alias");
		await symlink(gjc, alias);
		for (const path of [gjc, alias]) {
			await expect(startScript([path, "-p"], 100_000, root, () => {})).rejects.toThrow("gjc sessions");
			await expect(startScript([path, "sdk", "session", "create"], 100_000, root, () => {})).rejects.toThrow(
				"gjc sessions",
			);
		}
		const stopState = await startScript([alias, "state"], 100_000, root, () => {});
		stopState();
	} finally {
		await rm(root, { recursive: true, force: true });
		await rm(outside, { recursive: true, force: true });
	}
});

test("startup disables a persisted script monitor refused by the guard instead of failing", async () => {
	const root = await mkdtemp(join(tmpdir(), "gajaeway-runtime-refused-"));
	const originalError = console.error;
	const logs: string[] = [];
	console.error = (line: unknown) => void logs.push(String(line));
	let database: Store | undefined;
	try {
		const gjc = join(root, "gjc");
		await writeFile(gjc, "#!/bin/sh\nexit 0\n");
		await chmod(gjc, 0o755);
		const validScript = join(root, "echo.sh");
		await writeFile(validScript, "#!/bin/sh\necho payload\n");
		await chmod(validScript, 0o755);
		database = await Store.open(join(root, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const refused = registry.add({
			name: "refused",
			trigger: { kind: "script", command: [gjc, "-p"], intervalMs: 100_000 },
			eventTypes: ["backlog.watch"],
		});
		const valid = registry.add({
			name: "valid",
			trigger: { kind: "script", command: [validScript], intervalMs: 100_000 },
			eventTypes: ["backlog.watch"],
		});
		const runtime = new MonitorRuntime({ scriptRoot: root } as never, registry, {
			submit: () => "event",
			submitSlot: () => "event",
		} as never);
		try {
			await runtime.start();
			expect(registry.get(refused.monitorId)?.enabled).toBe(false);
			expect(registry.get(valid.monitorId)?.enabled).toBe(true);
			expect(logs).toContainEqual(expect.stringContaining(`monitor_invalid id=${refused.monitorId}`));
		} finally {
			await runtime.stop();
		}
	} finally {
		console.error = originalError;
		database?.close();
		await rm(root, { recursive: true, force: true });
	}
});

test("catch-all origin retains undeclared event identity", () => {
	expect(originKey(CATCH_ALL_EVENT_ORIGIN)).toBe("monitor/eventtype/catch-all");
});

test("default memory monitors seed per-name and respect operator removals", async () => {
	const { mkdtemp: mkTemp } = await import("node:fs/promises");
	const { tmpdir: tmp } = await import("node:os");
	const { join: joinPath } = await import("node:path");
	const { Store: Db } = await import("../src/store");
	const { MonitorRegistry: Registry } = await import("../src/monitors/registry");
	const { seedDefaultMonitors } = await import("../src/monitors/defaults");

	// Fresh DB seeds all 3 monitors
	const dir = await mkTemp(joinPath(tmp(), "gajaeway-seed-"));
	const database = await Db.open(joinPath(dir, "gateway.db"));
	const registry = new Registry(database);
	expect(seedDefaultMonitors(registry, database)).toBe(3);
	const names = registry.list().map((monitor) => monitor.name);
	expect(names).toContain("memory-canonicalize");
	expect(names).toContain("memory-audit");
	expect(names).toContain("memory-debloat");

	// Second boot: per-name flags prevent reseeding
	expect(seedDefaultMonitors(registry, database)).toBe(0);

	// Operator removal survives later boots
	const canonical = registry.list().find((monitor) => monitor.name === "memory-canonicalize");
	registry.remove(canonical?.monitorId ?? "");
	expect(seedDefaultMonitors(registry, database)).toBe(0);
	expect(registry.list().map((monitor) => monitor.name)).not.toContain("memory-canonicalize");
	database.close();

	// Old-flag DB with legacy global flag: seeds only memory-debloat
	const dir2 = await mkTemp(joinPath(tmp(), "gajaeway-seed-legacy-"));
	const database2 = await Db.open(joinPath(dir2, "gateway.db"));
	database2.core.metaSet("default_monitors_seeded", new Date().toISOString());
	const registry2 = new Registry(database2);

	// Legacy boot seeded both old defaults; the operator has since removed memory-audit.
	const { DEFAULT_MEMORY_MONITORS } = await import("../src/monitors/defaults");
	registry2.add(DEFAULT_MEMORY_MONITORS[0]!);

	// Only the new default arrives; the removed legacy default stays removed.
	expect(seedDefaultMonitors(registry2, database2)).toBe(1);
	expect(
		registry2
			.list()
			.map((monitor) => monitor.name)
			.sort(),
	).toEqual(["memory-canonicalize", "memory-debloat"]);
	registry2.remove(registry2.list().find((monitor) => monitor.name === "memory-debloat")!.monitorId);
	expect(seedDefaultMonitors(registry2, database2)).toBe(0);
	database2.close();

	// A default the operator already created by name counts as seeded, so removing it is final.
	const dir3 = await mkTemp(joinPath(tmp(), "gajaeway-seed-existing-"));
	const database3 = await Db.open(joinPath(dir3, "gateway.db"));
	const registry3 = new Registry(database3);
	registry3.add(DEFAULT_MEMORY_MONITORS[2]!);
	expect(seedDefaultMonitors(registry3, database3)).toBe(2);
	registry3.remove(registry3.list().find((monitor) => monitor.name === "memory-debloat")!.monitorId);
	expect(seedDefaultMonitors(registry3, database3)).toBe(0);
	expect(registry3.list().map((monitor) => monitor.name)).not.toContain("memory-debloat");
	database3.close();
});

test("memory config validates debloatByteThreshold as positive integer", async () => {
	const { parseConfigFile } = await import("../src/config");

	// Valid: positive integer
	const valid = parseConfigFile({
		schemaVersion: 1,
		memory: { debloatByteThreshold: 102400 },
	});
	expect(valid.memory?.debloatByteThreshold).toBe(102400);

	// Valid: empty object keeps the default threshold
	const empty = parseConfigFile({
		schemaVersion: 1,
		memory: {},
	});
	expect(empty.memory?.debloatByteThreshold).toBeUndefined();

	// Invalid: zero
	expect(() =>
		parseConfigFile({
			schemaVersion: 1,
			memory: { debloatByteThreshold: 0 },
		}),
	).toThrow("positive integer");

	// Invalid: negative
	expect(() =>
		parseConfigFile({
			schemaVersion: 1,
			memory: { debloatByteThreshold: -1 },
		}),
	).toThrow("positive integer");

	// Invalid: non-integer
	expect(() =>
		parseConfigFile({
			schemaVersion: 1,
			memory: { debloatByteThreshold: 102.5 },
		}),
	).toThrow("positive integer");

	// Invalid: unknown field in memory
	expect(() =>
		parseConfigFile({
			schemaVersion: 1,
			memory: { unknownField: 123 },
		}),
	).toThrow("unknown field");
});

test("shutdown closes monitor admission before writing the stopping marker and writes it before monitor teardown (#999)", async () => {
	for (const mode of ["unix", "stdio"] as const) {
		const home = await mkdtemp(join(tmpdir(), `gajaeway-shutdown-monitors-${mode}-`));
		const database = await Store.open(join(home, "gateway.db"));
		const order: string[] = [];
		const markerEntered = Promise.withResolvers<void>();
		const markerRelease = Promise.withResolvers<void>();
		let writtenToken: string | undefined;
		const originalDispose = MonitorPropagator.prototype.dispose;
		const originalStop = MonitorRuntime.prototype.stop;
		const disposeSpy = spyOn(MonitorPropagator.prototype, "dispose").mockImplementation(function (
			this: MonitorPropagator,
		) {
			order.push("monitor.dispose");
			return originalDispose.call(this);
		});
		const stopSpy = spyOn(MonitorRuntime.prototype, "stop").mockImplementation(function (this: MonitorRuntime) {
			order.push("monitorRuntime.stop");
			return originalStop.call(this);
		});
		const stdoutSpy =
			mode === "stdio"
				? spyOn(process.stdout, "write").mockImplementation(((
						_chunk: unknown,
						callback?: (error?: Error | null) => void,
					) => {
						callback?.(null);
						return true;
					}) as never)
				: undefined;
		let server: Awaited<ReturnType<typeof startUnixServer>> | undefined;
		try {
			const options = {
				config: {
					schemaVersion: 1 as const,
					home,
					gjc: { agentDir: join(home, "agent") },
					configPath: join(home, "config.json"),
					socketPath: join(home, "gateway.sock"),
					dbPath: join(home, "gateway.db"),
					logVerbosity: "info" as const,
				},
				database,
				sessionPort: sessionPortFromScript({ respond: async () => "[]" }),
				onStop: () => {},
				leaseToken: "lease-test-token",
				writeStoppingMarker: async (_home: string, marker: GatewayStoppingMarker) => {
					order.push("stoppingMarker");
					writtenToken = marker.token;
					markerEntered.resolve();
					await markerRelease.promise;
				},
			};
			server = mode === "unix" ? await startUnixServer(options) : startStdioServer(options);
			const stopping = server.stop("test shutdown");
			await markerEntered.promise;
			const markerIndex = order.indexOf("stoppingMarker");
			expect(markerIndex).toBeGreaterThanOrEqual(0);
			expect(writtenToken).toBe("lease-test-token");
			expect(order.indexOf("monitor.dispose")).toBeGreaterThanOrEqual(0);
			expect(order.indexOf("monitor.dispose")).toBeLessThan(markerIndex);
			expect(order).not.toContain("monitorRuntime.stop");
			markerRelease.resolve();
			await stopping;
			expect(order.indexOf("monitorRuntime.stop")).toBeGreaterThan(markerIndex);
		} finally {
			markerRelease.resolve();
			await server?.stop().catch(() => {});
			disposeSpy.mockRestore();
			stopSpy.mockRestore();
			stdoutSpy?.mockRestore();
			database.close();
			await rm(home, { recursive: true, force: true });
		}
	}
});

test("shutdown writes and awaits the token-bound stopping marker before awaiting delayed monitor teardown", async () => {
	for (const mode of ["unix", "stdio"] as const) {
		const home = await mkdtemp(join(tmpdir(), `gajaeway-shutdown-marker-${mode}-`));
		const database = await Store.open(join(home, "gateway.db"));
		const stopEntered = Promise.withResolvers<void>();
		const stopRelease = Promise.withResolvers<void>();
		const markerWritten = Promise.withResolvers<void>();
		const originalStop = MonitorRuntime.prototype.stop;
		const stopSpy = spyOn(MonitorRuntime.prototype, "stop").mockImplementation(async function (this: MonitorRuntime) {
			stopEntered.resolve();
			await stopRelease.promise;
			return originalStop.call(this);
		});
		const stdoutSpy =
			mode === "stdio"
				? spyOn(process.stdout, "write").mockImplementation(((
						_chunk: unknown,
						callback?: (error?: Error | null) => void,
					) => {
						callback?.(null);
						return true;
					}) as never)
				: undefined;
		let server: Awaited<ReturnType<typeof startUnixServer>> | undefined;
		let writtenPid: number | undefined;
		let writtenToken: string | undefined;
		try {
			const options = {
				config: {
					schemaVersion: 1 as const,
					home,
					gjc: { agentDir: join(home, "agent") },
					configPath: join(home, "config.json"),
					socketPath: join(home, "gateway.sock"),
					dbPath: join(home, "gateway.db"),
					logVerbosity: "info" as const,
				},
				database,
				sessionPort: sessionPortFromScript({ respond: async () => "[]" }),
				onStop: () => {},
				leaseToken: "lease-token-before-monitor-teardown",
				writeStoppingMarker: async (_home: string, marker: GatewayStoppingMarker) => {
					writtenPid = marker.pid;
					writtenToken = marker.token;
					markerWritten.resolve();
				},
			};
			server = mode === "unix" ? await startUnixServer(options) : startStdioServer(options);
			let settled = false;
			const stopping = server.stop("test shutdown").then(() => {
				settled = true;
			});
			await markerWritten.promise;
			expect(writtenPid).toBe(process.pid);
			expect(writtenToken).toBe("lease-token-before-monitor-teardown");
			await stopEntered.promise;
			await Bun.sleep(10);
			expect(settled).toBe(false);
			stopRelease.resolve();
			await stopping;
			expect(settled).toBe(true);
		} finally {
			stopRelease.resolve();
			await server?.stop().catch(() => {});
			stopSpy.mockRestore();
			stdoutSpy?.mockRestore();
			database.close();
			await rm(home, { recursive: true, force: true });
		}
	}
});
