import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DeliveryService } from "../src/delivery/delivery";
import { MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry } from "../src/monitors/registry";
import { MonitorRuntime } from "../src/monitors/runtime";
import { Store } from "../src/store";
import { sessionPortFromScript } from "./session-port.fake";

test("238 coalesced events are authored once in batches whose silent responses fit 16 KiB", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-coalesced-cap-"));
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "coalesced-cap",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["changed"],
			burstPolicy: "coalesce",
		});
		const requests: string[][] = [];
		const responseBytes: number[] = [];
		const silentResponse = (eventIds: string[]) =>
			JSON.stringify(eventIds.map((eventId) => ({ eventId, note: "recorded", deliver: false })));
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "event-session" }),
			respond: async (_id, text) => {
				const match = text.match(/\[.*\]$/s);
				if (!match) throw new Error("prompt has no event array");
				const events = JSON.parse(match[0]) as Array<{ eventId: string }>;
				const eventIds = events.map(({ eventId }) => eventId);
				requests.push(eventIds);
				const response = silentResponse(eventIds);
				responseBytes.push(Buffer.byteLength(response, "utf8"));
				return response;
			},
		});
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		const submitted: string[] = [];
		for (let i = 0; i < 238; i++) submitted.push(propagator.submit(monitor.monitorId, "changed", { i }));
		// Even the minimum useful response exceeds the protocol cap without splitting.
		expect(Buffer.byteLength(silentResponse(submitted), "utf8")).toBeGreaterThan(16 * 1024);
		for (let attempt = 0; attempt < 400; attempt++) {
			const rows = database.monitors.eventRows();
			if (rows.length === submitted.length && rows.every((row) => row.stage === "authored_no_delivery")) break;
			await Bun.sleep(10);
		}
		await propagator.drain();

		expect(requests.length).toBeGreaterThan(1);
		for (const request of requests) expect(request.length).toBeGreaterThan(0);
		for (const bytes of responseBytes) expect(bytes).toBeLessThanOrEqual(16 * 1024);
		const handled = requests.flat();
		expect(handled).toHaveLength(238);
		expect(new Set(handled).size).toBe(238);
		expect([...handled].sort()).toEqual([...submitted].sort());
		const rows = database.monitors.eventRows();
		expect(rows).toHaveLength(238);
		for (const row of rows) {
			expect(row.stage).toBe("authored_no_delivery");
			expect(database.monitors.authoredOutput(row.event_id)).toBe("recorded");
		}
		expect(database.outbox.rows()).toHaveLength(0);
	} finally {
		await propagator?.drain();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("coalesced cron catch-up with maxSlots 160 does not skip earlier chunks as stale", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-catchup-burst-"));
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "catch-up-burst",
			trigger: { kind: "cron", schedule: "* * * * *", timezone: "UTC" },
			eventTypes: ["changed"],
			burstPolicy: "coalesce",
			overlap: "queue",
		});
		const minute = 60_000;
		const fixedNow = Math.ceil(Date.now() / minute) * minute + minute;
		const createdAt = fixedNow - 160 * minute;
		database.transaction((tx) =>
			database!.monitors.setCreatedAt(tx, monitor.monitorId, new Date(createdAt).toISOString()),
		);
		const requests: string[][] = [];
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "catch-up-session" }),
			respond: async (_id, text) => {
				const match = text.match(/\[.*\]$/s);
				if (!match) throw new Error("prompt has no event array");
				const events = JSON.parse(match[0]) as Array<{ eventId: string }>;
				requests.push(events.map(({ eventId }) => eventId));
				return JSON.stringify(events.map(({ eventId }) => ({ eventId, note: "recorded", deliver: false })));
			},
		});
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			now: () => fixedNow,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		const runtime = new MonitorRuntime({} as never, registry, propagator, {
			now: () => new Date(fixedNow),
			catchUp: { maxSlots: 160, maxAgeMs: 6 * 60 * 60 * 1000 },
		});
		await runtime.start();
		await runtime.stop();
		for (let attempt = 0; attempt < 500; attempt++) {
			const rows = database.monitors.eventRows();
			if (
				rows.length === 160 &&
				rows.every((row) => ["authored_no_delivery", "skipped", "failed_no_retry"].includes(row.stage))
			)
				break;
			await Bun.sleep(10);
		}
		await propagator.drain();
		const rows = database.monitors.eventRows();
		expect(rows).toHaveLength(160);
		expect(rows.filter((row) => row.stage === "skipped")).toEqual([]);
		expect(rows.every((row) => row.stage === "authored_no_delivery")).toBe(true);
		for (const row of rows) expect(database.monitors.authoredOutput(row.event_id)).toBe("recorded");
		expect(requests.length).toBeGreaterThan(1);
		expect(requests.flat()).toHaveLength(160);
		expect(new Set(requests.flat()).size).toBe(160);
		expect(database.outbox.rows()).toHaveLength(0);
		expect(database.core.metaKeysInRange("monitor_dispatch_group:", "monitor_dispatch_group:\uffff")).toEqual([]);
	} finally {
		await propagator?.drain();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("reconcile prunes terminal and missing dispatch-group markers", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-prune-groups-"));
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "prune-groups",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["changed"],
			burstPolicy: "serialize",
		});
		const terminalId = crypto.randomUUID();
		const missingId = crypto.randomUUID();
		database.transaction((tx) => {
			database!.monitors.eventCreate(tx, {
				eventId: terminalId,
				monitorId: monitor.monitorId,
				eventType: "changed",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			database!.monitors.eventUpdate(tx, terminalId, "skipped", "skipped-batch");
			database!.core.metaSet(`monitor_dispatch_group:${terminalId}`, "group-terminal");
			database!.core.metaSet(`monitor_dispatch_group:${missingId}`, "group-gone");
		});
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "prune-session" }),
				respond: async () => {
					throw new Error("no open event should dispatch");
				},
			}),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		await propagator.reconcile();
		await propagator.drain();
		expect(database.core.metaKeysInRange("monitor_dispatch_group:", "monitor_dispatch_group:\uffff")).toEqual([]);
	} finally {
		await propagator?.drain();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("a dispatch group still lets a newer cross-group slot supersede a stale slot", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-cross-group-"));
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "cross-group",
			trigger: { kind: "cron", schedule: "* * * * *", timezone: "UTC" },
			eventTypes: ["changed"],
			burstPolicy: "coalesce",
			overlap: "queue",
		});
		const minute = 60_000;
		const fixedNow = Math.ceil(Date.now() / minute) * minute + minute;
		const stale = crypto.randomUUID();
		const newer = crypto.randomUUID();
		database.transaction((tx) => {
			database!.monitors.setCreatedAt(tx, monitor.monitorId, new Date(fixedNow - 10 * minute).toISOString());
			for (const [eventId, slotAt] of [
				[stale, fixedNow - 2 * minute],
				[newer, fixedNow],
			] as const) {
				expect(
					database!.monitors.slotClaimWithEvent(tx, {
						monitorId: monitor.monitorId,
						slotAt: new Date(slotAt).toISOString(),
						eventId,
						eventType: "changed",
						payloadJson: "{}",
						overlap: "queue",
					}),
				).toMatchObject({ admitted: true, skippedBy: undefined });
			}
			database!.core.metaSet(`monitor_dispatch_group:${stale}`, "group-stale");
		});
		const requests: string[][] = [];
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "cross-group-session" }),
				respond: async (_id, text) => {
					const match = text.match(/\[.*\]$/s);
					if (!match) throw new Error("prompt has no event array");
					const events = JSON.parse(match[0]) as Array<{ eventId: string }>;
					requests.push(events.map(({ eventId }) => eventId));
					return JSON.stringify(events.map(({ eventId }) => ({ eventId, note: "recorded", deliver: false })));
				},
			}),
			now: () => fixedNow,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		await propagator.reconcile();
		await propagator.drain();
		expect(database.monitors.eventGet(stale)).toMatchObject({ stage: "skipped", skipped_by: newer });
		expect(database.monitors.eventGet(newer)?.stage).toBe("authored_no_delivery");
		expect(requests.flat()).toEqual([newer]);
	} finally {
		await propagator?.drain();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("coalescing past the burst cap persists one dispatch group before dispatch", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-group-formation-"));
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "group-formation",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["changed"],
			burstPolicy: "coalesce",
		});
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "formation-session" }),
				respond: async () => {
					throw new Error("timer must not fire before the assertion");
				},
			}),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		for (let i = 0; i < 32; i++) propagator.submit(monitor.monitorId, "changed", { i });
		expect(database.core.metaKeysInRange("monitor_dispatch_group:", "monitor_dispatch_group:\uffff")).toEqual([]);
		propagator.submit(monitor.monitorId, "changed", { i: 32 });
		const keys = database.core.metaKeysInRange("monitor_dispatch_group:", "monitor_dispatch_group:\uffff");
		expect(keys).toHaveLength(33);
		const groups = new Set(keys.map((key) => database!.core.metaGet(key)));
		expect(groups.size).toBe(1);
		propagator.dispose();
	} finally {
		propagator?.dispose();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("restart recovery preserves a persisted dispatch group across chunked catch-up", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-group-recovery-"));
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "group-recovery",
			trigger: { kind: "cron", schedule: "* * * * *", timezone: "UTC" },
			eventTypes: ["changed"],
			burstPolicy: "coalesce",
			overlap: "queue",
		});
		const minute = 60_000;
		const fixedNow = Math.ceil(Date.now() / minute) * minute + minute;
		const createdAt = fixedNow - 40 * minute;
		const ids = Array.from({ length: 40 }, () => crypto.randomUUID());
		database.transaction((tx) => {
			database!.monitors.setCreatedAt(tx, monitor.monitorId, new Date(createdAt).toISOString());
			for (let i = 0; i < ids.length; i++) {
				const eventId = ids[i]!;
				expect(
					database!.monitors.slotClaimWithEvent(tx, {
						monitorId: monitor.monitorId,
						slotAt: new Date(createdAt + (i + 1) * minute).toISOString(),
						eventId,
						eventType: "changed",
						payloadJson: "{}",
						overlap: "queue",
					}),
				).toMatchObject({ admitted: true, skippedBy: undefined });
			}
			for (const eventId of ids) {
				database!.core.metaSet(`monitor_dispatch_group:${eventId}`, "persisted-group");
			}
			// Model a crash after the first chunk was fenced but before later chunks ran.
			for (const eventId of ids.slice(0, 32)) {
				database!.monitors.eventUpdate(tx, eventId, "batched", "interrupted-burst");
			}
		});
		const requests: string[][] = [];
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "group-recovery-session" }),
				respond: async (_id, text) => {
					const match = text.match(/\[.*\]$/s);
					if (!match) throw new Error("prompt has no event array");
					const events = JSON.parse(match[0]) as Array<{ eventId: string }>;
					requests.push(events.map(({ eventId }) => eventId));
					return JSON.stringify(events.map(({ eventId }) => ({ eventId, note: "recorded", deliver: false })));
				},
			}),
			now: () => fixedNow,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		await propagator.reconcile();
		await propagator.drain();
		const rows = database.monitors.eventRows();
		expect(rows).toHaveLength(40);
		expect(rows.filter((row) => row.stage === "skipped")).toEqual([]);
		expect(rows.every((row) => row.stage === "authored_no_delivery")).toBe(true);
		expect(requests.flat()).toHaveLength(40);
		expect(new Set(requests.flat()).size).toBe(40);
		expect(database.core.metaKeysInRange("monitor_dispatch_group:", "monitor_dispatch_group:\uffff")).toEqual([]);
	} finally {
		await propagator?.drain();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});
