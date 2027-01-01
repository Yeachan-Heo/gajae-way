import { Database } from "bun:sqlite";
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

test("unmarked interrupted catch-up burst recovers every unattempted slot without supersession", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-unmarked-recovery-"));
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "unmarked-recovery",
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
				expect(
					database!.monitors.slotClaimWithEvent(tx, {
						monitorId: monitor.monitorId,
						slotAt: new Date(createdAt + (i + 1) * minute).toISOString(),
						eventId: ids[i]!,
						eventType: "changed",
						payloadJson: "{}",
						overlap: "queue",
					}),
				).toMatchObject({ admitted: true, skippedBy: undefined });
			}
		});
		expect(database.core.metaKeysInRange("monitor_dispatch_group:", "monitor_dispatch_group:\uffff")).toEqual([]);
		const requests: string[][] = [];
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "unmarked-recovery-session" }),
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

test("legacy markerless catch-up batch survives created_at spans beyond the burst window", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-legacy-slow-batch-"));
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "legacy-slow-batch",
			trigger: { kind: "cron", schedule: "* * * * *", timezone: "UTC" },
			eventTypes: ["changed"],
			burstPolicy: "coalesce",
			overlap: "queue",
		});
		const minute = 60_000;
		const fixedNow = Math.ceil(Date.now() / minute) * minute + minute;
		const createdAt = fixedNow - 6 * minute;
		const ids = Array.from({ length: 4 }, () => crypto.randomUUID());
		database.transaction((tx) => {
			database!.monitors.setCreatedAt(tx, monitor.monitorId, new Date(createdAt).toISOString());
			for (let i = 0; i < ids.length; i++) {
				expect(
					database!.monitors.slotClaimWithEvent(tx, {
						monitorId: monitor.monitorId,
						slotAt: new Date(createdAt + (i + 1) * minute).toISOString(),
						eventId: ids[i]!,
						eventType: "changed",
						payloadJson: "{}",
						overlap: "queue",
					}),
				).toMatchObject({ admitted: true, skippedBy: undefined });
			}
		});
		// Model a slow base-version synchronous catch-up: all four slots were admitted by one
		// catch-up tick, but each per-slot admission write landed over 900 ms of wall time.
		const raw = new Database(join(directory, "gateway.db"));
		try {
			const baseAdmission = fixedNow - 90_000;
			for (const [index, eventId] of ids.entries()) {
				const admission = new Date(baseAdmission + index * 300).toISOString();
				raw.query("UPDATE monitor_events SET updated_at = ? WHERE event_id = ?").run(admission, eventId);
				raw.query("UPDATE monitor_slots SET created_at = ? WHERE event_id = ?").run(admission, eventId);
			}
		} finally {
			raw.close();
		}
		expect(database.core.metaKeysInRange("monitor_dispatch_group:", "monitor_dispatch_group:\uffff")).toEqual([]);
		const requests: string[][] = [];
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "legacy-slow-batch-session" }),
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
		expect(rows).toHaveLength(4);
		expect(rows.filter((row) => row.stage === "skipped")).toEqual([]);
		expect(rows.every((row) => row.stage === "authored_no_delivery")).toBe(true);
		expect(new Set(requests.flat())).toEqual(new Set(ids));
		expect(database.core.metaKeysInRange("monitor_dispatch_group:", "monitor_dispatch_group:\uffff")).toEqual([]);
	} finally {
		await propagator?.drain();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("slot admission persists burst membership atomically with the admitted row", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-slot-group-atomic-"));
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "slot-group-atomic",
			trigger: { kind: "cron", schedule: "* * * * *", timezone: "UTC" },
			eventTypes: ["changed"],
			burstPolicy: "coalesce",
			overlap: "queue",
		});
		const minute = 60_000;
		const fixedNow = Math.ceil(Date.now() / minute) * minute + minute;
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "atomic-session" }),
				respond: async () => {
					throw new Error("timer must not fire before the assertion");
				},
			}),
			now: () => fixedNow,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		for (let i = 0; i < 32; i++)
			expect(
				propagator.submitSlot(monitor.monitorId, "changed", { i }, new Date(fixedNow + i * minute)),
			).not.toBeNull();
		expect(database.core.metaKeysInRange("monitor_dispatch_group:", "monitor_dispatch_group:\uffff")).toEqual([]);
		const core = database.core;
		const originalMetaSet = core.metaSet.bind(core);
		let injected = false;
		core.metaSet = (key, value) => {
			if (key.startsWith("monitor_dispatch_group:")) {
				injected = true;
				throw new Error("injected dispatch-group marker failure");
			}
			originalMetaSet(key, value);
		};
		try {
			expect(() =>
				propagator!.submitSlot(monitor.monitorId, "changed", { i: 32 }, new Date(fixedNow + 32 * minute)),
			).toThrow("injected dispatch-group marker failure");
		} finally {
			core.metaSet = originalMetaSet;
		}
		expect(injected).toBe(true);
		expect(database.core.metaKeysInRange("monitor_dispatch_group:", "monitor_dispatch_group:\uffff")).toEqual([]);
		expect(database.monitors.eventRows()).toHaveLength(32);
		const admitted = propagator.submitSlot(monitor.monitorId, "changed", { i: 32 }, new Date(fixedNow + 32 * minute));
		expect(admitted).not.toBeNull();
		const keys = database.core.metaKeysInRange("monitor_dispatch_group:", "monitor_dispatch_group:\uffff");
		expect(keys).toHaveLength(33);
		expect(new Set(keys.map((key) => database!.core.metaGet(key))).size).toBe(1);
	} finally {
		propagator?.dispose();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("unmarked trailing slot attaches to its persisted catch-up group", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-partial-group-"));
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "partial-group",
			trigger: { kind: "cron", schedule: "* * * * *", timezone: "UTC" },
			eventTypes: ["changed"],
			burstPolicy: "coalesce",
			overlap: "queue",
		});
		const minute = 60_000;
		const fixedNow = Math.ceil(Date.now() / minute) * minute + minute;
		const createdAt = fixedNow - 34 * minute;
		const ids = Array.from({ length: 34 }, () => crypto.randomUUID());
		database.transaction((tx) => {
			database!.monitors.setCreatedAt(tx, monitor.monitorId, new Date(createdAt).toISOString());
			for (let i = 0; i < ids.length; i++) {
				expect(
					database!.monitors.slotClaimWithEvent(tx, {
						monitorId: monitor.monitorId,
						slotAt: new Date(createdAt + (i + 1) * minute).toISOString(),
						eventId: ids[i]!,
						eventType: "changed",
						payloadJson: "{}",
						overlap: "queue",
					}),
				).toMatchObject({ admitted: true, skippedBy: undefined });
			}
			// Simulate a crash between the 34th slot admission and its marker write.
			for (const id of ids.slice(0, 33)) database!.core.metaSet(`monitor_dispatch_group:${id}`, "persisted-group");
		});
		const requests: string[][] = [];
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "partial-group-session" }),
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
		expect(rows).toHaveLength(34);
		expect(rows.filter((row) => row.stage === "skipped")).toEqual([]);
		expect(rows.every((row) => row.stage === "authored_no_delivery")).toBe(true);
		expect(requests.flat()).toHaveLength(34);
	} finally {
		await propagator?.drain();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("reconstructed unmarked bursts still supersede each other across distinct bursts", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-distinct-bursts-"));
	const databasePath = join(directory, "gateway.db");
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	try {
		database = await Store.open(databasePath);
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "distinct-bursts",
			trigger: { kind: "cron", schedule: "* * * * *", timezone: "UTC" },
			eventTypes: ["changed"],
			burstPolicy: "coalesce",
			overlap: "queue",
		});
		const minute = 60_000;
		const fixedNow = Math.ceil(Date.now() / minute) * minute + minute;
		const createdAt = fixedNow - 5 * minute;
		const oldIds = [crypto.randomUUID(), crypto.randomUUID()];
		const newIds = [crypto.randomUUID(), crypto.randomUUID()];
		const allSlots: Array<[string, number]> = [
			[oldIds[0]!, fixedNow - 3 * minute],
			[oldIds[1]!, fixedNow - 2 * minute],
			[newIds[0]!, fixedNow - minute],
			[newIds[1]!, fixedNow],
		];
		database.transaction((tx) => {
			database!.monitors.setCreatedAt(tx, monitor.monitorId, new Date(createdAt).toISOString());
			for (const [eventId, slotAt] of allSlots) {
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
		});
		const raw = new Database(databasePath);
		try {
			// Realistic tick times: the old burst was admitted just after its newest slot,
			// and the later burst was admitted after both of its slots were due.
			const oldAdmission = new Date(fixedNow - 2 * minute + 10_000).toISOString();
			const newAdmission = new Date(fixedNow).toISOString();
			for (const eventId of oldIds) {
				raw.query("UPDATE monitor_events SET updated_at = ? WHERE event_id = ?").run(oldAdmission, eventId);
				raw.query("UPDATE monitor_slots SET created_at = ? WHERE event_id = ?").run(oldAdmission, eventId);
			}
			for (const eventId of newIds) {
				raw.query("UPDATE monitor_events SET updated_at = ? WHERE event_id = ?").run(newAdmission, eventId);
				raw.query("UPDATE monitor_slots SET created_at = ? WHERE event_id = ?").run(newAdmission, eventId);
			}
		} finally {
			raw.close();
		}
		const requests: string[][] = [];
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "distinct-bursts-session" }),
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
		for (const eventId of oldIds)
			expect(database.monitors.eventGet(eventId)).toMatchObject({ stage: "skipped", skipped_by: newIds[1] });
		for (const eventId of newIds) expect(database.monitors.eventGet(eventId)?.stage).toBe("authored_no_delivery");
		const authored = requests.flat();
		expect(new Set(authored)).toEqual(new Set(newIds));
	} finally {
		await propagator?.drain();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("unmarked partially batched catch-up ignores mutable fence timestamps", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-partial-batched-recovery-"));
	const databasePath = join(directory, "gateway.db");
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	try {
		database = await Store.open(databasePath);
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "partial-batched-recovery",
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
				expect(
					database!.monitors.slotClaimWithEvent(tx, {
						monitorId: monitor.monitorId,
						slotAt: new Date(createdAt + (i + 1) * minute).toISOString(),
						eventId: ids[i]!,
						eventType: "changed",
						payloadJson: "{}",
						overlap: "queue",
					}),
				).toMatchObject({ admitted: true, skippedBy: undefined });
			}
			// Simulate a crash after the first chunk was fenced but before later chunks ran.
			for (const eventId of ids.slice(0, 32))
				database!.monitors.eventUpdate(tx, eventId, "batched", "interrupted-burst");
		});
		const raw = new Database(databasePath);
		try {
			const admittedAt = new Date(Date.now() - 10_000).toISOString();
			const fencedAt = new Date(Date.now() + 10_000).toISOString();
			for (const eventId of ids) {
				raw.query("UPDATE monitor_slots SET created_at = ? WHERE event_id = ?").run(admittedAt, eventId);
				raw
					.query("UPDATE monitor_events SET updated_at = ? WHERE event_id = ?")
					.run(ids.slice(0, 32).includes(eventId) ? fencedAt : admittedAt, eventId);
			}
		} finally {
			raw.close();
		}
		const requests: string[][] = [];
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "partial-batched-session" }),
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
		expect(new Set(requests.flat())).toEqual(new Set(ids));
	} finally {
		await propagator?.drain();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("marked group at or below the burst cap still attaches its unmarked siblings", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-small-marked-group-"));
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "small-marked-group",
			trigger: { kind: "cron", schedule: "* * * * *", timezone: "UTC" },
			eventTypes: ["changed"],
			burstPolicy: "coalesce",
			overlap: "queue",
		});
		const minute = 60_000;
		const fixedNow = Math.ceil(Date.now() / minute) * minute + minute;
		const createdAt = fixedNow - 4 * minute;
		const ids = Array.from({ length: 4 }, () => crypto.randomUUID());
		database.transaction((tx) => {
			database!.monitors.setCreatedAt(tx, monitor.monitorId, new Date(createdAt).toISOString());
			for (let i = 0; i < ids.length; i++) {
				expect(
					database!.monitors.slotClaimWithEvent(tx, {
						monitorId: monitor.monitorId,
						slotAt: new Date(createdAt + (i + 1) * minute).toISOString(),
						eventId: ids[i]!,
						eventType: "changed",
						payloadJson: "{}",
						overlap: "queue",
					}),
				).toMatchObject({ admitted: true, skippedBy: undefined });
			}
			for (const id of ids.slice(0, 3)) database!.core.metaSet(`monitor_dispatch_group:${id}`, "small-group");
		});
		const requests: string[][] = [];
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "small-marked-group-session" }),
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
		expect(rows).toHaveLength(4);
		expect(rows.filter((row) => row.stage === "skipped")).toEqual([]);
		expect(rows.every((row) => row.stage === "authored_no_delivery")).toBe(true);
		expect(new Set(requests.flat())).toEqual(new Set(ids));
	} finally {
		await propagator?.drain();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("adjacent unmarked slot attaches to a lone marked catch-up sibling", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-adjacent-marked-"));
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	try {
		database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "adjacent-marked",
			trigger: { kind: "cron", schedule: "* * * * *", timezone: "UTC" },
			eventTypes: ["changed"],
			burstPolicy: "coalesce",
			overlap: "queue",
		});
		const minute = 60_000;
		const fixedNow = Math.ceil(Date.now() / minute) * minute + minute;
		const createdAt = fixedNow - 3 * minute;
		const markedId = crypto.randomUUID();
		const unmarkedId = crypto.randomUUID();
		database.transaction((tx) => {
			database!.monitors.setCreatedAt(tx, monitor.monitorId, new Date(createdAt).toISOString());
			for (const [eventId, slotAt] of [
				[markedId, fixedNow - 2 * minute],
				[unmarkedId, fixedNow - minute],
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
			database!.core.metaSet(`monitor_dispatch_group:${markedId}`, "lone-group");
		});
		const requests: string[][] = [];
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "adjacent-marked-session" }),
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
		expect(rows).toHaveLength(2);
		expect(rows.filter((row) => row.stage === "skipped")).toEqual([]);
		expect(rows.every((row) => row.stage === "authored_no_delivery")).toBe(true);
		expect(new Set(requests.flat())).toEqual(new Set([markedId, unmarkedId]));
	} finally {
		await propagator?.drain();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("a genuinely later markerless slot supersedes reconstructed legacy rows", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-close-bursts-"));
	const databasePath = join(directory, "gateway.db");
	let database: Store | undefined;
	let propagator: MonitorPropagator | undefined;
	try {
		database = await Store.open(databasePath);
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "close-bursts",
			trigger: { kind: "cron", schedule: "* * * * *", timezone: "UTC" },
			eventTypes: ["changed"],
			burstPolicy: "coalesce",
			overlap: "queue",
		});
		const minute = 60_000;
		const fixedNow = Math.ceil(Date.now() / minute) * minute + minute;
		const createdAt = fixedNow - 5 * minute;
		const oldIds = [crypto.randomUUID(), crypto.randomUUID()];
		const newId = crypto.randomUUID();
		const allSlots: Array<[string, number]> = [
			[oldIds[0]!, fixedNow - 3 * minute],
			[oldIds[1]!, fixedNow - 2 * minute],
			[newId, fixedNow - minute],
		];
		database.transaction((tx) => {
			database!.monitors.setCreatedAt(tx, monitor.monitorId, new Date(createdAt).toISOString());
			for (const [eventId, slotAt] of allSlots) {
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
		});
		const raw = new Database(databasePath);
		try {
			// The old burst was admitted just after its newest slot; the later slot was
			// scheduled and admitted after that legacy batch was already open.
			const anchor = fixedNow - 2 * minute + 10_000;
			raw
				.query("UPDATE monitor_events SET updated_at = ? WHERE event_id = ?")
				.run(new Date(anchor).toISOString(), oldIds[0]!);
			raw
				.query("UPDATE monitor_events SET updated_at = ? WHERE event_id = ?")
				.run(new Date(anchor + 100).toISOString(), oldIds[1]!);
			raw
				.query("UPDATE monitor_events SET updated_at = ? WHERE event_id = ?")
				.run(new Date(fixedNow).toISOString(), newId);
			raw
				.query("UPDATE monitor_slots SET created_at = ? WHERE event_id = ?")
				.run(new Date(anchor).toISOString(), oldIds[0]!);
			raw
				.query("UPDATE monitor_slots SET created_at = ? WHERE event_id = ?")
				.run(new Date(anchor + 100).toISOString(), oldIds[1]!);
			raw
				.query("UPDATE monitor_slots SET created_at = ? WHERE event_id = ?")
				.run(new Date(fixedNow).toISOString(), newId);
		} finally {
			raw.close();
		}
		const requests: string[][] = [];
		propagator = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "close-bursts-session" }),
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
		for (const eventId of oldIds)
			expect(database.monitors.eventGet(eventId)).toMatchObject({ stage: "skipped", skipped_by: newId });
		expect(database.monitors.eventGet(newId)?.stage).toBe("authored_no_delivery");
		expect(new Set(requests.flat())).toEqual(new Set([newId]));
	} finally {
		await propagator?.drain();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});
