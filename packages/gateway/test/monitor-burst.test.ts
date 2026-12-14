import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DeliveryService } from "../src/delivery/delivery";
import { MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry } from "../src/monitors/registry";
import { Store } from "../src/store";
import { sessionPortFromScript } from "./session-port.fake";

test("hourly slots queued behind a stalled turn produce one newest-window report", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-"));
	const database = await Store.open(join(directory, "gateway.db"));
	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: "hourly",
		trigger: { kind: "cron", schedule: "15 * * * *", timezone: "UTC" },
		eventTypes: ["changed"],
	});
	const hour = 3_600_000;
	let now = Math.ceil(Date.now() / hour) * hour + 900_000;
	const dispatchTime = now + 3 * hour - 30_000;
	const started = Promise.withResolvers<void>();
	const release = Promise.withResolvers<void>();
	const prompts: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async () => ({ sessionId: "event-session" }),
		respond: async (_, text) => {
			prompts.push(text);
			started.resolve();
			await release.promise;
			return JSON.stringify(
				(JSON.parse(text.match(/\[.*\]$/s)![0]) as Array<{ eventId: string }>).map(({ eventId }) => ({
					eventId,
					note: "recorded",
				})),
			);
		},
	});
	const budgets: (number | undefined)[] = [];
	const request = sessionPort.request.bind(sessionPort);
	sessionPort.request = (input) => {
		budgets.push(input.maxWaitMs);
		return request(input);
	};
	const pipeline = new MonitorPropagator({
		database,
		registry,
		sessionPort,
		now: () => dispatchTime,
		memory: { enqueueExistingId() {} } as never,
		delivery: new DeliveryService(database),
		emit: () => {},
	});
	const fire = () => pipeline.submitSlot(monitor.monitorId, "changed", {}, new Date(now))!;
	try {
		fire();
		await started.promise;
		now += hour;
		const stale = fire();
		await Bun.sleep(300);
		now += hour;
		const newest = fire();
		const manual = pipeline.submit(monitor.monitorId, "changed", {});
		await Bun.sleep(300);
		const swept = database.transaction((tx) =>
			database.monitors.sweep(tx, { historyCutoff: new Date(now).toISOString(), batch: 10 }),
		);
		release.resolve();
		await pipeline.drain();
		expect(budgets).toEqual([0, 30_000, undefined]);
		expect(swept.slots).toBe(0);
		expect(prompts[2]).toContain(manual);
		expect(prompts[1]).toContain(newest);
		expect(prompts[1]).toContain(new Date(now - hour).toISOString());
		expect(database.monitors.eventGet(stale)).toMatchObject({ stage: "skipped", skipped_by: newest });
	} finally {
		release.resolve();
		await pipeline.drain();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test.each([
	["skips a never-prompted stale slot for a newer queued slot", false, false, false],
	["recovers both never-prompted slots from one catch-up batch", true, false, false],
	["waits for the last catch-up lease before recovering the batch", true, true, false],
	["keeps catch-up siblings together when a fence fails mid-claim", true, false, true],
] as const)("restart %s", async (_, sameBatch, staggered, loseFence) => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-"));
	const databasePath = join(directory, "gateway.db");
	let database: Store | undefined;
	let pipeline: MonitorPropagator | undefined;
	try {
		database = await Store.open(databasePath);
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "hourly-restart",
			trigger: { kind: "cron", schedule: "15 * * * *", timezone: "UTC" },
			eventTypes: ["changed"],
			burstPolicy: "coalesce",
			overlap: "queue",
		});
		const hour = 3_600_000;
		const staleAt = Math.ceil(Date.now() / hour) * hour + 900_000;
		let now = staleAt + hour;
		const stale = crypto.randomUUID();
		const newest = crypto.randomUUID();
		const store = database;
		store.transaction((tx) => {
			for (const [eventId, slotAt] of [
				[stale, staleAt],
				[newest, now],
			] as const) {
				expect(
					store.monitors.slotClaimWithEvent(tx, {
						monitorId: monitor.monitorId,
						slotAt: new Date(slotAt).toISOString(),
						eventId,
						eventType: "changed",
						payloadJson: "{}",
						overlap: "queue",
					}),
				).toMatchObject({ admitted: true, skippedBy: undefined });
			}
			// Model interruption after batching but before acquiring the origin and submitting a prompt.
			store.monitors.eventUpdate(tx, stale, "batched", "interrupted-batch");
			if (sameBatch) store.monitors.eventUpdate(tx, newest, "batched", "interrupted-batch");
			if (staggered) {
				expect(store.monitors.eventAcquireLease(tx, newest, "previous-process", "live", 60_000, now)).toBe(true);
			}
			expect(store.monitors.eventAcquireLease(tx, stale, "previous-process", "expired-lease", 60_000, staleAt)).toBe(
				true,
			);
		});
		database.close();
		database = undefined;
		database = await Store.open(databasePath);
		expect(database.monitors.eventGet(stale)).toMatchObject({ stage: "batched", dispatch_attempts: 0 });
		expect(database.monitors.eventLiveLeaseOwner(stale, now)).toBeUndefined();
		expect(database.core.metaGet(`monitor_authoring_turn:${stale}`)).toBeUndefined();
		expect(database.monitors.eventGet(newest)).toMatchObject({
			stage: sameBatch ? "batched" : "admitted",
			dispatch_attempts: 0,
		});
		const submitted: string[][] = [];
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "event-session" }),
			respond: async (_, text) => {
				const events = JSON.parse(text.match(/\[.*\]$/s)![0]) as Array<{ eventId: string }>;
				submitted.push(events.map(({ eventId }) => eventId));
				return JSON.stringify(events.map(({ eventId }) => ({ eventId, note: "recorded" })));
			},
		});
		const reopened = database;
		let claims = 0;
		pipeline = new MonitorPropagator({
			database,
			registry: new MonitorRegistry(database),
			fencedUpdate: (id, lease, batch, at) =>
				!(loseFence && ++claims === 2) &&
				reopened.transaction((tx) => reopened.monitors.eventFencedUpdate(tx, id, lease, "batched", batch, at)),
			sessionPort,
			now: () => now,
			memory: { enqueueExistingId() {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		await pipeline.reconcile();
		if (staggered || loseFence) {
			expect(submitted).toEqual([]);
			expect(database.monitors.eventGet(stale)).toMatchObject({
				stage: "batched",
				batch_id: "interrupted-batch",
				dispatch_attempts: loseFence ? 1 : 0,
			});
			expect(database.monitors.eventGet(newest)?.batch_id).toBe("interrupted-batch");
			now += 60_001;
			await pipeline.reconcile();
		}
		await pipeline.drain();
		expect(database.monitors.eventGet(stale)).toMatchObject(
			sameBatch ? { stage: "authored_no_delivery" } : { stage: "skipped", skipped_by: newest },
		);
		expect(submitted).toEqual(sameBatch ? [[newest, stale]] : [[newest]]);
		expect(database.monitors.eventGet(newest)).toMatchObject({ stage: "authored_no_delivery" });
	} finally {
		await pipeline?.drain();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("coalesce preserves every event identity while using one authoring turn", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-"));
	let database: Store | undefined;
	let pipeline: MonitorPropagator | undefined;
	let resolveIntentsEnqueued!: () => void;
	const intentsEnqueued = new Promise<void>((resolve) => (resolveIntentsEnqueued = resolve));
	let enqueuedIntents = 0;
	try {
		database = await Store.open(join(directory, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "burst",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["changed"],
		});
		let turns = 0;
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "event-session" }),
			respond: async (_id: string, text: string) => {
				turns++;
				return JSON.stringify(
					(JSON.parse(text.match(/\[.*\]$/s)![0]) as Array<{ eventId: string }>).map(({ eventId }) => ({
						eventId,
						note: "recorded",
					})),
				);
			},
		});
		const memory = {
			enqueue: () => crypto.randomUUID(),
			enqueueExistingId: () => {
				enqueuedIntents++;
				if (enqueuedIntents === 200) resolveIntentsEnqueued();
			},
		};
		pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: memory as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		for (let i = 0; i < 200; i++) pipeline.submit(monitor.monitorId, "changed", { i });
		await intentsEnqueued;
		await pipeline.drain();
		expect(database.monitors.eventRows().length).toBe(200);
		// Intents are now admitted atomically at the DB level: count durable rows.
		expect(database.memory.rows().length).toBe(200);
		expect(turns).toBe(1);
	} finally {
		await pipeline?.drain();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});
