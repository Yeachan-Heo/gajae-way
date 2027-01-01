import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DeliveryService } from "../src/delivery/delivery";
import { MAX_BURST_EVENTS_PER_TURN, MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry } from "../src/monitors/registry";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, sessionPortFromScript } from "./session-port.fake";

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
					deliver: true,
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
	["skips a never-prompted stale slot for a newer queued slot", false, false, false, false],
	["skips a base-pruned pointerless stale slot for a newer queued slot", false, false, false, true],
	["recovers both never-prompted slots from one catch-up batch", true, false, false, false],
	["recovers both base-pruned pointerless slots from one catch-up batch", true, false, false, true],
	["waits for the last catch-up lease before recovering the batch", true, true, false, false],
	["keeps catch-up siblings together when a fence fails mid-claim", true, false, true, false],
] as const)("restart %s", async (_, sameBatch, staggered, loseFence, pruneSlots) => {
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
		const reopened = database;
		expect(reopened.monitors.eventGet(stale)).toMatchObject({ stage: "batched", dispatch_attempts: 0 });
		expect(reopened.monitors.eventLiveLeaseOwner(stale, now)).toBeUndefined();
		expect(reopened.core.metaGet(`monitor_authoring_turn:${stale}`)).toBeUndefined();
		expect(reopened.monitors.eventGet(newest)).toMatchObject({
			stage: sameBatch ? "batched" : "admitted",
			dispatch_attempts: 0,
		});
		if (pruneSlots) reopened.transaction((tx) => reopened.monitors.slotsDelete(tx, monitor.monitorId));
		const submitted: string[][] = [];
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "event-session" }),
			respond: async (_, text) => {
				const events = JSON.parse(text.match(/\[.*\]$/s)![0]) as Array<{ eventId: string }>;
				submitted.push(events.map(({ eventId }) => eventId));
				return JSON.stringify(events.map(({ eventId }) => ({ eventId, note: "recorded", deliver: true })));
			},
		});
		let claims = 0;
		pipeline = new MonitorPropagator({
			database: reopened,
			registry: new MonitorRegistry(reopened),
			fencedUpdate: (tx, id, lease, batch, at) =>
				!(loseFence && ++claims === 2) && reopened.monitors.eventFencedUpdate(tx, id, lease, "batched", batch, at),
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

test("initial catch-up fences publish together and legacy mixed batches recover separately", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-"));
	const path = join(directory, "gateway.db");
	const database = await Store.open(path);
	const reader = await Store.open(path);
	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: "legacy",
		trigger: { kind: "cron", schedule: "* * * * *" },
		eventTypes: ["changed"],
		overlap: "queue",
	});
	const now = Math.ceil(Date.now() / 60000) * 60000 + 60000;
	const sessionPort = sessionPortFromScript({
		bind: async () => ({ sessionId: "event-session" }),
		respond: async (_, text) =>
			JSON.stringify(events(text).map(({ eventId }) => ({ eventId, note: "recorded", deliver: true }))),
	});
	function events(text: string) {
		return JSON.parse(text.match(/\[.*\]$/s)![0]) as Array<{ eventId: string }>;
	}
	const calls: { ids: string[]; budget?: number }[] = [];
	const request = sessionPort.request.bind(sessionPort);
	sessionPort.request = (input) => {
		calls.push({ ids: events(input.text).map((e) => e.eventId), budget: input.maxWaitMs });
		return request(input);
	};
	const visible: string[] = [];
	let firstId: string | undefined;
	const pipeline = new MonitorPropagator({
		database,
		registry,
		sessionPort,
		now: () => now,
		fencedUpdate: (tx, id, lease, batch, at) => {
			const ok = database.monitors.eventFencedUpdate(tx, id, lease, "batched", batch, at);
			firstId ??= id;
			visible.push(reader.monitors.eventGet(firstId)!.stage);
			return ok;
		},
		memory: { enqueueExistingId() {} } as never,
		delivery: new DeliveryService(database),
		emit: () => {},
	});
	try {
		const fire = (at: number) => pipeline.submitSlot(monitor.monitorId, "changed", {}, new Date(at))!;
		fire(now - 60000);
		fire(now);
		await pipeline.reconcile();
		expect(calls).toHaveLength(0);
		await Bun.sleep(350);
		expect(visible).toEqual(["admitted", "admitted"]);
		expect(calls[0]?.ids).toHaveLength(2);
		const manual = crypto.randomUUID();
		const scheduled = crypto.randomUUID();
		database.transaction((tx) => {
			const event = { monitorId: monitor.monitorId, eventType: "changed", payloadJson: "{}" };
			database.monitors.slotClaimWithEvent(tx, {
				...event,
				eventId: scheduled,
				slotAt: new Date(now + 60000).toISOString(),
				overlap: "queue",
			});
			database.monitors.eventCreate(tx, { ...event, eventId: manual, firedAt: new Date(now + 120001).toISOString() });
			for (const id of [manual, scheduled]) database.monitors.eventUpdate(tx, id, "batched", "legacy");
			database.monitors.slotsDelete(tx, monitor.monitorId);
		});
		await pipeline.reconcile();
		expect(calls.slice(1)).toContainEqual({ ids: [scheduled], budget: 120000 });
		expect(calls.slice(1)).toContainEqual({ ids: [manual], budget: undefined });
	} finally {
		await pipeline.drain();
		reader.close();
		database.close();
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
						deliver: true,
					})),
				);
			},
		});
		const memory = {
			enqueue: () => crypto.randomUUID(),
			enqueueExistingId: () => {
				enqueuedIntents++;
				if (enqueuedIntents === MAX_BURST_EVENTS_PER_TURN) resolveIntentsEnqueued();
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
		for (let i = 0; i < MAX_BURST_EVENTS_PER_TURN; i++) pipeline.submit(monitor.monitorId, "changed", { i });
		await intentsEnqueued;
		await pipeline.drain();
		expect(database.monitors.eventRows().length).toBe(MAX_BURST_EVENTS_PER_TURN);
		// Intents are now admitted atomically at the DB level: count durable rows.
		expect(database.memory.rows().length).toBe(MAX_BURST_EVENTS_PER_TURN);
		expect(turns).toBe(1);
	} finally {
		await pipeline?.drain();
		database?.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("a pre-send attach timeout pointer is retired so a newer admitted slot supersedes it", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-"));
	const database = await Store.open(join(directory, "gateway.db"));
	const prompts: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async () => ({ sessionId: "event-session" }),
		respond: async (_, text) => {
			prompts.push(text);
			return JSON.stringify(
				(JSON.parse(text.match(/\[.*\]$/s)![0]) as Array<{ eventId: string }>).map(({ eventId }) => ({
					eventId,
					note: "recorded",
					deliver: true,
				})),
			);
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: "attach-timeout",
		trigger: { kind: "cron", schedule: "15 * * * *", timezone: "UTC" },
		eventTypes: ["changed"],
		burstPolicy: "coalesce",
		overlap: "queue",
	});
	const hour = 3_600_000;
	const staleAt = Math.ceil(Date.now() / hour) * hour + 900_000;
	const now = staleAt + hour;
	const stale = crypto.randomUUID();
	const newest = crypto.randomUUID();
	const priorOpRef = crypto.randomUUID();
	database.transaction((tx) => {
		for (const [eventId, slotAt] of [
			[stale, staleAt],
			[newest, now],
		] as const) {
			expect(
				database.monitors.slotClaimWithEvent(tx, {
					monitorId: monitor.monitorId,
					slotAt: new Date(slotAt).toISOString(),
					eventId,
					eventType: "changed",
					payloadJson: "{}",
					overlap: "queue",
				}),
			).toMatchObject({ admitted: true, skippedBy: undefined });
		}
		database.core.metaSet(
			`monitor_authoring_turn:${stale}`,
			JSON.stringify({ sessionId: "event-session", opRef: priorOpRef, eventIds: [stale] }),
		);
		database.monitors.failureRecord(tx, stale, "session_busy", "attach timeout before prompt send", {
			sessionId: "event-session",
			opRef: priorOpRef,
		});
		database.monitors.eventUpdate(tx, stale, "failed", "attach-timeout");
	});
	const pipeline = new MonitorPropagator({
		database,
		registry,
		sessionPort,
		memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
		delivery: new DeliveryService(database),
		emit: () => {},
		now: () => now,
	});
	try {
		await pipeline.reconcile();
		await pipeline.drain();
		expect(prompts).toHaveLength(1);
		expect(prompts[0]).toContain(newest);
		expect(prompts[0]).not.toContain(stale);
		expect(database.monitors.eventGet(stale)).toMatchObject({ stage: "skipped", skipped_by: newest });
		expect(database.monitors.eventGet(newest)?.stage).toBe("authored_no_delivery");
		expect(database.core.metaGet(`monitor_authoring_turn:${stale}`)).toBeUndefined();
	} finally {
		await pipeline.drain();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("a cron period longer than the timer limit warns once in bounded chunks", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-"));
	const database = await Store.open(join(directory, "gateway.db"));
	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: "yearly",
		trigger: { kind: "cron", schedule: "0 0 1 1 *", timezone: "UTC" },
		eventTypes: ["changed"],
	});
	// The store stamps rows with the wall clock, so the injected clock must stay ahead of it.
	const now = Date.UTC(new Date().getUTCFullYear() + 1, 0, 1) + 1_000;
	const started = Promise.withResolvers<void>();
	const release = Promise.withResolvers<void>();
	const sessionPort = sessionPortFromScript({
		bind: async () => ({ sessionId: "event-session" }),
		respond: async (_, text) => {
			started.resolve();
			await release.promise;
			return JSON.stringify(
				(JSON.parse(text.match(/\[.*\]$/s)![0]) as Array<{ eventId: string }>).map(({ eventId }) => ({
					eventId,
					note: "recorded",
					deliver: true,
				})),
			);
		},
	});
	const pipeline = new MonitorPropagator({
		database,
		registry,
		sessionPort,
		memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
		delivery: new DeliveryService(database),
		emit: () => {},
		now: () => now,
	});
	const callbacks: Array<() => void> = [];
	const delays: number[] = [];
	const fakeTimer = { unref: () => fakeTimer, ref: () => fakeTimer } as unknown as ReturnType<typeof setTimeout>;
	const originalSetTimeout = globalThis.setTimeout;
	const originalWarn = console.warn;
	const warnings: string[] = [];
	try {
		console.warn = (...args: unknown[]) => warnings.push(args.map(String).join(" "));
		globalThis.setTimeout = ((handler: Parameters<typeof setTimeout>[0], delay?: number, ...args: unknown[]) => {
			if (delay !== undefined && delay > 1_000_000) {
				delays.push(delay);
				callbacks.push(() => {
					if (typeof handler === "function") handler(...args);
				});
				return fakeTimer;
			}
			return originalSetTimeout(handler, delay, ...args);
		}) as typeof setTimeout;
		pipeline.submitSlot(monitor.monitorId, "changed", {}, new Date(now));
		await started.promise;
		let guard = 0;
		while (callbacks.length && guard++ < 30) callbacks.shift()!();
		expect(guard).toBeGreaterThan(1);
		expect(delays[0]).toBe(2_147_483_647);
		expect(delays.every((delay) => delay <= 2_147_483_647)).toBe(true);
		expect(warnings.filter((warning) => warning.includes("monitor_origin_blocked"))).toHaveLength(1);
	} finally {
		console.warn = originalWarn;
		globalThis.setTimeout = originalSetTimeout;
		release.resolve();
		await pipeline.drain();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});
