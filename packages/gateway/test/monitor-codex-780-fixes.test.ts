import { expect, spyOn, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { ChatMessagePayload } from "@gajae-gateway/protocol";
import { DeliveryService } from "../src/delivery/delivery";
import { MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry } from "../src/monitors/registry";
import { GjcCliUnavailableError } from "../src/orchestrator/broker";
import type { SessionPort } from "../src/orchestrator/session-port";
import { Store } from "../src/store";
import { MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS, MONITOR_EVENT_MAX_OPEN_AGE_MS } from "../src/store/groups/monitors";

async function reviewFixture(burstPolicy: "serialize" | "coalesce" = "serialize", overlap: "queue" | "skip" = "queue") {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-review-"));
	const database = await Store.open(join(home, "gateway.db"));
	const registry = new MonitorRegistry(database);
	const instruction = "Inspect each event and report new evidence.";
	const monitor = registry.add({
		name: "review-regressions",
		trigger: { kind: "cron", schedule: "* * * * *" },
		eventTypes: ["test.review"],
		instruction,
		burstPolicy,
		overlap,
	});
	const delivered: ChatMessagePayload[] = [];
	const control = { response: "failure", failBind: false, silent: new Set<string>() };
	const boundOrigins: string[] = [];
	const sessionPort: Partial<SessionPort> = {
		bind: async (input) => {
			if (control.failBind) throw new Error("test bind failure before authoring");
			boundOrigins.push(input.originKey);
			const sessionId = `session-${input.originKey}-${input.epoch}`;
			database.transaction((tx) => database.bindings.bindAtEpoch(tx, input.originKey, sessionId, input.epoch));
			return {
				sessionId,
				originKey: input.originKey,
				epoch: input.epoch,
				repo: input.repo,
				startupModelApplied: false,
			};
		},
		request: async (input) =>
			({
				receipt: { sessionId: input.sessionId, operationRef: input.opRef },
				assistant: {
					text: JSON.stringify(
						[...input.text.matchAll(/"eventId":"([^"]+)"/g)].map((match) => ({
							eventId: match[1],
							note: control.silent.has(match[1] ?? "")
								? "[SILENT]"
								: control.response === "failure"
									? instruction
									: "The monitor found new deployment evidence.",
						})),
					),
				},
			}) as never,
		runExclusive: async (_, fn) => fn(),
	};
	const createPipeline = (now?: () => number) =>
		new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPort as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			repo: join(home, "workspace"),
			model: undefined,
			serviceTier: undefined,
			ownerTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "test-owner" } },
			deliver: (payload) => delivered.push(payload),
			now,
		});
	const pipeline = createPipeline();
	return {
		database,
		registry,
		monitor,
		pipeline,
		createPipeline,
		control,
		delivered,
		boundOrigins,
		alerts: () => delivered.filter((payload) => payload.text.includes("[monitor escalation]")),
		waitFor: async (eventId: string, stage: string) => {
			for (let attempt = 0; attempt < 200; attempt++) {
				if (database.monitors.eventGet(eventId)?.stage === stage) return;
				await Bun.sleep(10);
			}
			expect(database.monitors.eventGet(eventId)?.stage).toBe(stage);
		},
		close: async () => {
			await pipeline.drain();
			database.close();
			await rm(home, { recursive: true, force: true });
		},
	};
}

test("a stale escalation read cannot overwrite a concurrent winner or enqueue a duplicate", async () => {
	const f = await reviewFixture();
	const get = f.database.core.metaGet.bind(f.database.core);
	const read = spyOn(f.database.core, "metaGet");
	try {
		const id = await f.pipeline.submitAwaitable(f.monitor.monitorId, "test.review", {});
		const origin = f.database.monitors.eventGet(id)?.session_origin_key;
		const key = `monitor_escalation:${origin}:${f.monitor.monitorId}:epoch=0`;
		await f.pipeline.submitAwaitable(f.monitor.monitorId, "test.review", {});
		const winner = JSON.stringify({ eventId: id });
		let raced = false;
		read.mockImplementation((name) => {
			const value = get(name);
			if (name === key && !raced) {
				raced = true;
				f.database.core.metaSet(key, winner);
			}
			return value;
		});
		await f.pipeline.submitAwaitable(f.monitor.monitorId, "test.review", {});
		expect(raced).toBe(true);
		expect(get(key)).toBe(winner);
		expect(f.alerts()).toHaveLength(0);
		expect(f.database.outbox.list({})).toHaveLength(0);
	} finally {
		read.mockRestore();
		await f.close();
	}
});

for (const failure of ["contract", "retry exhaustion"] as const) {
	test(`reconcile retries a failed ${failure} escalation without another fire`, async () => {
		const f = await reviewFixture();
		const enqueue = spyOn(f.database.outbox, "enqueue");
		try {
			for (let i = 0; i < 2; i++) await f.pipeline.submitAwaitable(f.monitor.monitorId, "test.review", {});
			expect(f.database.monitors.pendingExpiredEscalations()).toEqual([]);
			enqueue.mockImplementationOnce(() => {
				throw new Error("outbox unavailable");
			});
			f.control.failBind = failure === "retry exhaustion";
			const id = await f.pipeline.submitAwaitable(f.monitor.monitorId, "test.review", {});
			if (failure === "retry exhaustion") {
				expect(f.database.monitors.eventGet(id)?.stage).toBe("failed");
				f.database.transaction((tx) => {
					while (f.database.monitors.eventDispatchAttempts(id) < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS)
						f.database.monitors.eventIncrementAttempts(tx, id);
				});
				await f.pipeline.reconcile();
				expect(f.database.monitors.eventGet(id)?.stage).toBe("failed_no_retry");
			} else expect(f.database.monitors.eventGet(id)?.stage).toBe("contract_unmet");
			expect(f.alerts()).toHaveLength(0);
			expect(f.database.monitors.pendingExpiredEscalations()).toEqual([id]);
			await f.pipeline.reconcile();
			expect(f.database.monitors.pendingExpiredEscalations()).toEqual([]);
			expect(f.alerts()).toHaveLength(1);
			await f.pipeline.reconcile();
			expect(f.database.outbox.list({})).toHaveLength(1);
		} finally {
			enqueue.mockRestore();
			await f.close();
		}
	});
}

test("fresh pipeline reconciles stale reaping escalations after an outbox outage exactly once", async () => {
	const f = await reviewFixture();
	const enqueue = spyOn(f.database.outbox, "enqueue");
	const pipelines: MonitorPropagator[] = [];
	try {
		const events = ["stale-review-0", "stale-review-1", "stale-review-2"];
		const origin = `monitor/eventtype/test.review/parent=${f.monitor.monitorId}`;
		f.database.transaction((tx) => {
			for (const eventId of events) {
				f.database.monitors.eventCreate(tx, {
					eventId,
					monitorId: f.monitor.monitorId,
					eventType: "test.review",
					sessionOriginKey: origin,
					payloadJson: "{}",
					firedAt: new Date().toISOString(),
				});
			}
		});
		const now = Date.now() + MONITOR_EVENT_MAX_OPEN_AGE_MS + 1_000;
		const reaper = f.createPipeline(() => now);
		pipelines.push(reaper);
		enqueue.mockImplementation(() => {
			throw new Error("outbox unavailable during stale reaping");
		});
		expect(reaper.reapStale()).toBe(3);
		for (const id of events) {
			expect(f.database.monitors.eventGet(id)?.stage).toBe("failed_no_retry");
			expect(f.database.monitors.failure(id)?.code).toBe("stale_open_event");
		}
		expect(f.alerts()).toHaveLength(0);
		expect(f.database.outbox.list({})).toHaveLength(0);
		expect(f.database.monitors.pendingExpiredEscalations().sort()).toEqual(events);
		await reaper.drain();
		enqueue.mockRestore();
		const recovered = f.createPipeline(() => now);
		pipelines.push(recovered);
		await recovered.reconcile();
		expect(f.alerts()).toHaveLength(1);
		expect(f.database.outbox.list({})).toHaveLength(1);
		expect(f.database.monitors.pendingExpiredEscalations()).toEqual([]);
		await recovered.reconcile();
		expect(f.alerts()).toHaveLength(1);
		expect(f.database.outbox.list({})).toHaveLength(1);
		expect(f.database.monitors.pendingExpiredEscalations()).toEqual([]);
	} finally {
		enqueue.mockRestore();
		for (const pipeline of pipelines) await pipeline.drain();
		await f.close();
	}
});

for (const scenario of [
	"immediately",
	"after callback outbox failure and reconcile",
	"after history pruning",
] as const) {
	test(`delayed delivery acknowledgment escalates the already-thresholded newer streak ${scenario}`, async () => {
		const callbackFailure = scenario === "after callback outbox failure and reconcile";
		const f = await reviewFixture();
		const enqueue = spyOn(f.database.outbox, "enqueue");
		try {
			for (let i = 0; i < 3; i++) await f.pipeline.submitAwaitable(f.monitor.monitorId, "test.review", {});
			expect(f.alerts()).toHaveLength(1);
			if (scenario === "after history pruning") {
				const swept = f.database.transaction((tx) =>
					f.database.monitors.sweep(tx, { historyCutoff: "9999-01-01T00:00:00.000Z", batch: 10 }),
				);
				expect(swept.events).toBe(3);
			}
			f.control.response = "success";
			const recovered = await f.pipeline.submitAwaitable(f.monitor.monitorId, "test.review", {});
			const turnId = f.database.monitors.eventGet(recovered)?.batch_id;
			const delivery = f.delivered.find((payload) => payload.turnId === turnId);
			if (!delivery?.deliveryId) throw new Error("missing recovery delivery");
			f.control.response = "failure";
			for (let i = 0; i < 3; i++) await f.pipeline.submitAwaitable(f.monitor.monitorId, "test.review", {});
			expect(f.alerts()).toHaveLength(1);
			const origin = f.database.monitors.eventGet(recovered)?.session_origin_key;
			const key = `monitor_escalation:${origin}:${f.monitor.monitorId}:epoch=0`;
			expect(f.database.core.metaGet(key)).toBeDefined();
			expect(f.database.monitors.pendingExpiredEscalations()).toEqual([]);
			f.database.transaction((tx) => {
				f.database.outbox.confirm(tx, delivery.deliveryId!);
				f.database.monitors.settleForTurn(tx, delivery.turnId, "delivered");
			});
			expect(f.database.core.metaGet(key)).toBeUndefined();
			expect(f.database.monitors.pendingExpiredEscalations()).toEqual([recovered]);
			const outboxCount = f.database.outbox.list({}).length;
			if (callbackFailure) {
				enqueue.mockImplementationOnce(() => {
					throw new Error("outbox unavailable during delivery acknowledgment");
				});
			}
			f.pipeline.deliveryConfirmed(delivery.turnId);
			if (callbackFailure) {
				expect(f.alerts()).toHaveLength(1);
				expect(f.database.core.metaGet(key)).toBeUndefined();
				expect(f.database.monitors.pendingExpiredEscalations()).toEqual([recovered]);
				expect(f.database.outbox.list({})).toHaveLength(outboxCount);
				await f.pipeline.reconcile();
			}
			expect(f.alerts()).toHaveLength(2);
			expect(f.database.core.metaGet(key)).toBeDefined();
			expect(f.database.monitors.pendingExpiredEscalations()).toEqual([]);
			expect(f.database.outbox.list({})).toHaveLength(outboxCount + 1);
			f.pipeline.deliveryConfirmed(delivery.turnId);
			await f.pipeline.reconcile();
			expect(f.alerts()).toHaveLength(2);
			expect(f.database.monitors.pendingExpiredEscalations()).toEqual([]);
			expect(f.database.outbox.list({})).toHaveLength(outboxCount + 1);
		} finally {
			enqueue.mockRestore();
			await f.close();
		}
	});
}

test("confirmation splitting a streak before outbox claim prevents a stale alert", async () => {
	const f = await reviewFixture();
	const get = f.database.core.metaGet.bind(f.database.core);
	const read = spyOn(f.database.core, "metaGet");
	try {
		const submit = () => f.pipeline.submitAwaitable(f.monitor.monitorId, "test.review", {});
		await submit();
		await submit();
		f.control.response = "success";
		const recovery = f.database.monitors.eventGet(await submit());
		const delivery = f.delivered.find((entry) => entry.turnId === recovery?.batch_id);
		if (!delivery?.deliveryId) throw new Error("missing recovery delivery");
		const { deliveryId, turnId } = delivery;
		f.control.response = "failure";
		let confirmed = false;
		read.mockImplementation((key) => {
			if (!confirmed && key.startsWith("monitor_escalation:")) {
				confirmed = true;
				f.database.transaction((tx) => {
					f.database.outbox.confirm(tx, deliveryId);
					f.database.monitors.settleForTurn(tx, turnId, "delivered");
				});
			}
			return get(key);
		});
		await submit();
		expect(confirmed).toBe(true);
		expect(f.alerts()).toHaveLength(0);
		await submit();
		expect(f.alerts()).toHaveLength(0);
		await submit();
		expect(f.alerts()).toHaveLength(1);
	} finally {
		read.mockRestore();
		await f.close();
	}
});

test("a silent retry that establishes recovery reevaluates an older escalated marker", async () => {
	const f = await reviewFixture();
	const enqueue = spyOn(f.database.outbox, "enqueue");
	try {
		const submit = () => f.pipeline.submitAwaitable(f.monitor.monitorId, "test.review", {});
		for (let i = 0; i < 3; i++) await submit();
		expect(f.alerts()).toHaveLength(1);
		const origin = f.database.monitors.eventGet(
			f.database.monitors.eventRows(f.monitor.monitorId, "newest", false, 1)[0]!.event_id,
		)?.session_origin_key;
		if (!origin) throw new Error("missing event origin");
		const key = `monitor_escalation:${origin}:${f.monitor.monitorId}:epoch=0`;
		expect(f.database.core.metaGet(key)).toBeDefined();

		f.control.failBind = true;
		const retried = await submit();
		expect(f.database.monitors.eventGet(retried)?.stage).toBe("failed");
		f.control.failBind = false;
		for (let i = 0; i < 3; i++) await submit();
		expect(f.alerts()).toHaveLength(1);
		expect(f.database.monitors.pendingExpiredEscalations()).toEqual([]);

		f.control.silent.add(retried);
		enqueue.mockImplementationOnce(() => {
			throw new Error("outbox unavailable during silent recovery");
		});
		f.pipeline.retry(retried);
		await f.waitFor(retried, "authored_no_delivery");
		expect(f.alerts()).toHaveLength(1);
		expect(f.database.monitors.pendingExpiredEscalations()).toEqual([retried]);
		await f.pipeline.reconcile();
		expect(f.alerts()).toHaveLength(2);
		expect(f.database.monitors.pendingExpiredEscalations()).toEqual([]);
		expect(f.database.core.metaGet(key)).toBeDefined();
		await f.pipeline.reconcile();
		expect(f.alerts()).toHaveLength(2);
	} finally {
		enqueue.mockRestore();
		await f.close();
	}
});

test("coalescing separates captured origins across an eventTypes update", async () => {
	const f = await reviewFixture("coalesce");
	try {
		f.control.response = "success";
		const first = f.pipeline.submit(f.monitor.monitorId, "test.review", {});
		f.registry.update({ monitorId: f.monitor.monitorId, eventTypes: ["test.other"] });
		const second = f.pipeline.submit(f.monitor.monitorId, "test.review", {});
		expect(f.database.monitors.eventGet(first)?.session_origin_key).not.toBe(
			f.database.monitors.eventGet(second)?.session_origin_key,
		);
		await f.waitFor(first, "authored");
		await f.waitFor(second, "authored");
		expect(new Set(f.boundOrigins).size).toBe(2);
	} finally {
		await f.close();
	}
});

test("contract failures escalate under their admission epoch after a pre-dispatch rotation", async () => {
	const f = await reviewFixture("coalesce");
	try {
		const events = Array.from({ length: 3 }, () => f.pipeline.submit(f.monitor.monitorId, "test.review", {}));
		const origin = f.database.monitors.eventGet(events[0]!)?.session_origin_key;
		if (!origin) throw new Error("missing event origin");
		f.database.transaction((tx) => f.database.bindings.rotateEpoch(tx, origin));
		for (const id of events) {
			await f.waitFor(id, "contract_unmet");
			expect(f.database.monitors.eventGet(id)?.escalation_epoch).toBe(0);
		}
		expect(f.database.bindings.getSessionRecord(origin)?.epoch).toBe(1);
		expect(f.alerts()).toHaveLength(1);
		expect(f.database.core.metaGet(`monitor_escalation:${origin}:${f.monitor.monitorId}:epoch=0`)).toBeDefined();
	} finally {
		await f.close();
	}
});

test("slot admission uses the exact creation boundary returned by add even across a delayed insert", async () => {
	const f = await reviewFixture();
	const insert = f.database.monitors.create.bind(f.database.monitors);
	const delayed = spyOn(f.database.monitors, "create").mockImplementation((tx, row) => {
		Bun.sleepSync(5);
		return insert(tx, row);
	});
	try {
		const monitor = f.registry.add({
			name: "delayed-insert",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.review"],
			burstPolicy: "serialize",
		});
		const boundary = Date.parse(monitor.createdAt);
		expect(f.pipeline.submitSlot(monitor.monitorId, "test.review", {}, new Date(boundary - 1))).toBeNull();
		expect(f.pipeline.submitSlot(monitor.monitorId, "test.review", {}, new Date(boundary))).toBeString();
		expect(f.registry.get(monitor.monitorId)?.createdAt).toBe(monitor.createdAt);
	} finally {
		delayed.mockRestore();
		await f.close();
	}
});

for (const admission of ["submit", "slot"] as const) {
	test(`superseded pre-authoring failures escalate after ${admission} admission`, async () => {
		const f = await reviewFixture("serialize", "skip");
		try {
			f.control.failBind = true;
			const events: string[] = [];
			for (let i = 0; i < 4; i++) {
				const id =
					admission === "submit"
						? f.pipeline.submit(f.monitor.monitorId, "test.review", {})
						: f.pipeline.submitSlot(
								f.monitor.monitorId,
								"test.review",
								{},
								new Date(Date.parse(f.monitor.createdAt) + i * 60_000),
							);
				if (!id) throw new Error("slot was not admitted");
				events.push(id);
				await f.waitFor(id, "failed");
			}
			for (const id of events.slice(0, 3)) expect(f.database.monitors.eventGet(id)?.stage).toBe("failed_no_retry");
			expect(f.alerts()).toHaveLength(1);
			expect(f.database.monitors.pendingExpiredEscalations()).toEqual([]);
		} finally {
			await f.close();
		}
	});
}

test("fix #1: epoch rotation is persisted before rebind attempt (issue #780, codex finding #1)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-epoch-persist-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "epoch-persist-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.epoch_persist"],
			burstPolicy: "serialize",
		});

		let bindAttempts = 0;
		const attemptedEpochs: number[] = [];
		const sessionPort: Partial<SessionPort> = {
			bind: async (input) => {
				bindAttempts++;
				attemptedEpochs.push(input.epoch);
				// First 3 attempts on epoch 0 timeout, then succeed on epoch 1
				if (input.epoch === 0) {
					throw new GjcCliUnavailableError("broker_unavailable: bind timed out");
				}
				// The new epoch must be committed before SessionPort is called again.
				expect(database.bindings.getSessionRecord(input.originKey)?.epoch).toBe(input.epoch);
				const sessionId = `session-${input.epoch}`;
				database.transaction((tx) => {
					expect(database.bindings.bindAtEpoch(tx, input.originKey, sessionId, input.epoch)).toBe(true);
				});
				return {
					sessionId,
					originKey: input.originKey,
					epoch: input.epoch,
					repo: input.repo,
					startupModelApplied: false,
				};
			},
			runExclusive: async (_, fn) => fn(),
		};

		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPort as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			repo: join(home, "workspace"),
			model: undefined,
			serviceTier: undefined,
		});

		// Three failed epoch-0 binds trigger exactly one rotation and a single epoch-1 bind.
		for (let i = 0; i < 3; i++) {
			const eventId = await pipeline.submitAwaitable(monitor.monitorId, "test.epoch_persist", {});
			for (let attempt = 0; attempt < 200; attempt++) {
				if (database.monitors.eventGet(eventId)?.stage === "failed") break;
				await Bun.sleep(10);
			}
		}

		expect(bindAttempts).toBe(4);
		expect(attemptedEpochs).toEqual([0, 0, 0, 1]);
		expect(
			database.bindings.getSessionRecord(`monitor/eventtype/test.epoch_persist/parent=${monitor.monitorId}`),
		).toEqual({ epoch: 1, sessionId: "session-1" });

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("fix #2: escalation payload includes deliveryId (issue #780, codex finding #2)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-escalation-deliveryid-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "escalation-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.escalation"],
			instruction: "Inspect the event and report new evidence.",
			burstPolicy: "serialize",
		});

		const deliveredMessages: ChatMessagePayload[] = [];
		const instruction = "Inspect the event and report new evidence.";
		const sessionPort: Partial<SessionPort> = {
			bind: async (input) => ({
				sessionId: "test-session",
				originKey: input.originKey,
				epoch: input.epoch,
				repo: input.repo,
				startupModelApplied: false,
			}),
			request: async (input) => {
				const eventId = input.text.match(/"eventId":"([^"]+)"/)?.[1];
				return {
					receipt: { sessionId: input.sessionId, operationRef: input.opRef },
					assistant: { text: JSON.stringify([{ eventId, note: instruction }]) },
				} as never;
			},
			runExclusive: async (_, fn) => fn(),
		};

		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPort as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			repo: join(home, "workspace"),
			model: undefined,
			serviceTier: undefined,
			deliver: (payload) => {
				deliveredMessages.push(payload);
			},
			ownerTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "test-owner" } },
		});

		// Real authoring responses echo the instruction, taking the actual terminal
		// `contract_unmet` transition that triggers escalation.
		for (let i = 0; i < 3; i++) {
			const eventId = await pipeline.submitAwaitable(monitor.monitorId, "test.escalation", {});
			for (let attempt = 0; attempt < 200; attempt++) {
				if (database.monitors.eventGet(eventId)?.stage === "contract_unmet") break;
				await Bun.sleep(10);
			}
			expect(database.monitors.eventGet(eventId)?.stage).toBe("contract_unmet");
		}

		const [escalationMsg] = deliveredMessages.filter((message) => message.text.includes("[monitor escalation]"));
		expect(escalationMsg).toBeDefined();
		expect(escalationMsg?.deliveryId).toBeString();
		expect(escalationMsg?.deliveryId?.length).toBeGreaterThan(0);

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("fix #3: per-origin failure counting across multiple event types (issue #780, codex finding #3)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-multi-eventtype-failures-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "multi-eventtype-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.typeA", "test.typeB"],
			instruction: "Inspect type A and report new evidence.",
			burstPolicy: "serialize",
		});

		const instruction = "Inspect type A and report new evidence.";
		const escalationMessages: ChatMessagePayload[] = [];
		const sessionPort: Partial<SessionPort> = {
			bind: async (input) => ({
				sessionId: "test-session",
				originKey: input.originKey,
				epoch: input.epoch,
				repo: input.repo,
				startupModelApplied: false,
			}),
			request: async (input) => {
				const eventId = input.text.match(/"eventId":"([^"]+)"/)?.[1];
				const eventType = input.text.match(/"eventType":"([^"]+)"/)?.[1];
				const note = eventType === "test.typeA" ? instruction : "Found new evidence for type B.";
				return {
					receipt: { sessionId: input.sessionId, operationRef: input.opRef },
					assistant: { text: JSON.stringify([{ eventId, note }]) },
				} as never;
			},
			runExclusive: async (_, fn) => fn(),
		};

		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPort as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			repo: join(home, "workspace"),
			model: undefined,
			serviceTier: undefined,
			ownerTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "test-owner" } },
			deliver: (payload) => {
				if (payload.text.includes("[monitor escalation]")) escalationMessages.push(payload);
			},
		});

		const dispatchUntil = async (eventType: string, expected: "contract_unmet" | "authored") => {
			const eventId = await pipeline.submitAwaitable(monitor.monitorId, eventType, {});
			for (let attempt = 0; attempt < 200; attempt++) {
				const stage = database.monitors.eventGet(eventId)?.stage;
				if (stage === expected || (expected === "authored" && stage === "delivered")) break;
				await Bun.sleep(10);
			}
			expect(database.monitors.eventGet(eventId)?.stage).toMatch(
				expected === "authored" ? /authored|delivered/ : expected,
			);
		};

		await dispatchUntil("test.typeA", "contract_unmet");
		for (let i = 0; i < 12; i++) await dispatchUntil("test.typeB", "authored");
		await dispatchUntil("test.typeA", "contract_unmet");
		for (let i = 0; i < 12; i++) await dispatchUntil("test.typeB", "authored");
		await dispatchUntil("test.typeA", "contract_unmet");

		expect(escalationMessages).toHaveLength(1);
		expect(escalationMessages[0]?.text).toContain("[monitor escalation]");

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("fix #2: bind timeout counter persists across gateway restarts (issue #780, codex finding #2 part 2)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-restart-persistence-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "restart-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.restart"],
			burstPolicy: "serialize",
		});

		const attemptedEpochs: number[] = [];
		const sessionPort: Partial<SessionPort> = {
			bind: async (input) => {
				attemptedEpochs.push(input.epoch);
				// Always timeout on epoch 0 to trigger restart scenario
				if (input.epoch === 0) {
					throw new GjcCliUnavailableError("broker_unavailable: bind timed out");
				}
				const sessionId = "test-session";
				database.transaction((tx) => {
					expect(database.bindings.bindAtEpoch(tx, input.originKey, sessionId, input.epoch)).toBe(true);
				});
				return {
					sessionId,
					originKey: input.originKey,
					epoch: input.epoch,
					repo: input.repo,
					startupModelApplied: false,
				};
			},
			runExclusive: async (_, fn) => fn(),
		};

		// First propagator: submit events that timeout
		let pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPort as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			repo: join(home, "workspace"),
			model: undefined,
			serviceTier: undefined,
		});

		const originKey = `monitor/eventtype/test.restart/parent=${monitor.monitorId}`;
		// Submit events to increment and persist the timeout counter.
		for (let i = 0; i < 2; i++) {
			const eventId = await pipeline.submitAwaitable(monitor.monitorId, "test.restart", {});
			for (let attempt = 0; attempt < 200; attempt++) {
				if (database.monitors.eventGet(eventId)?.stage === "failed") break;
				await Bun.sleep(10);
			}
		}

		const safetyBeforeRestart = pipeline.sessionSafetyState(originKey);
		expect(safetyBeforeRestart.bindTimeoutFailures).toBe(2);
		expect(safetyBeforeRestart.bindTimeoutEpoch).toBe(0);

		// Simulate gateway restart by creating a new propagator
		pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPort as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			repo: join(home, "workspace"),
			model: undefined,
			serviceTier: undefined,
		});

		// The counter should be restored from persistent storage
		const safetyAfterRestart = pipeline.sessionSafetyState(originKey);
		expect(safetyAfterRestart.bindTimeoutFailures).toBe(2);
		expect(safetyAfterRestart.bindTimeoutEpoch).toBe(0);

		const recoveredEventId = await pipeline.submitAwaitable(monitor.monitorId, "test.restart", {});
		for (let attempt = 0; attempt < 200; attempt++) {
			if (attemptedEpochs.includes(1) && database.monitors.eventGet(recoveredEventId)?.stage === "failed") break;
			await Bun.sleep(10);
		}
		expect(attemptedEpochs).toEqual([0, 0, 0, 1]);
		expect(database.bindings.getSessionRecord(originKey)).toEqual({ epoch: 1, sessionId: "test-session" });

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("fix #4: escalation persistence ordering is correct (issue #780, codex finding #4)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-escalation-persist-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "escalation-persist-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.escalation_persist"],
			instruction: "Inspect the event and report new evidence.",
			burstPolicy: "serialize",
		});

		const instruction = "Inspect the event and report new evidence.";
		const originKey = `monitor/eventtype/test.escalation_persist/parent=${monitor.monitorId}`;
		// Issue #780 P2 #2: Escalation keys now include epoch to scope streaks per epoch
		const escalationKey = `monitor_escalation:${originKey}:${monitor.monitorId}:epoch=0`;
		const deliveredMessages: ChatMessagePayload[] = [];
		let persistedBeforeDelivery = false;
		let outboxStateBeforeDelivery: string | undefined;
		const sessionPort: Partial<SessionPort> = {
			bind: async (input) => ({
				sessionId: "test-session",
				originKey: input.originKey,
				epoch: input.epoch,
				repo: input.repo,
				startupModelApplied: false,
			}),
			request: async (input) => {
				const eventId = input.text.match(/"eventId":"([^"]+)"/)?.[1];
				return {
					receipt: { sessionId: input.sessionId, operationRef: input.opRef },
					assistant: { text: JSON.stringify([{ eventId, note: instruction }]) },
				} as never;
			},
			runExclusive: async (_, fn) => fn(),
		};

		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPort as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			repo: join(home, "workspace"),
			model: undefined,
			serviceTier: undefined,
			ownerTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "test-owner" } },
			deliver: (payload) => {
				if (!payload.text.includes("[monitor escalation]")) return;
				deliveredMessages.push(payload);
				if (!payload.deliveryId) throw new Error("escalation payload is missing its deliveryId");
				const outboxRow = database.outbox.get(payload.deliveryId);
				outboxStateBeforeDelivery = outboxRow?.state;
				persistedBeforeDelivery = database.core.metaGet(escalationKey) !== undefined && outboxRow !== undefined;
			},
		});

		// Reach terminal contract failures through real authoring results.
		for (let i = 0; i < 3; i++) {
			const eventId = await pipeline.submitAwaitable(monitor.monitorId, "test.escalation_persist", {});
			for (let attempt = 0; attempt < 200; attempt++) {
				if (database.monitors.eventGet(eventId)?.stage === "contract_unmet") break;
				await Bun.sleep(10);
			}
			expect(database.monitors.eventGet(eventId)?.stage).toBe("contract_unmet");
		}

		expect(deliveredMessages).toHaveLength(1);
		expect(persistedBeforeDelivery).toBe(true);
		expect(outboxStateBeforeDelivery).toBe("inflight");
		expect(database.core.metaGet(escalationKey)).toBeDefined();
		expect(pipeline.sessionSafetyState(originKey).escalatedForCurrentStreak).toBe(true);

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("failure counting pages past unfinished deliveries before escalating at three failures (#780)", async () => {
	const f = await reviewFixture();
	try {
		const submit = () => f.pipeline.submitAwaitable(f.monitor.monitorId, "test.review", {});
		await submit();
		await submit();
		// A full page of unacknowledged deliveries must neither count nor reset the streak.
		f.control.response = "success";
		const pending = [];
		for (let i = 0; i < 12; i++) pending.push(await submit());
		const page = f.database.monitors.eventRows(f.monitor.monitorId, "newest", false, 12);
		expect(page.map((row) => row.event_id)).toEqual(pending.reverse());
		expect(f.alerts()).toHaveLength(0);
		f.control.response = "failure";
		await submit();
		expect(f.alerts()).toHaveLength(1);
	} finally {
		await f.close();
	}
});

test("eventRows pages newest-first with limit and offset (issue #780, P2 per-origin pagination)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-event-rows-page-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "event-rows-page-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.page"],
			burstPolicy: "serialize",
		});
		database.transaction((tx) => {
			for (let i = 0; i < 5; i++) {
				database.monitors.eventCreate(tx, {
					eventId: `page-${i}`,
					monitorId: monitor.monitorId,
					eventType: "test.page",
					payloadJson: "{}",
					firedAt: new Date(1_000 + i).toISOString(),
				});
			}
		});
		const pages = [0, 2, 4].map((offset) =>
			database.monitors.eventRows(monitor.monitorId, "newest", false, 2, offset).map((row) => row.event_id),
		);
		expect(pages).toEqual([["page-4", "page-3"], ["page-2", "page-1"], ["page-0"]]);
		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("failure streaks and delivery confirmation keep the event's admitted origin (#780 review P2)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-event-origin-streak-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const instruction = "Inspect each event and report new evidence.";
		const monitor = registry.add({
			name: "event-origin-streak-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.origin_A", "test.origin_B"],
			instruction,
			burstPolicy: "serialize",
		});
		const delivered: ChatMessagePayload[] = [];
		let response: "failure" | "success" = "failure";
		const sessionPort: Partial<SessionPort> = {
			bind: async (input) => ({
				sessionId: `session-${input.epoch}`,
				originKey: input.originKey,
				epoch: input.epoch,
				repo: input.repo,
				startupModelApplied: false,
			}),
			request: async (input) => {
				const eventId = input.text.match(/"eventId":"([^"]+)"/)?.[1];
				return {
					receipt: { sessionId: input.sessionId, operationRef: input.opRef },
					assistant: {
						text: JSON.stringify([
							{ eventId, note: response === "failure" ? instruction : "The monitor found new deployment evidence." },
						]),
					},
				} as never;
			},
			runExclusive: async (_, fn) => fn(),
		};
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPort as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			repo: join(home, "workspace"),
			model: undefined,
			serviceTier: undefined,
			ownerTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "test-owner" } },
			deliver: (payload) => delivered.push(payload),
		});
		const submit = async (eventType: string, expected: "contract_unmet" | "authored") => {
			const eventId = await pipeline.submitAwaitable(monitor.monitorId, eventType, {});
			expect(database.monitors.eventGet(eventId)?.stage).toBe(expected);
			return eventId;
		};

		await submit("test.origin_A", "contract_unmet");
		await submit("test.origin_A", "contract_unmet");
		registry.update({ monitorId: monitor.monitorId, eventTypes: ["test.origin_B"] });
		await submit("test.unmapped_X", "contract_unmet");
		// Must not combine the two historical A failures with the catch-all X failure.
		expect(delivered.filter((payload) => payload.text.includes("[monitor escalation]"))).toHaveLength(0);

		const clearMonitor = registry.add({
			name: "delivery-origin-clear-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.confirmed_A", "test.confirmed_B"],
			instruction,
			burstPolicy: "serialize",
		});
		const clearOriginA = `monitor/eventtype/test.confirmed_A/parent=${clearMonitor.monitorId}`;
		// Issue #780 P2 #2: Escalation keys now include epoch to scope streaks per epoch
		const clearEscalation = `monitor_escalation:${clearOriginA}:${clearMonitor.monitorId}:epoch=0`;
		response = "success";
		const successfulEventId = await pipeline.submitAwaitable(clearMonitor.monitorId, "test.confirmed_A", {});
		expect(database.monitors.eventGet(successfulEventId)?.stage).toBe("authored");
		const successfulEvent = database.monitors.eventGet(successfulEventId);
		if (!successfulEvent?.batch_id) throw new Error("successful event has no delivery batch");
		const successfulDelivery = delivered.find((payload) => payload.turnId === successfulEvent.batch_id);
		if (!successfulDelivery?.deliveryId) throw new Error("successful event has no durable delivery");

		database.core.metaSet(clearEscalation, "stale-marker");
		registry.update({ monitorId: clearMonitor.monitorId, eventTypes: ["test.confirmed_B"] });
		database.transaction((tx) => {
			database.outbox.confirm(tx, successfulDelivery.deliveryId!);
			database.monitors.settleForTurn(tx, successfulDelivery.turnId, "delivered");
		});
		pipeline.deliveryConfirmed(successfulDelivery.turnId);
		expect(database.core.metaGet(clearEscalation)).toBeUndefined();

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});
