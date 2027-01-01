import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type ChatMessagePayload, type OriginRef, originKey } from "@gajae-gateway/protocol";
import { DeliveryService } from "../src/delivery/delivery";
import { MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry } from "../src/monitors/registry";
import { Store } from "../src/store";
import { sessionPortFromScript } from "./session-port.fake";

const target: OriginRef = { platform: "discord", kind: "channel", conversationId: "report-room" };

test.each([
	["empty", ""],
	["whitespace", " \t\n "],
	["silent marker", "[SILENT]"],
])("reconcile terminalizes a failed saved %s answer exactly once without delivery or report", async (_label, storedAnswer) => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-silent-stored-answer-"));
	const database = await Store.open(join(directory, "gateway.db"));
	let pipeline: MonitorPropagator | undefined;
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "silent-stored-answer-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["rollback.changed"],
			burstPolicy: "serialize",
			channelTarget: { origin: target },
			reportTo: target,
		});
		const eventId = crypto.randomUUID();
		const leaseId = crypto.randomUUID();
		const now = Date.now();
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "rollback.changed",
				payloadJson: JSON.stringify({ run: 1 }),
				firedAt: new Date(now).toISOString(),
			});
			database.monitors.eventUpdate(tx, eventId, "dispatched");
			database.monitors.eventAcquireLease(tx, eventId, "failed-owner", leaseId, 60_000);
			database.monitors.authoredOutputCreate(tx, eventId, storedAnswer, false);
			expect(
				database.monitors.eventFencedFail(
					tx,
					eventId,
					leaseId,
					`batch-${crypto.randomUUID()}`,
					"post_auth_failure",
					"dispatch failed after authoring",
					now,
					false,
				),
			).toBe(true);
			database.monitors.eventReleaseLease(tx, eventId, leaseId);
		});
		const delivered: ChatMessagePayload[] = [];
		const notifications: string[] = [];
		const memoryWakes: string[] = [];
		const stages: string[] = [];
		let prompts = 0;
		pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "monitor-session" }),
				respond: async (_sessionId, text) => {
					prompts++;
					return JSON.stringify(
						eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "Unexpected fresh answer.", deliver: true })),
					);
				},
			}),
			memory: { enqueueExistingId: (id: string) => memoryWakes.push(id) } as never,
			delivery: new DeliveryService(database),
			emit: (event) => {
				if (event.eventId === eventId) stages.push(event.stage);
			},
			deliver: (payload) => {
				delivered.push(payload);
			},
			notifyInbound: async (key) => {
				notifications.push(key);
			},
		});
		expect(database.monitors.eventGet(eventId)?.stage).toBe("failed");
		expect(database.monitors.authoredOutput(eventId)).toBe(storedAnswer);
		expect(database.memory.coversEvent(eventId)).toBe(false);

		for (let sweep = 0; sweep < 2; sweep++) {
			await pipeline.reconcile();

			expect(database.monitors.authoredOutput(eventId)).toBe(storedAnswer);
			expect(database.monitors.eventGet(eventId)?.stage).toBe("authored_no_delivery");
			expect(database.monitors.eventLiveLeaseOwner(eventId)).toBeUndefined();
			expect(database.memory.coversEvent(eventId)).toBe(true);
			expect(database.memory.rows()).toHaveLength(1);
			expect(JSON.parse(database.memory.get(`monitor-event-intent:${eventId}`)?.payload_json ?? "null")).toMatchObject({
				identity: `monitor-event:${eventId}`,
				replyText: storedAnswer,
			});
			expect(memoryWakes).toEqual([`monitor-event-intent:${eventId}`]);
			expect(prompts).toBe(0);
			expect(delivered).toEqual([]);
			expect(database.outbox.rows()).toEqual([]);
			expect(database.inbox.pendingByOrigin()).toEqual([]);
			expect(database.inbox.pendingOldest(originKey(target))).toBeUndefined();
			expect(notifications).toEqual([]);
			expect(stages).toEqual(["authored_no_delivery"]);
		}
	} finally {
		pipeline?.dispose();
		await pipeline?.drain();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

for (const recipient of ["channel", "owner"] as const) {
	for (const legacyIntent of [false, true]) {
		test(`reconcile delivers a failed stored answer with missing outbox once to ${recipient} (${legacyIntent ? "legacy" : "missing"} memory intent)`, async () => {
			const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-missing-outbox-"));
			const database = await Store.open(join(directory, "gateway.db"));
			let pipeline: MonitorPropagator | undefined;
			try {
				const storedAnswer = "Rollback finished: replica restored from snapshot 7.";
				const owner: OriginRef = { platform: "discord", kind: "dm", conversationId: "owner-room", peerId: "owner" };
				const expectedTarget = recipient === "channel" ? target : owner;
				const registry = new MonitorRegistry(database);
				const monitor = registry.add({
					name: "missing-outbox-watch",
					trigger: { kind: "cron", schedule: "*/5 * * * *" },
					eventTypes: ["rollback.changed"],
					burstPolicy: "serialize",
					...(recipient === "channel" ? { channelTarget: { origin: target } } : {}),
				});
				const eventId = crypto.randomUUID();
				const legacyId = crypto.randomUUID();
				const leaseId = crypto.randomUUID();
				const now = Date.now();
				database.transaction((tx) => {
					database.monitors.eventCreate(tx, {
						eventId,
						monitorId: monitor.monitorId,
						eventType: "rollback.changed",
						payloadJson: JSON.stringify({ run: 1 }),
						firedAt: new Date(now).toISOString(),
					});
					database.monitors.eventUpdate(tx, eventId, "dispatched");
					database.monitors.eventAcquireLease(tx, eventId, "failed-owner", leaseId, 60_000);
					database.monitors.authoredOutputCreate(tx, eventId, storedAnswer, true);
					expect(
						database.monitors.eventFencedFail(
							tx,
							eventId,
							leaseId,
							`batch-${crypto.randomUUID()}`,
							"post_auth_failure",
							"delivery handoff failed after authoring",
							now,
							false,
						),
					).toBe(true);
					database.monitors.eventReleaseLease(tx, eventId, leaseId);
					if (legacyIntent)
						database.memory.createIntent(tx, {
							id: legacyId,
							kind: "monitor-event",
							payloadJson: JSON.stringify({
								kind: "monitor-event",
								identity: `monitor-event:${eventId}`,
								originRefJson: JSON.stringify(target),
								userText: `Monitor event ${eventId}: rollback.changed`,
								replyText: storedAnswer,
							}),
						});
				});
				const legacyRow = database.memory.get(legacyId);
				const delivered: ChatMessagePayload[] = [];
				const memoryWakes: string[] = [];
				let prompts = 0;
				pipeline = new MonitorPropagator({
					database,
					registry,
					sessionPort: sessionPortFromScript({
						bind: async () => ({ sessionId: "monitor-session" }),
						respond: async (_sessionId, text) => {
							prompts++;
							return JSON.stringify(
								eventsFromPrompt(text).map(({ eventId }) => ({
									eventId,
									note: "Checked; nothing to deliver.",
									deliver: false,
								})),
							);
						},
					}),
					memory: { enqueueExistingId: (id: string) => memoryWakes.push(id) } as never,
					delivery: new DeliveryService(database),
					emit: () => {},
					ownerTarget: { origin: owner },
					deliver: (payload) => {
						delivered.push(payload);
					},
				});
				expect(database.monitors.eventGet(eventId)?.stage).toBe("failed");
				expect(database.outbox.rows()).toHaveLength(0);
				expect(database.memory.coversEvent(eventId)).toBe(legacyIntent);

				await pipeline.reconcile();

				expect(delivered).toHaveLength(1);
				expect(delivered[0]).toMatchObject({ origin: expectedTarget, text: storedAnswer, final: true });
				const outbox = database.outbox.rows();
				expect(outbox).toHaveLength(1);
				expect(outbox[0]?.origin_key).toBe(originKey(expectedTarget));
				expect(delivered[0]?.deliveryId).toEqual(outbox[0]?.delivery_id);
				expect(database.monitors.eventGet(eventId)?.batch_id).toEqual(outbox[0]?.turn_id);
				expect(JSON.parse(outbox[0]?.payload_json ?? "null")).toEqual(delivered[0]);

				// Losing the monitor after admission must not cancel the pending delivery.
				if (legacyIntent) registry.remove(monitor.monitorId);
				await pipeline.reconcile();
				await pipeline.reconcile();

				expect(delivered).toHaveLength(1);
				expect(database.outbox.rows()).toEqual(outbox);
				expect(prompts).toBe(0);
				expect(database.monitors.authoredOutput(eventId)).toBe(storedAnswer);
				expect(database.monitors.eventGet(eventId)?.stage).toBe("authored");
				expect(database.monitors.eventLiveLeaseOwner(eventId)).toBeUndefined();
				expect(database.memory.rows()).toHaveLength(1);
				expect(memoryWakes).toEqual(legacyIntent ? [] : [`monitor-event-intent:${eventId}`]);
				if (legacyIntent) {
					expect(database.memory.get(legacyId)).toEqual(legacyRow);
					expect(database.memory.get(`monitor-event-intent:${eventId}`)).toBeUndefined();
				} else {
					const intent = database.memory.get(`monitor-event-intent:${eventId}`);
					expect(intent).toBeDefined();
					expect(JSON.parse(intent?.payload_json ?? "null")).toMatchObject({
						identity: `monitor-event:${eventId}`,
						replyText: storedAnswer,
					});
				}
			} finally {
				pipeline?.dispose();
				await pipeline?.drain();
				database.close();
				await rm(directory, { recursive: true, force: true });
			}
		});
	}
}

test("a missing monitor terminalizes a saved answer before delivery admission", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-missing-"));
	const database = await Store.open(join(directory, "gateway.db"));
	const registry = new MonitorRegistry(database);
	const delivered: ChatMessagePayload[] = [];
	const stages: string[] = [];
	let prompts = 0;
	const pipeline = new MonitorPropagator({
		database,
		registry,
		sessionPort: sessionPortFromScript({
			bind: async () => ({ sessionId: "monitor-session" }),
			respond: async () => {
				prompts++;
				throw new Error("stored answers must not be re-authored");
			},
		}),
		memory: { enqueueExistingId: () => {} } as never,
		delivery: new DeliveryService(database),
		ownerTarget: { origin: target },
		emit: (event) => {
			stages.push(event.stage);
		},
		deliver: (payload) => {
			delivered.push(payload);
		},
	});
	try {
		const eventId = crypto.randomUUID();
		const answer = "Deploy finished.";
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: crypto.randomUUID(),
				eventType: "deploy.changed",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			database.monitors.eventUpdate(tx, eventId, "failed");
			database.monitors.authoredOutputCreate(tx, eventId, answer, true);
		});
		for (let attempt = 0; attempt < 2; attempt++) {
			await pipeline.reconcile();
			expect(database.monitors.eventGet(eventId)?.stage).toBe("failed_no_retry");
			expect(database.monitors.failure(eventId)?.code).toBe("monitor_invalid");
			expect(database.monitors.authoredOutput(eventId)).toBe(answer);
			expect(database.memory.coversEvent(eventId)).toBe(true);
			expect(database.outbox.rows()).toHaveLength(0);
			expect(database.monitors.eventLiveLeaseOwner(eventId)).toBeUndefined();
			expect(prompts).toBe(0);
			expect(delivered).toEqual([]);
			expect(stages).toEqual(["failed_no_retry"]);
		}
	} finally {
		pipeline.dispose();
		await pipeline.drain();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("delivery callback failure after in-flight stored-answer recovery preserves the admitted turn", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-recovery-turn-"));
	const database = await Store.open(join(directory, "gateway.db"));
	let pipeline: MonitorPropagator | undefined;
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "recovery-turn-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["rollback.changed"],
			burstPolicy: "serialize",
			channelTarget: { origin: target },
		});
		const answer = "Rollback finished: replica restored from snapshot 7.";
		const deliveries: string[] = [];
		pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "monitor-session" }),
				respond: async (_sessionId, text) => {
					const [event] = eventsFromPrompt(text);
					if (!event) throw new Error("missing event");
					database.transaction((tx) => database.monitors.authoredOutputCreate(tx, event.eventId, answer, true));
					return JSON.stringify([{ eventId: event.eventId, note: "Checked; nothing to deliver.", deliver: false }]);
				},
			}),
			memory: { enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => {
				deliveries.push(payload.text);
				if (deliveries.length === 1) throw new Error("adapter unavailable after admission");
			},
		});
		await pipeline.submitAwaitable(monitor.monitorId, "rollback.changed", { run: 1 });
		expect(deliveries).toEqual([answer]);
		const outbox = database.outbox.rows();
		expect(outbox).toHaveLength(1);
		await pipeline.reconcile();
		expect(database.outbox.rows()).toHaveLength(1);
		expect(database.monitors.eventRows()[0]).toMatchObject({ stage: "authored", batch_id: outbox[0]?.turn_id });
		expect(deliveries).toEqual([answer]);
	} finally {
		pipeline?.dispose();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("a fresh authoring failure in a mixed batch preserves recovered pending delivery", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-mixed-recovery-"));
	const database = await Store.open(join(directory, "gateway.db"));
	let pipeline: MonitorPropagator | undefined;
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "mixed-recovery-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["rollback.changed"],
			burstPolicy: "coalesce",
			channelTarget: { origin: target },
			reportTo: target,
		});
		const answer = "Rollback finished: replica restored from snapshot 7.";
		const prompts: Array<Array<{ eventId: string }>> = [];
		const delivered: ChatMessagePayload[] = [];
		const notifications: string[] = [];
		pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "monitor-session" }),
				respond: async (_sessionId, text) => {
					prompts.push(eventsFromPrompt(text));
					return "not valid JSON";
				},
			}),
			memory: { enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => {
				delivered.push(payload);
			},
			notifyInbound: async (key) => {
				notifications.push(key);
			},
		});
		const recoveredId = pipeline.submit(monitor.monitorId, "rollback.changed", { run: 1 });
		const freshId = pipeline.submit(monitor.monitorId, "rollback.changed", { run: 2 });
		// Persist the earlier answer while both events wait in the same burst window.
		database.transaction((tx) => {
			database.monitors.authoredOutputCreate(tx, recoveredId, answer, true);
			database.monitors.eventUpdate(tx, recoveredId, "failed");
		});
		for (let attempt = 0; attempt < 400; attempt++) {
			if (
				database.monitors.eventGet(freshId)?.stage === "failed_no_retry" &&
				database.monitors.eventLiveLeaseOwner(freshId) === undefined
			)
				break;
			await Bun.sleep(5);
		}
		expect(prompts.map((events) => events.map((event) => event.eventId))).toEqual([[freshId]]);
		// The off-contract response is held: a clean events-axis scan is not proof
		// that this turn left no effect on another axis.
		expect(database.monitors.eventGet(freshId)?.stage).toBe("failed_no_retry");
		expect(database.monitors.eventLiveLeaseOwner(freshId)).toBeUndefined();
		expect(delivered).toHaveLength(1);
		expect(delivered[0]?.text).toBe(answer);
		const outbox = database.outbox.rows();
		expect(outbox).toHaveLength(1);
		const report = database.inbox.pendingOldest(originKey(target));
		expect(report?.message_id).toBe(`monitor-report:${recoveredId}`);
		expect(report?.body.endsWith(answer)).toBe(true);
		for (let sweep = 0; sweep < 3; sweep++) {
			expect(database.monitors.eventGet(recoveredId)?.stage).toBe("authored");
			expect(database.monitors.eventGet(recoveredId)?.batch_id).toBe(outbox[0]?.turn_id);
			expect(database.monitors.eventLiveLeaseOwner(recoveredId)).toBeUndefined();
			expect(database.monitors.failure(recoveredId)).toBeUndefined();
			expect(database.monitors.authoredOutput(recoveredId)).toBe(answer);
			expect(database.outbox.rows()).toEqual(outbox);
			expect(delivered).toHaveLength(1);
			expect(database.inbox.pendingOldest(originKey(target))).toEqual(report);
			expect(database.inbox.pendingByOrigin().find((row) => row.origin_key === originKey(target))?.n).toBe(1);
			expect(notifications).toEqual([originKey(target)]);
			if (sweep < 2) await pipeline.reconcile();
		}
	} finally {
		pipeline?.dispose();
		await pipeline?.drain();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test.each([
	"failed",
	"dispatched",
] as const)("reconcile suppresses a %s saved instruction echo with missing outbox and retains memory", async (stage) => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-stored-echo-"));
	const database = await Store.open(join(directory, "gateway.db"));
	let pipeline: MonitorPropagator | undefined;
	try {
		const instruction = "Inspect deploys and report only verified changes.";
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "stored-echo-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["deploy.changed"],
			burstPolicy: "serialize",
			instruction,
			channelTarget: { origin: target },
		});
		const eventId = crypto.randomUUID();
		const leaseId = crypto.randomUUID();
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "deploy.changed",
				payloadJson: JSON.stringify({ run: 1 }),
				firedAt: new Date().toISOString(),
			});
			database.monitors.eventUpdate(tx, eventId, "dispatched");
			database.monitors.authoredOutputCreate(tx, eventId, instruction, true);
			if (stage === "failed") {
				database.monitors.eventAcquireLease(tx, eventId, "failed-owner", leaseId, 60_000);
				expect(
					database.monitors.eventFencedFail(
						tx,
						eventId,
						leaseId,
						`batch-${crypto.randomUUID()}`,
						"post_auth_failure",
						"delivery handoff failed after authoring",
						Date.now(),
						false,
					),
				).toBe(true);
				database.monitors.eventReleaseLease(tx, eventId, leaseId);
			}
		});
		const delivered: ChatMessagePayload[] = [];
		let prompts = 0;
		pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "monitor-session" }),
				respond: async (_sessionId, text) => {
					prompts++;
					return JSON.stringify(
						eventsFromPrompt(text).map(({ eventId }) => ({
							eventId,
							note: "Checked; nothing to deliver.",
							deliver: false,
						})),
					);
				},
			}),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => {
				delivered.push(payload);
			},
		});
		expect(database.monitors.eventGet(eventId)?.stage).toBe(stage);
		expect(database.outbox.rows()).toHaveLength(0);

		for (let attempt = 0; attempt < 3; attempt++) {
			await pipeline.reconcile();
			expect(database.monitors.eventGet(eventId)?.stage).toBe("contract_unmet");
			expect(database.monitors.failure(eventId)?.code).toBe("authored_echo_suspected");
			expect(delivered).toHaveLength(0);
			expect(database.outbox.rows()).toHaveLength(0);
			expect(prompts).toBe(0);
			expect(database.monitors.authoredOutput(eventId)).toBe(instruction);
			expect(database.monitors.eventLiveLeaseOwner(eventId)).toBeUndefined();
			expect(database.memory.rows()).toHaveLength(1);
			expect(database.memory.coversEvent(eventId)).toBe(true);
			expect(JSON.parse(database.memory.get(`monitor-event-intent:${eventId}`)?.payload_json ?? "null")).toMatchObject({
				identity: `monitor-event:${eventId}`,
				replyText: instruction,
			});
		}
	} finally {
		pipeline?.dispose();
		await pipeline?.drain();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

function eventsFromPrompt(text: string): Array<{ eventId: string }> {
	const match = text.match(/\[.*\]$/s);
	if (!match) throw new Error("prompt has no event array");
	return JSON.parse(match[0]) as Array<{ eventId: string }>;
}

/**
 * snowflake CHANGES_REQUESTED on #842 (d00fb1ddd): persisted authored output
 * must stay immutable across a stage regression AND a regressed row that
 * already holds output must be routed through stored-answer recovery, not
 * fresh authoring. The real MonitorPropagator path: an event is authored with
 * a spoken answer, forced to `failed` via eventFencedFail (dispatch-lease
 * failure after authoring), then reclaimed by reconcile while the monitor's
 * session would answer a fresh no-delivery prompt. The reclaim must
 * recover the STORED answer — never dispatch a fresh authoring turn, never
 * overwrite the stored output, never strand the row at `failed` silently.
 */
test.each([
	"failed",
	"authored",
] as const)("a %s reportTo-only row with persisted output recovers its stored answer on reclaim, never a fresh no-delivery authoring turn", async (stage) => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-stage-regression-"));
	let pipeline: MonitorPropagator | undefined;
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		const realAnswer = "Rollback finished: replica restored from snapshot 7.";
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "rollback-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["rollback.changed"],
			burstPolicy: "serialize",
			reportTo: target,
		});

		// The first dispatch answers with a real, spoken note. Any LATER prompt
		// (a fresh authoring turn after the regression) would return a no-delivery answer —
		// the poisoned-session shape this regression must never surface.
		let prompts = 0;
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "monitor-session" }),
			respond: async (_sessionId, text) => {
				prompts++;
				if (stage === "failed" && prompts === 1)
					return JSON.stringify(
						eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: realAnswer, deliver: true })),
					);
				return JSON.stringify(
					eventsFromPrompt(text).map(({ eventId }) => ({
						eventId,
						note: "Checked; nothing to deliver.",
						deliver: false,
					})),
				);
			},
		});
		pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});

		const eventId =
			stage === "failed"
				? await pipeline.submitAwaitable(monitor.monitorId, "rollback.changed", { run: 1 })
				: crypto.randomUUID();
		if (stage === "authored") {
			// Reproduce an interrupted handoff: output persisted, but neither the
			// memory intent nor the report was written before reconciliation.
			database.transaction((tx) => {
				database.monitors.eventCreate(tx, {
					eventId,
					monitorId: monitor.monitorId,
					eventType: "rollback.changed",
					payloadJson: JSON.stringify({ run: 1 }),
					firedAt: new Date().toISOString(),
				});
				database.monitors.authoredOutputCreate(tx, eventId, realAnswer, true);
				database.monitors.eventUpdate(tx, eventId, "authored");
			});
			expect(database.memory.coversEvent(eventId)).toBe(false);
			expect(database.inbox.messageExists(`monitor-report:${eventId}`)).toBe(false);
		}
		expect(database.monitors.authoredOutput(eventId)).toBe(realAnswer);
		expect(database.monitors.eventGet(eventId)?.stage).toBe(stage === "failed" ? "authored_no_delivery" : stage);

		if (stage === "failed") {
			// Force the stage regression through the real store path: the row goes
			// back through `dispatched` under a fresh lease, then eventFencedFail
			// (a post-author delivery failure) drops it to `failed` with output
			// still persisted. This is exactly the interleaving the review flags:
			// another generation reclaimed the row and its fresh dispatch failed.
			const leaseId = `lease-${crypto.randomUUID()}`;
			database.transaction((tx) => {
				database.monitors.eventUpdate(tx, eventId, "dispatched");
				database.monitors.eventAcquireLease(tx, eventId, "test-owner", leaseId, 60_000);
			});
			const failed = database.transaction((tx) =>
				database.monitors.eventFencedFail(
					tx,
					eventId,
					leaseId,
					`batch-${crypto.randomUUID()}`,
					"post_auth_failure",
					"delivery handoff failed after authoring",
					Date.now(),
					false,
				),
			);
			expect(failed).toBe(true);
			// The failing generation's lease dies with it: release so reconcile is
			// allowed to reclaim (a live lease means another attempt owns the row).
			database.transaction((tx) => database.monitors.eventReleaseLease(tx, eventId, leaseId));
			expect(database.monitors.eventGet(eventId)?.stage).toBe("failed");
			expect(database.monitors.authoredOutput(eventId)).toBe(realAnswer);
		}

		// Reclaim through the real reconcile path. The session would answer
		// a no-delivery answer to a fresh prompt; the reclaim must never send one.
		await pipeline.reconcile();
		const report = database.inbox.pendingOldest(originKey(target));
		expect(report?.message_id).toBe(`monitor-report:${eventId}`);
		expect(report?.body.endsWith(realAnswer)).toBe(true);
		const reportCount = () => database.inbox.pendingByOrigin().find((row) => row.origin_key === originKey(target))?.n;
		expect(reportCount()).toBe(1);
		expect(database.memory.coversEvent(eventId)).toBe(true);

		await pipeline.reconcile();
		await pipeline.reconcile();

		expect(database.inbox.pendingOldest(originKey(target))).toEqual(report);
		expect(reportCount()).toBe(1);

		// The stored output is unchanged: immutable across the regression.
		expect(database.monitors.authoredOutput(eventId)).toBe(realAnswer);
		// The inbox owns the report; there is no channel delivery to await.
		expect(database.monitors.eventGet(eventId)?.stage).toBe("authored_no_delivery");
		// No failure evidence was added by the reclaim: recovery, not a failure.
		expect(database.monitors.failure(eventId)?.code).toBe(stage === "failed" ? "post_auth_failure" : undefined);
		// Only the failed fixture's original authoring prompt was ever sent.
		expect(prompts).toBe(stage === "failed" ? 1 : 0);
	} finally {
		pipeline?.dispose();
		await pipeline?.drain();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

/**
 * snowykr CHANGES_REQUESTED on #842 (03a93afa, P2): a dispatch that loses the
 * authorFenced race must not merely skip delivery — it must route the row to
 * stored-answer recovery under the lease it still holds, because the owning
 * dispatch already failed and nobody else will deliver the stored answer.
 *
 * Real MonitorPropagator path, reviewer's exact ordering: the row is claimed
 * and read (fresh dispatch in flight) BEFORE any output exists; another writer
 * then persists a spoken answer and regresses the row to `failed` via
 * eventFencedFail under its own lease; the stale attempt's session then
 * returns a no-delivery answer (case 1) or a different spoken answer (case 2).
 *
 * Required: stored output unchanged, no delivery/report of the fresh response,
 * the STORED answer delivered/reported exactly once, final stage `authored`,
 * lease released.
 */
async function staleDispatchRaceCase(
	sessionAnswers: Array<{ note: string; deliver: boolean }>,
	storedAnswer: string,
): Promise<{
	database: Store;
	eventId: string;
	prompts: string[];
	deliveredTexts: string[];
	notifications: string[];
	directory: string;
	propagator: MonitorPropagator;
	clock: { now: number };
	preReconcile: {
		stage: string | undefined;
		leaseReleased: boolean;
		report: { message_id: string; body: string } | undefined;
		reportCount: number;
		notifications: string[];
	};
}> {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-stale-race-"));
	const clock = { now: Date.now() };
	const database = await Store.open(join(directory, "gateway.db"));
	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: "stale-race-watch",
		trigger: { kind: "cron", schedule: "*/5 * * * *" },
		eventTypes: ["race.event"],
		burstPolicy: "serialize",
		channelTarget: { origin: target },
		reportTo: target,
	});
	const prompts: string[] = [];
	let answerIndex = 0;
	const sessionPort = sessionPortFromScript({
		bind: async () => ({ sessionId: "monitor-session" }),
		respond: async (_sessionId, text) => {
			prompts.push(text);
			const answer = sessionAnswers[Math.min(answerIndex, sessionAnswers.length - 1)];
			answerIndex++;
			return JSON.stringify(
				eventsFromPrompt(text).map(({ eventId: id }) => ({
					eventId: id,
					note: answer?.note ?? "",
					deliver: answer?.deliver ?? true,
				})),
			);
		},
	});
	const deliveredTexts: string[] = [];
	const notifications: string[] = [];
	const pipeline = new MonitorPropagator({
		database,
		registry,
		sessionPort,
		memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
		delivery: new DeliveryService(database),
		emit: () => {},
		deliver: (payload) => {
			deliveredTexts.push(payload.text);
		},
		now: () => clock.now,
		notifyInbound: async (key) => {
			notifications.push(key);
		},
	});
	// The stale attempt's dispatch is parked inside its session turn: its lease
	// and claim exist, but no response has been selected yet — exactly the
	// window the reviewer describes (row claimed/read before output exists).
	let releaseStale!: () => void;
	const parked = new Promise<void>((resolve) => {
		releaseStale = resolve;
	});
	const staleDispatch = pipeline
		.submitAwaitable(monitor.monitorId, "race.event", { run: 1 })
		.then((eventId) => {
			void eventId;
		})
		.catch(() => {});
	// Wait until the stale attempt sits inside the authoring turn (it wrapped
	// the responder through ScriptedSessionPort's onSend, so reaching our
	// responder means the lease is held and the row is claimed `dispatched`-bound).
	const eventId = database.monitors.eventRows()[0]?.event_id;
	if (!eventId) throw new Error("event row missing");
	for (let i = 0; i < 200; i++) {
		if (database.monitors.eventLiveLeaseOwner(eventId) !== undefined) break;
		await Bun.sleep(5);
	}
	if (database.monitors.eventLiveLeaseOwner(eventId) === undefined)
		throw new Error("stale attempt never leased the row");

	// Another writer (the owning generation) persists a spoken answer while the
	// stale attempt is still parked inside its authoring turn — the reviewer's
	// interleaving: output persists before the in-flight dispatch's response is
	// selected. The writer CANNOT take the dispatch lease (it is live), which
	// is exactly the ordering that reaches the rejection below: when the stale
	// attempt resumes, its persisted-output guard (authorFenced) fails while
	// its lease is still valid, so only the in-loop recovery can rescue the row.
	database.transaction((tx) => database.monitors.authoredOutputCreate(tx, eventId, storedAnswer, true));
	expect(database.monitors.authoredOutput(eventId)).toBe(storedAnswer);

	// The stale attempt's session now answers. Its persistence attempt is
	// rejected by the authored-output fence while its own lease is still live,
	// so the recovery must run inside the dispatch itself (the reviewer's
	// required fix), not merely at the next reconcile sweep.
	releaseStale();
	await staleDispatch;

	// The owning generation's failure lands only after the stale dispatch has
	// fully settled: the writer takes a fresh lease (the attempt released its
	// own) and regresses the row to `failed` via eventFencedFail. Recovery is
	// then observable without any reconcile sweep having run.
	const ownerLease = `lease-${crypto.randomUUID()}`;
	database.transaction((tx) => {
		database.monitors.eventAcquireLease(tx, eventId, "owner-gen", ownerLease, 60_000);
	});
	database.transaction((tx) => {
		database.monitors.eventFencedFail(
			tx,
			eventId,
			ownerLease,
			`batch-${crypto.randomUUID()}`,
			"post_auth_failure",
			"owning dispatch failed after authoring",
			clock.now,
			false,
		);
	});
	database.transaction((tx) => database.monitors.eventReleaseLease(tx, eventId, ownerLease));
	// Evidence captured BEFORE any reconcile sweep: recovery must already have
	// happened inside the stale dispatch itself (the reviewer's in-loop fix),
	// not only at the next periodic sweep.
	const preReconcile = {
		stage: database.monitors.eventGet(eventId)?.stage,
		leaseReleased: database.monitors.eventLiveLeaseOwner(eventId) === undefined,
		report: database.inbox.pendingOldest(originKey(target)),
		reportCount: database.inbox.pendingByOrigin().find((row) => row.origin_key === originKey(target))?.n ?? 0,
		notifications: [...notifications],
	};
	await pipeline.reconcile();
	return {
		database,
		eventId,
		prompts,
		deliveredTexts,
		notifications,
		directory,
		propagator: pipeline,
		clock,
		preReconcile,
	};
}

async function closeRaceState(state: { database: Store; directory: string }): Promise<void> {
	state.database.close();
	await rm(state.directory, { recursive: true, force: true });
}

test("a stale dispatch with rejected persistence recovers the stored answer (no-delivery session)", async () => {
	const storedAnswer = "Rollback finished: replica restored from snapshot 7.";
	const state = await staleDispatchRaceCase([{ note: "Checked; nothing to deliver.", deliver: false }], storedAnswer);
	const { database, eventId, directory } = state;
	try {
		// Recovery happened inside the stale dispatch itself, before any
		// reconcile sweep: the row left `failed`, the lease was released, the
		// deterministic report existed, and the owner was woken.
		expect(state.preReconcile.stage).toBe("authored");
		expect(state.preReconcile.leaseReleased).toBe(true);
		expect(state.preReconcile.report?.message_id).toBe(`monitor-report:${eventId}`);
		expect(state.preReconcile.report?.body.endsWith(storedAnswer)).toBe(true);
		expect(state.preReconcile.reportCount).toBe(1);
		expect(state.preReconcile.notifications).toEqual([originKey(target)]);
		// The stored output is untouched: the stale no-delivery answer never overwrote it.
		expect(database.monitors.authoredOutput(eventId)).toBe(storedAnswer);
		// Only the stored answer reaches the channel, never the stale silence.
		expect(state.deliveredTexts).toEqual([storedAnswer]);
		expect(database.outbox.rows()).toHaveLength(1);
		// Exactly one report row remains, keyed by the deterministic id, with
		// the STORED answer as its body.
		const report = database.inbox.pendingOldest(originKey(target));
		expect(report?.message_id).toBe(`monitor-report:${eventId}`);
		expect(report?.body.endsWith(storedAnswer)).toBe(true);
		expect(database.inbox.pendingByOrigin().find((row) => row.origin_key === originKey(target))?.n).toBe(1);
		// The owner was woken for the stored answer (reconcile's recovered guard
		// must not duplicate the dispatch's own recovery wake).
		expect(state.notifications).toEqual([originKey(target)]);
		// Final stage is `authored` (spoken stored answer, report pending) and
		// this attempt's lease is released.
		expect(database.monitors.eventGet(eventId)?.stage).toBe("authored");
		expect(database.monitors.eventLiveLeaseOwner(eventId)).toBeUndefined();
	} finally {
		await closeRaceState({ database, directory });
	}
});

test("a stale dispatch with rejected persistence recovers the stored answer (different spoken answer)", async () => {
	const storedAnswer = "Deploy finished: 3 services rolled, 0 failures.";
	const state = await staleDispatchRaceCase(
		[{ note: "Completely different stale answer", deliver: true }],
		storedAnswer,
	);
	const { database, eventId, directory } = state;
	try {
		// Recovery happened inside the stale dispatch itself, before any
		// reconcile sweep: the row left `failed`, the lease was released, the
		// deterministic report existed, and the owner was woken.
		expect(state.preReconcile.stage).toBe("authored");
		expect(state.preReconcile.leaseReleased).toBe(true);
		expect(state.preReconcile.report?.message_id).toBe(`monitor-report:${eventId}`);
		expect(state.preReconcile.report?.body.endsWith(storedAnswer)).toBe(true);
		expect(state.preReconcile.reportCount).toBe(1);
		expect(state.preReconcile.notifications).toEqual([originKey(target)]);
		// The stored output is untouched: the competing spoken answer never
		// replaced it.
		expect(database.monitors.authoredOutput(eventId)).toBe(storedAnswer);
		// Only the stored answer reaches the channel, never the competing answer.
		expect(state.deliveredTexts).toEqual([storedAnswer]);
		expect(database.outbox.rows()).toHaveLength(1);
		// Exactly one report row remains: the deterministic id, STORED body.
		const report = database.inbox.pendingOldest(originKey(target));
		expect(report?.message_id).toBe(`monitor-report:${eventId}`);
		expect(report?.body.endsWith(storedAnswer)).toBe(true);
		// Final stage `authored`, lease released, no duplicated report wake.
		expect(database.monitors.eventGet(eventId)?.stage).toBe("authored");
		expect(database.monitors.eventLiveLeaseOwner(eventId)).toBeUndefined();
		// The owner was woken for the stored answer (reconcile's recovered guard
		// must not duplicate the dispatch's own recovery wake).
		expect(state.notifications).toEqual([originKey(target)]);
	} finally {
		await closeRaceState({ database, directory });
	}
});

/**
 * snowykr CHANGES_REQUESTED on #842 (P2, claim-time recheck): a row may
 * already hold persisted authored output at the moment a dispatch claims it
 * (the burst window deferred the claim while another generation authored and
 * failed). Leasing that row for fresh authoring would send a redundant
 * authoring turn that the authored-output fence then rejects — exactly the
 * no-delivery-over-spoken-answer hazard. The claim loop must recheck
 * authoredOutput after acquiring the lease and route such rows through
 * stored-answer recovery without any authoring turn.
 */
test("a row claimed with persisted output recovers without a fresh authoring turn (claim-time recheck)", async () => {
	const storedAnswer = "Rollback finished: replica restored from snapshot 7.";
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-claim-recheck-"));
	const clock = { now: Date.now() };
	const database = await Store.open(join(directory, "gateway.db"));
	const prompts: string[] = [];
	const notifications: string[] = [];
	const deliveredTexts: string[] = [];
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "claim-recheck-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["race.event"],
			burstPolicy: "coalesce",
			channelTarget: { origin: target },
			reportTo: target,
		});
		const sessionPort = sessionPortFromScript({
			bind: async () => ({ sessionId: "monitor-session" }),
			respond: async (_sessionId, text) => {
				prompts.push(text);
				return JSON.stringify(
					eventsFromPrompt(text).map(({ eventId }) => ({
						eventId,
						note: "Checked; nothing to deliver.",
						deliver: false,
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
			now: () => clock.now,
			deliver: (payload) => {
				deliveredTexts.push(payload.text);
			},
			notifyInbound: async (key) => {
				notifications.push(key);
			},
		});

		// The event enters the coalescing burst window; its claim is deferred.
		const eventId = pipeline.submit(monitor.monitorId, "race.event", { run: 1 });
		// While the window is open (no dispatch lease exists yet), the owning
		// generation persists a spoken answer and its dispatch fails: the row
		// regresses to `failed` WITH output persisted — the reviewer's shape
		// at claim time.
		const ownerLease = `lease-${crypto.randomUUID()}`;
		database.transaction((tx) => {
			database.monitors.authoredOutputCreate(tx, eventId, storedAnswer, true);
			database.monitors.eventAcquireLease(tx, eventId, "owner-gen", ownerLease, 60_000);
		});
		database.transaction((tx) => {
			database.monitors.eventFencedFail(
				tx,
				eventId,
				ownerLease,
				`batch-${crypto.randomUUID()}`,
				"post_auth_failure",
				"owning dispatch failed after authoring",
				clock.now,
				false,
			);
		});
		database.transaction((tx) => database.monitors.eventReleaseLease(tx, eventId, ownerLease));
		expect(database.monitors.authoredOutput(eventId)).toBe(storedAnswer);
		expect(database.monitors.eventGet(eventId)?.stage).toBe("failed");

		// The burst window fires and the dispatch claims the row. Recovery must
		// happen at claim time: no authoring turn, stored answer reported.
		for (let i = 0; i < 400; i++) {
			if (database.inbox.pendingOldest(originKey(target)) !== undefined) break;
			await Bun.sleep(5);
		}
		// The dispatch settles fully before evidence is captured (it also
		// releases the lease it held for the recheck).
		for (let i = 0; i < 400; i++) {
			if (database.monitors.eventLiveLeaseOwner(eventId) === undefined) break;
			await Bun.sleep(5);
		}
		const preReconcile = {
			prompts: prompts.length,
			stage: database.monitors.eventGet(eventId)?.stage,
			leaseReleased: database.monitors.eventLiveLeaseOwner(eventId) === undefined,
			report: database.inbox.pendingOldest(originKey(target)),
			notifications: [...notifications],
		};
		// No authoring turn was ever sent for the already-authored row.
		expect(preReconcile.prompts).toBe(0);
		expect(preReconcile.stage).toBe("authored");
		expect(preReconcile.leaseReleased).toBe(true);
		expect(preReconcile.report?.message_id).toBe(`monitor-report:${eventId}`);
		expect(preReconcile.report?.body.endsWith(storedAnswer)).toBe(true);
		expect(preReconcile.notifications).toEqual([originKey(target)]);

		await pipeline.reconcile();

		// Idempotent afterwards: still no prompt, no duplicated report, and the
		// fresh no-delivery response was never delivered through the channel.
		expect(prompts.length).toBe(0);
		expect(deliveredTexts).toEqual([storedAnswer]);
		expect(database.outbox.rows()).toHaveLength(1);
		expect(database.inbox.pendingByOrigin().find((row) => row.origin_key === originKey(target))?.n).toBe(1);
		expect(database.monitors.authoredOutput(eventId)).toBe(storedAnswer);
		expect(database.monitors.eventGet(eventId)?.stage).toBe("authored");
		expect(database.monitors.eventLiveLeaseOwner(eventId)).toBeUndefined();
	} finally {
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("a throwing claim-time recovery callback releases every batch lease and preserves committed output", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-claim-recovery-throw-"));
	const database = await Store.open(join(directory, "gateway.db"));
	let pipeline: MonitorPropagator | undefined;
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "claim-recovery-throw-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["rollback.changed"],
			burstPolicy: "coalesce",
			channelTarget: { origin: target },
			reportTo: target,
		});
		const answer = "Rollback finished: replica restored from snapshot 7.";
		const prompts: string[][] = [];
		let deliveries = 0;
		pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "monitor-session" }),
				respond: async (_sessionId, text) => {
					prompts.push(eventsFromPrompt(text).map(({ eventId }) => eventId));
					return JSON.stringify(
						eventsFromPrompt(text).map(({ eventId }) => ({
							eventId,
							note: "Checked; nothing to deliver.",
							deliver: false,
						})),
					);
				},
			}),
			memory: { enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: () => {
				deliveries++;
				if (deliveries === 1) throw new Error("adapter unavailable after admission");
			},
		});
		const recoveredId = pipeline.submit(monitor.monitorId, "rollback.changed", { run: 1 });
		const freshId = pipeline.submit(monitor.monitorId, "rollback.changed", { run: 2 });
		database.transaction((tx) => {
			database.monitors.authoredOutputCreate(tx, recoveredId, answer, true);
			database.monitors.eventUpdate(tx, recoveredId, "failed");
		});
		for (let attempt = 0; attempt < 400; attempt++) {
			if (
				database.monitors.eventLiveLeaseOwner(recoveredId) === undefined &&
				database.monitors.eventLiveLeaseOwner(freshId) === undefined &&
				database.monitors.eventGet(recoveredId)?.stage === "authored"
			)
				break;
			await Bun.sleep(5);
		}
		expect(deliveries).toBe(1);
		expect(database.monitors.eventGet(recoveredId)?.stage).toBe("authored");
		expect(database.monitors.authoredOutput(recoveredId)).toBe(answer);
		expect(database.outbox.rows()).toHaveLength(1);
		expect(database.monitors.eventLiveLeaseOwner(recoveredId)).toBeUndefined();
		expect(database.monitors.eventLiveLeaseOwner(freshId)).toBeUndefined();
		await pipeline.reconcile();
		await pipeline.reconcile();
		expect(prompts).toEqual([[freshId]]);
	} finally {
		pipeline?.dispose();
		await pipeline?.drain();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("reconcile retires the saved pointer left by a crash after authored output persisted", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-pointer-crash-"));
	const database = await Store.open(join(directory, "gateway.db"));
	let pipeline: MonitorPropagator | undefined;
	try {
		const storedAnswer = "Rollback finished: replica restored from snapshot 7.";
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "pointer-crash-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["rollback.changed"],
			burstPolicy: "serialize",
			channelTarget: { origin: target },
			reportTo: target,
		});
		const eventId = crypto.randomUUID();
		const pointerKey = `monitor_authoring_turn:${eventId}`;
		const pointer = JSON.stringify({
			sessionId: "monitor-session",
			opRef: "gw-m-crash-before-pointer-cleanup",
			eventIds: [eventId],
		});
		const now = Date.now();
		// Crash window: authored output persisted, but the batch pointer cleanup
		// did not run before the process died.
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "rollback.changed",
				payloadJson: JSON.stringify({ run: 1 }),
				firedAt: new Date(now).toISOString(),
			});
			database.monitors.eventUpdate(tx, eventId, "authored");
			database.monitors.authoredOutputCreate(tx, eventId, storedAnswer, true);
			database.core.metaSet(pointerKey, pointer);
		});
		const prompts: string[] = [];
		const delivered: ChatMessagePayload[] = [];
		const notifications: string[] = [];
		pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "monitor-session" }),
				respond: async (_sessionId, text) => {
					prompts.push(text);
					return JSON.stringify(
						eventsFromPrompt(text).map(({ eventId }) => ({
							eventId,
							note: "Checked; nothing to deliver.",
							deliver: false,
						})),
					);
				},
			}),
			memory: { enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => delivered.push(payload),
			notifyInbound: async (key) => {
				notifications.push(key);
			},
		});
		expect(database.core.metaGet(pointerKey)).toBe(pointer);
		expect(database.monitors.authoredOutput(eventId)).toBe(storedAnswer);

		await pipeline.reconcile();

		expect(database.core.metaGet(pointerKey)).toBeUndefined();
		expect(database.monitors.authoredOutput(eventId)).toBe(storedAnswer);
		expect(prompts).toHaveLength(0);
		expect(delivered.map((payload) => payload.text)).toEqual([storedAnswer]);
		expect(notifications).toEqual([originKey(target)]);
		expect(database.monitors.eventGet(eventId)?.stage).toBe("authored");
	} finally {
		pipeline?.dispose();
		await pipeline?.drain();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("stored-output recovery retires only the recovered event's pointer and preserves unfinished batch members", async () => {
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-pointer-batch-"));
	const database = await Store.open(join(directory, "gateway.db"));
	let pipeline: MonitorPropagator | undefined;
	try {
		const storedAnswer = "Rollback finished: replica restored from snapshot 7.";
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "pointer-batch-watch",
			trigger: { kind: "cron", schedule: "*/5 * * * *" },
			eventTypes: ["rollback.changed"],
			burstPolicy: "serialize",
			channelTarget: { origin: target },
		});
		const recoveredId = crypto.randomUUID();
		const unfinishedId = crypto.randomUUID();
		const sharedPointer = JSON.stringify({
			sessionId: "monitor-session",
			opRef: "gw-m-shared-batch",
			eventIds: [recoveredId, unfinishedId],
		});
		const now = Date.now();
		const leaseId = `lease-${crypto.randomUUID()}`;
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId: recoveredId,
				monitorId: monitor.monitorId,
				eventType: "rollback.changed",
				payloadJson: JSON.stringify({ run: 1 }),
				firedAt: new Date(now - 1_000).toISOString(),
			});
			database.monitors.eventUpdate(tx, recoveredId, "authored");
			database.monitors.authoredOutputCreate(tx, recoveredId, storedAnswer, true);
			database.core.metaSet(`monitor_authoring_turn:${recoveredId}`, sharedPointer);

			// The sibling in the same captured batch never persisted output and is
			// still owned by an unfinished dispatch.
			database.monitors.eventCreate(tx, {
				eventId: unfinishedId,
				monitorId: monitor.monitorId,
				eventType: "rollback.changed",
				payloadJson: JSON.stringify({ run: 2 }),
				firedAt: new Date(now).toISOString(),
			});
			database.monitors.eventUpdate(tx, unfinishedId, "dispatched");
			database.monitors.eventAcquireLease(tx, unfinishedId, "live-dispatch", leaseId, 60_000);
			database.core.metaSet(`monitor_authoring_turn:${unfinishedId}`, sharedPointer);
		});
		const prompts: string[] = [];
		pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPortFromScript({
				bind: async () => ({ sessionId: "monitor-session" }),
				respond: async (_sessionId, text) => {
					prompts.push(text);
					return JSON.stringify(
						eventsFromPrompt(text).map(({ eventId }) => ({
							eventId,
							note: "Checked; nothing to deliver.",
							deliver: false,
						})),
					);
				},
			}),
			memory: { enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: () => {},
		});

		await pipeline.reconcile();

		expect(database.core.metaGet(`monitor_authoring_turn:${recoveredId}`)).toBeUndefined();
		expect(database.core.metaGet(`monitor_authoring_turn:${unfinishedId}`)).toBe(sharedPointer);
		expect(database.monitors.authoredOutput(recoveredId)).toBe(storedAnswer);
		expect(database.monitors.authoredOutput(unfinishedId)).toBeUndefined();
		expect(prompts).toHaveLength(0);
	} finally {
		pipeline?.dispose();
		await pipeline?.drain();
		database.close();
		await rm(directory, { recursive: true, force: true });
	}
});
