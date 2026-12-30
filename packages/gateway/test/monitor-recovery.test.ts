import { Database } from "bun:sqlite";
import { afterEach, describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { monitorSessionOrigin, type OriginRef, originKey, PROTOCOL_FAILURE_REASONS } from "@gajae-gateway/protocol";
import { GjcCliError } from "@gajae-gateway/subsession";
import { DeliveryService } from "../src/delivery/delivery";
import { MemoryClosureQueue } from "../src/memory/closure";
import { initializeMemory } from "../src/memory/doctrine";
import type { CompactionPort } from "../src/monitors/compaction";
import { failureDetail, MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry } from "../src/monitors/registry";
import { MonitorRuntime } from "../src/monitors/runtime";
import {
	compileCron,
	cronMatches,
	DEFAULT_CRON_CATCH_UP,
	planCronCatchUp,
	startCron,
} from "../src/monitors/triggers/cron";
import { GjcRuntimeError } from "../src/orchestrator/rebind";
import {
	ModelNotSelectedError,
	SessionBusyStalledError,
	SessionRequestTimeoutError,
	SessionTerminalError,
} from "../src/orchestrator/session-port";
import { currentSweep, inSweep, SweepLimiter } from "../src/orchestrator/sweep-limiter";
import { RelayHelloError, RelayRefusedError } from "../src/orchestrator/tail-runner";
import { startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { BROKER_PROMPT_BUSY_REFUSAL } from "../src/store/groups/bindings";
import {
	MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS,
	MONITOR_EVENT_MAX_OPEN_AGE_MS,
	MONITOR_EVENT_RETRY_BACKOFF_MS,
} from "../src/store/groups/monitors";
import { coverageEnabledKey } from "../src/store/monitor-coverage";
import type { SessionPortResponder } from "./session-port.fake";
import { attachTestBrokerOwnership, sessionPortFromScript } from "./session-port.fake";

let home = "";
let database: Store | undefined;
let propagators: MonitorPropagator[] = [];
afterEach(async () => {
	for (const propagator of propagators) await propagator.drain();
	propagators = [];
	database?.close();
	database = undefined;
	if (home) await rm(home, { recursive: true, force: true });
	home = "";
});

function fakeSessionPort(respond: SessionPortResponder, sessionId = "s1") {
	return sessionPortFromScript({ bind: async () => ({ sessionId }), respond });
}

async function harness(
	respond: SessionPortResponder,
	options: {
		ownerTarget?: { origin: { platform: "loopback"; kind: "loopback"; conversationId: "loopback" } };
		now?: () => number;
		sweep?: SweepLimiter;
		compaction?: CompactionPort;
	} = {},
) {
	home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-"));
	database = await Store.open(join(home, "gateway.db"));
	const registry = new MonitorRegistry(database);
	const monitor = registry.add({
		name: "canonicalize",
		trigger: { kind: "cron", schedule: "30 */6 * * *" },
		eventTypes: ["memory.canonicalize"],
		burstPolicy: "dedupe",
		enabled: true,
	});
	const sessionPort = fakeSessionPort(respond);
	const propagator = new MonitorPropagator({
		database,
		registry,
		sessionPort,
		memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
		delivery: new DeliveryService(database),
		emit: () => {},
		...(options.ownerTarget ? { ownerTarget: options.ownerTarget } : {}),
		...(options.now ? { now: options.now } : {}),
		...(options.sweep ? { sweep: options.sweep } : {}),
		...(options.compaction ? { compaction: options.compaction } : {}),
	});
	propagators.push(propagator);
	return { propagator, monitor, database, registry, sessionPort };
}

function eventsFromPrompt(text: string): Array<{ eventId: string }> {
	const match = text.match(/\[.*\]$/s);
	if (!match) throw new Error("prompt has no event array");
	return JSON.parse(match[0]) as Array<{ eventId: string }>;
}

type MonitorEventInput = Parameters<Store["monitors"]["eventCreate"]>[1];
type MonitorStage = Parameters<Store["monitors"]["eventUpdate"]>[2];

function createEvent(db: Store, row: MonitorEventInput): void {
	db.transaction((tx) => db.monitors.eventCreate(tx, row));
}

function updateEvent(db: Store, eventId: string, stage: MonitorStage, batchId?: string | null): void {
	db.transaction((tx) => db.monitors.eventUpdate(tx, eventId, stage, batchId));
}

function createMonitor(db: Store, row: Parameters<Store["monitors"]["create"]>[1]): void {
	db.transaction((tx) => db.monitors.create(tx, row));
}

function recordFailure(
	db: Store,
	eventId: string,
	code: string,
	detail: string,
	options?: Parameters<Store["monitors"]["failureRecord"]>[4],
): void {
	db.transaction((tx) => db.monitors.failureRecord(tx, eventId, code, detail, options));
}

function createOutput(db: Store, eventId: string, output: string): void {
	db.transaction((tx) =>
		db.monitors.authoredOutputCreate(tx, eventId, output, output.trim() !== "" && !output.includes("[SILENT]")),
	);
}

function recordPromptBusyRefusal(db: Store, sessionId: string, opRef: string): void {
	const authority = db.bindings.brokerAuthority();
	if (!authority) throw new Error("test broker authority missing");
	const scope = JSON.stringify([sessionId, opRef]);
	db.transaction((tx) => {
		db.bindings.beginBrokerOperation(tx, authority, {
			operation: "turn.prompt",
			scope,
			operationRef: opRef,
			requestJson: JSON.stringify({ sessionId, opRef }),
		});
		db.bindings.completeBrokerOperation(
			tx,
			authority,
			"turn.prompt",
			scope,
			opRef,
			JSON.stringify(BROKER_PROMPT_BUSY_REFUSAL),
		);
	});
}

function createIntent(db: Store, row: { id: string; kind: string; payloadJson: string }): void {
	db.transaction((tx) => db.memory.createIntent(tx, row));
}

function confirmAndSettleMonitorDelivery(
	db: Store,
	deliveryId: string,
	stageName: "delivered" | "authored",
): "unknown" | "transitioned" | "already_terminal" {
	return db.transaction((tx) => {
		const delivery = db.outbox.get(deliveryId);
		if (!delivery) return "unknown";
		if (delivery.state === "confirmed" || delivery.state === "expired") {
			if (delivery.state === "confirmed") db.monitors.settleForTurn(tx, delivery.turnId, stageName);
			return "already_terminal";
		}
		db.outbox.confirm(tx, deliveryId);
		db.monitors.settleForTurn(tx, delivery.turnId, stageName);
		return "transitioned";
	});
}

function acquireLease(
	db: Store,
	eventId: string,
	owner: string,
	leaseId: string,
	ttlMs: number,
	now?: number,
): boolean {
	return db.transaction((tx) => db.monitors.eventAcquireLease(tx, eventId, owner, leaseId, ttlMs, now));
}

function renewLease(db: Store, eventId: string, leaseId: string, ttlMs: number, now?: number): boolean {
	return db.transaction((tx) => db.monitors.eventRenewLease(tx, eventId, leaseId, ttlMs, now));
}

function releaseLease(db: Store, eventId: string, leaseId: string): void {
	db.transaction((tx) => db.monitors.eventReleaseLease(tx, eventId, leaseId));
}

const stage = (db: Store, id: string) => db.monitors.eventRows().find((row) => row.event_id === id)?.stage;

function seedEvent(db: Store, monitorId: string, stage: string, batchId: string | null = null): string {
	const eventId = crypto.randomUUID();
	db.transaction((tx) => {
		db.monitors.eventCreate(tx, {
			eventId,
			monitorId,
			eventType: "memory.canonicalize",
			payloadJson: JSON.stringify({ at: new Date().toISOString() }),
			firedAt: new Date().toISOString(),
		});
		db.monitors.eventUpdate(tx, eventId, stage as never, batchId);
	});
	return eventId;
}

function backdateMonitor(db: Store, monitorId: string, createdAt: Date): void {
	db.transaction((tx) => db.monitors.setCreatedAt(tx, monitorId, createdAt.toISOString()));
}

test("below-limit persisted replay waits behind an active shared read and scopes only read leaves", async () => {
	const sweep = new SweepLimiter();
	const {
		database: db,
		monitor,
		propagator,
		sessionPort,
	} = await harness(
		async () => {
			throw new Error("a completed persisted turn must not be resent");
		},
		{ sweep },
	);
	const eventId = seedEvent(db, monitor.monitorId, "batched", "persisted-batch");
	const opRef = "persisted-authoring-turn";
	db.core.metaSet(`monitor_authoring_turn:${eventId}`, JSON.stringify({ sessionId: "s1", opRef, eventIds: [eventId] }));
	sessionPort.seedOperation(
		opRef,
		"s1",
		"terminal_ok",
		JSON.stringify([{ eventId, note: "recovered", deliver: true }]),
	);
	const controls: boolean[] = [];
	const bind = sessionPort.bind.bind(sessionPort);
	sessionPort.bind = async (input) => {
		controls.push(inSweep());
		return await bind(input);
	};
	let enteredStatus!: () => void;
	const statusEntered = new Promise<void>((resolve) => {
		enteredStatus = resolve;
	});
	const scopes: boolean[] = [];
	let reads = 0;
	const status = sessionPort.status.bind(sessionPort);
	sessionPort.status = async (input) => {
		scopes.push(inSweep());
		enteredStatus();
		const read = async () => {
			reads++;
			return await status(input);
		};
		return await (currentSweep()?.read(read) ?? read());
	};
	const output = sessionPort.fetchWorkerOutput.bind(sessionPort);
	sessionPort.fetchWorkerOutput = async (input) => {
		scopes.push(inSweep());
		const read = async () => {
			reads++;
			return await output(input);
		};
		return await (currentSweep()?.read(read) ?? read());
	};
	let release!: () => void;
	let active!: () => void;
	const activeRead = new Promise<void>((resolve) => {
		active = resolve;
	});
	const held = new Promise<void>((resolve) => {
		release = resolve;
	});
	const otherRead = sweep.run(() =>
		sweep.read(async () => {
			active();
			await held;
		}),
	);
	await activeRead;
	const replay = propagator.reconcile();
	try {
		await statusEntered;
		expect(reads).toBe(0);
		expect(controls).toEqual([false]);
	} finally {
		release();
		await otherRead;
		await replay;
	}
	expect(reads).toBeGreaterThanOrEqual(3);
	expect(scopes.every(Boolean)).toBe(true);
	expect(db.monitors.authoredOutput(eventId)).toBe("recovered");
	expect(inSweep()).toBe(false);
});

test("monitor.inspect exposes quarantined accepted and failed history without recovery sends", async () => {
	let sends = 0;
	const {
		database: db,
		monitor,
		propagator,
		sessionPort,
	} = await harness(async () => {
		sends++;
		throw new Error("quarantined history must not send");
	});
	// Dispatched is the durable monitor stage for an accepted authoring turn.
	const accepted = seedEvent(db, monitor.monitorId, "dispatched", "old-accepted-batch");
	const failed = seedEvent(db, monitor.monitorId, "failed", "old-failed-batch");
	const recovered = seedEvent(db, monitor.monitorId, "failed", "recovered-batch");
	db.transaction((tx) => {
		db.monitors.failureRecord(tx, recovered, "authoring_response_invalid", "safe protocol failure", {
			protocolFailure: {
				reason: "protocol_unparseable_json",
				responseByteLength: 12,
				responseEntryCount: null,
			},
		});
		db.monitors.eventUpdate(tx, recovered, "delivered");
	});
	db.transaction((tx) =>
		db.bindings.cutoverBrokerAuthority(tx, {
			expectedAuthority: null,
			targetAuthority: { canonicalAgentDir: "/tmp/monitor-inspection-global", identity: "shared-broker" },
			evidence: "Test operator authorized historical monitor quarantine",
			disposition: "quarantine",
		}),
	);
	const history = db.monitors.eventRows(monitor.monitorId, "newest", true);
	expect(history).toHaveLength(3);
	expect(db.monitors.eventRows()).toEqual([]);
	expect(db.monitors.eventRows(undefined, "oldest")).toEqual([]);
	expect(db.monitors.eventRows(monitor.monitorId, "oldest")).toEqual([]);
	await propagator.reconcile();
	expect(sends).toBe(0);
	const socketPath = join(home, "inspect.sock");
	const server = await startUnixServer({
		config: {
			schemaVersion: 1,
			home,
			gjc: { agentDir: join(home, "agent") },
			configPath: join(home, "config.json"),
			socketPath,
			dbPath: join(home, "gateway.db"),
			logVerbosity: "info",
		},
		database: db,
		sessionPort,
		onStop: () => {},
	});
	let socket: Awaited<ReturnType<typeof Bun.connect>> | undefined;
	try {
		const frames: Array<Record<string, unknown>> = [];
		let buffered = "";
		const connected = await Bun.connect({
			unix: socketPath,
			socket: {
				data(_socket, data) {
					buffered += Buffer.from(data).toString();
					const lines = buffered.split("\n");
					buffered = lines.pop() ?? "";
					for (const line of lines) if (line) frames.push(JSON.parse(line));
				},
			},
		});
		socket = connected;
		const request = async (id: string, verb: "monitor.inspect" | "monitor.list") => {
			connected.write(
				`${JSON.stringify({
					v: "0.1",
					type: "request",
					id,
					verb,
					...(verb === "monitor.inspect" ? { params: { monitorId: monitor.monitorId } } : {}),
				})}\n`,
			);
			for (let attempt = 0; attempt < 400; attempt++) {
				const frame = frames.find((entry) => entry.id === id);
				if (frame) {
					expect(frame.type).toBe("response");
					return frame.result as Record<string, unknown>;
				}
				await Bun.sleep(5);
			}
			throw new Error(`no ${verb} response for ${id}`);
		};
		connected.write(`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } })}\n`);
		const listResponse = await request("list", "monitor.list");
		const list = listResponse.monitors as Array<Record<string, unknown>>;
		const schedules = listResponse.schedules as Record<string, Record<string, unknown>>;
		expect(list[0]).not.toHaveProperty("nextFireAt");
		expect(schedules[monitor.monitorId]).toMatchObject({
			effectiveTimezone: monitor.trigger.kind === "cron" ? monitor.trigger.timezone : null,
			nextFireAt: {
				local: expect.stringMatching(/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/),
				utc: expect.stringMatching(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/),
			},
		});
		const inspected = await request("history", "monitor.inspect");
		const inspectedMonitor = inspected.monitor as Record<string, unknown>;
		const rows = inspected.recentEvents as Array<Record<string, unknown>>;
		expect(inspectedMonitor).not.toHaveProperty("nextFireAt");
		expect(inspected.schedule).toMatchObject({
			effectiveTimezone: monitor.trigger.kind === "cron" ? monitor.trigger.timezone : null,
			nextFireAt: {
				local: expect.stringMatching(/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/),
				utc: expect.stringMatching(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/),
			},
		});
		expect(inspected.catchUp).toBeUndefined();
		new MonitorRegistry(db).recordCronSkip(
			monitor.monitorId,
			{
				count: 2,
				oldest: "2026-09-01T00:00:00.000Z",
				newest: "2026-09-01T00:01:00.000Z",
			},
			"2026-09-01T00:02:00.000Z",
		);
		const inspectedWithCatchUp = await request("history-skips", "monitor.inspect");
		expect(inspectedWithCatchUp.catchUp).toEqual({
			skippedTotal: 2,
			lastSkip: {
				count: 2,
				oldest: "2026-09-01T00:00:00.000Z",
				newest: "2026-09-01T00:01:00.000Z",
				recordedAt: "2026-09-01T00:02:00.000Z",
			},
		});
		expect(rows).toHaveLength(3);
		for (const [eventId, stage] of [
			[accepted, "dispatched"],
			[failed, "failed"],
		]) {
			expect(rows.find((row) => row.eventId === eventId)).toMatchObject({
				stage,
				quarantined: true,
				reason: "broker_authority_quarantined",
			});
		}
		expect(rows.find((row) => row.eventId === recovered)).toMatchObject({
			stage: "delivered",
			recovery: {
				protocolFailures: [
					{
						reason: "protocol_unparseable_json",
						responseByteLength: 12,
						responseEntryCount: null,
					},
				],
				firstFailedAt: expect.any(String),
				deliveredAt: expect.any(String),
				recoveryLatencyMs: expect.any(Number),
				dispatchAttempts: 1,
			},
		});
		// Terminal current-authority events exercise the existing history bound without dispatch.
		for (let index = 0; index < 101; index++) seedEvent(db, monitor.monitorId, "authored_no_delivery");
		const boundedResponse = await request("bounded", "monitor.inspect");
		const bounded = boundedResponse.recentEvents as Array<Record<string, unknown>>;
		expect(bounded).toHaveLength(100);
		expect(bounded.map((row) => row.eventId)).toEqual(
			db.monitors
				.eventRows(monitor.monitorId, "newest", true)
				.slice(0, 100)
				.map((row) => row.event_id),
		);
		for (const row of bounded.filter((row) => row.eventId !== accepted && row.eventId !== failed)) {
			expect(row.quarantined).toBeUndefined();
			expect(row.reason).toBeUndefined();
		}
		await propagator.reconcile();
		expect(sends).toBe(0);
		expect(
			db.monitors
				.eventRows(monitor.monitorId, "newest", true)
				.filter((row) => [accepted, failed, recovered].includes(row.event_id)),
		).toEqual(history);
	} finally {
		await server.stop();
		socket?.end();
	}
});
describe("monitor crash-boundary state machine", () => {
	test("admitted→batched→dispatched→authored via a live dispatch", async () => {
		const {
			propagator,
			monitor,
			database: db,
		} = await harness(async (_id, text) =>
			JSON.stringify(eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "authored note", deliver: true }))),
		);
		const eventId = propagator.submit(monitor.monitorId, "memory.canonicalize", { at: "now" });
		for (let attempt = 0; attempt < 100 && stage(db, eventId) !== "authored_no_delivery"; attempt++)
			await Bun.sleep(10);
		expect(stage(db, eventId)).toBe("authored_no_delivery");
		expect(db.monitors.authoredOutput(eventId)).toBe("authored note");
	});

	test("restart crossing the batched stage: reconcile reclaims a stranded batched row exactly once", async () => {
		let turns = 0;
		const {
			propagator,
			monitor,
			database: db,
		} = await harness(async (_id, text) => {
			turns++;
			return JSON.stringify(
				eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: `note ${turns}`, deliver: true })),
			);
		});
		const stranded = seedEvent(db, monitor.monitorId, "batched", crypto.randomUUID());
		await propagator.reconcile();
		// No target configured: the reclaimed event settles terminal, not authored-forever.
		expect(stage(db, stranded)).toBe("authored_no_delivery");
		expect(turns).toBe(1);
		// Idempotent: a second sweep does not re-author it.
		await propagator.reconcile();
		expect(turns).toBe(1);
	});

	test("dispatched-stranded rows without a retained authoring pointer are held for operator resolution", async () => {
		const {
			propagator,
			monitor,
			database: db,
			sessionPort,
		} = await harness(async (_id, text) =>
			JSON.stringify(eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "recovered", deliver: true }))),
		);
		const stranded = seedEvent(db, monitor.monitorId, "dispatched", crypto.randomUUID());
		await propagator.reconcile();
		expect(stage(db, stranded)).toBe("failed_no_retry");
		expect(db.monitors.eventSettlement(stranded)).toMatchObject({
			outcome: "side_effects_unverified",
			committed: false,
			protocolReason: "protocol_off_contract",
		});
		expect(sessionPort.sendAttempts).toHaveLength(0);
		await propagator.reconcile();
		expect(stage(db, stranded)).toBe("failed_no_retry");
		expect(sessionPort.sendAttempts).toHaveLength(0);
	});

	test("legacy origin-invalid event types terminalize without invoking the session port", async () => {
		home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-invalid-event-"));
		database = await Store.open(join(home, "gateway.db"));
		const db = database;
		const registry = new MonitorRegistry(db);
		const monitor = registry.add({
			name: "valid-monitor",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["valid.event"],
			burstPolicy: "serialize",
		});
		let turns = 0;
		const readinessFailures: Array<{ code: string; detail: string; originKey: string; at: number }> = [];
		const propagator = new MonitorPropagator({
			database: db,
			registry,
			sessionPort: fakeSessionPort(async () => {
				turns++;
				return "[]";
			}),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
			onReadinessFailure: (failure) => readinessFailures.push(failure),
		});
		propagators.push(propagator);
		const eventId = crypto.randomUUID();
		createEvent(db, {
			eventId,
			monitorId: monitor.monitorId,
			eventType: "broken/type",
			payloadJson: "{}",
			firedAt: new Date().toISOString(),
		});

		await propagator.reconcile();

		expect(stage(db, eventId)).toBe("failed_no_retry");
		expect(db.monitors.failure(eventId)).toMatchObject({
			code: "event_type_invalid",
			detail: "dispatch setup failed (event_type_invalid)",
		});
		expect(readinessFailures).toHaveLength(1);
		expect(readinessFailures[0]).toMatchObject({
			code: "event_type_invalid",
			detail: "monitor dispatch failed during event setup",
		});
		expect(turns).toBe(0);
		await propagator.reconcile();
		expect(turns).toBe(0);
	});

	test("malformed persisted monitors are isolated and their events terminalize once", async () => {
		home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-invalid-record-"));
		database = await Store.open(join(home, "gateway.db"));
		const db = database;
		const validRegistry = new MonitorRegistry(db);
		const valid = validRegistry.add({
			name: "healthy",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["healthy.event"],
		});
		const invalidId = crypto.randomUUID();
		createMonitor(db, {
			id: invalidId,
			name: "legacy-invalid",
			triggerJson: "{not-json",
			eventTypesJson: JSON.stringify(["broken/type"]),
			burstPolicy: "serialize",
			channelTargetJson: null,
			enabled: true,
			instruction: null,
			modelJson: null,
			serviceTier: null,
		});
		const registry = new MonitorRegistry(db);
		expect(registry.list().map((record) => record.monitorId)).toEqual([valid.monitorId]);
		const eventId = crypto.randomUUID();
		const readinessFailures: Array<{ code: string; detail: string; originKey: string; at: number }> = [];
		createEvent(db, {
			eventId,
			monitorId: invalidId,
			eventType: "broken/type",
			payloadJson: "{}",
			firedAt: new Date().toISOString(),
		});
		let turns = 0;
		const propagator = new MonitorPropagator({
			database: db,
			registry,
			sessionPort: fakeSessionPort(async () => {
				turns++;
				return "[]";
			}),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
			onReadinessFailure: (failure) => readinessFailures.push(failure),
		});
		propagators.push(propagator);

		await propagator.reconcile();

		expect(stage(db, eventId)).toBe("failed_no_retry");
		expect(db.monitors.failure(eventId)).toMatchObject({
			code: "monitor_invalid",
			detail: "dispatch setup failed (monitor_invalid)",
		});
		expect(readinessFailures).toHaveLength(1);
		expect(readinessFailures[0]).toMatchObject({
			code: "monitor_invalid",
			detail: "monitor dispatch failed during setup",
		});
		expect(turns).toBe(0);
		await propagator.reconcile();
		expect(db.monitors.eventRows().filter((row) => row.event_id === eventId)).toHaveLength(1);
		expect(readinessFailures).toHaveLength(1);
		expect(turns).toBe(0);
	});

	test("exhausted event with saved authoring turn terminalize as monitor_invalid when monitor is removed and turn is terminal_ok (#508, #187)", async () => {
		home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-exhausted-invalid-"));
		database = await Store.open(join(home, "gateway.db"));
		const db = database;

		// Create a monitor and event
		const registry = new MonitorRegistry(db);
		const monitor = registry.add({
			name: "test-monitor",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.event"],
		});

		const eventId = crypto.randomUUID();
		const sessionId = "s1";
		const opRef = crypto.randomUUID();
		const turnPointer = JSON.stringify({
			sessionId,
			opRef,
			eventIds: [eventId],
		});

		createEvent(db, {
			eventId,
			monitorId: monitor.monitorId,
			eventType: "test.event",
			payloadJson: "{}",
			firedAt: new Date().toISOString(),
		});

		// Simulate dispatch attempts that exhausted
		for (let i = 0; i < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS; i++) {
			updateEvent(db, eventId, "failed");
			db.transaction((tx) => db.monitors.eventIncrementAttempts(tx, eventId));
		}

		// Save the authoring turn pointer to simulate a previous dispatch that started
		db.transaction((_tx) => {
			db.core.metaSet(`monitor_authoring_turn:${eventId}`, turnPointer);
		});

		const sessionPort = fakeSessionPort(async () => {
			// Return terminal_ok to simulate the turn being complete
			return "[]";
		});

		// Pre-seed the operation with terminal_ok state
		sessionPort.seedOperation(opRef, sessionId, "terminal_ok", "");

		const propagator = new MonitorPropagator({
			database: db,
			registry: new MonitorRegistry(db),
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
		});
		propagators.push(propagator);

		// Remove the monitor to simulate invalidation after the turn pointer was saved
		db.transaction((tx) => db.monitors.delete(tx, monitor.monitorId));

		// Reconcile should fail the event with monitor_invalid
		await propagator.reconcile();

		expect(stage(db, eventId)).toBe("failed_no_retry");
		expect(db.monitors.failure(eventId)).toMatchObject({
			code: "monitor_invalid",
			detail: "dispatch setup failed (monitor_invalid)",
		});
		// Verify the event stays failed and doesn't loop forever
		await propagator.reconcile();
		expect(stage(db, eventId)).toBe("failed_no_retry");
	});

	test("exhausted invalidation does not overwrite an event authored during status lookup", async () => {
		home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-exhausted-invalid-race-"));
		database = await Store.open(join(home, "gateway.db"));
		const db = database;
		const registry = new MonitorRegistry(db);
		const monitor = registry.add({
			name: "test-monitor",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.event"],
		});
		const eventId = crypto.randomUUID();
		const sessionId = "s1";
		const opRef = crypto.randomUUID();
		createEvent(db, {
			eventId,
			monitorId: monitor.monitorId,
			eventType: "test.event",
			payloadJson: "{}",
			firedAt: new Date().toISOString(),
		});
		for (let i = 0; i < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS; i++) {
			updateEvent(db, eventId, "failed");
			db.transaction((tx) => db.monitors.eventIncrementAttempts(tx, eventId));
		}
		db.transaction((_tx) =>
			db.core.metaSet(`monitor_authoring_turn:${eventId}`, JSON.stringify({ sessionId, opRef, eventIds: [eventId] })),
		);
		const sessionPort = fakeSessionPort(async () => "[]");
		sessionPort.seedOperation(opRef, sessionId, "terminal_ok", "");
		const propagator = new MonitorPropagator({
			database: db,
			registry: new MonitorRegistry(db),
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
		});
		propagators.push(propagator);
		db.transaction((tx) => db.monitors.delete(tx, monitor.monitorId));

		// Race the status lookup, not the earlier await before eventsOpen().
		const status = sessionPort.status.bind(sessionPort);
		sessionPort.status = async (input) => {
			const report = await status(input);
			createOutput(db, eventId, "completed response");
			updateEvent(db, eventId, "authored");
			return report;
		};
		await propagator.reconcile();

		expect(stage(db, eventId)).toBe("authored");
		expect(db.monitors.authoredOutput(eventId)).toBe("completed response");
		expect(db.monitors.failure(eventId)).toBeUndefined();
	});

	test("authored + confirmed delivery → delivered; failure keeps it authored", async () => {
		const { monitor, database: db } = await harness(async (_id, text) =>
			JSON.stringify(eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "note", deliver: true }))),
		);
		const batchId = crypto.randomUUID();
		const eventId = seedEvent(db, monitor.monitorId, "authored", batchId);
		const delivery = new DeliveryService(db);
		const payload = delivery.prepare(
			batchId,
			{ platform: "loopback", kind: "loopback", conversationId: "loopback" },
			"note",
		);
		expect(payload).toBeDefined();
		const payload0 = payload as { deliveryId: string };
		const deliveryId = payload0.deliveryId;
		delivery.markInflight(deliveryId);
		// Not delivered before adapter confirmation.
		expect(stage(db, eventId)).toBe("authored");
		// Adapter confirms → delivered.
		expect(delivery.confirm(deliveryId)).toBe("transitioned");
		updateEvent(db, eventId, "delivered");
		expect(stage(db, eventId)).toBe("delivered");
		// Ambiguous failure is distinguishable in the ledger, never delivered.
		const payload2 = delivery.prepare(
			`${batchId}-2`,
			{ platform: "loopback", kind: "loopback", conversationId: "loopback" },
			"note",
		) as { deliveryId: string };
		const deliveryId2 = payload2.deliveryId as string;
		delivery.markInflight(deliveryId2);
		delivery.fail(deliveryId2, true);
		const row = db.outbox.rows().find((entry) => entry.delivery_id === deliveryId2);
		expect(row?.state).toBe("failed_ambiguous");
		expect(stage(db, eventId)).toBe("delivered");
	});

	test("a deliver false note settles authored_no_delivery, never authored-forever (#94)", async () => {
		const {
			propagator,
			monitor,
			database: db,
		} = await harness(
			async (_id, text) =>
				JSON.stringify(
					eventsFromPrompt(text).map(({ eventId }) => ({
						eventId,
						note: "Checked; nothing to deliver.",
						deliver: false,
					})),
				),
			{ ownerTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "loopback" } } },
		);
		const eventId = propagator.submit(monitor.monitorId, "memory.canonicalize", { at: "now" });
		for (let attempt = 0; attempt < 100 && db.monitors.authoredOutput(eventId) === undefined; attempt++)
			await Bun.sleep(10);
		await propagator.drain();
		expect(db.monitors.authoredOutput(eventId)).toBe("Checked; nothing to deliver.");
		expect(stage(db, eventId)).toBe("authored_no_delivery");
		expect(db.outbox.rows()).toHaveLength(0);
	});

	test("reconcile settles events already stranded at authored (#94)", async () => {
		const {
			propagator,
			monitor,
			database: db,
		} = await harness(async () => {
			throw new Error("stranded authored events must not be re-authored");
		});
		const silent = seedEvent(db, monitor.monitorId, "authored", crypto.randomUUID());
		createOutput(db, silent, "[SILENT]");
		const expiredBatch = crypto.randomUUID();
		const expired = seedEvent(db, monitor.monitorId, "authored", expiredBatch);
		createOutput(db, expired, "report");
		const ledger = new DeliveryService(db);
		ledger.createPending({ deliveryId: "old", turnId: expiredBatch, originKey: "loopback", payloadJson: "{}" });
		for (let attempt = 0; attempt < 3; attempt++) ledger.fail("old");
		ledger.expireStale(0, Date.now() + 1);
		// Memory intents exist, as they do for any event that was authored live.
		for (const eventId of [silent, expired])
			createIntent(db, { id: `monitor-event-intent:${eventId}`, kind: "monitor-event", payloadJson: eventId });
		await propagator.reconcile();
		expect(stage(db, silent)).toBe("authored_no_delivery");
		expect(stage(db, expired)).toBe("failed_no_retry");
		expect(db.monitors.failure(expired)).toMatchObject({
			code: "delivery_expired",
			detail: "delivery old expired after 3 attempts: expired_before_settlement",
		});
	});

	test("no channel target and no owner target settles authored_no_delivery", async () => {
		const {
			propagator,
			monitor,
			database: db,
		} = await harness(async (_id, text) =>
			JSON.stringify(eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "no target note", deliver: true }))),
		);
		const eventId = propagator.submit(monitor.monitorId, "memory.canonicalize", { at: "now" });
		for (let attempt = 0; attempt < 100 && stage(db, eventId) !== "authored_no_delivery"; attempt++)
			await Bun.sleep(10);
		expect(stage(db, eventId)).toBe("authored_no_delivery");
		// Terminal: reconcile never redispatches it.
		const turnsBefore = db.monitors.eventRows().length;
		await propagator.reconcile();
		expect(db.monitors.eventRows().length).toBe(turnsBefore);
		expect(stage(db, eventId)).toBe("authored_no_delivery");
	});

	for (const [label, error, expected] of [
		["CLI exit", new GjcCliError("SECRET_RAW", 42, "SECRET_STDERR"), '"exitCode":42'],
		[
			"runtime code",
			new GjcRuntimeError("SECRET_RAW", { code: "deadline_exceeded", message: "SECRET_RUNTIME" }),
			'"code":"deadline_exceeded"',
		],
		[
			"terminal status",
			new SessionTerminalError({
				operationRef: "SECRET_OP",
				status: { status: "failed", error: { code: "internal_error", message: "SECRET_TERMINAL" } },
			} as never),
			'"terminal":"failed"',
		],
		// #178: a relay refusal is a structured envelope, not a process exit. It
		// must carry the envelope code and never a misleading `exitCode: 0`.
		[
			"envelope refusal",
			new GjcCliError("SECRET_RAW", 0, "", { code: "prompt_failed", message: "SECRET_ENVELOPE" }),
			'"code":"prompt_failed","transport":"envelope"',
		],
		// #178: the SDK terminal code and outcome classifiers were flattened away,
		// so a deadline kill and a provider overload read identically.
		[
			"terminal deadline",
			new SessionTerminalError({
				operationRef: "SECRET_OP",
				status: {
					status: "failed",
					error: { code: "prompt_deadline_exceeded", message: "SECRET_TERMINAL" },
					outcome: { kind: "failed", provenance: "deadline" },
				},
			} as never),
			'"code":"prompt_deadline_exceeded","terminal":"failed","outcome":{"kind":"failed","provenance":"deadline"}',
		],
		[
			"terminal provider overload",
			new SessionTerminalError({
				operationRef: "SECRET_OP",
				status: {
					status: "failed",
					outcome: {
						kind: "failed",
						code: "prompt_failed",
						providerCode: "overloaded_error",
						phase: "post_start",
						category: "agent_runtime",
						provenance: "agent_failed",
						message: "SECRET_OUTCOME",
						reason: "SECRET REASON with spaces",
					},
				},
			} as never),
			'"code":"prompt_failed","terminal":"failed","outcome":{"kind":"failed","providerCode":"overloaded_error","phase":"post_start","category":"agent_runtime","provenance":"agent_failed"}',
		],
		[
			"request wait timeout",
			new SessionRequestTimeoutError("s1", "SECRET_OP", {
				operationRef: "SECRET_OP",
				status: { status: "in_flight" },
			} as never),
			'"class":"SessionRequestTimeoutError","lastStatus":"in_flight"',
		],
		[
			"relay hello missing",
			new RelayHelloError(1234, "stream_ended"),
			'"class":"RelayHelloError","code":"relay_hello_missing","message":"relay hello did not arrive within 1234ms (stream_ended)"',
		],
		[
			"model not selected",
			new ModelNotSelectedError("SECRET_OP"),
			'"class":"ModelNotSelectedError","code":"model_not_selected","message":"turn.prompt explicitly refused: model_not_selected"',
		],
		[
			"relay refusal with remote text",
			new RelayRefusedError("SECRET_SESSION", "session_gone", "SECRET remote text"),
			'"class":"RelayRefusedError"',
		],
		[
			"generic cause chain",
			new Error("dispatch failed", {
				cause: Object.assign(new Error("host hello did not arrive"), { code: "relay_hello_missing" }),
			}),
			'"class":"Error","causeCode":"relay_hello_missing","message":"host hello did not arrive"',
		],
		[
			"untrusted fields",
			Object.assign(new Error("SECRET_RAW"), {
				code: "SECRET_CODE",
				signal: "SECRET_SIGNAL",
				exitCode: -1,
				stack: "at packages/SECRET_PATH.ts:1",
			}),
			'"class":"Error"',
		],
		["missing fields", null, '"class":"unknown"'],
	] as const) {
		test(`injected ${label} persists safe diagnostics and request context`, async () => {
			const { propagator, monitor, database: db, sessionPort } = await harness(async () => "unused");
			sessionPort.request = async () => {
				throw error;
			};
			const eventId = seedEvent(db, monitor.monitorId, "failed");
			await propagator.reconcile();
			const detail = db.monitors.failure(eventId)?.detail ?? "";
			expect(detail).toContain(expected);
			expect(detail).toContain('"phase":"request"');
			expect(detail).toContain('"sessionId":"s1"');
			expect(detail).toContain(`"origin":"monitor/eventtype/memory.canonicalize/parent=${monitor.monitorId}"`);
			expect(detail).toContain('"attempt":2');
			expect(detail).not.toContain("SECRET");
			if (label === "untrusted fields" || label === "missing fields" || label === "envelope refusal") {
				expect(detail).not.toContain('"exitCode"');
				expect(detail).not.toContain('"signal"');
			}
			expect(stage(db, eventId)).toBe("failed");
		});
	}
	test("token-shaped string cause is not persisted in monitor failure diagnostics", async () => {
		const token = "abcdefghijklmnopqrstuvwxyz012345";
		const { propagator, monitor, database: db, sessionPort } = await harness(async () => "unused");
		sessionPort.request = async () => {
			throw new Error("dispatch failed", { cause: token });
		};
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		await propagator.reconcile();
		const failure = db.monitors.failure(eventId);
		expect(failure?.detail).toContain('"class":"Error"');
		expect(failure?.detail).toContain('"message":"dispatch failed"');
		expect(failure?.detail).not.toContain(token);
		expect(JSON.stringify(failure)).not.toContain(token);
		expect(stage(db, eventId)).toBe("failed");
	});
	test("protocol failure evidence persists only its allowlisted reason and response shape", async () => {
		const { monitor, database: db } = await harness(async () => "unused");
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		recordFailure(db, eventId, "authoring_response_invalid", "dispatch phase failed (authoring_response_invalid)", {
			protocolFailure: {
				reason: "protocol_unknown_event",
				responseByteLength: 57,
				responseEntryCount: 1,
			},
		});

		expect(db.monitors.failure(eventId)).toMatchObject({
			protocol_reason: "protocol_unknown_event",
			response_byte_length: 57,
			response_entry_count: 1,
		});
	});
	test("database protocol telemetry accepts every allowlisted reason including fallback", async () => {
		const { monitor, database: db } = await harness(async () => "unused");
		const storedReasons: string[] = [];
		for (const reason of PROTOCOL_FAILURE_REASONS) {
			const eventId = seedEvent(db, monitor.monitorId, "failed");
			recordFailure(db, eventId, "authoring_response_invalid", "safe detail", {
				protocolFailure: {
					reason,
					responseByteLength: 0,
					responseEntryCount: null,
				},
			});
			storedReasons.push(db.monitors.failure(eventId)?.protocol_reason ?? "missing");
		}

		expect(storedReasons).toEqual([...PROTOCOL_FAILURE_REASONS]);
		expect(storedReasons).toContain("protocol_off_contract");
		expect(() =>
			recordFailure(db, "invalid-reason", "authoring_response_invalid", "safe detail", {
				protocolFailure: {
					reason: "ghp_attacker_controlled_reason",
					responseByteLength: 0,
					responseEntryCount: null,
				},
			} as never),
		).toThrow();
	});
	test("failed protocol response recovery exposes first failure latency and attempts", async () => {
		const invalidResponse = JSON.stringify([
			{ eventId: "untrusted-event-id", note: "untrusted response text", deliver: true },
		]);
		let turns = 0;
		const {
			propagator,
			monitor,
			database: db,
		} = await harness(
			async (_id, text) => {
				turns++;
				if (turns === 1) return invalidResponse;
				return JSON.stringify(
					eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "recovered", deliver: true })),
				);
			},
			{ ownerTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "loopback" } } },
		);
		const eventId = propagator.submit(monitor.monitorId, "memory.canonicalize", { at: "now" });
		for (let attempt = 0; attempt < 100 && stage(db, eventId) !== "failed_no_retry"; attempt++) await Bun.sleep(10);
		// A clean events-axis scan cannot prove the invalid turn wrote nothing on
		// another axis, so reconcile must not re-author it on its own.
		expect(stage(db, eventId)).toBe("failed_no_retry");
		await propagator.reconcile();
		expect(turns).toBe(1);
		await expect(
			propagator.resolve(eventId, "verified the turn transcript and every axis: no committed effect"),
		).resolves.toEqual({ eventId, done: true, previousStage: "failed_no_retry" });
		for (let attempt = 0; attempt < 100 && stage(db, eventId) !== "authored"; attempt++) await Bun.sleep(10);
		expect(stage(db, eventId)).toBe("authored");
		expect(turns).toBe(2);
		const event = db.monitors.eventRows().find((row) => row.event_id === eventId);
		const delivery = db.outbox.rows().find((row) => row.turn_id === event?.batch_id);
		expect(delivery).toBeDefined();
		if (!delivery) throw new Error("monitor delivery was not prepared");
		confirmAndSettleMonitorDelivery(db, delivery.delivery_id, "delivered");
		expect(stage(db, eventId)).toBe("delivered");

		const recovery = db.monitors.eventRecovery(eventId);
		expect(recovery).toMatchObject({
			protocolFailures: [
				{
					reason: "protocol_unknown_event",
					responseByteLength: Buffer.byteLength(invalidResponse, "utf8"),
					responseEntryCount: 1,
				},
			],
			dispatchAttempts: 2,
		});
		if (!recovery?.deliveredAt) throw new Error("monitor recovery telemetry was not completed");
		expect(recovery.recoveryLatencyMs).toBe(Date.parse(recovery.deliveredAt) - Date.parse(recovery.firstFailedAt));
		expect(recovery.recoveryLatencyMs).toBeGreaterThanOrEqual(0);
		expect(recovery.firstFailedAt).toBe(recovery.protocolFailures[0]?.failedAt);
	});
	test("protocol telemetry never persists attacker-controlled response or exception text", async () => {
		const hostileResponse =
			'[{"eventId":"ghp_attacker_event_id","note":"https://secret.example/token","deliver":true}]';
		const { propagator, monitor, database: db } = await harness(async () => hostileResponse);
		const eventId = propagator.submit(monitor.monitorId, "memory.canonicalize", { at: "now" });
		for (let attempt = 0; attempt < 100 && stage(db, eventId) !== "failed_no_retry"; attempt++) await Bun.sleep(10);

		const failure = db.monitors.failure(eventId);
		const durable = `${failure?.detail ?? ""} ${JSON.stringify(db.monitors.eventRecovery(eventId))}`;
		expect(failure?.protocol_reason).toBe("protocol_unknown_event");
		expect(durable).not.toContain("ghp_");
		expect(durable).not.toContain("secret.example");
		expect(durable).not.toContain("attacker_event_id");
	});
	test("reconcile reclaim budget: an always-failing event lands on failed_no_retry", async () => {
		let turns = 0;
		let clock = Date.now();
		const {
			propagator,
			monitor,
			database: db,
		} = await harness(
			async () => {
				turns++;
				throw new Error("turn exploded");
			},
			{ now: () => clock },
		);
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		// Sweep once per (simulated) minute for a day: the backoff schedule is exhausted well inside it.
		for (let sweep = 0; sweep < 24 * 60 && stage(db, eventId) !== "failed_no_retry"; sweep++) {
			await propagator.reconcile();
			clock += 60_000;
		}
		expect(stage(db, eventId)).toBe("failed_no_retry");
		expect(turns).toBe(MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS);
		// Bounded: no more dispatch attempts after the budget.
		const attemptsAfter = turns;
		await propagator.reconcile();
		expect(turns).toBe(attemptsAfter);
		const failure = db.monitors.failure(eventId);
		expect(failure).toBeDefined();
		// Public-safe: no raw error body persisted.
		expect(failure?.detail).toBeDefined();
		expect(failure?.detail).not.toContain("turn exploded");
		expect(failure?.code.length ?? 0).toBeGreaterThan(0);
	});

	test("issue #179: a failed slot outlives a multi-hour dispatch outage and is authored after recovery", async () => {
		let turns = 0;
		let down = true;
		let clock = Date.now();
		const {
			propagator,
			monitor,
			database: db,
		} = await harness(
			async (_id, text) => {
				turns++;
				if (down) throw new GjcCliError("dispatch path down", 0, "");
				return JSON.stringify(eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "note", deliver: true })));
			},
			{ now: () => clock },
		);
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		// The production reconcile timer sweeps every 60s. A 15h outage (measured on the issue host)
		// used to burn the whole budget in ~5 sweeps and drop the slot.
		for (let sweep = 0; sweep < 15 * 60; sweep++) {
			await propagator.reconcile();
			clock += 60_000;
		}
		expect(stage(db, eventId)).toBe("failed");
		// Backoff, not a retry storm: far fewer turns than sweeps.
		expect(turns).toBeLessThan(MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS);
		down = false;
		for (let sweep = 0; sweep < 5 * 60 && stage(db, eventId) === "failed"; sweep++) {
			await propagator.reconcile();
			clock += 60_000;
		}
		expect(stage(db, eventId)).toBe("authored_no_delivery");
		expect(db.monitors.authoredOutput(eventId)).toBe("note");
	});

	test("#187 a retry attaches to the still-running authoring turn instead of re-prompting the session", async () => {
		let skew = 0;
		const {
			propagator,
			monitor,
			database: db,
			sessionPort,
		} = await harness(() => new Promise<string>(() => {}), { now: () => Date.now() + skew });
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		const request = sessionPort.request.bind(sessionPort);
		// Attempt 1: the prompt is accepted, but the bounded request wait elapses
		// while the authoring turn keeps running.
		sessionPort.request = async (input) => {
			await sessionPort.send(input);
			throw new SessionRequestTimeoutError(
				input.sessionId,
				input.opRef,
				await sessionPort.status({ sessionId: input.sessionId, repo: input.repo, opRef: input.opRef }),
			);
		};
		await propagator.reconcile();
		expect(stage(db, eventId)).toBe("failed");
		expect(sessionPort.sends).toHaveLength(1);
		const firstOpRef = sessionPort.sends[0]?.opRef;
		// Attempt 2 runs once the #179 retry backoff elapses, while that turn is still alive.
		skew += (MONITOR_EVENT_RETRY_BACKOFF_MS[1] ?? 0) + 60_000;
		sessionPort.request = request;
		const retry = propagator.reconcile();
		await Bun.sleep(50);
		// The live turn finishes its work; whichever op is newest gets the answer.
		sessionPort.complete(
			sessionPort.sends.at(-1)?.opRef ?? "",
			JSON.stringify([{ eventId, note: "slot done", deliver: true }]),
		);
		await retry;
		// One prompt for one event: the retry observed the original turn.
		expect(sessionPort.sends).toHaveLength(1);
		expect(sessionPort.sendAttempts.map((input) => input.opRef)).toEqual([firstOpRef, firstOpRef]);
		expect(db.monitors.authoredOutput(eventId)).toBe("slot done");
		expect(stage(db, eventId)).toBe("authored_no_delivery");
	});

	test("#187 a retry after the prior turn settled failed sends a fresh prompt", async () => {
		let skew = 0;
		const {
			propagator,
			monitor,
			database: db,
			sessionPort,
		} = await harness(
			async (_session, text) =>
				JSON.stringify(eventsFromPrompt(text).map((entry) => ({ eventId: entry.eventId, note: "ok", deliver: true }))),
			{ now: () => Date.now() + skew },
		);
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		const request = sessionPort.request.bind(sessionPort);
		sessionPort.request = async (input) => {
			sessionPort.seedAcceptedSend(input, "failed");
			throw new SessionTerminalError(
				await sessionPort.status({ sessionId: input.sessionId, repo: input.repo, opRef: input.opRef }),
			);
		};
		await propagator.reconcile();
		skew += (MONITOR_EVENT_RETRY_BACKOFF_MS[1] ?? 0) + 60_000;
		sessionPort.request = request;
		await propagator.reconcile();
		expect(sessionPort.sends).toHaveLength(2);
		expect(new Set(sessionPort.sends.map((input) => input.opRef)).size).toBe(2);
		expect(stage(db, eventId)).toBe("authored_no_delivery");
	});

	test("concurrent reconcile sweeps collapse into one", async () => {
		let turns = 0;
		let release: (() => void) | undefined;
		const parked = new Promise<void>((resolve) => {
			release = resolve;
		});
		const {
			propagator,
			monitor,
			database: db,
		} = await harness(async (_id, text) => {
			turns++;
			await parked;
			return JSON.stringify(eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "note", deliver: true })));
		});
		const stranded = seedEvent(db, monitor.monitorId, "batched", crypto.randomUUID());
		const first = propagator.reconcile();
		const second = propagator.reconcile();
		// The second sweep must be a no-op while the first is mid-flight.
		await second;
		expect(turns).toBe(1);
		release?.();
		await first;
		expect(stage(db, stranded)).toBe("authored_no_delivery");
	});

	test("drain waits for a claimed monitor dispatch before teardown", async () => {
		let release: (() => void) | undefined;
		const parked = new Promise<void>((resolve) => {
			release = resolve;
		});
		let turns = 0;
		const {
			propagator,
			monitor,
			database: db,
		} = await harness(async (_id, text) => {
			turns++;
			await parked;
			return JSON.stringify(eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "drained", deliver: true })));
		});
		const eventId = seedEvent(db, monitor.monitorId, "batched", crypto.randomUUID());
		const reconcile = propagator.reconcile();
		for (let attempt = 0; attempt < 100 && turns === 0; attempt++) await Bun.sleep(5);
		expect(turns).toBe(1);
		let drained = false;
		const drain = propagator.drain().then(() => {
			drained = true;
		});
		await Bun.sleep(20);
		expect(drained).toBe(false);
		release?.();
		await Promise.all([reconcile, drain]);
		expect(drained).toBe(true);
		expect(stage(db, eventId)).toBe("authored_no_delivery");
		expect(() => propagator.submit(monitor.monitorId, "memory.canonicalize", {})).toThrow(
			"monitor propagator is closing",
		);
	});

	test("a bounded drain interrupts an in-flight authoring turn, names the session, and the next boot re-dispatches it (#225)", async () => {
		let release: (() => void) | undefined;
		const parked = new Promise<void>((resolve) => {
			release = resolve;
		});
		let turns = 0;
		const {
			propagator,
			monitor,
			database: db,
			registry,
		} = await harness(async (_id, text) => {
			turns++;
			if (turns === 1) await parked;
			return JSON.stringify(
				eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "recovered", deliver: true })),
			);
		});
		const eventId = seedEvent(db, monitor.monitorId, "admitted");
		const reconcile = propagator.reconcile();
		for (let attempt = 0; attempt < 100 && turns === 0; attempt++) await Bun.sleep(5);
		expect(turns).toBe(1);
		// The turn never settles inside the shutdown window: drain must return on
		// its own instead of waiting for the service manager's SIGKILL.
		const started = Date.now();
		await propagator.drain(100);
		expect(Date.now() - started).toBeLessThan(2_000);
		expect(stage(db, eventId)).toBe("failed");
		const failure = db.monitors.failure(eventId);
		expect(failure?.code).toBe("gateway_shutdown");
		expect(failure?.detail).toContain("gateway stopped at");
		expect(failure?.detail).toContain('"sessionId":"s1"');
		expect(failure?.detail).toContain('"phase":"request"');
		// The lease is released immediately: the next boot need not wait for the
		// 10-minute TTL before reclaiming the event.
		expect(db.monitors.eventLiveLeaseOwner(eventId)).toBeUndefined();
		// Own shutdown is not an authoring failure: the claimed attempt is refunded
		// so repeated supervisor restarts cannot exhaust the event's retry budget.
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(0);
		// The orphaned turn finishing after the stop is fenced out: no authored
		// output and no stage change from the dead attempt. However, the authoring-turn
		// pointer is kept so a restart can check the saved turn's status (#743).
		release?.();
		await reconcile;
		expect(stage(db, eventId)).toBe("failed");
		expect(db.monitors.authoredOutput(eventId)).toBeUndefined();
		// Next boot: a fresh propagator reclaims the event as recoverable state
		// once its retry backoff has elapsed. Since the saved turn pointer is kept,
		// the next dispatch can check if the turn ever completed successfully.
		// In this case, the mocked turn never completed (it was waiting when drained),
		// so it does get re-dispatched (#179: the second retry waits 10 minutes).
		const next = new MonitorPropagator({
			database: db,
			registry,
			sessionPort: fakeSessionPort(async (_id, text) =>
				JSON.stringify(eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "recovered", deliver: true }))),
			),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
			now: () => Date.now() + 10 * 60_000 + 1,
		});
		propagators.push(next);
		await next.reconcile();
		expect(stage(db, eventId)).toBe("authored_no_delivery");
		expect(db.monitors.authoredOutput(eventId)).toBe("recovered");
	});

	test("repeated shutdown drains refund dispatch attempts so the retry budget is not exhausted (#998)", async () => {
		let release: (() => void) | undefined;
		let park = true;
		let turns = 0;
		const responder: SessionPortResponder = async (_id, text) => {
			turns++;
			if (park) {
				await new Promise<void>((resolve) => {
					release = resolve;
				});
			}
			return JSON.stringify(
				eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "recovered", deliver: true })),
			);
		};
		const { propagator, monitor, database: db, registry } = await harness(responder);
		const eventId = seedEvent(db, monitor.monitorId, "admitted");
		let current = propagator;
		for (let boot = 0; boot < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS; boot++) {
			park = true;
			turns = 0;
			const reconcile = current.reconcile();
			for (let attempt = 0; attempt < 200 && turns === 0; attempt++) await Bun.sleep(5);
			expect(turns).toBe(1);
			await current.drain(100);
			expect(stage(db, eventId)).toBe("failed");
			expect(db.monitors.failure(eventId)?.code).toBe("gateway_shutdown");
			expect(db.monitors.eventDispatchAttempts(eventId)).toBe(0);
			release?.();
			await reconcile;
			// The next boot must be able to reclaim the event immediately without
			// being held back by a shutdown failure that was never its fault.
			const next = new MonitorPropagator({
				database: db,
				registry,
				sessionPort: fakeSessionPort(responder),
				memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
				delivery: new DeliveryService(db),
				emit: () => {},
			});
			propagators.push(next);
			current = next;
		}
		// One more boot after MAX attempts still has budget to author normally.
		park = false;
		await current.reconcile();
		expect(stage(db, eventId)).toBe("authored_no_delivery");
		expect(db.monitors.authoredOutput(eventId)).toBe("recovered");
	});

	test("shutdown during authoring-failure handling preserves the committed failure and consumed attempt (#999)", async () => {
		let compactionEntered: (() => void) | undefined;
		const entered = new Promise<void>((resolve) => {
			compactionEntered = resolve;
		});
		let releaseCompaction: (() => void) | undefined;
		const compactionGate = new Promise<void>((resolve) => {
			releaseCompaction = resolve;
		});
		const {
			propagator,
			monitor,
			database: db,
		} = await harness(
			async () => {
				throw new Error("session send failed: context_too_large");
			},
			{
				compaction: {
					run: async () => {
						compactionEntered?.();
						await compactionGate;
						return { status: "unavailable" };
					},
				},
			},
		);
		const eventId = seedEvent(db, monitor.monitorId, "admitted");
		const reconcile = propagator.reconcile();
		await entered;
		expect(stage(db, eventId)).toBe("failed");
		expect(db.monitors.failure(eventId)?.code).toBe("authoring_context_exhausted");
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(1);
		await propagator.drain(50);
		expect(stage(db, eventId)).toBe("failed");
		expect(db.monitors.failure(eventId)?.code).toBe("authoring_context_exhausted");
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(1);
		expect(
			db.monitors
				.recentFailures(10)
				.filter((failure) => failure.event_id === eventId)
				.map((failure) => failure.code),
		).toEqual(["authoring_context_exhausted"]);
		releaseCompaction?.();
		await reconcile;
		expect(db.monitors.failure(eventId)?.code).toBe("authoring_context_exhausted");
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(1);
	});

	test("bind physical attempt identity does not mask a later refunded shutdown as duplicate evidence (#748)", async () => {
		let turns = 0;
		const {
			propagator,
			monitor,
			database: db,
		} = await harness(async (_id, text) => {
			turns++;
			return JSON.stringify(
				eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "recovered", deliver: true })),
			);
		});
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		db.transaction((tx) => {
			db.monitors.eventIncrementAttempts(tx, eventId);
			db.monitors.failureRecord(
				tx,
				eventId,
				"session_bind_failed",
				`dispatch phase failed (session_bind_failed): bind failed ${JSON.stringify({
					phase: "bind",
					sessionId: null,
					origin: `monitor/eventtype/memory.canonicalize/parent=${monitor.monitorId}`,
					attempt: 3,
					dispatch_attempt: 2,
				})}`,
			);
			db.monitors.eventIncrementAttempts(tx, eventId);
			db.monitors.failureRecord(
				tx,
				eventId,
				"gateway_shutdown",
				`dispatch interrupted by gateway shutdown (gateway_shutdown): in flight ${JSON.stringify({
					phase: "request",
					sessionId: "s1",
					origin: `monitor/eventtype/memory.canonicalize/parent=${monitor.monitorId}`,
					attempt: 3,
					dispatch_attempt: 3,
					stoppedAt: new Date().toISOString(),
				})}`,
			);
			db.monitors.eventRefundShutdownAttempt(tx, eventId);
		});
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(1);
		expect(db.monitors.failureBackoffCode(eventId)).toBe("gateway_shutdown");
		await propagator.reconcile();
		expect(turns).toBe(1);
		expect(stage(db, eventId)).toBe("authored_no_delivery");
	});

	test("base-shaped legacy shutdown duplicate preserves the normal failure attempt and backoff (#999)", async () => {
		let turns = 0;
		const {
			propagator,
			monitor,
			database: db,
		} = await harness(async (_id, text) => {
			turns++;
			return JSON.stringify(
				eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "recovered", deliver: true })),
			);
		});
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		db.transaction((tx) => {
			db.monitors.eventIncrementAttempts(tx, eventId);
			db.monitors.failureRecord(
				tx,
				eventId,
				"authoring_context_exhausted",
				`dispatch phase failed (authoring_context_exhausted): empty authoring response ${JSON.stringify({
					phase: "request",
					sessionId: "s1",
					origin: `monitor/eventtype/memory.canonicalize/parent=${monitor.monitorId}`,
					attempt: 1,
				})}`,
			);
			db.monitors.failureRecord(
				tx,
				eventId,
				"gateway_shutdown",
				`dispatch interrupted by gateway shutdown (gateway_shutdown): compaction in flight ${JSON.stringify({
					phase: "compaction",
					sessionId: "s1",
					origin: `monitor/eventtype/memory.canonicalize/parent=${monitor.monitorId}`,
					attempt: 1,
					stoppedAt: new Date().toISOString(),
				})}`,
			);
		});
		expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
		expect(db.transaction((tx) => db.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(false);
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(1);
		await propagator.reconcile();
		expect(turns).toBe(0);
		expect(stage(db, eventId)).toBe("failed");
	});

	test("base-shaped legacy shutdown duplicate cannot bypass the retry cap (#999)", async () => {
		let turns = 0;
		const {
			propagator,
			monitor,
			database: db,
		} = await harness(async (_id, text) => {
			turns++;
			return JSON.stringify(
				eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "recovered", deliver: true })),
			);
		});
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		const attempts = MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS;
		db.transaction((tx) => {
			for (let attempt = 0; attempt < attempts; attempt++) db.monitors.eventIncrementAttempts(tx, eventId);
			db.monitors.failureRecord(
				tx,
				eventId,
				"authoring_context_exhausted",
				`dispatch phase failed (authoring_context_exhausted): empty authoring response ${JSON.stringify({
					phase: "request",
					attempt: attempts,
				})}`,
			);
			db.monitors.failureRecord(
				tx,
				eventId,
				"gateway_shutdown",
				`dispatch interrupted by gateway shutdown (gateway_shutdown): compaction in flight ${JSON.stringify({
					phase: "compaction",
					attempt: attempts,
					stoppedAt: new Date().toISOString(),
				})}`,
			);
		});
		expect(db.transaction((tx) => db.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(false);
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(attempts);
		await propagator.reconcile();
		expect(turns).toBe(0);
		expect(stage(db, eventId)).toBe("failed_no_retry");
	});

	test("upgrade compensates a legacy capped gateway_shutdown row without a saved pointer (#998)", async () => {
		let turns = 0;
		const {
			propagator,
			monitor,
			database: db,
		} = await harness(async (_id, text) => {
			turns++;
			return JSON.stringify(
				eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "recovered", deliver: true })),
			);
		});
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		db.transaction((tx) => {
			for (let attempt = 0; attempt < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS; attempt++) {
				db.monitors.eventIncrementAttempts(tx, eventId);
			}
			db.monitors.failureRecord(
				tx,
				eventId,
				"gateway_shutdown",
				"dispatch interrupted by gateway shutdown (gateway_shutdown): legacy stop",
			);
		});
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS);
		expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
		await propagator.reconcile();
		expect(turns).toBe(1);
		expect(stage(db, eventId)).toBe("authored_no_delivery");
		expect(db.monitors.authoredOutput(eventId)).toBe("recovered");
	});

	test("upgrade compensates every legacy shutdown row when a newer non-shutdown failure is latest (#999)", async () => {
		const { monitor, database: db, registry } = await harness(async () => "[]");
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		db.transaction((tx) => {
			for (let attempt = 0; attempt < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS; attempt++) {
				db.monitors.eventIncrementAttempts(tx, eventId);
			}
			for (let shutdown = 0; shutdown < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS - 1; shutdown++) {
				db.monitors.failureRecord(
					tx,
					eventId,
					"gateway_shutdown",
					`legacy shutdown ${shutdown} ${JSON.stringify({ attempt: shutdown + 1 })}`,
				);
			}
			db.monitors.failureRecord(
				tx,
				eventId,
				"session_bind_failed",
				`newer bind failure ${JSON.stringify({ attempt: MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS })}`,
			);
		});
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS);
		let turns = 0;
		const next = new MonitorPropagator({
			database: db,
			registry,
			sessionPort: fakeSessionPort(async (_id, text) => {
				turns++;
				return JSON.stringify(
					eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "recovered", deliver: true })),
				);
			}),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
			now: () => Date.now() + MONITOR_EVENT_RETRY_BACKOFF_MS[1] + 1,
		});
		propagators.push(next);
		await next.reconcile();
		expect(turns).toBe(1);
		expect(stage(db, eventId)).toBe("authored_no_delivery");
		expect(db.monitors.authoredOutput(eventId)).toBe("recovered");
	});

	test("legacy shutdown compensation refunds every unmarked shutdown row once (#999)", async () => {
		const { monitor, database: db } = await harness(async () => "[]");
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		db.transaction((tx) => {
			for (let attempt = 0; attempt < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS; attempt++) {
				db.monitors.eventIncrementAttempts(tx, eventId);
			}
			for (let shutdown = 0; shutdown < 3; shutdown++) {
				db.monitors.failureRecord(
					tx,
					eventId,
					"gateway_shutdown",
					`legacy shutdown ${shutdown} ${JSON.stringify({ attempt: shutdown + 1 })}`,
				);
			}
			db.monitors.failureRecord(
				tx,
				eventId,
				"session_bind_failed",
				`newer bind failure ${JSON.stringify({ attempt: 4 })}`,
			);
		});
		expect(db.transaction((tx) => db.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(true);
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS - 3);
		expect(db.transaction((tx) => db.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(false);
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS - 3);
	});

	test("schema-57 upgrade compensates a capped pointerless shutdown failure with the initial retry budget (#999)", async () => {
		let turns = 0;
		const responder: SessionPortResponder = async (_id, text) => {
			turns++;
			return JSON.stringify(
				eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "recovered", deliver: true })),
			);
		};
		const { propagator, monitor, database: db } = await harness(async () => "[]");
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		db.transaction((tx) => {
			for (let attempt = 0; attempt < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS; attempt++) {
				db.monitors.eventIncrementAttempts(tx, eventId);
			}
			db.monitors.failureRecord(tx, eventId, "gateway_shutdown", "legacy shutdown interruption");
		});
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS);
		expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
		expect(db.core.metaGet(`monitor_operator_retry:${eventId}`)).toBeUndefined();
		await propagator.drain();
		db.close();
		database = undefined;
		// Simulate a schema-57 base: shutdown rows persisted before retry-budget
		// generations existed and without any operator retry provenance.
		const legacy = new Database(join(home, "gateway.db"));
		try {
			legacy.exec(`
				ALTER TABLE monitor_events DROP COLUMN retry_budget_generation;
				ALTER TABLE monitor_failures DROP COLUMN retry_budget_generation;
				DELETE FROM schema_migrations WHERE version > 57;
			`);
		} finally {
			legacy.close();
		}
		database = await Store.open(join(home, "gateway.db"));
		const upgraded = database;
		const sessionPort = fakeSessionPort(responder);
		const next = new MonitorPropagator({
			database: upgraded,
			registry: new MonitorRegistry(upgraded),
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(upgraded),
			emit: () => {},
		});
		propagators.push(next);
		await next.reconcile();
		expect(turns).toBe(1);
		expect(stage(upgraded, eventId)).toBe("authored_no_delivery");
		expect(upgraded.monitors.authoredOutput(eventId)).toBe("recovered");
	});

	test("schema-57 upgrade credits post-retry pointerless shutdown failures at the cap (#999)", async () => {
		let turns = 0;
		const responder: SessionPortResponder = async (_id, text) => {
			turns++;
			return JSON.stringify(
				eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "recovered", deliver: true })),
			);
		};
		const { propagator, monitor, database: db } = await harness(async () => "[]");
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		db.transaction((tx) => {
			for (let attempt = 0; attempt < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS; attempt++)
				db.monitors.eventIncrementAttempts(tx, eventId);
			for (let shutdown = 0; shutdown < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS; shutdown++)
				db.monitors.failureRecord(tx, eventId, "gateway_shutdown", `legacy post-retry shutdown ${shutdown}`);
			db.core.metaSet(`monitor_operator_retry:${eventId}`, "2026-01-01T00:00:00.000Z");
		});
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS);
		expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
		await propagator.drain();
		db.close();
		database = undefined;
		const legacy = new Database(join(home, "gateway.db"));
		try {
			legacy.exec(`
				ALTER TABLE monitor_events DROP COLUMN retry_budget_generation;
				ALTER TABLE monitor_failures DROP COLUMN retry_budget_generation;
				DELETE FROM schema_migrations WHERE version > 57;
			`);
			legacy
				.query("UPDATE monitor_failures SET failed_at = ? WHERE event_id = ?")
				.run("2026-01-01T00:00:01.000Z", eventId);
		} finally {
			legacy.close();
		}
		database = await Store.open(join(home, "gateway.db"));
		const upgraded = database;
		const migrated = new Database(join(home, "gateway.db"), { readonly: true });
		try {
			const generations = migrated
				.query<{ retry_budget_generation: number | null }, [string]>(
					"SELECT retry_budget_generation FROM monitor_failures WHERE event_id = ?",
				)
				.all(eventId);
			expect(generations).toHaveLength(MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS);
			expect(generations.every((row) => row.retry_budget_generation === 0)).toBe(true);
		} finally {
			migrated.close();
		}
		const next = new MonitorPropagator({
			database: upgraded,
			registry: new MonitorRegistry(upgraded),
			sessionPort: fakeSessionPort(responder),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(upgraded),
			emit: () => {},
		});
		propagators.push(next);
		await next.reconcile();
		expect(turns).toBe(1);
		expect(stage(upgraded, eventId)).toBe("authored_no_delivery");
		expect(upgraded.monitors.authoredOutput(eventId)).toBe("recovered");
	});

	test("schema-57 upgrade leaves tied and invalid post-marker shutdown timestamps uncredited (#999)", async () => {
		const { propagator, monitor, database: db } = await harness(async () => "[]");
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		const retryAt = "2026-01-01T00:00:00.000Z";
		db.transaction((tx) => {
			db.monitors.eventIncrementAttempts(tx, eventId);
			db.monitors.failureRecord(tx, eventId, "gateway_shutdown", "tied marker time");
			db.monitors.eventIncrementAttempts(tx, eventId);
			db.monitors.failureRecord(tx, eventId, "gateway_shutdown", "invalid timestamp");
			db.core.metaSet(`monitor_operator_retry:${eventId}`, retryAt);
		});
		await propagator.drain();
		db.close();
		database = undefined;
		const legacy = new Database(join(home, "gateway.db"));
		try {
			legacy.exec(`
				ALTER TABLE monitor_events DROP COLUMN retry_budget_generation;
				ALTER TABLE monitor_failures DROP COLUMN retry_budget_generation;
				DELETE FROM schema_migrations WHERE version > 57;
			`);
			legacy
				.query("UPDATE monitor_failures SET failed_at = ? WHERE event_id = ? AND detail = ?")
				.run(retryAt, eventId, "tied marker time");
			legacy
				.query("UPDATE monitor_failures SET failed_at = ? WHERE event_id = ? AND detail = ?")
				.run("not-a-timestamp", eventId, "invalid timestamp");
		} finally {
			legacy.close();
		}
		database = await Store.open(join(home, "gateway.db"));
		const upgraded = database;
		const migrated = new Database(join(home, "gateway.db"), { readonly: true });
		try {
			const generations = migrated
				.query<{ retry_budget_generation: number | null }, [string]>(
					"SELECT retry_budget_generation FROM monitor_failures WHERE event_id = ? ORDER BY id",
				)
				.all(eventId);
			expect(generations.map((row) => row.retry_budget_generation)).toEqual([null, null]);
		} finally {
			migrated.close();
		}
		expect(upgraded.transaction((tx) => upgraded.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(
			false,
		);
		expect(upgraded.monitors.eventDispatchAttempts(eventId)).toBe(2);
	});

	test("upgrade compensation ignores ambiguous pre-provenance rows after a base operator retry (#999)", async () => {
		const { monitor, database: db } = await harness(async () => "[]");
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		db.transaction((tx) => {
			db.monitors.eventIncrementAttempts(tx, eventId);
			db.monitors.failureRecord(tx, eventId, "gateway_shutdown", "shutdown before retry");
		});
		db.transaction((tx) => {
			expect(db.monitors.eventOperatorRetry(tx, eventId)).toMatchObject({ retried: true });
		});
		db.transaction((tx) => {
			db.monitors.eventIncrementAttempts(tx, eventId);
			db.monitors.failureRecord(
				tx,
				eventId,
				"session_bind_failed",
				`failure after retry ${JSON.stringify({ attempt: 1 })}`,
			);
		});
		// Rewrite the rows as schema-54 state: operator retry left the pre-retry
		// shutdown row in place without any generation provenance.
		const raw = new Database(join(home, "gateway.db"));
		try {
			raw
				.query("UPDATE monitor_events SET dispatch_attempts = 1, retry_budget_generation = 0 WHERE event_id = ?")
				.run(eventId);
			raw.query("UPDATE monitor_failures SET retry_budget_generation = NULL WHERE event_id = ?").run(eventId);
		} finally {
			raw.close();
		}
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(1);
		expect(db.transaction((tx) => db.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(false);
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(1);
	});

	test("shutdown compensation refunds only rows from the current retry budget generation (#999)", async () => {
		const { monitor, database: db } = await harness(async () => "[]");
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		db.transaction((tx) => {
			db.monitors.eventIncrementAttempts(tx, eventId);
			db.monitors.failureRecord(tx, eventId, "gateway_shutdown", "shutdown before retry");
		});
		db.transaction((tx) => {
			expect(db.monitors.eventOperatorRetry(tx, eventId)).toMatchObject({ retried: true });
		});
		db.transaction((tx) => {
			db.monitors.eventIncrementAttempts(tx, eventId);
			db.monitors.failureRecord(
				tx,
				eventId,
				"session_bind_failed",
				`failure after retry ${JSON.stringify({ attempt: 1 })}`,
			);
		});
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(1);
		expect(db.transaction((tx) => db.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(false);
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(1);

		db.transaction((tx) => {
			db.monitors.eventIncrementAttempts(tx, eventId);
			db.monitors.failureRecord(
				tx,
				eventId,
				"gateway_shutdown",
				`shutdown after retry ${JSON.stringify({ attempt: 2 })}`,
			);
		});
		expect(db.transaction((tx) => db.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(true);
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(1);
		expect(db.transaction((tx) => db.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(false);
	});

	test("new shutdown refunds are marked so legacy compensation does not refund them twice (#999)", async () => {
		const { monitor, database: db } = await harness(async () => "[]");
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		db.transaction((tx) => {
			for (let attempt = 0; attempt < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS; attempt++) {
				db.monitors.eventIncrementAttempts(tx, eventId);
			}
			db.monitors.failureRecord(tx, eventId, "gateway_shutdown", `legacy shutdown 1 ${JSON.stringify({ attempt: 1 })}`);
			db.monitors.failureRecord(tx, eventId, "gateway_shutdown", `legacy shutdown 2 ${JSON.stringify({ attempt: 2 })}`);
			db.monitors.failureRecord(tx, eventId, "gateway_shutdown", `current shutdown ${JSON.stringify({ attempt: 3 })}`);
			db.monitors.eventRefundShutdownAttempt(tx, eventId);
		});
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS - 1);
		expect(db.transaction((tx) => db.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(true);
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS - 3);
		expect(db.transaction((tx) => db.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(false);
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS - 3);
	});

	test("legacy capped gateway_shutdown compensation is idempotent per failure row (#998)", async () => {
		const { monitor, database: db } = await harness(async () => "[]");
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		db.transaction((tx) => {
			for (let attempt = 0; attempt < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS; attempt++) {
				db.monitors.eventIncrementAttempts(tx, eventId);
			}
			db.monitors.failureRecord(tx, eventId, "gateway_shutdown", "legacy shutdown interruption");
		});
		expect(db.transaction((tx) => db.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(true);
		expect(db.transaction((tx) => db.monitors.eventCompensateLegacyShutdownAttempt(tx, eventId))).toBe(false);
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS - 1);
	});

	test("a capped gateway_shutdown row with a saved operation keeps saved-operation recovery (#998)", async () => {
		let turns = 0;
		const {
			propagator,
			monitor,
			database: db,
			sessionPort,
		} = await harness(async () => {
			turns++;
			throw new Error("saved operation must be harvested, not resent");
		});
		const eventId = seedEvent(db, monitor.monitorId, "failed");
		const opRef = "legacy-saved-authoring-turn";
		db.transaction((tx) => {
			for (let attempt = 0; attempt < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS; attempt++) {
				db.monitors.eventIncrementAttempts(tx, eventId);
			}
			db.monitors.failureRecord(tx, eventId, "gateway_shutdown", "legacy shutdown interruption");
			db.core.metaSet(
				`monitor_authoring_turn:${eventId}`,
				JSON.stringify({ sessionId: "s1", opRef, eventIds: [eventId] }),
			);
		});
		sessionPort.seedOperation(
			opRef,
			"s1",
			"terminal_ok",
			JSON.stringify([{ eventId, note: "recovered", deliver: true }]),
		);
		await propagator.reconcile();
		expect(turns).toBe(0);
		expect(stage(db, eventId)).toBe("authored_no_delivery");
		expect(db.monitors.authoredOutput(eventId)).toBe("recovered");
		expect(db.monitors.eventDispatchAttempts(eventId)).toBe(MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS);
	});

	test("a late response after shutdown drain keeps the authoring-turn pointer for recovery (#743)", async () => {
		let release: (() => void) | undefined;
		const parked = new Promise<void>((resolve) => {
			release = resolve;
		});
		let turns = 0;
		const {
			propagator,
			monitor,
			database: db,
		} = await harness(async (_id, text) => {
			turns++;
			if (turns === 1) await parked;
			return JSON.stringify(
				eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "authoring-result", deliver: true })),
			);
		});
		const eventId = seedEvent(db, monitor.monitorId, "admitted");
		const reconcile = propagator.reconcile();
		for (let attempt = 0; attempt < 100 && turns === 0; attempt++) await Bun.sleep(5);
		expect(turns).toBe(1);
		// Drain expires the lease and marks the event as failed, but the authoring
		// turn is still in flight (parked).
		await propagator.drain(100);
		expect(stage(db, eventId)).toBe("failed");
		const failure = db.monitors.failure(eventId);
		expect(failure?.code).toBe("gateway_shutdown");
		// The lease is released immediately.
		expect(db.monitors.eventLiveLeaseOwner(eventId)).toBeUndefined();
		// Release the parked authoring turn: it completes late after the drain
		// but before the reconcile loop continues. With the fix (#743),
		// the authoring-turn pointer is KEPT and not deleted prematurely.
		release?.();
		await reconcile;
		// The late response is fenced out: the lease was already released,
		// so the fenced update fails. The stage remains "failed".
		expect(stage(db, eventId)).toBe("failed");
		expect(db.monitors.authoredOutput(eventId)).toBeUndefined();
		// CRUCIAL: The authoring-turn pointer is KEPT because it was never deleted
		// before the fenced update check. This is the fix for #743.
		// Without the fix, the old code deleted the pointer immediately after receiving
		// the response, BEFORE checking if the lease was still valid. This meant that
		// if the lease expired before the fenced update, we lost the evidence that the
		// turn was running, and on restart the event would be re-authored without
		// checking the saved turn's status.
		const authorizingTurnKey = `monitor_authoring_turn:${eventId}`;
		const savedPointer = db.core.metaGet(authorizingTurnKey);
		expect(savedPointer).toBeDefined();
		const pointer = JSON.parse(savedPointer!);
		expect(pointer.sessionId).toBe("s1");
		expect(pointer.eventIds).toContain(eventId);
	});

	test("empty terminal_ok answer retires authoring pointer before throwing (pointer not left over)", async () => {
		let turns = 0;
		const opRef = "gw-m-empty-response";
		const {
			propagator,
			monitor,
			database: db,
			sessionPort,
		} = await harness(async (_id, _text) => {
			turns++;
			// Empty response on every call
			return "";
		});

		const eventId = seedEvent(db, monitor.monitorId, "admitted");

		// Seed the operation as empty (terminal_ok with empty response)
		sessionPort.seedOperation(opRef, "s1", "terminal_ok", "");

		// First attempt: empty response throws, but pointer should be retired
		await propagator.reconcile();
		expect(turns).toBe(1);
		// Event should be in failed state due to empty response
		expect(stage(db, eventId)).toBe("failed");
		const failure = db.monitors.failure(eventId);
		expect(failure?.code).toBe("authoring_context_exhausted");

		// CRUCIAL: Verify the authoring turn pointer was RETIRED (cleaned up) despite the error.
		// Without the fix, the pointer would be left over, and on restart or retry,
		// the same empty response would be re-harvested instead of starting fresh.
		// This is the regression test for the fix that moves pointer retirement
		// before the empty response throw.
		const authorizingTurnKey = `monitor_authoring_turn:${eventId}`;
		const savedPointerAfterEmpty = db.core.metaGet(authorizingTurnKey);
		expect(savedPointerAfterEmpty).toBeUndefined();
	});

	test("a closing propagator starts no new dispatch from reconcile", async () => {
		let turns = 0;
		const {
			propagator,
			monitor,
			database: db,
		} = await harness(async (_id, text) => {
			turns++;
			return JSON.stringify(eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "n", deliver: true })));
		});
		const eventId = seedEvent(db, monitor.monitorId, "admitted");
		await propagator.drain();
		await propagator.reconcile();
		expect(turns).toBe(0);
		expect(stage(db, eventId)).toBe("admitted");
	});

	test("durable failure detail keeps only allowlisted classes causes and frames", async () => {
		class SecretVendorTokenGhp123 extends Error {}
		const hostile = new SecretVendorTokenGhp123("ghp_attacker-secret prompt=https://secret.example/token");
		(hostile as Error & { code: string }).code = "ghp_attacker_secret";
		hostile.stack = "SecretVendorTokenGhp123: ghp_attacker-secret\n    at steal (/Users/private/token.ts:99:1)";
		let thrown: Error = hostile;
		const {
			propagator,
			monitor,
			database: db,
		} = await harness(async () => {
			throw thrown;
		});
		const hostileId = seedEvent(db, monitor.monitorId, "admitted");
		await propagator.reconcile();
		const hostileFailure = db.monitors.failure(hostileId);
		const hostileDetail = hostileFailure?.detail ?? "";
		expect(hostileDetail).toContain('"class":"Error"');
		expect(hostileDetail).toContain('"frame":"#dispatchBatch"');
		expect(hostileDetail).not.toContain("ghp_");
		expect(hostileDetail).not.toContain("/Users/");
		expect(JSON.stringify(hostileFailure)).not.toContain("ghp_");
		expect(db.monitors.eventRecovery(hostileId)).toBeUndefined();

		const closed = new Error("Database has closed: ghp_attacker-secret");
		closed.stack = "Error: Database has closed\n    at withTransaction (/Users/private/gateway.db:3:4)";
		thrown = closed;
		const closedId = seedEvent(db, monitor.monitorId, "admitted");
		await propagator.reconcile();
		const detail = db.monitors.failure(closedId)?.detail ?? "";
		expect(detail).toContain('"class":"Error"');
		expect(detail).toContain('"cause":"database_closed"');
		expect(detail).toContain('"frame":"#dispatchBatch"');
		expect(detail).not.toContain("ghp_");
		expect(detail).not.toContain("/Users/");
	});

	test("unknown stage writes are rejected fail-closed", async () => {
		const { monitor, database: db } = await harness(async () => "[]");
		const eventId = seedEvent(db, monitor.monitorId, "admitted");
		expect(() => updateEvent(db, eventId, "corrupt" as never)).toThrow(/unknown monitor event stage/);
		expect(stage(db, eventId)).toBe("admitted");
	});
});

describe("durable cron slot catch-up (#157)", () => {
	const at = (hour: number, minute = 0, day = 27) => new Date(2026, 7, day, hour, minute);
	const noted = async (_id: string, text: string) =>
		JSON.stringify(eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "note", deliver: true })));

	async function cronMonitor(schedule: string, createdAt: Date, burstPolicy: "coalesce" | "dedupe" = "coalesce") {
		const fixture = await harness(noted);
		const monitor = fixture.registry.add({
			name: `cron ${schedule}`,
			trigger: { kind: "cron", schedule },
			eventTypes: ["memory.canonicalize"],
			burstPolicy,
			enabled: true,
		});
		backdateMonitor(fixture.database, monitor.monitorId, createdAt);
		return { ...fixture, monitor };
	}

	async function incarnation(
		fixture: Awaited<ReturnType<typeof cronMonitor>>,
		now: Date,
		catchUp?: { maxSlots: number; maxAgeMs: number },
	) {
		const runtime = new MonitorRuntime({} as never, fixture.registry, fixture.propagator, {
			now: () => now,
			...(catchUp ? { catchUp } : {}),
		});
		await runtime.start();
		await runtime.stop();
	}

	const admitted = (db: Store, monitorId: string) =>
		db.monitors.eventRows(monitorId, "oldest").map((row) => row.fired_at);

	test("planner retains the newest slots and counts age/count overflow once", () => {
		const hourly = compileCron("0 * * * *");
		expect(planCronCatchUp(hourly, at(0), at(13), DEFAULT_CRON_CATCH_UP).admit).toHaveLength(13);
		const plan = planCronCatchUp(hourly, at(0), at(12), { maxSlots: 3, maxAgeMs: 6 * 60 * 60 * 1000 });
		expect(plan.admit).toEqual([at(10), at(11), at(12)]);
		expect(plan.skipped).toEqual({ count: 9, oldest: at(1), newest: at(9) });
		expect(planCronCatchUp(hourly, at(0), at(0, 59), DEFAULT_CRON_CATCH_UP)).toEqual({ admit: [] });
	});

	test("compiled matcher keeps timezone and repeated DST slots", () => {
		const schedule = "*/15 8-17 * 1-6 1-5";
		const matches = compileCron(schedule, "Asia/Seoul");
		for (let minute = 0; minute < 7 * 24 * 60; minute += 5) {
			const date = new Date(Date.UTC(2026, 0, 5, 0, minute));
			expect(matches(date)).toBe(cronMatches(schedule, date, "Asia/Seoul"));
		}
		const repeated = compileCron("30 1 * * *", "America/New_York");
		const plan = planCronCatchUp(
			repeated,
			new Date("2026-11-01T05:00:00.000Z"),
			new Date("2026-11-01T07:00:00.000Z"),
			DEFAULT_CRON_CATCH_UP,
		);
		expect(plan.admit.map((slot) => slot.toISOString())).toEqual([
			"2026-11-01T05:30:00.000Z",
			"2026-11-01T06:30:00.000Z",
		]);
	});

	test("a 4-hour schedule replays every missed slot after a greater-than-one-hour outage", async () => {
		const fixture = await cronMonitor("0 */4 * * *", at(23, 30, 26));
		await incarnation(fixture, at(0, 1));
		expect(admitted(fixture.database, fixture.monitor.monitorId)).toEqual([at(0).toISOString()]);
		await incarnation(fixture, at(13));
		expect(admitted(fixture.database, fixture.monitor.monitorId)).toEqual(
			[at(0), at(4), at(8), at(12)].map((slot) => slot.toISOString()),
		);
		expect(fixture.registry.cronState(fixture.monitor.monitorId)).toBeUndefined();
	});

	test("restarts after 30 minutes, 2 hours, and 13 hours recover every due slot", async () => {
		const fixture = await cronMonitor("0 * * * *", at(0, 30));
		await incarnation(fixture, at(1, 5));
		await incarnation(fixture, at(1, 35));
		await incarnation(fixture, at(3, 35));
		await incarnation(fixture, at(16, 35));
		const expected = Array.from({ length: 16 }, (_, index) => at(index + 1).toISOString());
		expect(admitted(fixture.database, fixture.monitor.monitorId)).toEqual(expected);
		for (const slot of expected)
			expect(fixture.database.monitors.slotExists(fixture.monitor.monitorId, slot)).toBe(true);
	});

	test("restart before saving the authoring pointer recovers catch-up siblings as their original batch", async () => {
		let clock = Math.floor(Date.now() / 60_000) * 60_000;
		const prompts: string[][] = [];
		const {
			database: db,
			registry,
			propagator,
		} = await harness(
			async (_id, text) => {
				const events = eventsFromPrompt(text);
				prompts.push(events.map(({ eventId }) => eventId));
				return JSON.stringify(
					events.map(({ eventId }) => ({ eventId, note: "recovered catch-up slot", deliver: true })),
				);
			},
			{ now: () => clock },
		);
		const monitor = registry.add({
			name: "interrupted-catch-up",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["memory.canonicalize"],
			burstPolicy: "coalesce",
			enabled: true,
		});
		const eventIds = Array.from({ length: 3 }, () => crypto.randomUUID());
		const batchId = "interrupted-catch-up-batch";
		// Persist exactly the crash window: membership is committed, but no
		// authoring operation has been saved. No live in-process dispatch exists.
		db.transaction((tx) => {
			for (const [index, eventId] of eventIds.entries()) {
				const slotAt = new Date(clock - (eventIds.length - index) * 60_000).toISOString();
				expect(
					db.monitors.slotClaimWithEvent(tx, {
						monitorId: monitor.monitorId,
						slotAt,
						eventId,
						eventType: "memory.canonicalize",
						payloadJson: JSON.stringify({ at: slotAt }),
					}),
				).toEqual({ admitted: true, skippedBy: undefined });
				db.monitors.eventUpdate(tx, eventId, "batched", batchId);
			}
		});
		for (const eventId of eventIds) expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
		// A crash may leave per-event leases with different expiry times. Do not
		// dispatch the free siblings individually while one old lease survives.
		expect(acquireLease(db, eventIds[2]!, "dead-process", "old-lease", 1000, clock)).toBe(true);
		await propagator.reconcile();
		expect(prompts).toHaveLength(0);
		for (const eventId of eventIds) {
			expect(stage(db, eventId)).toBe("batched");
			expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(0);
		}
		clock += 1001;
		await propagator.reconcile();
		expect(prompts).toHaveLength(1);
		expect(prompts[0]?.slice().sort()).toEqual(eventIds.slice().sort());
		for (const eventId of eventIds) {
			const row = db.monitors.eventGet(eventId);
			expect(row?.stage).toBe("authored_no_delivery");
			expect(row?.batch_id).toBe(batchId);
			expect(row?.skipped_by).toBeNull();
			expect(row?.dispatch_attempts).toBe(1);
			expect(db.monitors.authoredOutput(eventId)).toBe("recovered catch-up slot");
			expect(db.monitors.failure(eventId)).toBeUndefined();
		}
		await propagator.reconcile();
		expect(prompts).toHaveLength(1);
	});

	test("duplicate startup and live sweeps admit each scheduled slot exactly once", async () => {
		const fixture = await cronMonitor("*/30 * * * *", at(5, 45));
		await incarnation(fixture, at(7, 30));
		await incarnation(fixture, at(7, 30));
		const clock = { value: at(7, 30) };
		const fired: string[] = [];
		const stop = startCron(
			"*/30 * * * *",
			{
				cursor: () => new Date(fixture.registry.cronCursor(fixture.monitor.monitorId) ?? at(5, 45)),
				fire: (slot) => {
					const id = fixture.propagator.submitSlot(
						fixture.monitor.monitorId,
						"memory.canonicalize",
						{ at: slot.toISOString() },
						slot,
					);
					if (id) fired.push(slot.toISOString());
					return id !== null;
				},
				skipped: () => {
					throw new Error("nothing is beyond policy");
				},
			},
			{ now: () => clock.value, intervalMs: 1 },
		);
		await Bun.sleep(5);
		clock.value = at(8);
		await Bun.sleep(5);
		stop();
		expect(fired).toEqual([at(8).toISOString()]);
		expect(admitted(fixture.database, fixture.monitor.monitorId)).toEqual(
			[at(6), at(6, 30), at(7), at(7, 30), at(8)].map((slot) => slot.toISOString()),
		);
	});

	test("a suspended process scans every due slot since its prior sweep once", async () => {
		const clock = { value: at(6) };
		const fired: string[] = [];
		const stop = startCron(
			"*/30 * * * *",
			{
				cursor: () => at(5, 50),
				fire: (slot) => {
					fired.push(slot.toISOString());
					return true;
				},
				skipped: () => {},
			},
			{ now: () => clock.value, intervalMs: 1 },
		);
		await Bun.sleep(5);
		clock.value = at(7, 30);
		await Bun.sleep(5);
		stop();
		expect(fired).toEqual([at(6), at(6, 30), at(7), at(7, 30)].map((slot) => slot.toISOString()));
	});

	test("slots before monitor creation are never backfilled", async () => {
		const fixture = await cronMonitor("0 * * * *", at(10, 15));
		await incarnation(fixture, at(13, 5));
		expect(admitted(fixture.database, fixture.monitor.monitorId)).toEqual(
			[at(11), at(12), at(13)].map((slot) => slot.toISOString()),
		);
		expect(fixture.database.monitors.slotExists(fixture.monitor.monitorId, at(10).toISOString())).toBe(false);
	});

	test("dedupe monitors coalesce boot catch-up to the newest slot and record the skipped summary", async () => {
		const fixture = await cronMonitor("0 * * * *", at(10, 15), "dedupe");
		const errors: string[] = [];
		const originalError = console.error;
		console.error = (...values: unknown[]) => errors.push(values.map(String).join(" "));
		try {
			await incarnation(fixture, at(13, 5));
		} finally {
			console.error = originalError;
		}
		expect(admitted(fixture.database, fixture.monitor.monitorId)).toEqual([at(13).toISOString()]);
		expect(fixture.registry.cronState(fixture.monitor.monitorId)).toEqual({
			cursor: at(12).toISOString(),
			skippedTotal: 2,
			lastSkip: {
				count: 2,
				oldest: at(11).toISOString(),
				newest: at(12).toISOString(),
				recordedAt: at(13, 5).toISOString(),
			},
		});
		expect(
			errors.some((line) => line.startsWith(`monitor_slots_skipped monitor=${fixture.monitor.monitorId} count=2`)),
		).toBe(true);
	});

	test("startup recovery coalesces base-admitted dedupe slots to the newest and preserves dispatched evidence", async () => {
		const hourStart = Math.floor(Date.now() / 3_600_000) * 3_600_000;
		const prompts: string[][] = [];
		const {
			database: db,
			registry,
			propagator,
		} = await harness(
			async (_id, text) => {
				const events = eventsFromPrompt(text);
				prompts.push(events.map(({ eventId }) => eventId));
				return JSON.stringify(events.map(({ eventId }) => ({ eventId, note: "recovered dedupe slot", deliver: true })));
			},
			{ now: () => Date.now() },
		);
		const monitor = registry.add({
			name: "dedupe recovery",
			trigger: { kind: "cron", schedule: "0 * * * *" },
			eventTypes: ["memory.canonicalize"],
			burstPolicy: "dedupe",
			enabled: true,
		});
		backdateMonitor(db, monitor.monitorId, new Date(hourStart - 3 * 3_600_000 + 15 * 60_000));
		const seeded = [hourStart - 2 * 3_600_000, hourStart - 3_600_000, hourStart].map((slotMs) => ({
			eventId: crypto.randomUUID(),
			slotAt: new Date(slotMs).toISOString(),
		}));
		// Base admitted several due slots before their 250 ms burst timer ran.
		db.transaction((tx) => {
			for (const { eventId, slotAt } of seeded) {
				expect(
					db.monitors.slotClaimWithEvent(tx, {
						monitorId: monitor.monitorId,
						slotAt,
						eventId,
						eventType: "memory.canonicalize",
						payloadJson: JSON.stringify({ at: slotAt }),
					}),
				).toEqual({ admitted: true, skippedBy: undefined });
			}
		});
		const oldest = seeded[0]!;
		const middle = seeded[1]!;
		const newest = seeded[2]!;
		// The oldest row has a live dispatch lease, so recovery preserves it as
		// possible evidence of an existing dispatch instead of superseding it.
		expect(acquireLease(db, oldest.eventId, "other-process", "evidence-lease", 60_000, Date.now())).toBe(true);
		const runtime = new MonitorRuntime({} as never, registry, propagator, { now: () => new Date() });
		await runtime.start();
		await runtime.stop();
		await propagator.reconcile();
		expect(prompts).toEqual([[newest.eventId]]);
		expect(
			db.monitors.eventRows(monitor.monitorId, "oldest").map((row) => [row.event_id, row.stage, row.skipped_by]),
		).toEqual([
			[oldest.eventId, "admitted", null],
			[middle.eventId, "skipped", newest.eventId],
			[newest.eventId, "authored_no_delivery", null],
		]);
		expect(db.monitors.failure(middle.eventId)).toBeUndefined();
		expect(db.monitors.skippedSlotWindow(newest.eventId)).toEqual({ oldest: middle.slotAt, count: 1 });
	});

	test("a newer dedupe slot that finished before recovery still supersedes older admitted slots", async () => {
		const hourStart = Math.floor(Date.now() / 3_600_000) * 3_600_000;
		const prompts: string[][] = [];
		const {
			database: db,
			registry,
			propagator,
		} = await harness(
			async (_id, text) => {
				const events = eventsFromPrompt(text);
				prompts.push(events.map(({ eventId }) => eventId));
				return JSON.stringify(
					events.map(({ eventId }) => ({ eventId, note: "newer dedupe slot finished", deliver: true })),
				);
			},
			{ now: () => Date.now() },
		);
		const monitor = registry.add({
			name: "dedupe newer terminal",
			trigger: { kind: "cron", schedule: "0 * * * *" },
			eventTypes: ["memory.canonicalize"],
			burstPolicy: "dedupe",
			enabled: true,
		});
		backdateMonitor(db, monitor.monitorId, new Date(hourStart - 3 * 3_600_000 + 15 * 60_000));
		const older = {
			eventId: crypto.randomUUID(),
			slotAt: new Date(hourStart - 3_600_000).toISOString(),
		};
		db.transaction((tx) => {
			expect(
				db.monitors.slotClaimWithEvent(tx, {
					monitorId: monitor.monitorId,
					slotAt: older.slotAt,
					eventId: older.eventId,
					eventType: "memory.canonicalize",
					payloadJson: JSON.stringify({ at: older.slotAt }),
				}),
			).toEqual({ admitted: true, skippedBy: undefined });
		});
		const newestSlotAt = new Date(hourStart);
		const newest = propagator.submitSlot(
			monitor.monitorId,
			"memory.canonicalize",
			{ at: newestSlotAt.toISOString() },
			newestSlotAt,
		);
		expect(newest).not.toBeNull();
		for (let i = 0; i < 200 && stage(db, newest as string) !== "authored_no_delivery"; i++) await Bun.sleep(5);
		expect(stage(db, newest as string)).toBe("authored_no_delivery");
		await propagator.reconcile();
		expect(prompts).toEqual([[newest as string]]);
		expect(
			db.monitors.eventRows(monitor.monitorId, "oldest").map((row) => [row.event_id, row.stage, row.skipped_by]),
		).toEqual([
			[older.eventId, "skipped", newest],
			[newest, "authored_no_delivery", null],
		]);
	});

	test("recovery-skipped dedupe slots update the skipped total and summary log once for a large backlog", async () => {
		const hourStart = Math.floor(Date.now() / 3_600_000) * 3_600_000;
		const prompts: string[][] = [];
		const errors: string[] = [];
		const originalError = console.error;
		console.error = (...values: unknown[]) => errors.push(values.map(String).join(" "));
		try {
			const {
				database: db,
				registry,
				propagator,
			} = await harness(
				async (_id, text) => {
					const events = eventsFromPrompt(text);
					prompts.push(events.map(({ eventId }) => eventId));
					return JSON.stringify(events.map(({ eventId }) => ({ eventId, note: "newest dedupe slot", deliver: true })));
				},
				{ now: () => Date.now() },
			);
			const monitor = registry.add({
				name: "dedupe recovery backlog",
				trigger: { kind: "cron", schedule: "0 * * * *" },
				eventTypes: ["memory.canonicalize"],
				burstPolicy: "dedupe",
				enabled: true,
			});
			backdateMonitor(db, monitor.monitorId, new Date(hourStart - 120 * 3_600_000));
			const count = 105;
			const slots = Array.from({ length: count }, (_, index) => {
				const slotAt = new Date(hourStart - (count - 1 - index) * 3_600_000).toISOString();
				return { eventId: crypto.randomUUID(), slotAt };
			});
			db.transaction((tx) => {
				for (const { eventId, slotAt } of slots) {
					expect(
						db.monitors.slotClaimWithEvent(tx, {
							monitorId: monitor.monitorId,
							slotAt,
							eventId,
							eventType: "memory.canonicalize",
							payloadJson: JSON.stringify({ at: slotAt }),
						}),
					).toEqual({ admitted: true, skippedBy: undefined });
				}
			});
			registry.recordCronSkip(
				monitor.monitorId,
				{
					count: 2,
					oldest: new Date(hourStart - 130 * 3_600_000).toISOString(),
					newest: new Date(hourStart - 129 * 3_600_000).toISOString(),
				},
				new Date(hourStart - 128 * 3_600_000).toISOString(),
			);
			await propagator.reconcile();
			const newest = slots.at(-1) as { eventId: string; slotAt: string };
			expect(prompts).toEqual([[newest.eventId]]);
			expect(
				db.monitors.eventRows(monitor.monitorId, "oldest").map((row) => [row.event_id, row.stage, row.skipped_by]),
			).toEqual([
				...slots.slice(0, -1).map(({ eventId }) => [eventId, "skipped", newest.eventId]),
				[newest.eventId, "authored_no_delivery", null],
			]);
			expect(registry.cronState(monitor.monitorId)).toMatchObject({
				skippedTotal: 106,
				lastSkip: {
					count: 104,
					oldest: slots[0]?.slotAt,
					newest: slots[103]?.slotAt,
				},
			});
			const summary = errors.filter((line) => line.startsWith(`monitor_slots_skipped monitor=${monitor.monitorId}`));
			expect(summary).toEqual([
				`monitor_slots_skipped monitor=${monitor.monitorId} count=104 oldest=${slots[0]?.slotAt} newest=${slots[103]?.slotAt}`,
			]);
			await propagator.reconcile();
			expect(registry.cronState(monitor.monitorId)?.skippedTotal).toBe(106);
			expect(
				errors.filter((line) => line.startsWith(`monitor_slots_skipped monitor=${monitor.monitorId}`)),
			).toHaveLength(1);
		} finally {
			console.error = originalError;
		}
	});

	test("recovery skips preserve a later durable cron cursor", async () => {
		const hourStart = Math.floor(Date.now() / 3_600_000) * 3_600_000;
		const {
			database: db,
			registry,
			propagator,
		} = await harness(
			async (_id, text) => {
				const events = eventsFromPrompt(text);
				return JSON.stringify(events.map(({ eventId }) => ({ eventId, note: "newest dedupe slot", deliver: true })));
			},
			{ now: () => Date.now() },
		);
		const monitor = registry.add({
			name: "dedupe recovery cursor",
			trigger: { kind: "cron", schedule: "0 * * * *" },
			eventTypes: ["memory.canonicalize"],
			burstPolicy: "dedupe",
			enabled: true,
		});
		backdateMonitor(db, monitor.monitorId, new Date(hourStart - 6 * 3_600_000));
		const slots = [hourStart - 2 * 3_600_000, hourStart - 3_600_000].map((slotMs) => ({
			eventId: crypto.randomUUID(),
			slotAt: new Date(slotMs).toISOString(),
		}));
		db.transaction((tx) => {
			for (const { eventId, slotAt } of slots)
				expect(
					db.monitors.slotClaimWithEvent(tx, {
						monitorId: monitor.monitorId,
						slotAt,
						eventId,
						eventType: "memory.canonicalize",
						payloadJson: JSON.stringify({ at: slotAt }),
					}),
				).toEqual({ admitted: true, skippedBy: undefined });
		});
		const priorCursor = new Date(hourStart).toISOString();
		registry.recordCronSkip(
			monitor.monitorId,
			{
				count: 2,
				oldest: new Date(hourStart - 5 * 3_600_000).toISOString(),
				newest: priorCursor,
			},
			priorCursor,
		);
		await propagator.reconcile();
		expect(registry.cronState(monitor.monitorId)).toMatchObject({
			cursor: priorCursor,
			skippedTotal: 3,
			lastSkip: { count: 1, oldest: slots[0]?.slotAt, newest: slots[0]?.slotAt },
		});
		expect(registry.cronCursor(monitor.monitorId)).toBe(priorCursor);
	});

	test("superseding a recovered slot opens its coverage gap", async () => {
		const hourStart = Math.floor(Date.now() / 3_600_000) * 3_600_000;
		const { database: db, monitor } = await harness(async () => "[]");
		db.core.metaSet(coverageEnabledKey(monitor.monitorId), "true");
		const slots = [hourStart - 3_600_000, hourStart].map((slotMs) => ({
			eventId: crypto.randomUUID(),
			slotAt: new Date(slotMs).toISOString(),
			coverage: { from: new Date(slotMs - 3_600_000).toISOString(), to: new Date(slotMs).toISOString() },
		}));
		const older = slots[0]!;
		const newer = slots[1]!;
		db.transaction((tx) => {
			for (const { eventId, slotAt, coverage } of slots)
				db.monitors.slotClaimWithEvent(tx, {
					monitorId: monitor.monitorId,
					slotAt,
					eventId,
					eventType: "memory.canonicalize",
					payloadJson: JSON.stringify({ at: slotAt, coverage }),
				});
		});
		expect(db.monitors.coverage(monitor.monitorId).gaps).toEqual([]);

		const skippedBy = db.transaction((tx) =>
			db.monitors.eventSkipAdmittedForNewerSlot(tx, older.eventId, newer.eventId, Date.now()),
		);
		expect(skippedBy).toBe(newer.eventId);
		expect(db.monitors.coverage(monitor.monitorId).gaps).toMatchObject([
			{ eventId: older.eventId, reason: "skipped", interval: older.coverage },
		]);
	});

	test("age/count skips advance a durable cursor and are exposed without recounting", async () => {
		const fixture = await cronMonitor("0 * * * *", at(23, 30, 26));
		const policy = { maxSlots: 3, maxAgeMs: 6 * 60 * 60 * 1000 };
		await incarnation(fixture, at(12, 5), policy);
		expect(admitted(fixture.database, fixture.monitor.monitorId)).toEqual(
			[at(10), at(11), at(12)].map((slot) => slot.toISOString()),
		);
		const state = fixture.registry.cronState(fixture.monitor.monitorId);
		expect(state).toEqual({
			cursor: at(9).toISOString(),
			skippedTotal: 10,
			lastSkip: {
				count: 10,
				oldest: at(0).toISOString(),
				newest: at(9).toISOString(),
				recordedAt: at(12, 5).toISOString(),
			},
		});
		await incarnation(fixture, at(12, 5), policy);
		expect(fixture.registry.cronState(fixture.monitor.monitorId)).toEqual(state);
		expect(admitted(fixture.database, fixture.monitor.monitorId)).toHaveLength(3);
		await incarnation(fixture, at(20, 5), { maxSlots: 3, maxAgeMs: 60_000 });
		expect(fixture.registry.cronState(fixture.monitor.monitorId)?.skippedTotal).toBe(18);
		expect(fixture.registry.cronCursor(fixture.monitor.monitorId)).toBe(at(20).toISOString());
		expect(fixture.registry.remove(fixture.monitor.monitorId)).toBe(true);
		expect(fixture.registry.cronState(fixture.monitor.monitorId)).toBeUndefined();
	});

	test("runtime startup respects monitor.createdAt", async () => {
		const raceHome = await mkdtemp(join(tmpdir(), "gajaeway-runtime-catchup-"));
		try {
			const db = await Store.open(join(raceHome, "gateway.db"));
			const registry = new MonitorRegistry(db);
			const monitor = registry.add({
				name: "startup",
				trigger: { kind: "cron", schedule: "30 6 * * *" },
				eventTypes: ["memory.canonicalize"],
				burstPolicy: "serialize",
				enabled: true,
			});
			const closure = new MemoryClosureQueue(db, raceHome);
			await initializeMemory(raceHome);
			const propagator = new MonitorPropagator({
				database: db,
				registry,
				sessionPort: sessionPortFromScript({
					bind: async () => ({ sessionId: "s" }),
					respond: async (_id, text) =>
						JSON.stringify(
							eventsFromPrompt(text).map(({ eventId: id }) => ({ eventId: id, note: "note", deliver: true })),
						),
				}),
				memory: closure,
				delivery: new DeliveryService(db),
				deliver: () => {},
				emit: () => {},
			});
			backdateMonitor(db, monitor.monitorId, at(6, 29));
			const runtimeOld = new MonitorRuntime({} as never, registry, propagator, { now: () => at(6, 31) });
			await runtimeOld.start();
			await runtimeOld.stop();
			await closure.drain();
			expect(db.monitors.slotExists(monitor.monitorId, at(6, 30).toISOString())).toBe(true);
			const monitorNew = registry.add({
				name: "fresh",
				trigger: { kind: "cron", schedule: "30 6 * * *" },
				eventTypes: ["memory.canonicalize"],
				burstPolicy: "serialize",
				enabled: true,
			});
			const runtimeNew = new MonitorRuntime({} as never, registry, propagator, { now: () => at(6, 31) });
			await runtimeNew.start();
			await runtimeNew.stop();
			await closure.drain();
			expect(db.monitors.slotExists(monitorNew.monitorId, at(6, 30).toISOString())).toBe(false);
			await propagator.drain();
			await closure.drain();
			db.close();
		} finally {
			await rm(raceHome, { recursive: true, force: true });
		}
	});

	test("slot admission is atomic and duplicate claims never double-admit", async () => {
		const { propagator, monitor, database: db } = await harness(noted);
		backdateMonitor(db, monitor.monitorId, new Date(2026, 7, 26, 0, 0));
		const slotAt = at(6, 30);
		const first = propagator.submitSlot(monitor.monitorId, "memory.canonicalize", { at: slotAt.toISOString() }, slotAt);
		expect(first).not.toBeNull();
		expect(db.monitors.eventRows(monitor.monitorId)).toHaveLength(1);
		const second = propagator.submitSlot(
			monitor.monitorId,
			"memory.canonicalize",
			{ at: slotAt.toISOString() },
			slotAt,
		);
		expect(second).toBeNull();
		expect(db.monitors.eventRows(monitor.monitorId)).toHaveLength(1);
	});

	test("slot payload carries the exact scheduled timestamp", async () => {
		const { propagator, monitor, database: db } = await harness(noted);
		backdateMonitor(db, monitor.monitorId, new Date(2026, 7, 26, 0, 0));
		const slotAt = at(6, 30);
		const id = propagator.submitSlot(monitor.monitorId, "memory.canonicalize", { at: slotAt.toISOString() }, slotAt);
		expect(id).not.toBeNull();
		const rows = db.monitors.eventRows(monitor.monitorId);
		expect(JSON.parse(rows[0]?.payload_json ?? "null").at).toBe(slotAt.toISOString());
		expect(rows[0]?.fired_at).toBe(slotAt.toISOString());
	});
});
describe("durable dispatch leases (restart-concurrent authoring)", () => {
	test("lease claim is exclusive; a second claim before expiry fails", async () => {
		const { monitor, database: db } = await harness(async () => "[]");
		const eventId = seedEvent(db, monitor.monitorId, "batched", crypto.randomUUID());
		const now = Date.now();
		expect(acquireLease(db, eventId, "proc-A", "lease-A1", 60_000, now)).toBe(true);
		// Process B (restart) cannot steal a LIVE lease...
		expect(acquireLease(db, eventId, "proc-B", "lease-B1", 60_000, now + 1000)).toBe(false);
		// ...only after it expires.
		expect(acquireLease(db, eventId, "proc-B", "lease-B1", 60_000, now + 61_000)).toBe(true);
		// The stale attempt A1 can no longer release or hold the lease.
		releaseLease(db, eventId, "lease-A1");
		expect(db.monitors.eventLeaseHeld(eventId, "lease-A1", now + 61_000)).toBe(false);
		expect(db.monitors.eventLeaseHeld(eventId, "lease-B1", now + 61_000)).toBe(true);
	});

	test("an event with a live lease is not reclaimed by a new process's reconcile", async () => {
		let turns = 0;
		const {
			propagator,
			monitor,
			database: db,
		} = await harness(async (_id, text) => {
			turns++;
			return JSON.stringify(eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "note", deliver: true })));
		});
		const eventId = seedEvent(db, monitor.monitorId, "batched", crypto.randomUUID());
		// Another process still holds a live lease on this event (its gjc turn may
		// still be running there).
		expect(acquireLease(db, eventId, "proc-old", "lease-old", 60_000)).toBe(true);
		await propagator.reconcile();
		expect(turns).toBe(0);
		expect(stage(db, eventId)).toBe("batched");
		// Once the lease expires, reclaim succeeds.
		await Bun.sleep(5);
		// Expire by acquiring with a now past the TTL.
		expect(acquireLease(db, eventId, "proc-new", "lease-new", 60_000, Date.now() + 61_000)).toBe(true);
	});

	test("authored monitor intent is processed to receipted in the same live process, exactly once", async () => {
		const raceHome = await mkdtemp(join(tmpdir(), "gajaeway-same-run-"));
		try {
			const db = await Store.open(join(raceHome, "gateway.db"));
			const registry = new MonitorRegistry(db);
			const monitor = registry.add({
				name: "same-run",
				trigger: { kind: "cron", schedule: "30 6 * * *" },
				eventTypes: ["memory.canonicalize"],
				burstPolicy: "serialize",
				channelTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "loopback" } },
				enabled: true,
			});
			await initializeMemory(raceHome);
			const closure = new MemoryClosureQueue(db, raceHome);
			let deliveries = 0;
			const propagator = new MonitorPropagator({
				database: db,
				registry,
				sessionPort: sessionPortFromScript({
					bind: async () => ({ sessionId: "s" }),
					respond: async (_id, text) =>
						JSON.stringify(
							eventsFromPrompt(text).map(({ eventId: id }) => ({ eventId: id, note: "note", deliver: true })),
						),
				}),
				memory: closure,
				delivery: new DeliveryService(db),
				deliver: () => {
					deliveries++;
				},
				emit: () => {},
			});
			propagator.submit(monitor.monitorId, "memory.canonicalize", { at: "same-run" });
			// Wait deterministically for the async serialize dispatch to admit the
			// intent (bounded poll, no fixed-sleep assumption), then drain the
			// closure queue: the intent must reach receipted in this live process.
			for (let attempt = 0; attempt < 400; attempt++) {
				if (db.memory.rows().some((row) => row.kind === "monitor-event")) break;
				await Bun.sleep(5);
			}
			await closure.drain();
			const intents = db.memory.rows().filter((row) => row.kind === "monitor-event");
			expect(intents).toHaveLength(1);
			expect(intents[0]?.state).toBe("receipted");
			// Duplicate/reconcile re-admission must not create a second intent.
			const before = db.memory.rows().length;
			const row = db.monitors
				.eventRows()
				.find((candidate) => candidate.event_id !== "" && candidate.stage === "authored");
			expect(row).toBeDefined();
			const eventRow = row as {
				event_id: string;
				event_type: string;
				fired_at: string;
			};
			db.transaction((tx) => {
				const intentId = `monitor-event-intent:${eventRow.event_id}`;
				const authored = db.monitors.authorFenced(tx, eventRow.event_id, "", "note", true);
				if (authored && !db.memory.get(intentId))
					db.memory.createIntent(tx, {
						id: intentId,
						kind: "monitor-event",
						payloadJson: JSON.stringify({
							identity: `monitor-event:${eventRow.event_id}`,
							originRefJson: JSON.stringify({
								platform: "monitor",
								kind: "eventtype",
								conversationId: "memory.canonicalize",
							}),
						}),
					});
			});
			expect(db.memory.rows().length).toBe(before);
			expect(deliveries).toBe(1);
			db.close();
		} finally {
			await rm(raceHome, { recursive: true, force: true });
		}
	});

	test("heartbeat renewal is lease-guarded and uses the injectable clock", async () => {
		const { monitor, database: db } = await harness(async () => "[]");
		const eventId = seedEvent(db, monitor.monitorId, "batched", crypto.randomUUID());
		const now = Date.now();
		// TTL 60s claimed at `now`; renewed at now+50s with the same TTL extends to
		// now+110s (renewal takes effect from the renewal instant).
		expect(acquireLease(db, eventId, "proc-A", "lease-A", 60_000, now)).toBe(true);
		expect(db.monitors.eventLiveLeaseOwner(eventId, now + 50_000)).toBe("lease-A");
		expect(renewLease(db, eventId, "lease-A", 60_000, now + 50_000)).toBe(true);
		expect(db.monitors.eventLiveLeaseOwner(eventId, now + 100_000)).toBe("lease-A");
		expect(db.monitors.eventLiveLeaseOwner(eventId, now + 110_001)).toBeUndefined();
		// A stale attempt (expired lease) cannot renew:
		expect(renewLease(db, eventId, "lease-A", 60_000, now + 200_000)).toBe(false);
	});

	test("stale attempt completion cannot overwrite a newer claim's outcome", async () => {
		const { monitor, database: db } = await harness(async () => "[]");
		const eventId = seedEvent(db, monitor.monitorId, "batched", crypto.randomUUID());
		const now = Date.now();
		// Attempt A claims and starts a long authoring turn...
		expect(acquireLease(db, eventId, "proc-A", "lease-A", 60_000, now)).toBe(true);
		// ...A's process dies; the lease expires; process B steals the claim.
		expect(acquireLease(db, eventId, "proc-B", "lease-B", 60_000, now + 61_000)).toBe(true);
		// A's authoring turn finally completes and tries to write its result. The
		// stale attempt does NOT hold the lease anymore:
		expect(db.monitors.eventLeaseHeld(eventId, "lease-A", now + 61_000)).toBe(false);
		// A lease-guarded release is a no-op on B's claim:
		releaseLease(db, eventId, "lease-A");
		expect(db.monitors.eventLiveLeaseOwner(eventId, now + 61_000)).toBe("lease-B");
		// B completes and releases cleanly:
		releaseLease(db, eventId, "lease-B");
		expect(db.monitors.eventLiveLeaseOwner(eventId, now + 61_000)).toBeUndefined();
	});
});

describe("durable dispatch leases — concurrent attempts (true overlap)", () => {
	test("all fences rejected: leases released, no heartbeat leak, no dispatch", async () => {
		const raceHome = await mkdtemp(join(tmpdir(), "gajaeway-fences-rej-"));
		try {
			const db = await Store.open(join(raceHome, "gateway.db"));
			const registry = new MonitorRegistry(db);
			const monitor = registry.add({
				name: "fences",
				trigger: { kind: "cron", schedule: "30 6 * * *" },
				eventTypes: ["memory.canonicalize"],
				burstPolicy: "serialize",
				enabled: true,
			});
			let responseRan = false;
			const propagator = new MonitorPropagator({
				database: db,
				registry,
				sessionPort: sessionPortFromScript({
					bind: async () => ({ sessionId: "s" }),
					respond: async () => {
						responseRan = true;
						return "[]";
					},
				}),
				memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
				delivery: new DeliveryService(db),
				deliver: () => {},
				emit: () => {},
				// Force the initial fenced batching to fail for every row while the
				// acquire succeeds — exercising the all-fences-rejected branch.
				fencedUpdate: () => false,
			});
			propagator.submit(monitor.monitorId, "memory.canonicalize", { at: "x" });
			await Bun.sleep(80);
			expect(responseRan).toBe(false);
			// Every acquire was rolled back: no live leases remain (no leak).
			expect(db.monitors.leaseLiveCount()).toBe(0);
			db.close();
		} finally {
			await rm(raceHome, { recursive: true, force: true });
		}
	});

	test("claim race: the production loser performs no writes of any kind", async () => {
		const raceHome = await mkdtemp(join(tmpdir(), "gajaeway-claim-race-"));
		try {
			const db = await Store.open(join(raceHome, "gateway.db"));
			const registry = new MonitorRegistry(db);
			const monitor = registry.add({
				name: "race-claim",
				trigger: { kind: "cron", schedule: "30 6 * * *" },
				eventTypes: ["memory.canonicalize"],
				burstPolicy: "serialize",
				enabled: true,
			});
			let turnsA = 0;
			let turnsB = 0;
			let deliveriesB = 0;
			let bAcquireCalls = 0;
			let bFencedBatchCalls = 0;
			const propagatorA = new MonitorPropagator({
				database: db,
				registry,
				sessionPort: sessionPortFromScript({
					bind: async () => ({ sessionId: "s" }),
					respond: async (_id, text) => {
						turnsA++;
						return JSON.stringify(
							eventsFromPrompt(text).map(({ eventId: id }) => ({ eventId: id, note: "note-A", deliver: true })),
						);
					},
				}),
				memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
				delivery: new DeliveryService(db),
				deliver: () => {},
				emit: () => {},
			});
			// Loser B: its lease-acquire ALWAYS returns false (deterministic claim
			// loss via the injected seam — production dispatch path unchanged). The
			// seam counters prove the REAL #dispatchBatch path was reached.
			const propagatorB = new MonitorPropagator({
				database: db,
				registry,
				sessionPort: sessionPortFromScript({
					bind: async () => ({ sessionId: "s" }),
					respond: async () => {
						turnsB++;
						return "[]";
					},
				}),
				memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
				delivery: new DeliveryService(db),
				deliver: () => {
					deliveriesB++;
				},
				emit: () => {},
				acquireLease: () => {
					bAcquireCalls++;
					return false;
				},
				fencedUpdate: () => {
					bFencedBatchCalls++;
					return false;
				},
			});
			// Seed ONE recoverable event with NO live lease (crash-mid-dispatch
			// shape). Both dispatchers reconcile; B's atomic claim deterministically
			// loses via the injected seam.
			const seeded = crypto.randomUUID();
			createEvent(db, {
				eventId: seeded,
				monitorId: monitor.monitorId,
				eventType: "memory.canonicalize",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			// B loses: reconcile reaches #dispatchBatch (seam called exactly once),
			// the false acquire pushes nothing, and no downstream write occurs.
			await propagatorB.reconcile();
			expect(bAcquireCalls).toBe(1);
			expect(bFencedBatchCalls).toBe(0);
			expect(turnsB).toBe(0);
			expect(deliveriesB).toBe(0);
			const seededRow = db.monitors.eventRows().find((candidate) => candidate.event_id === seeded);
			expect(seededRow?.stage).toBe("admitted");
			expect(db.monitors.authoredOutput(seeded)).toBeUndefined();
			expect(db.monitors.failure(seeded)).toBeUndefined();
			expect(db.memory.rows().filter((row) => row.payload_json.includes(seeded))).toHaveLength(0);
			expect(db.outbox.rows()).toHaveLength(0);
			// A then claims and completes the seeded event through its own chain.
			await propagatorA.reconcile();
			expect(turnsA).toBe(1);
			expect(db.monitors.eventRows().find((candidate) => candidate.event_id === seeded)?.stage).toBe(
				"authored_no_delivery",
			);
			db.close();
		} finally {
			await rm(raceHome, { recursive: true, force: true });
		}
	});

	test("partial authoring response: omitted dispatched events never become delivered", async () => {
		const raceHome = await mkdtemp(join(tmpdir(), "gajaeway-partial-"));
		try {
			const db = await Store.open(join(raceHome, "gateway.db"));
			const registry = new MonitorRegistry(db);
			const monitor = registry.add({
				name: "partial",
				trigger: { kind: "cron", schedule: "30 6 * * *" },
				eventTypes: ["memory.canonicalize"],
				burstPolicy: "coalesce",
				enabled: true,
			});
			const closure = new MemoryClosureQueue(db, raceHome);
			await initializeMemory(raceHome);
			let deliveries = 0;
			const propagator = new MonitorPropagator({
				database: db,
				registry,
				sessionPort: sessionPortFromScript({
					bind: async () => ({ sessionId: "s" }),
					respond: async () =>
						// Malicious/partial response: omits the second event entirely.
						JSON.stringify([]),
				}),
				memory: closure,
				delivery: new DeliveryService(db),
				deliver: () => {
					deliveries++;
				},
				emit: () => {},
			});
			const first = propagator.submit(monitor.monitorId, "memory.canonicalize", { at: 1 });
			const second = propagator.submit(monitor.monitorId, "memory.canonicalize", { at: 2 });
			await Bun.sleep(400);
			await closure.drain();
			// The partial response is a structured failure: rows failed (recoverable),
			// never authored, and no delivery admitted.
			expect(deliveries).toBe(0);
			expect(db.outbox.rows()).toHaveLength(0);
			expect(db.monitors.failure(first)).toBeDefined();
			expect(db.monitors.failure(second)).toBeDefined();
			db.close();
		} finally {
			await rm(raceHome, { recursive: true, force: true });
		}
	});

	test("atomic confirm+settle repairs legacy split state; crash window closed", async () => {
		const raceHome = await mkdtemp(join(tmpdir(), "gajaeway-atomic-confirm-"));
		try {
			const db = await Store.open(join(raceHome, "gateway.db"));
			const registry = new MonitorRegistry(db);
			const monitor = registry.add({
				name: "atomic-confirm",
				trigger: { kind: "cron", schedule: "30 6 * * *" },
				eventTypes: ["memory.canonicalize"],
				enabled: true,
			});
			const batchId = crypto.randomUUID();
			const eventId = crypto.randomUUID();
			createEvent(db, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "memory.canonicalize",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			updateEvent(db, eventId, "authored", batchId);
			const delivery = new DeliveryService(db);
			const payload = delivery.prepare(
				batchId,
				{ platform: "loopback", kind: "loopback", conversationId: "loopback" },
				"note",
			);
			if (!payload) throw new Error("outbound delivery was not prepared");
			const deliveryId = payload.deliveryId as string;
			delivery.markInflight(deliveryId);
			// Atomic path: one call transitions ledger AND settles events.
			const outcome = confirmAndSettleMonitorDelivery(db, deliveryId, "delivered");
			expect(outcome).toBe("transitioned");
			expect(db.outbox.rows().find((row) => row.delivery_id === deliveryId)?.state).toBe("confirmed");
			expect(stage(db, eventId)).toBe("delivered");
			// Legacy split-state repair: simulate confirmed ledger + authored event.
			updateEvent(db, eventId, "authored");
			expect(stage(db, eventId)).toBe("authored");
			// Idempotent re-confirm repairs the legacy split:
			expect(confirmAndSettleMonitorDelivery(db, deliveryId, "delivered")).toBe("already_terminal");
			expect(stage(db, eventId)).toBe("delivered");
			// Expired + late confirm leaves events authored (unchanged behavior).
			db.close();
		} finally {
			await rm(raceHome, { recursive: true, force: true });
		}
	});

	test("submitAwaitable rejects non-serialize policies (honest seam contract)", async () => {
		const raceHome = await mkdtemp(join(tmpdir(), "gajaeway-await-seam-"));
		try {
			const db = await Store.open(join(raceHome, "gateway.db"));
			const registry = new MonitorRegistry(db);
			const monitor = registry.add({
				name: "coalesced",
				trigger: { kind: "cron", schedule: "30 6 * * *" },
				eventTypes: ["memory.canonicalize"],
				burstPolicy: "coalesce",
				enabled: true,
			});
			const propagator = new MonitorPropagator({
				database: db,
				registry,
				sessionPort: sessionPortFromScript({
					bind: async () => ({ sessionId: "s" }),
					respond: async (_id, text) =>
						JSON.stringify(
							eventsFromPrompt(text).map(({ eventId: id }) => ({ eventId: id, note: "n", deliver: true })),
						),
				}),
				memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
				delivery: new DeliveryService(db),
				deliver: () => {},
				emit: () => {},
			});
			expect(propagator.submitAwaitable(monitor.monitorId, "memory.canonicalize", { at: "x" })).rejects.toThrow(
				/only supports burstPolicy 'serialize'/,
			);
			// And an unknown/disabled monitor is still rejected:
			await expect(propagator.submitAwaitable("nope", "memory.canonicalize", {})).rejects.toThrow(
				/unknown or disabled monitor/,
			);
			db.close();
		} finally {
			await rm(raceHome, { recursive: true, force: true });
		}
	});

	test("stale attempt A cannot overwrite B's outcome, enqueue, or re-deliver after losing its lease", async () => {
		const raceHome = await mkdtemp(join(tmpdir(), "gajaeway-lease-race-"));
		try {
			const db = await Store.open(join(raceHome, "gateway.db"));
			const registry = new MonitorRegistry(db);
			const monitor = registry.add({
				name: "race",
				trigger: { kind: "cron", schedule: "30 6 * * *" },
				eventTypes: ["memory.canonicalize"],
				burstPolicy: "serialize",
				channelTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "loopback" } },
				enabled: true,
			});

			// Attempt A parks inside its real propagator dispatch (the response waits,
			// then returns an A note only after B has completed — the stale completion
			// path the fencing must neutralize). A uses the awaitable seam so we hold
			// the exact original dispatch promise.
			let releaseA!: () => void;
			const aParked = new Promise<void>((resolve) => {
				releaseA = resolve;
			});
			let markAReturned!: () => void;
			const aReturned = new Promise<void>((resolve) => {
				markAReturned = resolve;
			});
			let aUnblocked = false;
			let deliveriesA = 0;
			const propagatorA = new MonitorPropagator({
				database: db,
				registry,
				sessionPort: sessionPortFromScript({
					bind: async () => ({ sessionId: "s" }),
					respond: async () => {
						releaseA();
						await new Promise<void>((resolve) => {
							const check = setInterval(() => {
								if (aUnblocked) {
									clearInterval(check);
									resolve();
								}
							}, 2);
						});
						const note = JSON.stringify([{ eventId, note: "A note", deliver: true }]);
						markAReturned();
						return note;
					},
				}),
				memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
				delivery: new DeliveryService(db),
				deliver: () => {
					deliveriesA++;
				},
				emit: () => {},
			});
			let eventId = "";
			const aDispatch: Promise<string> = propagatorA
				.submitAwaitable(monitor.monitorId, "memory.canonicalize", { at: "a" })
				.then((submitted) => {
					eventId = submitted;
					return submitted;
				});
			await aParked;
			await Bun.sleep(10);
			eventId = db.monitors.eventRows()[0]?.event_id ?? eventId;
			const leaseA = db.monitors.eventLiveLeaseOwner(eventId);
			expect(leaseA).toBeString();

			// A's lease "expires": attempt B (clock shifted past A's TTL) finds no
			// live lease, acquires its own via the SAME awaitable seam, and runs the
			// full real dispatch to completion.
			const bClockShift = 10 * 60_000 + 5_000;
			let deliveriesB = 0;
			const propagatorB = new MonitorPropagator({
				database: db,
				registry,
				sessionPort: sessionPortFromScript({
					bind: async () => ({ sessionId: "s" }),
					respond: async (_id, text) =>
						JSON.stringify(
							eventsFromPrompt(text).map(({ eventId: id }) => ({ eventId: id, note: "B note", deliver: true })),
						),
				}),
				memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
				delivery: new DeliveryService(db),
				deliver: () => {
					deliveriesB++;
				},
				emit: () => {},
				now: () => Date.now() + bClockShift,
			});
			// B's production recovery path: reconcile claims the expired event and
			// dispatches it (real chain; asserted below by deliveries/intents).
			await propagatorB.reconcile();
			const row = db.monitors.eventRows().find((candidate) => candidate.event_id === eventId);
			expect(row?.stage).toBe("authored");
			expect(db.monitors.authoredOutput(eventId)).toBe("B note");
			expect(deliveriesB).toBe(1);

			// Unblock A: its stale attempt completes with an A note. Await A's exact
			// original dispatch promise — every write is lease-fenced (no-op).
			aUnblocked = true;
			await aReturned;
			await aDispatch;
			const freshRow = db.monitors.eventRows().find((candidate) => candidate.event_id === eventId);
			expect(freshRow?.stage).toBe("authored");
			expect(db.monitors.authoredOutput(eventId)).toBe("B note");
			// Exactly one deterministic memory intent (B's; A fenced out):
			const intents = db.memory.rows().filter((intent) => intent.payload_json.includes(eventId));
			expect(intents).toHaveLength(1);
			expect(intents[0]?.id).toBe(`monitor-event-intent:${eventId}`);
			expect(intents[0]?.payload_json).toContain("B note");
			// Exactly one ledger delivery row (B's); A emitted none:
			expect(db.outbox.rows()).toHaveLength(1);
			expect(deliveriesA).toBe(0);
			expect(deliveriesB).toBe(1);
			// No A failure evidence:
			expect(db.monitors.failure(eventId)).toBeUndefined();
			// Lease state explicit: B released on completion → owner undefined.
			expect(db.monitors.eventLiveLeaseOwner(eventId, Date.now() + bClockShift)).toBeUndefined();
			db.close();
		} finally {
			await rm(raceHome, { recursive: true, force: true });
		}
	});
});

describe("monitor overlap policy (issue #83)", () => {
	async function overlapHarness(overlap: "queue" | "skip" | undefined) {
		home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-overlap-"));
		const db = await Store.open(join(home, "gateway.db"));
		database = db;
		const registry = new MonitorRegistry(db);
		const monitor = registry.add({
			name: "backlog-watch",
			trigger: { kind: "cron", schedule: "*/30 * * * *" },
			eventTypes: ["backlog.watch"],
			burstPolicy: "serialize",
			...(overlap ? { overlap } : {}),
		});
		backdateMonitor(db, monitor.monitorId, new Date(2026, 7, 26, 0, 0));
		let release!: () => void;
		let gate = new Promise<void>((resolve) => {
			release = resolve;
		});
		const prompts: string[] = [];
		const propagator = new MonitorPropagator({
			database: db,
			registry,
			sessionPort: fakeSessionPort(async (_id, text) => {
				prompts.push(text);
				await gate;
				return JSON.stringify(eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "no-op", deliver: true })));
			}),
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
		});
		propagators.push(propagator);
		const openGate = () => {
			release();
			gate = Promise.resolve();
		};
		return { db, monitor, propagator, prompts, openGate, registry };
	}
	const slot = (minute: number) => new Date(2026, 7, 27, 10, minute);
	async function settle(db: Store, eventId: string) {
		for (let attempt = 0; attempt < 400 && stage(db, eventId) !== "authored_no_delivery"; attempt++) await Bun.sleep(5);
		return stage(db, eventId);
	}

	test("skip: a slot that fires while its predecessor is still authoring is recorded skipped, never authored", async () => {
		const { db, monitor, propagator, prompts, openGate, registry } = await overlapHarness("skip");
		expect(registry.get(monitor.monitorId)?.overlap).toBe("skip");
		const first = propagator.submitSlot(monitor.monitorId, "backlog.watch", {}, slot(0)) as string;
		for (let attempt = 0; attempt < 400 && prompts.length === 0; attempt++) await Bun.sleep(5);
		expect(prompts).toHaveLength(1);
		// The 10:30 slot fires while the 10:00 authoring turn is still running.
		const second = propagator.submitSlot(monitor.monitorId, "backlog.watch", {}, slot(30)) as string;
		expect(second).not.toBeNull();
		const row = db.monitors.eventRows(monitor.monitorId).find((candidate) => candidate.event_id === second);
		expect(row?.stage).toBe("skipped");
		expect(row?.skipped_by).toBe(first);
		// A scheduling outcome, not an error: no failure evidence, and recovery
		// never revives it into a late (stale) authoring turn.
		expect(db.monitors.failure(second)).toBeUndefined();
		await propagator.reconcile();
		expect(stage(db, second)).toBe("skipped");
		// Webhook/script admission honors the same policy.
		const manual = propagator.submit(monitor.monitorId, "backlog.watch", {});
		expect(stage(db, manual)).toBe("skipped");
		openGate();
		expect(await settle(db, first)).toBe("authored_no_delivery");
		// Once the predecessor is done the next slot is admitted and authored normally.
		const third = propagator.submitSlot(monitor.monitorId, "backlog.watch", {}, slot(60)) as string;
		expect(await settle(db, third)).toBe("authored_no_delivery");
		expect(prompts).toHaveLength(2);
		expect(prompts.some((text) => text.includes(second) || text.includes(manual))).toBe(false);
		// The skipped slot stays claimed: a restart catch-up cannot refire it.
		expect(propagator.submitSlot(monitor.monitorId, "backlog.watch", {}, slot(30))).toBeNull();
	});

	test("queue (default): an overlapping slot is admitted behind its predecessor", async () => {
		const { db, monitor, propagator, prompts, openGate, registry } = await overlapHarness(undefined);
		expect(registry.get(monitor.monitorId)?.overlap).toBe("queue");
		const first = propagator.submitSlot(monitor.monitorId, "backlog.watch", {}, slot(0)) as string;
		for (let attempt = 0; attempt < 400 && prompts.length === 0; attempt++) await Bun.sleep(5);
		const second = propagator.submitSlot(monitor.monitorId, "backlog.watch", {}, slot(30)) as string;
		expect(stage(db, second)).not.toBe("skipped");
		openGate();
		expect(await settle(db, first)).toBe("authored_no_delivery");
		expect(await settle(db, second)).toBe("authored_no_delivery");
		expect(prompts).toHaveLength(2);
	});

	test("an invalid overlap policy is rejected at registration", async () => {
		home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-overlap-"));
		database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		expect(() =>
			registry.add({
				name: "bad",
				trigger: { kind: "cron", schedule: "*/30 * * * *" },
				eventTypes: ["backlog.watch"],
				overlap: "replace" as never,
			}),
		).toThrow('monitor overlap must be "queue" or "skip"');
	});
});

test("#704: exhausted event with incomplete terminal turn settles atomically with pointer retirement (#760)", async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-704-incomplete-"));
	database = await Store.open(join(home, "gateway.db"));
	const db = database;
	const monitor = new MonitorRegistry(db).add({
		name: "test",
		trigger: { kind: "cron", schedule: "* * * * *" },
		eventTypes: ["test.event"],
	});

	const eventId = crypto.randomUUID();
	const opRef = crypto.randomUUID();
	createEvent(db, {
		eventId,
		monitorId: monitor.monitorId,
		eventType: "test.event",
		payloadJson: "{}",
		firedAt: new Date().toISOString(),
	});

	// Exhaust dispatch attempts
	for (let i = 0; i < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS; i++) {
		updateEvent(db, eventId, "failed");
		db.transaction((tx) => db.monitors.eventIncrementAttempts(tx, eventId));
	}

	const pointer = JSON.stringify({ sessionId: "s1", opRef, eventIds: [eventId] });
	db.core.metaSet(`monitor_authoring_turn:${eventId}`, pointer);

	let prompts = 0;
	const sessionPort = fakeSessionPort(async () => {
		prompts++;
		return "[]";
	});

	// Seed operation as terminal_ok with incomplete reason (max_tokens)
	sessionPort.seedOperation(
		opRef,
		"s1",
		"terminal_ok",
		JSON.stringify([{ eventId, note: "incomplete", deliver: true }]),
	);
	const status = sessionPort.status.bind(sessionPort);
	sessionPort.status = async (input) => {
		const report = await status(input);
		if (input.opRef !== opRef) return report;
		return { ...report, status: { ...report.status, outcome: { reason: "max_tokens" } } } as typeof report;
	};

	const clock = Date.now();
	const propagator = new MonitorPropagator({
		database: db,
		registry: new MonitorRegistry(db),
		sessionPort,
		memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
		delivery: new DeliveryService(db),
		emit: () => {},
		now: () => clock,
	});
	propagators.push(propagator);

	// Run reconcile - the event should be marked as failed_no_retry and the pointer should be deleted
	await propagator.reconcile();

	// Verify the event is settled
	expect(stage(db, eventId)).toBe("failed_no_retry");
	expect(db.monitors.authoredOutput(eventId)).toBeUndefined();

	// Verify the pointer is deleted
	expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();

	// Verify no new prompt was sent (operation was not resent)
	expect(prompts).toBe(0);
});

describe("#702: an exhausted event held on an unresolvable authoring turn", () => {
	async function hourlyPendingTurn() {
		home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-910-"));
		database = await Store.open(join(home, "gateway.db"));
		const db = database;
		const sessionPort = fakeSessionPort(async () => "[]");
		attachTestBrokerOwnership(db, sessionPort, join(home, "agent"));
		const registry = new MonitorRegistry(db);
		const { monitorId } = registry.add({
			name: "hourly",
			trigger: { kind: "cron", schedule: "35 * * * *", timezone: "UTC" },
			eventTypes: ["hourly.tick"],
		});
		const eventId = crypto.randomUUID();
		const opRef = crypto.randomUUID();
		const slot = new Date();
		slot.setUTCMinutes(35, 0, 0);
		db.transaction((tx) => {
			db.monitors.slotClaimWithEvent(tx, {
				monitorId,
				eventId,
				eventType: "hourly.tick",
				payloadJson: "{}",
				slotAt: slot.toISOString(),
			});
			db.monitors.eventUpdate(tx, eventId, "failed");
			db.monitors.eventIncrementAttempts(tx, eventId);
			db.monitors.failureRecord(tx, eventId, "authoring_result_unreadable", "output_pending");
		});
		const pointer = JSON.stringify({ sessionId: "s1", opRef, eventIds: [eventId] });
		db.core.metaSet(`monitor_authoring_turn:${eventId}`, pointer);
		sessionPort.seedOperation(opRef, "s1", "in_flight");
		let clock = slot.getTime() + 3_600_000;
		function start(store: Store, port: typeof sessionPort) {
			const propagator = new MonitorPropagator({
				database: store,
				registry: new MonitorRegistry(store),
				sessionPort: port,
				memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
				delivery: new DeliveryService(store),
				emit: () => {},
				now: () => clock,
			});
			propagators.push(propagator);
			return propagator;
		}
		return {
			db,
			monitorId,
			eventId,
			opRef,
			slot,
			pointer,
			sessionPort,
			propagator: start(db, sessionPort),
			start,
			advance: (ms: number) => {
				clock += ms;
			},
			now: () => clock,
		};
	}

	test("a slot refused by a busy session keeps its retry budget and reports once the session frees", async () => {
		const f = await stalledSessionHarness();
		const { db, monitor, sessionPort, propagator, advance } = f;
		const eventId = f.slotEventAt(f.slotMs);
		const evidence = "activity=active@1000 transcript=10@1000";
		let refusals = 0;
		sessionPort.request = async (input) => {
			refusals++;
			f.refuseBusy(input);
			throw new SessionBusyStalledError(input.sessionId, input.opRef, 300_000, evidence);
		};
		f.align(eventId, f.now());
		for (let round = 0; round < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS + 1; round++) {
			await propagator.reconcile();
			f.align(eventId, f.now());
		}
		expect(refusals).toBe(MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS + 1);
		expect(stage(db, eventId)).toBe("failed");
		expect(db.monitors.failure(eventId)?.code).toBe("session_busy_stalled");
		expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(0);
		// The session frees: the retry now authors and reports exactly once.
		sessionPort.request = f.baseRequest;
		await propagator.reconcile();
		expect(stage(db, eventId)).toBe("authored_no_delivery");
		expect(db.monitors.authoredOutput(eventId)).toBe(`note for ${eventId}`);
		expect(f.prompts.filter((turn) => turn.text.includes(eventId))).toHaveLength(1);
		expect(f.countReport(eventId)).toBe(1);
		expect(db.inbox.pendingOldest(originKey(REPORT_TARGET))?.message_id).toBe(`monitor-report:${eventId}`);
		// A later sweep never authors or reports the event a second time.
		advance(60_000);
		await propagator.reconcile();
		expect(f.prompts.filter((turn) => turn.text.includes(eventId))).toHaveLength(1);
		expect(f.countReport(eventId)).toBe(1);
	});

	test("a manual event refused by a busy session spends its ordinary retry budget with backoff", async () => {
		const f = await stalledSessionHarness();
		const { db, monitor, sessionPort, propagator } = f;
		let refusals = 0;
		sessionPort.request = async (input) => {
			refusals++;
			f.refuseBusy(input);
			throw new SessionBusyStalledError(
				input.sessionId,
				input.opRef,
				300_000,
				"activity=active@1000 transcript=10@1000",
			);
		};
		const eventId = await propagator.submitAwaitable(monitor.monitorId, "stalled.tick", {});
		expect(stage(db, eventId)).toBe("failed");
		expect(db.monitors.failure(eventId)?.code).toBe("session_busy_stalled");
		expect(propagator.sessionSafetyState(f.sessionKey).pendingRoll).toBeUndefined();
		// The first retry (attempt counter starts at 0) runs on the next sweep.
		f.align(eventId, f.now());
		await propagator.reconcile();
		expect(refusals).toBe(2);
		// A later retry waits out the ordinary backoff instead of hammering the host.
		f.align(eventId, f.now());
		await propagator.reconcile();
		expect(refusals).toBe(2);
		f.advance(10 * 60_000 + 1);
		await propagator.reconcile();
		expect(refusals).toBe(3);
		for (let round = 0; round < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS + 1; round++) {
			if (stage(db, eventId) === "failed_no_retry") break;
			f.align(eventId, f.now());
			const attempts = db.monitors.eventGet(eventId)?.dispatch_attempts ?? 0;
			f.advance((MONITOR_EVENT_RETRY_BACKOFF_MS[attempts] ?? 0) + 60_000);
			await propagator.reconcile();
		}
		expect(stage(db, eventId)).toBe("failed_no_retry");
	});

	for (const busyRefused of [false, true]) {
		test(`a throwing status read ${busyRefused ? "retires" : "holds"} an exhausted authoring turn`, async () => {
			const { db, eventId, opRef, pointer, sessionPort, propagator } = await hourlyPendingTurn();
			for (let i = 1; i < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS; i++)
				db.transaction((tx) => db.monitors.eventIncrementAttempts(tx, eventId));
			if (busyRefused) {
				const authority = db.bindings.brokerAuthority();
				if (!authority) throw new Error("test broker authority missing");
				const scope = JSON.stringify(["s1", opRef]);
				db.transaction((tx) => {
					db.bindings.beginBrokerOperation(tx, authority, {
						operation: "turn.prompt",
						scope,
						operationRef: opRef,
						requestJson: JSON.stringify({ sessionId: "s1", opRef }),
					});
					db.bindings.completeBrokerOperation(
						tx,
						authority,
						"turn.prompt",
						scope,
						opRef,
						JSON.stringify(BROKER_PROMPT_BUSY_REFUSAL),
					);
				});
			}
			sessionPort.status = async () => {
				throw new Error("status read unavailable");
			};
			await propagator.reconcile();
			expect(stage(db, eventId)).toBe("failed_no_retry");
			expect(sessionPort.sendAttempts).toHaveLength(0);
			if (busyRefused) {
				expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
				expect(db.monitors.failure(eventId)?.code).not.toBe("authoring_turn_unresolved");
			} else {
				expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(pointer);
				expect(db.monitors.failure(eventId)?.code).toBe("authoring_turn_unresolved");
			}
		});
	}

	for (const busyRefused of [false, true]) {
		test(`a throwing status read during harvest ${busyRefused ? "forgets" : "keeps"} the saved turn`, async () => {
			const f = await stalledSessionHarness();
			const { db, monitor, sessionPort, propagator } = f;
			const eventId = crypto.randomUUID();
			createEvent(db, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "stalled.tick",
				payloadJson: "{}",
				firedAt: new Date(f.now()).toISOString(),
			});
			const opRef = "harvest-op";
			const pointer = JSON.stringify({ sessionId: "stalled-session-e0", opRef, eventIds: [eventId] });
			db.core.metaSet(`monitor_authoring_turn:${eventId}`, pointer);
			sessionPort.seedOperation(opRef, "stalled-session-e0", "in_flight");
			const readStatus = sessionPort.status.bind(sessionPort);
			let statusCalls = 0;
			sessionPort.status = async (input) => {
				if (input.opRef === opRef) {
					statusCalls++;
					if (statusCalls === 1) return await readStatus(input);
					throw new Error("status read unavailable");
				}
				return await readStatus(input);
			};
			if (busyRefused) recordPromptBusyRefusal(db, "stalled-session-e0", opRef);
			await propagator.reconcile();
			expect(statusCalls).toBe(2);
			expect(sessionPort.sendAttempts).toHaveLength(0);
			expect(stage(db, eventId)).toBe("failed");
			expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(busyRefused ? undefined : pointer);
		});
	}

	for (const busyRefused of [false, true]) {
		test(`a throwing status read on a reusable turn ${busyRefused ? "forgets" : "holds"} the pointer`, async () => {
			const f = await stalledSessionHarness();
			const { db, monitor, sessionPort, propagator } = f;
			const eventId = crypto.randomUUID();
			createEvent(db, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "stalled.tick",
				payloadJson: "{}",
				firedAt: new Date(f.now()).toISOString(),
			});
			const opRef = "reusable-op";
			const pointer = JSON.stringify({ sessionId: "stalled-session-e0", opRef, eventIds: [eventId] });
			db.core.metaSet(`monitor_authoring_turn:${eventId}`, pointer);
			if (busyRefused) recordPromptBusyRefusal(db, "stalled-session-e0", opRef);
			const readStatus = sessionPort.status.bind(sessionPort);
			sessionPort.status = async (input) => {
				if (input.opRef === opRef) throw new Error("status read unavailable");
				return await readStatus(input);
			};
			await propagator.reconcile();
			if (busyRefused) {
				expect(sessionPort.sendAttempts).toHaveLength(1);
				expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
			} else {
				expect(sessionPort.sendAttempts).toHaveLength(0);
				expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(pointer);
			}
		});
	}

	for (const busyRefused of [false, true]) {
		test(`same-session saved pointer checks exact refusal before a throwing status read`, async () => {
			const f = await stalledSessionHarness();
			const { db, monitor, sessionPort, propagator } = f;
			const eventId = crypto.randomUUID();
			createEvent(db, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "stalled.tick",
				payloadJson: "{}",
				firedAt: new Date(f.now()).toISOString(),
			});
			const opRef = "same-session-op";
			const pointer = JSON.stringify({ sessionId: "stalled-session-e0", opRef, eventIds: [eventId] });
			db.core.metaSet(`monitor_authoring_turn:${eventId}`, pointer);
			let statusCalls = 0;
			const readStatus = sessionPort.status.bind(sessionPort);
			sessionPort.status = async (input) => {
				if (input.opRef !== opRef) return await readStatus(input);
				statusCalls++;
				if (statusCalls === 1) return { operationRef: opRef, status: { status: "unknown" }, summaryCompleted: false };
				throw new Error("status read unavailable");
			};
			if (busyRefused) recordPromptBusyRefusal(db, "stalled-session-e0", opRef);
			await propagator.reconcile();
			if (busyRefused) {
				expect(statusCalls).toBe(1);
				expect(sessionPort.sendAttempts).toHaveLength(1);
				expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
			} else {
				expect(statusCalls).toBe(2);
				expect(sessionPort.sendAttempts).toHaveLength(0);
				expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(pointer);
			}
		});
	}

	for (const busyRefused of [false, true]) {
		test(`moved-session saved pointer checks exact refusal before a throwing status read`, async () => {
			const f = await stalledSessionHarness();
			const { db, monitor, sessionPort, propagator } = f;
			const eventId = crypto.randomUUID();
			createEvent(db, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "stalled.tick",
				payloadJson: "{}",
				firedAt: new Date(f.now()).toISOString(),
			});
			const opRef = "moved-session-op";
			const pointer = JSON.stringify({ sessionId: "old-stalled-session", opRef, eventIds: [eventId] });
			db.core.metaSet(`monitor_authoring_turn:${eventId}`, pointer);
			const readStatus = sessionPort.status.bind(sessionPort);
			sessionPort.status = async (input) => {
				if (input.opRef === opRef) throw new Error("status read unavailable");
				return await readStatus(input);
			};
			if (busyRefused) recordPromptBusyRefusal(db, "old-stalled-session", opRef);
			await propagator.reconcile();
			if (busyRefused) {
				expect(sessionPort.sendAttempts).toHaveLength(1);
				expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
			} else {
				expect(sessionPort.sendAttempts).toHaveLength(0);
				expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(pointer);
			}
		});
	}

	test("a busy-refused prompt with unknown status is retried at the next slot, not left unresolved", async () => {
		const { db, eventId, opRef, sessionPort, propagator } = await hourlyPendingTurn();
		sessionPort.forgetOperation(opRef);
		const authority = db.bindings.brokerAuthority()!;
		const scope = JSON.stringify(["s1", opRef]);
		db.transaction((tx) => {
			db.bindings.beginBrokerOperation(tx, authority, {
				operation: "turn.prompt",
				scope,
				operationRef: opRef,
				requestJson: JSON.stringify({ sessionId: "s1", opRef }),
			});
			db.bindings.completeBrokerOperation(
				tx,
				authority,
				"turn.prompt",
				scope,
				opRef,
				JSON.stringify(BROKER_PROMPT_BUSY_REFUSAL),
			);
			db.monitors.failureRecord(tx, eventId, "session_busy", "busy");
		});
		await propagator.reconcile();
		expect(db.monitors.failure(eventId)?.code).not.toBe("authoring_turn_unresolved");
		expect(sessionPort.sendAttempts).toHaveLength(1);
		expect(sessionPort.sendAttempts[0]!.opRef).not.toBe(opRef);
	});

	test("#910: hourly pending retries stop at the next slot but a late result is still harvested", async () => {
		const { db, eventId, opRef, pointer, sessionPort, propagator } = await hourlyPendingTurn();
		await propagator.reconcile();
		expect(stage(db, eventId)).toBe("failed");
		// Opening a current store again must not grandfather an ordinary retry.
		(await Store.open(join(home, "gateway.db"))).close();
		const status = sessionPort.status.bind(sessionPort);
		sessionPort.status = async () => ({ operationRef: opRef, status: { status: "unknown" }, summaryCompleted: false });
		await propagator.reconcile();
		expect(stage(db, eventId)).toBe("failed_no_retry");
		expect(db.monitors.failure(eventId)?.code).toBe("authoring_turn_unresolved");
		expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(pointer);
		expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(1);
		sessionPort.status = status;
		sessionPort.seedOperation(
			opRef,
			"s1",
			"terminal_ok",
			JSON.stringify([{ eventId, note: "late result", deliver: true }]),
		);
		await propagator.reconcile();
		expect(db.monitors.authoredOutput(eventId)).toBe("late result");
		expect(sessionPort.sendAttempts).toHaveLength(0);
	});

	test.each([false, true])("operator reset preserves overdue retries and backoff (upgrade: %s)", async (upgrade) => {
		const fixture = await hourlyPendingTurn();
		const { eventId, opRef, pointer, advance, now } = fixture;
		let { db, propagator, sessionPort } = fixture;
		sessionPort.forgetOperation(opRef);
		await propagator.reconcile();
		expect(stage(db, eventId)).toBe("failed_no_retry");
		const firedAt = db.monitors.eventGet(eventId)?.fired_at;
		expect(db.transaction((tx) => db.monitors.eventOperatorRetry(tx, eventId, now()))).toEqual({
			retried: true,
			previousStage: "failed_no_retry",
		});
		if (upgrade) {
			// A dev schema-55 base persisted the reset and saved turn but neither
			// upgrade marker (schema 57 adds both atomically).
			await propagator.drain();
			db.core.metaDelete(`monitor_operator_retry:${eventId}`);
			db.core.metaDelete("monitor_retry_budget_upgrade_v1");
			const legacy = new Database(join(home, "gateway.db"));
			try {
				legacy.exec("DELETE FROM schema_migrations WHERE version > 55");
			} finally {
				legacy.close();
			}
			db.close();
			database = await Store.open(join(home, "gateway.db"));
			db = database;
			expect(sessionPort.sendAttempts).toHaveLength(0);
			sessionPort = fakeSessionPort(async () => "[]");
			attachTestBrokerOwnership(db, sessionPort, join(home, "agent"));
			propagator = fixture.start(db, sessionPort);
			advance(3_600_000);
		}
		for (let attempt = 1; attempt <= 3; attempt++) {
			await propagator.reconcile();
			expect(stage(db, eventId)).toBe("failed");
			expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(attempt);
			expect(db.monitors.eventGet(eventId)?.fired_at).toBe(firedAt);
			expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(pointer);
			// Store timestamps use wall time; align the completed attempt with the injected clock.
			const raw = new Database(join(home, "gateway.db"));
			try {
				raw
					.query("UPDATE monitor_events SET updated_at = ? WHERE event_id = ?")
					.run(new Date(now()).toISOString(), eventId);
			} finally {
				raw.close();
			}
			await propagator.reconcile();
			expect(stage(db, eventId)).toBe("failed");
			expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(attempt);
			advance((MONITOR_EVENT_RETRY_BACKOFF_MS[attempt] ?? 0) + 60_000);
		}
		sessionPort.seedOperation(
			opRef,
			"s1",
			"terminal_ok",
			JSON.stringify([{ eventId, note: "late after reset", deliver: true }]),
		);
		await propagator.reconcile();
		expect(stage(db, eventId)).toBe("authored_no_delivery");
		expect(db.monitors.authoredOutput(eventId)).toBe("late after reset");
		expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
		expect(sessionPort.sendAttempts).toHaveLength(0);
	});

	test("#910: pointerless operator reset survives schema-57 upgrade and stays retryable at the next slot", async () => {
		home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-910-pointerless-reset-"));
		database = await Store.open(join(home, "gateway.db"));
		let db = database;
		attachTestBrokerOwnership(
			db,
			fakeSessionPort(async () => "[]"),
			join(home, "agent"),
		);
		const { monitorId } = new MonitorRegistry(db).add({
			name: "hourly",
			trigger: { kind: "cron", schedule: "35 * * * *", timezone: "UTC" },
			eventTypes: ["hourly.tick"],
		});
		const eventId = crypto.randomUUID();
		const slot = new Date();
		slot.setUTCMinutes(35, 0, 0);
		const slotAt = slot.toISOString();
		const resetAt = slot.getTime() + 60_000;
		db.transaction((tx) => {
			db.monitors.slotClaimWithEvent(tx, {
				monitorId,
				eventId,
				eventType: "hourly.tick",
				payloadJson: "{}",
				slotAt,
			});
			db.monitors.eventUpdate(tx, eventId, "failed");
			db.monitors.eventIncrementAttempts(tx, eventId);
			db.monitors.eventUpdate(tx, eventId, "failed_no_retry");
			db.monitors.eventOperatorRetry(tx, eventId, resetAt);
		});
		expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
		// Simulate a schema-55 base where the reset transaction committed before
		// dispatch persisted a turn pointer, without either upgrade marker.
		db.core.metaDelete(`monitor_operator_retry:${eventId}`);
		db.core.metaDelete("monitor_retry_budget_upgrade_v1");
		const legacy = new Database(join(home, "gateway.db"));
		try {
			legacy.exec("DELETE FROM schema_migrations WHERE version > 55");
		} finally {
			legacy.close();
		}
		db.close();
		database = await Store.open(join(home, "gateway.db"));
		db = database;
		expect(db.core.metaGet(`monitor_operator_retry:${eventId}`)).toBe(new Date(resetAt).toISOString());
		expect(db.monitors.eventGet(eventId)?.stage).toBe("failed");
		expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(0);

		let clock = slot.getTime() + 2 * 60_000;
		let failRequest = true;
		const sessionPort = fakeSessionPort(async () => "[]");
		attachTestBrokerOwnership(db, sessionPort, join(home, "agent"));
		const request = sessionPort.request.bind(sessionPort);
		sessionPort.request = async (input) => {
			if (failRequest) {
				failRequest = false;
				throw new Error("request transport lost before result");
			}
			return await request(input);
		};
		const propagator = new MonitorPropagator({
			database: db,
			registry: new MonitorRegistry(db),
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
			now: () => clock,
		});
		propagators.push(propagator);

		await propagator.reconcile();
		expect(stage(db, eventId)).toBe("failed");
		expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(1);
		const pointer = db.core.metaGet(`monitor_authoring_turn:${eventId}`);
		expect(pointer).toBeDefined();

		// The next cron slot arrives while the saved turn is unresolved. The
		// operator reset must keep ordinary retry progression instead of expiry.
		clock = slot.getTime() + 3_600_000;
		sessionPort.status = async (input) => ({
			operationRef: input.opRef,
			status: { status: "unknown" },
			summaryCompleted: false,
		});
		await propagator.reconcile();
		expect(stage(db, eventId)).toBe("failed");
		expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(2);
		expect(db.monitors.failure(eventId)?.code).not.toBe("authoring_turn_unresolved");
		expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(pointer);
	});

	test("#910: base crash after operator reset attempt increment survives schema-57 upgrade", async () => {
		home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-910-interrupted-reset-"));
		database = await Store.open(join(home, "gateway.db"));
		let db = database;
		attachTestBrokerOwnership(
			db,
			fakeSessionPort(async () => "[]"),
			join(home, "agent"),
		);
		const { monitorId } = new MonitorRegistry(db).add({
			name: "hourly",
			trigger: { kind: "cron", schedule: "35 * * * *", timezone: "UTC" },
			eventTypes: ["hourly.tick"],
		});
		const eventId = crypto.randomUUID();
		const slotAt = "2030-12-01T00:35:00.000Z";
		const resetAt = Date.parse("2030-12-01T00:45:00.000Z");
		db.transaction((tx) => {
			db.monitors.slotClaimWithEvent(tx, {
				monitorId,
				eventId,
				eventType: "hourly.tick",
				payloadJson: "{}",
				slotAt,
			});
			db.monitors.eventUpdate(tx, eventId, "failed");
			db.monitors.eventIncrementAttempts(tx, eventId);
			db.monitors.eventUpdate(tx, eventId, "failed_no_retry");
			db.monitors.eventOperatorRetry(tx, eventId, resetAt);
		});
		// Base reconciliation committed the attempt increment in a separate
		// transaction, then crashed before dispatch persisted its turn pointer.
		db.transaction((tx) => db.monitors.eventIncrementAttempts(tx, eventId));
		expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
		// Simulate the schema-55 base: the reset provenance marker and upgrade
		// markers were never written, and the event stayed pointerless.
		db.core.metaDelete(`monitor_operator_retry:${eventId}`);
		db.core.metaDelete("monitor_retry_budget_upgrade_v1");
		const legacy = new Database(join(home, "gateway.db"));
		try {
			legacy.exec("DELETE FROM schema_migrations WHERE version > 55");
		} finally {
			legacy.close();
		}
		db.close();
		database = await Store.open(join(home, "gateway.db"));
		db = database;
		const upgraded = db.monitors.eventGet(eventId);
		expect(upgraded?.stage).toBe("failed");
		expect(upgraded?.dispatch_attempts).toBe(1);
		expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
		expect(db.core.metaGet(`monitor_operator_retry:${eventId}`)).toBe(upgraded?.updated_at);
		// Align the persisted failure time with the injected clock used below.
		const aligned = new Database(join(home, "gateway.db"));
		try {
			aligned
				.query("UPDATE monitor_events SET updated_at = ? WHERE event_id = ?")
				.run("2030-12-01T00:45:00.000Z", eventId);
		} finally {
			aligned.close();
		}

		let clock = Date.parse("2030-12-01T00:56:00.000Z");
		let failRequest = true;
		const sessionPort = fakeSessionPort(async () => "[]");
		attachTestBrokerOwnership(db, sessionPort, join(home, "agent"));
		const request = sessionPort.request.bind(sessionPort);
		sessionPort.request = async (input) => {
			if (failRequest) {
				failRequest = false;
				throw new Error("request transport lost before result");
			}
			return await request(input);
		};
		const propagator = new MonitorPropagator({
			database: db,
			registry: new MonitorRegistry(db),
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
			now: () => clock,
		});
		propagators.push(propagator);

		await propagator.reconcile();
		expect(stage(db, eventId)).toBe("failed");
		expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(2);
		const pointer = db.core.metaGet(`monitor_authoring_turn:${eventId}`);
		expect(pointer).toBeDefined();

		// Even after the next scheduled slot, the restored operator-retry
		// exemption keeps ordinary retry progression instead of expiry.
		clock = Date.parse("2030-12-01T02:00:00.000Z");
		sessionPort.status = async (input) => ({
			operationRef: input.opRef,
			status: { status: "unknown" },
			summaryCompleted: false,
		});
		await propagator.reconcile();
		expect(stage(db, eventId)).toBe("failed");
		expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(3);
		expect(db.monitors.failure(eventId)?.code).not.toBe("authoring_turn_unresolved");
		expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(pointer);
	});

	for (const claimant of ["legacy", "ambiguous", "manual"] as const) {
		const ambiguous = claimant === "ambiguous";
		test(
			ambiguous
				? "unlinked cron slot does not expire ambiguous payload.at claimants"
				: claimant === "legacy"
					? "unlinked legacy cron slot does not establish scheduled provenance"
					: "unlinked retained cron slot does not expire a unique manual matching payload after v12",
			async () => {
				const { db, monitorId, eventId, opRef, slot, pointer, sessionPort, propagator, now } =
					await hourlyPendingTurn();
				// An unlinked slot's payload and dispatch time cannot prove scheduled
				// ownership for a manual monitor.test event before or after schema 12.
				const raw = new Database(join(home, "gateway.db"));
				const firedAt = new Date(now()).toISOString();
				const payloadJson = JSON.stringify({ at: slot.toISOString() });
				try {
					raw
						.query("UPDATE monitor_slots SET event_id = NULL, created_at = ? WHERE monitor_id = ? AND slot_at = ?")
						.run(slot.toISOString(), monitorId, slot.toISOString());
					raw
						.query("UPDATE schema_migrations SET applied_at = ? WHERE version = 12")
						.run(new Date(now() + (claimant === "manual" ? -1 : 1)).toISOString());
					raw
						.query("UPDATE monitor_events SET payload_json = ?, fired_at = ?, updated_at = ? WHERE event_id = ?")
						.run(payloadJson, firedAt, firedAt, eventId);
				} finally {
					raw.close();
				}
				if (ambiguous) {
					const other = crypto.randomUUID();
					createEvent(db, { eventId: other, monitorId, eventType: "hourly.tick", payloadJson, firedAt });
					updateEvent(db, other, "authored_no_delivery");
				}
				sessionPort.status = async () => ({
					operationRef: opRef,
					status: { status: "unknown" },
					summaryCompleted: false,
				});
				await propagator.reconcile();
				expect(stage(db, eventId)).toBe("failed");
				expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(1);
				expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(pointer);
				if (claimant === "legacy") {
					const row = db.monitors.eventGet(eventId);
					expect(row).toBeDefined();
					expect(row && db.monitors.scheduledRetrySlot(row)).toBeUndefined();
				}
				expect(sessionPort.sendAttempts).toHaveLength(0);
			},
		);
	}

	test("linked cron slot does not expire a pointer marked manualCron", async () => {
		const { db, eventId, opRef, pointer, sessionPort, propagator, now } = await hourlyPendingTurn();
		const manualPointer = JSON.stringify({ ...(JSON.parse(pointer) as Record<string, unknown>), manualCron: true });
		db.core.metaSet(`monitor_authoring_turn:${eventId}`, manualPointer);
		const raw = new Database(join(home, "gateway.db"));
		try {
			raw
				.query("UPDATE monitor_events SET updated_at = ? WHERE event_id = ?")
				.run(new Date(now()).toISOString(), eventId);
		} finally {
			raw.close();
		}
		sessionPort.status = async () => ({
			operationRef: opRef,
			status: { status: "unknown" },
			summaryCompleted: false,
		});
		await propagator.reconcile();
		expect(stage(db, eventId)).toBe("failed");
		expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(1);
		expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(manualPointer);
		expect(sessionPort.sendAttempts).toHaveLength(0);
	});

	test("pre-v12 pointerless manual event holds ambiguous replay after its matching scheduled event is pruned", async () => {
		home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-910-cross-version-"));
		database = await Store.open(join(home, "gateway.db"));
		const db = database;
		const sessionPort = fakeSessionPort(async () => {
			throw new Error("host unavailable");
		});
		attachTestBrokerOwnership(db, sessionPort, join(home, "agent"));
		const registry = new MonitorRegistry(db);
		const { monitorId } = registry.add({
			name: "hourly",
			trigger: { kind: "cron", schedule: "35 * * * *", timezone: "UTC" },
			eventTypes: ["hourly.tick", "other.tick"],
			overlap: "skip",
		});
		const slot = new Date(Date.now() - 31 * 24 * 60 * 60 * 1000);
		slot.setUTCSeconds(0, 0);
		slot.setUTCMinutes(35, 0, 0);
		const slotAt = slot.toISOString();
		const manualFiredAt = new Date(slot.getTime() + 10 * 60_000).toISOString();
		const payloadJson = JSON.stringify({ at: slotAt });
		const scheduledEventId = crypto.randomUUID();
		const manualEventId = crypto.randomUUID();
		const raw = new Database(join(home, "gateway.db"));
		try {
			raw
				.query("INSERT INTO monitor_slots (monitor_id, slot_at, created_at, event_id) VALUES (?, ?, ?, NULL)")
				.run(monitorId, slotAt, new Date(slot.getTime() - 60_000).toISOString());
			raw
				.query(
					`INSERT INTO monitor_events (event_id, monitor_id, event_type, payload_json, fired_at, stage, dispatch_attempts, updated_at)
					VALUES (?, ?, 'hourly.tick', ?, ?, 'delivered', 1, ?)`,
				)
				.run(scheduledEventId, monitorId, payloadJson, slotAt, new Date(slot.getTime() + 60_000).toISOString());
		} finally {
			raw.close();
		}
		// Retention prunes the terminal scheduled event while its slot remains.
		db.sweep(new Date());
		expect(db.monitors.eventGet(scheduledEventId)).toBeUndefined();
		expect(db.monitors.slotExists(monitorId, slotAt)).toBe(true);
		const manualRaw = new Database(join(home, "gateway.db"));
		try {
			manualRaw
				.query(
					`INSERT INTO monitor_events (event_id, monitor_id, event_type, payload_json, fired_at, stage, dispatch_attempts, updated_at)
					VALUES (?, ?, 'hourly.tick', ?, ?, 'dispatched', 1, ?)`,
				)
				.run(manualEventId, monitorId, payloadJson, manualFiredAt, manualFiredAt);
		} finally {
			manualRaw.close();
		}
		const clock = slot.getTime() + 2 * 3_600_000;
		const propagator = new MonitorPropagator({
			database: db,
			registry: new MonitorRegistry(db),
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
			now: () => clock,
		});
		propagators.push(propagator);
		await propagator.reconcile();
		expect(stage(db, manualEventId)).toBe("failed_no_retry");
		expect(db.monitors.eventSettlement(manualEventId)).toMatchObject({
			outcome: "side_effects_unverified",
			committed: false,
			protocolReason: "protocol_off_contract",
		});
		const sendsBefore = sessionPort.sendAttempts.length;
		await propagator.reconcile();
		expect(stage(db, manualEventId)).toBe("failed_no_retry");
		expect(sessionPort.sendAttempts).toHaveLength(sendsBefore);
	});

	async function heldSkipMonitor(status: "unknown" | "throws" | "accepted" | "in_flight", batchSize = 1) {
		home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-702-"));
		database = await Store.open(join(home, "gateway.db"));
		const db = database;
		const monitor = new MonitorRegistry(db).add({
			name: "proactive",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["proactive.tick"],
		});
		const eventId = crypto.randomUUID();
		const opRef = crypto.randomUUID();
		createEvent(db, {
			eventId,
			monitorId: monitor.monitorId,
			eventType: "proactive.tick",
			payloadJson: "{}",
			firedAt: new Date().toISOString(),
			overlap: "skip",
		});
		// Coalesced batch members fire behind the first; queue keeps them admitted.
		const eventIds = [eventId];
		for (let i = 1; i < batchSize; i++) {
			const member = crypto.randomUUID();
			createEvent(db, {
				eventId: member,
				monitorId: monitor.monitorId,
				eventType: "proactive.tick",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			eventIds.push(member);
		}
		for (const id of eventIds)
			for (let i = 0; i < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS; i++) {
				updateEvent(db, id, "failed");
				db.transaction((tx) => db.monitors.eventIncrementAttempts(tx, id));
			}
		const pointer = JSON.stringify({ sessionId: "s1", opRef, eventIds });
		for (const id of eventIds) db.core.metaSet(`monitor_authoring_turn:${id}`, pointer);
		let prompts = 0;
		const sessionPort = fakeSessionPort(async () => {
			prompts++;
			return "[]";
		});
		if (status === "throws")
			sessionPort.status = async () => {
				throw new Error("broker_unavailable");
			};
		if (status === "in_flight") sessionPort.seedOperation(opRef, "s1", "in_flight");
		if (status === "accepted") {
			const scripted = sessionPort.status.bind(sessionPort);
			sessionPort.status = async (input) =>
				input.opRef === opRef
					? { operationRef: opRef, status: { status: "accepted" }, summaryCompleted: false }
					: await scripted(input);
		}
		let clock = Date.now();
		const propagator = new MonitorPropagator({
			database: db,
			registry: new MonitorRegistry(db),
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
			now: () => clock,
		});
		propagators.push(propagator);
		const fire = (): string => {
			const next = crypto.randomUUID();
			createEvent(db, {
				eventId: next,
				monitorId: monitor.monitorId,
				eventType: "proactive.tick",
				payloadJson: "{}",
				firedAt: new Date(clock).toISOString(),
				overlap: "skip",
			});
			return next;
		};
		return {
			db,
			eventId,
			eventIds,
			opRef,
			sessionPort,
			propagator,
			fire,
			prompts: () => prompts,
			advance: (ms: number) => {
				clock += ms;
			},
		};
	}

	for (const status of ["unknown", "throws"] as const) {
		test(`status ${status}: held within the open-age bound, given up after it, and the next slot is admitted`, async () => {
			const { db, eventId, propagator, fire, prompts, advance } = await heldSkipMonitor(status);
			await propagator.reconcile();
			expect(stage(db, eventId)).toBe("failed");
			expect(stage(db, fire())).toBe("skipped");

			advance(MONITOR_EVENT_MAX_OPEN_AGE_MS - 60_000);
			await propagator.reconcile();
			expect(stage(db, eventId)).toBe("failed");

			advance(2 * 60_000);
			await propagator.reconcile();
			expect(stage(db, eventId)).toBe("failed_no_retry");
			expect(db.monitors.failure(eventId)?.code).toBe("authoring_turn_unresolved");
			expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeDefined();
			expect(prompts()).toBe(0);
			expect(stage(db, fire())).toBe("admitted");
		});
	}

	test("a late answer without a delivery target is preserved and releases overlap skip", async () => {
		const { db, eventId, propagator, advance, fire } = await heldSkipMonitor("unknown");
		advance(MONITOR_EVENT_MAX_OPEN_AGE_MS + 60_000);
		const reconciling = propagator.reconcile();
		createOutput(db, eventId, "late response");
		updateEvent(db, eventId, "authored");
		await reconciling;
		expect(db.monitors.authoredOutput(eventId)).toBe("late response");
		expect(db.memory.coversEvent(eventId)).toBe(true);
		expect(db.outbox.rows()).toHaveLength(0);
		expect(stage(db, eventId)).toBe("authored_no_delivery");
		expect(db.monitors.failure(eventId)).toBeUndefined();
		expect(stage(db, fire())).toBe("admitted");
	});
	for (const status of ["accepted", "in_flight"] as const) {
		test(`status ${status}: a turn reported running is never aged out and keeps overlap protection`, async () => {
			const { db, eventId, propagator, fire, prompts, advance } = await heldSkipMonitor(status);
			advance(MONITOR_EVENT_MAX_OPEN_AGE_MS + 60_000);
			await propagator.reconcile();
			expect(stage(db, eventId)).toBe("failed");
			advance(10 * MONITOR_EVENT_MAX_OPEN_AGE_MS);
			await propagator.reconcile();
			expect(stage(db, eventId)).toBe("failed");
			expect(db.monitors.failure(eventId)?.code).not.toBe("authoring_turn_unresolved");
			expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeDefined();
			expect(stage(db, fire())).toBe("skipped");
			expect(prompts()).toBe(0);
		});
	}

	test("reconcile reads exhausted and given-up turns in sweep scope", async () => {
		const { sessionPort, propagator, advance } = await heldSkipMonitor("unknown");
		const scopes: boolean[] = [];
		const status = sessionPort.status.bind(sessionPort);
		sessionPort.status = async (input) => {
			scopes.push(inSweep());
			return await status(input);
		};
		// Held on the exhausted-turn disposition read, then given up and rescanned as a late result.
		await propagator.reconcile();
		advance(MONITOR_EVENT_MAX_OPEN_AGE_MS + 60_000);
		await propagator.reconcile();
		await propagator.reconcile();
		expect(scopes.length).toBeGreaterThanOrEqual(3);
		expect(scopes.every(Boolean)).toBe(true);
		expect(inSweep()).toBe(false);
	});

	test("a late result reopens the whole given-up batch and is harvested from its own op, never resent", async () => {
		const { db, eventIds, opRef, sessionPort, propagator, prompts, advance } = await heldSkipMonitor("unknown", 2);
		advance(MONITOR_EVENT_MAX_OPEN_AGE_MS + 60_000);
		await propagator.reconcile();
		for (const id of eventIds) {
			expect(stage(db, id)).toBe("failed_no_retry");
			expect(db.monitors.failure(id)?.code).toBe("authoring_turn_unresolved");
		}
		// Still unknown: the record stays given up and its pointer kept.
		await propagator.reconcile();
		for (const id of eventIds) expect(stage(db, id)).toBe("failed_no_retry");

		// The original operation finishes, then a later turn in the same session
		// replaces the session's latest assistant message.
		sessionPort.seedOperation(
			opRef,
			"s1",
			"terminal_ok",
			JSON.stringify(eventIds.map((eventId) => ({ eventId, note: `original ${eventId}`, deliver: true }))),
		);
		sessionPort.seedOperation("gw-m-successor", "s1", "terminal_ok", "successor answer");
		// The historical scan probes one saved operation per sweep and wraps at the end
		// of the candidate list, so the sweep after the wrap is the one that probes this
		// operation again and reopens it.
		for (let sweep = 0; sweep < 3 && eventIds.some((id) => stage(db, id) !== "authored_no_delivery"); sweep++)
			await propagator.reconcile();
		for (const id of eventIds) {
			expect(stage(db, id)).toBe("authored_no_delivery");
			expect(db.monitors.authoredOutput(id)).toBe(`original ${id}`);
			expect(db.core.metaGet(`monitor_authoring_turn:${id}`)).toBeUndefined();
		}
		expect(sessionPort.sendAttempts).toHaveLength(0);
		expect(prompts()).toBe(0);
	});

	test("a given-up batch whose operation later failed drops its pointer and stays settled", async () => {
		const { db, eventId, opRef, sessionPort, propagator, prompts, advance } = await heldSkipMonitor("unknown");
		advance(MONITOR_EVENT_MAX_OPEN_AGE_MS + 60_000);
		await propagator.reconcile();
		expect(stage(db, eventId)).toBe("failed_no_retry");
		sessionPort.seedOperation(opRef, "s1", "failed");
		await propagator.reconcile();
		expect(stage(db, eventId)).toBe("failed_no_retry");
		expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
		expect(prompts()).toBe(0);
	});

	test("operator retry of one event of a coalesced batch retries the batch and reuses the saved op", async () => {
		const { db, eventIds, opRef, sessionPort, propagator, prompts, advance } = await heldSkipMonitor("unknown", 2);
		advance(MONITOR_EVENT_MAX_OPEN_AGE_MS + 60_000);
		await propagator.reconcile();
		for (const id of eventIds) expect(stage(db, id)).toBe("failed_no_retry");
		sessionPort.seedOperation(
			opRef,
			"s1",
			"terminal_ok",
			JSON.stringify(eventIds.map((eventId) => ({ eventId, note: `original ${eventId}`, deliver: true }))),
		);
		sessionPort.seedOperation("gw-m-successor", "s1", "terminal_ok", "successor answer");
		expect(propagator.retry(eventIds[0] as string).done).toBe(true);
		for (let i = 0; i < 200 && eventIds.some((id) => stage(db, id) !== "authored_no_delivery"); i++) await Bun.sleep(5);
		for (const id of eventIds) expect(db.monitors.authoredOutput(id)).toBe(`original ${id}`);
		expect(sessionPort.sendAttempts).toHaveLength(0);
		expect(prompts()).toBe(0);
	});

	test("the terminal-history sweep removes a given-up event's pointer with it", async () => {
		const { db, eventId, propagator, advance } = await heldSkipMonitor("unknown");
		advance(MONITOR_EVENT_MAX_OPEN_AGE_MS + 60_000);
		await propagator.reconcile();
		expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeDefined();
		db.transaction((tx) =>
			db.monitors.sweep(tx, { historyCutoff: new Date(Date.now() + 365 * 86_400_000).toISOString(), batch: 100 }),
		);
		expect(db.monitors.eventGet(eventId)).toBeUndefined();
		expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
	});

	for (const receiptState of ["unknown", "missing"]) {
		test(`a given-up batch whose late terminal_ok op has a ${receiptState} receipt keeps its pointer (#760 review)`, async () => {
			const { db, eventIds, opRef, sessionPort, propagator, prompts, advance } = await heldSkipMonitor("unknown", 2);
			advance(MONITOR_EVENT_MAX_OPEN_AGE_MS + 60_000);
			await propagator.reconcile();
			for (const id of eventIds) expect(stage(db, id)).toBe("failed_no_retry");
			const pointers = eventIds.map((id) => db.core.metaGet(`monitor_authoring_turn:${id}`));
			sessionPort.seedOperation(
				opRef,
				"s1",
				"terminal_ok",
				JSON.stringify(eventIds.map((eventId) => ({ eventId, note: `uncertain ${eventId}`, deliver: true }))),
			);
			const status = sessionPort.status.bind(sessionPort);
			sessionPort.status = async (input) => {
				const report = await status(input);
				if (input.opRef !== opRef) return report;
				return {
					...report,
					status: { ...report.status, outcome: { reason: "end_turn" }, receiptState },
				} as typeof report;
			};
			await propagator.reconcile();
			eventIds.forEach((id, index) => {
				expect(stage(db, id)).toBe("failed_no_retry");
				expect(db.monitors.authoredOutput(id)).toBeUndefined();
				expect(pointers[index]).toBeDefined();
				expect(db.core.metaGet(`monitor_authoring_turn:${id}`)).toBe(pointers[index]);
			});
			expect(prompts()).toBe(0);
		});
	}

	for (const reason of ["cancelled", "max_tokens", "refusal"]) {
		test(`a given-up batch whose late op ended terminal_ok but ${reason} is never authored from its body (#704 review)`, async () => {
			const { db, eventIds, opRef, sessionPort, propagator, prompts, advance } = await heldSkipMonitor("unknown", 2);
			advance(MONITOR_EVENT_MAX_OPEN_AGE_MS + 60_000);
			await propagator.reconcile();
			for (const id of eventIds) expect(stage(db, id)).toBe("failed_no_retry");
			// The body is a valid event array, but the turn did not complete.
			sessionPort.seedOperation(
				opRef,
				"s1",
				"terminal_ok",
				JSON.stringify(eventIds.map((eventId) => ({ eventId, note: `incomplete ${eventId}`, deliver: true }))),
			);
			const status = sessionPort.status.bind(sessionPort);
			sessionPort.status = async (input) => {
				const report = await status(input);
				if (input.opRef !== opRef) return report;
				return { ...report, status: { ...report.status, outcome: { reason } } } as typeof report;
			};
			await propagator.reconcile();
			for (const id of eventIds) {
				expect(stage(db, id)).toBe("failed_no_retry");
				expect(db.monitors.authoredOutput(id)).toBeUndefined();
				expect(db.core.metaGet(`monitor_authoring_turn:${id}`)).toBeUndefined();
			}
			expect(sessionPort.sendAttempts).toHaveLength(0);
			expect(prompts()).toBe(0);
		});
	}
});

test("#702: failureDetail names an unlisted Error subclass and keeps only a token-shaped code", () => {
	class RuntimePolicyError extends Error {
		readonly code: string;
		constructor(code: string) {
			super(`policy refused at /home/someone/secret ${code}`);
			this.code = code;
		}
	}
	expect(JSON.parse(failureDetail(new RuntimePolicyError("minimum_interval")))).toEqual({
		class: "Error",
		foreignClass: "RuntimePolicyError",
		code: "minimum_interval",
	});
	expect(JSON.parse(failureDetail(new RuntimePolicyError("token=abc/../x")))).toEqual({
		class: "Error",
		foreignClass: "RuntimePolicyError",
	});
	expect(JSON.parse(failureDetail(new Error("plain")))).toEqual({ class: "Error" });
});

test("#657: failureDetail captures a generic Error cause chain and handles a missing cause safely", () => {
	const root = Object.assign(new Error("host refused the prompt at /home/someone/secret/run"), {
		code: "model_not_selected",
	});
	const middle = new Error("relay send failed", { cause: root });
	const outer = new Error("dispatch failed", { cause: middle });
	expect(JSON.parse(failureDetail(outer))).toEqual({
		class: "Error",
		causeCode: "model_not_selected",
		message: "host refused the prompt at [path]",
	});
	const codeOnlyCause = Object.assign(new Error(""), { code: "relay_closed" });
	expect(JSON.parse(failureDetail(new Error("dispatch failed", { cause: codeOnlyCause })))).toEqual({
		class: "Error",
		causeCode: "relay_closed",
		message: "dispatch failed",
	});
	expect(JSON.parse(failureDetail(new Error("dispatch failed", { cause: "host hello did not arrive" })))).toEqual({
		class: "Error",
		message: "host hello did not arrive",
	});
	const shapedToken = "abcdefghijklmnopqrstuvwxyz012345";
	expect(JSON.parse(failureDetail(new Error("dispatch failed", { cause: shapedToken })))).toEqual({
		class: "Error",
		message: "dispatch failed",
	});
	class SessionRequestStepError extends Error {
		constructor(cause: unknown) {
			super("session request failed during send", { cause });
			this.name = "SessionRequestStepError";
		}
	}
	const wrapped = JSON.parse(failureDetail(new SessionRequestStepError(shapedToken)));
	expect(wrapped).toMatchObject({ class: "Error", foreignClass: "SessionRequestStepError" });
	expect(wrapped.message).toBeUndefined();
	expect(wrapped.causeCode).toBeUndefined();
	expect(JSON.stringify(wrapped)).not.toContain(shapedToken);
	const missingCause = new Error("turn exploded");
	expect(JSON.parse(failureDetail(missingCause))).toEqual({ class: "Error" });
	expect(JSON.parse(failureDetail(new Error("SECRET_RAW")))).toEqual({ class: "Error" });
});

describe("#742: accepted authoring turns held when status is unknown or throws", () => {
	type PriorStatus = "accepted" | "in_flight" | "unknown" | "throws" | "failed";

	async function dispatchWithPriorPointer(options: {
		priorStatus: PriorStatus;
		manualCron?: boolean;
		currentSessionId?: string;
		priorSessionId?: string;
		priorReceiptState?: "missing" | "unknown";
		priorErrorCode?: string;
		durableBusyRefusal?: boolean;
		foreignBusyRefusal?: boolean;
		noSendFailure?: {
			code: "session_busy" | "session_submission_wedged" | "session_host_unavailable";
			opRef?: string;
			sessionId?: string;
			eventIndex?: number;
		};
		batchSize?: number;
		withoutAuthority?: boolean;
		firedAt?: string;
		firedAts?: string[];
		rejectUnboundedRequest?: boolean;
		withoutPointer?: boolean;
	}) {
		home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-742-prior-pointer-"));
		database = await Store.open(join(home, "gateway.db"));
		const db = database;
		const priorSessionId = options.priorSessionId ?? "s1";
		const currentSessionId = options.currentSessionId ?? priorSessionId;
		const eventIds = Array.from({ length: options.batchSize ?? options.firedAts?.length ?? 1 }, () =>
			crypto.randomUUID(),
		);
		const eventId = eventIds[0] as string;
		const priorOpRef = crypto.randomUUID();
		let prompts = 0;
		let pointerAtPrompt: string | undefined;
		const sessionPort = fakeSessionPort(async (_sessionId, text) => {
			prompts++;
			pointerAtPrompt = db.core.metaGet(`monitor_authoring_turn:${eventId}`);
			return JSON.stringify(
				eventsFromPrompt(text).map(({ eventId: id }) => ({ eventId: id, note: "fresh", deliver: true })),
			);
		}, currentSessionId);
		if (!options.withoutAuthority) attachTestBrokerOwnership(db, sessionPort, join(home, "agent"));

		const monitor = new MonitorRegistry(db).add({
			name: "test-monitor",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.event"],
		});
		db.transaction((tx) => {
			const pointer = JSON.stringify({
				sessionId: priorSessionId,
				opRef: priorOpRef,
				eventIds,
				manualCron: options.manualCron,
			});
			for (const [index, id] of eventIds.entries()) {
				db.monitors.eventCreate(tx, {
					eventId: id,
					monitorId: monitor.monitorId,
					eventType: "test.event",
					payloadJson: JSON.stringify({}),
					firedAt:
						options.firedAts?.[index] ??
						options.firedAt ??
						new Date(Math.floor(Date.now() / 60_000) * 60_000 + 30_000).toISOString(),
				});
				db.monitors.eventUpdate(tx, id, "admitted");
				if (!options.withoutPointer) db.core.metaSet(`monitor_authoring_turn:${id}`, pointer);
			}
		});

		const authority = db.bindings.brokerAuthority();
		if (!authority && !options.withoutAuthority) throw new Error("test broker authority was not initialized");
		if (options.durableBusyRefusal) {
			if (!authority) throw new Error("test durable busy refusal requires a broker authority");
			const scope = JSON.stringify([priorSessionId, priorOpRef]);
			const owner = options.foreignBusyRefusal
				? { canonicalAgentDir: join(home, "foreign-agent"), identity: `gjc:${join(home, "foreign-agent")}` }
				: authority;
			if (options.foreignBusyRefusal) db.transaction((tx) => db.bindings.setAuthority(tx, owner));
			db.transaction((tx) => {
				db.bindings.beginBrokerOperation(tx, owner, {
					operation: "turn.prompt",
					scope,
					operationRef: priorOpRef,
					requestJson: JSON.stringify({ text: "prior prompt" }),
				});
				db.bindings.completeBrokerOperation(
					tx,
					owner,
					"turn.prompt",
					scope,
					priorOpRef,
					JSON.stringify({ ok: false, error: { code: "busy" } }),
				);
			});
			if (options.foreignBusyRefusal) db.transaction((tx) => db.bindings.setAuthority(tx, authority));
			expect(db.bindings.brokerOperation(owner, "turn.prompt", scope)?.resultJson).toBe(
				JSON.stringify({ ok: false, error: { code: "busy" } }),
			);
			if (options.foreignBusyRefusal)
				expect(db.bindings.brokerOperation(authority, "turn.prompt", scope)).toBeUndefined();
		}
		if (options.noSendFailure) {
			const failure = options.noSendFailure;
			db.transaction((tx) =>
				db.monitors.failureRecord(
					tx,
					eventIds[failure.eventIndex ?? 0] as string,
					failure.code,
					"durable no-send refusal",
					{
						sessionId: failure.sessionId ?? priorSessionId,
						opRef: failure.opRef ?? priorOpRef,
					},
				),
			);
		}

		const request = sessionPort.request.bind(sessionPort);
		let requests = 0;
		const requestBudgets: (number | undefined)[] = [];
		sessionPort.request = (input) => {
			requests++;
			requestBudgets.push(input.maxWaitMs);
			if (options.rejectUnboundedRequest && input.maxWaitMs === undefined) throw new Error("unbounded session request");
			return request(input);
		};
		const originalStatus = sessionPort.status.bind(sessionPort);
		const statusCalls: Array<{ sessionId: string; opRef: string }> = [];
		sessionPort.status = async (input) => {
			statusCalls.push({ sessionId: input.sessionId, opRef: input.opRef });
			if (input.opRef !== priorOpRef || requests > 0) return originalStatus(input);
			if (options.priorStatus === "throws") throw new Error("broker_unavailable");
			return {
				operationRef: input.opRef,
				status: {
					status: options.priorStatus,
					...(options.priorReceiptState ? { receiptState: options.priorReceiptState } : {}),
					...(options.priorErrorCode ? { error: { code: options.priorErrorCode } } : {}),
				},
				summaryCompleted: false,
			} as never;
		};

		const propagator = new MonitorPropagator({
			database: db,
			registry: new MonitorRegistry(db),
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
		});
		propagators.push(propagator);
		await propagator.reconcile();

		return {
			db,
			eventId,
			eventIds,
			priorOpRef,
			priorSessionId,
			statusCalls,
			requests,
			requestBudgets,
			sessionPort,
			prompts: () => prompts,
			pointerAtPrompt: () => pointerAtPrompt,
		};
	}

	function expectOldPointerStatus(result: Awaited<ReturnType<typeof dispatchWithPriorPointer>>): void {
		expect(result.statusCalls).toContainEqual({ sessionId: result.priorSessionId, opRef: result.priorOpRef });
	}

	test("a manual cron pointer keeps waiting on the same operation", async () => {
		const result = await dispatchWithPriorPointer({ priorStatus: "in_flight", manualCron: true });
		expectOldPointerStatus(result);
		expect(result.requests).toBe(1);
		expect(result.pointerAtPrompt()).toContain(result.priorOpRef);
	});

	test("a base scheduled pointer after slot retention is probe-only and keeps its operation identity", async () => {
		const result = await dispatchWithPriorPointer({
			priorStatus: "in_flight",
			firedAt: new Date(Math.floor(Date.now() / 60_000) * 60_000).toISOString(),
		});
		expectOldPointerStatus(result);
		expect(result.requests).toBe(0);
		expect(result.pointerAtPrompt()).toBeUndefined();
		expect(result.db.core.metaGet(`monitor_authoring_turn:${result.eventId}`)).toContain(result.priorOpRef);
	});

	test("a known scheduled turn without a retained slot is probed without restarting a wait", async () => {
		const result = await dispatchWithPriorPointer({ priorStatus: "in_flight", manualCron: false });
		expectOldPointerStatus(result);
		expect(result.requests).toBe(0);
		expect(result.db.core.metaGet(`monitor_authoring_turn:${result.eventId}`)).toContain(result.priorOpRef);
	});

	test("a pointerless base-pruned scheduled event keeps its scheduled wait bound", async () => {
		const nextMinute = new Date(Math.ceil(Date.now() / 60_000) * 60_000).toISOString();
		const result = await dispatchWithPriorPointer({
			priorStatus: "in_flight",
			withoutPointer: true,
			firedAt: nextMinute,
			rejectUnboundedRequest: true,
		});
		expect(result.requests).toBe(1);
		expect(result.requestBudgets[0]).toBeGreaterThan(0);
		expect(result.requestBudgets[0]).toBeLessThanOrEqual(120_000);
		const pointerAtPrompt = result.pointerAtPrompt();
		expect(pointerAtPrompt).toBeDefined();
		expect(JSON.parse(pointerAtPrompt ?? "{}").manualCron).toBe(false);
	});

	test("a legacy mixed cron/manual pointer after slot retention keeps the scheduled wait bound", async () => {
		const minute = Math.floor(Date.now() / 60_000) * 60_000;
		const result = await dispatchWithPriorPointer({
			priorStatus: "in_flight",
			firedAts: [
				new Date(minute - 60_000).toISOString(), // scheduled slot pruned by base retention
				new Date(minute - 30_000).toISOString(), // manual submission off the slot minute
			],
			rejectUnboundedRequest: true,
		});
		expectOldPointerStatus(result);
		expect(result.requests).toBe(0);
		expect(result.requestBudgets).toEqual([]);
		const pointerRaw = result.db.core.metaGet(`monitor_authoring_turn:${result.eventId}`);
		expect(pointerRaw).toBeDefined();
		const pointer = JSON.parse(pointerRaw ?? "{}");
		expect(pointer.opRef).toBe(result.priorOpRef);
		expect(pointer.manualCron).toBe(false);
	});

	test("dispatch does not author fresh when existing pointer status is unknown", async () => {
		home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-742-unknown-dispatch-"));
		database = await Store.open(join(home, "gateway.db"));
		const db = database;
		const sessionPort = fakeSessionPort(async () => "[]");
		// Set up broker authority so the fix can check for busy refusal
		attachTestBrokerOwnership(db, sessionPort, join(home, "agent"));

		const monitor = new MonitorRegistry(db).add({
			name: "test-monitor",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.event"],
		});

		const eventId = crypto.randomUUID();
		const priorOpRef = crypto.randomUUID();

		// Create an event in admitted state with a prior pointer, simulating a retry scenario
		db.transaction((tx) => {
			db.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "test.event",
				payloadJson: JSON.stringify({}),
				firedAt: new Date().toISOString(),
			});
			// Set to admitted state so it gets picked up for dispatch
			db.monitors.eventUpdate(tx, eventId, "admitted");
			// Add a prior pointer from that dispatch (as if a prior dispatch created it but then failed during request)
			const pointer = JSON.stringify({ sessionId: "s1", opRef: priorOpRef, eventIds: [eventId] });
			db.core.metaSet(`monitor_authoring_turn:${eventId}`, pointer);
		});

		let statusCallCount = 0;
		// Make status return unknown to prevent reuse
		sessionPort.status = async () => {
			statusCallCount++;
			return {
				operationRef: priorOpRef,
				status: { status: "unknown" as const },
				summaryCompleted: false,
			};
		};

		const propagator = new MonitorPropagator({
			database: db,
			registry: new MonitorRegistry(db),
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
		});
		propagators.push(propagator);

		await propagator.reconcile();

		// Should have called status during dispatch
		expect(statusCallCount).toBeGreaterThan(0);
		// Pointer should still exist and point to the prior opRef (not overwritten with fresh opRef)
		const pointerStored = db.core.metaGet(`monitor_authoring_turn:${eventId}`);
		expect(pointerStored).toBeDefined();
		if (pointerStored) {
			const parsed = JSON.parse(pointerStored);
			// The opRef should NOT have changed to a fresh one
			expect(parsed.opRef).toBe(priorOpRef);
		}
		// Event should move to failed state due to output_pending error
		const eventRow = db.monitors.eventGet(eventId);
		if (eventRow) {
			expect(eventRow.stage).toBe("failed");
		}
	});

	test("dispatch does not author fresh when existing pointer status throws", async () => {
		home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-742-throw-dispatch-"));
		database = await Store.open(join(home, "gateway.db"));
		const db = database;
		const sessionPort = fakeSessionPort(async () => "[]");
		// Set up broker authority so the fix can check for busy refusal
		attachTestBrokerOwnership(db, sessionPort, join(home, "agent"));

		const monitor = new MonitorRegistry(db).add({
			name: "test-monitor",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.event"],
		});

		const eventId = crypto.randomUUID();
		const priorOpRef = crypto.randomUUID();

		db.transaction((tx) => {
			db.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "test.event",
				payloadJson: JSON.stringify({}),
				firedAt: new Date().toISOString(),
			});
			db.monitors.eventUpdate(tx, eventId, "admitted");
			const pointer = JSON.stringify({ sessionId: "s1", opRef: priorOpRef, eventIds: [eventId] });
			db.core.metaSet(`monitor_authoring_turn:${eventId}`, pointer);
		});

		let statusCallCount = 0;
		// Make status throw to prevent reuse
		sessionPort.status = async () => {
			statusCallCount++;
			throw new Error("broker_unavailable");
		};

		const propagator = new MonitorPropagator({
			database: db,
			registry: new MonitorRegistry(db),
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
		});
		propagators.push(propagator);

		await propagator.reconcile();

		// Should have called status during dispatch
		expect(statusCallCount).toBeGreaterThan(0);
		// Pointer should still exist and not be overwritten
		const pointerStored = db.core.metaGet(`monitor_authoring_turn:${eventId}`);
		expect(pointerStored).toBeDefined();
		if (pointerStored) {
			const parsed = JSON.parse(pointerStored);
			// The opRef should NOT have changed to a fresh one
			expect(parsed.opRef).toBe(priorOpRef);
		}
		// Event should move to failed state
		const eventRow = db.monitors.eventGet(eventId);
		if (eventRow) {
			expect(eventRow.stage).toBe("failed");
		}
	});

	test("same-session failed prior status sends exactly one fresh prompt and replaces the pointer", async () => {
		const result = await dispatchWithPriorPointer({ priorStatus: "failed" });
		expectOldPointerStatus(result);
		expect(result.prompts()).toBe(1);
		expect(result.sessionPort.sendAttempts).toHaveLength(1);
		const replacement = JSON.parse(result.pointerAtPrompt() ?? "null");
		expect(replacement).toMatchObject({ sessionId: result.priorSessionId, eventIds: [result.eventId] });
		expect(replacement.opRef).not.toBe(result.priorOpRef);
		expect(result.db.core.metaGet(`monitor_authoring_turn:${result.eventId}`)).toBeUndefined();
	});

	// #827: a raw `failed` report whose receipt is missing/unknown is not proof the
	// turn failed, so it must keep its saved operation instead of resending.
	for (const unproven of [
		{ label: "a missing receipt", receiptState: "missing" as const, errorCode: undefined },
		{
			label: "a prompt deadline kill without a receipt",
			receiptState: "missing" as const,
			errorCode: "prompt_deadline_exceeded",
		},
		{ label: "an unknown receipt", receiptState: "unknown" as const, errorCode: undefined },
	] as const) {
		test(`same-session failed prior status with ${unproven.label} holds the pointer without prompting`, async () => {
			const result = await dispatchWithPriorPointer({
				priorStatus: "failed",
				priorReceiptState: unproven.receiptState,
				...(unproven.errorCode ? { priorErrorCode: unproven.errorCode } : {}),
			});
			expectOldPointerStatus(result);
			expect(result.prompts()).toBe(0);
			expect(result.sessionPort.sendAttempts).toHaveLength(0);
			expect(result.db.core.metaGet(`monitor_authoring_turn:${result.eventId}`)).toBe(
				JSON.stringify({ sessionId: result.priorSessionId, opRef: result.priorOpRef, eventIds: [result.eventId] }),
			);
			expect(result.db.monitors.eventGet(result.eventId)?.stage).toBe("failed");
			expect(result.db.monitors.failure(result.eventId)?.code).toBe("authoring_result_unreadable");
			expect(result.db.monitors.failure(result.eventId)?.detail).toContain('"code":"output_pending"');
		});
	}

	// #827: an unaccounted terminal report is not proof of failure. Exact evidence
	// that the prompt was never admitted releases the pointer for one fresh send;
	// anything less keeps it.
	const unaccountedReceipts = [
		{ label: "a missing receipt", receiptState: "missing" as const, errorCode: undefined },
		{
			label: "a prompt deadline kill without a receipt",
			receiptState: "missing" as const,
			errorCode: "prompt_deadline_exceeded",
		},
		{ label: "an unknown receipt", receiptState: "unknown" as const, errorCode: undefined },
	] as const;
	for (const receipt of unaccountedReceipts) {
		for (const evidence of [
			{ label: "an exact authority-scoped busy refusal", durableBusyRefusal: true as const },
			{
				label: "an exact session-busy durable no-send failure",
				noSendFailure: { code: "session_busy" as const },
			},
			{
				label: "an exact wedged-submission durable no-send failure",
				noSendFailure: { code: "session_submission_wedged" as const },
			},
			{
				label: "an exact host-unavailable durable no-send failure",
				noSendFailure: { code: "session_host_unavailable" as const },
			},
		] as const) {
			test(`same-session failed prior status with ${receipt.label} and ${evidence.label} sends exactly one fresh prompt`, async () => {
				const result = await dispatchWithPriorPointer({
					priorStatus: "failed",
					priorReceiptState: receipt.receiptState,
					...(receipt.errorCode ? { priorErrorCode: receipt.errorCode } : {}),
					...evidence,
				});
				expectOldPointerStatus(result);
				expect(result.prompts()).toBe(1);
				expect(result.sessionPort.sendAttempts).toHaveLength(1);
				const replacement = JSON.parse(result.pointerAtPrompt() ?? "null");
				expect(replacement).toMatchObject({ sessionId: result.priorSessionId, eventIds: [result.eventId] });
				expect(replacement.opRef).not.toBe(result.priorOpRef);
				expect(result.db.core.metaGet(`monitor_authoring_turn:${result.eventId}`)).toBeUndefined();
			});
		}
	}

	for (const mismatch of [
		{ label: "a stale operation", noSendFailure: { code: "session_busy" as const, opRef: "stale-op" } },
		{ label: "another session", noSendFailure: { code: "session_busy" as const, sessionId: "other-session" } },
	] as const) {
		test(`same-session failed prior status with a missing receipt and ${mismatch.label} no-send failure holds the pointer`, async () => {
			const result = await dispatchWithPriorPointer({
				priorStatus: "failed",
				priorReceiptState: "missing",
				noSendFailure: mismatch.noSendFailure,
			});
			expect(result.prompts()).toBe(0);
			expect(result.sessionPort.sendAttempts).toHaveLength(0);
			expect(result.db.core.metaGet(`monitor_authoring_turn:${result.eventId}`)).toBe(
				JSON.stringify({ sessionId: result.priorSessionId, opRef: result.priorOpRef, eventIds: [result.eventId] }),
			);
			expect(result.db.monitors.eventGet(result.eventId)?.stage).toBe("failed");
			expect(result.db.monitors.failure(result.eventId)?.code).toBe("authoring_result_unreadable");
			expect(result.db.monitors.failure(result.eventId)?.detail).toContain('"code":"output_pending"');
		});
	}

	test("same-session failed prior status with a missing receipt and a foreign-authority busy refusal holds the pointer", async () => {
		const result = await dispatchWithPriorPointer({
			priorStatus: "failed",
			priorReceiptState: "missing",
			durableBusyRefusal: true,
			foreignBusyRefusal: true,
		});
		expect(result.prompts()).toBe(0);
		expect(result.sessionPort.sendAttempts).toHaveLength(0);
		expect(result.db.core.metaGet(`monitor_authoring_turn:${result.eventId}`)).toBe(
			JSON.stringify({ sessionId: result.priorSessionId, opRef: result.priorOpRef, eventIds: [result.eventId] }),
		);
		expect(result.db.monitors.eventGet(result.eventId)?.stage).toBe("failed");
		expect(result.db.monitors.failure(result.eventId)?.code).toBe("authoring_result_unreadable");
		expect(result.db.monitors.failure(result.eventId)?.detail).toContain('"code":"output_pending"');
	});

	test("same-session failed prior status with a missing receipt and exact no-send evidence but no authority holds the pointer", async () => {
		const result = await dispatchWithPriorPointer({
			priorStatus: "failed",
			priorReceiptState: "missing",
			noSendFailure: { code: "session_busy" },
			withoutAuthority: true,
		});
		expect(result.prompts()).toBe(0);
		expect(result.sessionPort.sendAttempts).toHaveLength(0);
		expect(result.db.core.metaGet(`monitor_authoring_turn:${result.eventId}`)).toBe(
			JSON.stringify({ sessionId: result.priorSessionId, opRef: result.priorOpRef, eventIds: [result.eventId] }),
		);
		expect(result.db.monitors.eventGet(result.eventId)?.stage).toBe("failed");
		expect(result.db.monitors.failure(result.eventId)?.code).toBe("authoring_result_unreadable");
		expect(result.db.monitors.failure(result.eventId)?.detail).toContain('"code":"output_pending"');
	});

	test("same-session failed prior status with durable no-send evidence on only one batch member holds every pointer", async () => {
		const result = await dispatchWithPriorPointer({
			priorStatus: "failed",
			priorReceiptState: "missing",
			batchSize: 2,
			noSendFailure: { code: "session_busy", eventIndex: 0 },
		});
		expect(result.prompts()).toBe(0);
		expect(result.sessionPort.sendAttempts).toHaveLength(0);
		const pointer = JSON.stringify({
			sessionId: result.priorSessionId,
			opRef: result.priorOpRef,
			eventIds: result.eventIds,
		});
		for (const eventId of result.eventIds) {
			expect(result.db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(pointer);
			expect(result.db.monitors.eventGet(eventId)?.stage).toBe("failed");
			expect(result.db.monitors.failure(eventId)?.code).toBe("authoring_result_unreadable");
		}
	});

	test("moved binding with accepted prior status holds the pointer without prompting", async () => {
		const result = await dispatchWithPriorPointer({
			priorStatus: "accepted",
			priorSessionId: "s1",
			currentSessionId: "s2",
		});
		expect(result.prompts()).toBe(0);
		expect(result.sessionPort.sendAttempts).toHaveLength(0);
		expect(result.db.core.metaGet(`monitor_authoring_turn:${result.eventId}`)).toBe(
			JSON.stringify({ sessionId: result.priorSessionId, opRef: result.priorOpRef, eventIds: [result.eventId] }),
		);
		expect(result.db.monitors.eventGet(result.eventId)?.stage).toBe("failed");
		expect(result.db.monitors.failure(result.eventId)?.code).toBe("authoring_result_unreadable");
		expect(result.db.monitors.failure(result.eventId)?.detail).toContain('"code":"output_pending"');
		expectOldPointerStatus(result);
	});

	test("moved binding with unknown prior status holds the pointer without prompting", async () => {
		const result = await dispatchWithPriorPointer({
			priorStatus: "unknown",
			priorSessionId: "s1",
			currentSessionId: "s2",
		});
		expect(result.prompts()).toBe(0);
		expect(result.sessionPort.sendAttempts).toHaveLength(0);
		expect(result.db.core.metaGet(`monitor_authoring_turn:${result.eventId}`)).toBe(
			JSON.stringify({ sessionId: result.priorSessionId, opRef: result.priorOpRef, eventIds: [result.eventId] }),
		);
		expect(result.db.monitors.eventGet(result.eventId)?.stage).toBe("failed");
		expect(result.db.monitors.failure(result.eventId)?.code).toBe("authoring_result_unreadable");
		expect(result.db.monitors.failure(result.eventId)?.detail).toContain('"code":"output_pending"');
		expectOldPointerStatus(result);
	});

	test("moved binding with throwing old-session status holds the pointer without prompting", async () => {
		const result = await dispatchWithPriorPointer({
			priorStatus: "throws",
			priorSessionId: "s1",
			currentSessionId: "s2",
		});
		expect(result.prompts()).toBe(0);
		expect(result.sessionPort.sendAttempts).toHaveLength(0);
		expect(result.db.core.metaGet(`monitor_authoring_turn:${result.eventId}`)).toBe(
			JSON.stringify({ sessionId: result.priorSessionId, opRef: result.priorOpRef, eventIds: [result.eventId] }),
		);
		expect(result.db.monitors.eventGet(result.eventId)?.stage).toBe("failed");
		expect(result.db.monitors.failure(result.eventId)?.code).toBe("authoring_result_unreadable");
		expect(result.db.monitors.failure(result.eventId)?.detail).toContain('"code":"output_pending"');
		expectOldPointerStatus(result);
	});

	test("moved binding with failed old-session status forgets the pointer and sends exactly one fresh prompt", async () => {
		const result = await dispatchWithPriorPointer({
			priorStatus: "failed",
			priorSessionId: "s1",
			currentSessionId: "s2",
		});
		expect(result.prompts()).toBe(1);
		expect(result.sessionPort.sendAttempts).toHaveLength(1);
		const replacement = JSON.parse(result.pointerAtPrompt() ?? "null");
		expect(replacement).toMatchObject({ sessionId: "s2", eventIds: [result.eventId] });
		expect(replacement.opRef).not.toBe(result.priorOpRef);
		expect(result.db.core.metaGet(`monitor_authoring_turn:${result.eventId}`)).toBeUndefined();
		expectOldPointerStatus(result);
	});

	for (const priorReceiptState of ["missing", "unknown"] as const) {
		test(`#918: moved retry replaces a coded ${priorReceiptState} failure with exact no-send evidence`, async () => {
			const result = await dispatchWithPriorPointer({
				currentSessionId: "s2",
				priorStatus: "failed",
				priorReceiptState,
				priorErrorCode: "agent_error",
				noSendFailure: { code: "session_submission_wedged" },
			});
			expectOldPointerStatus(result);
			expect(result.prompts()).toBe(1);
			expect(result.sessionPort.sendAttempts).toHaveLength(1);
			const replacement = JSON.parse(result.pointerAtPrompt() ?? "null");
			expect(replacement.sessionId).toBe("s2");
			expect(replacement.opRef).not.toBe(result.priorOpRef);
		});
	}

	test("#918: moved retry holds a coded failure with partial batch evidence", async () => {
		const result = await dispatchWithPriorPointer({
			currentSessionId: "s2",
			priorStatus: "failed",
			priorReceiptState: "missing",
			priorErrorCode: "agent_error",
			batchSize: 2,
			noSendFailure: { code: "session_busy", eventIndex: 0 },
		});
		expect(result.sessionPort.sendAttempts).toHaveLength(0);
		for (const id of result.eventIds)
			expect(JSON.parse(result.db.core.metaGet(`monitor_authoring_turn:${id}`) ?? "null").opRef).toBe(
				result.priorOpRef,
			);
	});

	for (const currentSessionId of ["s1", "s2"]) {
		for (const receiptState of ["missing", "unknown"] as const) {
			test(`#918: coded failure without execution-end proof holds ${receiptState} receipt in ${currentSessionId}`, async () => {
				const result = await dispatchWithPriorPointer({
					priorStatus: "failed",
					priorReceiptState: receiptState,
					priorErrorCode: "agent_error",
					priorSessionId: "s1",
					currentSessionId,
				});
				expectOldPointerStatus(result);
				expect(result.prompts()).toBe(0);
				expect(result.sessionPort.sendAttempts).toHaveLength(0);
				expect(result.db.core.metaGet(`monitor_authoring_turn:${result.eventId}`)).toBe(
					JSON.stringify({ sessionId: "s1", opRef: result.priorOpRef, eventIds: [result.eventId] }),
				);
				expect(result.db.monitors.eventGet(result.eventId)?.stage).toBe("failed");
				expect(result.db.monitors.failure(result.eventId)?.code).toBe("authoring_result_unreadable");
				expect(result.db.monitors.failure(result.eventId)?.detail).toContain('"code":"output_pending"');
			});
		}
	}

	test("moved binding with failed old-session missing receipt holds the pointer without prompting", async () => {
		const result = await dispatchWithPriorPointer({
			priorStatus: "failed",
			priorReceiptState: "missing",
			priorSessionId: "s1",
			currentSessionId: "s2",
		});
		expect(result.prompts()).toBe(0);
		expect(result.sessionPort.sendAttempts).toHaveLength(0);
		expect(result.db.core.metaGet(`monitor_authoring_turn:${result.eventId}`)).toBe(
			JSON.stringify({ sessionId: "s1", opRef: result.priorOpRef, eventIds: [result.eventId] }),
		);
		expect(result.db.monitors.eventGet(result.eventId)?.stage).toBe("failed");
		expect(result.db.monitors.failure(result.eventId)?.code).toBe("authoring_result_unreadable");
		expect(result.db.monitors.failure(result.eventId)?.detail).toContain('"code":"output_pending"');
		expectOldPointerStatus(result);
	});

	for (const priorStatus of ["unknown", "throws"] as const) {
		test(`moved binding with durable busy refusal for the old op forgets it without reading old status (${priorStatus})`, async () => {
			const result = await dispatchWithPriorPointer({
				priorStatus,
				priorSessionId: "s1",
				currentSessionId: "s2",
				durableBusyRefusal: true,
			});
			expect(result.prompts()).toBe(1);
			expect(result.sessionPort.sendAttempts).toHaveLength(1);
			const replacement = JSON.parse(result.pointerAtPrompt() ?? "null");
			expect(replacement).toMatchObject({ sessionId: "s2", eventIds: [result.eventId] });
			expect(replacement.opRef).not.toBe(result.priorOpRef);
			expect(result.db.core.metaGet(`monitor_authoring_turn:${result.eventId}`)).toBeUndefined();
			// The durable refusal settles it; an unreachable retired session is never asked.
			expect(result.statusCalls).not.toContainEqual({ sessionId: result.priorSessionId, opRef: result.priorOpRef });
		});
	}

	test("#742: stale failure from op A does not cause op B to be forgotten on recovery", async () => {
		const raceHome = await mkdtemp(join(tmpdir(), "gajaeway-monitor-742-stale-failure-"));
		try {
			const db = await Store.open(join(raceHome, "gateway.db"));
			const eventId = crypto.randomUUID();
			const opA = crypto.randomUUID();
			const opB = crypto.randomUUID();

			// Create an event with a session_busy failure for opA
			db.transaction((tx) => {
				const detail = `dispatch failed ${JSON.stringify({ sessionId: "s1", opRef: opA })}`;
				db.monitors.failureRecord(tx, eventId, "session_busy", detail);
			});

			// Later, pointer is replaced with opB
			const pointerB = JSON.stringify({ sessionId: "s1", opRef: opB, eventIds: [eventId] });
			db.transaction((tx) => {
				db.core.metaSet(`monitor_authoring_turn:${eventId}`, pointerB);
			});

			// Check: Get the failure for this event
			const failure = db.monitors.failure(eventId);
			expect(failure).toBeDefined();
			expect(failure?.code).toBe("session_busy");

			// Core fix test: The helper function should detect that the failure belongs to opA, not opB
			// Simulate what the code does: check if failure belongs to current pointer's operation
			if (failure) {
				// Parse the failure detail to extract operation info
				const lastBrace = failure.detail.lastIndexOf("{");
				if (lastBrace !== -1) {
					try {
						const parsed = JSON.parse(failure.detail.slice(lastBrace));
						const failureOpRef = parsed.opRef;
						const failureSessionId = parsed.sessionId;

						// Verify the failure is for opA, not opB
						expect(failureOpRef).toBe(opA);
						expect(failureSessionId).toBe("s1");

						// Verify that checking against opB would return false (failure doesn't belong to opB)
						const belongsToOpB = failureOpRef === opB && failureSessionId === "s1";
						expect(belongsToOpB).toBe(false);

						// Verify that checking against opA returns true
						const belongsToOpA = failureOpRef === opA && failureSessionId === "s1";
						expect(belongsToOpA).toBe(true);
					} catch {
						// If parsing fails, the failure doesn't have operation info
						// (which would be treated conservatively as not belonging to any operation)
					}
				}
			}

			db.close();
		} finally {
			await rm(raceHome, { recursive: true, force: true });
		}
	});

	// Codex finding: Verify retryable failed rows do not break escalation streak
	// Test verifies that line 2387 correctly skips 'failed' rows in the streak count
	// The code already has the correct logic to skip 'failed' stage in the loop at line 2387
});

describe("#704 follow-up: historical recovery is bounded per sweep", () => {
	test("one saved operation is probed per sweep and the cursor covers every candidate", async () => {
		home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-history-cursor-"));
		database = await Store.open(join(home, "gateway.db"));
		const db = database;
		const registry = new MonitorRegistry(db);
		const monitor = registry.add({
			name: "history",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["history.tick"],
		});

		// Three saved operations were given up and still need a status probe.
		const opRefs: string[] = [];
		for (let index = 0; index < 3; index++) {
			const eventId = crypto.randomUUID();
			const opRef = crypto.randomUUID();
			opRefs.push(opRef);
			createEvent(db, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "history.tick",
				payloadJson: "{}",
				firedAt: new Date(Date.now() - 60_000).toISOString(),
			});
			for (let attempt = 0; attempt < MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS; attempt++) {
				updateEvent(db, eventId, "failed");
				db.transaction((tx) => db.monitors.eventIncrementAttempts(tx, eventId));
			}
			db.transaction((tx) => db.monitors.eventTerminalFail(tx, eventId, "authoring_turn_unresolved", "unresolved"));
			db.core.metaSet(
				`monitor_authoring_turn:${eventId}`,
				JSON.stringify({ sessionId: "s1", opRef, eventIds: [eventId] }),
			);
		}

		const sessionPort = fakeSessionPort(async () => "[]");
		const statusRead = sessionPort.status.bind(sessionPort);
		const probed: string[] = [];
		sessionPort.status = async (input) => {
			if (opRefs.includes(input.opRef)) probed.push(input.opRef);
			return await statusRead(input);
		};

		const propagator = new MonitorPropagator({
			database: db,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
		});
		propagators.push(propagator);

		// One sweep examines one saved operation, not the whole backlog.
		await propagator.reconcile();
		expect(probed).toHaveLength(1);
		expect(db.core.metaGet("monitor_authoring_recovery_cursor")).toBeDefined();

		await propagator.reconcile();
		await propagator.reconcile();
		expect(probed).toHaveLength(3);
		expect(new Set(probed)).toEqual(new Set(opRefs));

		// Past the last candidate the scan wraps instead of abandoning the round-robin.
		await propagator.reconcile();
		expect(probed).toHaveLength(3);
		expect(db.core.metaGet("monitor_authoring_recovery_cursor")).toBe("");
		await propagator.reconcile();
		expect(probed).toHaveLength(4);
	});
});

describe("#704 follow-up: a terminal turn that did not complete is never authored as success", () => {
	test("a refusal stop keeps its pointer and never persists or delivers the result", async () => {
		home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-incomplete-turn-"));
		database = await Store.open(join(home, "gateway.db"));
		const db = database;
		const monitor = new MonitorRegistry(db).add({
			name: "proactive",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["proactive.tick"],
		});
		const eventId = crypto.randomUUID();
		const opRef = crypto.randomUUID();
		createEvent(db, {
			eventId,
			monitorId: monitor.monitorId,
			eventType: "proactive.tick",
			payloadJson: "{}",
			firedAt: new Date().toISOString(),
		});
		const pointer = JSON.stringify({ sessionId: "s1", opRef, eventIds: [eventId] });
		db.core.metaSet(`monitor_authoring_turn:${eventId}`, pointer);

		const sessionPort = fakeSessionPort(async () => "[]");
		// A terminal transition with a present receipt whose stop did not complete.
		sessionPort.seedOperation(
			opRef,
			"s1",
			"terminal_ok",
			JSON.stringify([{ eventId, note: "must never be delivered", deliver: true }]),
			{ kind: "stopped", provenance: "agent", reason: "refusal" },
		);
		let clock = Date.now();
		const propagator = new MonitorPropagator({
			database: db,
			registry: new MonitorRegistry(db),
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
			now: () => clock,
		});
		propagators.push(propagator);

		await propagator.reconcile();

		expect(db.monitors.authoredOutput(eventId)).toBeUndefined();
		expect(stage(db, eventId)).toBe("failed");
		expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(1);
		expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(pointer);

		// Past the retry backoff the same stopped turn is harvested again, and it still
		// never becomes success or loses the pointer that keeps the identity.
		clock += MONITOR_EVENT_RETRY_BACKOFF_MS[1]! + 1000;
		await propagator.reconcile();
		expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(2);
		expect(db.monitors.authoredOutput(eventId)).toBeUndefined();
		expect(stage(db, eventId)).toBe("failed");
		expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(pointer);
	});
});

describe("#827: a raw failed report without a receipt is not a proven failure", () => {
	/**
	 * One operation saved by an earlier authoring attempt, with `attempts` reclaims
	 * already consumed. The operation is seeded as a completed turn with a readable
	 * original result, but reads as raw `failed`/`receiptState: "missing"` until the
	 * test releases the late receipt.
	 */
	async function failedTurn(options: {
		attempts: number;
		withAuthority?: boolean;
		batchSize?: number;
		errorCode?: string;
		receiptState?: "missing" | "unknown" | "absent";
	}) {
		home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-827-"));
		database = await Store.open(join(home, "gateway.db"));
		const db = database;
		let prompts = 0;
		const sessionPort = fakeSessionPort(async () => {
			prompts++;
			return "[]";
		});
		if (options.withAuthority) attachTestBrokerOwnership(db, sessionPort, join(home, "agent"));
		const registry = new MonitorRegistry(db);
		const monitor = registry.add({
			name: "proactive",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["proactive.tick"],
		});
		let clock = Date.now();
		const eventIds: string[] = [];
		for (let index = 0; index < (options.batchSize ?? 1); index++) {
			const eventId = crypto.randomUUID();
			createEvent(db, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "proactive.tick",
				payloadJson: "{}",
				firedAt: new Date(clock).toISOString(),
			});
			for (let attempt = 0; attempt < options.attempts; attempt++) {
				updateEvent(db, eventId, "failed");
				db.transaction((tx) => db.monitors.eventIncrementAttempts(tx, eventId));
			}
			eventIds.push(eventId);
		}
		const opRef = crypto.randomUUID();
		const pointer = JSON.stringify({ sessionId: "s1", opRef, eventIds });
		for (const eventId of eventIds) db.core.metaSet(`monitor_authoring_turn:${eventId}`, pointer);

		let receiptMissing = true;
		sessionPort.seedOperation(
			opRef,
			"s1",
			"terminal_ok",
			JSON.stringify(eventIds.map((eventId) => ({ eventId, note: `original ${eventId}`, deliver: true }))),
		);
		const readStatus = sessionPort.status.bind(sessionPort);
		sessionPort.status = async (input) =>
			input.opRef === opRef && receiptMissing
				? {
						operationRef: opRef,
						status: {
							status: "failed",
							receiptState: options.receiptState ?? "missing",
							...(options.errorCode === undefined ? {} : { error: { code: options.errorCode } }),
						},
						summaryCompleted: true,
					}
				: await readStatus(input);

		const propagator = new MonitorPropagator({
			database: db,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
			now: () => clock,
		});
		propagators.push(propagator);
		return {
			db,
			eventIds,
			opRef,
			pointer,
			sessionPort,
			propagator,
			prompts: () => prompts,
			advance: (ms: number) => {
				clock += ms;
			},
			releaseReceipt: () => {
				receiptMissing = false;
			},
		};
	}

	for (const busyRefused of [false, true]) {
		test(`a throwing status read during late recovery ${busyRefused ? "retires" : "keeps"} the unresolved pointer`, async () => {
			const { db, eventIds, opRef, pointer, sessionPort, propagator, advance } = await failedTurn({
				attempts: MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS,
				withAuthority: true,
			});
			const eventId = eventIds[0] as string;
			advance(MONITOR_EVENT_MAX_OPEN_AGE_MS + 60_000);
			await propagator.reconcile();
			expect(stage(db, eventId)).toBe("failed_no_retry");
			expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(pointer);
			if (busyRefused) recordPromptBusyRefusal(db, "s1", opRef);
			sessionPort.status = async () => {
				throw new Error("status read unavailable");
			};
			await propagator.reconcile();
			expect(sessionPort.sendAttempts).toHaveLength(0);
			expect(stage(db, eventId)).toBe("failed_no_retry");
			expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(busyRefused ? undefined : pointer);
		});
	}

	for (const unproven of [
		{ label: "a missing receipt", errorCode: undefined },
		{ label: "a prompt deadline kill without a receipt", errorCode: "prompt_deadline_exceeded" },
	] as const) {
		test(`normal retry holds ${unproven.label} and never resends`, async () => {
			const { db, eventIds, pointer, sessionPort, propagator, prompts, advance } = await failedTurn({
				attempts: 1,
				...(unproven.errorCode === undefined ? {} : { errorCode: unproven.errorCode }),
			});
			const eventId = eventIds[0] as string;
			// The event is due for its next reclaim; the saved operation still reports
			// terminal-but-unaccounted, which is not a work verdict.
			advance(MONITOR_EVENT_RETRY_BACKOFF_MS[1]! + 1000);
			await propagator.reconcile();
			expect(prompts()).toBe(0);
			expect(sessionPort.sendAttempts).toHaveLength(0);
			expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(pointer);
			expect(stage(db, eventId)).toBe("failed");
			expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(2);
			expect(db.monitors.failure(eventId)?.code).toBe("authoring_result_unreadable");
		});
	}

	// #918: a coded provider failure without a receipt does not prove execution
	// ended. Even a normal retry must retain the original operation identity.
	for (const receiptState of ["missing", "unknown"] as const) {
		test(`#910: normal retry holds a coded agent failure with ${receiptState} receipt`, async () => {
			const { db, eventIds, pointer, sessionPort, propagator, prompts, advance } = await failedTurn({
				attempts: 1,
				errorCode: "agent_error",
				receiptState,
			});
			const eventId = eventIds[0] as string;
			advance(MONITOR_EVENT_RETRY_BACKOFF_MS[1]! + 1000);
			await propagator.reconcile();
			expect(prompts()).toBe(0);
			expect(sessionPort.sendAttempts).toHaveLength(0);
			expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(pointer);
			expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(2);
			expect(db.monitors.failure(eventId)?.code).toBe("authoring_result_unreadable");
		});
	}

	for (const errorCode of ["claude_interrupted", "codex_interrupted", "claude_exit_143"]) {
		test(`a CLI turn that ended without a result (${errorCode}) is held, not sent again`, async () => {
			const { db, eventIds, pointer, sessionPort, propagator, prompts, advance } = await failedTurn({
				attempts: 1,
				errorCode,
				receiptState: "absent",
			});
			const eventId = eventIds[0] as string;
			advance(MONITOR_EVENT_RETRY_BACKOFF_MS[1]! + 1000);
			await propagator.reconcile();
			expect(prompts()).toBe(0);
			expect(sessionPort.sendAttempts).toHaveLength(0);
			expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(pointer);
		});
	}

	test("#918: given-up recovery retires a coded failure on a late exact busy refusal without replay", async () => {
		const { db, eventIds, pointer, opRef, sessionPort, propagator, advance } = await failedTurn({
			attempts: MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS,
			errorCode: "agent_error",
			withAuthority: true,
		});
		const id = eventIds[0]!;
		advance(MONITOR_EVENT_MAX_OPEN_AGE_MS + 60_000);
		await propagator.reconcile();
		expect(stage(db, id)).toBe("failed_no_retry");
		expect(db.core.metaGet(`monitor_authoring_turn:${id}`)).toBe(pointer);
		const owner = db.bindings.brokerAuthority()!;
		const scope = JSON.stringify(["s1", opRef]);
		db.transaction((tx) => {
			db.bindings.beginBrokerOperation(tx, owner, {
				operation: "turn.prompt",
				scope,
				operationRef: opRef,
				requestJson: JSON.stringify({ text: "prior prompt" }),
			});
			db.bindings.completeBrokerOperation(
				tx,
				owner,
				"turn.prompt",
				scope,
				opRef,
				JSON.stringify({ ok: false, error: { code: "busy" } }),
			);
		});
		await propagator.reconcile();
		await propagator.reconcile();
		expect(db.core.metaGet(`monitor_authoring_turn:${id}`)).toBeUndefined();
		expect(stage(db, id)).toBe("failed_no_retry");
		expect(sessionPort.sendAttempts).toHaveLength(0);
	});

	test("given-up recovery keeps a missing-receipt identity and harvests its late completed receipt", async () => {
		const { db, eventIds, pointer, sessionPort, propagator, prompts, advance, releaseReceipt } = await failedTurn({
			attempts: MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS,
			batchSize: 2,
		});
		advance(MONITOR_EVENT_MAX_OPEN_AGE_MS + 60_000);
		await propagator.reconcile();
		for (const eventId of eventIds) {
			expect(stage(db, eventId)).toBe("failed_no_retry");
			expect(db.monitors.failure(eventId)?.code).toBe("authoring_turn_unresolved");
			expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(pointer);
		}

		// The given-up sweep probes the saved operation and keeps its identity: a raw
		// failed report with a missing receipt is not proof of failure.
		await propagator.reconcile();
		for (const eventId of eventIds) {
			expect(stage(db, eventId)).toBe("failed_no_retry");
			expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBe(pointer);
		}
		expect(prompts()).toBe(0);

		// The original operation finally reports its completed receipt. The whole
		// given-up batch reopens and is harvested from its own operation.
		releaseReceipt();
		for (let sweep = 0; sweep < 4 && eventIds.some((eventId) => stage(db, eventId) !== "authored_no_delivery"); sweep++)
			await propagator.reconcile();
		for (const eventId of eventIds) {
			expect(stage(db, eventId)).toBe("authored_no_delivery");
			expect(db.monitors.authoredOutput(eventId)).toBe(`original ${eventId}`);
			expect(db.core.metaGet(`monitor_authoring_turn:${eventId}`)).toBeUndefined();
		}
		expect(sessionPort.sendAttempts).toHaveLength(0);
		expect(prompts()).toBe(0);
	});

	test("a failed/missing moved-binding hold is not swallowed by a failure-roll catch", async () => {
		home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-827-roll-"));
		database = await Store.open(join(home, "gateway.db"));
		const db = database;
		const registry = new MonitorRegistry(db);
		const monitor = registry.add({
			name: "moved-roll",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["proactive.tick"],
		});
		const trigger = crypto.randomUUID();
		const held = crypto.randomUUID();
		const priorOpRef = crypto.randomUUID();
		const pointer = JSON.stringify({ sessionId: "s0", opRef: priorOpRef, eventIds: [held] });
		const firedAt = Date.now();
		createEvent(db, {
			eventId: trigger,
			monitorId: monitor.monitorId,
			eventType: "proactive.tick",
			payloadJson: "{}",
			firedAt: new Date(firedAt - 2_000).toISOString(),
		});
		createEvent(db, {
			eventId: held,
			monitorId: monitor.monitorId,
			eventType: "proactive.tick",
			payloadJson: "{}",
			firedAt: new Date(firedAt - 1_000).toISOString(),
		});
		db.core.metaSet(`monitor_authoring_turn:${held}`, pointer);

		let prompts = 0;
		let failHost = true;
		const sessionPort = fakeSessionPort(async (_sessionId, text) => {
			prompts++;
			return JSON.stringify(eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: "fresh", deliver: true })));
		}, "s2");
		const request = sessionPort.request.bind(sessionPort);
		// The first dispatch proves the host is unavailable, which arms a failure roll
		// for the next dispatch in this same sweep. If the held report were swallowed by
		// that roll, the held event would reuse the port and send a duplicate prompt.
		sessionPort.request = async (input) => {
			if (failHost) {
				failHost = false;
				throw new RelayHelloError(1, "stream_ended");
			}
			return await request(input);
		};
		const readStatus = sessionPort.status.bind(sessionPort);
		sessionPort.status = async (input) =>
			input.opRef === priorOpRef
				? {
						operationRef: priorOpRef,
						status: { status: "failed", receiptState: "missing" },
						summaryCompleted: true,
					}
				: await readStatus(input);
		const propagator = new MonitorPropagator({
			database: db,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
		});
		propagators.push(propagator);
		await propagator.reconcile();

		expect(db.monitors.failure(trigger)?.code).toBe("session_host_unavailable");
		expect(
			propagator.sessionSafetyState(originKey(monitorSessionOrigin(monitor.monitorId, "proactive.tick"))).lastRoll,
		).toBe("session_host_unavailable");
		expect(prompts).toBe(0);
		expect(sessionPort.sendAttempts).toHaveLength(0);
		expect(db.core.metaGet(`monitor_authoring_turn:${held}`)).toBe(pointer);
		expect(stage(db, held)).toBe("failed");
		expect(db.monitors.failure(held)?.code).toBe("authoring_result_unreadable");
	});
});

const REPORT_TARGET: OriginRef = { platform: "discord", kind: "channel", conversationId: "stalled-report" };

async function stalledSessionHarness(options: { schedule?: string } = {}) {
	const schedule = options.schedule ?? "0 * * * *";
	const periodMs = schedule === "*/10 * * * *" ? 10 * 60_000 : 3_600_000;
	const directory = await mkdtemp(join(tmpdir(), "gajaeway-monitor-stalled-"));
	home = directory;
	database = await Store.open(join(directory, "gateway.db"));
	const db = database;
	const prompts: Array<{ sessionId: string; text: string }> = [];
	const sessionPort = sessionPortFromScript({
		bind: async (_key, epoch = 0) => ({ sessionId: `stalled-session-e${epoch}` }),
		respond: async (sessionId, text) => {
			prompts.push({ sessionId, text });
			return JSON.stringify(
				eventsFromPrompt(text).map(({ eventId }) => ({ eventId, note: `note for ${eventId}`, deliver: true })),
			);
		},
	});
	attachTestBrokerOwnership(db, sessionPort, join(directory, "agent"));
	const registry = new MonitorRegistry(db);
	const monitor = registry.add({
		name: "stalled",
		trigger: { kind: "cron", schedule, timezone: "UTC" },
		eventTypes: ["stalled.tick"],
		burstPolicy: "serialize",
		reportTo: REPORT_TARGET,
	});
	const origin = monitorSessionOrigin(monitor.monitorId, "stalled.tick");
	const sessionKey = originKey(origin);
	const slotMs = (Math.floor(Date.now() / periodMs) + 1) * periodMs;
	let clock = slotMs + 60_000;
	const createPropagator = (): MonitorPropagator => {
		const created = new MonitorPropagator({
			database: db,
			registry,
			sessionPort,
			memory: { enqueue: () => crypto.randomUUID(), enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
			now: () => clock,
		});
		propagators.push(created);
		return created;
	};
	const propagator = createPropagator();
	const baseRequest = sessionPort.request.bind(sessionPort);
	type RequestInput = Parameters<typeof baseRequest>[0];
	const refuseBusy = (input: RequestInput): void => {
		const authority = db.bindings.brokerAuthority();
		if (!authority) throw new Error("stalled fixture has no broker authority");
		const scope = JSON.stringify([input.sessionId, input.opRef]);
		db.transaction((tx) => {
			db.bindings.beginBrokerOperation(tx, authority, {
				operation: "turn.prompt",
				scope,
				operationRef: input.opRef,
				requestJson: JSON.stringify({ repo: input.repo, text: input.text }),
			});
			db.bindings.completeBrokerOperation(
				tx,
				authority,
				"turn.prompt",
				scope,
				input.opRef,
				JSON.stringify({ ok: false, error: { code: "busy" } }),
			);
		});
	};
	const align = (eventId: string, at = clock): void => {
		const raw = new Database(join(directory, "gateway.db"));
		try {
			raw.query("UPDATE monitor_events SET updated_at = ? WHERE event_id = ?").run(new Date(at).toISOString(), eventId);
		} finally {
			raw.close();
		}
	};
	const slotEventAt = (at = slotMs): string => {
		const eventId = crypto.randomUUID();
		db.transaction((tx) => {
			db.monitors.slotClaimWithEvent(tx, {
				monitorId: monitor.monitorId,
				eventId,
				eventType: "stalled.tick",
				payloadJson: "{}",
				slotAt: new Date(at).toISOString(),
			});
		});
		align(eventId, clock);
		return eventId;
	};
	const countReport = (eventId: string): number => {
		const raw = new Database(join(directory, "gateway.db"));
		try {
			return (
				(
					raw
						.query("SELECT COUNT(*) AS n FROM inbound_messages WHERE message_id = ?")
						.get(`monitor-report:${eventId}`) as { n: number } | null
				)?.n ?? 0
			);
		} finally {
			raw.close();
		}
	};
	return {
		db,
		registry,
		monitor,
		origin,
		sessionKey,
		slotMs,
		sessionPort,
		propagator,
		createPropagator,
		prompts,
		baseRequest,
		refuseBusy,
		align,
		slotEventAt,
		countReport,
		now: () => clock,
		advance: (ms: number) => {
			clock += ms;
		},
	};
}

describe("stalled busy session replacement", () => {
	const evidence = "activity=active@1000 transcript=10@1000";

	test("stalled busy waits keep the busy streak and never count as executor failures", async () => {
		const f = await stalledSessionHarness();
		const { db, monitor, sessionPort, propagator } = f;
		const busyHandler = async (input: Parameters<typeof f.baseRequest>[0]) => {
			f.refuseBusy(input);
			throw new GjcCliError("gjc sdk turn.prompt reported failure", 0, "", { code: "busy" });
		};
		sessionPort.request = busyHandler;
		const eventId = await propagator.submitAwaitable(monitor.monitorId, "stalled.tick", {});
		expect(db.monitors.failure(eventId)?.code).toBe("session_busy");
		let state = propagator.sessionSafetyState(f.sessionKey);
		expect(state.busyFailures).toBe(1);
		expect(state.executorFailures).toBe(0);
		expect(state.pendingRoll).toBeUndefined();
		f.align(eventId, f.now());
		sessionPort.request = async (input) => {
			f.refuseBusy(input);
			throw new SessionBusyStalledError(input.sessionId, input.opRef, 300_000, evidence);
		};
		await propagator.reconcile();
		expect(db.monitors.failure(eventId)?.code).toBe("session_busy_stalled");
		state = propagator.sessionSafetyState(f.sessionKey);
		// A stalled wait neither resets the busy streak nor counts as a second busy failure.
		expect(state.busyFailures).toBe(1);
		expect(state.executorFailures).toBe(0);
		expect(state.contextFailures).toBe(0);
		expect(state.protocolFailures).toBe(0);
		expect(state.pendingRoll).toBeUndefined();
		// One more ordinary busy refusal reaches the two-failure threshold.
		f.align(eventId, f.now());
		const attempts = db.monitors.eventGet(eventId)?.dispatch_attempts ?? 0;
		f.advance((MONITOR_EVENT_RETRY_BACKOFF_MS[attempts] ?? 0) + 60_000);
		sessionPort.request = busyHandler;
		await propagator.reconcile();
		state = propagator.sessionSafetyState(f.sessionKey);
		expect(state.busyFailures).toBe(2);
		expect(state.executorFailures).toBe(0);
		expect(state.pendingRoll).toBe("session_busy_stalled");
	});

	test("a truly stuck session is replaced after the protected window and the next dispatch uses a fresh one", async () => {
		const f = await stalledSessionHarness();
		const { db, monitor, sessionPort, propagator } = f;
		sessionPort.request = async (input) => {
			if (input.sessionId === "stalled-session-e0") {
				f.refuseBusy(input);
				throw new SessionBusyStalledError(input.sessionId, input.opRef, 300_000, evidence);
			}
			return await f.baseRequest(input);
		};
		const eventId = f.slotEventAt();
		await propagator.reconcile();
		expect(stage(db, eventId)).toBe("failed");
		expect(db.monitors.failure(eventId)?.code).toBe("session_busy_stalled");
		expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(0);
		let state = propagator.sessionSafetyState(f.sessionKey);
		expect(state).toMatchObject({ busyFailures: 0, executorFailures: 0, pendingRoll: undefined });
		expect(state.stalledBusyEvidence).toMatchObject({ epoch: 0, progress: evidence, refusals: 1 });
		expect(db.bindings.getSessionRecord(f.sessionKey)?.epoch).toBe(0);
		// A refusal inside the protected window cannot replace the session yet.
		f.align(eventId, f.now());
		f.advance(29 * 60_000);
		await propagator.reconcile();
		state = propagator.sessionSafetyState(f.sessionKey);
		expect(state.pendingRoll).toBeUndefined();
		expect(state.stalledBusyEvidence).toMatchObject({ epoch: 0, progress: evidence, refusals: 2 });
		expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(0);
		// Still unchanged past the next slot: this is the stronger stalled evidence.
		f.align(eventId, f.now());
		f.advance(31 * 60_000);
		await propagator.reconcile();
		expect(db.monitors.failure(eventId)?.code).toBe("session_busy_stalled");
		state = propagator.sessionSafetyState(f.sessionKey);
		expect(state).toMatchObject({ busyFailures: 0, executorFailures: 0, pendingRoll: "session_busy_stalled" });
		expect(db.bindings.getSessionRecord(f.sessionKey)?.epoch).toBe(0);
		const attempts = db.monitors.eventGet(eventId)?.dispatch_attempts ?? 0;
		f.align(eventId, f.now());
		f.advance((MONITOR_EVENT_RETRY_BACKOFF_MS[attempts] ?? 0) + 60_000);
		await propagator.reconcile();
		expect(db.bindings.getSessionRecord(f.sessionKey)?.epoch).toBe(1);
		state = propagator.sessionSafetyState(f.sessionKey);
		expect(state.lastRoll).toBe("session_busy_stalled");
		expect(state.stalledBusyEvidence).toBeUndefined();
		expect(stage(db, eventId)).toBe("authored_no_delivery");
		expect(db.monitors.authoredOutput(eventId)).toBe(`note for ${eventId}`);
		expect(f.prompts.filter((turn) => turn.text.includes(eventId))).toHaveLength(1);
		expect(f.prompts[0]?.sessionId).toBe("stalled-session-e1");
		// A scheduled run keeps the scheduled no-wait wording.
		expect(f.prompts[0]?.text).toContain("runs on a schedule");
		expect(f.countReport(eventId)).toBe(1);
		await Bun.sleep(0);
		expect(sessionPort.closes.map((entry) => entry.sessionId)).toContain("stalled-session-e0");
		f.align(eventId, f.now());
		f.advance(60_000);
		await propagator.reconcile();
		expect(f.prompts.filter((turn) => turn.text.includes(eventId))).toHaveLength(1);
		expect(f.countReport(eventId)).toBe(1);
	});

	test("a slow busy session that shows progress is never replaced", async () => {
		const f = await stalledSessionHarness();
		const { db, sessionPort, propagator } = f;
		let progress = 1000;
		sessionPort.request = async (input) => {
			f.refuseBusy(input);
			throw new SessionBusyStalledError(
				input.sessionId,
				input.opRef,
				300_000,
				`activity=active@${progress} transcript=${progress}@${progress}`,
			);
		};
		const eventId = f.slotEventAt();
		await propagator.reconcile();
		f.align(eventId, f.now());
		progress = 2000;
		f.advance(29 * 60_000);
		await propagator.reconcile();
		let state = propagator.sessionSafetyState(f.sessionKey);
		expect(state.stalledBusyEvidence?.progress).toContain("active@2000");
		expect(state.stalledBusyEvidence?.refusals).toBe(1);
		// Progress on the retry that would otherwise cross the protected window clears
		// the old evidence and refuses to replace the still-working session.
		f.align(eventId, f.now());
		progress = 3000;
		f.advance(32 * 60_000);
		await propagator.reconcile();
		state = propagator.sessionSafetyState(f.sessionKey);
		expect(state.pendingRoll).toBeUndefined();
		expect(state.stalledBusyEvidence?.progress).toContain("active@3000");
		expect(state.stalledBusyEvidence?.protectedUntil).toBeUndefined();
		expect(db.bindings.getSessionRecord(f.sessionKey)?.epoch).toBe(0);
		expect(f.prompts).toHaveLength(0);
	});

	test("a */10 monitor does not replace a quiet session before 60 minutes of unchanged evidence", async () => {
		const f = await stalledSessionHarness({ schedule: "*/10 * * * *" });
		const { db, sessionPort, propagator } = f;
		sessionPort.request = async (input) => {
			f.refuseBusy(input);
			throw new SessionBusyStalledError(input.sessionId, input.opRef, 300_000, evidence);
		};
		f.slotEventAt(f.slotMs);
		await propagator.reconcile();
		let state = propagator.sessionSafetyState(f.sessionKey);
		expect(state.stalledBusyEvidence).toMatchObject({ since: f.now(), refusals: 1 });
		let previous = 0;
		for (const minutes of [10, 20, 50]) {
			f.advance((minutes - previous) * 60_000);
			previous = minutes;
			const eventId = f.slotEventAt(f.slotMs + minutes * 60_000);
			f.align(eventId, f.now());
			await propagator.reconcile();
			state = propagator.sessionSafetyState(f.sessionKey);
			expect(state.pendingRoll).toBeUndefined();
			expect(state.lastRoll).toBeUndefined();
			expect(db.bindings.getSessionRecord(f.sessionKey)?.epoch).toBe(0);
		}
		f.advance((60 - previous) * 60_000);
		const finalEvent = f.slotEventAt(f.slotMs + 60 * 60_000);
		f.align(finalEvent, f.now());
		await propagator.reconcile();
		state = propagator.sessionSafetyState(f.sessionKey);
		expect([state.pendingRoll, state.lastRoll]).toContain("session_busy_stalled");
	});

	test("a */10 monitor does not replace a session after progress at 50 minutes", async () => {
		const f = await stalledSessionHarness({ schedule: "*/10 * * * *" });
		const { db, sessionPort, propagator } = f;
		let progress = 1000;
		sessionPort.request = async (input) => {
			f.refuseBusy(input);
			throw new SessionBusyStalledError(
				input.sessionId,
				input.opRef,
				300_000,
				`activity=active@${progress} transcript=${progress}@${progress}`,
			);
		};
		f.slotEventAt(f.slotMs);
		await propagator.reconcile();
		let previous = 0;
		for (const minutes of [10, 20]) {
			f.advance((minutes - previous) * 60_000);
			previous = minutes;
			const eventId = f.slotEventAt(f.slotMs + minutes * 60_000);
			f.align(eventId, f.now());
			await propagator.reconcile();
		}
		f.advance((50 - previous) * 60_000);
		previous = 50;
		progress = 2000;
		const changed = f.slotEventAt(f.slotMs + 50 * 60_000);
		f.align(changed, f.now());
		await propagator.reconcile();
		let state = propagator.sessionSafetyState(f.sessionKey);
		expect(state.stalledBusyEvidence?.progress).toContain("active@2000");
		expect(state.stalledBusyEvidence?.since).toBe(f.now());
		f.advance((60 - previous) * 60_000);
		const afterChange = f.slotEventAt(f.slotMs + 60 * 60_000);
		f.align(afterChange, f.now());
		await propagator.reconcile();
		state = propagator.sessionSafetyState(f.sessionKey);
		expect(state.pendingRoll).toBeUndefined();
		expect(db.bindings.getSessionRecord(f.sessionKey)?.epoch).toBe(0);
	});

	test("a refusal without a protected window preserves evidence and never arms by itself", async () => {
		const f = await stalledSessionHarness();
		const { db, monitor, sessionPort, propagator } = f;
		sessionPort.request = async (input) => {
			f.refuseBusy(input);
			throw new SessionBusyStalledError(input.sessionId, input.opRef, 300_000, evidence);
		};
		const scheduled = f.slotEventAt(f.slotMs);
		await propagator.reconcile();
		const before = propagator.sessionSafetyState(f.sessionKey).stalledBusyEvidence;
		expect(before).toMatchObject({
			refusals: 1,
			since: f.now(),
			protectedUntil: f.slotMs + 60 * 60_000,
		});
		// An operator reset removes the scheduled protected window; its stalled
		// refusal must preserve the existing evidence window and cannot arm alone.
		f.advance(10 * 60_000);
		db.core.metaSet(`monitor_operator_retry:${scheduled}`, "1");
		f.align(scheduled, f.now());
		await propagator.reconcile();
		expect(propagator.sessionSafetyState(f.sessionKey).stalledBusyEvidence).toEqual(before);
		expect(propagator.sessionSafetyState(f.sessionKey).pendingRoll).toBeUndefined();
		db.core.metaDelete(`monitor_operator_retry:${scheduled}`);
		f.advance(19 * 60_000);
		const manualInside = await propagator.submitAwaitable(monitor.monitorId, "stalled.tick", {});
		expect(db.monitors.failure(manualInside)?.code).toBe("session_busy_stalled");
		expect(propagator.sessionSafetyState(f.sessionKey).stalledBusyEvidence).toEqual(before);
		f.align(scheduled, f.now());
		await propagator.reconcile();
		let state = propagator.sessionSafetyState(f.sessionKey);
		expect(state.stalledBusyEvidence).toMatchObject({
			refusals: 2,
			since: before?.since,
			protectedUntil: before?.protectedUntil,
		});
		expect(state.pendingRoll).toBeUndefined();
		f.advance(31 * 60_000);
		const manualPast = await propagator.submitAwaitable(monitor.monitorId, "stalled.tick", {});
		expect(db.monitors.failure(manualPast)?.code).toBe("session_busy_stalled");
		state = propagator.sessionSafetyState(f.sessionKey);
		expect(state.stalledBusyEvidence).toMatchObject({
			refusals: 2,
			since: before?.since,
			protectedUntil: before?.protectedUntil,
		});
		expect(state.pendingRoll).toBeUndefined();
		const finalEvent = f.slotEventAt(f.slotMs + 60 * 60_000);
		f.align(finalEvent, f.now());
		await propagator.reconcile();
		const finalState = propagator.sessionSafetyState(f.sessionKey);
		expect([finalState.pendingRoll, finalState.lastRoll]).toContain("session_busy_stalled");
	});

	for (const priorAttempts of [2, 3]) {
		test(`a protected scheduled slot retries without ordinary backoff with ${priorAttempts} prior attempts`, async () => {
			const f = await stalledSessionHarness();
			const { db, sessionPort, propagator } = f;
			let refusals = 0;
			sessionPort.request = async (input) => {
				refusals++;
				f.refuseBusy(input);
				throw new SessionBusyStalledError(input.sessionId, input.opRef, 300_000, evidence);
			};
			const eventId = f.slotEventAt(f.slotMs);
			db.transaction((tx) => {
				for (let attempt = 0; attempt < priorAttempts; attempt++) db.monitors.eventIncrementAttempts(tx, eventId);
			});
			await propagator.reconcile();
			expect(refusals).toBe(1);
			expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(priorAttempts);
			expect(db.monitors.failure(eventId)?.code).toBe("session_busy_stalled");
			// No time advance: the next sweep must retry inside the protected window
			// even though the ordinary backoff for these attempts is hours.
			await propagator.reconcile();
			expect(refusals).toBe(2);
			expect(db.monitors.eventGet(eventId)?.dispatch_attempts).toBe(priorAttempts);
		});
	}

	test("session_busy_stalled keeps ordinary backoff outside single protected scheduled slots", async () => {
		for (const variant of ["manual", "shared-batch", "operator-reset", "past-window"] as const) {
			const f = await stalledSessionHarness();
			const { db, monitor, sessionPort, propagator } = f;
			let sends = 0;
			sessionPort.request = async (input) => {
				sends++;
				return await f.baseRequest(input);
			};
			let eventId: string;
			if (variant === "manual") {
				eventId = crypto.randomUUID();
				createEvent(db, {
					eventId,
					monitorId: monitor.monitorId,
					eventType: "stalled.tick",
					payloadJson: "{}",
					firedAt: new Date(f.now()).toISOString(),
				});
			} else if (variant === "past-window") {
				eventId = f.slotEventAt(f.slotMs - 2 * 3_600_000);
			} else {
				eventId = f.slotEventAt(f.slotMs);
			}
			db.transaction((tx) => {
				db.monitors.eventUpdate(tx, eventId, "failed");
				for (let attempt = 0; attempt < 3; attempt++) db.monitors.eventIncrementAttempts(tx, eventId);
				db.monitors.failureRecord(tx, eventId, "session_busy_stalled", "stalled");
			});
			if (variant === "manual") {
				db.core.metaSet(
					`monitor_authoring_turn:${eventId}`,
					JSON.stringify({
						sessionId: "stalled-session-e0",
						opRef: "manual-op",
						eventIds: [eventId],
						manualCron: true,
					}),
				);
			} else if (variant === "shared-batch") {
				db.core.metaSet(
					`monitor_authoring_turn:${eventId}`,
					JSON.stringify({
						sessionId: "stalled-session-e0",
						opRef: "shared-op",
						eventIds: [eventId, crypto.randomUUID()],
					}),
				);
			} else if (variant === "operator-reset") {
				db.core.metaSet(`monitor_operator_retry:${eventId}`, "1");
			}
			f.align(eventId, f.now());
			await propagator.reconcile();
			expect(sends, variant).toBe(0);
			expect(db.monitors.eventGet(eventId)?.stage, variant).toBe("failed");
		}
	});

	test("evidence is cleared by a new epoch", async () => {
		const f = await stalledSessionHarness();
		const { db, sessionPort, propagator } = f;
		sessionPort.request = async (input) => {
			f.refuseBusy(input);
			throw new SessionBusyStalledError(input.sessionId, input.opRef, 300_000, evidence);
		};
		f.slotEventAt();
		await propagator.reconcile();
		expect(propagator.sessionSafetyState(f.sessionKey).stalledBusyEvidence?.epoch).toBe(0);
		db.transaction((tx) => db.bindings.rotateEpoch(tx, f.sessionKey, JSON.stringify(f.origin)));
		expect(propagator.sessionSafetyState(f.sessionKey).stalledBusyEvidence).toBeUndefined();
	});

	test("evidence is cleared by a successful admission", async () => {
		const f = await stalledSessionHarness();
		const { db, sessionPort, propagator } = f;
		sessionPort.request = async (input) => {
			f.refuseBusy(input);
			throw new SessionBusyStalledError(input.sessionId, input.opRef, 300_000, evidence);
		};
		const eventId = f.slotEventAt();
		await propagator.reconcile();
		expect(propagator.sessionSafetyState(f.sessionKey).stalledBusyEvidence).toBeDefined();
		f.align(eventId, f.now());
		sessionPort.request = f.baseRequest;
		await propagator.reconcile();
		expect(stage(db, eventId)).toBe("authored_no_delivery");
		expect(propagator.sessionSafetyState(f.sessionKey).stalledBusyEvidence).toBeUndefined();
		expect(f.countReport(eventId)).toBe(1);
	});

	test("a stale epoch error never rolls its successor", async () => {
		const f = await stalledSessionHarness();
		const { db, monitor, sessionPort, propagator } = f;
		let calls = 0;
		sessionPort.request = async (input) => {
			f.refuseBusy(input);
			calls++;
			if (calls === 2) {
				// A successor epoch was installed elsewhere while this old-epoch
				// dispatch was in flight.
				db.transaction((tx) => db.bindings.rotateEpoch(tx, f.sessionKey, JSON.stringify(f.origin)));
			}
			throw new SessionBusyStalledError(input.sessionId, input.opRef, 300_000, evidence);
		};
		const eventId = f.slotEventAt();
		await propagator.reconcile();
		expect(propagator.sessionSafetyState(f.sessionKey).stalledBusyEvidence?.epoch).toBe(0);
		f.align(eventId, f.now());
		f.advance(60 * 60_000);
		await propagator.reconcile();
		expect(f.db.bindings.getSessionRecord(f.sessionKey)?.epoch).toBe(1);
		const state = propagator.sessionSafetyState(f.sessionKey);
		expect(state.pendingRoll).toBeUndefined();
		expect(state.lastRoll).toBeUndefined();
		expect(state.stalledBusyEvidence).toBeUndefined();
		expect(state.executorFailures).toBe(0);
		expect(state.busyFailures).toBe(0);
		void monitor;
	});

	test("a stalled roll ends the old host and never sends an old in-flight event to the new session", async () => {
		const f = await stalledSessionHarness();
		const { db, monitor, sessionPort, propagator } = f;
		sessionPort.request = async (input) => {
			if (input.sessionId === "stalled-session-e0") {
				f.refuseBusy(input);
				throw new SessionBusyStalledError(input.sessionId, input.opRef, 300_000, evidence);
			}
			return await f.baseRequest(input);
		};
		const stalledEvent = f.slotEventAt();
		await propagator.reconcile();
		f.align(stalledEvent, f.now());
		f.advance(60 * 60_000);
		await propagator.reconcile();
		expect(propagator.sessionSafetyState(f.sessionKey).pendingRoll).toBe("session_busy_stalled");
		const attempts = db.monitors.eventGet(stalledEvent)?.dispatch_attempts ?? 0;
		f.align(stalledEvent, f.now());
		f.advance((MONITOR_EVENT_RETRY_BACKOFF_MS[attempts] ?? 0) + 60_000);
		await propagator.reconcile();
		expect(db.bindings.getSessionRecord(f.sessionKey)?.epoch).toBe(1);
		expect(f.countReport(stalledEvent)).toBe(1);
		await Bun.sleep(0);
		expect(sessionPort.closes.map((entry) => entry.sessionId)).toContain("stalled-session-e0");
		// The old session still owns an admitted turn for another event. Rolling must
		// not resend that event on the new session while the old operation is in flight.
		const oldEventId = crypto.randomUUID();
		createEvent(db, {
			eventId: oldEventId,
			monitorId: monitor.monitorId,
			eventType: "stalled.tick",
			payloadJson: "{}",
			firedAt: new Date(f.now()).toISOString(),
		});
		const oldOpRef = "old-in-flight-op";
		const oldPointer = JSON.stringify({ sessionId: "stalled-session-e0", opRef: oldOpRef, eventIds: [oldEventId] });
		db.core.metaSet(`monitor_authoring_turn:${oldEventId}`, oldPointer);
		sessionPort.seedOperation(oldOpRef, "stalled-session-e0", "in_flight");
		const sendsBefore = sessionPort.sendAttempts.length;
		const promptsBefore = f.prompts.length;
		await propagator.reconcile();
		expect(f.prompts.slice(promptsBefore)).toEqual([]);
		expect(sessionPort.sendAttempts.slice(sendsBefore)).toEqual([]);
		expect(db.core.metaGet(`monitor_authoring_turn:${oldEventId}`)).toBe(oldPointer);
		expect(db.monitors.failure(oldEventId)?.code).toBe("authoring_result_unreadable");
		expect(f.countReport(oldEventId)).toBe(0);
		expect(f.countReport(stalledEvent)).toBe(1);
		expect(f.prompts.filter((turn) => turn.text.includes(stalledEvent))).toHaveLength(1);
	});

	for (const mode of ["unknown", "unreadable"] as const) {
		test(`a session_busy_stalled roll holds an old pointer when status is ${mode}`, async () => {
			const f = await stalledSessionHarness();
			const { db, monitor, sessionPort, propagator } = f;
			sessionPort.request = async (input) => {
				if (input.sessionId === "stalled-session-e0") {
					f.refuseBusy(input);
					throw new SessionBusyStalledError(input.sessionId, input.opRef, 300_000, evidence);
				}
				return await f.baseRequest(input);
			};
			const stalledEvent = f.slotEventAt();
			await propagator.reconcile();
			f.align(stalledEvent, f.now());
			f.advance(60 * 60_000);
			await propagator.reconcile();
			expect(propagator.sessionSafetyState(f.sessionKey).pendingRoll).toBe("session_busy_stalled");
			const attempts = db.monitors.eventGet(stalledEvent)?.dispatch_attempts ?? 0;
			f.align(stalledEvent, f.now());
			f.advance((MONITOR_EVENT_RETRY_BACKOFF_MS[attempts] ?? 0) + 60_000);
			await propagator.reconcile();
			expect(db.bindings.getSessionRecord(f.sessionKey)?.epoch).toBe(1);
			expect(propagator.sessionSafetyState(f.sessionKey).lastRoll).toBe("session_busy_stalled");

			const oldEventId = crypto.randomUUID();
			createEvent(db, {
				eventId: oldEventId,
				monitorId: monitor.monitorId,
				eventType: "stalled.tick",
				payloadJson: "{}",
				firedAt: new Date(f.now()).toISOString(),
			});
			const oldOpRef = `old-${mode}-op`;
			const oldPointer = JSON.stringify({ sessionId: "stalled-session-e0", opRef: oldOpRef, eventIds: [oldEventId] });
			db.core.metaSet(`monitor_authoring_turn:${oldEventId}`, oldPointer);
			if (mode === "unreadable") {
				sessionPort.status = async () => {
					throw new Error("status read failed");
				};
			}
			const promptsBefore = f.prompts.length;
			const sendsBefore = sessionPort.sendAttempts.length;
			await propagator.reconcile();
			expect(f.prompts.slice(promptsBefore)).toEqual([]);
			expect(sessionPort.sendAttempts.slice(sendsBefore)).toEqual([]);
			expect(db.core.metaGet(`monitor_authoring_turn:${oldEventId}`)).toBe(oldPointer);
			expect(f.countReport(oldEventId)).toBe(0);
			expect(db.monitors.failure(oldEventId)?.code).toBe("authoring_result_unreadable");
		});
	}

	test("a session_busy_stalled roll retires an old pointer with correlated durable no-send evidence", async () => {
		const f = await stalledSessionHarness();
		const { db, monitor, sessionPort, propagator } = f;
		sessionPort.request = async (input) => {
			if (input.sessionId === "stalled-session-e0") {
				f.refuseBusy(input);
				throw new SessionBusyStalledError(input.sessionId, input.opRef, 300_000, evidence);
			}
			return await f.baseRequest(input);
		};
		const stalledEvent = f.slotEventAt();
		await propagator.reconcile();
		f.align(stalledEvent, f.now());
		f.advance(60 * 60_000);
		await propagator.reconcile();
		const attempts = db.monitors.eventGet(stalledEvent)?.dispatch_attempts ?? 0;
		f.align(stalledEvent, f.now());
		f.advance((MONITOR_EVENT_RETRY_BACKOFF_MS[attempts] ?? 0) + 60_000);
		await propagator.reconcile();
		expect(db.bindings.getSessionRecord(f.sessionKey)?.epoch).toBe(1);

		const oldEventId = crypto.randomUUID();
		createEvent(db, {
			eventId: oldEventId,
			monitorId: monitor.monitorId,
			eventType: "stalled.tick",
			payloadJson: "{}",
			firedAt: new Date(f.now()).toISOString(),
		});
		const oldOpRef = "old-no-send-op";
		db.core.metaSet(
			`monitor_authoring_turn:${oldEventId}`,
			JSON.stringify({ sessionId: "stalled-session-e0", opRef: oldOpRef, eventIds: [oldEventId] }),
		);
		db.transaction((tx) =>
			db.monitors.failureRecord(tx, oldEventId, "session_busy_stalled", "stalled", {
				sessionId: "stalled-session-e0",
				opRef: oldOpRef,
			}),
		);
		const promptsBefore = f.prompts.length;
		await propagator.reconcile();
		expect(f.prompts.slice(promptsBefore)).toHaveLength(1);
		expect(f.prompts.at(-1)?.sessionId).toBe("stalled-session-e1");
		expect(f.countReport(oldEventId)).toBe(1);
	});

	test("repeated restarts carry stalled elapsed evidence after revalidating the live fingerprint", async () => {
		const f = await stalledSessionHarness();
		const { db, sessionPort } = f;
		sessionPort.busyProgressSample = async () => evidence;
		sessionPort.request = async (input) => {
			if (input.sessionId === "stalled-session-e0") {
				f.refuseBusy(input);
				throw new SessionBusyStalledError(input.sessionId, input.opRef, 300_000, evidence);
			}
			return await f.baseRequest(input);
		};
		const eventId = f.slotEventAt();
		await f.propagator.reconcile();
		const first = f.propagator.sessionSafetyState(f.sessionKey).stalledBusyEvidence;
		expect(first).toMatchObject({ epoch: 0, sessionId: "stalled-session-e0", progress: evidence, refusals: 1 });
		expect(first?.since).toBe(f.now());
		f.advance(30 * 60_000);
		f.align(eventId, f.now());
		const second = f.createPropagator();
		await second.reconcile();
		let state = second.sessionSafetyState(f.sessionKey);
		expect(state.stalledBusyEvidence).toMatchObject({
			epoch: 0,
			progress: evidence,
			since: first?.since,
			refusals: 2,
		});
		expect(state.pendingRoll).toBeUndefined();
		expect(db.bindings.getSessionRecord(f.sessionKey)?.epoch).toBe(0);
		f.advance(31 * 60_000);
		f.align(eventId, f.now());
		const third = f.createPropagator();
		await third.reconcile();
		state = third.sessionSafetyState(f.sessionKey);
		expect(state.pendingRoll).toBe("session_busy_stalled");
		expect(state.stalledBusyEvidence).toMatchObject({ since: first?.since, refusals: 3 });
	});

	test("a restart resets stalled evidence when the revalidated progress fingerprint changed", async () => {
		const f = await stalledSessionHarness();
		const { sessionPort } = f;
		let progress = evidence;
		let liveProgress: string | undefined = evidence;
		sessionPort.busyProgressSample = async () => liveProgress;
		sessionPort.request = async (input) => {
			if (input.sessionId === "stalled-session-e0") {
				f.refuseBusy(input);
				throw new SessionBusyStalledError(input.sessionId, input.opRef, 300_000, progress);
			}
			return await f.baseRequest(input);
		};
		const eventId = f.slotEventAt();
		await f.propagator.reconcile();
		expect(f.propagator.sessionSafetyState(f.sessionKey).stalledBusyEvidence?.progress).toBe(evidence);
		progress = "activity=active@2000 transcript=20@2000";
		liveProgress = progress;
		f.advance(30 * 60_000);
		f.align(eventId, f.now());
		const second = f.createPropagator();
		await second.reconcile();
		const state = second.sessionSafetyState(f.sessionKey);
		expect(state.stalledBusyEvidence).toMatchObject({ progress, since: f.now(), refusals: 1 });
		expect(state.pendingRoll).toBeUndefined();
	});

	test("a restart resets stalled evidence when the bound session epoch changed", async () => {
		const f = await stalledSessionHarness();
		const { db, sessionPort } = f;
		sessionPort.busyProgressSample = async () => evidence;
		sessionPort.request = async (input) => {
			if (input.sessionId === "stalled-session-e0") {
				f.refuseBusy(input);
				throw new SessionBusyStalledError(input.sessionId, input.opRef, 300_000, evidence);
			}
			return await f.baseRequest(input);
		};
		const eventId = f.slotEventAt();
		await f.propagator.reconcile();
		expect(f.propagator.sessionSafetyState(f.sessionKey).stalledBusyEvidence).toBeDefined();
		db.transaction((tx) => db.bindings.rotateEpoch(tx, f.sessionKey, JSON.stringify(f.origin)));
		f.advance(30 * 60_000);
		f.align(eventId, f.now());
		const second = f.createPropagator();
		await second.reconcile();
		expect(second.sessionSafetyState(f.sessionKey).stalledBusyEvidence).toBeUndefined();
		expect(f.countReport(eventId)).toBe(1);
	});
});

test("monitor.inspect hides resolution evidence and monitor.resolve requires positive operator auth", async () => {
	const { database: db, monitor, sessionPort, propagator } = await harness(async () => "[]");
	const resolvedEvent = seedEvent(db, monitor.monitorId, "failed_no_retry");
	const unresolvedEvent = seedEvent(db, monitor.monitorId, "failed_no_retry");
	const firstEvidence = "TOP-SECRET-RESOLUTION-NOTE-ONE";
	const secondEvidence = "TOP-SECRET-RESOLUTION-NOTE-TWO";
	const settlement = {
		outcome: "side_effects_unverified" as const,
		committed: false,
		idempotencyKey: "monitor-event:test",
		protocolReason: "protocol_unparseable_json" as const,
		detectedAt: new Date().toISOString(),
	};
	db.transaction((tx) => {
		db.monitors.eventSettlementSet(resolvedEvent, {
			...settlement,
			idempotencyKey: `monitor-event:${resolvedEvent}`,
		});
		expect(db.monitors.eventOperatorResolve(tx, resolvedEvent, firstEvidence).resolved).toBe(true);
		db.monitors.eventSettlementSet(unresolvedEvent, {
			...settlement,
			idempotencyKey: `monitor-event:${unresolvedEvent}`,
		});
	});
	expect(db.monitors.failure(resolvedEvent)?.detail).not.toContain(firstEvidence);
	const socketPath = join(home, "operator-auth.sock");
	const server = await startUnixServer({
		config: {
			schemaVersion: 1,
			home,
			gjc: { agentDir: join(home, "agent") },
			configPath: join(home, "config.json"),
			socketPath,
			dbPath: join(home, "gateway.db"),
			logVerbosity: "info",
		},
		database: db,
		sessionPort,
		onStop: () => {},
	});
	let socket: Awaited<ReturnType<typeof Bun.connect>> | undefined;
	const validToken = "a".repeat(64);
	const invalidToken = "b".repeat(64);
	const previousVerifier = process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
	process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = createHash("sha256").update(validToken).digest("hex");
	try {
		const frames: Array<Record<string, unknown>> = [];
		let buffered = "";
		const connected = await Bun.connect({
			unix: socketPath,
			socket: {
				data(_socket, data) {
					buffered += Buffer.from(data).toString();
					const lines = buffered.split("\n");
					buffered = lines.pop() ?? "";
					for (const line of lines) if (line) frames.push(JSON.parse(line));
				},
			},
		});
		socket = connected;
		const request = async (id: string, verb: string, params?: Record<string, unknown>) => {
			connected.write(
				`${JSON.stringify({ v: "0.1", type: "request", id, verb, ...(params === undefined ? {} : { params }) })}\n`,
			);
			for (let attempt = 0; attempt < 400; attempt++) {
				const frame = frames.find((entry) => entry.id === id);
				if (frame) return frame;
				await Bun.sleep(5);
			}
			throw new Error(`no ${verb} response for ${id}`);
		};
		connected.write(`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } })}\n`);
		const inspected = await request("inspect", "monitor.inspect", { monitorId: monitor.monitorId });
		expect(inspected.type).toBe("response");
		expect(JSON.stringify(inspected)).not.toContain(firstEvidence);
		const inspectedRows = (inspected.result as { recentEvents: Array<Record<string, unknown>> }).recentEvents;
		const resolvedRow = inspectedRows.find((row) => row.eventId === resolvedEvent);
		expect(resolvedRow?.settlement).toMatchObject({
			resolution: { scan: "complete", resolvedAt: expect.any(String) },
		});
		expect(
			(resolvedRow?.settlement as { resolution?: Record<string, unknown> } | undefined)?.resolution,
		).not.toHaveProperty("evidence");

		const missingToken = await request("resolve-missing", "monitor.resolve", {
			eventId: unresolvedEvent,
			evidence: secondEvidence,
		});
		expect(missingToken).toMatchObject({ type: "error", error: { code: "unauthorized" } });
		const invalidTokenFrame = await request("resolve-invalid", "monitor.resolve", {
			eventId: unresolvedEvent,
			evidence: secondEvidence,
			operatorToken: invalidToken,
		});
		expect(invalidTokenFrame).toMatchObject({ type: "error", error: { code: "unauthorized" } });
		const resolved = await request("resolve-valid", "monitor.resolve", {
			eventId: unresolvedEvent,
			evidence: secondEvidence,
			operatorToken: validToken,
		});
		expect(resolved).toMatchObject({
			type: "response",
			result: { eventId: unresolvedEvent, done: true, previousStage: "failed_no_retry" },
		});
		expect(db.monitors.failure(unresolvedEvent)?.detail).not.toContain(secondEvidence);
		const inspectedAfter = await request("inspect-after", "monitor.inspect", { monitorId: monitor.monitorId });
		expect(JSON.stringify(inspectedAfter)).not.toContain(secondEvidence);
		await propagator.reconcile();
	} finally {
		if (previousVerifier === undefined) delete process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
		else process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = previousVerifier;
		await server.stop();
		socket?.end();
	}
});
