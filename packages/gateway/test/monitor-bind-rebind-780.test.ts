import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { ChatMessagePayload } from "@gajae-gateway/protocol";
import { GjcCliError } from "@gajae-gateway/subsession";
import { DeliveryService } from "../src/delivery/delivery";
import {
	MONITOR_BIND_TIMEOUT_REBIND_THRESHOLD,
	MONITOR_FAILED_EVENT_ESCALATION_THRESHOLD,
	MonitorPropagator,
} from "../src/monitors/propagate";
import { MonitorRegistry } from "../src/monitors/registry";
import { GjcCliUnavailableError, GjcCommandQueueTimeoutError } from "../src/orchestrator/broker";
import { type SessionPort, SessionReadinessTimeoutError } from "../src/orchestrator/session-port";
import { inSweep } from "../src/orchestrator/sweep-limiter";
import { RelayHelloError } from "../src/orchestrator/tail-runner";
import { BrokerAuthorityError, Store } from "../src/store";
import { MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS } from "../src/store/groups/monitors";
import { attachTestBrokerOwnership, initializeTestBrokerAuthority, sessionPortFromScript } from "./session-port.fake";

test("session readiness deadlines rotate a persisted cold monitor binding exactly once at the threshold (#781)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-readiness-timeout-"));
	const database = await Store.open(join(home, "gateway.db"));
	try {
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "readiness-timeout",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.readiness_timeout"],
			burstPolicy: "serialize",
		});
		const origin = `monitor/eventtype/test.readiness_timeout/parent=${monitor.monitorId}`;
		const attemptedEpochs: number[] = [];
		const port: Partial<SessionPort> = {
			hasPendingSessionCreate: ({ epoch }) => epoch === 0,
			bind: async (input) => {
				attemptedEpochs.push(input.epoch);
				const sessionId = `cold-session-${input.epoch}`;
				database.transaction((tx) => {
					expect(database.bindings.bindAtEpoch(tx, input.originKey, sessionId, input.epoch)).toBe(true);
				});
				if (input.epoch === 0) throw new SessionReadinessTimeoutError(sessionId, "not_live");
				return { ...input, sessionId };
			},
			request: async (input) =>
				({
					receipt: { sessionId: input.sessionId, operationRef: input.opRef },
					assistant: {
						text: JSON.stringify([
							{ eventId: input.text.match(/"eventId":"([^"]+)"/)?.[1], note: "Ready after rotation." },
						]),
					},
				}) as never,
			runExclusive: async (_, fn) => fn(),
		};
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: port as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			repo: join(home, "workspace"),
		});
		for (let index = 0; index < MONITOR_BIND_TIMEOUT_REBIND_THRESHOLD; index++) {
			await pipeline.submitAwaitable(monitor.monitorId, "test.readiness_timeout", {});
			if (index < MONITOR_BIND_TIMEOUT_REBIND_THRESHOLD - 1) {
				expect(database.bindings.getSessionRecord(origin)).toEqual({ sessionId: "cold-session-0", epoch: 0 });
				expect(pipeline.sessionSafetyState(origin).bindTimeoutFailures).toBe(index + 1);
			}
		}
		expect(attemptedEpochs).toEqual([...Array(MONITOR_BIND_TIMEOUT_REBIND_THRESHOLD).fill(0), 1]);
		expect(database.bindings.getSessionRecord(origin)).toEqual({ sessionId: "cold-session-1", epoch: 1 });
		expect(pipeline.sessionSafetyState(origin).bindTimeoutFailures).toBe(0);
		await pipeline.drain();
	} finally {
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("repeated bind timeouts on one origin across consecutive events trigger rebind (issue #780)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-bind-rebind-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "consecutive-timeout-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.consecutive_timeout"],
			burstPolicy: "serialize",
		});

		let bindAttempts = 0;
		let maxEpochReached = 0;
		const attemptedEpochs: number[] = [];
		let requestAttempts = 0;
		const delivered: ChatMessagePayload[] = [];

		const sessionPort: Partial<SessionPort> = {
			bind: async (input) => {
				bindAttempts++;
				attemptedEpochs.push(input.epoch);
				console.log(`bind attempt ${bindAttempts} for epoch ${input.epoch}`);

				// Fail with timeout for epoch 0, succeed for others
				if (input.epoch === 0) {
					throw new GjcCliUnavailableError("timeout after 40s");
				}

				maxEpochReached = Math.max(maxEpochReached, input.epoch);
				const sessionId = `session-epoch-${input.epoch}`;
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
			// Issue #780 P2 #2: Verify successful delivery after rebind
			request: async (input) => {
				requestAttempts++;
				const eventIdMatch = input.text.match(/"eventId":"([^"]+)"/);
				return {
					receipt: { sessionId: input.sessionId, operationRef: input.opRef },
					assistant: {
						text: JSON.stringify([
							{
								eventId: eventIdMatch ? eventIdMatch[1] : "unknown",
								note: "Rebound session delivered the monitor result.",
							},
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

		// Submit multiple events - the first three trigger bind timeouts, the fourth succeeds on rebind
		const eventIds: string[] = [];
		for (let i = 0; i < 4; i++) {
			const eventId = await pipeline.submitAwaitable(monitor.monitorId, "test.consecutive_timeout", {});
			eventIds.push(eventId);

			// Wait for dispatch attempt
			for (let j = 0; j < 200; j++) {
				const row = database.monitors.eventRows().find((r) => r.event_id === eventId);
				if (
					row?.stage === "failed" ||
					row?.stage === "delivered" ||
					row?.stage === "authored" ||
					row?.stage === "authored_no_delivery"
				)
					break;
				await Bun.sleep(10);
			}
		}

		// After 3 consecutive bind timeouts, we should have attempted to rebind to exactly epoch 1 (one rotation)
		expect(bindAttempts).toBe(5);
		expect(maxEpochReached).toBe(1); // Should have rebound to exactly epoch 1 (one rotation)
		expect(attemptedEpochs).toEqual([0, 0, 0, 1, 1]);

		// Issue #780 P2 #2: Verify the fourth event (after rebind) succeeds
		const fourthEventId = eventIds[3];
		if (!fourthEventId) throw new Error("fourth rebind event was not submitted");
		const fourthEventRow = database.monitors.eventRows().find((r) => r.event_id === fourthEventId);
		expect(fourthEventRow?.stage).toMatch(/delivered|authored/);
		expect(database.monitors.authoredOutput(fourthEventId)).toBe("Rebound session delivered the monitor result.");
		expect(delivered.some((payload) => payload.text.includes("Rebound session delivered"))).toBe(true);

		// Verify the safety state shows the rebind was triggered
		const originKey = `monitor/eventtype/test.consecutive_timeout/parent=${monitor.monitorId}`;
		const safetyState = pipeline.sessionSafetyState(originKey);
		// After the rebind attempt on epoch 1, the counter should be reset
		expect(safetyState.bindTimeoutFailures).toBe(0); // Reset after rebind attempt

		// Issue #780 P2 #2: Verify that the session binding persisted at epoch E+1
		const sessionRecord = database.bindings.getSessionRecord(originKey);
		expect(sessionRecord).toEqual({ epoch: 1, sessionId: "session-epoch-1" });

		// Verify successful authoring occurred after rebind
		expect(requestAttempts).toBeGreaterThanOrEqual(1); // At least one successful authoring request

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("a stale pending session.create no longer blocks same-process rebind after plain bind errors (#780)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-stale-create-rebind-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const agentDir = join(home, "agent");
		const authority = initializeTestBrokerAuthority(database, agentDir);
		const registry = new MonitorRegistry(database);
		const attemptedEpochs: number[] = [];
		const delivered: ChatMessagePayload[] = [];
		let requestAttempts = 0;
		const fakeSessionPort: Partial<SessionPort> = {
			bind: async (input) => {
				attemptedEpochs.push(input.epoch);
				if (input.epoch === 0) throw new Error("session create is not indexed yet");
				return {
					sessionId: `session-epoch-${input.epoch}`,
					originKey: input.originKey,
					epoch: input.epoch,
					repo: input.repo,
					startupModelApplied: false,
				};
			},
			hasPendingSessionCreate: ({ originKey, epoch }) =>
				database.bindings.brokerOperation(authority, "session.create", JSON.stringify([originKey, epoch]))?.state ===
				"pending",
			request: async (input) => {
				requestAttempts++;
				const eventId = input.text.match(/"eventId":"([^"]+)"/)?.[1];
				return {
					receipt: { sessionId: input.sessionId, operationRef: input.opRef },
					assistant: { text: JSON.stringify([{ eventId, note: "Fresh epoch is authoring again." }]) },
				} as never;
			},
			resume: async (input) => ({
				sessionId: input.sessionId,
				originKey: input.originKey,
				epoch: input.epoch,
				repo: input.repo,
			}),
			runExclusive: async (_, fn) => fn(),
		};
		const sessionPort = attachTestBrokerOwnership(database, fakeSessionPort as unknown as SessionPort, agentDir);
		const monitor = registry.add({
			name: "stale-create-rebind-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.stale_create_rebind"],
			burstPolicy: "serialize",
		});
		const originKey = `monitor/eventtype/test.stale_create_rebind/parent=${monitor.monitorId}`;
		const staleCreateScope = JSON.stringify([originKey, 0]);
		database.transaction((tx) => {
			database.bindings.beginBrokerOperation(tx, authority, {
				operation: "session.create",
				scope: staleCreateScope,
				operationRef: "gw-bind-stale-create",
				requestJson: JSON.stringify({ cwd: join(home, "workspace") }),
			});
		});

		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			ownerTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "test-owner" } },
			deliver: (payload) => delivered.push(payload),
			repo: join(home, "workspace"),
			model: undefined,
			serviceTier: undefined,
		});

		const eventIds: string[] = [];
		for (let i = 0; i < 3; i++) {
			const eventId = await pipeline.submitAwaitable(monitor.monitorId, "test.stale_create_rebind", {});
			eventIds.push(eventId);
			for (let attempt = 0; attempt < 200; attempt++) {
				const stage = database.monitors.eventGet(eventId)?.stage;
				if (stage === "failed" || stage === "authored_no_delivery" || stage === "authored") break;
				await Bun.sleep(10);
			}
		}

		expect(attemptedEpochs).toEqual([0, 0, 0, 1]);
		expect(database.bindings.getSessionRecord(originKey)).toEqual({ epoch: 1, sessionId: "session-epoch-1" });
		expect(database.bindings.brokerOperation(authority, "session.create", staleCreateScope)?.state).toBe("pending");
		const recoveredEventId = eventIds[2];
		if (!recoveredEventId) throw new Error("recovery event was not submitted");
		expect(database.monitors.eventGet(recoveredEventId)?.stage).toMatch(/authored|delivered/);
		expect(database.monitors.authoredOutput(recoveredEventId)).toBe("Fresh epoch is authoring again.");
		expect(delivered.some((payload) => payload.text.includes("Fresh epoch is authoring again"))).toBe(true);
		expect(requestAttempts).toBe(1);
		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("an existing unverified session binding does not rotate on non-timeout inspection failures (#780 P2 #1 regression)", async () => {
	// Issue #780 P2 #1: Non-timeout bind errors (like transient inspection failures)
	// should not trigger epoch rotation when there's a valid existing session.
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-existing-binding-rebind-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "existing-binding-no-rotate",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.existing_binding_no_rotate"],
			burstPolicy: "serialize",
		});
		const originKey = `monitor/eventtype/test.existing_binding_no_rotate/parent=${monitor.monitorId}`;
		database.transaction((tx) => {
			expect(database.bindings.bindAtEpoch(tx, originKey, "valid-existing-session", 0)).toBe(true);
		});

		const attemptedEpochs: number[] = [];
		const sessionPort: Partial<SessionPort> = {
			bind: async (input) => {
				attemptedEpochs.push(input.epoch);
				// Simulate transient inspection failure (non-timeout error)
				throw new Error("session inspection failed temporarily");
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
		});

		// Submit 5 events - non-timeout errors should NOT trigger rotation
		for (let i = 0; i < 5; i++) {
			const eventId = await pipeline.submitAwaitable(monitor.monitorId, "test.existing_binding_no_rotate", {});
			expect(database.monitors.failure(eventId)?.code).toBe("session_bind_failed");
		}

		// All 5 attempts should be on epoch 0 (no rotation)
		expect(attemptedEpochs).toEqual([0, 0, 0, 0, 0]);
		// Epoch should remain 0 because non-timeout errors don't trigger rotation
		expect(database.bindings.getSessionRecord(originKey)).toEqual({ epoch: 0, sessionId: "valid-existing-session" });
		// bindTimeoutFailures counter should stay 0 (non-timeouts don't count)
		expect(pipeline.sessionSafetyState(originKey).bindTimeoutFailures).toBe(0);
		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("an armed session roll proceeds past a pending create beyond readiness (#780)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-stale-roll-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const agentDir = join(home, "agent");
		const authority = initializeTestBrokerAuthority(database, agentDir);
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "stale-roll-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.stale_roll"],
			burstPolicy: "serialize",
		});
		const originKey = `monitor/eventtype/test.stale_roll/parent=${monitor.monitorId}`;
		const scope = JSON.stringify([originKey, 0]);
		database.transaction((tx) =>
			database.bindings.beginBrokerOperation(tx, authority, {
				operation: "session.create",
				scope,
				operationRef: "gw-bind-stale-roll",
				requestJson: JSON.stringify({ cwd: join(home, "workspace") }),
			}),
		);

		const attemptedEpochs: number[] = [];
		const delivered: ChatMessagePayload[] = [];
		let staleReadinessChecks = 0;
		let requests = 0;
		const fakePort: Partial<SessionPort> = {
			bind: async (input) => {
				attemptedEpochs.push(input.epoch);
				return {
					sessionId: `session-epoch-${input.epoch}`,
					originKey: input.originKey,
					epoch: input.epoch,
					repo: input.repo,
					startupModelApplied: false,
				};
			},
			hasPendingSessionCreate: ({ originKey: key, epoch }) =>
				database.bindings.hasPendingSessionCreate(JSON.stringify([key, epoch])),
			pendingSessionCreateExceededReadiness: ({ originKey: key, epoch }) => {
				staleReadinessChecks++;
				return key === originKey && epoch === 0;
			},
			request: async (input) => {
				requests++;
				if (requests === 1) throw new RelayHelloError(1, "stream_ended");
				const eventId = input.text.match(/"eventId":"([^"]+)"/)?.[1];
				return {
					receipt: { sessionId: input.sessionId, operationRef: input.opRef },
					assistant: { text: JSON.stringify([{ eventId, note: "The stale-create roll delivered." }]) },
				} as never;
			},
			resume: async (input) => ({
				sessionId: input.sessionId,
				originKey: input.originKey,
				epoch: input.epoch,
				repo: input.repo,
			}),
			runExclusive: async (_, fn) => fn(),
		};
		const sessionPort = attachTestBrokerOwnership(database, fakePort as SessionPort, agentDir);
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			ownerTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "test-owner" } },
			deliver: (payload) => delivered.push(payload),
			repo: join(home, "workspace"),
			model: undefined,
			serviceTier: undefined,
		});

		const failedEventId = await pipeline.submitAwaitable(monitor.monitorId, "test.stale_roll", {});
		for (let attempt = 0; attempt < 200; attempt++) {
			if (database.monitors.eventGet(failedEventId)?.stage === "failed") break;
			await Bun.sleep(10);
		}
		expect(pipeline.sessionSafetyState(originKey).pendingRoll).toBe("session_host_unavailable");

		const recoveredEventId = await pipeline.submitAwaitable(monitor.monitorId, "test.stale_roll", {});
		for (let attempt = 0; attempt < 200; attempt++) {
			const stage = database.monitors.eventGet(recoveredEventId)?.stage;
			if (stage === "authored" || stage === "delivered" || stage === "failed") break;
			await Bun.sleep(10);
		}
		expect(staleReadinessChecks).toBe(1);
		expect(attemptedEpochs).toEqual([0, 1]);
		expect(database.bindings.getSessionRecord(originKey)?.epoch).toBe(1);
		expect(pipeline.sessionSafetyState(originKey).lastRoll).toBe("session_host_unavailable");
		expect(database.monitors.authoredOutput(recoveredEventId)).toBe("The stale-create roll delivered.");
		expect(delivered.some((payload) => payload.text.includes("The stale-create roll delivered"))).toBe(true);
		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("a single transient bind timeout does not trigger rotation or escalation (issue #780)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-transient-timeout-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "transient-timeout-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.transient"],
			burstPolicy: "serialize",
		});

		let bindAttempts = 0;
		let maxEpoch = 0;

		const sessionPort: Partial<SessionPort> = {
			bind: async (input) => {
				bindAttempts++;
				maxEpoch = Math.max(maxEpoch, input.epoch);
				// First bind timeout, then succeed
				if (bindAttempts === 1) {
					throw new GjcCliUnavailableError("timeout");
				}
				return {
					sessionId: `session-epoch-${input.epoch}`,
					originKey: input.originKey,
					epoch: input.epoch,
					repo: input.repo,
					startupModelApplied: false,
				};
			},
			runExclusive: async (_, fn) => fn(),
		};

		const repo = join(home, "workspace");
		const escalationMessages: ChatMessagePayload[] = [];
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPort as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => {
				if (payload.text.includes("[monitor escalation]")) {
					escalationMessages.push(payload);
				}
			},
			ownerTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "test-owner" } },
			repo,
			model: undefined,
			serviceTier: undefined,
		});

		// Submit event - bind will timeout once then succeed
		const eventId = await pipeline.submitAwaitable(monitor.monitorId, "test.transient", {});

		// Wait for dispatch attempt
		for (let i = 0; i < 200; i++) {
			const row = database.monitors.eventRows().find((r) => r.event_id === eventId);
			if (row?.stage === "failed" || row?.stage === "delivered" || row?.stage === "authored_no_delivery") break;
			await Bun.sleep(10);
		}

		// Observable behavior assertions: single transient timeout should not cause rotation or escalation
		expect(maxEpoch).toBe(0); // No rotation: still on epoch 0
		expect(escalationMessages.length).toBe(0); // No escalation triggered for single transient failure

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("three bind timeouts trigger exactly one epoch rotation without retryable-stage escalation (issue #780)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-escalation-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "escalation-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.escalation"],
			burstPolicy: "serialize",
		});

		const attemptedEpochs: number[] = [];
		// Keep timing out after the rebind so the fixture exercises the timeout predicate on both epochs.
		const sessionPort: Partial<SessionPort> = {
			bind: async (input) => {
				attemptedEpochs.push(input.epoch);
				throw new GjcCliUnavailableError("broker_unavailable: bind timed out after 40s");
			},
			runExclusive: async (_, fn) => fn(),
		};

		const deliveredMessages: ChatMessagePayload[] = [];

		const repo = join(home, "workspace");
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPort as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => {
				deliveredMessages.push(payload);
			},
			ownerTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "test-owner" } },
			repo,
			model: undefined,
			serviceTier: undefined,
		});

		const originKey = `monitor/eventtype/test.escalation/parent=${monitor.monitorId}`;

		// Three retryable failures on epoch 0 trigger one rotation; the immediate
		// retry on epoch 1 also times out but must not rotate again yet.
		for (let i = 0; i < 3; i++) {
			const eventId = await pipeline.submitAwaitable(monitor.monitorId, "test.escalation", {});

			// Wait for dispatch attempt
			for (let j = 0; j < 200; j++) {
				const row = database.monitors.eventRows().find((r) => r.event_id === eventId);
				if (row?.stage === "failed" || row?.stage === "failed_no_retry") break;
				await Bun.sleep(10);
			}
		}

		expect(attemptedEpochs).toEqual([0, 0, 0, 1]);
		expect(database.bindings.getSessionRecord(originKey)?.epoch).toBe(1);
		const safetyState = pipeline.sessionSafetyState(originKey);

		// Observable behavior: multiple bind timeouts should trigger epoch rotation via rebind logic
		// However, with the P2 #1 fix, escalation only happens on TERMINAL failures, not retryable 'failed' stages.
		// Bind timeouts produce 'failed' stages that are retryable, so no escalation occurs.
		expect(safetyState.escalatedForCurrentStreak).toBe(false);
		expect(deliveredMessages.filter((m) => m.text.includes("[monitor escalation]")).length).toBe(0);

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("a successful dispatch after failures clears the failure streak (issue #780)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-success-clear-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "success-clear-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.success_clear"],
			instruction: "Inspect each event and report new evidence.",
			burstPolicy: "serialize",
		});

		const instruction = "Inspect each event and report new evidence.";
		const escalationMessages: ChatMessagePayload[] = [];
		const delivered: ChatMessagePayload[] = [];
		let requestCount = 0;
		const sessionPort: Partial<SessionPort> = {
			bind: async (input) => {
				return {
					sessionId: `session-epoch-${input.epoch}`,
					originKey: input.originKey,
					epoch: input.epoch,
					repo: input.repo,
					startupModelApplied: false,
				};
			},
			request: async (input) => {
				requestCount++;
				const eventId = input.text.match(/"eventId":"([^"]+)"/)?.[1];
				const note = requestCount === 4 ? "A normal report found new evidence." : instruction;
				return {
					receipt: { sessionId: input.sessionId, operationRef: input.opRef },
					assistant: { text: JSON.stringify([{ eventId, note }]) },
				} as never;
			},
			runExclusive: async (_, fn) => fn(),
		};

		const repo = join(home, "workspace");
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: sessionPort as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => {
				delivered.push(payload);
				if (payload.text.includes("[monitor escalation]")) escalationMessages.push(payload);
			},
			ownerTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "test-owner" } },
			repo,
			model: undefined,
			serviceTier: undefined,
		});

		const originKey = `monitor/eventtype/test.success_clear/parent=${monitor.monitorId}`;

		const escalationKey = `monitor_escalation:${originKey}:${monitor.monitorId}:epoch=0`;
		const dispatchUntil = async (stage: string) => {
			const eventId = await pipeline.submitAwaitable(monitor.monitorId, "test.success_clear", {});
			for (let attempt = 0; attempt < 200; attempt++) {
				if (database.monitors.eventGet(eventId)?.stage === stage) break;
				await Bun.sleep(10);
			}
			expect(database.monitors.eventGet(eventId)?.stage).toBe(stage);
			return eventId;
		};

		for (let i = 0; i < 3; i++) await dispatchUntil("contract_unmet");
		expect(escalationMessages).toHaveLength(1);
		expect(database.core.metaGet(escalationKey)).toBeDefined();
		expect(pipeline.sessionSafetyState(originKey).escalatedForCurrentStreak).toBe(true);

		const recoveredEventId = await dispatchUntil("authored");
		const recoveredEvent = database.monitors.eventGet(recoveredEventId);
		const report = delivered.find((payload) => payload.turnId === recoveredEvent?.batch_id);
		if (!report?.deliveryId) throw new Error("successful monitor report did not enter delivery");
		const deliveryId = report.deliveryId;
		database.transaction((tx) => {
			database.outbox.confirm(tx, deliveryId);
			database.monitors.settleForTurn(tx, report.turnId, "delivered");
		});
		pipeline.deliveryConfirmed(report.turnId);
		expect(database.monitors.eventGet(recoveredEventId)?.stage).toBe("delivered");
		expect(database.core.metaGet(escalationKey)).toBeUndefined();
		expect(pipeline.sessionSafetyState(originKey).escalatedForCurrentStreak).toBe(false);

		for (let i = 0; i < 3; i++) await dispatchUntil("contract_unmet");
		expect(escalationMessages).toHaveLength(2);
		expect(database.core.metaGet(escalationKey)).toBeDefined();
		expect(requestCount).toBe(7);

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("in-flight bind operations whose outcome is unknown must not be counted as timeouts or trigger rotation (issue #780)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-inflight-bind-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "inflight-bind-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.inflight_bind"],
			burstPolicy: "serialize",
		});

		let bindAttempts = 0;
		let maxEpochReached = 0;
		const bindPromises: Promise<void>[] = [];

		const sessionPort: Partial<SessionPort> = {
			bind: async (input) => {
				bindAttempts++;
				// Create a delayed promise for the first bind (simulating in-flight state)
				if (bindAttempts === 1) {
					const delayedPromise = new Promise<void>((resolve) => {
						setTimeout(() => resolve(), 200); // Will resolve after test completes
					});
					bindPromises.push(delayedPromise);
					await delayedPromise;
				}
				// All binds succeed eventually
				maxEpochReached = Math.max(maxEpochReached, input.epoch);
				return {
					sessionId: `session-epoch-${input.epoch}`,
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

		// Submit event
		const eventId = await pipeline.submitAwaitable(monitor.monitorId, "test.inflight_bind", {});

		// Wait for dispatch to complete (including delayed bind)
		for (let i = 0; i < 100; i++) {
			const row = database.monitors.eventRows().find((r) => r.event_id === eventId);
			if (row?.stage !== "submitted") break;
			await Bun.sleep(10);
		}

		// Observable behavior: no epoch rotation since first bind succeeded eventually
		expect(maxEpochReached).toBe(0); // No epoch rotation triggered
		expect(bindAttempts).toBe(1); // Only one bind attempt for this event

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("a restart mid-streak does not send a second escalation (issue #780)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-restart-escalation-"));
	try {
		const dbPath = join(home, "gateway.db");
		let persistedMonitorId: string | undefined;
		let firstBootEscalations = 0;
		let secondBootEscalations = 0;

		// First boot: create terminal failures that trigger exactly one escalation
		{
			const database = await Store.open(dbPath);
			const registry = new MonitorRegistry(database);
			let monitor = registry.get("restart-escalation-test");
			if (!monitor) {
				monitor = registry.add({
					name: "restart-escalation-test",
					trigger: { kind: "cron", schedule: "* * * * *" },
					eventTypes: ["test.restart_escalation"],
					instruction: "Inspect the event and report new evidence.",
					burstPolicy: "serialize",
				});
			}
			persistedMonitorId = monitor.monitorId;

			// Seed terminal failures directly in the database
			for (let i = 0; i < 3; i++) {
				const eventId = randomUUID();
				database.transaction((tx) => {
					database.monitors.eventCreate(tx, {
						eventId,
						monitorId: monitor.monitorId,
						eventType: "test.restart_escalation",
						sessionOriginKey: `monitor/eventtype/test.restart_escalation/parent=${monitor.monitorId}`,
						payloadJson: JSON.stringify({}),
						firedAt: new Date(Date.now() - 1000 * (3 - i)).toISOString(),
					});
					database.monitors.eventUpdate(tx, eventId, "failed_no_retry");
				});
			}

			const sessionPort: Partial<SessionPort> = {
				bind: async (input) => ({
					sessionId: `session-epoch-${input.epoch}`,
					originKey: input.originKey,
					epoch: input.epoch,
					repo: input.repo,
					startupModelApplied: false,
				}),
				request: async (input) => {
					const eventId = input.text.match(/"eventId":"([^"]+)"/)?.[1];
					return {
						receipt: { sessionId: input.sessionId, operationRef: input.opRef },
						assistant: { text: JSON.stringify([{ eventId, note: "Inspect the event and report new evidence." }]) },
					} as never;
				},
				runExclusive: async (_, fn) => fn(),
			};

			const deliveredMessages: ChatMessagePayload[] = [];

			const pipeline = new MonitorPropagator({
				database,
				registry,
				sessionPort: sessionPort as SessionPort,
				memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
				delivery: new DeliveryService(database),
				emit: () => {},
				deliver: (payload) => {
					if (payload.text.includes("[monitor escalation]")) {
						deliveredMessages.push(payload);
					}
				},
				ownerTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "test-owner" } },
				repo: join(home, "workspace"),
				model: undefined,
				serviceTier: undefined,
			});

			// Submit a new event that will trigger the failure check and escalation
			if (!persistedMonitorId) throw new Error("monitor ID not set after first boot");
			const triggerEventId = await pipeline.submitAwaitable(persistedMonitorId, "test.restart_escalation", {});
			for (let attempt = 0; attempt < 200; attempt++) {
				if (database.monitors.eventGet(triggerEventId)?.stage === "contract_unmet") break;
				await Bun.sleep(10);
			}
			expect(database.monitors.eventGet(triggerEventId)?.stage).toBe("contract_unmet");

			firstBootEscalations = deliveredMessages.length;
			console.error(`First boot escalations: ${firstBootEscalations}`);
			expect(firstBootEscalations).toBe(1); // Should have exactly one escalation

			database.close();
		}

		// Second boot: with the streak still open, no new escalation should be sent
		{
			const database = await Store.open(dbPath);
			const registry = new MonitorRegistry(database);
			if (!persistedMonitorId) throw new Error("monitor ID not set after first boot");
			const monitor = registry.get(persistedMonitorId);
			if (!monitor) throw new Error("failed to load persisted monitor on restart (Issue #780 P3)");

			const sessionPort: Partial<SessionPort> = {
				bind: async (input) => ({
					sessionId: `session-epoch-${input.epoch}`,
					originKey: input.originKey,
					epoch: input.epoch,
					repo: input.repo,
					startupModelApplied: false,
				}),
				request: async (input) => {
					const eventId = input.text.match(/"eventId":"([^"]+)"/)?.[1];
					return {
						receipt: { sessionId: input.sessionId, operationRef: input.opRef },
						assistant: { text: JSON.stringify([{ eventId, note: "Inspect the event and report new evidence." }]) },
					} as never;
				},
				runExclusive: async (_, fn) => fn(),
			};

			const deliveredMessages: ChatMessagePayload[] = [];

			const pipeline = new MonitorPropagator({
				database,
				registry,
				sessionPort: sessionPort as SessionPort,
				memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
				delivery: new DeliveryService(database),
				emit: () => {},
				deliver: (payload) => {
					if (payload.text.includes("[monitor escalation]")) {
						deliveredMessages.push(payload);
					}
				},
				ownerTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "test-owner" } },
				repo: join(home, "workspace"),
				model: undefined,
				serviceTier: undefined,
			});

			// Submit another event after restart - should NOT trigger a second escalation
			if (!persistedMonitorId) throw new Error("monitor ID not available for second check");
			const triggerEventId = await pipeline.submitAwaitable(persistedMonitorId, "test.restart_escalation", {});
			for (let attempt = 0; attempt < 200; attempt++) {
				if (database.monitors.eventGet(triggerEventId)?.stage === "contract_unmet") break;
				await Bun.sleep(10);
			}
			expect(database.monitors.eventGet(triggerEventId)?.stage).toBe("contract_unmet");

			secondBootEscalations = deliveredMessages.length;
			console.error(`Second boot escalations: ${secondBootEscalations}`);
			expect(secondBootEscalations).toBe(0); // No second escalation (already escalated in first boot)

			database.close();
		}
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("a successful first bind clears a persisted timeout count in a fresh propagator (issue #780)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-bind-timeout-reset-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		try {
			const registry = new MonitorRegistry(database);
			const monitor = registry.add({
				name: "bind-timeout-reset-test",
				trigger: { kind: "cron", schedule: "* * * * *" },
				eventTypes: ["test.bind_timeout_reset"],
				burstPolicy: "serialize",
			});
			const origin = `monitor/eventtype/test.bind_timeout_reset/parent=${monitor.monitorId}`;
			const counterKey = `monitor_bind_timeout:${origin}`;
			database.core.metaSet(counterKey, JSON.stringify({ count: 2, epoch: 0, timestamp: Date.now() }));
			const boundEpochs: number[] = [];
			const port = sessionPortFromScript({
				bind: (_originKey, epoch) => {
					boundEpochs.push(epoch);
					return `session-${epoch}`;
				},
				respond: async (_sessionId, text) => {
					const jsonMatch = text.match(/\[.*\]$/s);
					if (!jsonMatch) throw new Error("No event array in prompt");
					const events = JSON.parse(jsonMatch[0]) as Array<{ eventId: string }>;
					return JSON.stringify(events.map(({ eventId }) => ({ eventId, note: "bound successfully" })));
				},
			});
			const pipeline = new MonitorPropagator({
				database,
				registry,
				sessionPort: port,
				memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
				delivery: new DeliveryService(database),
				emit: () => {},
				repo: join(home, "workspace"),
				model: undefined,
				serviceTier: undefined,
			});

			const eventId = await pipeline.submitAwaitable(monitor.monitorId, "test.bind_timeout_reset", {});
			await pipeline.drain();

			expect(boundEpochs).toEqual([0]);
			expect(database.monitors.eventGet(eventId)?.stage).toBe("authored_no_delivery");
			const persistedCounter = database.core.metaGet(counterKey);
			expect(persistedCounter).toBeDefined();
			expect(JSON.parse(persistedCounter ?? "null")).toMatchObject({ count: 0, epoch: 0 });
		} finally {
			database.close();
		}
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("a successful dispatch after a failure streak records zero readiness failures for streak-cleared (issue #780)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-streak-cleared-readiness-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "streak-cleared-readiness-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.streak_cleared_readiness"],
			burstPolicy: "serialize",
		});

		const readinessFailures: Array<{
			code: string;
			detail: string;
			originKey: string;
		}> = [];

		let sendAttempts = 0;
		const port = sessionPortFromScript({
			respond: async (_sessionId: string, text: string) => {
				sendAttempts++;
				// First event fails (authoring throws)
				if (sendAttempts === 1) {
					throw new Error("simulated authoring failure");
				}
				// Second event succeeds with valid monitor authoring response
				// Extract event IDs from the prompt JSON array (at the end of the text)
				const jsonMatch = text.match(/\[.*\]$/s);
				if (!jsonMatch) throw new Error("No event array in prompt");
				const events = JSON.parse(jsonMatch[0]) as Array<{ eventId: string }>;
				const authored = events.map(({ eventId }) => ({
					eventId,
					note: "dispatched successfully",
				}));
				return JSON.stringify(authored);
			},
		});

		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: port,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: () => {}, // Non-null delivery target needed to trigger #clearConsecutiveFailedEventCount
			ownerTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "test-owner" } },
			repo: join(home, "workspace"),
			model: undefined,
			serviceTier: undefined,
			onReadinessFailure: (input) => {
				readinessFailures.push(input);
			},
		});

		// Submit first event - will fail because authoring throws
		pipeline.submit(monitor.monitorId, "test.streak_cleared_readiness", {});
		// Submit second event - will succeed because respond completes with valid response
		pipeline.submit(monitor.monitorId, "test.streak_cleared_readiness", {});

		// Drain to ensure all dispatches complete
		await pipeline.drain();

		// Verify both events are in the database
		const rows = database.monitors.eventRows();
		expect(rows.length).toBeGreaterThanOrEqual(2);

		// First event should have failed
		const failedEvents = rows.filter((r) => r.stage === "failed");
		expect(failedEvents.length).toBeGreaterThanOrEqual(1);

		// Second event should have reached authored_no_delivery or authored
		const authoredEvents = rows.filter((r) => ["authored_no_delivery", "authored"].includes(r.stage));
		expect(authoredEvents.length).toBeGreaterThanOrEqual(1);

		// Verify that streak-cleared does NOT create a readiness failure
		// The buggy version calls onReadinessFailure with code="monitor_failed_event_streak_cleared"
		// The fix removes that call - streak clearing should only log, not record a readiness failure
		const streakClearedFailures = readinessFailures.filter((f) => f.code === "monitor_failed_event_streak_cleared");
		expect(streakClearedFailures.length).toBe(0);

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("three retryable 'failed' events do not trigger escalation (issue #780, P2 #1 - failure-escalation streak fix)", async () => {
	// Regression test: verify that retryable 'failed' stages are excluded from
	// the escalation streak counter. Only terminal failures ('failed_no_retry' and
	// 'contract_unmet') should be counted.
	// The fix is in #countConsecutiveFailures which now checks:
	// if (row.stage !== "failed_no_retry" && row.stage !== "contract_unmet") { return count; }
	// Previously it treated 'failed' as breaking the streak instead of skipping it.

	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-retryable-failures-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "retryable-failures-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.retryable_failures"],
			instruction: "Inspect each event and report new evidence.",
			burstPolicy: "serialize",
		});

		const escalationMessages: ChatMessagePayload[] = [];
		const instruction = "Inspect each event and report new evidence.";
		let requestAttempts = 0;

		const sessionPort: Partial<SessionPort> = {
			bind: async (input) => ({
				sessionId: `session-epoch-${input.epoch}`,
				originKey: input.originKey,
				epoch: input.epoch,
				repo: input.repo,
				startupModelApplied: false,
			}),
			request: async (input) => {
				requestAttempts++;
				if (requestAttempts <= 3) throw new Error("retryable authoring failure");
				const eventId = input.text.match(/"eventId":"([^"]+)"/)?.[1];
				const note = requestAttempts === 4 ? "[SILENT]" : instruction;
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
			deliver: (payload) => {
				if (payload.text.includes("[monitor escalation]")) {
					escalationMessages.push(payload);
				}
			},
			ownerTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "test-owner" } },
			repo: join(home, "workspace"),
			model: undefined,
			serviceTier: undefined,
		});

		// Seed a terminal streak without invoking its hook. A retryable dispatch
		// must not cause an alert just because that threshold is already present.
		for (let i = 0; i < 3; i++) {
			const eventId = randomUUID();
			database.transaction((tx) => {
				database.monitors.eventCreate(tx, {
					eventId,
					monitorId: monitor.monitorId,
					eventType: "test.retryable_failures",
					sessionOriginKey: `monitor/eventtype/test.retryable_failures/parent=${monitor.monitorId}`,
					payloadJson: JSON.stringify({}),
					firedAt: new Date(Date.now() - 10_000 + i).toISOString(),
				});
				database.monitors.eventUpdate(tx, eventId, "failed_no_retry");
			});
		}

		const retryableIds: string[] = [];
		for (let i = 0; i < 3; i++) {
			const eventId = await pipeline.submitAwaitable(monitor.monitorId, "test.retryable_failures", {});
			retryableIds.push(eventId);
			for (let attempt = 0; attempt < 200; attempt++) {
				if (database.monitors.eventGet(eventId)?.stage === "failed") break;
				await Bun.sleep(10);
			}
			const row = database.monitors.eventGet(eventId);
			expect(row?.stage).toBe("failed");
			expect(row?.dispatch_attempts ?? MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS).toBeLessThan(
				MONITOR_EVENT_MAX_DISPATCH_ATTEMPTS,
			);
		}
		expect(escalationMessages).toHaveLength(0);

		// A successful terminal event resets the seeded failure history.
		const recoveryEventId = await pipeline.submitAwaitable(monitor.monitorId, "test.retryable_failures", {});
		for (let attempt = 0; attempt < 200; attempt++) {
			if (database.monitors.eventGet(recoveryEventId)?.stage === "authored_no_delivery") break;
			await Bun.sleep(10);
		}
		expect(database.monitors.eventGet(recoveryEventId)?.stage).toBe("authored_no_delivery");

		// Three actual contract-unmet terminal transitions, after the success
		// boundary, produce exactly one observable escalation.
		const terminalIds: string[] = [];
		for (let i = 0; i < 3; i++) {
			const eventId = await pipeline.submitAwaitable(monitor.monitorId, "test.retryable_failures", {});
			terminalIds.push(eventId);
			for (let attempt = 0; attempt < 200; attempt++) {
				if (database.monitors.eventGet(eventId)?.stage === "contract_unmet") break;
				await Bun.sleep(10);
			}
			expect(database.monitors.eventGet(eventId)?.stage).toBe("contract_unmet");
		}
		expect(retryableIds).toHaveLength(3);
		expect(terminalIds).toHaveLength(3);
		expect(requestAttempts).toBe(7);
		expect(escalationMessages).toHaveLength(1);
		expect(escalationMessages[0]?.text).toContain("[monitor escalation]");

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("bind recovery retires an existing session before rotating its epoch (#780 review P2)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-bind-retire-existing-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "retire-existing-binding-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.retire_existing_binding"],
			burstPolicy: "serialize",
		});
		const originKey = `monitor/eventtype/test.retire_existing_binding/parent=${monitor.monitorId}`;
		const oldSessionId = "unverified-old-monitor-session";
		database.transaction((tx) => {
			expect(database.bindings.bindAtEpoch(tx, originKey, oldSessionId, 0)).toBe(true);
		});

		const sessionPort: Partial<SessionPort> = {
			bind: async (input) => {
				if (input.epoch === 0) throw new GjcCliUnavailableError("broker_unavailable: bind timed out after 40s");
				const sessionId = `session-epoch-${input.epoch}`;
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
			turnRunning: async () => true,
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

		for (let i = 0; i < 3; i++) await pipeline.submitAwaitable(monitor.monitorId, "test.retire_existing_binding", {});

		expect(database.bindings.getSessionRecord(originKey)).toEqual({ epoch: 1, sessionId: "session-epoch-1" });
		const retiredKey = `monitor_retired_session:${originKey}:${oldSessionId}`;
		expect(JSON.parse(database.core.metaGet(retiredKey) ?? "null")).toMatchObject({
			sessionId: oldSessionId,
			epoch: 0,
		});

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("pending session.create scopes stay capped across repeated bind rotations (#780 review P2)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-pending-create-cap-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const agentDir = join(home, "agent");
		const authority = initializeTestBrokerAuthority(database, agentDir);
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "pending-create-cap-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.pending_create_cap"],
			burstPolicy: "serialize",
		});
		const originKey = `monitor/eventtype/test.pending_create_cap/parent=${monitor.monitorId}`;
		const attemptedEpochs: number[] = [];
		const sessionPort: Partial<SessionPort> = {
			bind: async (input) => {
				attemptedEpochs.push(input.epoch);
				const scope = JSON.stringify([input.originKey, input.epoch]);
				database.transaction((tx) =>
					database.bindings.beginBrokerOperation(tx, authority, {
						operation: "session.create",
						scope,
						operationRef: `gw-pending-create-${input.epoch}`,
						requestJson: JSON.stringify({ cwd: input.repo }),
					}),
				);
				throw new GjcCliUnavailableError("broker_unavailable: session.create outcome is unknown");
			},
			hasPendingSessionCreate: ({ originKey: key, epoch }) =>
				database.bindings.hasPendingSessionCreate(JSON.stringify([key, epoch])),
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

		for (let i = 0; i < 12; i++) await pipeline.submitAwaitable(monitor.monitorId, "test.pending_create_cap", {});

		expect(database.bindings.getSessionRecord(originKey)?.epoch).toBe(1);
		expect(attemptedEpochs.every((epoch) => epoch <= 1)).toBe(true);
		expect(
			[0, 1, 2].filter((epoch) => database.bindings.hasPendingSessionCreate(JSON.stringify([originKey, epoch]))),
		).toHaveLength(2);

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("expired monitor deliveries trigger one durable escalation live, during repair, and after a crash (#781)", async () => {
	for (const mode of ["live", "repair", "restart"] as const) {
		const home = await mkdtemp(join(tmpdir(), `gajaeway-monitor-expiry-${mode}-`));
		try {
			const database = await Store.open(join(home, "gateway.db"));
			const registry = new MonitorRegistry(database);
			const monitor = registry.add({
				name: `expiry-${mode}`,
				trigger: { kind: "cron", schedule: "* * * * *" },
				eventTypes: ["test.expiry"],
				burstPolicy: "serialize",
			});
			const origin = `monitor/eventtype/test.expiry/parent=${monitor.monitorId}`;
			const delivery = new DeliveryService(database);
			const messages: ChatMessagePayload[] = [];
			const escalationScopes: boolean[] = [];
			const makePipeline = () =>
				new MonitorPropagator({
					database,
					registry,
					delivery,
					sessionPort: {} as SessionPort,
					memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
					emit: () => {},
					deliver: (payload) => {
						if (payload.text.includes("[monitor escalation]")) escalationScopes.push(inSweep());
						messages.push(payload);
					},
					ownerTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "owner" } },
				});
			const pipeline = makePipeline();
			const now = Date.now();
			for (let i = 0; i < 3; i++) {
				database.transaction((tx) => {
					database.monitors.eventCreate(tx, {
						eventId: `event-${i}`,
						monitorId: monitor.monitorId,
						eventType: "test.expiry",
						sessionOriginKey: origin,
						payloadJson: "{}",
						firedAt: new Date(now + i).toISOString(),
					});
					database.monitors.eventUpdate(
						tx,
						`event-${i}`,
						i === 2 ? "authored" : "failed_no_retry",
						i === 2 ? "batch" : null,
					);
				});
			}
			if (mode === "repair") {
				delivery.createPending({
					deliveryId: "expired",
					turnId: "batch",
					originKey: "loopback/loopback/owner",
					payloadJson: "{}",
				});
				delivery.expireStale(0, now + 1000);
				await pipeline.reconcile();
			} else {
				const ids = database.transaction((tx) =>
					database.monitors.eventsFailExpiredDelivery(tx, "batch", "expired", 5, "offline"),
				);
				expect(ids).toEqual(["event-2"]);
				if (mode === "live") pipeline.deliveryExpired(ids);
				else {
					expect(database.monitors.pendingExpiredEscalations()).toEqual(["event-2"]);
					await makePipeline().reconcile();
				}
			}
			expect(database.monitors.eventGet("event-2")?.stage).toBe("failed_no_retry");
			// Replaying an escalation sends a notification, outside the late-result read sweep.
			expect(escalationScopes).toEqual([false]);
			expect(messages.filter((payload) => payload.text.includes("[monitor escalation]"))).toHaveLength(1);
			expect(database.monitors.pendingExpiredEscalations()).toEqual([]);
			await makePipeline().reconcile();
			expect(messages.filter((payload) => payload.text.includes("[monitor escalation]"))).toHaveLength(1);
			database.close();
		} finally {
			await rm(home, { recursive: true, force: true });
		}
	}
});

test("a success in a mixed batch separates escalation streaks without treating older late success as recovery (#781)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-mixed-streak-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "mixed",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.mixed"],
			burstPolicy: "serialize",
		});
		const origin = `monitor/eventtype/test.mixed/parent=${monitor.monitorId}`;
		const messages: ChatMessagePayload[] = [];
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: {} as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => messages.push(payload),
			ownerTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "owner" } },
		});
		const now = Date.now();
		const seed = (
			id: string,
			offset: number,
			stage: "failed_no_retry" | "authored_no_delivery" | "authored",
			batch = "batch",
		) => {
			database.transaction((tx) => {
				database.monitors.eventCreate(tx, {
					eventId: id,
					monitorId: monitor.monitorId,
					eventType: "test.mixed",
					sessionOriginKey: origin,
					payloadJson: "{}",
					firedAt: new Date(now + offset).toISOString(),
				});
				database.monitors.eventUpdate(tx, id, stage, batch);
			});
		};
		seed("failure-1", 0, "failed_no_retry");
		seed("failure-2", 1, "failed_no_retry");
		seed("failure-3", 2, "authored", "batch-1");
		const first = database.transaction((tx) =>
			database.monitors.eventsFailExpiredDelivery(tx, "batch-1", "d1", 5, "offline"),
		);
		pipeline.deliveryExpired(first);
		expect(messages).toHaveLength(1);
		seed("late-old-success", -1, "authored_no_delivery");
		seed("another-failure", 3, "authored", "batch-2");
		pipeline.deliveryExpired(
			database.transaction((tx) => database.monitors.eventsFailExpiredDelivery(tx, "batch-2", "d2", 5, "offline")),
		);
		expect(messages).toHaveLength(1);
		seed("mixed-success", 4, "authored_no_delivery", "mixed-batch");
		seed("mixed-failure", 5, "failed_no_retry", "mixed-batch");
		seed("new-failure-2", 6, "failed_no_retry");
		seed("new-failure-3", 7, "authored", "batch-3");
		pipeline.deliveryExpired(
			database.transaction((tx) => database.monitors.eventsFailExpiredDelivery(tx, "batch-3", "d3", 5, "offline")),
		);
		expect(messages).toHaveLength(2);
		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("local CLI queue timeouts do not rotate an existing monitor binding (#749, #781)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-local-queue-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "queue",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.queue"],
			burstPolicy: "serialize",
		});
		const origin = `monitor/eventtype/test.queue/parent=${monitor.monitorId}`;
		database.transaction((tx) => database.bindings.bindAtEpoch(tx, origin, "saved", 0));
		let attempts = 0;
		const port: Partial<SessionPort> = {
			bind: async () => {
				attempts++;
				const error = new GjcCommandQueueTimeoutError(30);
				throw attempts % 2 ? error : new Error(error.message);
			},
			runExclusive: async (_, fn) => fn(),
		};
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: port as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
		});
		for (let i = 0; i < 5; i++) {
			const id = await pipeline.submitAwaitable(monitor.monitorId, "test.queue", {});
			expect(database.monitors.failure(id)?.code).toBe("session_bind_failed");
		}
		expect(attempts).toBe(5);
		expect(database.bindings.getSessionRecord(origin)).toEqual({ sessionId: "saved", epoch: 0 });
		expect(pipeline.sessionSafetyState(origin).bindTimeoutFailures).toBe(0);
		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

// P2 #1 session-gone: Session-gone codes (endpoint_stale, session_unavailable, not_found)
// MUST trigger epoch rotation because the session is dead and cannot be resumed.
// This is verified by the countBindFailure logic in MonitorPropagator which includes:
//   const isSessionGone = isSessionUnavailable(bindError);
//   const countBindFailure = (isTimeout || isSessionGone || isPendingWithoutSession) && ...;
// The SESSION_GONE_CODES set is defined in gjc-contract.ts and includes these exact codes.

// P2 #2 epoch-scoped count: the failure-streak COUNT itself (not just the marker key)
// is scoped to the epoch stamped on each event row at admission, so a rotation always
// starts a fresh streak.

test("a rotation starts a fresh escalation streak: N-1 failures in epoch E plus 1 in epoch E+1 do not escalate (issue #780 P2 #2)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-epoch-streak-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "epoch-streak-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.epoch_streak"],
			burstPolicy: "serialize",
		});
		const origin = `monitor/eventtype/test.epoch_streak/parent=${monitor.monitorId}`;
		database.transaction((tx) => {
			expect(database.bindings.bindAtEpoch(tx, origin, "session-e0", 0)).toBe(true);
		});
		const messages: ChatMessagePayload[] = [];
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: {} as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			deliver: (payload) => messages.push(payload),
			ownerTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "owner" } },
		});
		const now = Date.now();
		// N-1 terminal failures admitted under epoch 0 (the epoch is captured from the
		// binding at eventCreate time, so these rows carry escalation_epoch=0).
		database.transaction((tx) => {
			database.bindings.updateSessionEpoch(tx, origin, 0);
			for (let i = 0; i < MONITOR_FAILED_EVENT_ESCALATION_THRESHOLD - 1; i++) {
				database.monitors.eventCreate(tx, {
					eventId: `epoch0-failure-${i}`,
					monitorId: monitor.monitorId,
					eventType: "test.epoch_streak",
					sessionOriginKey: origin,
					payloadJson: "{}",
					firedAt: new Date(now + i).toISOString(),
				});
				database.monitors.eventUpdate(tx, `epoch0-failure-${i}`, "failed_no_retry");
			}
		});
		// Rotate the binding the way bind recovery does, then fail once more. The
		// new event is admitted under epoch 1; the epoch-0 rows must not complete
		// its streak even though they are still the most recent failures.
		database.transaction((tx) => {
			const epoch = database.bindings.rotateEpoch(tx, origin);
			expect(epoch).toBe(1);
			database.monitors.eventCreate(tx, {
				eventId: "epoch1-failure-0",
				monitorId: monitor.monitorId,
				eventType: "test.epoch_streak",
				sessionOriginKey: origin,
				payloadJson: "{}",
				firedAt: new Date(now + 100).toISOString(),
			});
			database.monitors.eventUpdate(tx, "epoch1-failure-0", "failed_no_retry");
		});
		pipeline.deliveryExpired(["epoch1-failure-0"]);
		expect(messages.filter((payload) => payload.text.includes("[monitor escalation]"))).toHaveLength(0);
		// The epoch-0 streak stays visible only through its own epoch key: a
		// threshold-sized streak in epoch 1 escalates under the NEW epoch key.
		expect(database.core.metaGet(`monitor_escalation:${origin}:${monitor.monitorId}:epoch=1`)).toBeUndefined();
		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("a session-gone bind error on an existing session rotates after the threshold while broker and authority errors never rotate (issue #780 P2 #1)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-session-gone-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const agentDir = join(home, "agent");
		const authority = initializeTestBrokerAuthority(database, agentDir);
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "session-gone-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.session_gone"],
			burstPolicy: "serialize",
		});
		const origin = `monitor/eventtype/test.session_gone/parent=${monitor.monitorId}`;
		const sessionGonePort: Partial<SessionPort> = {
			// An envelope-coded session-gone failure: the broker no longer serves this
			// session id, so the binding is poison and must rotate at the threshold.
			bind: async () => {
				throw new GjcCliError("gjc sdk turn.bind reported failure", 0, "", { code: "endpoint_stale" });
			},
			resume: async (input) => ({
				sessionId: input.sessionId,
				originKey: input.originKey,
				epoch: input.epoch,
				repo: input.repo,
			}),
			runExclusive: async (_, fn) => fn(),
		};
		const ownedPort = attachTestBrokerOwnership(database, sessionGonePort as SessionPort, agentDir);
		// Seed an owned epoch-0 binding through the same durable path bind uses.
		const bound = database.transaction((tx) =>
			database.bindings.recordOwnedBinding(tx, {
				sessionId: "session-e0",
				originKey: origin,
				epoch: 0,
				repo: join(home, "workspace"),
				authority,
			}),
		);
		expect(bound).toBe(true);
		const gonePipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: ownedPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			repo: join(home, "workspace"),
			model: undefined,
			serviceTier: undefined,
		});
		for (let i = 0; i < MONITOR_BIND_TIMEOUT_REBIND_THRESHOLD; i++) {
			const eventId = await gonePipeline.submitAwaitable(monitor.monitorId, "test.session_gone", {});
			for (let attempt = 0; attempt < 200; attempt++) {
				const stage = database.monitors.eventGet(eventId)?.stage;
				if (stage === "failed" || stage === "failed_no_retry") break;
				await Bun.sleep(10);
			}
		}
		// Session-gone evidence counts: exactly one rotation to epoch 1, re-bound.
		expect(database.bindings.getSessionRecord(origin)?.epoch).toBe(1);
		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

for (const [label, makeError, pending] of [
	["broker_unavailable", () => new GjcCliUnavailableError("broker_unavailable: host restarting"), false],
	["broker_outage_during_indexing", () => new GjcCliUnavailableError("broker_unavailable: host restarting"), true],
	["BrokerAuthorityError", () => new BrokerAuthorityError("unowned_session"), false],
] as const) {
	test(`${label} bind errors never rotate an existing monitor binding (issue #780 P2 #1)`, async () => {
		const home = await mkdtemp(join(tmpdir(), `gajaeway-monitor-no-rotate-${label}-`));
		try {
			const database = await Store.open(join(home, "gateway.db"));
			const registry = new MonitorRegistry(database);
			const monitor = registry.add({
				name: `no-rotate-${label}`,
				trigger: { kind: "cron", schedule: "* * * * *" },
				eventTypes: ["test.no_rotate"],
				burstPolicy: "serialize",
			});
			const origin = `monitor/eventtype/test.no_rotate/parent=${monitor.monitorId}`;
			database.transaction((tx) => {
				expect(database.bindings.bindAtEpoch(tx, origin, "session-e0", 0)).toBe(true);
			});
			const attemptedEpochs: number[] = [];
			const port: Partial<SessionPort> = {
				hasPendingSessionCreate: ({ epoch }) => pending && epoch === 0,
				bind: async (input) => {
					attemptedEpochs.push(input.epoch);
					throw makeError();
				},
				runExclusive: async (_, fn) => fn(),
			};
			const pipeline = new MonitorPropagator({
				database,
				registry,
				sessionPort: port as SessionPort,
				memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
				delivery: new DeliveryService(database),
				emit: () => {},
				repo: join(home, "workspace"),
				model: undefined,
				serviceTier: undefined,
			});
			for (let i = 0; i < 6; i++) {
				await pipeline.submitAwaitable(monitor.monitorId, "test.no_rotate", {});
			}
			// Broker unavailability and authority refusals say nothing about the key:
			// every attempt stays on epoch 0 and the counter never advances.
			expect(attemptedEpochs).toEqual([0, 0, 0, 0, 0, 0]);
			expect(database.bindings.getSessionRecord(origin)).toEqual({ sessionId: "session-e0", epoch: 0 });
			expect(pipeline.sessionSafetyState(origin).bindTimeoutFailures).toBe(0);
			database.close();
		} finally {
			await rm(home, { recursive: true, force: true });
		}
	});
}

// "a restart mid-streak does not send a second escalation (#780)" which proves:
// 1. Escalation messages are persisted to the outbox before live delivery
// 2. Escalation markers survive database restarts
// 3. No duplicate escalations are sent after a restart
// This is guaranteed by the atomic transaction in MonitorPropagator.#emitMonitorEscalation
// which enqueues to the outbox and sets the escalation marker in one transaction,
// only calling the live delivery callback if the transaction succeeds.
