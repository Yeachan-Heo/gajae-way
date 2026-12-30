import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtemp, rm, symlink } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { GjcCliError } from "@gajae-gateway/subsession";
import { DeliveryService } from "../src/delivery/delivery";
import { FUNCTIONAL_READINESS_WINDOW_MS, FunctionalReadiness } from "../src/functional-readiness";
import { MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry } from "../src/monitors/registry";
import { GjcCliUnavailableError, GjcCommandQueueTimeoutError } from "../src/orchestrator/broker";
import { sanitizeDiagnostic } from "../src/orchestrator/rebind";
import { BrokerSessionPort, type SessionBindInput, type SessionPort } from "../src/orchestrator/session-port";
import { TailRunner } from "../src/orchestrator/tail-runner";
import { Store } from "../src/store";
import { initializeTestBrokerAuthority, noRelay } from "./session-port.fake";

function eventIdsFromPrompt(text: string): string[] {
	const match = text.match(/\[.*\]$/s);
	if (!match) throw new Error("prompt has no event array");
	return (JSON.parse(match[0]) as Array<{ eventId: string }>).map(({ eventId }) => eventId);
}

for (const fenced of [false, true])
	test(`failed active binds deduplicate retired replay and preserve fence=${fenced}`, async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-retired-create-"));
		const database = await Store.open(join(home, "gateway.db"));
		const authority = { canonicalAgentDir: home, identity: `gjc:${home}` };
		database.transaction((tx) => database.bindings.initializeAuthority(tx, authority, false));
		const originKey = "monitor/eventtype/test.retired";
		const repo = join(home, "workspace");
		let inspectFails = false;
		let retiredCalls = 0;
		let releaseReplay!: () => void;
		const replayGate = new Promise<void>((resolve) => {
			releaseReplay = resolve;
		});
		const port = new BrokerSessionPort({
			database,
			authority,
			tailRunner: new TailRunner({ stream: noRelay, repo }),
			cli: async (args) => {
				if (args.includes("session.create")) {
					if (args[args.indexOf("--idempotency-key") + 1] === "retired-key") {
						retiredCalls++;
						await replayGate;
						if (fenced)
							throw new GjcCliError("legacy history", 0, "", { code: "operation_failed" }, [
								"lifecycle_legacy_history_ambiguous",
							]);
						return {
							exitCode: 1,
							stdout: JSON.stringify({ ok: false, error: { code: "terminal_uncertain" } }),
							stderr: "",
						};
					}
					return { exitCode: 0, stdout: JSON.stringify({ ok: true, result: { sessionId: "active" } }), stderr: "" };
				}
				if (args.includes("inspect")) {
					if (inspectFails) throw new GjcCliUnavailableError("broker unavailable");
					return {
						exitCode: 0,
						stdout: JSON.stringify({ ok: true, result: { session: { sessionId: "active", live: true } } }),
						stderr: "",
					};
				}
				throw new Error(`unexpected command ${args.join(" ")}`);
			},
		});
		try {
			await port.bind({ originKey, epoch: 1, repo });
			await Bun.sleep(0);
			database.transaction((tx) =>
				database.bindings.beginBrokerOperation(tx, authority, {
					operation: "session.create",
					scope: JSON.stringify([originKey, 0]),
					operationRef: "retired-key",
					requestJson: JSON.stringify({ cwd: repo }),
				}),
			);
			inspectFails = true;
			for (let attempt = 0; attempt < 4; attempt++) {
				await expect(port.bind({ originKey, epoch: 1, repo })).rejects.toThrow();
			}
			expect(retiredCalls).toBe(1);
			expect(database.bindings.pendingSessionCreateCount(originKey, 2)).toBe(1);
			releaseReplay();
			for (let attempt = 0; attempt < 100 && database.bindings.pendingSessionCreateCount(originKey, 2); attempt++)
				await Bun.sleep(1);
			expect(database.bindings.pendingSessionCreateCount(originKey, 2)).toBe(fenced ? 1 : 0);
			expect(retiredCalls).toBe(1);
		} finally {
			releaseReplay();
			await Bun.sleep(0);
			database.close();
			await rm(home, { recursive: true, force: true });
		}
	});

for (const fenced of [false, true])
	test(`monitor recovery journals ready sessions and respects legacy fence=${fenced}`, async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-bind-retirement-"));
		const database = await Store.open(join(home, "gateway.db"));
		try {
			const registry = new MonitorRegistry(database);
			const monitor = registry.add({
				name: "retirement",
				trigger: { kind: "cron", schedule: "* * * * *" },
				eventTypes: ["test.retirement"],
				burstPolicy: "serialize",
			});
			const originKey = `monitor/eventtype/test.retirement/parent=${monitor.monitorId}`;
			if (!fenced) database.transaction((tx) => database.bindings.bind(tx, originKey, "old-session"));
			const pipeline = new MonitorPropagator({
				database,
				registry,
				repo: home,
				model: undefined,
				serviceTier: undefined,
				memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
				delivery: new DeliveryService(database),
				emit: () => {},
				sessionPort: {
					bind: async () => {
						if (fenced)
							throw new GjcCliError("legacy history", 0, "", { code: "operation_failed" }, [
								"lifecycle_legacy_history_ambiguous",
							]);
						throw new GjcCliUnavailableError("request timed out");
					},
					hasPendingSessionCreate: () => fenced,
					runExclusive: async (_, fn) => fn(),
				} satisfies Partial<SessionPort> as unknown as SessionPort,
			});
			for (let attempt = 0; attempt < 3; attempt++) {
				const eventId = await pipeline.submitAwaitable(monitor.monitorId, "test.retirement", {});
				for (
					let wait = 0;
					wait < 200 && database.monitors.eventRows().find((row) => row.event_id === eventId)?.stage !== "failed";
					wait++
				)
					await Bun.sleep(1);
				expect(database.monitors.failure(eventId)?.code).toBe("session_bind_failed");
			}
			if (fenced) {
				expect(database.bindings.getSessionRecord(originKey)?.epoch ?? 0).toBe(0);
				expect(pipeline.sessionSafetyState(originKey).bindTimeoutFailures).toBe(0);
			} else {
				expect(database.bindings.getSessionRecord(originKey)?.epoch).toBe(1);
				expect(JSON.parse(database.core.metaGet(`monitor_retired_session:${originKey}:old-session`)!)).toMatchObject({
					sessionId: "old-session",
					epoch: 0,
				});
			}
		} finally {
			database.close();
			await rm(home, { recursive: true, force: true });
		}
	});

test("pending monitor create cap ignores intents retained under a retired authority", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-create-authority-"));
	const database = await Store.open(join(home, "gateway.db"));
	const originKey = "monitor/eventtype/test.authority";
	try {
		for (const identity of ["old", "current"]) {
			const authority = { canonicalAgentDir: home, identity };
			database.transaction((tx) => {
				database.bindings.setAuthority(tx, authority);
				database.bindings.beginBrokerOperation(tx, authority, {
					operation: "session.create",
					scope: JSON.stringify([originKey, 0]),
					operationRef: identity,
					requestJson: "{}",
				});
			});
		}
		expect(database.bindings.pendingSessionCreateCount(originKey, 2)).toBe(1);
		expect(database.transaction((tx) => database.bindings.pendingSessionCreateCount(originKey, 2, tx))).toBe(1);
	} finally {
		database.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("first-attempt bind timeout is recorded with queue context and degraded signal fires after 3 consecutive failures (#748)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-first-bind-timeout-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "first-bind-timeout-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.timeout_first_bind"],
			burstPolicy: "serialize",
			model: { preset: "claude-opus" },
		});

		let bindAttempts = 0;
		const readinessFailures: Array<{ code: string; detail: string; originKey: string; at: number }> = [];

		const failingPort: Partial<SessionPort> = {
			bind: async (_input: SessionBindInput) => {
				bindAttempts++;
				// First bind attempt times out with queue context (simulating pool saturation)
				const error = new GjcCliUnavailableError("request timed out after 30000ms queue=12 occupancy=8");
				throw error;
			},
			runExclusive: async (_, fn) => fn(),
		};

		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: failingPort as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			onReadinessFailure: (failure) => readinessFailures.push(failure),
			repo: join(home, "workspace"),
			model: undefined,
			serviceTier: undefined,
		});

		// Dispatch multiple events to accumulate consecutive first-attempt failures
		const eventIds: string[] = [];
		for (let i = 0; i < 3; i++) {
			eventIds.push(await pipeline.submitAwaitable(monitor.monitorId, "test.timeout_first_bind", {}));
		}

		// Let all 3 dispatch attempts fail
		for (let i = 0; i < 200; i++) {
			const allFailed = eventIds.every((eid) => {
				const row = database.monitors.eventRows().find((r) => r.event_id === eid);
				return row?.stage === "failed";
			});
			if (allFailed) break;
			await Bun.sleep(10);
		}

		// Three first attempts plus the automatic rebind after the third timeout.
		expect(bindAttempts).toBe(4);

		// Verify all events failed with session_bind_failed
		for (const eventId of eventIds) {
			const failure = database.monitors.failure(eventId);
			expect(failure?.code).toBe("session_bind_failed");
		}

		// Verify that the timeout error message includes queue context
		const firstFailure = database.monitors.failure(eventIds[0]);
		expect(firstFailure?.detail).toBeDefined();
		// The error message should contain timeout and broker_unavailable info
		expect(firstFailure?.detail).toMatch(/timed out|timeout/);

		// Verify degraded readiness signal was recorded after 3rd failure
		expect(readinessFailures.length).toBeGreaterThan(0);
		const degradedSignal = readinessFailures.find((f) => f.code === "monitor_bind_degraded");
		expect(degradedSignal).toBeDefined();
		expect(degradedSignal?.detail).toContain("first-attempt bind failed");
		expect(degradedSignal?.detail).toContain("#748");

		// Verify safety state reflects the consecutive failures
		const safetyState = pipeline.sessionSafetyState(
			`monitor/eventtype/test.timeout_first_bind/parent=${monitor.monitorId}`,
		);
		expect(safetyState.firstAttemptBindFailures).toBe(3);

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("GjcCommandQueueTimeoutError passes through sanitizer and classifies as session_bind_failed (#748)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-queue-timeout-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const authority = initializeTestBrokerAuthority(database, join(home, "agent"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "queue-timeout-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.queue_timeout"],
			burstPolicy: "serialize",
			model: { preset: "claude-opus" },
		});

		let bindAttempts = 0;
		const readinessFailures: Array<{ code: string; detail: string; originKey: string; at: number }> = [];

		const repo = join(home, "workspace");
		const broker = new BrokerSessionPort({
			authority,
			database,
			tailRunner: new TailRunner({ stream: noRelay, repo }),
			cli: async (args) => {
				if (!args.includes("session.create")) throw new Error(`unexpected command ${args.join(" ")}`);
				throw new GjcCommandQueueTimeoutError(30000, 4, 16, 16, "session.create", 35000, "sdk request");
			},
		});
		const failingPort: Partial<SessionPort> = {
			bind: async (input: SessionBindInput) => {
				bindAttempts++;
				if (bindAttempts === 2) {
					return { ...input, sessionId: "configure-timeout", startupModelApplied: false };
				}
				return broker.bind(input);
			},
			setModel: async () => {
				// A sanitized configuration timeout must continue the same bind streak.
				const error = new GjcCommandQueueTimeoutError(30000, 4, 16, 16, "model.profile.set", 35000, "sdk request");
				throw new Error(sanitizeDiagnostic(error.message));
			},
			runExclusive: async (_, fn) => fn(),
		};

		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: failingPort as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			onReadinessFailure: (failure) => readinessFailures.push(failure),
			repo,
			model: undefined,
			serviceTier: undefined,
		});

		// Dispatch multiple events to accumulate consecutive first-attempt failures
		const eventIds: string[] = [];
		for (let i = 0; i < 3; i++) {
			eventIds.push(await pipeline.submitAwaitable(monitor.monitorId, "test.queue_timeout", {}));
		}

		// Let all 3 dispatch attempts fail
		for (let i = 0; i < 200; i++) {
			const allFailed = eventIds.every((eid) => {
				const row = database.monitors.eventRows().find((r) => r.event_id === eid);
				return row?.stage === "failed";
			});
			if (allFailed) break;
			await Bun.sleep(10);
		}

		expect(bindAttempts).toBe(3);

		// Verify all events failed with session_bind_failed (the key test for sanitizer preservation)
		for (const eventId of eventIds) {
			const failure = database.monitors.failure(eventId);
			expect(failure?.code).toBe("session_bind_failed");
			expect(failure?.detail).toContain('"queueWaitMs":35000');
			expect(failure?.detail).toContain('"cliSubcommand":"sdk request"');
			const operation = eventId === eventIds[1] ? "model.profile.set" : "session.create";
			expect(failure?.detail).toContain(`"operation":"${operation}"`);
		}

		// Verify degraded readiness signal was recorded after 3rd failure
		expect(readinessFailures.length).toBeGreaterThan(0);
		const degradedSignal = readinessFailures.find((f) => f.code === "monitor_bind_degraded");
		expect(degradedSignal).toBeDefined();
		expect(degradedSignal?.detail).toContain("first-attempt bind failed");
		expect(degradedSignal?.detail).toContain("#748");

		// Verify safety state reflects the consecutive failures
		const safetyState = pipeline.sessionSafetyState(`monitor/eventtype/test.queue_timeout/parent=${monitor.monitorId}`);
		expect(safetyState.firstAttemptBindFailures).toBe(3);

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("first-bind degradation survives successful retries until a first-attempt success (#748)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-bind-retry-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "bind-retry-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.bind_retry"],
			burstPolicy: "serialize",
			channelTarget: { origin: { platform: "loopback", kind: "loopback", conversationId: "loopback" } },
		});

		let failNextBind = false;
		let failNextRequest = false;
		let bindAttempts = 0;
		let requestAttempts = 0;
		let firstBindFailureDetail: string | undefined;
		const readinessFailures: Array<{ code: string; detail: string }> = [];
		const readiness = new FunctionalReadiness();
		const retryingPort: Partial<SessionPort> = {
			bind: async (input: SessionBindInput) => {
				bindAttempts++;
				if (failNextBind) {
					failNextBind = false;
					throw new Error(
						'gjc sdk request failed: broker_unavailable (request timed out after 30000ms queue=12 occupancy=8 cliSubcommand="sdk session" queueWaitMs=12000 operation=session.resume)',
					);
				}
				return {
					sessionId: `retry-session-${input.epoch}`,
					epoch: input.epoch,
					originKey: input.originKey,
					repo: input.repo,
					startupModelApplied: false,
				};
			},
			request: async (input) => {
				requestAttempts++;
				if (failNextRequest) {
					failNextRequest = false;
					throw new Error("session send failed after bind");
				}
				return {
					workerOutput: {
						status: "proven",
						text: JSON.stringify(
							eventIdsFromPrompt(input.text).map((eventId) => ({ eventId, note: "retry recovered", deliver: true })),
						),
					},
				} as never;
			},
			runExclusive: async (_, fn) => fn(),
		};
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: retryingPort as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			onReadinessFailure: (failure) => {
				readinessFailures.push(failure);
				readiness.recordFailure({
					category: failure.code === "monitor_bind_degraded" ? "monitor_bind" : "monitor_delivery",
					code: failure.code,
					detail: failure.detail,
					origin: failure.originKey,
					at: failure.at,
				});
			},
			onReadinessSuccess: () => readiness.recordSuccess("monitor_delivery"),
			onFirstAttemptBindSuccess: () => readiness.recordSuccess("monitor_bind"),
			repo: join(home, "workspace"),
			model: undefined,
			serviceTier: undefined,
		});

		const sessionOrigin = `monitor/eventtype/test.bind_retry/parent=${monitor.monitorId}`;
		for (let i = 0; i < 5; i++) {
			failNextBind = true;
			const eventId = await pipeline.submitAwaitable(monitor.monitorId, "test.bind_retry", { tick: i });
			expect(database.monitors.eventGet(eventId)?.stage).toBe("failed");
			expect(database.monitors.failure(eventId)?.code).toBe("session_bind_failed");
			if (i === 0) firstBindFailureDetail = database.monitors.failure(eventId)?.detail;
			expect(pipeline.sessionSafetyState(sessionOrigin).firstAttemptBindFailures).toBe(i + 1);

			await pipeline.reconcile();

			expect(database.monitors.eventGet(eventId)?.stage).toBe("authored");
			expect(pipeline.sessionSafetyState(sessionOrigin).firstAttemptBindFailures).toBe(i + 1);
			expect(requestAttempts).toBe(i + 1);

			const event = database.monitors.eventGet(eventId);
			const delivery = database.outbox.unsettledRows().find((row) => row.turnId === event?.batch_id);
			expect(delivery).toBeDefined();
			if (!delivery) throw new Error("retry-success delivery was not enqueued");
			database.transaction((tx) => {
				database.outbox.confirm(tx, delivery.deliveryId);
				database.monitors.settleForTurn(tx, delivery.turnId, "delivered");
			});
			readiness.recordSuccess("delivery");
			readiness.recordSuccess("monitor_delivery");
			expect(readiness.snapshot().ready).toBe(i < 2);
		}

		expect(bindAttempts).toBe(10);
		expect(requestAttempts).toBe(5);
		expect(readinessFailures.find((failure) => failure.code === "monitor_bind_degraded")).toBeDefined();
		expect(readiness.snapshot()).toMatchObject({
			ready: false,
			failure: { category: "monitor_bind", code: "monitor_bind_degraded" },
		});
		// A first-attempt bind that succeeds proves binding recovered even when the
		// authoring turn itself then fails.
		failNextRequest = true;
		const requestFailureId = await pipeline.submitAwaitable(monitor.monitorId, "test.bind_retry", { tick: 5 });
		expect(database.monitors.eventGet(requestFailureId)?.stage).toBe("failed");
		expect(database.monitors.failure(requestFailureId)?.code).not.toBe("session_bind_failed");
		expect(pipeline.sessionSafetyState(sessionOrigin).firstAttemptBindFailures).toBe(0);
		expect(readiness.snapshot().failure?.category).not.toBe("monitor_bind");
		const firstAttemptSuccessId = await pipeline.submitAwaitable(monitor.monitorId, "test.bind_retry", { tick: 6 });
		expect(database.monitors.eventGet(firstAttemptSuccessId)?.stage).toBe("authored");
		expect(pipeline.sessionSafetyState(sessionOrigin).firstAttemptBindFailures).toBe(0);
		expect(readiness.snapshot()).toMatchObject({ ready: true, failure: null });
		expect(firstBindFailureDetail).toContain('"operation":"session.resume"');
		expect(firstBindFailureDetail).toContain('"dispatch_operation":"bind"');
		expect(firstBindFailureDetail).toContain('"cliSubcommand":"sdk session"');
		expect(firstBindFailureDetail).toContain('"queueWaitMs":12000');
		expect(firstBindFailureDetail).toContain('"queueLength":12');
		expect(firstBindFailureDetail).toContain('"poolOccupancy":8');

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("first-attempt bind failure counter resets on successful bind (#748)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-bind-reset-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "retry-success-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.retry_success"],
			burstPolicy: "serialize",
		});

		const readinessFailures: Array<{ code: string; detail: string }> = [];
		const sessionSafetyStates: Map<string, { firstAttemptBindFailures: number }> = new Map();

		// Track binding behavior: fail 3 times on first attempts, then succeed
		let bindAttempts = 0;
		const flakyPort: Partial<SessionPort> = {
			bind: async (input: SessionBindInput) => {
				bindAttempts++;
				// Fail the first 3 attempts with a timeout
				if (bindAttempts <= 3) {
					const error = new GjcCliUnavailableError("request timed out after 30000ms queue=5 occupancy=4");
					throw error;
				}
				// Then succeed
				return {
					sessionId: `test-session-${input.epoch}`,
					epoch: input.epoch,
					originKey: input.originKey,
					repo: input.repo,
					startupModelApplied: false,
				};
			},
			request: async (input) =>
				({
					workerOutput: {
						status: "proven",
						text: JSON.stringify(
							eventIdsFromPrompt(input.text).map((eventId) => ({
								eventId,
								note: "Checked; nothing to deliver.",
								deliver: false,
							})),
						),
					},
				}) as never,
			runExclusive: async (_, fn) => fn(),
		};

		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: flakyPort as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			onReadinessFailure: (failure) => {
				readinessFailures.push(failure);
				if (failure.code === "monitor_bind_degraded") {
					sessionSafetyStates.set(failure.originKey, { firstAttemptBindFailures: 3 });
				}
			},
			repo: join(home, "workspace"),
			model: undefined,
			serviceTier: undefined,
		});

		const originKey = `monitor/eventtype/test.retry_success/parent=${monitor.monitorId}`;

		// All three first binds fail; the third event recovers on an inline rebind.
		const firstEvents: string[] = [];
		for (let i = 0; i < 3; i++) {
			firstEvents.push(await pipeline.submitAwaitable(monitor.monitorId, "test.retry_success", {}));
		}
		expect(database.monitors.eventGet(firstEvents[2])?.stage).toBe("authored_no_delivery");
		expect(database.monitors.failure(firstEvents[2])).toBeUndefined();
		expect(bindAttempts).toBe(4);
		const summaryNow = Date.now();
		expect(
			database.monitors.firstAttemptBindSummary(
				new Date(summaryNow - 60_000).toISOString(),
				new Date(summaryNow + 60_000).toISOString(),
			),
		).toMatchObject({
			totalEvents: 3,
			firstAttemptFailures: 3,
			byOperation: { bind: 3 },
			byCliSubcommand: { unknown: 3 },
		});

		// Wait for degraded signal
		for (let i = 0; i < 200; i++) {
			const degraded = readinessFailures.find((f) => f.code === "monitor_bind_degraded");
			if (degraded) break;
			await Bun.sleep(10);
		}

		// Verify degraded signal was set after 3 first-attempt failures
		const degradedSignal = readinessFailures.find((f) => f.code === "monitor_bind_degraded");
		expect(degradedSignal).toBeDefined();
		expect(degradedSignal?.detail).toContain("first-attempt bind failed");

		// After 3 first-attempt failures, the counter should be 3
		let safetyState = pipeline.sessionSafetyState(originKey);
		expect(safetyState.firstAttemptBindFailures).toBe(3);

		// The automatic rebind was a retry; a later first-attempt success clears the streak.
		const successEventId = await pipeline.submitAwaitable(monitor.monitorId, "test.retry_success", {});

		// Wait for the first-attempt dispatch to succeed without delivery.
		for (let i = 0; i < 200; i++) {
			const row = database.monitors.eventRows().find((r) => r.event_id === successEventId);
			if (row?.stage === "authored_no_delivery") break;
			await Bun.sleep(10);
		}

		expect(bindAttempts).toBe(5);
		expect(database.monitors.eventGet(successEventId)?.stage).toBe("authored_no_delivery");

		// Verify counter was reset after successful bind
		safetyState = pipeline.sessionSafetyState(originKey);
		expect(safetyState.firstAttemptBindFailures).toBe(0);

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("queue timeout error includes pool occupancy in error message (#748)", async () => {
	// Test that GjcCommandQueueTimeoutError captures and reports queue context
	const error1 = new GjcCommandQueueTimeoutError(30000);
	expect(error1.message).toContain("timed out");

	const error2 = new GjcCommandQueueTimeoutError(30000, 12, 8, 16);
	expect(error2.message).toContain("queue=12");
	expect(error2.message).toContain("occupancy=8/16");
	expect(error2.queueLength).toBe(12);
	expect(error2.poolOccupancy).toBe(8);
	expect(error2.poolSize).toBe(16);

	const error3 = new GjcCommandQueueTimeoutError(30000, 12, 8, 16, "session.resume");
	expect(error3.message).toContain("operation=session.resume");
	expect(error3.operation).toBe("session.resume");

	const unavailable = new GjcCliUnavailableError("request timed out after 30000ms", "session.create");
	expect(unavailable.message).toContain("operation=session.create");
	expect(unavailable.operation).toBe("session.create");
});

test("first-attempt bind recovery clears degradation before payload preparation fails (#748)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-bind-payload-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "bind-payload-failure",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["memory.debloat"],
			burstPolicy: "serialize",
		});
		const brokenRoot = join(home, "cyclic-memory-root");
		await symlink(brokenRoot, brokenRoot);
		let failBind = true;
		const readiness = new FunctionalReadiness();
		const port: Partial<SessionPort> = {
			bind: async (input) => {
				if (failBind) throw new GjcCliUnavailableError("request timed out");
				return {
					sessionId: "s",
					epoch: input.epoch,
					originKey: input.originKey,
					repo: input.repo,
					startupModelApplied: false,
				};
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
			memoryDebloat: { root: brokenRoot, thresholdBytes: 10 },
			onReadinessFailure: (failure) =>
				readiness.recordFailure({
					category: failure.code === "monitor_bind_degraded" ? "monitor_bind" : "monitor_delivery",
					code: failure.code,
					detail: failure.detail,
					origin: failure.originKey,
					at: failure.at,
				}),
			onFirstAttemptBindSuccess: () => readiness.recordSuccess("monitor_bind"),
		});
		for (let i = 0; i < 3; i++) await pipeline.submitAwaitable(monitor.monitorId, "memory.debloat", {});
		expect(readiness.snapshot().failure?.category).toBe("monitor_bind");
		failBind = false;
		const id = await pipeline.submitAwaitable(monitor.monitorId, "memory.debloat", {});
		expect(database.monitors.eventGet(id)?.stage).toBe("failed");
		expect(database.monitors.failure(id)?.code).not.toBe("session_bind_failed");
		expect(
			pipeline.sessionSafetyState(`monitor/eventtype/memory.debloat/parent=${monitor.monitorId}`)
				.firstAttemptBindFailures,
		).toBe(0);
		expect(readiness.snapshot().failure?.category).not.toBe("monitor_bind");
		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test.each([
	"recover",
	"expire",
	"disable",
	"remove",
	"change",
])("monitor_bind tracks only active degraded origins: %s (#748)", async (scenario) => {
	let now = Date.now();
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-multi-origin-bind-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const readiness = new FunctionalReadiness();

		// Create monitors for two different origin types
		const monitorA = registry.add({
			name: "multi-origin-test-a",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.multi_a"],
			burstPolicy: "serialize",
		});

		const monitorB = registry.add({
			name: "multi-origin-test-b",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.multi_b"],
			burstPolicy: "serialize",
		});

		let originAWillFail = true;
		let originBWillFail = false;

		const multiOriginPort: Partial<SessionPort> = {
			bind: async (input: SessionBindInput) => {
				const isOriginA = input.originKey.includes("multi_a");

				if ((isOriginA && originAWillFail) || (!isOriginA && originBWillFail)) {
					throw new GjcCliUnavailableError("request timed out after 30000ms queue=12 occupancy=8");
				}

				return {
					sessionId: `session-${input.epoch}`,
					epoch: input.epoch,
					originKey: input.originKey,
					repo: input.repo,
					startupModelApplied: false,
				};
			},
			request: async (input) =>
				({
					workerOutput: {
						status: "proven",
						text: JSON.stringify(
							eventIdsFromPrompt(input.text).map((eventId) => ({
								eventId,
								note: "Checked; nothing to deliver.",
								deliver: false,
							})),
						),
					},
				}) as never,
			runExclusive: async (_, fn) => fn(),
		};

		const readinessFailures: Array<{ code: string; detail: string; originKey: string }> = [];
		const readinessSuccesses: Array<{ originKey: string }> = [];

		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: multiOriginPort as SessionPort,
			// Let separate clock reads diverge so restoring A cannot silently shift its TTL.
			now: () => ++now,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			onReadinessFailure: (failure) => {
				readiness.recordFailure({
					category: failure.code === "monitor_bind_degraded" ? "monitor_bind" : "monitor_delivery",
					code: failure.code,
					detail: failure.detail,
					origin: failure.originKey,
					at: failure.at,
				});
				readinessFailures.push(failure);
			},
			onReadinessSuccess: () => readiness.recordSuccess("monitor_delivery"),
			onFirstAttemptBindSuccess: (input) => {
				readinessSuccesses.push(input);
				readiness.recordSuccess("monitor_bind");
			},
			repo: join(home, "workspace"),
			model: undefined,
			serviceTier: undefined,
		});

		const originKeyA = `monitor/eventtype/test.multi_a/parent=${monitorA.monitorId}`;
		const originKeyB = `monitor/eventtype/test.multi_b/parent=${monitorB.monitorId}`;

		// Step 1: Submit 3 events to monitorA that will all fail on first attempt
		const failingEventIds: string[] = [];
		for (let i = 0; i < 3; i++) {
			const eid = await pipeline.submitAwaitable(monitorA.monitorId, "test.multi_a", {});
			failingEventIds.push(eid);
			// Wait for failure to be recorded
			for (let j = 0; j < 200; j++) {
				const row = database.monitors.eventGet(eid);
				if (row?.stage === "failed") break;
				await Bun.sleep(5);
			}
		}

		// Wait for monitor_bind_degraded to be recorded (happens on 3rd failure)
		for (let i = 0; i < 200; i++) {
			if (readinessFailures.find((f) => f.code === "monitor_bind_degraded")) break;
			await Bun.sleep(10);
		}

		// Verify monitorA is degraded
		const degradedFailure = readinessFailures.find((f) => f.code === "monitor_bind_degraded");
		expect(degradedFailure).toBeDefined();
		const stateA = pipeline.sessionSafetyState(originKeyA);
		expect(stateA.firstAttemptBindFailures).toBe(3);
		const originalA = readiness.snapshot(now).failure;
		expect(originalA?.origin).toBe(originKeyA);
		if (scenario === "expire") now += FUNCTIONAL_READINESS_WINDOW_MS;
		else now++;
		originBWillFail = true;
		for (let i = 0; i < 3; i++) {
			await pipeline.submitAwaitable(monitorB.monitorId, "test.multi_b", {});
			if (i < 2)
				expect(readinessFailures.some((f) => f.originKey === originKeyB && f.code === "monitor_bind_degraded")).toBe(
					false,
				);
		}
		expect(readiness.snapshot(now).failure?.origin).toBe(originKeyB);
		if (scenario === "disable") registry.update({ monitorId: monitorA.monitorId, enabled: false });
		if (scenario === "remove") registry.remove(monitorA.monitorId);
		if (scenario === "change") registry.update({ monitorId: monitorA.monitorId, eventTypes: ["test.other"] });

		originBWillFail = false;
		const successBEventId = await pipeline.submitAwaitable(monitorB.monitorId, "test.multi_b", {});

		// Wait for B to succeed
		for (let i = 0; i < 200; i++) {
			const row = database.monitors.eventGet(successBEventId);
			if (row?.stage === "authored_no_delivery") break;
			await Bun.sleep(10);
		}

		// Verify: B succeeded
		expect(database.monitors.eventGet(successBEventId)?.stage).toBe("authored_no_delivery");
		const stateB = pipeline.sessionSafetyState(originKeyB);
		expect(stateB.firstAttemptBindFailures).toBe(0);
		if (scenario !== "recover") {
			expect(readiness.snapshot(now).ready).toBe(true);
			database.close();
			return;
		}
		expect(readiness.snapshot(now).failure).toEqual(originalA);
		// B's success should NOT have triggered readinessSuccesses because A is still degraded
		const successesAfterB = readinessSuccesses.length;
		expect(successesAfterB).toBe(0); // No first-attempt bind success yet because A is still degraded

		// Step 3: Now allow A to succeed and submit an event
		originAWillFail = false;
		const successAEventId = await pipeline.submitAwaitable(monitorA.monitorId, "test.multi_a", {});

		// Wait for A to succeed
		for (let i = 0; i < 200; i++) {
			const row = database.monitors.eventGet(successAEventId);
			if (row?.stage === "authored_no_delivery") break;
			await Bun.sleep(10);
		}

		// Verify: A succeeded and now the readiness observer was called
		expect(database.monitors.eventGet(successAEventId)?.stage).toBe("authored_no_delivery");
		const stateAFinal = pipeline.sessionSafetyState(originKeyA);
		expect(stateAFinal.firstAttemptBindFailures).toBe(0);
		// Now the readiness success should have been recorded
		expect(readinessSuccesses.length).toBe(1);

		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("first-attempt bind observation commits atomically with epoch rotation and survives recovery (#748)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-bind-atomic-"));
	const path = join(home, "gateway.db");
	try {
		const database = await Store.open(path);
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "bind-atomic-test",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.atomic_observation"],
			burstPolicy: "serialize",
		});
		const originKey = `monitor/eventtype/test.atomic_observation/parent=${monitor.monitorId}`;
		// One more failure reaches the rotation threshold so the next dispatch
		// exercises the epoch rotation and observation commit together.
		database.core.metaSet(
			`monitor_bind_timeout:${originKey}`,
			JSON.stringify({ count: 2, epoch: 0, timestamp: Date.now() }),
		);
		const raw = new Database(path);
		raw.exec(
			"CREATE TRIGGER abort_bind_observation BEFORE INSERT ON monitor_first_attempt_bind_observations BEGIN SELECT RAISE(ABORT, 'simulated crash'); END;",
		);
		raw.close();
		let bindAttempts = 0;
		const port: Partial<SessionPort> = {
			bind: async (input: SessionBindInput) => {
				bindAttempts++;
				if (bindAttempts <= 2) throw new GjcCliUnavailableError("request timed out after 30000ms queue=5 occupancy=4");
				return {
					sessionId: `atomic-session-${input.epoch}`,
					epoch: input.epoch,
					originKey: input.originKey,
					repo: input.repo,
					startupModelApplied: false,
				};
			},
			request: async (input) =>
				({
					workerOutput: {
						status: "proven",
						text: JSON.stringify(
							eventIdsFromPrompt(input.text).map((eventId) => ({
								eventId,
								note: "Checked; nothing to deliver.",
								deliver: false,
							})),
						),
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
			model: undefined,
			serviceTier: undefined,
		});
		await pipeline.submitAwaitable(monitor.monitorId, "test.atomic_observation", { tick: 0 });
		// The blocked observation insert rolls the epoch rotation back with it; no
		// durable state can show a rotated epoch without first-attempt provenance.
		expect(database.bindings.getSessionRecord(originKey)?.epoch ?? 0).toBe(0);
		const blocked = new Database(path, { readonly: true });
		try {
			expect(blocked.query("SELECT COUNT(*) AS count FROM monitor_first_attempt_bind_observations").get()).toEqual({
				count: 0,
			});
		} finally {
			blocked.close();
		}
		const reopen = new Database(path);
		reopen.exec("DROP TRIGGER abort_bind_observation");
		reopen.close();
		const recovered = await pipeline.submitAwaitable(monitor.monitorId, "test.atomic_observation", { tick: 1 });
		expect(database.monitors.eventGet(recovered)?.stage).toBe("authored_no_delivery");
		expect(database.bindings.getSessionRecord(originKey)?.epoch).toBe(1);
		database.close();
		const persisted = new Database(path, { readonly: true });
		try {
			expect(persisted.query("SELECT event_id FROM monitor_first_attempt_bind_observations").all()).toEqual([
				{ event_id: recovered },
			]);
		} finally {
			persisted.close();
		}
		const reopened = await Store.open(path);
		try {
			const now = Date.now();
			const summary = reopened.monitors.firstAttemptBindSummary(
				new Date(now - 60_000).toISOString(),
				new Date(now + 60_000).toISOString(),
			);
			expect(summary).toMatchObject({
				totalEvents: 2,
				firstAttemptFailures: 2,
				byOperation: { bind: 2 },
				byCliSubcommand: { unknown: 2 },
			});
		} finally {
			reopened.close();
		}
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("startup recovery classifies the first physical bind independently of the retry budget (#748)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-startup-first-bind-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "startup-first-bind",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.startup_first_bind"],
			burstPolicy: "serialize",
		});
		const port: Partial<SessionPort> = {
			bind: async () => {
				throw new GjcCliUnavailableError(
					'request timed out after 30000ms queue=5 occupancy=4 operation=session.create cliSubcommand="sdk request"',
				);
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
		const eventId = crypto.randomUUID();
		database.transaction((tx) =>
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "test.startup_first_bind",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			}),
		);
		await pipeline.reconcile();
		const row = database.monitors.eventGet(eventId);
		expect(row?.dispatch_attempts).toBe(1);
		expect(row?.stage).toBe("failed");
		const failure = database.monitors.failure(eventId);
		expect(failure?.code).toBe("session_bind_failed");
		expect(failure?.detail).toContain('"phase":"bind"');
		expect(failure?.detail).toContain('"attempt":1');
		const now = Date.now();
		expect(
			database.monitors.firstAttemptBindSummary(
				new Date(now - 60_000).toISOString(),
				new Date(now + 60_000).toISOString(),
			),
		).toMatchObject({
			totalEvents: 1,
			firstAttemptFailures: 1,
			byOperation: { "session.create": 1 },
			byCliSubcommand: { "sdk request": 1 },
		});
		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("startup recovery discards a pre-invoke bind reservation so the first physical bind failure stays attempt 1 (#748)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-bind-reservation-restart-"));
	const path = join(home, "gateway.db");
	try {
		const database = await Store.open(path);
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "reservation-restart",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.reservation_restart"],
			burstPolicy: "serialize",
		});
		const eventId = crypto.randomUUID();
		database.transaction((tx) =>
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "test.reservation_restart",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			}),
		);
		// Simulate a stop after the reservation commit but before the invocation marker
		// or the physical SessionPort.bind call.
		expect(database.transaction(() => database.monitors.eventRecordBindAttempt(eventId))).toBe(1);
		database.close();

		const reopened = await Store.open(path);
		const reopenedRegistry = new MonitorRegistry(reopened);
		let bindAttempts = 0;
		const port: Partial<SessionPort> = {
			bind: async () => {
				bindAttempts++;
				throw new GjcCliUnavailableError(
					'request timed out after 30000ms queue=5 occupancy=4 operation=session.create cliSubcommand="sdk request"',
				);
			},
			runExclusive: async (_, fn) => fn(),
		};
		const pipeline = new MonitorPropagator({
			database: reopened,
			registry: reopenedRegistry,
			sessionPort: port as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(reopened),
			emit: () => {},
			repo: join(home, "workspace"),
			model: undefined,
			serviceTier: undefined,
		});
		try {
			await pipeline.reconcile();
			expect(bindAttempts).toBe(1);
			expect(reopened.monitors.eventGet(eventId)?.stage).toBe("failed");
			const failure = reopened.monitors.failure(eventId);
			expect(failure?.code).toBe("session_bind_failed");
			expect(failure?.detail).toContain('"attempt":1');
			const raw = new Database(path, { readonly: true });
			try {
				const state = raw.query("SELECT value FROM meta WHERE key = ?").get(`monitor_bind_attempts:${eventId}`) as {
					value: string;
				} | null;
				expect(state).not.toBeNull();
				expect(JSON.parse(state?.value ?? "null")).toEqual({ attempt: 1, invoked: true });
			} finally {
				raw.close();
			}
			const now = Date.now();
			expect(
				reopened.monitors.firstAttemptBindSummary(
					new Date(now - 60_000).toISOString(),
					new Date(now + 60_000).toISOString(),
				),
			).toMatchObject({
				totalEvents: 1,
				firstAttemptFailures: 1,
				truncated: false,
				byOperation: { "session.create": 1 },
				byCliSubcommand: { "sdk request": 1 },
			});
		} finally {
			reopened.close();
		}
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("legacy failed-event replay seeds prior bind state so readiness does not count it as first-attempt (#748)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-legacy-bind-replay-"));
	const path = join(home, "gateway.db");
	try {
		const database = await Store.open(path);
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "legacy-bind-replay",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.legacy_bind_replay"],
			burstPolicy: "serialize",
		});
		const originKey = `monitor/eventtype/test.legacy_bind_replay/parent=${monitor.monitorId}`;
		const eventId = crypto.randomUUID();
		database.transaction((tx) => {
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "test.legacy_bind_replay",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			});
			database.monitors.eventIncrementAttempts(tx, eventId);
			database.monitors.eventUpdate(tx, eventId, "failed");
			database.monitors.failureRecord(
				tx,
				eventId,
				"session_bind_failed",
				`dispatch phase failed (session_bind_failed): legacy timeout ${JSON.stringify({
					phase: "bind",
					sessionId: null,
					origin: originKey,
					attempt: 1,
				})}`,
			);
		});
		const raw = new Database(path);
		try {
			raw
				.query("UPDATE monitor_events SET updated_at = ? WHERE event_id = ?")
				.run(new Date(Date.now() - 11 * 60_000).toISOString(), eventId);
			expect(raw.query("SELECT value FROM meta WHERE key = ?").get(`monitor_bind_attempts:${eventId}`)).toBeNull();
		} finally {
			raw.close();
		}
		let bindAttempts = 0;
		const port: Partial<SessionPort> = {
			bind: async () => {
				bindAttempts++;
				throw new GjcCliUnavailableError(
					'request timed out after 30000ms queue=5 occupancy=4 operation=session.create cliSubcommand="sdk request"',
				);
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
		await pipeline.reconcile();
		expect(bindAttempts).toBe(1);
		const failure = database.monitors.failure(eventId);
		expect(failure?.code).toBe("session_bind_failed");
		expect(failure?.detail).toContain('"attempt":2');
		expect(failure?.detail).toContain('"dispatch_attempt":3');
		expect(pipeline.sessionSafetyState(originKey).firstAttemptBindFailures).toBe(0);
		const persisted = new Database(path, { readonly: true });
		try {
			const state = persisted.query("SELECT value FROM meta WHERE key = ?").get(`monitor_bind_attempts:${eventId}`) as {
				value: string;
			} | null;
			expect(JSON.parse(state?.value ?? "null")).toEqual({ attempt: 2, invoked: true });
		} finally {
			persisted.close();
		}
		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("startup recovery records an inline-recovered first bind observation independently of the retry budget (#748)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-startup-inline-bind-"));
	const path = join(home, "gateway.db");
	try {
		const database = await Store.open(path);
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "startup-inline-bind",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.startup_inline_bind"],
			burstPolicy: "serialize",
		});
		const originKey = `monitor/eventtype/test.startup_inline_bind/parent=${monitor.monitorId}`;
		database.core.metaSet(
			`monitor_bind_timeout:${originKey}`,
			JSON.stringify({ count: 2, epoch: 0, timestamp: Date.now() }),
		);
		let bindAttempts = 0;
		const port: Partial<SessionPort> = {
			bind: async (input: SessionBindInput) => {
				bindAttempts++;
				if (bindAttempts === 1) throw new GjcCliUnavailableError("request timed out after 30000ms queue=5 occupancy=4");
				return {
					sessionId: "startup-recovered-session",
					epoch: input.epoch,
					originKey: input.originKey,
					repo: input.repo,
					startupModelApplied: false,
				};
			},
			request: async (input) =>
				({
					workerOutput: {
						status: "proven",
						text: JSON.stringify(
							eventIdsFromPrompt(input.text).map((eventId) => ({
								eventId,
								note: "Checked; nothing to deliver.",
								deliver: false,
							})),
						),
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
			model: undefined,
			serviceTier: undefined,
		});
		const eventId = crypto.randomUUID();
		database.transaction((tx) =>
			database.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "test.startup_inline_bind",
				payloadJson: "{}",
				firedAt: new Date().toISOString(),
			}),
		);
		await pipeline.reconcile();
		expect(database.monitors.eventGet(eventId)?.dispatch_attempts).toBe(1);
		expect(database.monitors.eventGet(eventId)?.stage).toBe("authored_no_delivery");
		expect(database.monitors.failure(eventId)).toBeUndefined();
		expect(bindAttempts).toBe(2);
		const raw = new Database(path, { readonly: true });
		try {
			expect(raw.query("SELECT event_id FROM monitor_first_attempt_bind_observations").all()).toEqual([
				{ event_id: eventId },
			]);
		} finally {
			raw.close();
		}
		const now = Date.now();
		expect(
			database.monitors.firstAttemptBindSummary(
				new Date(now - 60_000).toISOString(),
				new Date(now + 60_000).toISOString(),
			),
		).toMatchObject({ totalEvents: 1, firstAttemptFailures: 1, byOperation: { bind: 1 } });
		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("long event types preserve first-attempt bind classification under the 500-char detail cap (#748)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-long-event-bind-"));
	try {
		const database = await Store.open(join(home, "gateway.db"));
		const registry = new MonitorRegistry(database);
		const eventType = `test.${"a".repeat(251)}`;
		expect(eventType.length).toBe(256);
		const monitor = registry.add({
			name: "long-event-bind",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: [eventType],
			burstPolicy: "serialize",
		});
		const port: Partial<SessionPort> = {
			bind: async () => {
				throw new GjcCliUnavailableError(
					'request timed out after 30000ms queue=12 occupancy=8 operation=session.resume cliSubcommand="sdk session"',
				);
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
		const eventId = await pipeline.submitAwaitable(monitor.monitorId, eventType, {});
		const failure = database.monitors.failure(eventId);
		expect(failure?.code).toBe("session_bind_failed");
		expect(failure?.detail.length).toBeLessThanOrEqual(500);
		expect(failure?.detail).toContain('"phase":"bind"');
		expect(failure?.detail).toContain('"attempt":1');
		expect(failure?.detail).toContain('"operation":"session.resume"');
		expect(failure?.detail).toContain('"cliSubcommand":"sdk session"');
		const now = Date.now();
		expect(
			database.monitors.firstAttemptBindSummary(
				new Date(now - 60_000).toISOString(),
				new Date(now + 60_000).toISOString(),
			),
		).toMatchObject({
			totalEvents: 1,
			firstAttemptFailures: 1,
			byOperation: { "session.resume": 1 },
			byCliSubcommand: { "sdk session": 1 },
		});
		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("inline recovery defers rotation when a fenced first-bind observation cannot be confirmed (#748)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-monitor-fenced-observation-"));
	const path = join(home, "gateway.db");
	try {
		const database = await Store.open(path);
		const registry = new MonitorRegistry(database);
		const monitor = registry.add({
			name: "fenced-observation",
			trigger: { kind: "cron", schedule: "* * * * *" },
			eventTypes: ["test.fenced_observation"],
			burstPolicy: "serialize",
		});
		const originKey = `monitor/eventtype/test.fenced_observation/parent=${monitor.monitorId}`;
		database.core.metaSet(
			`monitor_bind_timeout:${originKey}`,
			JSON.stringify({ count: 2, epoch: 0, timestamp: Date.now() }),
		);
		let now = Date.now();
		let bindAttempts = 0;
		const port: Partial<SessionPort> = {
			bind: async (input: SessionBindInput) => {
				bindAttempts++;
				if (bindAttempts === 1) {
					now += 20 * 60_000;
					throw new GjcCliUnavailableError("request timed out after 30000ms queue=5 occupancy=4");
				}
				return {
					sessionId: "unexpected-rebind-session",
					epoch: input.epoch,
					originKey: input.originKey,
					repo: input.repo,
					startupModelApplied: false,
				};
			},
			request: async () => ({ workerOutput: { status: "proven", text: "[]" } }) as never,
			runExclusive: async (_, fn) => fn(),
		};
		const pipeline = new MonitorPropagator({
			database,
			registry,
			sessionPort: port as SessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(database),
			emit: () => {},
			now: () => now,
			repo: join(home, "workspace"),
			model: undefined,
			serviceTier: undefined,
		});
		const eventId = await pipeline.submitAwaitable(monitor.monitorId, "test.fenced_observation", {});
		expect(bindAttempts).toBe(1);
		expect(database.bindings.getSessionRecord(originKey)?.epoch ?? 0).toBe(0);
		expect(database.monitors.eventGet(eventId)?.stage).toBe("batched");
		expect(database.monitors.failure(eventId)).toBeUndefined();
		const raw = new Database(path, { readonly: true });
		try {
			expect(raw.query("SELECT COUNT(*) AS count FROM monitor_first_attempt_bind_observations").get()).toEqual({
				count: 0,
			});
		} finally {
			raw.close();
		}
		database.close();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});
