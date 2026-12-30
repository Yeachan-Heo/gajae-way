import { afterEach, describe, expect, test } from "bun:test";
import { chmod, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { GatewayConfig } from "../src/config";
import { DeliveryService } from "../src/delivery/delivery";
import {
	evaluateScriptPreAuthorCheck,
	preAuthorStateKey,
	readPreAuthorState,
	recordPreAuthorSettlement,
} from "../src/monitors/pre-author-check";
import { MONITOR_AUTHORING_HEADER, MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry, validateSpec } from "../src/monitors/registry";
import { MonitorRuntime } from "../src/monitors/runtime";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import {
	attachTestBrokerOwnership,
	initializeTestBrokerAuthority,
	sessionPortFromResponder,
} from "./session-port.fake";

const tempDirs: string[] = [];
const activeStops: Array<() => Promise<void> | void> = [];

afterEach(async () => {
	for (const stop of activeStops.splice(0).reverse()) await stop();
	for (const dir of tempDirs.splice(0)) await rm(dir, { recursive: true, force: true });
});

async function waitFor<T>(read: () => T | undefined, label: string, timeoutMs = 4_000): Promise<T> {
	const deadline = Date.now() + timeoutMs;
	while (Date.now() < deadline) {
		const value = read();
		if (value !== undefined) return value;
		await Bun.sleep(10);
	}
	throw new Error(`timed out waiting for ${label}`);
}

async function makeTempScript(scriptRoot: string, name: string, body: string): Promise<string> {
	const scriptPath = join(scriptRoot, name);
	await writeFile(scriptPath, `#!/bin/sh\n${body}\n`, "utf8");
	await chmod(scriptPath, 0o755);
	return scriptPath;
}

function makeConfig(home: string, scriptRoot: string): GatewayConfig {
	return {
		schemaVersion: 1,
		home,
		gjc: { agentDir: join(home, "agent") },
		configPath: join(home, "config.json"),
		socketPath: join(home, "gateway.sock"),
		dbPath: join(home, "gateway.db"),
		scriptRoot,
		logVerbosity: "info",
	};
}

function completeObservation(
	revision: string,
	overrides: Partial<{
		proofRef: string;
		pendingDecision: boolean;
		dueFollowUp: boolean;
		timeDependent: boolean;
		coverageGap: boolean;
	}> = {},
): string {
	return JSON.stringify({
		kind: "complete",
		revision,
		proofRef: overrides.proofRef ?? `proof-${revision}`,
		coverage: "all-inputs",
		pendingDecision: overrides.pendingDecision ?? false,
		dueFollowUp: overrides.dueFollowUp ?? false,
		timeDependent: overrides.timeDependent ?? false,
		coverageGap: overrides.coverageGap ?? false,
	});
}

describe("monitor opt-in pre-author change check (#940)", () => {
	test("validates preAuthorCheck trigger option and rejects incompatible combinations", () => {
		expect(() =>
			validateSpec({
				name: "valid-precheck",
				trigger: { kind: "script", command: ["/bin/echo"], intervalMs: 1000, preAuthorCheck: "json-v1" },
				eventTypes: ["watch.changed"],
			}),
		).not.toThrow();

		expect(() =>
			validateSpec({
				name: "bad-mode",
				trigger: {
					kind: "script",
					command: ["/bin/echo"],
					intervalMs: 1000,
					preAuthorCheck: "shell-v0" as never,
				},
				eventTypes: ["watch.changed"],
			}),
		).toThrow('monitor trigger.preAuthorCheck must be "json-v1"');

		expect(() =>
			validateSpec({
				name: "cron-precheck",
				trigger: { kind: "cron", schedule: "* * * * *", preAuthorCheck: "json-v1" } as never,
				eventTypes: ["watch.changed"],
			}),
		).toThrow("only supported on script triggers");

		expect(() =>
			validateSpec({
				name: "continuous-precheck",
				continuousCoverage: true,
				trigger: {
					kind: "script",
					command: ["/bin/echo"],
					intervalMs: 1000,
					preAuthorCheck: "json-v1",
					coverageCheckpoints: [{ source: "s1", from: "2026-12-01T00:00:00.000Z", to: "2026-12-01T01:00:00.000Z" }],
				},
				eventTypes: ["watch.changed"],
			}),
		).toThrow("cannot be combined with continuousCoverage");
	});

	test("skips authoring on proven unchanged ticks, keeps schedule alive, and catches subsequent changes", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-precheck-live-"));
		const scriptRoot = await mkdtemp(join(tmpdir(), "gajaeway-precheck-scripts-"));
		tempDirs.push(home, scriptRoot);

		const stateFile = join(home, "source-state.json");
		await writeFile(stateFile, completeObservation("rev-1"), "utf8");
		const scriptPath = await makeTempScript(scriptRoot, "check.sh", `cat "${stateFile}"`);

		const config = makeConfig(home, scriptRoot);
		const db = await Store.open(config.dbPath);
		activeStops.push(() => db.close());

		let authorCalls = 0;
		const authoredRevisions: string[] = [];
		const sessionPort = sessionPortFromResponder({
			bind: (key, epoch) => `${key}-session-${epoch}`,
			respond: async (_sessionId, text) => {
				if (!text.startsWith(MONITOR_AUTHORING_HEADER)) return "[SILENT]";
				authorCalls++;
				const match = text.match(/\[.*\]$/s);
				if (!match) throw new Error("missing event payload array");
				const events = JSON.parse(match[0]) as Array<{
					eventId: string;
					payload: { preAuthorCheck?: { revision?: string } };
				}>;
				for (const event of events) {
					if (event.payload.preAuthorCheck?.revision) authoredRevisions.push(event.payload.preAuthorCheck.revision);
				}
				return JSON.stringify(
					events.map(({ eventId }) => ({
						eventId,
						note: "Checked source; no action needed.",
						deliver: false,
					})),
				);
			},
		});
		attachTestBrokerOwnership(db, sessionPort, config.gjc.agentDir);

		const registry = new MonitorRegistry(db);
		const monitor = registry.add({
			name: "script-precheck",
			trigger: { kind: "script", command: [scriptPath], intervalMs: 50, preAuthorCheck: "json-v1" },
			eventTypes: ["source.changed"],
			burstPolicy: "serialize",
			overlap: "skip",
			publication: { kind: "none" },
		});
		const propagator = new MonitorPropagator({
			database: db,
			registry,
			sessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
		});
		const runtime = new MonitorRuntime(config, registry, propagator);
		activeStops.push(async () => {
			await runtime.stop();
			await propagator.drain();
			propagator.dispose();
		});

		await runtime.start();

		// 1. Initial revision is authored once and settles processedRevision = rev-1.
		await waitFor(
			() => (db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision === "rev-1" ? true : undefined),
			"rev-1 processed",
		);
		expect(authorCalls).toBe(1);
		expect(authoredRevisions).toEqual(["rev-1"]);

		// 2. Subsequent identical ticks skip without waking the author while schedule keeps ticking.
		await waitFor(
			() => ((db.monitors.preAuthorDiagnostic(monitor.monitorId)?.skippedTotal ?? 0) >= 2 ? true : undefined),
			"two unchanged skips",
		);
		expect(authorCalls).toBe(1);
		const diagAfterSkip = db.monitors.preAuthorDiagnostic(monitor.monitorId);
		expect(diagAfterSkip?.lastObservation?.outcome).toBe("unchanged");
		expect(diagAfterSkip?.lastObservation?.revision).toBe("rev-1");
		expect(diagAfterSkip?.lastSkippedAt).toBeDefined();

		// 3. A new source revision is NOT missed and invokes the author exactly once more.
		await writeFile(stateFile, completeObservation("rev-2"), "utf8");
		await waitFor(
			() => (db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision === "rev-2" ? true : undefined),
			"rev-2 processed",
		);
		expect(authorCalls).toBe(2);
		expect(authoredRevisions).toEqual(["rev-1", "rev-2"]);

		const skipsAtRev2 = db.monitors.preAuthorDiagnostic(monitor.monitorId)?.skippedTotal ?? 0;
		await waitFor(
			() => ((db.monitors.preAuthorDiagnostic(monitor.monitorId)?.skippedTotal ?? 0) > skipsAtRev2 ? true : undefined),
			"rev-2 unchanged skip",
		);
		expect(authorCalls).toBe(2);
	});

	test("falls back to normal authoring on script failure, timeout, unknown observation, and blockers", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-precheck-fallback-"));
		const scriptRoot = await mkdtemp(join(tmpdir(), "gajaeway-precheck-fallback-scripts-"));
		tempDirs.push(home, scriptRoot);

		const modeFile = join(home, "mode.txt");
		await writeFile(modeFile, "rev-1", "utf8");
		const scriptPath = await makeTempScript(
			scriptRoot,
			"probe.sh",
			`IFS= read -r mode < "${modeFile}"
case "$mode" in
  rev-1) printf '%s' '${completeObservation("rev-1")}' ;;
  fail) echo "source unreachable"; exit 1 ;;
  timeout) sleep 2 ;;
  unknown) printf '%s' '{"kind":"unknown","reason":"partial-pages"}' ;;
  blocker) printf '%s' '${completeObservation("rev-1", { pendingDecision: true })}' ;;
  badjson) printf 'not-json' ;;
esac`,
		);

		const config = makeConfig(home, scriptRoot);
		const db = await Store.open(config.dbPath);
		activeStops.push(() => db.close());

		const fallbackReasons: string[] = [];
		let authorCalls = 0;
		const sessionPort = sessionPortFromResponder({
			bind: (key, epoch) => `${key}-session-${epoch}`,
			respond: async (_sessionId, text) => {
				if (!text.startsWith(MONITOR_AUTHORING_HEADER)) return "[SILENT]";
				authorCalls++;
				const match = text.match(/\[.*\]$/s);
				if (!match) throw new Error("missing event payload array");
				const events = JSON.parse(match[0]) as Array<{
					eventId: string;
					payload: { preAuthorCheck?: { outcome?: string; reason?: string } };
				}>;
				for (const event of events) {
					if (event.payload.preAuthorCheck?.reason) fallbackReasons.push(event.payload.preAuthorCheck.reason);
				}
				return JSON.stringify(
					events.map(({ eventId }) => ({
						eventId,
						note: "Checked source; no action needed.",
						deliver: false,
					})),
				);
			},
		});
		attachTestBrokerOwnership(db, sessionPort, config.gjc.agentDir);

		const registry = new MonitorRegistry(db);
		const monitor = registry.add({
			name: "fallback-watch",
			trigger: { kind: "script", command: [scriptPath], intervalMs: 50, preAuthorCheck: "json-v1" },
			eventTypes: ["source.changed"],
			burstPolicy: "serialize",
			overlap: "skip",
			publication: { kind: "none" },
		});
		const propagator = new MonitorPropagator({
			database: db,
			registry,
			sessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
		});
		const runtime = new MonitorRuntime(config, registry, propagator, { scriptTimeoutMs: 500 });
		activeStops.push(async () => {
			await runtime.stop();
			await propagator.drain();
			propagator.dispose();
		});

		await runtime.start();
		await waitFor(
			() => (db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision === "rev-1" ? true : undefined),
			"initial rev-1 settled",
		);
		expect(authorCalls).toBe(1);

		for (const [mode, expectedReason] of [
			["fail", "script_exit_nonzero"],
			["timeout", "script_timeout"],
			["unknown", "partial-pages"],
			["badjson", "invalid_json"],
			["blocker", "pending_decision"],
		] as const) {
			const before = authorCalls;
			await writeFile(modeFile, mode, "utf8");
			await waitFor(
				() => (authorCalls > before && fallbackReasons.includes(expectedReason) ? true : undefined),
				`fallback for ${mode}`,
			);
			// Fallback never clears or corrupts the previously processed revision.
			expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision).toBe("rev-1");
			await waitFor(() => (!db.monitors.hasOpenEvents(monitor.monitorId) ? true : undefined), `settled after ${mode}`);
		}
	}, 15_000);

	test("never advances processedRevision on failed authoring and invalidates it on monitor updates", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-precheck-fail-author-"));
		const scriptRoot = await mkdtemp(join(tmpdir(), "gajaeway-precheck-fail-author-scripts-"));
		tempDirs.push(home, scriptRoot);

		const config = makeConfig(home, scriptRoot);
		const db = await Store.open(config.dbPath);
		activeStops.push(() => db.close());
		const registry = new MonitorRegistry(db);
		const monitor = registry.add({
			name: "epoch-and-failure",
			trigger: { kind: "script", command: [join(scriptRoot, "check.sh")], intervalMs: 1000, preAuthorCheck: "json-v1" },
			eventTypes: ["source.changed"],
			publication: { kind: "none" },
		});

		// 1. First observation emits rev-1 and admits an event.
		const first = registry.evaluateScriptPreAuthor(
			monitor.monitorId,
			completeObservation("rev-1"),
			true,
			{ exitCode: 0, expired: false, truncated: false },
			"2026-12-31T00:00:00.000Z",
		);
		expect(first.kind).toBe("admit");
		if (first.kind !== "admit") throw new Error("expected admit");

		const failedEventId = crypto.randomUUID();
		db.transaction((tx) => {
			db.monitors.eventCreate(tx, {
				eventId: failedEventId,
				monitorId: monitor.monitorId,
				eventType: "source.changed",
				payloadJson: JSON.stringify(first.payload),
				firedAt: "2026-12-31T00:00:00.000Z",
			});
			// Authoring fails terminally -> processedRevision must NOT advance.
			db.monitors.eventTerminalFail(tx, failedEventId, "author_failed", "simulated failure");
		});
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision).toBeUndefined();

		// Next observation with the same rev-1 cannot skip because rev-1 never settled.
		const retry = registry.evaluateScriptPreAuthor(
			monitor.monitorId,
			completeObservation("rev-1"),
			true,
			{ exitCode: 0, expired: false, truncated: false },
			"2026-12-31T00:01:00.000Z",
		);
		expect(retry.kind).toBe("admit");
		if (retry.kind !== "admit") throw new Error("expected admit on retry");

		// While the retry event is open (admitted), an identical observation hits unresolved_backlog.
		const retryEventId = crypto.randomUUID();
		db.transaction((tx) => {
			db.monitors.eventCreate(tx, {
				eventId: retryEventId,
				monitorId: monitor.monitorId,
				eventType: "source.changed",
				payloadJson: JSON.stringify(retry.payload),
				firedAt: "2026-12-31T00:01:00.000Z",
			});
		});
		const whileOpen = registry.evaluateScriptPreAuthor(
			monitor.monitorId,
			completeObservation("rev-1"),
			true,
			{ exitCode: 0, expired: false, truncated: false },
			"2026-12-31T00:01:30.000Z",
		);
		expect(whileOpen.kind).toBe("admit");
		if (whileOpen.kind === "admit") {
			expect(whileOpen.outcome).toBe("fallback");
			expect((whileOpen.payload.preAuthorCheck as { reason?: string }).reason).toBe("unresolved_backlog");
		}

		// Settling retryEventId as delivered advances processedRevision to rev-1.
		db.transaction((tx) => {
			db.monitors.eventUpdate(tx, retryEventId, "delivered");
		});
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision).toBe("rev-1");

		// Now rev-1 skips cleanly.
		const skipped = registry.evaluateScriptPreAuthor(
			monitor.monitorId,
			completeObservation("rev-1"),
			true,
			{ exitCode: 0, expired: false, truncated: false },
			"2026-12-31T00:02:00.000Z",
		);
		expect(skipped.kind).toBe("unchanged");
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)?.skippedTotal).toBe(1);

		// Updating the monitor instruction invalidates processedRevision and bumps epoch.
		const stalePayloadJson = JSON.stringify(retry.payload);
		registry.update({ monitorId: monitor.monitorId, instruction: "Updated triage instruction" });
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision).toBeUndefined();
		expect(readPreAuthorState(db.core, monitor.monitorId).epoch).toBe(1);

		// A stale settlement from epoch 0 cannot re-populate processedRevision in epoch 1.
		const staleCommitted = db.transaction(() =>
			recordPreAuthorSettlement(db.core, monitor.monitorId, "stale-evt", stalePayloadJson, "2026-12-31T00:02:30.000Z"),
		);
		expect(staleCommitted).toBe(false);
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision).toBeUndefined();

		// Removing the monitor cleans up its pre-author metadata.
		expect(registry.remove(monitor.monitorId)).toBe(true);
		expect(db.core.metaGet(preAuthorStateKey(monitor.monitorId))).toBeUndefined();
	});

	test("persists preAuthor diagnostics across restart and exposes them via monitor.inspect", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-precheck-inspect-"));
		const scriptRoot = await mkdtemp(join(tmpdir(), "gajaeway-precheck-inspect-scripts-"));
		tempDirs.push(home, scriptRoot);

		const scriptPath = await makeTempScript(scriptRoot, "check.sh", `printf '%s' '${completeObservation("rev-42")}'`);
		const config = makeConfig(home, scriptRoot);

		// First session: register monitor, admit and settle rev-42, record one unchanged skip.
		let db = await Store.open(config.dbPath);
		initializeTestBrokerAuthority(db, config.gjc.agentDir);
		const reg1 = new MonitorRegistry(db);
		const monitor = reg1.add({
			name: "inspect-precheck",
			trigger: { kind: "script", command: [scriptPath], intervalMs: 60_000, preAuthorCheck: "json-v1" },
			eventTypes: ["source.changed"],
			publication: { kind: "none" },
		});
		const first = reg1.evaluateScriptPreAuthor(
			monitor.monitorId,
			completeObservation("rev-42"),
			true,
			{ exitCode: 0, expired: false, truncated: false },
			"2026-12-31T01:00:00.000Z",
		);
		expect(first.kind).toBe("admit");
		if (first.kind !== "admit") throw new Error("expected admit");
		const eventId = crypto.randomUUID();
		db.transaction((tx) => {
			db.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "source.changed",
				payloadJson: JSON.stringify(first.payload),
				firedAt: "2026-12-31T01:00:00.000Z",
			});
			db.monitors.eventUpdate(tx, eventId, "authored_no_delivery");
		});
		const second = reg1.evaluateScriptPreAuthor(
			monitor.monitorId,
			completeObservation("rev-42"),
			true,
			{ exitCode: 0, expired: false, truncated: false },
			"2026-12-31T01:01:00.000Z",
		);
		expect(second.kind).toBe("unchanged");
		db.close();

		// Reopen store after simulated restart and inspect over Unix socket RPC.
		db = await Store.open(config.dbPath);
		const sessionPort = sessionPortFromResponder({
			bind: (key, epoch) => `${key}-session-${epoch}`,
			respond: async () => "[SILENT]",
		});
		attachTestBrokerOwnership(db, sessionPort, config.gjc.agentDir);
		const server: GatewayServer = await startUnixServer({
			config,
			database: db,
			sessionPort,
			onStop: () => db.close(),
		});
		let socket: Awaited<ReturnType<typeof Bun.connect>> | undefined;
		activeStops.push(async () => {
			socket?.end();
			await server.stop();
		});

		const frames: Array<Record<string, unknown>> = [];
		let buffered = "";
		socket = await Bun.connect({
			unix: config.socketPath,
			socket: {
				data(_s, data) {
					buffered += Buffer.from(data).toString("utf8");
					const lines = buffered.split("\n");
					buffered = lines.pop() ?? "";
					for (const line of lines) if (line) frames.push(JSON.parse(line));
				},
			},
		});
		socket.write(`${JSON.stringify({ v: "0.1", type: "hello", payload: { supportedVersions: ["0.1"] } })}\n`);
		await waitFor(() => frames.find((frame) => frame.type === "negotiated"), "negotiation");

		const reqId = crypto.randomUUID();
		socket.write(
			`${JSON.stringify({
				v: "0.1",
				type: "request",
				id: reqId,
				verb: "monitor.inspect",
				params: { monitorId: monitor.monitorId },
			})}\n`,
		);
		const response = await waitFor(() => frames.find((frame) => frame.id === reqId), "monitor.inspect response");
		expect(response.type).toBe("response");
		const result = response.result as {
			preAuthor?: {
				processedRevision?: string;
				skippedTotal: number;
				lastObservation?: { outcome: string; revision?: string; proofRef?: string };
			};
		};
		expect(result.preAuthor?.processedRevision).toBe("rev-42");
		expect(result.preAuthor?.skippedTotal).toBe(1);
		expect(result.preAuthor?.lastObservation?.outcome).toBe("unchanged");
		expect(result.preAuthor?.lastObservation?.proofRef).toBe("proof-rev-42");
	});

	test("evaluator rejects truncated output, control chars, and every blocker flag without skipping", () => {
		const settledState = {
			epoch: 0,
			lastAdmittedSequence: 1,
			processedSequence: 1,
			processedRevision: "rev-1",
			skippedTotal: 0,
		};
		const ok = { exitCode: 0, expired: false, truncated: false };
		const truncated = evaluateScriptPreAuthorCheck(
			completeObservation("rev-1"),
			false,
			{ exitCode: 0, expired: false, truncated: true },
			settledState,
			false,
			"2026-12-31T00:00:00.000Z",
		);
		expect(truncated.kind).toBe("admit");
		if (truncated.kind === "admit") {
			expect((truncated.payload.preAuthorCheck as { reason?: string }).reason).toBe("script_truncated");
		}

		for (const [overrides, expectedReason] of [
			[{ dueFollowUp: true }, "due_follow_up"],
			[{ timeDependent: true }, "time_dependent"],
			[{ coverageGap: true }, "coverage_gap"],
		] as const) {
			const res = evaluateScriptPreAuthorCheck(
				completeObservation("rev-1", overrides),
				true,
				ok,
				settledState,
				false,
				"2026-12-31T00:00:00.000Z",
			);
			expect(res.kind).toBe("admit");
			if (res.kind === "admit") {
				expect(res.outcome).toBe("fallback");
				expect((res.payload.preAuthorCheck as { reason?: string }).reason).toBe(expectedReason);
			}
		}

		const controlChar = evaluateScriptPreAuthorCheck(
			JSON.stringify({
				kind: "complete",
				revision: "rev\n1",
				proofRef: "proof-1",
				coverage: "all-inputs",
				pendingDecision: false,
				dueFollowUp: false,
				timeDependent: false,
				coverageGap: false,
			}),
			true,
			ok,
			settledState,
			false,
			"2026-12-31T00:00:00.000Z",
		);
		expect(controlChar.kind).toBe("admit");
		if (controlChar.kind === "admit") {
			expect((controlChar.payload.preAuthorCheck as { reason?: string }).reason).toBe("invalid_proof");
		}
	});

	test("out-of-order settlement never rolls processedRevision backward", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-precheck-reorder-"));
		const scriptRoot = await mkdtemp(join(tmpdir(), "gajaeway-precheck-reorder-scripts-"));
		tempDirs.push(home, scriptRoot);

		const config = makeConfig(home, scriptRoot);
		const db = await Store.open(config.dbPath);
		activeStops.push(() => db.close());
		const registry = new MonitorRegistry(db);
		const monitor = registry.add({
			name: "reorder-precheck",
			trigger: { kind: "script", command: [join(scriptRoot, "check.sh")], intervalMs: 1000, preAuthorCheck: "json-v1" },
			eventTypes: ["source.changed"],
			publication: { kind: "none" },
		});

		const first = registry.evaluateScriptPreAuthor(
			monitor.monitorId,
			completeObservation("rev-1"),
			true,
			{ exitCode: 0, expired: false, truncated: false },
			"2026-12-31T00:00:00.000Z",
		);
		const second = registry.evaluateScriptPreAuthor(
			monitor.monitorId,
			completeObservation("rev-2"),
			true,
			{ exitCode: 0, expired: false, truncated: false },
			"2026-12-31T00:00:01.000Z",
		);
		expect(first.kind).toBe("admit");
		expect(second.kind).toBe("admit");
		if (first.kind !== "admit" || second.kind !== "admit") throw new Error("expected admit");

		const settledSecond = db.transaction(() =>
			recordPreAuthorSettlement(
				db.core,
				monitor.monitorId,
				"event-rev-2",
				JSON.stringify(second.payload),
				"2026-12-31T00:00:02.000Z",
			),
		);
		expect(settledSecond).toBe(true);
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision).toBe("rev-2");

		const settledFirstLate = db.transaction(() =>
			recordPreAuthorSettlement(
				db.core,
				monitor.monitorId,
				"event-rev-1",
				JSON.stringify(first.payload),
				"2026-12-31T00:00:03.000Z",
			),
		);
		expect(settledFirstLate).toBe(false);
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision).toBe("rev-2");
	});

	test("stopping MonitorRuntime cancels an in-flight pre-author script without admitting an event", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-precheck-cancel-"));
		const scriptRoot = await mkdtemp(join(tmpdir(), "gajaeway-precheck-cancel-scripts-"));
		tempDirs.push(home, scriptRoot);

		const scriptPath = await makeTempScript(
			scriptRoot,
			"slow.sh",
			`sleep 2\nprintf '%s' '${completeObservation("rev-late")}'`,
		);
		const config = makeConfig(home, scriptRoot);
		const db = await Store.open(config.dbPath);
		activeStops.push(() => db.close());

		let submitted = 0;
		const registry = new MonitorRegistry(db);
		const monitor = registry.add({
			name: "cancel-precheck",
			trigger: { kind: "script", command: [scriptPath], intervalMs: 60_000, preAuthorCheck: "json-v1" },
			eventTypes: ["source.changed"],
			publication: { kind: "none" },
		});
		const propagator = {
			submit: () => {
				submitted++;
				return crypto.randomUUID();
			},
		} as unknown as MonitorPropagator;
		const runtime = new MonitorRuntime(config, registry, propagator);

		await runtime.start();
		await Bun.sleep(60);
		await runtime.stop();
		await Bun.sleep(100);

		expect(submitted).toBe(0);
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)).toBeUndefined();
	});
});
