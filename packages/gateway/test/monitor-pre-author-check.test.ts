import { Database } from "bun:sqlite";
import { afterEach, describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { chmod, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { GatewayConfig } from "../src/config";
import { DeliveryService } from "../src/delivery/delivery";
import {
	evaluateScriptPreAuthorCheck,
	preAuthorProofKey,
	preAuthorStateKey,
	readPreAuthorEventProof,
	readPreAuthorState,
	recordPreAuthorAuthoredProvenance,
	recordPreAuthorDispatchProvenance,
	recordPreAuthorSettlement,
	savePreAuthorEventProof,
} from "../src/monitors/pre-author-check";
import { MONITOR_AUTHORING_HEADER, MonitorPropagator } from "../src/monitors/propagate";
import { MonitorRegistry, validateSpec } from "../src/monitors/registry";
import { MonitorRuntime } from "../src/monitors/runtime";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { LATEST_SCHEMA_VERSION, Store } from "../src/store";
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
		if (retry.kind !== "admit" || retry.outcome !== "changed") throw new Error("expected changed admit on retry");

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
			savePreAuthorEventProof(db.core, retryEventId, retry.proof);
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

		// Updating the monitor instruction invalidates processedRevision, bumps epoch, and clears pending proofs.
		const pendingStaleEventId = crypto.randomUUID();
		savePreAuthorEventProof(db.core, pendingStaleEventId, retry.proof);
		registry.update({ monitorId: monitor.monitorId, instruction: "Updated triage instruction" });
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision).toBeUndefined();
		expect(readPreAuthorState(db.core, monitor.monitorId).epoch).toBe(1);
		expect(readPreAuthorEventProof(db.core, monitor.monitorId, pendingStaleEventId)).toBeUndefined();

		// A stale settlement from epoch 0 cannot re-populate processedRevision in epoch 1.
		const staleEventId = "stale-evt";
		savePreAuthorEventProof(db.core, staleEventId, retry.proof);
		const binding = db.monitors.preAuthorMonitorBinding(monitor.monitorId);
		const staleCommitted = db.transaction(() =>
			recordPreAuthorSettlement(
				db.core,
				monitor.monitorId,
				staleEventId,
				"source.changed",
				binding?.eventType,
				binding?.configFingerprint,
				"2026-12-31T00:02:30.000Z",
			),
		);
		expect(staleCommitted).toBe(false);
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision).toBeUndefined();

		// Removing the monitor cleans up its pre-author metadata and any proof records.
		savePreAuthorEventProof(db.core, "cleanup-evt", retry.proof);
		expect(registry.remove(monitor.monitorId)).toBe(true);
		expect(db.core.metaGet(preAuthorStateKey(monitor.monitorId))).toBeUndefined();
		expect(db.core.metaGet(preAuthorProofKey(monitor.monitorId, "cleanup-evt"))).toBeUndefined();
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
		if (first.kind !== "admit" || first.outcome !== "changed") throw new Error("expected changed admit");
		const eventId = crypto.randomUUID();
		db.transaction((tx) => {
			db.monitors.eventCreate(tx, {
				eventId,
				monitorId: monitor.monitorId,
				eventType: "source.changed",
				payloadJson: JSON.stringify(first.payload),
				firedAt: "2026-12-31T01:00:00.000Z",
			});
			savePreAuthorEventProof(db.core, eventId, first.proof);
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
		// Pause before reopening so the restarted server does not race an extra tick before monitor.inspect.
		reg1.update({ monitorId: monitor.monitorId, enabled: false });
		db.close();

		// Reopen store after simulated restart and inspect over Unix socket RPC.
		const operatorToken = "5b".repeat(32);
		const previousVerifier = process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
		process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = createHash("sha256").update(operatorToken).digest("hex");
		activeStops.push(() => {
			if (previousVerifier === undefined) delete process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256;
			else process.env.GAJAEWAY_PROGRESS_TOKEN_SHA256 = previousVerifier;
		});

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
		activeStops.push(() => server.stop());

		const connectAndInspect = async (helloPayload: Record<string, unknown>) => {
			const frames: Array<Record<string, unknown>> = [];
			let buffered = "";
			const socket = await Bun.connect({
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
			try {
				socket.write(`${JSON.stringify({ v: "0.1", type: "hello", payload: helloPayload })}\n`);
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
				return response.result as {
					preAuthor?: {
						processedRevision?: string;
						skippedTotal: number;
						lastObservation?: { outcome: string; revision?: string; proofRef?: string };
					};
				};
			} finally {
				socket.end();
			}
		};

		// Non-operator connections (unauthenticated and adapter) must not receive script-derived preAuthor diagnostics.
		const unauthenticatedResult = await connectAndInspect({ supportedVersions: ["0.1"] });
		expect(unauthenticatedResult.preAuthor).toBeUndefined();
		const adapterResult = await connectAndInspect({
			supportedVersions: ["0.1"],
			adapter: { platform: "discord" },
			operatorToken,
		});
		expect(adapterResult.preAuthor).toBeUndefined();

		// Operator-authorized connection receives the persisted preAuthor diagnostics.
		const operatorResult = await connectAndInspect({ supportedVersions: ["0.1"], operatorToken });
		expect(operatorResult.preAuthor?.processedRevision).toBe("rev-42");
		expect(operatorResult.preAuthor?.skippedTotal).toBe(1);
		expect(operatorResult.preAuthor?.lastObservation?.outcome).toBe("unchanged");
		expect(operatorResult.preAuthor?.lastObservation?.proofRef).toBe("proof-rev-42");
	});

	test("evaluator rejects truncated output, control chars, and every blocker flag without skipping", () => {
		const monitorId = "monitor-unit";
		const eventType = "source.changed";
		const configFingerprint = "fp-1";
		const settledState = {
			epoch: 0,
			lastAdmittedSequence: 1,
			configFingerprint,
			processedSequence: 1,
			processedRevision: "rev-1",
			skippedTotal: 0,
		};
		const ok = { exitCode: 0, expired: false, truncated: false };
		const truncated = evaluateScriptPreAuthorCheck(
			monitorId,
			eventType,
			configFingerprint,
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
				monitorId,
				eventType,
				configFingerprint,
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
				expect("proof" in res).toBe(false);
				expect((res.payload.preAuthorCheck as { reason?: string }).reason).toBe(expectedReason);
			}
		}

		for (const badToken of ["rev\n1", "rev\u202E1", "rev\u20661", "rev\u00851", "rev\u20281", "rev\u20291"]) {
			const res = evaluateScriptPreAuthorCheck(
				monitorId,
				eventType,
				configFingerprint,
				JSON.stringify({
					kind: "complete",
					revision: badToken,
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
			expect(res.kind).toBe("admit");
			if (res.kind === "admit") {
				expect((res.payload.preAuthorCheck as { reason?: string }).reason).toBe("invalid_proof");
				expect(res.nextState.lastObservation?.revision).toBeUndefined();
			}
		}

		const badProofRef = evaluateScriptPreAuthorCheck(
			monitorId,
			eventType,
			configFingerprint,
			JSON.stringify({
				kind: "complete",
				revision: "rev-2",
				proofRef: "proof\u202Eref",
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
		expect(badProofRef.kind).toBe("admit");
		if (badProofRef.kind === "admit") {
			expect((badProofRef.payload.preAuthorCheck as { reason?: string }).reason).toBe("invalid_proof");
			expect(badProofRef.nextState.lastObservation?.proofRef).toBeUndefined();
		}

		const unsafeReason = evaluateScriptPreAuthorCheck(
			monitorId,
			eventType,
			configFingerprint,
			JSON.stringify({
				kind: "unknown",
				reason: "bad\u202Espoof\u202C\u2028line2\u0085",
			}),
			true,
			ok,
			settledState,
			false,
			"2026-12-31T00:00:00.000Z",
		);
		expect(unsafeReason.kind).toBe("admit");
		if (unsafeReason.kind === "admit") {
			expect((unsafeReason.payload.preAuthorCheck as { reason?: string }).reason).toBe("badspoof line2");
			expect(unsafeReason.nextState.lastObservation?.reason).toBe("badspoof line2");
		}
	});

	test("readPreAuthorState strips or drops unsafe Unicode controls from persisted lastObservation", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-precheck-sanitize-"));
		const scriptRoot = await mkdtemp(join(tmpdir(), "gajaeway-precheck-sanitize-scripts-"));
		tempDirs.push(home, scriptRoot);

		const db = await Store.open(makeConfig(home, scriptRoot).dbPath);
		activeStops.push(() => db.close());
		db.core.metaSet(
			preAuthorStateKey("monitor-tampered"),
			JSON.stringify({
				epoch: 0,
				lastAdmittedSequence: 0,
				skippedTotal: 0,
				lastObservation: {
					observedAt: "2026-12-31T00:00:00.000Z",
					outcome: "fallback",
					revision: "rev\u202Espoof",
					proofRef: "proof\u2029spoof",
					reason: "bad\u202Espoof\u202C\u2028line2\u0085",
				},
			}),
		);
		const read = readPreAuthorState(db.core, "monitor-tampered");
		expect(read.lastObservation).toEqual({
			observedAt: "2026-12-31T00:00:00.000Z",
			outcome: "fallback",
			reason: "badspoof line2",
		});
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
		if (
			first.kind !== "admit" ||
			first.outcome !== "changed" ||
			second.kind !== "admit" ||
			second.outcome !== "changed"
		)
			throw new Error("expected changed admits");

		savePreAuthorEventProof(db.core, "event-rev-1", first.proof);
		savePreAuthorEventProof(db.core, "event-rev-2", second.proof);
		const binding = db.monitors.preAuthorMonitorBinding(monitor.monitorId);

		const settledSecond = db.transaction(() =>
			recordPreAuthorSettlement(
				db.core,
				monitor.monitorId,
				"event-rev-2",
				"source.changed",
				binding?.eventType,
				binding?.configFingerprint,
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
				"source.changed",
				binding?.eventType,
				binding?.configFingerprint,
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

		const startedFile = join(home, "started");
		const completedFile = join(home, "completed");
		const scriptPath = await makeTempScript(
			scriptRoot,
			"slow.sh",
			`printf started > "${startedFile}"
sleep 1 >/dev/null
printf completed > "${completedFile}"
printf '%s' '${completeObservation("rev-late")}'`,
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
			submitPreAuthor: () => {
				submitted++;
				return crypto.randomUUID();
			},
		} as unknown as MonitorPropagator;
		const runtime = new MonitorRuntime(config, registry, propagator);

		await runtime.start();
		await waitFor(() => (existsSync(startedFile) ? true : undefined), "in-flight script started");
		await runtime.stop();
		await Bun.sleep(1_300);

		expect(existsSync(startedFile)).toBe(true);
		expect(existsSync(completedFile)).toBe(false);
		expect(submitted).toBe(0);
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)).toBeUndefined();
	}, 10_000);

	test("stale script callback after eventTypes update cannot evaluate, submit, or settle under obsolete eventType", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-precheck-eventtype-"));
		const scriptRoot = await mkdtemp(join(tmpdir(), "gajaeway-precheck-eventtype-scripts-"));
		tempDirs.push(home, scriptRoot);

		const startedFile = join(home, "started");
		const releaseFile = join(home, "release");
		const doneFile = join(home, "done");
		const scriptPath = await makeTempScript(
			scriptRoot,
			"gated.sh",
			`printf started > "${startedFile}"
while [ ! -f "${releaseFile}" ]; do sleep 0.05 >/dev/null; done
printf '%s' '${completeObservation("rev-stale")}'
printf done > "${doneFile}"`,
		);
		const config = makeConfig(home, scriptRoot);
		const db = await Store.open(config.dbPath);
		activeStops.push(() => db.close());

		const submitted: Array<{ eventType: string; payload: unknown; proof: unknown }> = [];
		const registry = new MonitorRegistry(db);
		const monitor = registry.add({
			name: "eventtype-precheck",
			trigger: { kind: "script", command: [scriptPath], intervalMs: 60_000, preAuthorCheck: "json-v1" },
			eventTypes: ["source.v1"],
			publication: { kind: "none" },
		});
		const propagator = {
			submit: (eventType: string, payload: unknown) => {
				submitted.push({ eventType, payload, proof: undefined });
				return crypto.randomUUID();
			},
			submitPreAuthor: (_monitorId: string, eventType: string, payload: unknown, proof: unknown) => {
				submitted.push({ eventType, payload, proof });
				return crypto.randomUUID();
			},
		} as unknown as MonitorPropagator;
		const runtime = new MonitorRuntime(config, registry, propagator);
		activeStops.push(() => runtime.stop());

		// Part A: update eventTypes while the old source.v1 script run is still in flight.
		await runtime.start();
		await waitFor(() => (existsSync(startedFile) ? true : undefined), "gated script started");
		registry.update({ monitorId: monitor.monitorId, eventTypes: ["source.v2"] });
		await writeFile(releaseFile, "go", "utf8");
		await waitFor(() => (existsSync(doneFile) ? true : undefined), "gated script exited");
		await Bun.sleep(150);

		expect(submitted).toEqual([]);
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)).toBeUndefined();
		await runtime.stop();

		// Part B: settlement validates proof eventType against both event row and current monitor binding.
		const evalV2 = registry.evaluateScriptPreAuthor(
			monitor.monitorId,
			completeObservation("rev-stale"),
			true,
			{ exitCode: 0, expired: false, truncated: false },
			"2026-12-31T04:00:00.000Z",
			"source.v2",
		);
		expect(evalV2.kind).toBe("admit");
		if (evalV2.kind !== "admit" || evalV2.outcome !== "changed") throw new Error("expected changed admit");
		expect(evalV2.proof.eventType).toBe("source.v2");

		const binding = db.monitors.preAuthorMonitorBinding(monitor.monitorId);
		savePreAuthorEventProof(db.core, "evt-row-mismatch", evalV2.proof);
		const rowMismatch = db.transaction(() =>
			recordPreAuthorSettlement(
				db.core,
				monitor.monitorId,
				"evt-row-mismatch",
				"source.v1",
				binding?.eventType,
				binding?.configFingerprint,
				"2026-12-31T04:00:01.000Z",
			),
		);
		expect(rowMismatch).toBe(false);
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision).toBeUndefined();

		savePreAuthorEventProof(db.core, "evt-proof-v1", { ...evalV2.proof, eventType: "source.v1" });
		const proofMismatch = db.transaction(() =>
			recordPreAuthorSettlement(
				db.core,
				monitor.monitorId,
				"evt-proof-v1",
				"source.v1",
				binding?.eventType,
				binding?.configFingerprint,
				"2026-12-31T04:00:02.000Z",
			),
		);
		expect(proofMismatch).toBe(false);
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision).toBeUndefined();

		savePreAuthorEventProof(db.core, "evt-valid-v2", evalV2.proof);
		const validSettlement = db.transaction(() =>
			recordPreAuthorSettlement(
				db.core,
				monitor.monitorId,
				"evt-valid-v2",
				"source.v2",
				binding?.eventType,
				binding?.configFingerprint,
				"2026-12-31T04:00:03.000Z",
			),
		);
		expect(validSettlement).toBe(true);
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision).toBe("rev-stale");
	}, 10_000);

	test("monitor.test rejects reserved preAuthorCheck and forged payloads cannot poison the checkpoint", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-precheck-poison-"));
		const scriptRoot = await mkdtemp(join(tmpdir(), "gajaeway-precheck-poison-scripts-"));
		tempDirs.push(home, scriptRoot);

		const scriptPath = await makeTempScript(scriptRoot, "check.sh", `printf '%s' '${completeObservation("rev-real")}'`);
		const config = makeConfig(home, scriptRoot);
		const db = await Store.open(config.dbPath);
		initializeTestBrokerAuthority(db, config.gjc.agentDir);
		const sessionPort = sessionPortFromResponder({
			bind: (key, epoch) => `${key}-session-${epoch}`,
			respond: async () => "[SILENT]",
		});
		attachTestBrokerOwnership(db, sessionPort, config.gjc.agentDir);
		const registry = new MonitorRegistry(db);
		const monitor = registry.add({
			name: "poison-guard",
			trigger: { kind: "script", command: [scriptPath], intervalMs: 60_000, preAuthorCheck: "json-v1" },
			eventTypes: ["source.changed"],
			publication: { kind: "none" },
			enabled: false,
		});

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

		const forgedReqId = crypto.randomUUID();
		socket.write(
			`${JSON.stringify({
				v: "0.1",
				type: "request",
				id: forgedReqId,
				verb: "monitor.test",
				params: {
					monitorId: monitor.monitorId,
					payload: {
						preAuthorCheck: {
							version: "json-v1",
							outcome: "changed",
							epoch: 0,
							sequence: Number.MAX_SAFE_INTEGER,
							revision: "rev-forged",
							proofRef: "fake",
						},
					},
				},
			})}\n`,
		);
		const forgedRes = await waitFor(() => frames.find((frame) => frame.id === forgedReqId), "forged monitor.test");
		expect(forgedRes.type).toBe("error");
		expect((forgedRes.error as { code?: string }).code).toBe("invalid_params");

		registry.update({ monitorId: monitor.monitorId, enabled: true });
		const normalReqId = crypto.randomUUID();
		socket.write(
			`${JSON.stringify({
				v: "0.1",
				type: "request",
				id: normalReqId,
				verb: "monitor.test",
				params: { monitorId: monitor.monitorId, payload: { manual: true } },
			})}\n`,
		);
		const normalRes = await waitFor(() => frames.find((frame) => frame.id === normalReqId), "normal monitor.test");
		expect(normalRes.type).toBe("response");
		const normalEventId = (normalRes.result as { eventId: string }).eventId;
		db.transaction((tx) => {
			db.monitors.eventUpdate(tx, normalEventId, "authored_no_delivery");
		});
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)).toBeUndefined();

		// Even a forged payload written directly to monitor_events without a gateway-issued proof cannot advance state.
		const forgedEventId = crypto.randomUUID();
		db.transaction((tx) => {
			db.monitors.eventCreate(tx, {
				eventId: forgedEventId,
				monitorId: monitor.monitorId,
				eventType: "source.changed",
				payloadJson: JSON.stringify({
					preAuthorCheck: {
						version: "json-v1",
						outcome: "changed",
						epoch: 0,
						sequence: Number.MAX_SAFE_INTEGER,
						revision: "rev-forged",
						proofRef: "fake",
					},
				}),
				firedAt: "2026-12-31T02:00:00.000Z",
			});
			db.monitors.eventUpdate(tx, forgedEventId, "delivered");
		});
		expect(readPreAuthorState(db.core, monitor.monitorId).processedSequence).toBeUndefined();
		expect(readPreAuthorState(db.core, monitor.monitorId).processedRevision).toBeUndefined();

		// A genuine observation still admits and settles normally.
		const real = registry.evaluateScriptPreAuthor(
			monitor.monitorId,
			completeObservation("rev-real"),
			true,
			{ exitCode: 0, expired: false, truncated: false },
			"2026-12-31T02:01:00.000Z",
		);
		expect(real.kind).toBe("admit");
		if (real.kind !== "admit" || real.outcome !== "changed") throw new Error("expected changed admit");
		const realEventId = crypto.randomUUID();
		db.transaction((tx) => {
			db.monitors.eventCreate(tx, {
				eventId: realEventId,
				monitorId: monitor.monitorId,
				eventType: "source.changed",
				payloadJson: JSON.stringify(real.payload),
				firedAt: "2026-12-31T02:01:00.000Z",
			});
			savePreAuthorEventProof(db.core, realEventId, real.proof);
			db.monitors.eventUpdate(tx, realEventId, "delivered");
		});
		expect(readPreAuthorState(db.core, monitor.monitorId).processedRevision).toBe("rev-real");
		expect(readPreAuthorState(db.core, monitor.monitorId).processedSequence).toBe(1);
	});

	test("base-version monitor edits invalidate stale checkpoints on evaluation and startup reconcile", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-precheck-crossver-"));
		const scriptRoot = await mkdtemp(join(tmpdir(), "gajaeway-precheck-crossver-scripts-"));
		tempDirs.push(home, scriptRoot);

		const scriptPath = await makeTempScript(scriptRoot, "check.sh", `printf '%s' '${completeObservation("rev-42")}'`);
		const config = makeConfig(home, scriptRoot);

		// Part A: instruction edit leaves monitor_pre_author:* untouched, fails open on evaluation.
		let db = await Store.open(config.dbPath);
		const reg1 = new MonitorRegistry(db);
		const monitor = reg1.add({
			name: "crossver-instruction",
			trigger: { kind: "script", command: [scriptPath], intervalMs: 60_000, preAuthorCheck: "json-v1" },
			eventTypes: ["source.changed"],
			instruction: "Instruction I0",
			publication: { kind: "none" },
			enabled: false,
		});
		const first = reg1.evaluateScriptPreAuthor(
			monitor.monitorId,
			completeObservation("rev-42"),
			true,
			{ exitCode: 0, expired: false, truncated: false },
			"2026-12-31T03:00:00.000Z",
		);
		expect(first.kind).toBe("admit");
		if (first.kind !== "admit" || first.outcome !== "changed") throw new Error("expected changed admit");
		const firstEventId = crypto.randomUUID();
		db.transaction((tx) => {
			db.monitors.eventCreate(tx, {
				eventId: firstEventId,
				monitorId: monitor.monitorId,
				eventType: "source.changed",
				payloadJson: JSON.stringify(first.payload),
				firedAt: "2026-12-31T03:00:00.000Z",
			});
			savePreAuthorEventProof(db.core, firstEventId, first.proof);
			db.monitors.eventUpdate(tx, firstEventId, "authored_no_delivery");
		});
		// Leave a pending proof in meta to verify reconcile cleans it up too.
		const staleProofId = crypto.randomUUID();
		savePreAuthorEventProof(db.core, staleProofId, first.proof);
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision).toBe("rev-42");
		db.close();

		// Simulate a base-version instruction update directly in SQLite (no pre-author meta touch).
		const rawDb = new Database(config.dbPath);
		rawDb.prepare("UPDATE monitors SET instruction = ? WHERE monitor_id = ?").run("Instruction I1", monitor.monitorId);
		rawDb.close();

		db = await Store.open(config.dbPath);
		const reg2 = new MonitorRegistry(db);
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision).toBeUndefined();
		const afterEdit = reg2.evaluateScriptPreAuthor(
			monitor.monitorId,
			completeObservation("rev-42"),
			true,
			{ exitCode: 0, expired: false, truncated: false },
			"2026-12-31T03:01:00.000Z",
		);
		expect(afterEdit.kind).toBe("admit");
		if (afterEdit.kind === "admit") expect(afterEdit.outcome).toBe("changed");
		expect(readPreAuthorState(db.core, monitor.monitorId).epoch).toBe(1);
		expect(readPreAuthorEventProof(db.core, monitor.monitorId, staleProofId)).toBeUndefined();

		// Part B: startup reconcile invalidates stale state after another base-version instruction edit.
		if (afterEdit.kind !== "admit" || afterEdit.outcome !== "changed") throw new Error("expected changed admit");
		const secondEventId = crypto.randomUUID();
		db.transaction((tx) => {
			db.monitors.eventCreate(tx, {
				eventId: secondEventId,
				monitorId: monitor.monitorId,
				eventType: "source.changed",
				payloadJson: JSON.stringify(afterEdit.payload),
				firedAt: "2026-12-31T03:01:00.000Z",
			});
			savePreAuthorEventProof(db.core, secondEventId, afterEdit.proof);
			db.monitors.eventUpdate(tx, secondEventId, "authored_no_delivery");
		});
		const staleProofId2 = crypto.randomUUID();
		savePreAuthorEventProof(db.core, staleProofId2, afterEdit.proof);
		const removedTriggerMonitor = reg2.add({
			name: "crossver-remove-precheck",
			trigger: { kind: "script", command: [scriptPath], intervalMs: 60_000, preAuthorCheck: "json-v1" },
			eventTypes: ["source.changed"],
			publication: { kind: "none" },
			enabled: false,
		});
		const removedEval = reg2.evaluateScriptPreAuthor(
			removedTriggerMonitor.monitorId,
			completeObservation("rev-99"),
			true,
			{ exitCode: 0, expired: false, truncated: false },
			"2026-12-31T03:02:00.000Z",
		);
		if (removedEval.kind !== "admit" || removedEval.outcome !== "changed") throw new Error("expected changed admit");
		const removedProofId = crypto.randomUUID();
		savePreAuthorEventProof(db.core, removedProofId, removedEval.proof);
		db.close();

		const rawDb2 = new Database(config.dbPath);
		rawDb2.prepare("UPDATE monitors SET instruction = ? WHERE monitor_id = ?").run("Instruction I2", monitor.monitorId);
		rawDb2
			.prepare("UPDATE monitors SET trigger_json = ? WHERE monitor_id = ?")
			.run(
				JSON.stringify({ kind: "script", command: [scriptPath], intervalMs: 60_000 }),
				removedTriggerMonitor.monitorId,
			);
		rawDb2.close();

		db = await Store.open(config.dbPath);
		activeStops.push(() => db.close());
		const reg3 = new MonitorRegistry(db);
		const runtime = new MonitorRuntime(config, reg3, {
			submit: () => crypto.randomUUID(),
			submitPreAuthor: () => crypto.randomUUID(),
		} as unknown as MonitorPropagator);
		activeStops.push(() => runtime.stop());
		await runtime.start();

		expect(readPreAuthorState(db.core, monitor.monitorId).epoch).toBe(2);
		expect(readPreAuthorState(db.core, monitor.monitorId).processedRevision).toBeUndefined();
		expect(readPreAuthorEventProof(db.core, monitor.monitorId, staleProofId2)).toBeUndefined();
		expect(db.core.metaGet(preAuthorStateKey(removedTriggerMonitor.monitorId))).toBeUndefined();
		expect(db.core.metaGet(preAuthorProofKey(removedTriggerMonitor.monitorId, removedProofId))).toBeUndefined();
	});

	test("settled blocker fallback does not advance processedRevision; clearing blocker with same revision admits changed", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-precheck-blocker-"));
		const scriptRoot = await mkdtemp(join(tmpdir(), "gajaeway-precheck-blocker-scripts-"));
		tempDirs.push(home, scriptRoot);

		const modeFile = join(home, "mode");
		await writeFile(modeFile, "blocked", "utf8");
		const scriptPath = await makeTempScript(
			scriptRoot,
			"probe.sh",
			`IFS= read -r mode < "${modeFile}"
case "$mode" in
  blocked) printf '%s' '${completeObservation("rev-blocked", { pendingDecision: true })}' ;;
  clear) printf '%s' '${completeObservation("rev-blocked")}' ;;
esac`,
		);

		const config = makeConfig(home, scriptRoot);
		const db = await Store.open(config.dbPath);
		activeStops.push(() => db.close());

		const outcomes: Array<string | undefined> = [];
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
					payload: { preAuthorCheck?: { outcome?: string } };
				}>;
				for (const event of events) outcomes.push(event.payload.preAuthorCheck?.outcome);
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
			name: "blocker-watch",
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
			() => (authorCalls >= 1 && !db.monitors.hasOpenEvents(monitor.monitorId) ? true : undefined),
			"blocked fallback settled",
		);
		expect(outcomes[0]).toBe("fallback");
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision).toBeUndefined();
		expect(
			db.core.metaKeysInRange(
				`monitor_pre_author_proof:${monitor.monitorId}:`,
				`monitor_pre_author_proof:${monitor.monitorId}:\uffff`,
			),
		).toEqual([]);

		// Clearing the blocker with the exact same revision MUST admit as changed and author again.
		const beforeClear = authorCalls;
		await writeFile(modeFile, "clear", "utf8");
		await waitFor(
			() =>
				db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision === "rev-blocked" ? true : undefined,
			"cleared same-revision changed settled",
		);
		expect(authorCalls).toBeGreaterThan(beforeClear);
		expect(outcomes).toContain("changed");

		// Now subsequent ticks with rev-blocked skip as unchanged.
		await waitFor(
			() => ((db.monitors.preAuthorDiagnostic(monitor.monitorId)?.skippedTotal ?? 0) >= 1 ? true : undefined),
			"skip after changed settled",
		);
	}, 15_000);

	test("startup reconciles head-provenanced settled proofs, discards unsuccessful/missing proofs, and preserves open proofs", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-precheck-reconcile-"));
		const scriptRoot = await mkdtemp(join(tmpdir(), "gajaeway-precheck-reconcile-scripts-"));
		tempDirs.push(home, scriptRoot);

		const scriptPath = await makeTempScript(scriptRoot, "check.sh", `printf '%s' '${completeObservation("rev-2")}'`);
		const config = makeConfig(home, scriptRoot);
		let db = await Store.open(config.dbPath);
		const reg1 = new MonitorRegistry(db);

		const settledMonitor = reg1.add({
			name: "reconcile-settled",
			trigger: { kind: "script", command: [scriptPath], intervalMs: 60_000, preAuthorCheck: "json-v1" },
			eventTypes: ["source.changed"],
			publication: { kind: "none" },
			enabled: false,
		});
		const openMonitor = reg1.add({
			name: "reconcile-open",
			trigger: { kind: "script", command: [scriptPath], intervalMs: 60_000, preAuthorCheck: "json-v1" },
			eventTypes: ["source.changed"],
			publication: { kind: "none" },
			enabled: false,
		});

		const admitChanged = (monitorId: string, revision: string, at: string) => {
			const res = reg1.evaluateScriptPreAuthor(
				monitorId,
				completeObservation(revision),
				true,
				{ exitCode: 0, expired: false, truncated: false },
				at,
			);
			if (res.kind !== "admit" || res.outcome !== "changed") throw new Error(`expected changed admit for ${revision}`);
			return res;
		};

		const eval1 = admitChanged(settledMonitor.monitorId, "rev-1", "2026-12-31T05:00:00.000Z");
		const eval2 = admitChanged(settledMonitor.monitorId, "rev-2", "2026-12-31T05:01:00.000Z");
		const eval3 = admitChanged(settledMonitor.monitorId, "rev-3", "2026-12-31T05:02:00.000Z");
		const evalMissing = admitChanged(settledMonitor.monitorId, "rev-missing", "2026-12-31T05:03:00.000Z");
		const evalOpen = admitChanged(openMonitor.monitorId, "rev-open", "2026-12-31T05:04:00.000Z");

		const event1 = crypto.randomUUID();
		const event2 = crypto.randomUUID();
		const event3 = crypto.randomUUID();
		const eventMissing = crypto.randomUUID();
		const eventOpen = crypto.randomUUID();

		db.transaction((tx) => {
			for (const [eventId, monitorId, ev, at] of [
				[event1, settledMonitor.monitorId, eval1, "2026-12-31T05:00:00.000Z"],
				[event2, settledMonitor.monitorId, eval2, "2026-12-31T05:01:00.000Z"],
				[event3, settledMonitor.monitorId, eval3, "2026-12-31T05:02:00.000Z"],
				[eventOpen, openMonitor.monitorId, evalOpen, "2026-12-31T05:04:00.000Z"],
			] as const) {
				db.monitors.eventCreate(tx, {
					eventId,
					monitorId,
					eventType: "source.changed",
					payloadJson: JSON.stringify(ev.payload),
					firedAt: at,
				});
				savePreAuthorEventProof(db.core, eventId, ev.proof);
			}
			// Stamp full head dispatch+authoring provenance on event1 and event2.
			for (const [eventId, ev] of [
				[event1, eval1],
				[event2, eval2],
			] as const) {
				recordPreAuthorDispatchProvenance(db.core, settledMonitor.monitorId, eventId, ev.proof.configFingerprint);
				expect(
					recordPreAuthorAuthoredProvenance(db.core, settledMonitor.monitorId, eventId, ev.proof.configFingerprint),
				).toBe(true);
			}
			// Proof whose event row was pruned/missing.
			savePreAuthorEventProof(db.core, eventMissing, evalMissing.proof);
		});
		db.close();

		// Simulate terminal transitions with retained proofs in SQLite.
		const rawDb = new Database(config.dbPath);
		rawDb
			.prepare("UPDATE monitor_events SET stage = 'delivered', updated_at = ? WHERE event_id = ?")
			.run("2026-12-31T05:00:30.000Z", event1);
		rawDb
			.prepare("UPDATE monitor_events SET stage = 'authored_no_delivery', updated_at = ? WHERE event_id = ?")
			.run("2026-12-31T05:01:30.000Z", event2);
		rawDb
			.prepare("UPDATE monitor_events SET stage = 'failed_no_retry', updated_at = ? WHERE event_id = ?")
			.run("2026-12-31T05:02:30.000Z", event3);
		rawDb.close();

		db = await Store.open(config.dbPath);
		activeStops.push(() => db.close());
		const reg2 = new MonitorRegistry(db);
		const runtime = new MonitorRuntime(config, reg2, {
			submit: () => crypto.randomUUID(),
			submitPreAuthor: () => crypto.randomUUID(),
		} as unknown as MonitorPropagator);
		activeStops.push(() => runtime.stop());
		await runtime.start();

		const settledState = readPreAuthorState(db.core, settledMonitor.monitorId);
		expect(settledState.processedRevision).toBe("rev-2");
		expect(settledState.processedSequence).toBe(2);
		expect(settledState.processedEventId).toBe(event2);
		expect(settledState.processedAt).toBe("2026-12-31T05:01:30.000Z");
		expect(readPreAuthorEventProof(db.core, settledMonitor.monitorId, event1)).toBeUndefined();
		expect(readPreAuthorEventProof(db.core, settledMonitor.monitorId, event2)).toBeUndefined();
		expect(readPreAuthorEventProof(db.core, settledMonitor.monitorId, event3)).toBeUndefined();
		expect(readPreAuthorEventProof(db.core, settledMonitor.monitorId, eventMissing)).toBeUndefined();

		const afterReconcile = reg2.evaluateScriptPreAuthor(
			settledMonitor.monitorId,
			completeObservation("rev-2"),
			true,
			{ exitCode: 0, expired: false, truncated: false },
			"2026-12-31T05:05:00.000Z",
		);
		expect(afterReconcile.kind).toBe("unchanged");

		// Open admitted event preserves its proof across startup and advances processedRevision once settled.
		expect(readPreAuthorState(db.core, openMonitor.monitorId).processedRevision).toBeUndefined();
		expect(readPreAuthorEventProof(db.core, openMonitor.monitorId, eventOpen)?.revision).toBe("rev-open");
		db.transaction((tx) => {
			db.monitors.eventUpdate(tx, eventOpen, "delivered");
		});
		expect(readPreAuthorState(db.core, openMonitor.monitorId).processedRevision).toBe("rev-open");
		expect(readPreAuthorEventProof(db.core, openMonitor.monitorId, eventOpen)).toBeUndefined();
	});

	test("A->B->A cross-version settlement without head authoring provenance refuses checkpoint advancement and re-authors under A", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-precheck-aba-"));
		const scriptRoot = await mkdtemp(join(tmpdir(), "gajaeway-precheck-aba-scripts-"));
		tempDirs.push(home, scriptRoot);

		const scriptPath = await makeTempScript(scriptRoot, "check.sh", `printf '%s' '${completeObservation("rev-aba")}'`);
		const config = makeConfig(home, scriptRoot);
		let db = await Store.open(config.dbPath);
		const reg1 = new MonitorRegistry(db);

		const monitorAba = reg1.add({
			name: "aba-settled",
			trigger: { kind: "script", command: [scriptPath], intervalMs: 60_000, preAuthorCheck: "json-v1" },
			eventTypes: ["source.changed"],
			instruction: "Instruction A",
			publication: { kind: "none" },
			enabled: false,
		});
		const monitorOpenUnproven = reg1.add({
			name: "aba-open-dispatched",
			trigger: { kind: "script", command: [scriptPath], intervalMs: 60_000, preAuthorCheck: "json-v1" },
			eventTypes: ["source.changed"],
			instruction: "Instruction A",
			publication: { kind: "none" },
			enabled: false,
		});

		// Head admits proof-bearing events under config A (no dispatch/authored provenance yet).
		const evalAba = reg1.evaluateScriptPreAuthor(
			monitorAba.monitorId,
			completeObservation("rev-aba"),
			true,
			{ exitCode: 0, expired: false, truncated: false },
			"2026-12-31T06:00:00.000Z",
		);
		const evalOpen = reg1.evaluateScriptPreAuthor(
			monitorOpenUnproven.monitorId,
			completeObservation("rev-open-dispatched"),
			true,
			{ exitCode: 0, expired: false, truncated: false },
			"2026-12-31T06:00:00.000Z",
		);
		if (
			evalAba.kind !== "admit" ||
			evalAba.outcome !== "changed" ||
			evalOpen.kind !== "admit" ||
			evalOpen.outcome !== "changed"
		)
			throw new Error("expected changed admits");

		const eventAba = crypto.randomUUID();
		const eventOpenDispatched = crypto.randomUUID();
		db.transaction((tx) => {
			db.monitors.eventCreate(tx, {
				eventId: eventAba,
				monitorId: monitorAba.monitorId,
				eventType: "source.changed",
				payloadJson: JSON.stringify(evalAba.payload),
				firedAt: "2026-12-31T06:00:00.000Z",
			});
			savePreAuthorEventProof(db.core, eventAba, evalAba.proof);
			db.monitors.eventCreate(tx, {
				eventId: eventOpenDispatched,
				monitorId: monitorOpenUnproven.monitorId,
				eventType: "source.changed",
				payloadJson: JSON.stringify(evalOpen.payload),
				firedAt: "2026-12-31T06:00:00.000Z",
			});
			savePreAuthorEventProof(db.core, eventOpenDispatched, evalOpen.proof);
		});
		db.close();

		// Simulate A -> B -> A under an un-fenced/base writer: change to B, dispatch & settle under B, restore A.
		const rawDb = new Database(config.dbPath);
		rawDb
			.prepare("UPDATE monitors SET instruction = ? WHERE monitor_id = ?")
			.run("Instruction B", monitorAba.monitorId);
		rawDb
			.prepare("UPDATE monitor_events SET stage = 'authored_no_delivery', updated_at = ? WHERE event_id = ?")
			.run("2026-12-31T06:01:00.000Z", eventAba);
		rawDb
			.prepare("INSERT INTO authored_outputs (event_id, output_text, authored_at, deliver) VALUES (?, ?, ?, ?)")
			.run(eventAba, "Authored under B.", "2026-12-31T06:01:00.000Z", 0);
		rawDb
			.prepare("UPDATE monitors SET instruction = ? WHERE monitor_id = ?")
			.run("Instruction A", monitorAba.monitorId);
		// Also move an unproven event to dispatched without head dispatch provenance.
		rawDb
			.prepare("UPDATE monitor_events SET stage = 'dispatched', updated_at = ? WHERE event_id = ?")
			.run("2026-12-31T06:01:00.000Z", eventOpenDispatched);
		rawDb.close();

		// Reopen on head and run startup reconciliation.
		db = await Store.open(config.dbPath);
		activeStops.push(() => db.close());
		const reg2 = new MonitorRegistry(db);
		const runtime = new MonitorRuntime(config, reg2, {
			submit: () => crypto.randomUUID(),
			submitPreAuthor: () => crypto.randomUUID(),
		} as unknown as MonitorPropagator);
		activeStops.push(() => runtime.stop());
		await runtime.start();

		// Settlement without head authoring provenance MUST NOT advance processedRevision, and its proof is discarded.
		expect(readPreAuthorState(db.core, monitorAba.monitorId).processedRevision).toBeUndefined();
		expect(readPreAuthorEventProof(db.core, monitorAba.monitorId, eventAba)).toBeUndefined();
		// Unproven dispatched event also loses its proof.
		expect(readPreAuthorEventProof(db.core, monitorOpenUnproven.monitorId, eventOpenDispatched)).toBeUndefined();

		// Next identical observation under A re-authors rather than skipping.
		const recheckUnderA = reg2.evaluateScriptPreAuthor(
			monitorAba.monitorId,
			completeObservation("rev-aba"),
			true,
			{ exitCode: 0, expired: false, truncated: false },
			"2026-12-31T06:02:00.000Z",
		);
		expect(recheckUnderA.kind).toBe("admit");
		if (recheckUnderA.kind === "admit") expect(recheckUnderA.outcome).toBe("changed");
	});

	test("schema 75 marker-only fence migrates schema 74 cleanly and blocks pre-feature rollback", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-precheck-schema75-"));
		const scriptRoot = await mkdtemp(join(tmpdir(), "gajaeway-precheck-schema75-scripts-"));
		tempDirs.push(home, scriptRoot);

		expect(LATEST_SCHEMA_VERSION).toBeGreaterThanOrEqual(75);
		const config = makeConfig(home, scriptRoot);
		const fresh = await Store.open(config.dbPath);
		expect(fresh.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		const reg = new MonitorRegistry(fresh);
		const created = reg.add({
			name: "schema75-optin",
			trigger: {
				kind: "script",
				command: [join(scriptRoot, "check.sh")],
				intervalMs: 60_000,
				preAuthorCheck: "json-v1",
			},
			eventTypes: ["source.changed"],
			publication: { kind: "none" },
			enabled: false,
		});
		fresh.close();

		// Simulate a schema-74 database upgrading through schema 75 to latest.
		const raw = new Database(config.dbPath);
		raw.exec("DELETE FROM schema_migrations WHERE version >= 75");
		expect(raw.query("SELECT MAX(version) AS v FROM schema_migrations").get()).toEqual({ v: 74 });
		raw.close();

		const upgraded = await Store.open(config.dbPath);
		expect(upgraded.schemaVersion).toBe(LATEST_SCHEMA_VERSION);
		expect(new MonitorRegistry(upgraded).get(created.monitorId)?.trigger).toEqual(created.trigger);
		upgraded.close();

		// Confirm schema_migrations records version 75 (which schema-74 gateways reject via current > 74)
		// and Store.open refuses any database newer than LATEST_SCHEMA_VERSION.
		const verifyRaw = new Database(config.dbPath);
		expect(verifyRaw.query("SELECT version FROM schema_migrations WHERE version = 75").get()).toEqual({ version: 75 });
		verifyRaw
			.prepare("INSERT INTO schema_migrations(version, applied_at) VALUES (?, ?)")
			.run(LATEST_SCHEMA_VERSION + 1, "2026-12-31T07:00:00.000Z");
		verifyRaw.close();

		await expect(Store.open(config.dbPath)).rejects.toThrow(
			`database schema ${LATEST_SCHEMA_VERSION + 1} is newer than supported schema ${LATEST_SCHEMA_VERSION}`,
		);
	});

	test("live deliver:true authoring stamps dispatch and authored provenance before delivered settlement advances checkpoint", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-precheck-deliver-true-"));
		const scriptRoot = await mkdtemp(join(tmpdir(), "gajaeway-precheck-deliver-true-scripts-"));
		tempDirs.push(home, scriptRoot);

		const scriptPath = await makeTempScript(
			scriptRoot,
			"probe.sh",
			`printf '%s' '${completeObservation("rev-delivered")}'`,
		);
		const config = makeConfig(home, scriptRoot);
		const db = await Store.open(config.dbPath);
		activeStops.push(() => db.close());

		let authorCalls = 0;
		const sessionPort = sessionPortFromResponder({
			bind: (key, epoch) => `${key}-session-${epoch}`,
			respond: async (_sessionId, text) => {
				if (!text.startsWith(MONITOR_AUTHORING_HEADER)) return "[SILENT]";
				authorCalls++;
				const match = text.match(/\[.*\]$/s);
				if (!match) throw new Error("missing event payload array");
				const events = JSON.parse(match[0]) as Array<{ eventId: string }>;
				return JSON.stringify(
					events.map(({ eventId }) => ({
						eventId,
						note: "Detected concrete revision change.",
						deliver: true,
					})),
				);
			},
		});
		attachTestBrokerOwnership(db, sessionPort, config.gjc.agentDir);

		const deliveredTurnIds: string[] = [];
		const registry = new MonitorRegistry(db);
		const monitor = registry.add({
			name: "deliver-true-watch",
			trigger: { kind: "script", command: [scriptPath], intervalMs: 50, preAuthorCheck: "json-v1" },
			eventTypes: ["source.changed"],
			burstPolicy: "serialize",
			overlap: "skip",
			publication: {
				kind: "target",
				target: { origin: { platform: "discord", kind: "channel", conversationId: "1493635653441945762" } },
			},
		});
		const propagator = new MonitorPropagator({
			database: db,
			registry,
			sessionPort,
			memory: { enqueue: () => "intent", enqueueExistingId: () => {} } as never,
			delivery: new DeliveryService(db),
			emit: () => {},
			deliver: (payload) => {
				if (payload.turnId) deliveredTurnIds.push(payload.turnId);
			},
		});
		const runtime = new MonitorRuntime(config, registry, propagator, { scriptTimeoutMs: 500 });
		activeStops.push(async () => {
			await runtime.stop();
			await propagator.drain();
			propagator.dispose();
		});

		await runtime.start();
		const turnId = await waitFor(() => deliveredTurnIds[0], "deliver:true queued for delivery");
		const authoredRow = db.monitors.eventsByBatch(turnId)[0];
		expect(authoredRow?.stage).toBe("authored");
		const binding = db.monitors.preAuthorMonitorBinding(monitor.monitorId);
		const inFlightProof = authoredRow
			? readPreAuthorEventProof(db.core, monitor.monitorId, authoredRow.event_id)
			: undefined;
		expect(inFlightProof?.dispatchedConfigFingerprint).toBe(binding?.configFingerprint);
		expect(inFlightProof?.authoredConfigFingerprint).toBe(binding?.configFingerprint);
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision).toBeUndefined();

		// Confirm delivery settlement: checkpoint now advances and subsequent ticks skip.
		db.transaction((tx) => {
			db.monitors.settleForTurn(tx, turnId, "delivered");
		});
		expect(db.monitors.preAuthorDiagnostic(monitor.monitorId)?.processedRevision).toBe("rev-delivered");
		await waitFor(
			() => ((db.monitors.preAuthorDiagnostic(monitor.monitorId)?.skippedTotal ?? 0) >= 1 ? true : undefined),
			"skip after delivered settlement",
		);
		expect(authorCalls).toBe(1);
	}, 15_000);
});
