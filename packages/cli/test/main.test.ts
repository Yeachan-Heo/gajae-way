import { describe, expect, spyOn, test } from "bun:test";
import { mkdir, mkdtemp, readFile, readlink, rm, writeFile } from "node:fs/promises";

import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { acquireLease, readLeaseOwner } from "@gajae-gateway/home";
import type { OpsCycleResult, OpsSloResult, SessionListResult, WorkProgressResult } from "@gajae-gateway/protocol";
import { ProtocolError } from "@gajae-gateway/protocol";
import { GajaewayClient } from "@gajae-gateway/sdk";
import pkg from "../package.json";

import {
	CLI_USAGE,
	COMMANDS,
	cycleExitCode,
	main,
	parseArgs,
	parseServicesArgs,
	pollMemoryOp,
	renderCycle,
	renderSlo,
	sloExitCode,
	socketPath,
	USAGE_EXIT_CODE,
	usageFor,
} from "../src/main";
import { restartReceiptPath } from "../src/restart-stack";
import { installServices, resolvePath, serviceSpecs } from "../src/services";
import { UP_USAGE } from "../src/up";

async function runOpsCli(
	command: "slo" | "cycle",
	results: readonly (OpsSloResult | OpsCycleResult)[],
	args: readonly string[],
) {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-cli-ops-"));
	const path = join(home, "gateway.sock");
	let connections = 0;
	const requests: Array<{ verb: string; params: unknown }> = [];
	const listener = Bun.listen<{ buffer: string }>({
		unix: path,
		socket: {
			open(socket) {
				connections++;
				socket.data = { buffer: "" };
			},
			data(socket, data) {
				socket.data.buffer += Buffer.from(data).toString("utf8");
				let newline = socket.data.buffer.indexOf("\n");
				while (newline >= 0) {
					const line = socket.data.buffer.slice(0, newline);
					socket.data.buffer = socket.data.buffer.slice(newline + 1);
					const frame = JSON.parse(line) as { type: string; id?: string; verb?: string; params?: unknown };
					if (frame.type === "hello")
						socket.write(`${JSON.stringify({ v: "0.1", type: "negotiated", payload: { profileVersion: "v0.1" } })}\n`);
					else if (frame.type === "request") {
						if (frame.verb === undefined) throw new Error("gateway request omitted verb");
						requests.push({ verb: frame.verb, params: frame.params });
						const result = results[Math.min(requests.length - 1, results.length - 1)];
						socket.write(`${JSON.stringify({ v: "0.1", type: "response", id: frame.id, result })}\n`);
					}
					newline = socket.data.buffer.indexOf("\n");
				}
			},
		},
	});
	try {
		const child = Bun.spawn(
			[process.execPath, join(import.meta.dir, "../src/main.ts"), "--socket", path, "ops", command, ...args],
			{
				cwd: join(import.meta.dir, "../../.."),
				stdin: "ignore",
				stdout: "pipe",
				stderr: "pipe",
				env: { ...process.env, GAJAEWAY_HOME: home },
			},
		);
		const [stdout, stderr, exitCode] = await Promise.all([
			new Response(child.stdout).text(),
			new Response(child.stderr).text(),
			child.exited,
		]);
		return { requests, stdout, stderr, exitCode, connections };
	} finally {
		listener.stop(true);
		await rm(home, { recursive: true, force: true });
	}
}

function runOpsSloCli(result: OpsSloResult, args: readonly string[]) {
	return runOpsCli("slo", [result], args);
}

async function runOpsCycleCli(result: OpsCycleResult | readonly OpsCycleResult[], args: readonly string[]) {
	const results: readonly OpsCycleResult[] = Array.isArray(result) ? result : [result as OpsCycleResult];
	if (results.length === 0) throw new Error("ops cycle CLI harness requires at least one snapshot");
	const output = await runOpsCli("cycle", results, args);
	return {
		...output,
		lines: output.stdout ? output.stdout.replace(/\n$/, "").split("\n") : [],
		errors: output.stderr ? output.stderr.replace(/\n$/, "").split("\n") : [],
	};
}

function sampleSloResult(status: "ok" | "failed" | "insufficient" | "pending"): OpsSloResult {
	return {
		days: [
			{
				date: "2026-10-09",
				status,
				complete: status !== "insufficient",
				aliveMs: 86_400_000,
				maxUncoveredGapMs: 0,
				broker_unavailable: status === "failed" ? 1 : 0,
				persona_bind_failed: 0,
				excluded: 0,
			},
		],
		windows: [
			{
				id: "update-1",
				trigger: "update",
				state: "ok",
				requestedAt: "2026-10-09T10:00:00.000Z",
				finishedAt: "2026-10-09T10:31:00.000Z",
				verified: true,
				eligibleStart: "2026-10-09T10:00:00.000Z",
				eligibleEnd: "2026-10-09T10:30:00.000Z",
				overCapMs: 60_000,
			},
		],
		ok: status === "ok",
	};
}

describe("ops slo exit contract", () => {
	test("sends --days, renders provenance, and exits zero only for an ok result", async () => {
		const result = sampleSloResult("ok");
		const run = await runOpsSloCli(result, ["--days", "1", "--json"]);
		expect(run.requests).toEqual([{ verb: "ops.slo", params: { days: 1 } }]);
		expect(run.exitCode).toBe(0);
		expect(run.stderr).toBe("");
		expect(run.stdout).toBe(`${JSON.stringify(result)}\n`);
		expect(JSON.parse(run.stdout)).toEqual(result);
		expect(sloExitCode(result)).toBe(0);
		expect(renderSlo(result).join("\\n")).toContain("verified=true");
		expect(renderSlo(result).join("\\n")).toContain("over_cap_ms=60000");
	});

	test("pending has a rerun-later message and a nonzero exit", async () => {
		const result = sampleSloResult("pending");
		const run = await runOpsSloCli(result, ["--days", "1"]);
		expect(run.exitCode).toBe(1);
		expect(run.stderr).toBe("");
		expect(run.stdout).toBe(`${renderSlo(result).join("\n")}\n`);
		expect(run.stdout).toContain("SLO pending");
		expect(run.stdout).toContain("rerun later");
	});

	test("failed and insufficient are distinct nonzero outcomes", async () => {
		const failedResult = sampleSloResult("failed");
		const insufficientResult = sampleSloResult("insufficient");
		const failed = await runOpsSloCli(failedResult, []);
		const insufficient = await runOpsSloCli(insufficientResult, []);
		expect(failed.exitCode).toBe(1);
		expect(failed.stderr).toBe("");
		expect(failed.stdout).toBe(`${renderSlo(failedResult).join("\n")}\n`);
		expect(failed.stdout).toContain("SLO failed");
		expect(insufficient.exitCode).toBe(1);
		expect(insufficient.stderr).toBe("");
		expect(insufficient.stdout).toBe(`${renderSlo(insufficientResult).join("\n")}\n`);
		expect(insufficient.stdout).toContain("SLO insufficient");
	});
});

describe("ops cycle paging CLI", () => {
	test("sends bounded page parameters and preserves the full-home gate in JSON", async () => {
		const result = cycleResult({
			phase: "degraded",
			gates: ["stale_session_identity"],
			sessionsTotal: 1_200,
			sessionsOffset: 100,
		});
		const output = await runOpsCycleCli(result, ["--limit", "25", "--offset", "100", "--json"]);
		expect(output.requests).toEqual([{ verb: "ops.cycle", params: { limit: 25, offset: 100 } }]);
		expect(output.lines).toEqual([JSON.stringify(result)]);
		expect(output.exitCode).toBe(1);
		expect(output.errors).toEqual([]);
		const defaultPage = await runOpsCycleCli(result, []);
		expect(defaultPage.requests).toEqual([{ verb: "ops.cycle", params: {} }]);
	});

	test("rejects responses from a pre-pagination gateway instead of rendering invalid page metadata", async () => {
		const session = {
			originKey: "discord/channel/c1",
			epoch: 0,
			sessionId: "session-1",
			pendingInbound: 0,
			unsettledDeliveries: 0,
			oldestUnsettledAgeMs: null,
		} as OpsCycleResult["sessions"][number];
		const paged = cycleResult({ sessions: [session], sessionsTotal: 1 });
		const legacy = { ...paged, sessionsTotal: undefined, sessionsOffset: undefined } as unknown as OpsCycleResult;
		for (const args of [[], ["--limit", "25"]]) {
			const output = await runOpsCycleCli(legacy, args);
			expect(output.lines).toEqual([]);
			expect(output.errors[0]).toContain("paging is unsupported by the running gateway");
			expect(output.exitCode).toBe(1);
		}
		expect(() => renderCycle(legacy)).toThrow("paging is unsupported by the running gateway");
	});

	test("rejects gateways without inbox reconciliation diagnostics in text and JSON modes", async () => {
		const { inboxReconciliations: _, ...olderGatewayResult } = cycleResult();
		for (const args of [[], ["--json"]]) {
			const output = await runOpsCycleCli(olderGatewayResult as OpsCycleResult, args);
			expect(output.requests).toEqual([{ verb: "ops.cycle", params: {} }]);
			expect(output.lines).toEqual([]);
			expect(output.errors[0]).toContain(
				"ops.cycle inbox reconciliation diagnostics are unsupported by the running gateway; restart the gateway after updating it",
			);
			expect(output.exitCode).toBe(1);
		}
	});

	test("rejects malformed paging options before connecting", async () => {
		for (const args of [
			["--limit"],
			["--limit", "0"],
			["--limit", "501"],
			["--offset", "-1"],
			["--offset", "1.5"],
			["--offset", "1", "--offset", "2"],
			["--json", "--json"],
		]) {
			const output = await runOpsCycleCli(cycleResult(), args);
			expect(output.connections).toBe(0);
			expect(output.requests).toEqual([]);
			expect(output.errors[0]).toContain("usage: gajaeway ops cycle");
		}
	});
});
describe("ops cycle wait CLI", () => {
	test("rejects a later poll missing inbox diagnostics before printing JSON", async () => {
		const degraded = cycleResult({ phase: "degraded", gates: ["monitor_settlement_stuck"] });
		const { inboxReconciliations: _, ...older } = cycleResult();
		const output = await runOpsCycleCli([degraded, older as OpsCycleResult], ["--wait", "1", "--json"]);
		expect(output.requests).toHaveLength(2);
		expect(output.lines).toEqual([]);
		expect(output.errors[0]).toContain("ops.cycle inbox reconciliation diagnostics are unsupported");
		expect(output.exitCode).toBe(1);
	});

	test("waits through monitor settlement degradation and prints only the healthy final JSON", async () => {
		const degraded = cycleResult({ phase: "degraded", gates: ["monitor_settlement_stuck"] });
		const healthy = cycleResult({ generatedAt: "2026-08-26T00:00:00.500Z" });
		const output = await runOpsCycleCli([degraded, healthy], ["--wait", "1", "--json"]);
		expect(output.connections).toBe(1);
		expect(output.requests).toEqual([
			{ verb: "ops.cycle", params: {} },
			{ verb: "ops.cycle", params: {} },
		]);
		expect(output.lines).toEqual([JSON.stringify(healthy)]);
		expect(output.errors).toEqual([]);
		expect(output.exitCode).toBe(0);
	});

	test("persistent identity and memory closure gates exit nonzero with only the final JSON", async () => {
		const degraded = cycleResult({
			phase: "degraded",
			gates: ["stale_session_identity", "memory_closure_blocked"],
			memoryClosing: true,
		});
		const final = cycleResult({ ...degraded, generatedAt: "2026-08-26T00:00:00.500Z" });
		const output = await runOpsCycleCli([degraded, final], ["--wait", "1", "--json"]);
		expect(output.connections).toBe(1);
		expect(output.requests).toHaveLength(2);
		for (const request of output.requests) expect(request).toEqual({ verb: "ops.cycle", params: {} });
		expect(output.lines).toEqual([JSON.stringify(final)]);
		expect(output.errors).toEqual([]);
		expect(output.exitCode).toBe(1);
	});

	test("rejects zero, over-limit, and duplicate wait options before connecting", async () => {
		for (const args of [
			["--wait", "0", "--json"],
			["--wait", "301", "--json"],
			["--wait", "1", "--wait", "1", "--json"],
		]) {
			const output = await runOpsCycleCli(cycleResult(), args);
			expect(output.connections).toBe(0);
			expect(output.requests).toEqual([]);
			expect(output.lines).toEqual([]);
			expect(output.errors[0]).toContain("usage: gajaeway ops cycle");
			expect(output.exitCode).not.toBe(0);
		}
	});
});
describe("cli arguments", () => {
	test("resolves home and socket override", () => {
		expect(socketPath("/tmp/gajae")).toBe("/tmp/gajae/gateway.sock");
		expect(parseArgs(["--socket", "/tmp/x", "status"])).toEqual({ command: "status", rest: [], socket: "/tmp/x" });
	});

	test("update defaults to the service home socket when GAJAEWAY_HOME is empty", () => {
		const saved = {
			HOME: process.env.HOME,
			GAJAEWAY_HOME: process.env.GAJAEWAY_HOME,
			GAJAEWAY_SOCKET_PATH: process.env.GAJAEWAY_SOCKET_PATH,
		};
		try {
			process.env.HOME = "/tmp/operator";
			process.env.GAJAEWAY_HOME = "";
			delete process.env.GAJAEWAY_SOCKET_PATH;
			expect(parseArgs(["update"]).socket).toBe("/tmp/operator/.gajaeway/gateway.sock");
			process.env.GAJAEWAY_SOCKET_PATH = "/tmp/custom.sock";
			expect(parseArgs(["update"]).socket).toBe("/tmp/custom.sock");
		} finally {
			for (const [key, value] of Object.entries(saved))
				if (value === undefined) delete process.env[key];
				else process.env[key] = value;
		}
	});

	test("--version prints the package version without requiring a gateway", async () => {
		const output: string[] = [];
		const originalLog = console.log;
		console.log = (line: unknown) => {
			const text = String(line);
			if (text === pkg.version) output.push(text);
		};
		try {
			await main(["--version"]);
			expect(output).toEqual([pkg.version]);
		} finally {
			console.log = originalLog;
		}
	});

	test("an unknown memory-audit argument is refused instead of degrading to a plain audit", async () => {
		// `memory audit --fix` used to connect, run the read-only audit and exit 1,
		// which reads as a repair attempt that reproduced the failure.
		const errors: string[] = [];
		const console_error = console.error;
		console.error = (message: unknown) => errors.push(String(message));
		const previousExit = process.exitCode;
		try {
			await main(["--socket", join(tmpdir(), "gajaeway-absent.sock"), "memory", "audit", "--fix"]);
			await main(["--socket", join(tmpdir(), "gajaeway-absent.sock"), "memory", "autolink", "--dry-run"]);
			expect(errors.join("\n")).toContain("unknown argument: --fix");
			expect(errors.join("\n")).toContain("unknown argument: --dry-run");
			expect(process.exitCode).toBe(1);
		} finally {
			console.error = console_error;
			process.exitCode = previousExit ?? 0;
		}
	});

	test("ops redeliver sends either the delivery id or an ISO since value", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-cli-redeliver-"));
		const path = join(home, "fake.sock");
		const received: Array<{ verb: string; params: unknown }> = [];
		const output: string[] = [];
		const originalLog = console.log;
		console.log = (line: unknown) => {
			const text = String(line);
			if (text === JSON.stringify({ requeued: [] })) output.push(text);
		};
		const listener = Bun.listen<{ buffer: string }>({
			unix: path,
			socket: {
				open(socket) {
					socket.data = { buffer: "" };
				},
				data(socket, data) {
					socket.data.buffer += Buffer.from(data).toString("utf8");
					let newline = socket.data.buffer.indexOf("\n");
					while (newline >= 0) {
						const line = socket.data.buffer.slice(0, newline);
						socket.data.buffer = socket.data.buffer.slice(newline + 1);
						const frame = JSON.parse(line) as { type: string; id?: string; verb?: string; params?: unknown };
						if (frame.type === "hello")
							socket.write(
								`${JSON.stringify({ v: "0.1", type: "negotiated", payload: { profileVersion: "v0.1" } })}\n`,
							);
						else if (frame.type === "request") {
							received.push({ verb: frame.verb as string, params: frame.params });
							socket.write(
								`${JSON.stringify({ v: "0.1", type: "response", id: frame.id, result: { requeued: [] } })}\n`,
							);
						}
						newline = socket.data.buffer.indexOf("\n");
					}
				},
			},
		});
		try {
			await main(["--socket", path, "ops", "redeliver", "delivery-42"]);
			await main(["--socket", path, "ops", "redeliver", "--since", "2026-09-23T10:00:00.000Z"]);
			expect(received).toEqual([
				{ verb: "ops.redeliver", params: { deliveryId: "delivery-42" } },
				{ verb: "ops.redeliver", params: { since: "2026-09-23T10:00:00.000Z" } },
			]);
			expect(output).toEqual(['{"requeued":[]}', '{"requeued":[]}']);
			expect(CLI_USAGE).toContain("ops redeliver <deliveryId>");
			expect(CLI_USAGE).toContain("ops redeliver --since <iso>");
		} finally {
			console.log = originalLog;
			listener.stop(true);
			await rm(home, { recursive: true, force: true });
		}
	});
	test("ops restore is unknown and ops deliveries filters and renders the SDK projection", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-cli-deliveries-"));
		const path = join(home, "fake.sock");
		const received: Array<{ verb: string; params: unknown }> = [];
		const errors: string[] = [];
		const output: string[] = [];
		const originalLog = console.log;
		const originalError = console.error;
		const previousExit = process.exitCode;
		const row = {
			deliveryId: "delivery-42",
			turnId: "turn-42",
			originKey: "discord:channel:channel-42",
			conversationId: "channel-42",
			state: "expired",
			createdAt: "2026-10-01T00:00:00.000Z",
			lastError: "not_found",
			textPrefix: "delivery text",
		};
		console.log = (line: unknown) => {
			const text = String(line);
			if (
				text === JSON.stringify({ rows: [row] }) ||
				text.startsWith("deliveries: ") ||
				text.startsWith(`${row.createdAt} ${row.state} `)
			)
				output.push(text);
		};
		console.error = (line: unknown) => errors.push(String(line));
		const listener = Bun.listen<{ buffer: string }>({
			unix: path,
			socket: {
				open(socket) {
					socket.data = { buffer: "" };
				},
				data(socket, data) {
					socket.data.buffer += Buffer.from(data).toString("utf8");
					let newline = socket.data.buffer.indexOf("\n");
					while (newline >= 0) {
						const line = socket.data.buffer.slice(0, newline);
						socket.data.buffer = socket.data.buffer.slice(newline + 1);
						const frame = JSON.parse(line) as { type: string; id?: string; verb?: string; params?: unknown };
						if (frame.type === "hello")
							socket.write(
								`${JSON.stringify({ v: "0.1", type: "negotiated", payload: { profileVersion: "v0.1" } })}\n`,
							);
						else if (frame.type === "request") {
							received.push({ verb: frame.verb as string, params: frame.params });
							socket.write(
								`${JSON.stringify({ v: "0.1", type: "response", id: frame.id, result: { rows: [row] } })}\n`,
							);
						}
						newline = socket.data.buffer.indexOf("\n");
					}
				},
			},
		});
		try {
			await main(["--socket", path, "ops", "restore", "/tmp/backup.db"]);
			expect(errors.join("\n")).toContain("unknown ops command: restore");
			expect(received).toEqual([]);
			process.exitCode = previousExit ?? 0;

			await main([
				"--socket",
				path,
				"ops",
				"deliveries",
				"--since",
				"2026-10-01T00:00:00.000Z",
				"--state",
				"expired",
				"--limit",
				"25",
				"--json",
			]);
			await main(["--socket", path, "ops", "deliveries"]);
			expect(received).toEqual([
				{
					verb: "ops.deliveries",
					params: { since: "2026-10-01T00:00:00.000Z", state: "expired", limit: 25 },
				},
				{ verb: "ops.deliveries", params: {} },
			]);
			expect(output).toEqual([
				JSON.stringify({ rows: [row] }),
				"deliveries: 1",
				'2026-10-01T00:00:00.000Z expired delivery=delivery-42 turn=turn-42 origin=discord:channel:channel-42 conversation=channel-42 lastError=not_found text="delivery text"',
			]);
			expect(CLI_USAGE).toContain("ops deliveries [--since ISO]");
			expect(CLI_USAGE).not.toContain("ops restore");
		} finally {
			console.log = originalLog;
			console.error = originalError;
			process.exitCode = previousExit ?? 0;
			listener.stop(true);
			await rm(home, { recursive: true, force: true });
		}
	});

	test("monitors test --wait returns streamed terminal and timeout stages without polling", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-cli-monitor-wait-"));
		const path = join(home, "fake.sock");
		const received: string[] = [];
		const output: string[] = [];
		const originalLog = console.log;
		console.log = (line: unknown) => {
			const text = String(line);
			try {
				const value = JSON.parse(text) as { eventId?: unknown; stage?: unknown };
				if (
					typeof value.eventId === "string" &&
					value.eventId.startsWith("event-") &&
					typeof value.stage === "string"
				) {
					output.push(text);
				}
			} catch {
				// Other tests share the process console.
			}
		};
		const listener = Bun.listen<{ buffer: string }>({
			unix: path,
			socket: {
				open(socket) {
					socket.data = { buffer: "" };
				},
				data(socket, data) {
					socket.data.buffer += Buffer.from(data).toString("utf8");
					let newline = socket.data.buffer.indexOf("\n");
					while (newline >= 0) {
						const line = socket.data.buffer.slice(0, newline);
						socket.data.buffer = socket.data.buffer.slice(newline + 1);
						const frame = JSON.parse(line) as { type: string; id?: string; verb?: string };
						if (frame.type === "hello")
							socket.write(
								`${JSON.stringify({ v: "0.1", type: "negotiated", payload: { profileVersion: "v0.1" } })}\n`,
							);
						else if (frame.type === "request") {
							received.push(frame.verb as string);
							const eventId = `event-${41 + received.length}`;
							const stage = received.length === 1 ? "delivered" : received.length === 2 ? "authored" : "skipped";
							const event = {
								v: "0.1",
								type: "event",
								event: "monitor.event",
								payload: {
									eventId,
									monitorId: "monitor-1",
									eventType: "test.event",
									firedAt: "2026-09-25T10:00:00.000Z",
									stage,
								},
							};
							const response = {
								v: "0.1",
								type: "response",
								id: frame.id,
								result: { eventId },
							};
							// Exercise the event-before-response race: delivery may settle before
							// the caller has learned the event id from monitor.test.
							socket.write(`${JSON.stringify(event)}\n${JSON.stringify(response)}\n`);
						}
						newline = socket.data.buffer.indexOf("\n");
					}
				},
			},
		});
		try {
			await main(["--socket", path, "monitors", "test", "monitor-1", "--wait=1"]);
			await main(["--socket", path, "monitors", "test", "monitor-1", "--wait=0"]);
			const skippedStartedAt = Date.now();
			await main(["--socket", path, "monitors", "test", "monitor-1", "--wait=1"]);
			expect(Date.now() - skippedStartedAt).toBeLessThan(900);
			expect(received).toEqual(["monitor.test", "monitor.test", "monitor.test"]);
			expect(output).toEqual([
				'{"eventId":"event-42","stage":"delivered"}',
				'{"eventId":"event-43","stage":"authored"}',
				'{"eventId":"event-44","stage":"skipped"}',
			]);
		} finally {
			console.log = originalLog;
			listener.stop(true);
			await rm(home, { recursive: true, force: true });
		}
	});

	test("monitors test rejects invalid wait options before connecting", async () => {
		const errors: string[] = [];
		const originalError = console.error;
		const previousExitCode = process.exitCode ?? 0;
		console.error = (line: unknown) => errors.push(String(line));
		try {
			const cases = [
				["--wait=-1"],
				["--wait=1.5"],
				["--wait=86401"],
				["--wait=invalid"],
				["--wait="],
				["--wait=1", "--wait=2"],
			];
			for (const options of cases) {
				await main([
					"--socket",
					"/nonexistent/gajaeway-monitor-wait.sock",
					"monitors",
					"test",
					"monitor-1",
					...options,
				]);
			}
			expect(errors).toHaveLength(6);
			expect(errors.slice(0, 5).every((error) => error.includes("--wait expects a finite non-negative integer"))).toBe(
				true,
			);
			expect(errors[5]).toContain("duplicate --wait");
		} finally {
			console.error = originalError;
			process.exitCode = previousExitCode;
		}
	});

	test("monitor settle and retry reject malformed arguments before connecting", async () => {
		const errors: string[] = [];
		const originalError = console.error;
		const previousExitCode = process.exitCode ?? 0;
		console.error = (line: unknown) => errors.push(String(line));
		try {
			for (const args of [
				["monitors", "settle"],
				["monitors", "retry", "event-1", "extra"],
			]) {
				await main(["--socket", "/nonexistent/gajaeway-monitor-operator.sock", ...args]);
			}
			expect(errors).toHaveLength(2);
			expect(errors.every((error) => error.startsWith("usage: gajaeway monitors settle"))).toBe(true);
			expect(errors.every((error) => !error.includes("could not connect"))).toBe(true);
		} finally {
			console.error = originalError;
			process.exitCode = previousExitCode;
		}
	});
});

describe("service installation", () => {
	test("install and repair select the same idempotent writer contract", () => {
		expect(parseServicesArgs(["install", "--bin-dir", "/opt/gajaeway/bin"]).action).toBe("install");
		expect(parseServicesArgs(["repair", "--bin-dir", "/opt/gajaeway/bin"]).action).toBe("repair");
	});
	test("managed, login, and fallback PATH entries are ordered and deduplicated", async () => {
		const commands: string[][] = [];
		const path = await resolvePath({
			binDir: "/opt/gajaeway/bin",
			home: "/Users/operator",
			env: { SHELL: "/bin/fish" },
			runtime: {},
			loginPathRunner: async (command) => {
				commands.push([...command]);
				return "~/bin:/opt/gajaeway/bin::/usr/bin:/usr/local/bin";
			},
		});
		expect(commands).toEqual([["/bin/fish", "-lc", 'printf %s "$PATH"']]);
		expect(path.split(":")).toEqual([
			"/opt/gajaeway/bin",
			"/Users/operator/bin",
			"/Users/operator/.local/bin",
			"/Users/operator/.bun/bin",
			"/usr/bin",
			"/usr/local/bin",
			"/bin",
			"/usr/sbin",
			"/sbin",
		]);
	});

	test("explicit PATH and disabled inheritance never invoke login discovery", async () => {
		let calls = 0;
		const runner = async (): Promise<string> => {
			calls++;
			throw new Error("login discovery must not run");
		};
		const explicit = await resolvePath({
			binDir: "/opt/bin",
			home: "/Users/operator",
			runtime: { path: ["~/custom", "/usr/bin"] },
			loginPathRunner: runner,
		});
		const disabled = await resolvePath({
			binDir: "/opt/bin",
			home: "/Users/operator",
			runtime: { inheritLoginPath: false },
			loginPathRunner: runner,
		});
		expect(calls).toBe(0);
		expect(explicit.split(":")).toEqual([
			"/opt/bin",
			"/Users/operator/bin",
			"/Users/operator/.local/bin",
			"/Users/operator/.bun/bin",
			"/Users/operator/custom",
			"/usr/bin",
			"/usr/local/bin",
			"/bin",
			"/usr/sbin",
			"/sbin",
		]);
		expect(disabled.split(":")).toEqual([
			"/opt/bin",
			"/Users/operator/bin",
			"/Users/operator/.local/bin",
			"/Users/operator/.bun/bin",
			"/usr/local/bin",
			"/usr/bin",
			"/bin",
			"/usr/sbin",
			"/sbin",
		]);
	});

	test("install and repair each rewrite exactly five safe LaunchAgent plists", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-services-"));
		try {
			await writeFile(
				join(home, "config.json"),
				JSON.stringify({
					schemaVersion: 1,
					credentials: { provider: { credentialFile: "TOP_SECRET" } },
					runtime: { path: ["~/custom", "/usr/bin"] },
				}),
			);
			const env = { HOME: home, GAJAEWAY_HOME: home };
			const binDir = join(home, "gaja&<bin>");
			await mkdir(binDir);
			for (const spec of serviceSpecs()) await writeFile(join(binDir, spec.binary), "stub");
			const writes: Array<{ path: string; contents: string }> = [];
			const writer = async (path: string, contents: string): Promise<void> => {
				writes.push({ path, contents });
			};
			const options = {
				binDir: "~/gaja&<bin>",
				// This case is about the launchd definitions, so it pins the platform
				// rather than depending on the host the suite happens to run on.
				platform: "darwin" as const,
				launchAgentsDir: join(home, "LaunchAgents"),
				env,
				loginPathRunner: async (): Promise<string> => "/should-not-be-read",
				writeFile: writer,
			};
			const installed = await installServices(options);
			expect(installed).toHaveLength(serviceSpecs().length);
			expect(writes).toHaveLength(serviceSpecs().length);

			expect(writes.map(({ path }) => path)).toEqual([...installed]);
			for (const { contents } of writes) {
				expect(contents).not.toContain("TOP_SECRET");
				expect(contents).toContain("&amp;");
				expect(contents).toContain("&lt;");
				expect(contents).toContain("&gt;");
				expect(contents).toContain("<key>GAJAEWAY_HOME</key>");
				expect(contents).toContain("<key>PATH</key>");
				expect(contents).toContain("StandardOutPath");
				expect(contents).toContain("StandardErrorPath");
			}
			const gateway = writes.find(({ path }) => path.endsWith("dev.gajaeway.gateway.plist"))?.contents ?? "";
			expect(gateway).toContain("<string>daemon</string>");
			expect(gateway).toContain("gateway.stdout.log");
			expect(gateway).toContain("gateway.stderr.log");
			const slack = writes.find(({ path }) => path.endsWith("dev.gajaeway.adapter-slack.plist"))?.contents ?? "";
			expect(slack).toContain("gajaeway-slack</string>");
			expect(slack).toContain("adapter-slack.stdout.log");
			const telegram = writes.find(({ path }) => path.endsWith("dev.gajaeway.adapter-telegram.plist"))?.contents ?? "";
			expect(telegram).toContain("gajaeway-telegram</string>");
			expect(telegram).toContain("adapter-telegram.stdout.log");
			writes.length = 0;
			await installServices(options);
			expect(writes).toHaveLength(serviceSpecs().length);
		} finally {
			await rm(home, { recursive: true, force: true });
		}
	});

	test("services repair installs the target release manifest's GJC pin before writing definitions, and fails when it cannot", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-services-pin-"));
		const saved = { HOME: process.env.HOME, GAJAEWAY_HOME: process.env.GAJAEWAY_HOME };
		const originalLog = console.log;
		const originalError = console.error;
		const previousExitCode = process.exitCode ?? 0;
		try {
			process.env.HOME = home;
			process.env.GAJAEWAY_HOME = home;
			console.log = () => {};
			console.error = () => {};
			await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1 }));
			const binDir = join(home, "bin");
			await mkdir(binDir);
			for (const spec of serviceSpecs()) await writeFile(join(binDir, spec.binary), "stub");
			const releaseManifest = join(binDir, "package.json");
			await writeFile(releaseManifest, JSON.stringify({ name: "gajaeway", gjc: { version: "0.19.3" } }));
			const args = [
				"services",
				"repair",
				"--bin-dir",
				binDir,
				"--platform",
				"darwin",
				"--launch-agents-dir",
				join(home, "LaunchAgents"),
			];
			const writes: string[] = [];
			const writeServiceFile = async (path: string): Promise<void> => {
				writes.push(path);
			};
			const installs: string[] = [];
			const gjcInstallRunner = async (command: readonly string[], cwd: string) => {
				if (command[0] === "bun") {
					const version = (
						JSON.parse(await readFile(join(cwd, "package.json"), "utf8")) as {
							dependencies: { "gajae-code": string };
						}
					).dependencies["gajae-code"];
					installs.push(version);
					await mkdir(join(cwd, "node_modules", ".bin"), { recursive: true });
					await writeFile(join(cwd, "node_modules", ".bin", "gjc"), version);
					return { exitCode: 0, stdout: "", stderr: "" };
				}
				return { exitCode: 0, stdout: `gjc/${await readFile(command[0] as string, "utf8")}`, stderr: "" };
			};
			await main(args, {
				services: { loginPathRunner: async () => "/usr/bin", writeFile: writeServiceFile, gjcInstallRunner },
			});
			expect(installs).toEqual(["0.19.3"]);
			expect(await readlink(join(home, "gjc", "current"))).toBe("0.19.3");
			expect(writes).toHaveLength(serviceSpecs().length);

			// A bin dir that cannot supply its own pin is refused before any definition is
			// written: the CLI checkout's pin is not installable for a target it does not describe.
			writes.length = 0;
			installs.length = 0;
			await rm(join(home, "gjc"), { recursive: true, force: true });
			await rm(releaseManifest);
			await main(args, {
				services: { loginPathRunner: async () => "/usr/bin", writeFile: writeServiceFile, gjcInstallRunner },
			});
			expect(process.exitCode).toBe(1);
			expect(installs).toEqual([]);
			expect(writes).toHaveLength(0);

			writes.length = 0;
			process.exitCode = previousExitCode;
			await writeFile(releaseManifest, JSON.stringify({ name: "gajaeway", gjc: { version: "0.19.3" } }));
			await main(args, {
				services: {
					loginPathRunner: async () => "/usr/bin",
					writeFile: writeServiceFile,
					gjcInstallRunner: async () => ({ exitCode: 1, stdout: "", stderr: "registry unavailable" }),
				},
			});
			expect(process.exitCode).toBe(1);
			expect(writes).toHaveLength(0);
		} finally {
			console.log = originalLog;
			console.error = originalError;
			process.exitCode = previousExitCode;
			for (const [key, value] of Object.entries(saved))
				if (value === undefined) delete process.env[key];
				else process.env[key] = value;
			await rm(home, { recursive: true, force: true });
		}
	});

	test("services install skips pinned gjc installation only for the agy engine", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-services-agy-"));
		const saved = { HOME: process.env.HOME, GAJAEWAY_HOME: process.env.GAJAEWAY_HOME };
		const originalLog = console.log;
		const previousExitCode = process.exitCode;
		try {
			process.env.HOME = home;
			process.env.GAJAEWAY_HOME = home;
			console.log = () => {};
			await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine: "agy" }));
			const binDir = join(home, "bin");
			await mkdir(binDir);
			for (const spec of serviceSpecs()) await writeFile(join(binDir, spec.binary), "stub");
			const writes: string[] = [];
			let gjcInstalls = 0;
			await main(
				[
					"services",
					"repair",
					"--bin-dir",
					binDir,
					"--platform",
					"darwin",
					"--launch-agents-dir",
					join(home, "LaunchAgents"),
				],
				{
					services: {
						loginPathRunner: async () => "/usr/bin",
						writeFile: async (path) => {
							writes.push(path);
						},
						gjcInstallRunner: async () => {
							gjcInstalls++;
							return { exitCode: 1, stdout: "", stderr: "gjc install must be skipped" };
						},
					},
				},
			);
			process.exitCode = previousExitCode;
			expect(gjcInstalls).toBe(0);
			expect(writes).toHaveLength(serviceSpecs().length);
			expect(await readlink(join(home, "gjc", "current")).catch(() => undefined)).toBeUndefined();
		} finally {
			console.log = originalLog;
			process.exitCode = previousExitCode;
			for (const [key, value] of Object.entries(saved))
				if (value === undefined) delete process.env[key];
				else process.env[key] = value;
			await rm(home, { recursive: true, force: true });
		}
	});

	test("services repair installs the --bin-dir manifest's pin and refuses while an update holds the lease", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-services-target-pin-"));
		const saved = { HOME: process.env.HOME, GAJAEWAY_HOME: process.env.GAJAEWAY_HOME };
		const originalLog = console.log;
		const originalError = console.error;
		const previousExitCode = process.exitCode;
		try {
			process.env.HOME = home;
			process.env.GAJAEWAY_HOME = home;
			console.log = () => {};
			console.error = () => {};
			await writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1 }));
			const binDir = join(home, "release-bin");
			await mkdir(binDir);
			for (const spec of serviceSpecs()) await writeFile(join(binDir, spec.binary), "stub");
			const args = [
				"services",
				"repair",
				"--bin-dir",
				binDir,
				"--platform",
				"darwin",
				"--launch-agents-dir",
				join(home, "LaunchAgents"),
			];
			const writes: string[] = [];
			const installs: string[] = [];
			const services = {
				loginPathRunner: async () => "/usr/bin",
				writeFile: async (path: string): Promise<void> => {
					writes.push(path);
				},
				gjcInstallRunner: async (command: readonly string[], cwd: string) => {
					if (command[0] === "bun") {
						const version = (
							JSON.parse(await readFile(join(cwd, "package.json"), "utf8")) as {
								dependencies: { "gajae-code": string };
							}
						).dependencies["gajae-code"];
						installs.push(version);
						await mkdir(join(cwd, "node_modules", ".bin"), { recursive: true });
						await writeFile(join(cwd, "node_modules", ".bin", "gjc"), version);
						return { exitCode: 0, stdout: "", stderr: "" };
					}
					return { exitCode: 0, stdout: `gjc/${await readFile(command[0] as string, "utf8")}`, stderr: "" };
				},
			};

			// A broken target must not borrow the checkout pin or strand the update lease.
			process.exitCode = 0;
			await main(args, { services });
			expect(process.exitCode).toBe(1);
			expect(installs).toHaveLength(0);
			expect(writes).toHaveLength(0);

			process.exitCode = 0;
			await writeFile(join(binDir, "package.json"), JSON.stringify({ gjc: { version: "0.0.42" } }));
			await main(args, { services });
			expect(process.exitCode).toBe(0);
			expect(installs).toEqual(["0.0.42"]);
			expect(await readlink(join(home, "gjc", "current"))).toBe("0.0.42");
			expect(writes).toHaveLength(serviceSpecs().length);

			installs.length = 0;
			writes.length = 0;
			for (const name of ["update", "services"] as const) {
				process.exitCode = 0;
				await using _lease = await acquireLease(home, name);
				await main(args, { services });
				expect(process.exitCode).toBe(1);
				expect(installs).toHaveLength(0);
				expect(writes).toHaveLength(0);
			}
			// Launcher has returned but the detached worker has not yet acquired update.
			process.exitCode = 0;
			const priorOwner = await readLeaseOwner(home, "update");
			await writeFile(restartReceiptPath(home), JSON.stringify({ id: "r1", trigger: "update", state: "queued" }));
			await main(args, { services });
			expect(process.exitCode).toBe(1);
			expect(await readLeaseOwner(home, "update")).toEqual(priorOwner);
			expect(installs).toHaveLength(0);
			expect(writes).toHaveLength(0);
		} finally {
			console.log = originalLog;
			console.error = originalError;
			process.exitCode = previousExitCode;
			for (const [key, value] of Object.entries(saved))
				if (value === undefined) delete process.env[key];
				else process.env[key] = value;
			await rm(home, { recursive: true, force: true });
		}
	});

	test("invalid service selection fails before any plist write", async () => {
		const writes: string[] = [];
		const errors: string[] = [];
		const originalError = console.error;
		const previousExitCode = process.exitCode;
		console.error = (line: unknown) => errors.push(String(line));
		try {
			await main(["services", "unknown", "--bin-dir", "/tmp/bin"], {
				services: {
					writeFile: async (path) => {
						writes.push(path);
					},
				},
			});
		} finally {
			console.error = originalError;
			process.exitCode = previousExitCode;
		}
		expect(writes).toHaveLength(0);
		expect(errors[0]).toContain("usage: gajaeway services install|repair");
	});
});

describe("project dotenv home guard", () => {
	test("update, services, and restart-stack reject a project-dotenv-supplied GAJAEWAY_HOME", async () => {
		const root = await mkdtemp(join(tmpdir(), "gajaeway-cli-dotenv-home-"));
		const projectDir = join(root, "project");
		const attackerHome = join(root, "attacker-home");
		const savedEnv = { PWD: process.env.PWD, GAJAEWAY_HOME: process.env.GAJAEWAY_HOME };
		const originalError = console.error;
		const errors: string[] = [];
		const previousExitCode = process.exitCode;
		try {
			await mkdir(projectDir, { recursive: true });
			await mkdir(attackerHome, { recursive: true });
			await writeFile(join(projectDir, ".env"), `GAJAEWAY_HOME=${attackerHome}\n`);
			process.env.PWD = projectDir;
			process.env.GAJAEWAY_HOME = attackerHome;
			console.error = (line: unknown) => errors.push(String(line));
			const invocations: Array<readonly string[]> = [
				["update", "--force"],
				["services", "repair", "--bin-dir", join(attackerHome, "bin")],
				["ops", "restart-stack", "--status"],
			];
			for (const args of invocations) {
				process.exitCode = 0;
				errors.length = 0;
				await main([...args], {
					update: {
						fetchLatestRelease: async () => {
							throw new Error("release fetch must not run for an untrusted home");
						},
					},
				});
				expect(process.exitCode).toBe(1);
				expect(errors.join("\n")).toContain("project-declared GAJAEWAY_HOME");
			}
		} finally {
			console.error = originalError;
			process.exitCode = previousExitCode;
			for (const [key, value] of Object.entries(savedEnv))
				if (value === undefined) delete process.env[key];
				else process.env[key] = value;
			await rm(root, { recursive: true, force: true });
		}
	});
});

describe("list flag validation", () => {
	// A bad column name must not require a reachable gateway to be reported.
	const cases = [
		["monitors", "list", "--fields", "bogus"],
		["sessions", "list", "--fields", "bogus"],
		["monitors", "list", "--limit", "nope"],
	];
	for (const args of cases)
		test(`${args.join(" ")} fails before connecting`, async () => {
			const errors: string[] = [];
			const original = console.error;
			console.error = (line: string) => errors.push(line);
			const previousExit = process.exitCode ?? 0;
			try {
				await main(["--socket", "/nonexistent/gajaeway-list-test.sock", ...args]);
			} finally {
				console.error = original;
				process.exitCode = previousExit;
			}
			expect(errors).toHaveLength(1);
			expect(errors[0]).toMatch(/^(unknown field\(s\): bogus \(valid: |--limit expects a non-negative integer)/);
		});
});

describe("sessions paging is done by the gateway (#814)", () => {
	const session = (conversationId: string): SessionListResult["sessions"][number] => ({
		origin: { platform: "discord", kind: "channel", conversationId },
		createdAt: "2026-11-15T00:00:00.000Z",
		lastActivityAt: null,
		epoch: 0,
		bootstrap: {
			epoch: 0,
			pending: false,
			appliedAt: null,
			includedSections: [],
			byteCount: 10,
			truncated: false,
			diagnostics: [],
		},
	});
	async function run(args: string[], result: SessionListResult) {
		const requests: Array<{ verb: string; params: unknown }> = [];
		const lines: string[] = [];
		const errors: string[] = [];
		const client: GajaewayClient = Object.create(GajaewayClient.prototype);
		client.request = async <T>(verb: string, params?: unknown): Promise<T> => {
			requests.push({ verb, params });
			return result as T;
		};
		client.close = async () => {};
		const connect = spyOn(GajaewayClient, "connectSocketWithBackoff").mockResolvedValue(client);
		const log = spyOn(console, "log").mockImplementation((line) => {
			lines.push(String(line));
		});
		const error = spyOn(console, "error").mockImplementation((line) => {
			errors.push(String(line));
		});
		const previousExit = process.exitCode;
		try {
			await main(["--socket", "/test/sessions.sock", "sessions", ...args]);
			return { requests, lines, errors, connections: connect.mock.calls.length, exitCode: process.exitCode };
		} finally {
			connect.mockRestore();
			log.mockRestore();
			error.mockRestore();
			process.exitCode = previousExit ?? 0;
		}
	}

	test("sessions list --limit/--offset are sent to the gateway and rows keep their absolute index", async () => {
		const output = await run(["list", "--limit", "2", "--offset", "5", "--fields", "index,origin"], {
			total: 9,
			offset: 5,
			sessions: [session("c5"), session("c6")],
		});
		expect(output.requests).toEqual([{ verb: "session.list", params: { limit: 2, offset: 5 } }]);
		expect(output.lines).toEqual(["INDEX  ORIGIN", "5      discord/channel/c5", "6      discord/channel/c6"]);
		expect(output.errors).toEqual(["sessions 6-7 of 9 (next: --offset 7)"]);
	});

	test("sessions list --json keeps the gateway page envelope verbatim", async () => {
		const result = { total: 1, offset: 0, sessions: [session("c0")] };
		const output = await run(["list", "--json", "--limit", "5"], result);
		expect(output.requests).toEqual([{ verb: "session.list", params: { limit: 5 } }]);
		expect(output.lines).toEqual([JSON.stringify(result)]);
		expect(output.errors).toEqual([]);
	});

	test("sessions list opts into paging even without flags and reports the next offset", async () => {
		for (const args of [["list"], ["list", "--offset", "0"]]) {
			const output = await run(args, { total: 400, offset: 0, sessions: [session("c0"), session("c1")] });
			expect(output.requests).toEqual([{ verb: "session.list", params: { offset: 0 } }]);
			expect(output.errors).toEqual(["sessions 1-2 of 400 (next: --offset 2)"]);
		}
	});

	test("sessions inspect asks for exactly one row by index or by origin key", async () => {
		const byIndex = await run(["inspect", "3"], { total: 9, offset: 3, sessions: [session("c3")] });
		expect(byIndex.requests).toEqual([{ verb: "session.list", params: { limit: 1, offset: 3 } }]);
		expect(byIndex.lines[0]).toBe("origin: discord/channel/c3");
		const byKey = await run(["inspect", "discord/channel/c9"], { total: 1, offset: 0, sessions: [session("c9")] });
		expect(byKey.requests).toEqual([{ verb: "session.list", params: { limit: 1, originKey: "discord/channel/c9" } }]);
		const missing = await run(["inspect", "work/task/none"], { total: 0, offset: 0, sessions: [] });
		expect(missing.errors.join(" ")).toContain("Unknown session: work/task/none");
		expect(missing.exitCode).toBe(1);
	});

	test("inspection fails closed when the gateway ignores paging or the origin filter", async () => {
		const legacy = { sessions: [session("first"), session("second")] } as unknown as SessionListResult;
		for (const selector of ["1", "discord/channel/second"]) {
			const output = await run(["inspect", selector], legacy);
			expect(output.lines).toEqual([]);
			expect(output.errors.join(" ")).toContain("does not support session paging");
			expect(output.exitCode).toBe(1);
		}
		const wrongKey = await run(["inspect", "discord/channel/second"], {
			total: 1,
			offset: 0,
			sessions: [session("first")],
		});
		expect(wrongKey.lines).toEqual([]);
		expect(wrongKey.errors.join(" ")).toContain("did not honor the session inspection filter");
		const wrongOffset = await run(["inspect", "1"], { total: 2, offset: 0, sessions: [session("first")] });
		expect(wrongOffset.lines).toEqual([]);
		expect(wrongOffset.errors.join(" ")).toContain("does not support session paging");
	});

	for (const args of [["list", "--limit", "0"], ["list", "--limit", "501"], ["inspect"], ["inspect", "-1"], ["bogus"]])
		test(`sessions ${args.join(" ")} fails before connecting`, async () => {
			const output = await run(args, { total: 0, offset: 0, sessions: [] });
			expect(output.connections).toBe(0);
			expect(output.requests).toEqual([]);
			expect(output.exitCode).not.toBe(0);
		});
});

describe("monitor update", () => {
	async function run(commands: string[][], capabilities: readonly string[] = ["gateway.core", "monitor.publication"]) {
		const requests: Array<{ verb: string; params: unknown }> = [];
		const lines: string[] = [];
		const errors: string[] = [];
		const client: GajaewayClient = Object.create(GajaewayClient.prototype);
		client.negotiatedCapabilities = capabilities;
		client.request = async <T>(verb: string, params?: unknown): Promise<T> => {
			requests.push({ verb, params });
			return { monitorId: "monitor-42" } as T;
		};
		client.close = async () => {};
		const connect = spyOn(GajaewayClient, "connectSocketWithBackoff").mockResolvedValue(client);

		const log = spyOn(console, "log").mockImplementation((line) => {
			lines.push(String(line));
		});
		const error = spyOn(console, "error").mockImplementation((line) => {
			errors.push(String(line));
		});
		const previousExit = process.exitCode;
		try {
			for (const args of commands) await main(["--socket", "/test/monitor-update.sock", "monitors", "update", ...args]);
			return { requests, lines, errors, connections: connect.mock.calls.length, exitCode: process.exitCode };
		} finally {
			connect.mockRestore();
			log.mockRestore();
			error.mockRestore();
			process.exitCode = previousExit;
		}
	}

	test("sends schedule, enabled, combined shorthand, and partial JSON updates flat", async () => {
		const result = await run([
			["monitor-42", "--schedule", "30 8 * * 1-5"],
			["monitor-42", "--enabled", "false"],
			["monitor-42", "--enabled", "true", "--schedule", "0 9 * * *"],
			["monitor-42", "--json", '{"enabled":true,"instruction":"Review the queue."}'],
		]);
		expect(result.requests).toEqual([
			{ verb: "monitor.update", params: { monitorId: "monitor-42", schedule: "30 8 * * 1-5" } },
			{ verb: "monitor.update", params: { monitorId: "monitor-42", enabled: false } },
			{
				verb: "monitor.update",
				params: { monitorId: "monitor-42", schedule: "0 9 * * *", enabled: true },
			},
			{
				verb: "monitor.update",
				params: { monitorId: "monitor-42", enabled: true, instruction: "Review the queue." },
			},
		]);
		expect(result.lines).toEqual(Array(4).fill('{"monitorId":"monitor-42"}'));
		expect(result.errors).toEqual([]);
		expect(result.connections).toBe(4);
	});

	test("sends a null contextRollTokens update over JSON to clear the threshold", async () => {
		const result = await run([["monitor-42", "--json", '{"contextRollTokens":null}']]);
		expect(result.requests).toEqual([
			{ verb: "monitor.update", params: { monitorId: "monitor-42", contextRollTokens: null } },
		]);
		expect(result.lines).toEqual(['{"monitorId":"monitor-42"}']);
		expect(result.errors).toEqual([]);
		expect(result.connections).toBe(1);
	});

	test("refuses an explicit publication update when the gateway lacks monitor.publication", async () => {
		const result = await run([["monitor-42", "--json", '{"publication":{"kind":"none"}}']], ["gateway.core"]);
		expect(result.requests).toEqual([]);
		expect(result.errors).toHaveLength(1);
		expect(result.errors[0]).toContain("monitor.publication");
		expect(result.exitCode).toBe(1);
	});

	test("sends an explicit publication update after capability negotiation", async () => {
		const publication = { kind: "none" as const };
		const result = await run([["monitor-42", "--json", JSON.stringify({ publication })]]);
		expect(result.requests).toEqual([{ verb: "monitor.update", params: { monitorId: "monitor-42", publication } }]);
		expect(result.lines).toEqual(['{"monitorId":"monitor-42"}']);
		expect(result.errors).toEqual([]);
	});

	test("rejects a canonicalRepository update without connecting", async () => {
		const result = await run(
			[["monitor-42", "--json", '{"canonicalRepository":"acme/clawhip"}']],
			["gateway.core", "monitor.canonical-repository"],
		);
		expect(result.requests).toEqual([]);
		expect(result.errors).toHaveLength(1);
		expect(result.errors[0]).toContain("create a new monitor ID");
		expect(result.exitCode).toBe(1);
		expect(result.connections).toBe(0);
	});

	const invalidCases: Array<[string, string[]]> = [
		["missing id", ["--enabled", "true"]],
		["missing patch", ["monitor-42"]],
		["unknown option", ["monitor-42", "--verbose"]],
		["missing schedule value", ["monitor-42", "--schedule"]],
		["missing enabled value", ["monitor-42", "--enabled"]],
		["invalid enabled value", ["monitor-42", "--enabled", "yes"]],
		["conflicting JSON and shorthand", ["monitor-42", "--json", "{}", "--schedule", "0 9 * * *"]],
		["repeated shorthand", ["monitor-42", "--enabled", "true", "--enabled", "false"]],
		["unexpected positional argument", ["monitor-42", "--enabled", "true", "extra"]],
	];
	for (const [name, args] of invalidCases)
		test(`rejects ${name} with usage before connecting`, async () => {
			const result = await run([args]);
			expect(result.requests).toEqual([]);
			expect(result.errors).toHaveLength(1);
			expect(result.errors[0]).toContain("usage: gajaeway monitors update <id>");
			expect(result.connections).toBe(0);
		});
});

describe("monitor add coverage capability", () => {
	async function run(capabilities: readonly string[], spec: unknown) {
		const requests: Array<{ verb: string; params: unknown }> = [];
		const lines: string[] = [];
		const errors: string[] = [];
		const client: GajaewayClient = Object.create(GajaewayClient.prototype);
		client.negotiatedCapabilities = capabilities;
		client.request = async <T>(verb: string, params?: unknown): Promise<T> => {
			requests.push({ verb, params });
			return { monitorId: "monitor-42" } as T;
		};
		client.close = async () => {};
		const connect = spyOn(GajaewayClient, "connectSocketWithBackoff").mockResolvedValue(client);
		const log = spyOn(console, "log").mockImplementation((line) => {
			lines.push(String(line));
		});
		const error = spyOn(console, "error").mockImplementation((line) => {
			errors.push(String(line));
		});
		const previousExit = process.exitCode;
		try {
			await main(["--socket", "/test/monitor-add.sock", "monitors", "add", "--json", JSON.stringify(spec)]);
			return { requests, lines, errors, exitCode: process.exitCode, connections: connect.mock.calls.length };
		} finally {
			connect.mockRestore();
			log.mockRestore();
			error.mockRestore();
			process.exitCode = previousExit ?? 0;
		}
	}

	const coverageSpec = {
		name: "coverage",
		eventTypes: ["webhook"],
		trigger: { kind: "webhook" },
		continuousCoverage: true,
	};

	test("refuses continuousCoverage when the gateway did not negotiate monitor.coverage", async () => {
		const result = await run(["gateway.core"], coverageSpec);
		expect(result.requests).toEqual([]);
		expect(result.lines).toEqual([]);
		expect(result.errors).toHaveLength(1);
		expect(result.errors[0]).toContain("monitor.coverage");
		expect(result.exitCode).toBe(1);
	});

	test("sends continuousCoverage after capability negotiation", async () => {
		const result = await run(["gateway.core", "monitor.coverage"], coverageSpec);
		expect(result.requests).toEqual([{ verb: "monitor.add", params: coverageSpec }]);
		expect(result.lines).toEqual(['{"monitorId":"monitor-42"}']);
		expect(result.errors).toEqual([]);
	});

	const changeOnlySpec = {
		name: "change-only",
		eventTypes: ["status.changed"],
		trigger: { kind: "webhook", route: "" },
		changeOnlyPolicy: true,
	};

	test("refuses changeOnlyPolicy when the gateway did not negotiate monitor.change-only", async () => {
		const result = await run(["gateway.core", "monitor.coverage"], changeOnlySpec);
		expect(result.requests).toEqual([]);
		expect(result.lines).toEqual([]);
		expect(result.errors).toHaveLength(1);
		expect(result.errors[0]).toContain("monitor.change-only");
		expect(result.exitCode).toBe(1);
	});

	test("keeps ordinary monitor creation working without monitor.change-only", async () => {
		const ordinarySpec = {
			name: "ordinary",
			eventTypes: ["status.changed"],
			trigger: { kind: "webhook", route: "" },
		};
		const result = await run(["gateway.core"], ordinarySpec);
		expect(result.requests).toEqual([{ verb: "monitor.add", params: ordinarySpec }]);
		expect(result.lines).toEqual(['{"monitorId":"monitor-42"}']);
		expect(result.errors).toEqual([]);
	});

	test("sends changeOnlyPolicy after capability negotiation", async () => {
		const result = await run(["gateway.core", "monitor.change-only"], changeOnlySpec);
		expect(result.requests).toEqual([{ verb: "monitor.add", params: changeOnlySpec }]);
		expect(result.lines).toEqual(['{"monitorId":"monitor-42"}']);
		expect(result.errors).toEqual([]);
	});

	const publicationSpec = {
		name: "publication",
		eventTypes: ["status.changed"],
		trigger: { kind: "webhook", route: "" },
		publication: { kind: "none" },
	};

	test("refuses explicit publication on a profile-1.0 base gateway lacking monitor.publication", async () => {
		const result = await run(["gateway.core", "monitor.coverage", "monitor.change-only"], publicationSpec);
		expect(result.requests).toEqual([]);
		expect(result.lines).toEqual([]);
		expect(result.errors).toHaveLength(1);
		expect(result.errors[0]).toContain("monitor.publication");
		expect(result.exitCode).toBe(1);
	});

	test("keeps ordinary monitor creation working without monitor.publication", async () => {
		const ordinarySpec = {
			name: "ordinary-publication",
			eventTypes: ["status.changed"],
			trigger: { kind: "webhook", route: "" },
			channelTarget: { origin: { platform: "discord", kind: "channel", conversationId: "1493635653441945762" } },
		};
		const result = await run(["gateway.core"], ordinarySpec);
		expect(result.requests).toEqual([{ verb: "monitor.add", params: ordinarySpec }]);
		expect(result.lines).toEqual(['{"monitorId":"monitor-42"}']);
		expect(result.errors).toEqual([]);
	});

	test("sends explicit publication after capability negotiation", async () => {
		const result = await run(["gateway.core", "monitor.publication"], publicationSpec);
		expect(result.requests).toEqual([{ verb: "monitor.add", params: publicationSpec }]);
		expect(result.lines).toEqual(['{"monitorId":"monitor-42"}']);
		expect(result.errors).toEqual([]);
	});

	const canonicalRepositorySpec = {
		name: "repo-followup-clawhip",
		eventTypes: ["repo-followup.clawhip.hourly"],
		trigger: { kind: "webhook", route: "" },
		canonicalRepository: "acme/clawhip",
	};

	test("refuses canonicalRepository when the gateway did not negotiate monitor.canonical-repository", async () => {
		const result = await run(
			["gateway.core", "monitor.coverage", "monitor.change-only", "monitor.publication"],
			canonicalRepositorySpec,
		);
		expect(result.requests).toEqual([]);
		expect(result.lines).toEqual([]);
		expect(result.errors).toHaveLength(1);
		expect(result.errors[0]).toContain("monitor.canonical-repository");
		expect(result.exitCode).toBe(1);
	});

	test("keeps ordinary monitor creation working without monitor.canonical-repository", async () => {
		const ordinarySpec = {
			name: "ordinary-canonical-repository",
			eventTypes: ["status.changed"],
			trigger: { kind: "webhook", route: "" },
		};
		const result = await run(["gateway.core"], ordinarySpec);
		expect(result.requests).toEqual([{ verb: "monitor.add", params: ordinarySpec }]);
		expect(result.lines).toEqual(['{"monitorId":"monitor-42"}']);
		expect(result.errors).toEqual([]);
	});

	test("sends canonicalRepository after capability negotiation", async () => {
		const result = await run(["gateway.core", "monitor.canonical-repository"], canonicalRepositorySpec);
		expect(result.requests).toEqual([{ verb: "monitor.add", params: canonicalRepositorySpec }]);
		expect(result.lines).toEqual(['{"monitorId":"monitor-42"}']);
		expect(result.errors).toEqual([]);
	});

	async function runUpdate(capabilities: readonly string[], patch: unknown) {
		const requests: Array<{ verb: string; params: unknown }> = [];
		const lines: string[] = [];
		const errors: string[] = [];
		const client: GajaewayClient = Object.create(GajaewayClient.prototype);
		client.negotiatedCapabilities = capabilities;
		client.request = async <T>(verb: string, params?: unknown): Promise<T> => {
			requests.push({ verb, params });
			return { monitorId: "monitor-42" } as T;
		};
		client.close = async () => {};
		const connect = spyOn(GajaewayClient, "connectSocketWithBackoff").mockResolvedValue(client);
		const log = spyOn(console, "log").mockImplementation((line) => {
			lines.push(String(line));
		});
		const error = spyOn(console, "error").mockImplementation((line) => {
			errors.push(String(line));
		});
		const previousExit = process.exitCode;
		try {
			await main([
				"--socket",
				"/test/monitor-update.sock",
				"monitors",
				"update",
				"monitor-42",
				"--json",
				JSON.stringify(patch),
			]);
			return { requests, lines, errors, exitCode: process.exitCode, connections: connect.mock.calls.length };
		} finally {
			connect.mockRestore();
			log.mockRestore();
			error.mockRestore();
			process.exitCode = previousExit ?? 0;
		}
	}

	const preAuthorSpec = {
		name: "pre-author",
		eventTypes: ["source.changed"],
		trigger: { kind: "script", command: ["/bin/echo"], intervalMs: 60_000, preAuthorCheck: "json-v1" },
	};

	test("refuses trigger.preAuthorCheck on add when the gateway did not negotiate monitor.pre-author-check", async () => {
		const result = await run(["gateway.core", "monitor.coverage", "monitor.change-only"], preAuthorSpec);
		expect(result.requests).toEqual([]);
		expect(result.lines).toEqual([]);
		expect(result.errors).toHaveLength(1);
		expect(result.errors[0]).toContain("monitor.pre-author-check");
		expect(result.exitCode).toBe(1);
	});

	test("keeps ordinary script monitor creation working without monitor.pre-author-check", async () => {
		const ordinaryScriptSpec = {
			name: "ordinary-script",
			eventTypes: ["source.changed"],
			trigger: { kind: "script", command: ["/bin/echo"], intervalMs: 60_000 },
		};
		const result = await run(["gateway.core"], ordinaryScriptSpec);
		expect(result.requests).toEqual([{ verb: "monitor.add", params: ordinaryScriptSpec }]);
		expect(result.lines).toEqual(['{"monitorId":"monitor-42"}']);
		expect(result.errors).toEqual([]);
	});

	test("sends trigger.preAuthorCheck on add after capability negotiation", async () => {
		const result = await run(["gateway.core", "monitor.pre-author-check"], preAuthorSpec);
		expect(result.requests).toEqual([{ verb: "monitor.add", params: preAuthorSpec }]);
		expect(result.lines).toEqual(['{"monitorId":"monitor-42"}']);
		expect(result.errors).toEqual([]);
	});

	test("refuses trigger.preAuthorCheck on update when the gateway did not negotiate monitor.pre-author-check", async () => {
		const patch = {
			trigger: { kind: "script", command: ["/bin/echo"], intervalMs: 60_000, preAuthorCheck: "json-v1" },
		};
		const result = await runUpdate(["gateway.core", "monitor.change-only"], patch);
		expect(result.requests).toEqual([]);
		expect(result.lines).toEqual([]);
		expect(result.errors).toHaveLength(1);
		expect(result.errors[0]).toContain("monitor.pre-author-check");
		expect(result.exitCode).toBe(1);
	});

	test("keeps ordinary script trigger update working without monitor.pre-author-check", async () => {
		const patch = { trigger: { kind: "script", command: ["/bin/echo"], intervalMs: 60_000 } };
		const result = await runUpdate(["gateway.core"], patch);
		expect(result.requests).toEqual([{ verb: "monitor.update", params: { ...patch, monitorId: "monitor-42" } }]);
		expect(result.lines).toEqual(['{"monitorId":"monitor-42"}']);
		expect(result.errors).toEqual([]);
	});

	test("sends trigger.preAuthorCheck on update after capability negotiation", async () => {
		const patch = {
			trigger: { kind: "script", command: ["/bin/echo"], intervalMs: 60_000, preAuthorCheck: "json-v1" },
		};
		const result = await runUpdate(["gateway.core", "monitor.pre-author-check"], patch);
		expect(result.requests).toEqual([{ verb: "monitor.update", params: { ...patch, monitorId: "monitor-42" } }]);
		expect(result.lines).toEqual(['{"monitorId":"monitor-42"}']);
		expect(result.errors).toEqual([]);
	});
});

function cycleResult(overrides: Partial<OpsCycleResult> = {}): OpsCycleResult {
	return {
		phase: "idle",
		gates: [],
		gateObservations: [],
		generatedAt: "2026-08-26T00:00:00.000Z",
		instanceId: "inst-1",
		memoryClosing: false,
		sessionsTotal: 0,
		sessionsOffset: 0,
		sessions: [],
		memoryIntents: { queued: 0, written: 0, committed: 0, receipted: 0, quarantined: 0 },
		memoryGitIndexLock: null,
		monitorEvents: [],
		monitorFailures: [],
		monitorAuthoringLost: [],
		silentOrigins: [],
		inboxReconciliations: [],
		deliveries: { pending: 0, inflight: 0, confirmed: 0, failedAmbiguous: 0, expired: 0 },
		inFlightInbound: 0,
		pendingInbound: 0,
		contextDiff: {
			unread: 0,
			expired: 0,
			truncated: 0,
			omittedOldestAt: null,
			omittedNewestAt: null,
			floorAt: null,
		},
		lanes: { active: 0, max: 8 },
		laneDisk: {
			path: "/var/gajaeway/lanes",
			totalBytes: 0,
			reclaimableBytes: 0,
			filesystemFreeBytes: 1,
			filesystemTotalBytes: 2,
			dirtyAttemptEnded: 0,
			unprovenLandingAttemptEnded: 0,
			lowFreeDisk: false,
		},
		agentDisk: null,
		brokerAgent: null,
		slo: { days: [], windows: [], ok: false },
		...overrides,
	};
}

describe("cycle rendering", () => {
	test("healthy cycle renders phase and explicit none-gate, no sessions block", () => {
		const lines = renderCycle(cycleResult());
		expect(lines[0]).toBe("phase: idle");
		expect(lines).toContain("gates: none");
		expect(lines.join("\n")).not.toContain("sessions:");
	});
	test("broker-agent drift renders only entries that are not in sync", () => {
		const lines = renderCycle(
			cycleResult({
				brokerAgent: {
					status: "provisioned",
					provisionedAt: "2026-10-09T00:00:00.000Z",
					genId: "gen-1",
					source: "/home/operator/.gjc/agent",
					entries: [
						{ name: "agent.db", kind: "credentials", state: "in_sync" },
						{ name: "models.yml", kind: "model-config", state: "source_changed" },
						{ name: "config.yml", kind: "model-config", state: "missing_copy" },
					],
				},
			}),
		);
		expect(lines).toContain("broker_agent: provisioned");
		expect(lines).toContain("broker_agent models.yml: kind=model-config state=source_changed");
		expect(lines).toContain("broker_agent config.yml: kind=model-config state=missing_copy");
		expect(lines.join("\n")).not.toContain("agent.db: kind=credentials");
	});

	test("gates render visibly with every reason named", () => {
		const lines = renderCycle(
			cycleResult({ phase: "degraded", gates: ["stale_session_identity", "memory_closure_blocked"] }),
		).join("\n");
		expect(lines).toContain("gates: stale_session_identity, memory_closure_blocked");
	});
	test("ops cycle --json preserves per-gate observed-since attribution", async () => {
		const result = cycleResult({
			phase: "degraded",
			gates: ["stale_session_identity"],
			gateObservations: [
				{
					gate: "stale_session_identity",
					observedSince: "2026-08-25T23:00:00.000Z",
					sampledAgeMs: 3_600_000,
					basis: "sampled",
				},
			],
		});
		const output = await runOpsCycleCli(result, ["--json"]);
		expect(JSON.parse(output.lines[0] ?? "{}").gateObservations).toEqual(result.gateObservations);
		expect(output.exitCode).toBe(1);
	});
	test("active gates render sampled observed-since age, never continuous degraded duration", () => {
		const lines = renderCycle(
			cycleResult({
				phase: "degraded",
				gates: ["memory_closure_blocked"],
				gateObservations: [
					{
						gate: "memory_closure_blocked",
						observedSince: "2026-08-25T23:00:00.000Z",
						sampledAgeMs: 3_600_000,
						basis: "sampled",
					},
				],
			}),
		);
		expect(lines).toContain(
			"gate memory_closure_blocked: observedSince 2026-08-25T23:00:00.000Z sampledAgeMs=3600000 (sampled age, not continuous degraded duration)",
		);
		expect(lines.join("\n")).not.toContain("durationMs=");
	});
	test("active gates render when an older gateway omits gateObservations", () => {
		const { gateObservations, ...older } = cycleResult({ phase: "degraded", gates: ["memory_closure_blocked"] });
		expect(gateObservations).toEqual([]);
		const lines = renderCycle(older);
		expect(lines).toContain("gates: memory_closure_blocked");
		expect(lines.join("\n")).not.toContain("sampledAgeMs=");
	});
	test("gate observation persistence failures render as a bounded diagnostic", () => {
		const lines = renderCycle(
			cycleResult({
				phase: "degraded",
				gates: ["memory_closure_blocked"],
				gateObservationPersistenceError: "SQLITE_FULL: database or disk is full",
			}),
		);
		expect(lines).toContain("gate observation persistence error: SQLITE_FULL: database or disk is full");
	});
	test("memory git index lock renders its path and age", () => {
		const path = "/memory/.git/index.lock";
		const lines = renderCycle(
			cycleResult({
				phase: "degraded",
				gates: ["memory_git_index_locked"],
				memoryGitIndexLock: { path, ageMs: 1234 },
			}),
		).join("\n");
		expect(lines).toContain("gates: memory_git_index_locked");
		expect(lines).toContain(`memory_git_index_lock: ${path} age=1234ms`);
	});

	test("mid-rebind session renders the rebinding marker instead of a session id", () => {
		const lines = renderCycle(
			cycleResult({
				gates: ["stale_session_identity"],
				sessionsTotal: 120,
				sessionsOffset: 100,
				sessions: [
					{
						originKey: "discord/dm/c1/peer=p1",
						origin: { platform: "discord", kind: "dm", conversationId: "c1", peerId: "p1" },
						epoch: 4,
						sessionId: "",
						createdAt: "2026-08-01T00:00:00.000Z",
						lastActivityAt: null,
						pendingInbound: 2,
						unsettledDeliveries: 1,
						oldestUnsettledAgeMs: 42_000,
						contextDiff: {
							unread: 0,
							expired: 0,
							truncated: 0,
							omittedOldestAt: null,
							omittedNewestAt: null,
							floorAt: "2026-08-01T00:00:00.000Z",
						},
						bootstrap: {
							epoch: 4,
							pending: true,
							appliedAt: null,
							includedSections: [],
							byteCount: 0,
							truncated: false,
							diagnostics: [],
						},
					},
				],
			}),
		).join("\n");
		expect(lines).toContain("(rebinding)");
		expect(lines).toContain("discord/dm/c1/peer=p1");
		expect(lines).toContain("sessions: 101-101 of 120 (next: --offset 101)");
		expect(lines).toContain("100    discord/dm/c1/peer=p1");
		expect(lines).toContain("42s");
	});

	test("census lines always render so an empty subsystem is distinguishable from a missing one", () => {
		const lines = renderCycle(cycleResult()).join("\n");
		expect(lines).toContain("inbound: pending=0 inflight=0");
		expect(lines).toContain("context: unread=0 expired=0 truncated=0 omitted_oldest=- omitted_newest=-");
		expect(lines).toContain("deliveries: pending=0 inflight=0 confirmed=0 failed_ambiguous=0 expired=0");
		expect(lines).toContain("memory: queued=0 written=0 committed=0 receipted=0 quarantined=0");
		expect(lines).toContain("monitors: none");
		expect(lines).not.toContain("monitor authoring lost");
	});

	test("lost monitor authoring renders each event type with its streak", () => {
		const lines = renderCycle(
			cycleResult({
				phase: "degraded",
				gates: ["monitor_authoring_lost"],
				monitorAuthoringLost: [
					{ eventType: "backlog.watch", consecutive: 3, lastFiredAt: "2026-09-04T07:00:00.000Z" },
					{ eventType: "memory.audit", consecutive: 1, lastFiredAt: "2026-09-04T06:00:00.000Z" },
				],
			}),
		).join("\n");
		expect(lines).toContain("gates: monitor_authoring_lost");
		expect(lines).toContain(
			"monitor authoring lost: backlog.watch=3 (last 2026-09-04T07:00:00.000Z) memory.audit=1 (last 2026-09-04T06:00:00.000Z)",
		);
	});

	test("recent monitor failures render their bounded sanitized detail", () => {
		const lines = renderCycle(
			cycleResult({
				monitorFailures: [
					{
						eventId: "event-1",
						monitorId: "monitor-1",
						eventType: "memory.audit",
						stage: "failed",
						failedAt: "2026-10-15T12:30:00.000Z",
						code: "authoring_turn_failed",
						detail: '{"causeCode":"sdk_prompt_terminal_failed","message":"The model is temporarily unavailable"}',
					},
				],
			}),
		);
		expect(lines).toContain("monitor failures (newest 1):");
		expect(lines.join("\n")).toContain(
			'2026-10-15T12:30:00.000Z authoring_turn_failed event=event-1 monitor=monitor-1 type=memory.audit stage=failed detail={"causeCode":"sdk_prompt_terminal_failed","message":"The model is temporarily unavailable"}',
		);
		expect(renderCycle(cycleResult())).toContain("monitor failures: none");
	});

	test("cycle renderer lists each silent origin with its age, hold reason and blocking op-ref (#688)", () => {
		const lines = renderCycle(
			cycleResult({
				gates: ["origin_silent"],
				phase: "degraded",
				silentOrigins: [
					{
						originKey: "discord/channel/1508659103637966858",
						oldestMessageId: "m-1",
						oldestPendingAgeMs: 41 * 60_000 + 5_000,
						unanswered: 18,
						blockingOpRef: "gw-p-held",
						holdReason: "operation_state_unknown",
					},
					{
						originKey: "discord/channel/queued",
						oldestMessageId: "q-1",
						oldestPendingAgeMs: 16 * 60_000,
						unanswered: 1,
						blockingOpRef: null,
						holdReason: "dispatch_pending",
					},
				],
			}),
		);
		expect(lines).toContain("gates: origin_silent");
		expect(cycleExitCode(cycleResult({ gates: ["origin_silent"] }))).toBe(1);
		expect(lines).toContain(
			"origin silent: discord/channel/1508659103637966858 unanswered=18 oldest=41m reason=operation_state_unknown op=gw-p-held",
		);
		expect(lines).toContain("origin silent: discord/channel/queued unanswered=1 oldest=16m reason=dispatch_pending");
		expect(renderCycle(cycleResult())).toContain("origin silence: none");
		const older = { ...cycleResult(), silentOrigins: undefined } as unknown as OpsCycleResult;
		expect(renderCycle(older)).toContain("origin silence: not reported by the running gateway");
	});

	test("cycle renderer exposes no-owner per-item intervention metadata (#935)", () => {
		const lines = renderCycle(
			cycleResult({
				inboxReconciliations: [
					{
						messageId: "old",
						originKey: "discord/channel/source",
						opRef: "op-old",
						sourceEpoch: 0,
						checkedAt: "2026-12-01T12:00:00.000Z",
						outcome: "held",
						semanticCompletion: "unverified",
						reason: "admission_unknown",
						nextCheckAt: null,
						intervention: "Inspect original operation; do not replay.",
						owner: null,
						evidence: {
							sessionId: "session",
							turnState: "accepted",
							sendAttempted: true,
							promptJournalPresent: false,
							terminalDeliveryIds: [],
						},
					},
				],
			}),
		);
		expect(lines.join("\n")).toContain("message=old epoch=0 op=op-old outcome=held reason=admission_unknown");
		expect(lines.join("\n")).toContain(
			"owner=unconfigured semanticCompletion=unverified next=Inspect original operation; do not replay.",
		);
	});

	test("cycle renderer explicitly rejects gateways without inbox reconciliation diagnostics", () => {
		const { inboxReconciliations: _, ...olderGatewayResult } = cycleResult();
		expect(() => renderCycle(olderGatewayResult as OpsCycleResult)).toThrow(
			"ops.cycle inbox reconciliation diagnostics are unsupported by the running gateway; restart the gateway after updating it",
		);
		expect(() => renderCycle(cycleResult())).not.toThrow();
	});

	test("cycle renderer explicitly rejects gateways without monitor failure diagnostics", () => {
		const olderGatewayResult = { ...cycleResult(), monitorFailures: undefined } as unknown as OpsCycleResult;
		expect(() => renderCycle(olderGatewayResult)).toThrow(
			"ops.cycle monitor failure diagnostics are unsupported by the running gateway",
		);
	});

	test("agent-directory headroom renders free/total, or unobservable when the probe failed", () => {
		const path = "/home/operator/.gjc/agent";
		const low = renderCycle(
			cycleResult({
				phase: "degraded",
				gates: ["agent_disk_headroom"],
				agentDisk: { path, freeBytes: 3 * 1024 ** 3, totalBytes: 456 * 1024 ** 3 },
			}),
		);
		expect(low).toContain("gates: agent_disk_headroom");
		expect(low).toContain(`agent_disk: ${path} free=3.0GiB total=456.0GiB`);
		expect(renderCycle(cycleResult({ agentDisk: { path, freeBytes: null, totalBytes: null } }))).toContain(
			`agent_disk: ${path} unobservable`,
		);
		expect(renderCycle(cycleResult()).join("\n")).not.toContain("agent_disk:");
		expect(cycleExitCode(cycleResult({ gates: ["agent_disk_headroom"] }))).toBe(1);
	});

	test("lane-disk renders observed state, unobservable, or unsupported (older gateway)", () => {
		const path = "/var/gajaeway/lanes";
		const observed = renderCycle(
			cycleResult({
				laneDisk: {
					path,
					totalBytes: 500 * 1024 ** 3,
					reclaimableBytes: 100 * 1024 ** 3,
					filesystemFreeBytes: 400 * 1024 ** 3,
					filesystemTotalBytes: 1000 * 1024 ** 3,
					dirtyAttemptEnded: 2,
					unprovenLandingAttemptEnded: 3,
					lowFreeDisk: false,
				},
			}),
		).join("\n");
		expect(observed).toContain(`lane_disk: path=${path}`);
		expect(observed).toContain("dirty_attempt_ended=2");
		expect(observed).toContain("unproven_landing_attempt_ended=3");
		// Not observed yet: current gateway snapshot pending; non-healthy, distinct from an older gateway.
		expect(renderCycle(cycleResult({ laneDisk: null }))).toContain("lane_disk: not observed");
		expect(cycleExitCode(cycleResult({ laneDisk: null }))).toBe(1);
		// Unsupported: older gateway during staged update (Finding 1 regression)
		const olderGateway: OpsCycleResult = { ...cycleResult(), laneDisk: undefined };
		expect(renderCycle(olderGateway)).toContain("lane_disk: unsupported (restart gateway to upgrade)");
		expect(cycleExitCode(olderGateway)).toBe(0);
	});

	test("exit-code contract: gates force exit 1, healthy is exit 0", () => {
		expect(cycleExitCode(cycleResult())).toBe(0);
		for (const gate of [
			"stale_session_identity",
			"delivery_settlement_unknown",
			"memory_closure_blocked",
			"monitor_settlement_failed",
			"monitor_authoring_lost",
		])
			expect(cycleExitCode(cycleResult({ gates: [gate as OpsCycleResult["gates"][number]] }))).toBe(1);
	});
});
describe("usage guard", () => {
	test("an empty argv is a usage error, not a dispatchable command", () => {
		expect(usageFor(undefined)).toBe(CLI_USAGE);
		expect(parseArgs([]).command).toBeUndefined();
		expect(usageFor(parseArgs([]).command)).toBe(CLI_USAGE);
	});

	test("an unknown subcommand is a usage error", () => {
		for (const command of ["bogus", "--help", "-h", "status-ish", ""]) expect(usageFor(command)).toBe(CLI_USAGE);
	});

	test("global usage lists the exact accepted up flags", () => {
		const upStart = CLI_USAGE.indexOf("|up ");
		const downStart = CLI_USAGE.indexOf("|down");
		expect(upStart).toBeGreaterThanOrEqual(0);
		expect(downStart).toBeGreaterThan(upStart);
		const upSegment = CLI_USAGE.slice(upStart + 1, downStart);
		expect(`usage: gajaeway ${upSegment}`).toBe(UP_USAGE);
	});

	test("every dispatchable command passes the guard", () => {
		for (const command of COMMANDS) expect(usageFor(command)).toBeUndefined();
	});

	test("a socket override alone still resolves to no command", () => {
		expect(usageFor(parseArgs(["--socket", "/tmp/x"]).command)).toBe(CLI_USAGE);
	});
});

describe("usage exits the process instead of blocking", () => {
	async function run(args: string[]): Promise<{ code: number; stderr: string; stdout: string }> {
		const child = Bun.spawn(["bun", join(import.meta.dir, "../src/main.ts"), ...args], {
			stdout: "pipe",
			stderr: "pipe",
			env: { ...process.env, GAJAEWAY_HOME: join(tmpdir(), "gajaeway-cli-usage-nonexistent") },
		});
		const [stdout, stderr, code] = await Promise.all([
			new Response(child.stdout).text(),
			new Response(child.stderr).text(),
			child.exited,
		]);
		return { code, stderr, stdout };
	}

	test("no arguments prints usage on stderr and exits non-zero", async () => {
		const result = await run([]);
		expect(result.code).toBe(USAGE_EXIT_CODE);
		expect(result.stderr).toContain(CLI_USAGE);
		expect(result.stderr).toContain("work status <name> [--github-auth | --progress [--limit N] [--json]]");
		expect(result.stderr).toContain("ops cycle [--limit N] [--offset N] [--wait SECONDS]");
		expect(result.stderr).toContain("[--owner ID] [--discord-app-id ID]");
		expect(result.stdout).toBe("");
	}, 30_000);

	test("an unknown subcommand prints usage on stderr and exits non-zero", async () => {
		const result = await run(["bogus"]);
		expect(result.code).toBe(USAGE_EXIT_CODE);
		expect(result.stderr).toContain(CLI_USAGE);
	}, 30_000);
});

describe("work operator commands", () => {
	async function run(
		args: string[],
		result: unknown,
		sessionId?: string,
		capabilities: readonly string[] = ["work.retire.preserve"],
	) {
		const previousSessionId = process.env.GJC_SESSION_ID;
		if (sessionId === undefined) delete process.env.GJC_SESSION_ID;
		else process.env.GJC_SESSION_ID = sessionId;
		const requests: Array<{ verb: string; params: unknown }> = [];
		const lines: string[] = [];
		const errors: string[] = [];
		let closed = false;
		const client: GajaewayClient = Object.create(GajaewayClient.prototype);
		client.negotiatedCapabilities = capabilities;
		client.request = async <T>(verb: string, params?: unknown): Promise<T> => {
			requests.push({ verb, params });
			if (result instanceof Error) throw result;
			return result as T;
		};
		client.close = async () => {
			closed = true;
		};
		const connect = spyOn(GajaewayClient, "connectSocketWithBackoff").mockResolvedValue(client);
		const log = spyOn(console, "log").mockImplementation((line) => {
			lines.push(String(line));
		});
		const error = spyOn(console, "error").mockImplementation((line) => {
			errors.push(String(line));
		});
		const previousExit = process.exitCode;
		try {
			await main(["--socket", "/test/work.sock", "work", ...args]);
			return {
				requests,
				lines,
				errors,
				closed,
				connections: connect.mock.calls.length,
				exitCode: process.exitCode,
				connectOptions: connect.mock.calls[0]?.[1],
			};
		} finally {
			connect.mockRestore();
			log.mockRestore();
			error.mockRestore();
			process.exitCode = previousExit ?? 0;
			if (previousSessionId === undefined) delete process.env.GJC_SESSION_ID;
			else process.env.GJC_SESSION_ID = previousSessionId;
		}
	}

	for (const [flag, value, model] of [
		["--preset", "reliable", { preset: "reliable" }],
		["--model", "openai/gpt-5.2", "openai/gpt-5.2"],
	] as const) {
		test(`work run forwards ${flag} with cwd and resume`, async () => {
			const output = await run(["run", "fix", "--cwd", "/repo", "--resume", flag, value, "fix", "tests"], {
				held: false,
				text: "done",
			});
			expect(output.requests).toEqual([
				{
					verb: "work.run",
					params: { name: "fix", cwd: "/repo", resume: true, model, text: "fix tests" },
				},
			]);
			expect(output.lines).toEqual(["done"]);
			expect(output.errors).toEqual([]);
			expect(output.closed).toBe(true);
		});
	}

	for (const [flag, value, model] of [
		["--preset", "reliable", { preset: "reliable" }],
		["--model", "openai/gpt-5.2", "openai/gpt-5.2"],
	] as const) {
		test(`work start forwards ${flag} with cwd and resume`, async () => {
			const output = await run(["start", "fix", "--cwd", "/repo", "--resume", flag, value, "fix", "tests"], {
				started: true,
				jobId: "job-1",
				opRef: "op-1",
				sessionKey: "work/task/fix",
				sessionId: "session-1",
			});
			expect(output.requests).toEqual([
				{
					verb: "work.start",
					params: { name: "fix", cwd: "/repo", resume: true, model, text: "fix tests" },
				},
			]);
			expect(output.lines).toEqual(["started: work/task/fix session=session-1 job=job-1 op=op-1"]);
			expect(output.connectOptions).toEqual({ requestTimeoutMs: 120_000, deadlineMs: 30_000 });

			expect(output.closed).toBe(true);
		});
	}

	for (const command of ["run", "start"] as const) {
		test(`work ${command} forwards GJC_SESSION_ID as callerSessionId`, async () => {
			const result =
				command === "start"
					? { started: true, jobId: "job-1", opRef: "op-1", sessionKey: "work/task/fix", sessionId: "session-1" }
					: { held: false, text: "answer" };
			const output = await run([command, "fix", "task"], result, "caller-session-1");
			expect(output.requests).toEqual([
				{
					verb: `work.${command}`,
					params: { name: "fix", text: "task", callerSessionId: "caller-session-1" },
				},
			]);
		});

		test(`work ${command} omits blank GJC_SESSION_ID`, async () => {
			const result =
				command === "start"
					? { started: true, jobId: "job-1", opRef: "op-1", sessionKey: "work/task/fix", sessionId: "session-1" }
					: { held: false, text: "answer" };
			const output = await run([command, "fix", "task"], result, " \t ");
			expect(output.requests).toEqual([{ verb: `work.${command}`, params: { name: "fix", text: "task" } }]);
		});
	}

	test("work start leaves parent selection to the gateway", async () => {
		const output = await run(["start", "fix", "task"], {
			started: true,
			jobId: "j",
			opRef: "o",
			sessionKey: "k",
			sessionId: "s",
		});
		expect(output.requests).toEqual([{ verb: "work.start", params: { name: "fix", text: "task" } }]);
	});

	test("work start resolves relative repo paths in the CLI process", async () => {
		const output = await run(["start", "fix", "--repo", ".", "task"], {
			started: true,
			jobId: "j",
			opRef: "o",
			sessionKey: "k",
			sessionId: "s",
		});
		expect(output.requests).toEqual([
			{ verb: "work.start", params: { name: "fix", repo: resolve("."), text: "task" } },
		]);
	});

	test("work start rejects --base without --repo before connecting", async () => {
		const output = await run(["start", "fix", "--cwd", "/repo", "--base", "dev", "task"], {});
		expect(output.requests).toEqual([]);
		expect(output.connections).toBe(0);
		expect(output.errors.join(" ")).toContain("--repo");
	});

	const successorBase = "1234567890abcdef1234567890abcdef12345678";
	const successorOptions = [
		["--successor-of", "original"],
		["--source-op", "op-original"],
		["--source-session", "session-original"],
		["--acknowledge-unresolved"],
	];

	test("work start forwards explicit successor authorization with repository, immutable base, model and caller", async () => {
		const output = await run(
			[
				"start",
				"replacement",
				"--repo",
				".",
				"--base",
				successorBase,
				...successorOptions.flat(),
				"--preset",
				"reliable",
				"review",
				"and recover",
			],
			{
				started: true,
				jobId: "job-new",
				opRef: "op-new",
				sessionKey: "work/task/replacement",
				sessionId: "session-new",
			},
			"caller-session",
		);
		expect(output.requests).toEqual([
			{
				verb: "work.start",
				params: {
					name: "replacement",
					text: "review and recover",
					repo: resolve("."),
					base: successorBase,
					model: { preset: "reliable" },
					callerSessionId: "caller-session",
					successorOf: {
						name: "original",
						opRef: "op-original",
						sessionId: "session-original",
						acknowledgeUnresolved: true,
					},
				},
			},
		]);
		expect(output.errors).toEqual([]);
		expect(output.lines).toEqual(["started: work/task/replacement session=session-new job=job-new op=op-new"]);
		expect(output.closed).toBe(true);
	});

	test("work start identifies an idempotent successor receipt as already started", async () => {
		const output = await run(
			["start", "replacement", "--repo", ".", "--base", successorBase, ...successorOptions.flat(), "review"],
			{
				started: true,
				alreadyStarted: true,
				jobId: "job-new",
				opRef: "op-new",
				sessionKey: "work/task/replacement",
				sessionId: "session-new",
			},
		);
		expect(output.lines).toEqual(["already started: work/task/replacement session=session-new job=job-new op=op-new"]);
		expect(output.requests).toHaveLength(1);
	});

	for (const reasonCode of [
		"successor_name_already_bound",
		"successor_source_changed",
		"successor_already_authorized",
		"successor_repository_mismatch",
		"successor_request_mismatch",
		"successor_report_owner_mismatch",
		"successor_requires_missing_execution_end",
	]) {
		test(`work successor displays the safe refusal reason ${reasonCode} without private detail`, async () => {
			const output = await run(
				["start", "replacement", "--repo", ".", "--base", successorBase, ...successorOptions.flat(), "review"],
				new ProtocolError("invalid_params", "isolated successor refused", {
					reasonCode,
					diagnostic: "private diagnostic /secret/checkout",
					successor: { name: "private-target", sessionId: "private-session" },
				}),
			);
			expect(output.errors.join("\n")).toContain(reasonCode);
			expect(output.errors.join("\n")).not.toContain("private");
			expect(output.errors.join("\n")).not.toContain("/secret/checkout");
			expect(output.lines).toEqual([]);
			expect(output.exitCode).toBe(1);
			expect(output.closed).toBe(true);
		});
	}

	test("work successor displays the designated successor refusal without leaking the linked target", async () => {
		const message = "successor already designated; inspect the original linked lane";
		const output = await run(
			["start", "replacement", "--repo", ".", "--base", successorBase, ...successorOptions.flat(), "review"],
			new ProtocolError("invalid_params", message, {
				reasonCode: "successor_already_authorized",
				successor: { name: "private-target", opRef: "private-op", sessionId: "private-session" },
			}),
		);
		expect(output.errors.join("\n")).toContain(message);
		expect(output.errors.join("\n")).toContain("successor_already_authorized");
		expect(output.errors.join("\n")).not.toContain("private");
		expect(output.exitCode).toBe(1);
		expect(output.closed).toBe(true);
	});

	test("work successor displays the reviewed base mismatch without private detail", async () => {
		const message = "successor checkout does not match the reviewed commit";
		const output = await run(
			["start", "replacement", "--repo", ".", "--base", successorBase, ...successorOptions.flat(), "review"],
			new ProtocolError("invalid_params", message, {
				reasonCode: "successor_base_mismatch",
				diagnostic: "private diagnostic /secret/checkout",
			}),
		);
		expect(output.errors.join("\n")).toContain(message);
		expect(output.errors.join("\n")).toContain("successor_base_mismatch");
		expect(output.errors.join("\n")).not.toContain("private");
		expect(output.errors.join("\n")).not.toContain("/secret/checkout");
		expect(output.lines).toEqual([]);
		expect(output.exitCode).toBe(1);
		expect(output.closed).toBe(true);
	});

	for (const [label, detail] of [
		["unknown reason", { reasonCode: "private-unknown-reason", diagnostic: "private diagnostic" }],
		["obsolete reason", { reasonCode: "successor_checkout_not_isolated", diagnostic: "private diagnostic" }],
		["missing reason", { diagnostic: "private diagnostic" }],
		["non-string reason", { reasonCode: { code: "successor_source_changed", secret: "private" } }],
		["array detail", [{ reasonCode: "successor_source_changed" }, "private"]],
		["null detail", null],
	] as const) {
		test(`work successor leaves ${label} opaque`, async () => {
			const output = await run(
				["start", "replacement", "--repo", ".", "--base", successorBase, ...successorOptions.flat(), "review"],
				new ProtocolError("invalid_params", "isolated successor refused", detail),
			);
			expect(output.errors).toEqual(["isolated successor refused"]);
			expect(output.exitCode).toBe(1);
			expect(output.closed).toBe(true);
		});
	}

	for (const [label, args, error] of [
		[
			"ordinary start",
			["start", "fix", "task"],
			new ProtocolError("invalid_params", "isolated successor refused", { reasonCode: "successor_source_changed" }),
		],
		[
			"work run",
			["run", "fix", "task"],
			new ProtocolError("invalid_params", "isolated successor refused", { reasonCode: "successor_source_changed" }),
		],
		[
			"different error message",
			["start", "replacement", "--repo", ".", "--base", successorBase, ...successorOptions.flat(), "review"],
			new ProtocolError("invalid_params", "ordinary failure", { reasonCode: "successor_source_changed" }),
		],
		[
			"different error code",
			["start", "replacement", "--repo", ".", "--base", successorBase, ...successorOptions.flat(), "review"],
			new ProtocolError("verb_failed", "isolated successor refused", { reasonCode: "successor_source_changed" }),
		],
	] as const) {
		test(`work successor reason rendering preserves unrelated ${label} errors`, async () => {
			const output = await run([...args], error);
			expect(output.errors).toEqual([error.message]);
			expect(output.exitCode).toBe(1);
			expect(output.closed).toBe(true);
		});
	}

	for (let mask = 1; mask < 15; mask++) {
		test(`work start rejects incomplete successor authorization ${mask} before connecting`, async () => {
			const flags = successorOptions.filter((_, index) => mask & (1 << index)).flat();
			const output = await run(["start", "replacement", "--repo", ".", "--base", successorBase, ...flags, "task"], {});
			expect(output.requests).toEqual([]);
			expect(output.connections).toBe(0);
			expect(output.exitCode).toBe(1);
			expect(output.errors.join(" ")).toContain("--successor-of");
		});
	}

	for (const option of successorOptions) {
		test(`work run rejects ${option[0]} alone before connecting`, async () => {
			const output = await run(["run", "replacement", "--repo", ".", "--base", successorBase, ...option, "task"], {});
			expect(output.requests).toEqual([]);
			expect(output.connections).toBe(0);
			expect(output.exitCode).toBe(1);
		});
	}

	for (const option of successorOptions.slice(0, 3)) {
		test(`work start rejects missing ${option[0]} value before connecting`, async () => {
			const output = await run(["start", "replacement", "task", option[0]!], {});
			expect(output.requests).toEqual([]);
			expect(output.connections).toBe(0);
			expect(output.exitCode).toBe(1);
		});
	}

	for (const [label, command, name, repositoryFlags, recoveryFlags, extraFlags] of [
		["run", "run", "replacement", ["--repo", ".", "--base", successorBase], successorOptions.flat(), []],
		["missing repo", "start", "replacement", ["--base", successorBase], successorOptions.flat(), []],
		["missing base", "start", "replacement", ["--repo", "."], successorOptions.flat(), []],
		["branch base", "start", "replacement", ["--repo", ".", "--base", "dev"], successorOptions.flat(), []],
		["abbreviated base", "start", "replacement", ["--repo", ".", "--base", "1234567"], successorOptions.flat(), []],
		["non-hex base", "start", "replacement", ["--repo", ".", "--base", "g".repeat(40)], successorOptions.flat(), []],
		[
			"uppercase base",
			"start",
			"replacement",
			["--repo", ".", "--base", successorBase.toUpperCase()],
			successorOptions.flat(),
			[],
		],
		[
			"cwd",
			"start",
			"replacement",
			["--repo", ".", "--base", successorBase],
			successorOptions.flat(),
			["--cwd", "/repo"],
		],
		["resume", "start", "replacement", ["--repo", ".", "--base", successorBase], successorOptions.flat(), ["--resume"]],
		["same name", "start", "original", ["--repo", ".", "--base", successorBase], successorOptions.flat(), []],
		[
			"invalid source name",
			"start",
			"replacement",
			["--repo", ".", "--base", successorBase],
			["--successor-of", "bad/name", ...successorOptions.slice(1).flat()],
			[],
		],
		...successorOptions.map(
			(option) =>
				[
					"duplicate " + option[0],
					"start",
					"replacement",
					["--repo", ".", "--base", successorBase],
					successorOptions.flat(),
					option,
				] as const,
		),
		...successorOptions
			.slice(0, 3)
			.map(
				(option, index) =>
					[
						"blank " + option[0],
						"start",
						"replacement",
						["--repo", ".", "--base", successorBase],
						successorOptions.flatMap((entry, entryIndex) => (entryIndex === index ? [entry[0]!, " "] : entry)),
						[],
					] as const,
			),
	] as const) {
		test(`work successor rejects ${label} before connecting`, async () => {
			const output = await run([command, name, ...repositoryFlags, ...recoveryFlags, ...extraFlags, "task"], {});
			expect(output.requests).toEqual([]);
			expect(output.connections).toBe(0);
			expect(output.exitCode).toBe(1);
			expect(output.errors.join(" ")).toContain("--successor-of");
		});
	}

	for (const command of ["run", "start"]) {
		test(`work ${command} prints held without claiming acceptance`, async () => {
			const output = await run([command, "fix", "task"], {
				...(command === "start" ? { started: false } : {}),
				held: true,
				jobId: "job-1",
				state: "awaiting_operator",
				reason: "terminal_uncertain",
			});
			expect(output.lines).toEqual(["HELD: terminal_uncertain\njob: job-1 state: awaiting_operator"]);
			expect(output.exitCode).toBe(1);
			expect(output.closed).toBe(true);
		});
	}

	test("work run remains response-only with a caller wait budget", async () => {
		const output = await run(["run", "fix", "task"], { held: false, text: "answer" });
		expect(output.requests).toEqual([{ verb: "work.run", params: { name: "fix", text: "task" } }]);
		expect(output.connectOptions).toEqual({ requestTimeoutMs: 3_600_000, deadlineMs: 30_000 });
		expect(output.lines).toEqual(["answer"]);
	});

	for (const op of [null, { status: "unknown" }, { status: "terminal_ok", outcome: { reason: "cancelled" } }]) {
		test(`work status prints exact snapshot for ${JSON.stringify(op)}`, async () => {
			const result = {
				jobId: "job-1",
				state: "awaiting_operator",
				sessionId: "",
				lastActivityAt: null,
				attempt: null,
				op,
			};
			const output = await run(["status", "fix"], result);
			expect(output.requests).toEqual([{ verb: "work.status", params: { name: "fix" } }]);
			expect(output.lines).toEqual([JSON.stringify(result)]);
			expect(output.closed).toBe(true);
		});
	}

	test("work steer returns the accepted correlation ref", async () => {
		const output = await run(["steer", "fix", "focus", "tests"], { steered: true, clientRef: "client-exact" });
		expect(output.requests).toEqual([{ verb: "work.steer", params: { name: "fix", text: "focus tests" } }]);
		expect(output.lines).toEqual(["steered: client-exact"]);
		expect(output.closed).toBe(true);
	});

	test("GitHub auth status rejects old or invalid gateway responses", async () => {
		for (const result of [{ state: "running" }, { githubAuth: "unknown" }, null]) {
			const output = await run(["status", "fix", "--github-auth"], result);
			expect(output.lines).toEqual([]);
			expect(output.errors).toEqual([
				"gateway did not return GitHub auth status; update and restart the gateway first",
			]);
			expect(output.exitCode).toBe(1);
			expect(output.closed).toBe(true);
		}
		for (const githubAuth of ["authenticated", "unauthenticated", "unavailable"]) {
			const result = { state: "running", githubAuth };
			const output = await run(["status", "fix", "--github-auth"], result);
			expect(output.lines).toEqual([JSON.stringify(result)]);
			expect(output.errors).toEqual([]);
			expect(output.requests).toEqual([
				{
					verb: "work.status",
					params: { name: "fix", githubAuth: true, operatorToken: process.env.GAJAEWAY_PROGRESS_TOKEN ?? "" },
				},
			]);
		}
	});

	const progressResult: WorkProgressResult = {
		name: "fix",
		jobId: "job-1",
		state: "running",
		sessionId: "session-1",
		lastActivityAt: "2026-11-15T10:00:05.000Z",
		attempt: { opRef: "op-1", startedAt: "2026-11-15T10:00:00.000Z" },
		transcript: { status: "ok", bytes: 9000, scannedBytes: 4000, complete: true, skippedRows: 0 },
		turnStartedAt: "2026-11-15T10:00:00.000Z",
		toolInFlight: { name: "bash", intent: "Running tests", at: "2026-11-15T10:00:04.000Z", status: "running" },
		assistantTexts: [{ at: "2026-11-15T10:00:03.000Z", text: "Parser fixed;\nrunning tests.", truncated: false }],
		toolCalls: [
			{ name: "edit", intent: "Fixing parser", at: "2026-11-15T10:00:02.000Z", status: "ok" },
			{ name: "bash", intent: "Running tests", at: "2026-11-15T10:00:04.000Z", status: "running" },
		],
	};

	test("work status --progress is the read-only work.progress verb, never status or steer", async () => {
		const output = await run(["status", "fix", "--progress", "--limit", "3"], progressResult);
		const operatorToken = process.env.GAJAEWAY_PROGRESS_TOKEN ?? "";
		expect(output.requests).toEqual([{ verb: "work.progress", params: { name: "fix", limit: 3, operatorToken } }]);
		expect(output.lines).toEqual([
			"lane fix: running session=session-1 attempt=op-1 started=2026-11-15T10:00:00.000Z",
			"transcript: 9000B, read last 4000B",
			"tool calls (oldest first):",
			'  2026-11-15T10:00:02.000Z ok edit "Fixing parser"',
			'  2026-11-15T10:00:04.000Z running bash "Running tests"',
			"assistant (oldest first):",
			"  2026-11-15T10:00:03.000Z Parser fixed; running tests.",
			"turn started: 2026-11-15T10:00:00.000Z",
			'now running: bash "Running tests" since 2026-11-15T10:00:04.000Z',
		]);
		expect(output.closed).toBe(true);
		const json = await run(["status", "fix", "--progress", "--json"], progressResult);
		expect(json.requests).toEqual([{ verb: "work.progress", params: { name: "fix", operatorToken } }]);
		expect(json.lines).toEqual([JSON.stringify(progressResult)]);
	});

	test("human progress marks an unconfirmed tool call unknown instead of running", async () => {
		const unconfirmed: WorkProgressResult = {
			...progressResult,
			toolInFlight: {
				name: "bash",
				intent: "Running tests",
				at: "2026-11-15T10:00:04.000Z",
				status: "unknown",
			},
		};
		const output = await run(["status", "fix", "--progress"], unconfirmed);
		expect(output.lines.at(-1)).toBe(
			'now running: unknown (unproven) bash "Running tests" since 2026-11-15T10:00:04.000Z',
		);
	});

	test("human progress escapes transcript terminal controls while JSON retains encoded data", async () => {
		const malicious = {
			...progressResult,
			toolInFlight: null,
			toolCalls: [{ name: "bad\x1b[2J", intent: "intent\x9b31m", at: null, status: "unknown" as const }],
			assistantTexts: [
				{ at: null, text: "start\x1b]0;spoof\x07\u202eend\u0080\u009f\u200d\u{e0001}\u{10000}", truncated: false },
			],
		};
		const output = await run(["status", "fix", "--progress"], malicious);
		const rendered = output.lines.join("\n");
		for (const code of [0x1b, 0x07, 0x9b, 0x202e]) expect(rendered).not.toContain(String.fromCodePoint(code));
		expect(rendered).toContain("bad\\u{1b}[2J");
		expect(rendered).toContain("start\\u{1b}]0;spoof\\u{7}\\u{202e}end");
		expect(rendered).toContain("now running: unknown (skipped transcript rows)");
		const json = await run(["status", "fix", "--progress", "--json"], malicious);
		const encoded = json.lines[0] ?? "";
		expect(encoded).not.toMatch(/[\p{Cc}\p{Cf}]/u);
		for (const escaped of [
			"\\u001b",
			"\\u0007",
			"\\u009b",
			"\\u202e",
			"\\u0080",
			"\\u009f",
			"\\u200d",
			"\\udb40\\udc01",
		])
			expect(encoded).toContain(escaped);
		expect(encoded).toContain("\u{10000}");
		expect(JSON.parse(encoded)).toEqual(malicious);
	});

	test("work status --progress names an unreadable transcript instead of inventing progress", async () => {
		const output = await run(["status", "fix", "--progress"], {
			...progressResult,
			transcript: { status: "unavailable", reason: "not_found" },
			turnStartedAt: null,
			toolInFlight: null,
			assistantTexts: [],
			toolCalls: [],
		});
		expect(output.lines.slice(1)).toEqual([
			"transcript: unavailable (not_found)",
			"turn started: -",
			"now running: unknown (transcript unavailable)",
		]);
	});

	test("human progress reports unknown when transcript evidence is incomplete or skipped", async () => {
		const incomplete = await run(["status", "fix", "--progress"], {
			...progressResult,
			transcript: { status: "ok", bytes: 9000, scannedBytes: 4000, complete: false, skippedRows: 0 },
			toolInFlight: null,
			toolCalls: [],
		});
		expect(incomplete.lines.at(-1)).toBe("now running: unknown (transcript scan incomplete)");
		const skipped = await run(["status", "fix", "--progress"], {
			...progressResult,
			transcript: { status: "ok", bytes: 9000, scannedBytes: 4000, complete: true, skippedRows: 2 },
			toolInFlight: null,
			toolCalls: [],
		});
		expect(skipped.lines.at(-1)).toBe("now running: unknown (skipped transcript rows)");
	});

	for (const args of [
		["status", "fix", "--limit", "3"],
		["status", "fix", "--progress", "--limit", "0"],
		["status", "fix", "--progress", "--limit", "21"],
		["status", "fix", "--progress", "--progress"],
		["status", "fix", "--progress", "extra"],
		["steer", "fix", "--progress"],
	])
		test(`work ${args.join(" ")} is a usage error before connecting`, async () => {
			const output = await run(args, progressResult);
			expect(output.connections).toBe(0);
			expect(output.requests).toEqual([]);
			expect(output.errors.join(" ")).toContain("status <name> [--github-auth | --progress [--limit N] [--json]]");
		});

	test("work dispose passes explicit decision identity and dry-run without retire", async () => {
		const output = await run(
			[
				"dispose",
				"fix",
				"--op-ref",
				"op-exact",
				"--reason",
				"superseded",
				"--evidence",
				"review",
				"--key",
				"decision-1",
				"--dry-run",
			],
			{ eligible: true, dryRun: true },
		);
		expect(output.requests).toEqual([
			{
				verb: "work.dispose",
				params: {
					name: "fix",
					opRef: "op-exact",
					reason: "superseded",
					evidence: "review",
					key: "decision-1",
					dryRun: true,
				},
			},
		]);
		expect(output.closed).toBe(true);
	});

	test("work dispose accepts --accept-unproven-exit for local operator disposition", async () => {
		const output = await run(
			[
				"dispose",
				"fix",
				"--op-ref",
				"op-exact",
				"--reason",
				"session gone",
				"--evidence",
				"review:1022",
				"--key",
				"decision-1",
				"--dry-run",
				"--accept-unproven-exit",
			],
			{ eligible: true, dryRun: true },
		);
		expect(output.requests).toEqual([
			{
				verb: "work.dispose",
				params: {
					name: "fix",
					opRef: "op-exact",
					reason: "session gone",
					evidence: "review:1022",
					key: "decision-1",
					dryRun: true,
					acceptUnprovenExit: true,
				},
			},
		]);
		expect(output.closed).toBe(true);
	});

	test("work dispose missing reason never connects", async () => {
		const output = await run(
			["dispose", "fix", "--op-ref", "op-exact", "--evidence", "review", "--key", "decision-1"],
			{},
		);
		expect(output.requests).toEqual([]);
		expect(output.errors.join(" ")).toContain("--reason");
	});

	test("work quarantine lift supplies the operator credential without a caller session", async () => {
		const result = {
			jobId: "job-1",
			eligible: true,
			dryRun: true,
			lift: {
				liftId: 0,
				subjectId: "job-1",
				quarantineCutoverId: "cutover-1",
				cutoverSeq: 1,
				actor: "local-operator",
				reason: "historical lane settled",
				evidence: "review:1022",
				key: "lift-1",
				at: "now",
			},
		};
		const operatorToken = "12".repeat(32);
		const previousOperatorToken = process.env.GAJAEWAY_PROGRESS_TOKEN;
		process.env.GAJAEWAY_PROGRESS_TOKEN = operatorToken;
		const output = await run(
			[
				"quarantine",
				"lift",
				"fix",
				"--reason",
				"historical lane settled",
				"--evidence",
				"review:1022",
				"--key",
				"lift-1",
				"--dry-run",
			],
			result,
			"session-1",
		).finally(() => {
			if (previousOperatorToken === undefined) delete process.env.GAJAEWAY_PROGRESS_TOKEN;
			else process.env.GAJAEWAY_PROGRESS_TOKEN = previousOperatorToken;
		});
		expect(output.requests).toEqual([
			{
				verb: "work.quarantine.lift",
				params: {
					name: "fix",
					reason: "historical lane settled",
					evidence: "review:1022",
					key: "lift-1",
					dryRun: true,
					operatorToken,
				},
			},
		]);
		expect(output.lines).toEqual([JSON.stringify(result, null, 2)]);
		expect(output.closed).toBe(true);
	});

	test("work quarantine lift missing evidence never connects", async () => {
		const output = await run(["quarantine", "lift", "fix", "--reason", "reviewed", "--key", "lift-1"], {});
		expect(output.requests).toEqual([]);
		expect(output.errors.join(" ")).toContain("--evidence");
	});

	test("work quarantine lift accepts --accept-unproven-exit", async () => {
		const result = {
			jobId: "job-1",
			eligible: true,
			dryRun: false,
			lift: {
				liftId: 1,
				subjectId: "job-1",
				quarantineCutoverId: "cutover-1",
				cutoverSeq: 1,
				actor: "local-operator",
				reason: "historical cutover lane settled",
				evidence: "review:1022",
				key: "lift-2",
				at: "now",
				executionEndUnproven: true,
			},
		};
		const operatorToken = "34".repeat(32);
		const previousOperatorToken = process.env.GAJAEWAY_PROGRESS_TOKEN;
		process.env.GAJAEWAY_PROGRESS_TOKEN = operatorToken;
		const output = await run(
			[
				"quarantine",
				"lift",
				"fix",
				"--reason",
				"historical cutover lane settled",
				"--evidence",
				"review:1022",
				"--key",
				"lift-2",
				"--accept-unproven-exit",
			],
			result,
			"session-1",
		).finally(() => {
			if (previousOperatorToken === undefined) delete process.env.GAJAEWAY_PROGRESS_TOKEN;
			else process.env.GAJAEWAY_PROGRESS_TOKEN = previousOperatorToken;
		});
		expect(output.requests).toEqual([
			{
				verb: "work.quarantine.lift",
				params: {
					name: "fix",
					reason: "historical cutover lane settled",
					evidence: "review:1022",
					key: "lift-2",
					dryRun: false,
					acceptUnprovenExit: true,
					operatorToken,
				},
			},
		]);
		expect(output.lines).toEqual([JSON.stringify(result, null, 2)]);
		expect(output.closed).toBe(true);
	});
	test("work steer refusal is not acceptance", async () => {
		const output = await run(["steer", "fix", "focus"], { steered: false, reason: "steer_refused:sdk_refused" });
		expect(output.lines).toEqual(["not steered: steer_refused:sdk_refused"]);
		expect(output.exitCode).toBe(1);
	});

	for (const command of ["run", "start", "status", "steer"]) {
		test(`work ${command} reports gateway errors and closes without retry`, async () => {
			const output = await run(
				[command, "fix", ...(command === "status" ? [] : ["task"])],
				new Error("work status unavailable"),
			);
			expect(output.lines).toEqual([]);
			expect(output.errors).toEqual(["work status unavailable"]);
			expect(output.requests).toHaveLength(1);
			expect(output.exitCode).toBe(1);
			expect(output.closed).toBe(true);
		});
	}

	test("unknown work status warns that a disconnected start may still be admitted", async () => {
		const output = await run(
			["status", "fix"],
			new ProtocolError("invalid_params", "unknown work lane", { reasonCode: "unknown_work_lane", name: "fix" }),
		);
		expect(output.errors).toEqual([
			"unknown work lane; a previous start or run may still be admitted after a timeout or disconnect. Do not blindly retry, even with the same name; continue observing and reconcile the original request.",
		]);
		expect(output.requests).toHaveLength(1);
		expect(output.exitCode).toBe(1);
		expect(output.closed).toBe(true);
	});

	test("unrelated work status errors are not rewritten as unknown admission", async () => {
		const output = await run(
			["status", "fix"],
			new ProtocolError("invalid_params", "other failure", { reasonCode: "other" }),
		);
		expect(output.errors).toEqual(["other failure"]);
	});

	for (const closed of [true, false]) {
		test(`work retire prints a successful retirement with closed=${closed}`, async () => {
			const output = await run(["retire", "fix"], {
				retired: true,
				sessionKey: "work/task/fix",
				sessionId: "session-1",
				closed,
			});
			expect(output.requests).toEqual([{ verb: "work.retire", params: { name: "fix" } }]);
			expect(output.lines).toEqual([`retired: work/task/fix session=session-1 closed=${closed}`]);
			expect(output.exitCode ?? 0).toBe(0);
			expect(output.closed).toBe(true);
		});
	}

	for (const reason of ["no bound lane for that name", "active attempt"]) {
		test(`work retire exits 1 on refusal: ${reason}`, async () => {
			const output = await run(["retire", "fix"], { retired: false, sessionKey: "work/task/fix", reason });
			expect(output.requests).toEqual([{ verb: "work.retire", params: { name: "fix" } }]);
			expect(output.lines).toEqual([`not retired: ${reason}`]);
			expect(output.closed).toBe(true);
			expect(output.exitCode).toBe(1);
		});
	}

	test("work retire requires the preservation capability before sending requests", async () => {
		for (const args of [
			["retire", "fix"],
			["retire", "fix", "--force"],
			["retire", "--all-dead"],
		]) {
			const output = await run(args, { retired: true }, undefined, []);
			expect(output.requests).toEqual([]);
			expect(output.errors.join(" ")).toContain("work.retire.preserve");
			expect(output.exitCode).toBe(1);
			expect(output.closed).toBe(true);
		}
	});

	test("work retire requests the preservation capability at negotiation", async () => {
		const output = await run(["retire", "fix"], {
			retired: true,
			sessionKey: "work/task/fix",
			sessionId: "session-1",
			closed: true,
		});
		expect(output.connectOptions).toMatchObject({ requiredCapabilities: ["work.retire.preserve"] });
		expect(output.requests).toEqual([{ verb: "work.retire", params: { name: "fix" } }]);
	});

	test("work retire escapes control characters in worktree_kept and refusal lines", async () => {
		const kept = await run(["retire", "fix"], {
			retired: true,
			sessionKey: "work/task/fix",
			sessionId: "session-1",
			closed: true,
			worktreeKept: "ignored files present: \u001b[31mspoof\u001b[0m",
		});
		expect(kept.lines).toEqual([
			"retired: work/task/fix session=session-1 closed=true worktree_kept=ignored files present: \\u001b[31mspoof\\u001b[0m",
		]);
		const refused = await run(["retire", "fix"], {
			retired: false,
			sessionKey: "work/task/fix",
			reason: "retire keeps worktree: \u001b[2Jspoof",
		});
		expect(refused.lines).toEqual(["not retired: retire keeps worktree: \\u001b[2Jspoof"]);
	});

	test("work jobs renders bound and unbound lanes", async () => {
		const output = await run(["jobs"], {
			jobs: [
				{
					lane_key: "fix",
					state: "running",
					session_id: "session-1",
					last_activity_at: "2026-09-07T00:00:00Z",
					worktree_path: "/repo/fix",
					reports: { pending: 2, claimed: 1, held: 3, undeliverable: 4 },
				},
				{
					lane_key: "done",
					state: "done",
					session_id: "",
					last_activity_at: null,
					worktree_path: "/repo/done",
					reports: { pending: 0, claimed: 0, held: 0, undeliverable: 0 },
				},
			],
		});
		expect(output.requests).toEqual([{ verb: "work.jobs", params: undefined }]);
		expect(output.lines).toEqual([
			"fix running session=session-1 accepted=- op=- last=2026-09-07T00:00:00Z head=- /repo/fix reports=p:2 c:1 h:3 u:4",
			"done done session=- accepted=- op=- last=- head=- /repo/done",
		]);
		expect(output.closed).toBe(true);
	});

	test("work jobs shows the job first, its current attempt, and the lane's last commit (issue #67)", async () => {
		const output = await run(["jobs"], {
			jobs: [
				{
					lane_key: "work-fix",
					state: "attempt_ended",
					session_id: "session-1",
					last_activity_at: "2026-09-07T00:10:00Z",
					worktree_path: "/repo/fix",
					accepted_at: "2026-09-07T00:00:00.000Z",
					attempt: { op_ref: "op-2", started_at: "2026-09-07T00:05:00.000Z", ended_at: "2026-09-07T00:10:00.000Z" },
					last_commit: {
						sha: "0123456789abcdef0123456789abcdef01234567",
						subject: "fix: land it",
						committed_at: "2026-09-07T00:09:20.000Z",
					},
				},
			],
		});
		expect(output.lines).toEqual([
			'fix attempt_ended session=session-1 accepted=2026-09-07T00:00:00.000Z op=op-2 last=2026-09-07T00:10:00Z head=0123456@2026-09-07T00:09:20.000Z "fix: land it" /repo/fix',
		]);
		expect(output.closed).toBe(true);
	});

	test("work jobs distinguishes quarantined history from current running lanes", async () => {
		const output = await run(["jobs"], {
			jobs: [
				{
					lane_key: "work-current",
					state: "running",
					session_id: "global-session",
					last_activity_at: "2026-09-09T00:00:00Z",
					worktree_path: "/repo/current",
				},
				{
					lane_key: "work-legacy",
					state: "running",
					session_id: "private-session",
					last_activity_at: "2026-09-07T00:00:00Z",
					worktree_path: "/repo/legacy",
					quarantined: true,
					reason: "broker_authority_quarantined",
				},
			],
		});
		expect(output.requests).toEqual([{ verb: "work.jobs", params: undefined }]);
		expect(output.lines).toEqual([
			"current running session=global-session accepted=- op=- last=2026-09-09T00:00:00Z head=- /repo/current",
			"legacy HELD: quarantined reason=broker_authority_quarantined historical_state=running session=private-session accepted=- op=- last=2026-09-07T00:00:00Z head=- /repo/legacy",
		]);
		expect(output.errors).toEqual([]);
		expect(output.closed).toBe(true);
	});
	test("work jobs pages with --limit/--offset and reports where the page sits", async () => {
		const job = {
			lane_key: "work-a",
			state: "attempt_ended",
			session_id: "",
			last_activity_at: null,
			worktree_path: "/repo/a",
		};
		const middle = await run(["jobs", "--limit", "1", "--offset", "1"], { total: 3, offset: 1, jobs: [job] });
		expect(middle.requests).toEqual([{ verb: "work.jobs", params: { limit: 1, offset: 1 } }]);
		expect(middle.lines).toEqual(["a attempt_ended session=- accepted=- op=- last=- head=- /repo/a"]);
		expect(middle.errors).toEqual(["jobs 2-2 of 3 (next: --offset 2)"]);
		const last = await run(["jobs", "--offset", "2"], { total: 3, offset: 2, jobs: [job] });
		expect(last.errors).toEqual(["jobs 3-3 of 3"]);
		const whole = await run(["jobs"], { total: 1, offset: 0, jobs: [job] });
		expect(whole.errors).toEqual([]);
		const beyond = await run(["jobs", "--offset", "9"], { total: 3, offset: 9, jobs: [] });
		expect(beyond.errors).toEqual(["jobs: none at offset 9 of 3"]);
	});
	test("work jobs rejects malformed paging flags before connecting", async () => {
		for (const args of [
			["--limit"],
			["--limit", "-1"],
			["--offset", "x"],
			["--limit", "1", "--limit", "2"],
			["--all"],
			["--limit", "0"],
			["--limit", "501"],
		]) {
			const output = await run(["jobs", ...args], {});
			expect(output.connections).toBe(0);
			expect(output.requests).toEqual([]);
		}
	});
	test("--notify is a usage error on start and run", async () => {
		for (const command of ["start", "run"] as const) {
			const output = await run([command, "fix", "--notify", "discord/channel/c", "task"], {});
			expect(output.connections).toBe(0);
			expect(output.requests).toEqual([]);
			expect(output.errors[0]).toContain("usage: gajaeway work");
		}
	});

	for (const args of [
		["start", "fix", "--model", "model", "--preset", "preset", "task"],
		["start", "fix", "--preset", "preset", "--model", "model", "task"],
		["start", "fix", "--model"],
		["start", "fix", "--preset", "--resume", "task"],
		["start", "fix", "--cwd", "relative", "task"],
		["run", "fix", "--cwd", "relative", "task"],
		["start", "bad/name", "task"],
		["start", "fix", "   "],
		["status"],
		["status", "fix", "extra"],
		["steer", "fix"],
		["steer", "fix", "--resume", "task"],
		["run", "fix", "--model", "model", "--preset", "preset", "task"],
		["run", "fix", "--preset", "preset", "--model", "model", "task"],
		["run", "fix", "task", "--model"],
		["run", "fix", "task", "--preset"],
		["run", "fix", "task", "--preset", "--resume"],
		["retire"],
		["retire", "fix", "extra"],
		["jobs", "extra"],
	]) {
		test(`invalid work arguments fail before connecting: ${args.join(" ")}`, async () => {
			const output = await run(args, {});
			expect(output.connections).toBe(0);
			expect(output.requests).toEqual([]);
			expect(output.errors[0]).toContain("usage: gajaeway work");
		});
	}
});

describe("memory async operations (#473)", () => {
	test("memory.autolink returns opRef and CLI polls for pending→completed result", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-cli-memory-autolink-"));
		const path = join(home, "test.sock");
		const output: string[] = [];
		const originalLog = console.log;
		console.log = (line: unknown) => output.push(String(line));

		const opRef = "gw-ml-test-op-123";
		let pollCount = 0;

		const listener = Bun.listen<{ buffer: string }>({
			unix: path,
			socket: {
				open(socket) {
					socket.data = { buffer: "" };
				},
				data(socket, data) {
					socket.data.buffer += Buffer.from(data).toString("utf8");
					let newline = socket.data.buffer.indexOf("\n");
					while (newline >= 0) {
						const line = socket.data.buffer.slice(0, newline);
						socket.data.buffer = socket.data.buffer.slice(newline + 1);
						const frame = JSON.parse(line) as { type: string; id?: string; verb?: string; params?: unknown };
						if (frame.type === "hello") {
							socket.write(
								`${JSON.stringify({ v: "0.1", type: "negotiated", payload: { profileVersion: "v0.1" } })}\n`,
							);
						} else if (frame.type === "request") {
							if (frame.verb === "memory.autolink") {
								socket.write(`${JSON.stringify({ v: "0.1", type: "response", id: frame.id, result: { opRef } })}\n`);
							} else if (frame.verb === "memory.status") {
								pollCount++;
								const isComplete = pollCount > 2;
								socket.write(
									`${JSON.stringify({
										v: "0.1",
										type: "response",
										id: frame.id,
										result: isComplete
											? {
													status: "completed",
													elapsedMs: 2_500,
													result: {
														filesChanged: 5,
														linksAdded: 10,
														aliases: 3,
														commitSha: "a".repeat(40),
														elapsedMs: 2_500,
													},
												}
											: { status: "pending", elapsedMs: 1_000 },
									})}\n`,
								);
							}
						}
						newline = socket.data.buffer.indexOf("\n");
					}
				},
			},
		});

		try {
			await main(["--socket", path, "memory", "autolink"]);
			expect(output).toContainEqual(
				JSON.stringify({
					filesChanged: 5,
					linksAdded: 10,
					aliases: 3,
					commitSha: "a".repeat(40),
					elapsedMs: 2_500,
				}),
			);
			expect(pollCount).toBeGreaterThan(2);
		} finally {
			console.log = originalLog;
			listener.stop(true);
			await rm(home, { recursive: true, force: true });
		}
	});

	test("memory.audit with failed status exits 1 with diagnostic", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-cli-memory-audit-fail-"));
		const path = join(home, "test.sock");
		const output: string[] = [];
		const errors: string[] = [];
		const originalLog = console.log;
		const originalErr = console.error;
		console.log = (line: unknown) => output.push(String(line));
		console.error = (line: unknown) => errors.push(String(line));
		const previousExit = process.exitCode;

		const opRef = "gw-ma-test-op-fail";

		const listener = Bun.listen<{ buffer: string }>({
			unix: path,
			socket: {
				open(socket) {
					socket.data = { buffer: "" };
				},
				data(socket, data) {
					socket.data.buffer += Buffer.from(data).toString("utf8");
					let newline = socket.data.buffer.indexOf("\n");
					while (newline >= 0) {
						const line = socket.data.buffer.slice(0, newline);
						socket.data.buffer = socket.data.buffer.slice(newline + 1);
						const frame = JSON.parse(line) as { type: string; id?: string; verb?: string };
						if (frame.type === "hello") {
							socket.write(
								`${JSON.stringify({ v: "0.1", type: "negotiated", payload: { profileVersion: "v0.1" } })}\n`,
							);
						} else if (frame.type === "request") {
							if (frame.verb === "memory.audit") {
								socket.write(`${JSON.stringify({ v: "0.1", type: "response", id: frame.id, result: { opRef } })}\n`);
							} else if (frame.verb === "memory.status") {
								socket.write(
									`${JSON.stringify({
										v: "0.1",
										type: "response",
										id: frame.id,
										result: { status: "failed", elapsedMs: 125, error: "memory corruption detected" },
									})}\n`,
								);
							}
						}
						newline = socket.data.buffer.indexOf("\n");
					}
				},
			},
		});

		try {
			await main(["--socket", path, "memory", "audit"]);
			expect(errors.join("\n")).toContain("audit failed");
			expect(errors.join("\n")).toContain("125ms");
			expect(errors.join("\n")).toContain("memory corruption detected");
			expect(process.exitCode).toBe(1);
		} finally {
			console.log = originalLog;
			console.error = originalErr;
			process.exitCode = previousExit ?? 0;
			listener.stop(true);
			await rm(home, { recursive: true, force: true });
		}
	});

	test("memory operation polling returns still-running when its wait expires", async () => {
		const errors: string[] = [];
		const originalErr = console.error;
		console.error = (line: unknown) => errors.push(String(line));
		let clockMs = 50_000;
		const sleeps: number[] = [];
		let polls = 0;
		const client: Pick<GajaewayClient, "request"> = {
			request: async <T>() => {
				polls++;
				return { status: "pending", elapsedMs: polls * 1_500 } as T;
			},
		};
		try {
			const result = await pollMemoryOp(client, "gw-ml-still-running", 3_000, 1_000, {
				now: () => clockMs,
				sleep: async (ms) => {
					sleeps.push(ms);
					clockMs += ms;
				},
			});
			expect(result).toEqual({ status: "still_running", elapsedMs: 4_500 });
			expect(polls).toBe(3);
			expect(sleeps).toEqual([1_000, 1_000, 1_000]);
			const stderr = errors.join("\n");
			expect(stderr).toContain("5s operation elapsed; CLI wait ended after 3s");
			expect(stderr).toContain("gajaeway memory status gw-ml-still-running");
		} finally {
			console.error = originalErr;
		}
	});

	test("memory operation polling stops exactly at its wait deadline", async () => {
		const errors: string[] = [];
		const originalErr = console.error;
		console.error = (line: unknown) => errors.push(String(line));
		try {
			// One tick before the deadline still polls, so a result that lands there is returned.
			let beforeMs = 0;
			let beforePolls = 0;
			const completesLate: Pick<GajaewayClient, "request"> = {
				request: async <T>() => {
					beforePolls++;
					return (
						beforeMs === 19
							? { status: "completed", elapsedMs: 19, result: { ok: true } }
							: { status: "pending", elapsedMs: beforeMs }
					) as T;
				},
			};
			const completed = await pollMemoryOp(completesLate, "gw-ml-before-deadline", 20, 19, {
				now: () => beforeMs,
				sleep: async (ms) => {
					beforeMs += ms;
				},
			});
			expect(completed).toEqual({ status: "completed", elapsedMs: 19, result: { ok: true } });
			expect(beforePolls).toBe(2);
			expect(errors).toEqual([]);

			// Reaching the deadline exactly does not poll again, even if the next poll would complete.
			let atMs = 0;
			let atPolls = 0;
			const atSleeps: number[] = [];
			const completesAtDeadline: Pick<GajaewayClient, "request"> = {
				request: async <T>() => {
					atPolls++;
					return (
						atMs >= 20
							? { status: "completed", elapsedMs: atMs, result: { ok: true } }
							: { status: "pending", elapsedMs: 15 }
					) as T;
				},
			};
			// The first wait lands exactly on the deadline; the operation reported only 15ms so far.
			const stillRunning = await pollMemoryOp(completesAtDeadline, "gw-ml-at-deadline", 20, 10, {
				now: () => atMs,
				sleep: async (ms) => {
					atSleeps.push(ms);
					atMs = 20;
				},
			});
			expect(stillRunning).toEqual({ status: "still_running", elapsedMs: 15 });
			expect(atPolls).toBe(1);
			expect(atSleeps).toEqual([10]);
			expect(errors.join("\n")).toContain("gajaeway memory status gw-ml-at-deadline");
		} finally {
			console.error = originalErr;
		}
	});

	test("memory status subcommand checks operation status", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-cli-memory-status-"));
		const path = join(home, "test.sock");
		const output: string[] = [];
		const originalLog = console.log;
		console.log = (line: unknown) => output.push(String(line));

		const opRef = "gw-ml-check-status";

		const listener = Bun.listen<{ buffer: string }>({
			unix: path,
			socket: {
				open(socket) {
					socket.data = { buffer: "" };
				},
				data(socket, data) {
					socket.data.buffer += Buffer.from(data).toString("utf8");
					let newline = socket.data.buffer.indexOf("\n");
					while (newline >= 0) {
						const line = socket.data.buffer.slice(0, newline);
						socket.data.buffer = socket.data.buffer.slice(newline + 1);
						const frame = JSON.parse(line) as { type: string; id?: string; verb?: string };
						if (frame.type === "hello") {
							socket.write(
								`${JSON.stringify({ v: "0.1", type: "negotiated", payload: { profileVersion: "v0.1" } })}\n`,
							);
						} else if (frame.type === "request" && frame.verb === "memory.status") {
							socket.write(
								`${JSON.stringify({
									v: "0.1",
									type: "response",
									id: frame.id,
									result: {
										status: "completed",
										elapsedMs: 100,
										result: {
											filesChanged: 3,
											linksAdded: 7,
											aliases: 2,
											commitSha: "b".repeat(40),
											elapsedMs: 100,
										},
									},
								})}\n`,
							);
						}
						newline = socket.data.buffer.indexOf("\n");
					}
				},
			},
		});

		try {
			await main(["--socket", path, "memory", "status", opRef]);
			const statusOutput = output.find((line) => line.includes("status"));
			expect(statusOutput).toBeDefined();
			expect(statusOutput).toContain("completed");
		} finally {
			console.log = originalLog;
			listener.stop(true);
			await rm(home, { recursive: true, force: true });
		}
	});
});

describe("spawn dispatch", () => {
	test("main dispatches spawn with isolated home, writes persona files, and reports valid monitor specs", async () => {
		const root = await mkdtemp(join(tmpdir(), "gajaeway-cli-spawn-repo-"));
		const home = await mkdtemp(join(tmpdir(), "gajaeway-cli-spawn-home-"));
		const userHome = await mkdtemp(join(tmpdir(), "gajaeway-cli-spawn-user-"));
		const previousHome = process.env.GAJAEWAY_HOME;
		const previousUserHome = process.env.HOME;
		try {
			process.env.GAJAEWAY_HOME = home;
			process.env.HOME = userHome;
			const repo = join(root, "demo-repo");
			await mkdir(join(repo, ".git"), { recursive: true });
			await writeFile(join(repo, "package.json"), "{}");
			const runCommand = async (argv: readonly string[]) => {
				const joined = argv.join(" ");
				if (joined.includes("config --global --get user.name")) return { exitCode: 0, stdout: "CLI Tester\n" };
				if (joined.includes("config --global --get user.email")) return { exitCode: 0, stdout: "cli@example.com\n" };
				if (joined.includes("remote get-url")) return { exitCode: 0, stdout: "git@github.com:owner/demo-repo.git\n" };
				if (joined.includes("branch --show-current")) return { exitCode: 0, stdout: "main\n" };
				if (joined.includes("log ")) return { exitCode: 0, stdout: "1798500000\n" };
				return { exitCode: 1, stdout: "" };
			};
			const logs: string[] = [];
			await main(["spawn", "--scan-dir", repo, "--name", "TestEmployee", "--lang", "en", "--json"], {
				spawn: { log: (line) => logs.push(line), runCommand, cwd: root, env: process.env },
			});
			expect(logs).toHaveLength(1);
			const result = JSON.parse(logs[0] ?? "{}") as {
				written: string[];
				profile: {
					ownerName: string;
					repos: Array<{ name: string }>;
					suggestedMonitors: Array<{ spec: { trigger: { kind: string } } }>;
				};
			};
			expect(result.written).toHaveLength(4);
			expect(result.profile.ownerName).toBe("CLI Tester");
			expect(result.profile.repos.map((repoInfo) => repoInfo.name)).toEqual(["demo-repo"]);
			expect(result.profile.suggestedMonitors[0]?.spec.trigger.kind).toBe("cron");
			const userMd = await readFile(join(home, "workspace/USER.md"), "utf8");
			expect(userMd).toContain("CLI Tester");
			expect(userMd).toContain("demo-repo");
		} finally {
			if (previousHome === undefined) delete process.env.GAJAEWAY_HOME;
			else process.env.GAJAEWAY_HOME = previousHome;
			if (previousUserHome === undefined) delete process.env.HOME;
			else process.env.HOME = previousUserHome;
			await rm(root, { recursive: true, force: true });
			await rm(home, { recursive: true, force: true });
			await rm(userHome, { recursive: true, force: true });
		}
	});
});
