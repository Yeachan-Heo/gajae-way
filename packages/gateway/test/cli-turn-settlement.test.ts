import { afterEach, describe, expect, test } from "bun:test";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type GatewayConfig, runtimePoolSize } from "../src/config";
import { AgyClient } from "../src/orchestrator/agy-client";
import { AgySessionPort } from "../src/orchestrator/agy-session-port";
import { claudeRuntimeAdapter, claudeTurnAdapter } from "../src/orchestrator/claude-engine";
import { CliClient } from "../src/orchestrator/cli-client";
import { type CliProcessControl, CliSessionPort, endedWithoutResult } from "../src/orchestrator/cli-session-port";
import type { CliTurnAdapter } from "../src/orchestrator/cli-turn-adapter";
import { codexRuntimeAdapter, codexTurnAdapter, readCodexContextUsage } from "../src/orchestrator/codex-engine";
import { SessionTerminalError } from "../src/orchestrator/session-port";
import { TURN_MARK_ENV, turnMark } from "../src/orchestrator/turn-descendants";
import { Store } from "../src/store";

const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

/** A port whose CLI is a real shell script, so pipes and exits behave as they do in production. */
async function scriptedPort(script: string, adapter: CliTurnAdapter = claudeTurnAdapter({})) {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-cli-settle-"));
	cleanups.push(() => rm(home, { recursive: true, force: true }));
	const workspace = join(home, "workspace");
	const stateDir = join(home, "state");
	await mkdir(workspace);
	await mkdir(stateDir);
	const executable = join(home, "fake-cli");
	await writeFile(executable, `#!/bin/sh\ncat > /dev/null\n${script}\n`);
	await chmod(executable, 0o755);
	const client = new CliClient(
		{ executable, stateDir, gatewayHome: home, cwd: workspace },
		adapter.engine === "claude" ? claudeRuntimeAdapter : codexRuntimeAdapter,
	);
	const authority = { canonicalAgentDir: client.agentDir, identity: `${adapter.engine}:${client.agentDir}` };
	const store = await Store.open(join(home, "gateway.db"), { authority });
	cleanups.push(async () => {
		await client.stop();
		store.close();
	});
	const open = (processControl?: CliProcessControl) =>
		new CliSessionPort({
			gatewayHome: home,
			workspace,
			database: store,
			client,
			adapter,
			authority,
			...(processControl ? { processControl } : {}),
		});
	const port = open();
	const recoveredPort = () =>
		open({ inspect: async () => ({ outcome: "gone" }), openOwnershipHandle: () => undefined });
	const bind = async (originKey: string) => {
		const { sessionId } = await port.bind({ originKey, epoch: 1, repo: workspace });
		return { sessionId, repo: workspace };
	};
	return { port, client, store, workspace, open, recoveredPort, bind };
}

const emit = (record: object) => `printf '%s\\n' '${JSON.stringify(record)}'`;
const claudeText = (text: string) =>
	emit({ type: "assistant", session_id: "s-1", message: { role: "assistant", content: [{ type: "text", text }] } });
const claudeResult = (result: string, extra: object = {}) =>
	emit({
		type: "result",
		subtype: "success",
		is_error: false,
		session_id: "s-1",
		stop_reason: "end_turn",
		result,
		...extra,
	});

function processAlive(pid: number): boolean {
	try {
		process.kill(pid, 0);
		return true;
	} catch (error) {
		return (error as NodeJS.ErrnoException).code !== "ESRCH";
	}
}

async function waitForPidFile(path: string): Promise<number> {
	const deadline = Date.now() + 5_000;
	while (Date.now() < deadline) {
		try {
			const pid = Number.parseInt((await Bun.file(path).text()).trim(), 10);
			if (Number.isSafeInteger(pid) && pid > 1) return pid;
		} catch {
			/* not written yet */
		}
		await Bun.sleep(10);
	}
	throw new Error(`pid file ${path} was not written`);
}

/** Starts a process in its own session, as a server would be; `orphan` also detaches it from the CLI. */
const startServer = (orphan = false) =>
	[
		`perl -MPOSIX=setsid -e '${orphan ? "exit if fork; " : ""}setsid(); exec @ARGV' ${process.execPath} -e 'require("fs").writeFileSync("server.pid", String(process.pid)); setTimeout(() => {}, 30000)' </dev/null >/dev/null 2>&1 &`,
		"while [ ! -s server.pid ]; do sleep 0.02; done",
	].join("\n");

async function serverPid(workspace: string): Promise<number> {
	const pid = await waitForPidFile(join(workspace, "server.pid"));
	cleanups.push(async () => {
		if (processAlive(pid)) process.kill(pid, "SIGKILL");
	});
	expect(processAlive(pid)).toBe(true);
	return pid;
}

describe("per-turn settlement", () => {
	test("a server that a finished turn left running is not ended", async () => {
		const { port, bind, workspace } = await scriptedPort(`${startServer()}\n${claudeResult("hello")}`);
		const session = await bind("slack/dm/FINISHED-SERVER");
		const reply = await port.request({ ...session, text: "hi", opRef: "gw-server", pollMs: 5, maxWaitMs: 7_000 });
		expect(reply.assistant.text).toBe("hello");
		const server = await serverPid(workspace);
		await Bun.sleep(200);
		expect(processAlive(server)).toBe(true);
	}, 15_000);

	test("a surviving child that holds the output pipes does not keep a finished turn running", async () => {
		const { port, bind } = await scriptedPort(`${claudeResult("hello")}\nsleep 8 &\nexit 0`);
		const session = await bind("slack/dm/HELD");
		const startedAt = Date.now();
		const reply = await port.request({ ...session, text: "hi", opRef: "gw-held", pollMs: 5, maxWaitMs: 7_000 });
		expect(reply.assistant.text).toBe("hello");
		expect(Date.now() - startedAt).toBeLessThan(6_000);
		expect(await port.turnRunning(session)).toBe(false);
	}, 15_000);

	test("a process that never exits after its result is ended and the reply kept", async () => {
		const adapter = { ...claudeTurnAdapter({}), resultGraceMs: 100 };
		const { port, bind } = await scriptedPort(`${claudeResult("hello")}\nexec sleep 30`, adapter);
		const session = await bind("slack/dm/HUNG");
		const reply = await port.request({ ...session, text: "hi", opRef: "gw-hung", pollMs: 5, maxWaitMs: 8_000 });
		expect(reply.assistant.text).toBe("hello");
		expect(await port.turnRunning(session)).toBe(false);
	}, 15_000);

	test("a background follow-up is delivered in the same turn and becomes its result", async () => {
		const { port, bind } = await scriptedPort(
			[
				claudeText("STARTED"),
				claudeResult("STARTED"),
				"sleep 0.3",
				claudeText("FINISHED"),
				claudeResult("FINISHED"),
			].join("\n"),
		);
		const session = await bind("slack/dm/BACKGROUND");
		const frames: string[] = [];
		const relay = await port.attachTail({
			...session,
			brokerGeneration: 1,
			onFrame: (frame) => {
				if (frame.assistantText) frames.push(frame.assistantText);
				else if (frame.idle) frames.push(frame.kind);
			},
		});
		const reply = await port.request({ ...session, text: "hi", opRef: "gw-bg", relay, pollMs: 5, maxWaitMs: 8_000 });
		expect(reply.assistant.text).toBe("FINISHED");
		expect(frames).toEqual(["STARTED", "FINISHED", "agent_end"]);
	}, 15_000);

	test("a gateway that stops before the process exits keeps the reported reply", async () => {
		const { port, store, recoveredPort, bind } = await scriptedPort(`${claudeResult("ANSWER")}\nexec sleep 30`);
		const session = await bind("slack/dm/STOPPED");
		await port.send({ ...session, text: "hi", opRef: "gw-stopped" });
		const key = `claude_op:${session.sessionId}:gw-stopped`;
		const deadline = Date.now() + 5_000;
		while (Date.now() < deadline && !store.core.metaGet(key)?.includes("ANSWER")) await Bun.sleep(10);
		// A second port over the same store sees what a restarted gateway would.
		const report = await recoveredPort().status({ ...session, opRef: "gw-stopped" });
		expect(report.status).toMatchObject({ status: "terminal_ok", receiptState: "present" });
		expect(await recoveredPort().fetchLastAssistant(session)).toMatchObject({ text: "ANSWER" });
	}, 15_000);

	test("a failed or empty background follow-up does not replace the reply", async () => {
		const { port, bind } = await scriptedPort(
			[claudeResult("ANSWER"), claudeResult(""), claudeResult("rate limited", { is_error: true })].join("\n"),
		);
		const session = await bind("slack/dm/FOLLOW-UP-FAILED");
		const reply = await port.request({ ...session, text: "hi", opRef: "gw-bg-fail", pollMs: 5, maxWaitMs: 8_000 });
		expect(reply.assistant.text).toBe("ANSWER");
	}, 15_000);
});

describe("stopTurn", () => {
	test("does not signal the turn when the stop cannot be stored", async () => {
		const { port, store, bind } = await scriptedPort(`sleep 1\n${claudeResult("ANSWER")}`);
		const session = await bind("slack/dm/STOP-UNSTORED");
		await port.send({ ...session, text: "hi", opRef: "gw-unstored" });
		const started = Date.now() + 5_000;
		const stored = `claude_op:${session.sessionId}:gw-unstored`;
		while (Date.now() < started && !store.core.metaGet(stored)?.includes('"pid"')) await Bun.sleep(10);
		const core = store.core as { metaSet(key: string, value: string): void };
		const metaSet = core.metaSet;
		core.metaSet = () => {
			throw new Error("database or disk is full");
		};
		try {
			await expect(port.stopTurn({ ...session, opRef: "gw-unstored" })).rejects.toThrow("disk is full");
		} finally {
			core.metaSet = metaSet;
		}
		const deadline = Date.now() + 8_000;
		const status = async () => (await port.status({ ...session, opRef: "gw-unstored" })).status.status;
		while (Date.now() < deadline && (await status()) !== "terminal_ok") await Bun.sleep(20);
		expect(await port.fetchLastAssistant(session)).toMatchObject({ text: "ANSWER" });
	}, 15_000);

	test("is stored before the signal, so a restart in between settles it as stopped", async () => {
		const { port, store, recoveredPort, bind } = await scriptedPort("exec sleep 30");
		const session = await bind("slack/dm/STOP-CRASH");
		await port.send({ ...session, text: "hi", opRef: "gw-crash" });
		const stored = `claude_op:${session.sessionId}:gw-crash`;
		let atSignal: string | undefined;
		const terminate = port.terminateHost.bind(port);
		port.terminateHost = async (input) => {
			atSignal = store.core.metaGet(stored);
			return await terminate(input);
		};
		expect(await port.stopTurn({ ...session, opRef: "gw-crash" })).toBe("stopped");
		store.core.metaSet(stored, atSignal ?? "");
		const report = await recoveredPort().status({ ...session, opRef: "gw-crash" });
		expect(report.status).toMatchObject({ status: "failed", error: { code: "turn_stopped" } });
	}, 15_000);

	test("ends work that outlives the answer and keeps the answer", async () => {
		const { port, store, bind } = await scriptedPort(`${claudeResult("ANSWER")}\nexec sleep 30`);
		const session = await bind("slack/dm/STOP-BACKGROUND");
		await port.send({ ...session, text: "hi", opRef: "gw-late" });
		const key = `claude_op:${session.sessionId}:gw-late`;
		const deadline = Date.now() + 5_000;
		while (Date.now() < deadline && !store.core.metaGet(key)?.includes("ANSWER")) await Bun.sleep(10);
		let atSignal = "";
		const terminate = port.terminateHost.bind(port);
		port.terminateHost = async (input) => {
			atSignal = store.core.metaGet(key) ?? "";
			return await terminate(input);
		};
		expect(await port.stopTurn({ ...session, opRef: "gw-late" })).toBe("stopped");
		// A gateway that dies at the signal still has the answer.
		expect(JSON.parse(atSignal)).toMatchObject({ status: "terminal_ok", replyText: "ANSWER", stopRequested: true });
		expect(await port.turnRunning(session)).toBe(false);
		expect(await port.fetchLastAssistant(session)).toMatchObject({ text: "ANSWER" });
	}, 15_000);

	for (const orphan of [false, true])
		test(`a server the turn started in its own session has ended when it is stopped, orphan: ${orphan}`, async () => {
			const { port, bind, workspace } = await scriptedPort(`${startServer(orphan)}\nexec sleep 30`);
			const session = await bind(`slack/dm/STOP-SERVER-${orphan}`);
			await port.send({ ...session, text: "hi", opRef: "gw-server" });
			const server = await serverPid(workspace);
			expect(await port.stopTurn({ ...session, opRef: "gw-server" })).toBe("stopped");
			expect(processAlive(server)).toBe(false);
			expect(await port.turnRunning(session)).toBe(false);
		}, 15_000);

	test("a stopped turn whose processes cannot be listed keeps the session fenced until they can", async () => {
		let listable = false;
		const { open, bind, client } = await scriptedPort("exec sleep 30");
		const port = open({
			inspect: async () => ({ outcome: "gone" }),
			openOwnershipHandle: () => undefined,
			descendants: { list: async () => (listable ? [] : undefined), signal: async () => {} },
		});
		const session = await bind("slack/dm/STOP-UNLISTABLE");
		await port.send({ ...session, text: "hi", opRef: "gw-unlistable" });
		expect(await port.stopTurn({ ...session, opRef: "gw-unlistable" })).toBe("stopping");
		let sent = false;
		const next = port.send({ ...session, text: "again", opRef: "gw-after" }).then(() => {
			sent = true;
		});
		await Bun.sleep(600);
		expect(sent).toBe(false);
		listable = true;
		await next;
		await client.stop();
	}, 15_000);

	for (const stopRequested of [true, false])
		test(`a restart ends the server of an interrupted turn only when it was stopped: ${stopRequested}`, async () => {
			const { store, workspace, open, bind } = await scriptedPort("exec sleep 30");
			const session = await bind(`slack/dm/RESTART-SERVER-${stopRequested}`);
			const producerToken = `restart-${stopRequested}`;
			const cli = Bun.spawn(["sh", "-c", startServer(true)], {
				cwd: workspace,
				env: { ...process.env, [TURN_MARK_ENV]: turnMark(producerToken) },
				stdio: ["ignore", "ignore", "ignore"],
			});
			const server = await serverPid(workspace);
			await cli.exited;
			const opRef = "gw-restart";
			store.core.metaSet(
				`claude_op:${session.sessionId}:${opRef}`,
				JSON.stringify({
					status: "in_flight",
					submitted: true,
					commandId: "cmd-restart",
					turnId: "turn-restart",
					acceptedAt: 1,
					startedAt: 1,
					repo: workspace,
					pid: cli.pid,
					producerToken,
					...(stopRequested ? { stopRequested } : {}),
				}),
			);
			expect((await open().status({ ...session, opRef })).status.status).toBe("failed");
			expect(processAlive(server)).toBe(!stopRequested);
		}, 15_000);
});

test("a usage limit survives a restart while the process lingers", async () => {
	const limited = emit({
		type: "assistant",
		session_id: "s-1",
		error: "rate_limit",
		is_api_error_message: true,
		api_error_params: { rate_limit_info: { rateLimitType: "five_hour", resetsAt: 1_900_000_000 } },
	});
	const { port, store, recoveredPort, bind } = await scriptedPort(
		`${limited}\n${claudeResult("limit reached", { is_error: true })}\nexec sleep 30`,
	);
	const session = await bind("slack/dm/LIMIT-HELD");
	await port.send({ ...session, text: "hi", opRef: "gw-limit" });
	const key = `claude_op:${session.sessionId}:gw-limit`;
	const deadline = Date.now() + 5_000;
	while (Date.now() < deadline && !store.core.metaGet(key)?.includes("claude_rate_limit")) await Bun.sleep(10);
	const report = await recoveredPort().status({ ...session, opRef: "gw-limit" });
	expect(report.usageLimit).toEqual({ window: "five_hour", resetsAtMs: 1_900_000_000_000 });
}, 15_000);

describe("output of no submitted run", () => {
	// Claude Code reports work its killed predecessor left behind before it answers a resumed prompt.
	const leftover = claudeResult("", { origin: { kind: "task-notification" } });

	test("a leftover report does not hide a failed turn", async () => {
		const { port, bind } = await scriptedPort([leftover, claudeResult("rate limited", { is_error: true })].join("\n"));
		const session = await bind("slack/dm/LEFTOVER-FAILED");
		const caught = await port
			.request({ ...session, text: "hi", opRef: "gw-leftover-fail", pollMs: 5, maxWaitMs: 8_000 })
			.catch((error: unknown) => error);
		expect(caught).toBeInstanceOf(SessionTerminalError);
		expect((caught as SessionTerminalError).status.status.error?.message).toBe("rate limited");
	}, 15_000);

	test("a leftover report alone is not an answer", async () => {
		const { port, bind } = await scriptedPort(leftover);
		const session = await bind("slack/dm/LEFTOVER-ONLY");
		const caught = await port
			.request({ ...session, text: "hi", opRef: "gw-leftover-only", pollMs: 5, maxWaitMs: 8_000 })
			.catch((error: unknown) => error);
		expect(caught).toBeInstanceOf(SessionTerminalError);
	}, 15_000);

	test("a leftover report is followed by the real answer", async () => {
		const { port, bind } = await scriptedPort([leftover, claudeResult("ANSWER")].join("\n"));
		const session = await bind("slack/dm/LEFTOVER-OK");
		const reply = await port.request({ ...session, text: "hi", opRef: "gw-leftover", pollMs: 5, maxWaitMs: 8_000 });
		expect(reply.assistant.text).toBe("ANSWER");
	}, 15_000);
});

test("background jobs are unknown while a process runs and none after it is gone", async () => {
	const { port, bind } = await scriptedPort(`sleep 1\n${claudeResult("DONE")}`);
	const session = await bind("work/task/JOBS");
	expect(await port.runningJobs(session)).toEqual([]);
	const turn = port.request({ ...session, text: "hi", opRef: "gw-jobs", pollMs: 5, maxWaitMs: 8_000 });
	while (!(await port.turnRunning(session))) await Bun.sleep(5);
	await expect(port.runningJobs(session)).rejects.toThrow("does not report");
	await turn;
	expect(await port.runningJobs(session)).toEqual([]);
}, 15_000);

describe("agy", () => {
	async function agyPort(script: string) {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-script-"));
		cleanups.push(() => rm(home, { recursive: true, force: true }));
		const workspace = join(home, "workspace");
		const stateDir = join(home, "state");
		await mkdir(workspace);
		await mkdir(stateDir);
		const executable = join(home, "fake-agy");
		await writeFile(executable, `#!/bin/sh\n${script}\n`);
		await chmod(executable, 0o755);
		const client = new AgyClient({ executable, stateDir, gatewayHome: home, cwd: workspace, serverMode: "embedded" });
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		cleanups.push(async () => {
			await client.stop();
			store.close();
		});
		const port = new AgySessionPort({ gatewayHome: home, workspace, database: store, client, config: {}, authority });
		const { sessionId } = await port.bind({ originKey: "slack/dm/AGY", epoch: 1, repo: workspace });
		return { port, session: { sessionId, repo: workspace } };
	}
	const result = (body: object) => emit({ event: "result", result: { conversation_id: "a-1", ...body } });
	const failure = async (script: string) => {
		const { port, session } = await agyPort(`cat > /dev/null\n${script}`);
		const caught = await port
			.request({ ...session, text: "hi", opRef: "gw-agy", pollMs: 5, maxWaitMs: 8_000 })
			.catch((error: unknown) => error);
		expect(caught).toBeInstanceOf(SessionTerminalError);
		return (caught as SessionTerminalError).status.status;
	};

	// Shapes measured with agy 1.6.7: a result's usage adds up the whole conversation.
	const step = (type: string, usage?: object) =>
		emit({
			event: "step_update",
			step_update: {
				conversation_id: "a-1",
				step_index: 1,
				state: "DONE",
				step_type: type,
				...(usage ? { usage } : {}),
			},
		});
	const reply = [
		step("agent_response", { input_tokens: 2_000, cache_read_tokens: 20_000, output_tokens: 50, total_tokens: 2_050 }),
		step("agent_response", { input_tokens: 2_200, cache_read_tokens: 22_000, output_tokens: 15, total_tokens: 2_215 }),
		result({ status: "SUCCESS", response: "OK", usage: { input_tokens: 5_000_000, total_tokens: 5_100_000 } }),
	].join("\n");
	const contextOf = async ({ port, session }: Awaited<ReturnType<typeof agyPort>>) =>
		await port.contextUsage({ ...session, relay: await port.attachTail({ ...session, brokerGeneration: 1 }) });

	test("measures the context by the last request, not by the conversation's total", async () => {
		const agy = await agyPort(`cat > /dev/null\n${reply}`);
		await agy.port.request({ ...agy.session, text: "hi", opRef: "gw-agy", pollMs: 5, maxWaitMs: 8_000 });
		expect(await contextOf(agy)).toMatchObject({ tokens: 24_215 });
	}, 15_000);

	test("compacts with /compact and only reports success on its checkpoint", async () => {
		for (const [checkpoint, status] of [
			[true, "succeeded"],
			[false, "skipped"],
		] as const) {
			const agy = await agyPort(
				[
					"if grep -q /compact; then",
					checkpoint ? step("checkpoint", { input_tokens: 3_000, cache_read_tokens: 110_000 }) : "true",
					result({ status: "SUCCESS", response: "" }),
					"else",
					reply,
					"fi",
				].join("\n"),
			);
			await agy.port.request({ ...agy.session, text: "hi", opRef: "gw-agy", pollMs: 5, maxWaitMs: 8_000 });
			expect(await agy.port.runCompaction({ ...agy.session, originKey: "slack/dm/AGY" })).toEqual({
				status,
				answered: true,
			});
			expect((await contextOf(agy))?.tokens).toBe(checkpoint ? undefined : 24_215);
		}
	}, 15_000);

	test("a turn agy was stopped in counts as cut off, not as failed", async () => {
		const status = await failure(result({ status: "ERROR", error: "interrupted", finished_reason: "interrupted" }));
		expect(endedWithoutResult(status)).toBe(true);
	}, 15_000);

	test("an error raised before the prompt reached a model can be retried", async () => {
		const error = 'invalid model selection (--model "m" --effort ""): model m is not recognized';
		const status = await failure(result({ status: "ERROR", error }));
		expect(status.outcome?.phase).toBe("submission");
	}, 15_000);

	test("the same error after the model worked is not retried", async () => {
		const status = await failure(
			[
				emit({
					event: "step_update",
					step_update: { step_index: 1, state: "DONE", step_type: "tool", tool_name: "bash" },
				}),
				result({ status: "ERROR", error: "authentication failed or timed out" }),
			].join("\n"),
		);
		expect(status.outcome?.phase).toBeUndefined();
	}, 15_000);
});

describe("codex context usage", () => {
	const tokenCount = (total: number, window: unknown = 200_000) =>
		JSON.stringify({
			type: "event_msg",
			payload: {
				type: "token_count",
				info: {
					total_token_usage: { total_tokens: 900_000 },
					last_token_usage: { total_tokens: total },
					model_context_window: window,
				},
			},
		});

	async function rollout(lines: readonly string[]): Promise<string> {
		const codexHome = await mkdtemp(join(tmpdir(), "gajaeway-codex-home-"));
		cleanups.push(() => rm(codexHome, { recursive: true, force: true }));
		const day = join(codexHome, "sessions", "2026", "12", "29");
		await mkdir(day, { recursive: true });
		await writeFile(join(day, "rollout-2026-12-29T21-01-06-th-1.jsonl"), `${lines.join("\n")}\n`);
		return codexHome;
	}

	test("reads the latest request's size, not the thread total", async () => {
		const home = await rollout([
			tokenCount(150_000),
			tokenCount(50_000),
			'{"type":"event_msg","payload":{"type":"task_complete"}}',
		]);
		expect(await readCodexContextUsage("th-1", home)).toEqual({ totalTokens: 50_000, contextPercent: 25 });
	});

	test("stays unknown without a usable record", async () => {
		const home = await rollout([tokenCount(50_000, null)]);
		expect(await readCodexContextUsage("th-1", home)).toBeUndefined();
		expect(await readCodexContextUsage("th-2", home)).toBeUndefined();
		expect(await readCodexContextUsage("*", home)).toBeUndefined();
	});

	test("an unreadable size does not fail the turn", async () => {
		const adapter: CliTurnAdapter = {
			...codexTurnAdapter({}),
			readContextUsage: (threadId) => readCodexContextUsage(threadId, "/nonexistent-codex-home"),
		};
		const script = [emit({ type: "thread.started", thread_id: "th-1" }), emit({ type: "turn.completed" })].join("\n");
		const { port, bind } = await scriptedPort(script, adapter);
		const session = await bind("slack/dm/CODEX-UNREADABLE");
		await port.request({ ...session, text: "hi", opRef: "gw-unreadable", pollMs: 5, maxWaitMs: 8_000 });
		const relay = await port.attachTail({ ...session, brokerGeneration: 1 });
		expect(await port.contextUsage({ ...session, relay })).toBeUndefined();
	}, 15_000);

	test("a finished turn records the size for the next turn's persona decision", async () => {
		const adapter: CliTurnAdapter = {
			...codexTurnAdapter({}),
			readContextUsage: async (threadId) =>
				threadId === "th-1" ? { totalTokens: 50_000, contextPercent: 25 } : undefined,
		};
		const script = [
			emit({ type: "thread.started", thread_id: "th-1" }),
			emit({ type: "item.completed", item: { id: "i", type: "agent_message", text: "DONE" } }),
			emit({ type: "turn.completed", usage: { input_tokens: 900_000 } }),
		].join("\n");
		const { port, bind } = await scriptedPort(script, adapter);
		const session = await bind("slack/dm/CODEX-USAGE");
		await port.request({ ...session, text: "hi", opRef: "gw-usage", pollMs: 5, maxWaitMs: 8_000 });
		const relay = await port.attachTail({ ...session, brokerGeneration: 1 });
		expect(await port.contextUsage({ ...session, relay })).toEqual({ percent: 25, tokens: 50_000 });
	}, 15_000);
});

describe("turn slots", () => {
	test("monitor turns leave slots free for conversations", async () => {
		const { port, client, bind } = await scriptedPort("exec sleep 30");
		expect(client.maxPoolSize).toBe(4);
		const pidOf = async (session: { sessionId: string; repo: string }) => (await port.inspect(session))?.pid;
		const monitors = await Promise.all([1, 2, 3, 4].map((n) => bind(`monitor/eventtype/tick-${n}`)));
		for (const [n, session] of monitors.entries()) await port.send({ ...session, text: "tick", opRef: `gw-mon-${n}` });
		const chats = await Promise.all([1, 2].map((n) => bind(`slack/dm/CHAT-${n}`)));
		for (const [n, session] of chats.entries()) await port.send({ ...session, text: "hi", opRef: `gw-chat-${n}` });
		const deadline = Date.now() + 5_000;
		while (Date.now() < deadline && (await Promise.all(chats.map(pidOf))).includes(undefined)) await Bun.sleep(20);
		expect(await Promise.all(chats.map(pidOf))).not.toContain(undefined);
		expect((await Promise.all(monitors.map(pidOf))).filter((pid) => pid !== undefined)).toHaveLength(2);
		// A queued monitor turn takes the slot of a finished one.
		await port.close(monitors[0]!);
		while (Date.now() < deadline && (await pidOf(monitors[2]!)) === undefined) await Bun.sleep(20);
		expect(await pidOf(monitors[2]!)).toBeDefined();
	}, 20_000);

	test("a CLI engine's pool covers personas and work lanes", () => {
		const limits = { sessions: { maxLiveHosts: 10 }, work: { maxLanes: 12 } };
		expect(runtimePoolSize({ ...limits, engine: "claude" } as GatewayConfig)).toBe(22);
		expect(runtimePoolSize({ ...limits, engine: "gjc" } as GatewayConfig)).toBe(10);
		expect(runtimePoolSize({ engine: "codex" } as GatewayConfig)).toBe(12);
	});
});
