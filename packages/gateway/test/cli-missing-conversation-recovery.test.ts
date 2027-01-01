import { describe, expect, test } from "bun:test";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { projectOpState } from "@gajae-gateway/subsession";
import { claudeRuntimeAdapter, claudeTurnAdapter } from "../src/orchestrator/claude-engine";
import { CliClient } from "../src/orchestrator/cli-client";
import { CliSessionPort, endedWithoutResult } from "../src/orchestrator/cli-session-port";
import { codexRuntimeAdapter, codexTurnAdapter } from "../src/orchestrator/codex-engine";
import { SessionTerminalError } from "../src/orchestrator/session-port";
import { Store } from "../src/store";

type Engine = "claude" | "codex";

function fakeProcess(input: {
	readonly pid: number;
	readonly stdout?: string;
	readonly stderr?: string;
	readonly exitCode: number;
}) {
	let resolveExit!: (code: number) => void;
	const exited = new Promise<number>((resolve) => {
		resolveExit = resolve;
	});
	let ended = false;
	const finish = () => {
		if (ended) return;
		ended = true;
		resolveExit(input.exitCode);
	};
	const encoder = new TextEncoder();
	const stream = (text?: string) =>
		new ReadableStream<Uint8Array>({
			start(controller) {
				if (text) controller.enqueue(encoder.encode(text));
				controller.close();
			},
		});
	return {
		pid: input.pid,
		stdout: stream(input.stdout),
		stderr: stream(input.stderr),
		stdin: {
			write() {},
			async flush() {},
			async end() {
				finish();
			},
		},
		exited,
		kill() {
			finish();
		},
	};
}

function invokeEngine(engine: Engine, conversationId: string) {
	const fakeSpawn = (() => {
		if (engine === "claude") {
			const message = `No conversation found with session ID: ${conversationId}`;
			const result = JSON.stringify({
				type: "result",
				subtype: "error_during_execution",
				is_error: true,
				session_id: conversationId,
				errors: [message],
			});
			return fakeProcess({ pid: 4242, stdout: `${result}\n`, exitCode: 1 });
		}
		return fakeProcess({
			pid: 4243,
			stderr: `Error: thread/resume: thread/resume failed: no rollout found for thread id ${conversationId} (code -32600)\n`,
			exitCode: 1,
		});
	}) as unknown as typeof Bun.spawn;
	const runtimeAdapter = engine === "claude" ? claudeRuntimeAdapter : codexRuntimeAdapter;
	const turnAdapter = engine === "claude" ? claudeTurnAdapter({}) : codexTurnAdapter({});
	return { fakeSpawn, runtimeAdapter, turnAdapter };
}

test("codex no-result fatal stderr is not hidden by an earlier stdout error event", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-codex-stderr-"));
	const workspace = join(home, "workspace");
	const stateDir = join(home, "state");
	const conversationId = "codex-conv-old";
	const fatal = `Error: thread/resume: thread/resume failed: no rollout found for thread id ${conversationId} (code -32600)`;
	await mkdir(workspace, { recursive: true });
	await mkdir(stateDir, { recursive: true });
	const fakeSpawn = (() =>
		fakeProcess({
			pid: 4244,
			stdout: `${JSON.stringify({ type: "error", message: "Reconnecting... 2/5" })}\n`,
			stderr: `${fatal}\n`,
			exitCode: 1,
		})) as unknown as typeof Bun.spawn;
	const client = new CliClient(
		{ executable: join(home, "fake-codex"), stateDir, gatewayHome: home, cwd: workspace, spawn: fakeSpawn },
		codexRuntimeAdapter,
	);
	const authority = { canonicalAgentDir: client.agentDir, identity: `codex:${client.agentDir}` };
	const store = await Store.open(join(home, "gateway.db"), { authority });
	try {
		const port = new CliSessionPort({
			gatewayHome: home,
			workspace,
			database: store,
			client,
			adapter: codexTurnAdapter({}),
			authority,
		});
		const binding = await port.bind({ originKey: "slack/dm/STDERR-CODEX", epoch: 1, repo: workspace });
		store.core.metaSet(`codex_conv:${binding.sessionId}`, conversationId);
		const caught = await port
			.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "missing thread",
				opRef: "gw-codex-stderr",
				pollMs: 1,
				maxWaitMs: 5_000,
			})
			.catch((error: unknown) => error);
		expect(caught).toBeInstanceOf(SessionTerminalError);
		const report = (caught as SessionTerminalError).status;
		expect(report.status.error?.code).toBe("codex_conversation_missing");
		expect(report.status.error?.message).toContain("no rollout found for thread id");
		expect(report.status.outcome?.phase).toBe("submission");
		expect(store.core.metaGet(`codex_conv:${binding.sessionId}`)).toBeUndefined();
		await client.stop();
	} finally {
		store.close();
		await rm(home, { recursive: true, force: true });
	}
});

for (const engine of ["claude", "codex"] as const) {
	test(`${engine} declares that a running turn cannot be steered`, async () => {
		const home = await mkdtemp(join(tmpdir(), `gajaeway-${engine}-steer-`));
		const stateDir = join(home, "state");
		await mkdir(stateDir, { recursive: true });
		const client = new CliClient(
			{ executable: join(home, `fake-${engine}`), stateDir, gatewayHome: home, cwd: home },
			engine === "claude" ? claudeRuntimeAdapter : codexRuntimeAdapter,
		);
		const authority = { canonicalAgentDir: client.agentDir, identity: `${engine}:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new CliSessionPort({
				gatewayHome: home,
				workspace: home,
				database: store,
				client,
				adapter: engine === "claude" ? claudeTurnAdapter({}) : codexTurnAdapter({}),
				authority,
			});
			// The persona actor skips steering, and its steer_failed errors, only on an explicit false.
			expect(port.supportsLiveSteer).toBe(false);
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});
}

for (const engine of ["claude", "codex"] as const) {
	describe(`${engine} missing-conversation crash recovery`, () => {
		test("settles the persisted operation as a submission failure after a crash between deletion and result persistence", async () => {
			const home = await mkdtemp(join(tmpdir(), `gajaeway-${engine}-missing-crash-`));
			const workspace = join(home, "workspace");
			const stateDir = join(home, "state");
			const dbPath = join(home, "gateway.db");
			const conversationId = `${engine}-conv-old`;
			await mkdir(workspace, { recursive: true });
			await mkdir(stateDir, { recursive: true });
			const { fakeSpawn, runtimeAdapter, turnAdapter } = invokeEngine(engine, conversationId);
			const clientOptions = {
				executable: join(home, `fake-${engine}`),
				stateDir,
				gatewayHome: home,
				cwd: workspace,
				spawn: fakeSpawn,
			};
			const makeClient = () => new CliClient(clientOptions, runtimeAdapter);
			const client1 = makeClient();
			const authority = { canonicalAgentDir: client1.agentDir, identity: `${engine}:${client1.agentDir}` };
			const store1 = await Store.open(dbPath, { authority });
			let store1Closed = false;
			let store2: Store | undefined;
			try {
				const port1 = new CliSessionPort({
					gatewayHome: home,
					workspace,
					database: store1,
					client: client1,
					adapter: turnAdapter,
					authority,
					processControl: {
						inspect: async () => ({ outcome: "gone" }),
						openOwnershipHandle: () => undefined,
					},
				});
				const binding = await port1.bind({ originKey: `slack/dm/MISSING-${engine}`, epoch: 1, repo: workspace });
				store1.core.metaSet(`${engine}_conv:${binding.sessionId}`, conversationId);
				if (turnAdapter.conversationPolicyVersion !== undefined)
					store1.core.metaSet(`${engine}_conv_policy:${binding.sessionId}`, turnAdapter.conversationPolicyVersion);
				const opRef = `gw-missing-${engine}`;
				const opKey = `${engine}_op:${binding.sessionId}:${opRef}`;
				const conversationKey = `${engine}_conv:${binding.sessionId}`;

				const originalMetaSet = store1.core.metaSet.bind(store1.core);
				let crashedBeforeFinalPersist = false;
				store1.core.metaSet = ((key: string, value: string) => {
					if (key === opKey) {
						let status: unknown;
						try {
							status = (JSON.parse(value) as { status?: unknown }).status;
						} catch {
							status = undefined;
						}
						if (status === "failed") {
							crashedBeforeFinalPersist = true;
							throw new Error("simulated gateway crash before final operation persistence");
						}
					}
					return originalMetaSet(key, value);
				}) as typeof store1.core.metaSet;

				const terminal = await port1
					.request({
						sessionId: binding.sessionId,
						repo: workspace,
						text: "after deletion",
						opRef,
						pollMs: 1,
						maxWaitMs: 5_000,
					})
					.catch((error: unknown) => error);
				expect(crashedBeforeFinalPersist).toBe(true);
				expect(terminal).toBeInstanceOf(SessionTerminalError);
				expect(store1.core.metaGet(conversationKey)).toBeUndefined();
				const crashedPayload = JSON.parse(store1.core.metaGet(opKey) ?? "null") as {
					status?: string;
					submitted?: boolean;
					errorPhase?: string;
				};
				expect(crashedPayload).toMatchObject({ status: "in_flight", submitted: false, errorPhase: "submission" });

				await client1.stop();
				store1.close();
				store1Closed = true;

				const client2 = makeClient();
				store2 = await Store.open(dbPath, { authority });
				const port2 = new CliSessionPort({
					gatewayHome: home,
					workspace,
					database: store2,
					client: client2,
					adapter: turnAdapter,
					authority,
					processControl: {
						inspect: async () => ({ outcome: "gone" }),
						openOwnershipHandle: () => undefined,
					},
				});
				const report = await port2.status({ sessionId: binding.sessionId, repo: workspace, opRef });
				expect(report.status.status).toBe("failed");
				expect(report.status.outcome?.phase).toBe("submission");
				expect(report.status.error?.code).toBe(`${engine}_not_submitted`);
				expect(store2.core.metaGet(conversationKey)).toBeUndefined();
				if (turnAdapter.conversationPolicyVersion !== undefined)
					expect(store2.core.metaGet(`${engine}_conv_policy:${binding.sessionId}`)).toBeUndefined();
				await client2.stop();
			} finally {
				if (!store1Closed) store1.close();
				store2?.close();
				await rm(home, { recursive: true, force: true });
			}
		});
	});
}

for (const engine of ["claude", "codex"] as const) {
	test(`${engine} never reports a turn cut off by a restart as safe to replay`, async () => {
		const home = await mkdtemp(join(tmpdir(), `gajaeway-${engine}-interrupted-`));
		const stateDir = join(home, "state");
		await mkdir(stateDir, { recursive: true });
		const { runtimeAdapter, turnAdapter } = invokeEngine(engine, "unused");
		const client = new CliClient(
			{ executable: join(home, `fake-${engine}`), stateDir, gatewayHome: home, cwd: home },
			runtimeAdapter,
		);
		const authority = { canonicalAgentDir: client.agentDir, identity: `${engine}:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		const open = () =>
			new CliSessionPort({
				gatewayHome: home,
				workspace: home,
				database: store,
				client,
				adapter: turnAdapter,
				authority,
			});
		try {
			const { sessionId } = await open().bind({ originKey: "monitor/interrupted", epoch: 1, repo: home });
			const saved = { status: "in_flight", commandId: "c", turnId: "t", acceptedAt: 1, startedAt: 1, repo: home };
			store.core.metaSet(`${engine}_op:${sessionId}:sent`, JSON.stringify({ ...saved, submitted: true }));
			store.core.metaSet(`${engine}_op:${sessionId}:unsent`, JSON.stringify({ ...saved, submitted: false }));
			const port = open();
			const read = async (opRef: string) => (await port.status({ sessionId, repo: home, opRef })).status;

			const sent = await read("sent");
			expect(sent.error?.code).toBe(`${engine}_interrupted`);
			expect(endedWithoutResult(sent)).toBe(true);
			// A conversation must still settle: an unresolved state would block every later message.
			expect(projectOpState(sent)).toBe("failed");

			const unsent = await read("unsent");
			expect(unsent.outcome?.phase).toBe("submission");
			expect(endedWithoutResult(unsent)).toBe(false);
		} finally {
			await client.stop();
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});
}

test("claude drops a pre-policy conversation id without provenance and starts clean", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-claude-policy-"));
	const workspace = join(home, "workspace");
	const stateDir = join(home, "state");
	await mkdir(workspace, { recursive: true });
	await mkdir(stateDir, { recursive: true });
	const legacyConversationId = "claude-conv-legacy";
	const freshConversationId = "claude-conv-fresh";
	const spawnCalls: string[][] = [];
	let crashNextLaunch = false;
	const spawn = ((argv: string[]) => {
		spawnCalls.push(argv);
		if (crashNextLaunch) {
			crashNextLaunch = false;
			return fakeProcess({ pid: 5100 + spawnCalls.length, stdout: "", exitCode: 1 });
		}
		const resumeIndex = argv.indexOf("--resume");
		const sessionId = resumeIndex >= 0 ? (argv[resumeIndex + 1] ?? freshConversationId) : freshConversationId;
		const stdout = [
			{ type: "system", subtype: "init", session_id: sessionId, model: "claude-opus-5-5" },
			{
				type: "assistant",
				session_id: sessionId,
				parent_tool_use_id: null,
				message: { role: "assistant", content: [{ type: "text", text: "ok" }] },
			},
			{ type: "result", subtype: "success", is_error: false, session_id: sessionId, result: "ok" },
		]
			.map((event) => `${JSON.stringify(event)}\n`)
			.join("");
		return fakeProcess({ pid: 5100 + spawnCalls.length, stdout, exitCode: 0 });
	}) as unknown as typeof Bun.spawn;
	const turnAdapter = claudeTurnAdapter({});
	const client = new CliClient(
		{ executable: join(home, "fake-claude"), stateDir, gatewayHome: home, cwd: workspace, spawn },
		claudeRuntimeAdapter,
	);
	const authority = { canonicalAgentDir: client.agentDir, identity: `claude:${client.agentDir}` };
	const store = await Store.open(join(home, "gateway.db"), { authority });
	try {
		const port = new CliSessionPort({
			gatewayHome: home,
			workspace,
			database: store,
			client,
			adapter: turnAdapter,
			authority,
		});
		const { sessionId } = await port.bind({ originKey: "slack/dm/PRE-POLICY", epoch: 1, repo: workspace });
		store.core.metaSet(`claude_conv:${sessionId}`, legacyConversationId);
		expect(store.core.metaGet(`claude_conv_policy:${sessionId}`)).toBeUndefined();

		const relay = await port.attachTail({ sessionId, brokerGeneration: 1, repo: workspace });
		const usage = () => port.contextUsage({ sessionId, repo: workspace, relay });
		store.core.metaSet(
			`claude_op:${sessionId}:gw-claude-policy-0`,
			JSON.stringify({
				status: "terminal_ok",
				commandId: "command-0",
				turnId: "turn-0",
				acceptedAt: Date.now() - 2,
				startedAt: Date.now() - 2,
				terminalAt: Date.now() - 1,
				contextUsage: { percent: 50, tokens: 90_000 },
			}),
		);
		expect(await usage()).toEqual({ percent: 0, tokens: 0 });

		// A launch that dies before its conversation starts must leave the retry the same
		// context-loss signal, or the fresh conversation would run without the persona.
		crashNextLaunch = true;
		await port
			.request({
				sessionId,
				repo: workspace,
				text: "crashed first launch",
				opRef: "gw-claude-policy-crash",
				pollMs: 1,
				maxWaitMs: 5_000,
			})
			.catch(() => {});
		expect(spawnCalls).toHaveLength(1);
		expect(spawnCalls[0]).not.toContain("--resume");
		spawnCalls.length = 0;
		expect(await usage()).toEqual({ percent: 0, tokens: 0 });

		await port.request({
			sessionId,
			repo: workspace,
			text: "first after upgrade",
			opRef: "gw-claude-policy-1",
			pollMs: 1,
			maxWaitMs: 5_000,
		});
		const firstArgs = spawnCalls[0] ?? [];
		expect(firstArgs).not.toContain(legacyConversationId);
		expect(firstArgs).not.toContain("--resume");
		const policyVersion = turnAdapter.conversationPolicyVersion;
		expect(policyVersion).toBeTruthy();
		expect(store.core.metaGet(`claude_conv:${sessionId}`)).toBe(freshConversationId);
		expect(store.core.metaGet(`claude_conv_policy:${sessionId}`)).toBe(policyVersion);

		await port.request({
			sessionId,
			repo: workspace,
			text: "second after upgrade",
			opRef: "gw-claude-policy-2",
			pollMs: 1,
			maxWaitMs: 5_000,
		});
		const secondArgs = spawnCalls[1] ?? [];
		expect(secondArgs[secondArgs.indexOf("--resume") + 1]).toBe(freshConversationId);
		expect(secondArgs).not.toContain(legacyConversationId);

		const mismatched = await port.bind({ originKey: "slack/dm/OLD-POLICY", epoch: 1, repo: workspace });
		store.core.metaSet(`claude_conv:${mismatched.sessionId}`, legacyConversationId);
		store.core.metaSet(`claude_conv_policy:${mismatched.sessionId}`, "user-settings-only-0");
		await port.request({
			sessionId: mismatched.sessionId,
			repo: workspace,
			text: "first after another policy change",
			opRef: "gw-claude-policy-3",
			pollMs: 1,
			maxWaitMs: 5_000,
		});
		const thirdArgs = spawnCalls[2] ?? [];
		expect(thirdArgs).not.toContain("--resume");
		expect(thirdArgs).not.toContain(legacyConversationId);
		expect(store.core.metaGet(`claude_conv_policy:${mismatched.sessionId}`)).toBe(policyVersion);
	} finally {
		await client.stop();
		store.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("codex interim text is not delivered as the reply when the process ends without a result", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-codex-no-result-"));
	const stateDir = join(home, "state");
	await mkdir(stateDir, { recursive: true });
	const stdout = [
		{ type: "thread.started", thread_id: "th-1" },
		{ type: "item.completed", item: { id: "item_0", type: "agent_message", text: "I will run it." } },
	]
		.map((event) => `${JSON.stringify(event)}\n`)
		.join("");
	// Codex exits 0 when it is stopped mid-turn.
	const spawn = (() => fakeProcess({ pid: 4245, stdout, exitCode: 0 })) as unknown as typeof Bun.spawn;
	const client = new CliClient(
		{ executable: join(home, "fake-codex"), stateDir, gatewayHome: home, cwd: home, spawn },
		codexRuntimeAdapter,
	);
	const authority = { canonicalAgentDir: client.agentDir, identity: `codex:${client.agentDir}` };
	const store = await Store.open(join(home, "gateway.db"), { authority });
	try {
		const port = new CliSessionPort({
			gatewayHome: home,
			workspace: home,
			database: store,
			client,
			adapter: codexTurnAdapter({}),
			authority,
		});
		const { sessionId } = await port.bind({ originKey: "slack/dm/NO-RESULT", epoch: 1, repo: home });
		const caught = await port
			.request({ sessionId, repo: home, text: "go", opRef: "gw-no-result", pollMs: 1, maxWaitMs: 5_000 })
			.catch((error: unknown) => error);
		expect(caught).toBeInstanceOf(SessionTerminalError);
		expect(endedWithoutResult((caught as SessionTerminalError).status.status)).toBe(true);
	} finally {
		await client.stop();
		store.close();
		await rm(home, { recursive: true, force: true });
	}
});

test("codex fetchAssistantSince preferSpoken treats a silent reply with MEDIA as deliverable", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-codex-spoken-media-"));
	const workspace = join(home, "workspace");
	const stateDir = join(home, "state");
	await mkdir(workspace, { recursive: true });
	await mkdir(stateDir, { recursive: true });
	const client = new CliClient(
		{ executable: join(home, "fake-codex"), stateDir, gatewayHome: home, cwd: workspace },
		codexRuntimeAdapter,
	);
	const authority = { canonicalAgentDir: client.agentDir, identity: `codex:${client.agentDir}` };
	const store = await Store.open(join(home, "gateway.db"), { authority });
	try {
		const port = new CliSessionPort({
			gatewayHome: home,
			workspace,
			database: store,
			client,
			adapter: codexTurnAdapter({}),
			authority,
		});
		const sessionId = "codex-media-session";
		const now = Date.now();
		const seed = (opRef: string, startedAt: number, replyText: string) =>
			store.core.metaSet(
				`codex_op:${sessionId}:${opRef}`,
				JSON.stringify({
					status: "terminal_ok",
					commandId: `command-${opRef}`,
					turnId: `turn-${opRef}`,
					acceptedAt: startedAt,
					startedAt,
					terminalAt: startedAt + 1,
					replyText,
				}),
			);
		seed("op-interim", now - 2_000, "interim");
		seed("op-silent-media", now - 1_000, "[SILENT] routine note\nMEDIA:/absolute/report.txt");
		const target = { sessionId, repo: workspace, notBeforeMs: now - 5_000 };
		expect((await port.fetchAssistantSince({ ...target, preferSpoken: true }))?.text).toBe(
			"[SILENT] routine note\nMEDIA:/absolute/report.txt",
		);
		expect(
			(
				await port.fetchAssistantSince({
					...target,
					preferSpoken: true,
					deliverable: (text) => !text.startsWith("[SILENT]"),
				})
			)?.text,
		).toBe("interim");
		store.core.metaSet(
			`codex_op:${sessionId}:op-silent-media`,
			JSON.stringify({
				status: "terminal_ok",
				commandId: "command-op-silent-media",
				turnId: "turn-op-silent-media",
				acceptedAt: now - 1_000,
				startedAt: now - 1_000,
				terminalAt: now - 999,
				replyText: "[SILENT] routine note",
			}),
		);
		expect((await port.fetchAssistantSince({ ...target, preferSpoken: true }))?.text).toBe("interim");
	} finally {
		await client.stop();
		store.close();
		await rm(home, { recursive: true, force: true });
	}
});
