import { describe, expect, test } from "bun:test";
import { existsSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { AgyClient } from "../src/orchestrator/agy-client";
import { AgySessionPort } from "../src/orchestrator/agy-session-port";
import type { SpawnFn } from "../src/orchestrator/broker";
import type { TailFrame } from "../src/orchestrator/tail-runner";
import { Store } from "../src/store";

interface FakeTurnInvocation {
	readonly cmd: readonly string[];
	readonly stdinLines: string[];
	readonly cwd: string;
}

function makeFakeAgySpawn(
	invocations: FakeTurnInvocation[],
	replyFor: (
		prompt: string,
		cmd: readonly string[],
		convId: string,
	) => {
		readonly conversationId?: string;
		readonly reply: string;
		readonly error?: string;
		readonly withTool?: boolean;
	},
): SpawnFn {
	let nextConv = 1;
	return ((cmd: readonly string[], opts?: { cwd?: string }) => {
		if (cmd[1] === "--version") {
			return simpleProc(0, "1.6.1\n");
		}
		if (cmd[1] === "server" && cmd[2] === "status") {
			return simpleProc(0, "Status: running\nPID: 7777\n");
		}
		if (cmd[1] === "conversations" && cmd[2] === "compact") {
			invocations.push({ cmd, stdinLines: [], cwd: opts?.cwd ?? "" });
			return simpleProc(0, "Compacted\n");
		}

		const convFlagIdx = cmd.indexOf("--conversation");
		const existingConv = convFlagIdx >= 0 ? cmd[convFlagIdx + 1] : undefined;
		const convId = existingConv ?? `agy-conv-${nextConv++}`;
		const record: FakeTurnInvocation = { cmd, stdinLines: [], cwd: opts?.cwd ?? "" };
		invocations.push(record);

		let stdoutCtrl!: ReadableStreamDefaultController<Uint8Array>;
		const stdout = new ReadableStream<Uint8Array>({
			start(controller) {
				stdoutCtrl = controller;
			},
		});
		const stderr = new ReadableStream<Uint8Array>({
			start(controller) {
				controller.close();
			},
		});

		let resolveExit!: (code: number) => void;
		const exited = new Promise<number>((res) => {
			resolveExit = res;
		});
		let ended = false;
		let stdinBuf = "";
		const emit = (obj: unknown) => {
			stdoutCtrl.enqueue(new TextEncoder().encode(`${JSON.stringify(obj)}\n`));
		};

		const processLine = (line: string) => {
			const trimmed = line.trim();
			if (!trimmed) return;
			record.stdinLines.push(trimmed);
			const parsed = JSON.parse(trimmed) as { message?: { content?: string } };
			const prompt = parsed.message?.content ?? "";
			const outcome = replyFor(prompt, cmd, convId);
			const activeConv = outcome.conversationId ?? convId;
			emit({ event: "init", conversation_id: activeConv, init: { model: "gemini-4-neon-low", cwd: opts?.cwd ?? "/" } });
			emit({
				event: "step_update",
				step_update: { conversation_id: activeConv, step_index: 0, state: "DONE", step_type: "user_input" },
			});
			if (outcome.withTool) {
				emit({
					event: "step_update",
					step_update: {
						conversation_id: activeConv,
						step_index: 1,
						state: "ACTIVE",
						step_type: "tool",
						tool_name: "view_file",
						tool_info: { name: "view_file", parameters: { Path: "/tmp/a" } },
					},
				});
				emit({
					event: "step_update",
					step_update: {
						conversation_id: activeConv,
						step_index: 1,
						state: "DONE",
						step_type: "tool",
						tool_name: "view_file",
					},
				});
			}
			if (outcome.error) {
				emit({
					event: "result",
					result: {
						conversation_id: activeConv,
						status: "ERROR",
						response: "",
						error: outcome.error,
						finished_reason: "error",
					},
				});
			} else {
				emit({
					event: "step_update",
					step_update: {
						conversation_id: activeConv,
						step_index: 2,
						state: "DONE",
						step_type: "agent_response",
						text_delta: outcome.reply,
					},
				});
				emit({
					event: "result",
					result: {
						conversation_id: activeConv,
						status: "SUCCESS",
						response: outcome.reply,
						duration_seconds: 0.1,
						num_turns: 1,
						usage: { input_tokens: 100, output_tokens: 10, total_tokens: 110 },
					},
				});
			}
		};

		const stdin = {
			write(chunk: string | Uint8Array) {
				stdinBuf += typeof chunk === "string" ? chunk : new TextDecoder().decode(chunk);
				let nl = stdinBuf.indexOf("\n");
				while (nl >= 0) {
					const line = stdinBuf.slice(0, nl);
					stdinBuf = stdinBuf.slice(nl + 1);
					processLine(line);
					nl = stdinBuf.indexOf("\n");
				}
			},
			async flush() {},
			async end() {
				if (ended) return;
				ended = true;
				if (stdinBuf.trim()) processLine(stdinBuf);
				stdoutCtrl.close();
				resolveExit(0);
			},
		};

		return {
			pid: 8888,
			stdout,
			stderr,
			stdin,
			exited,
			kill() {
				if (!ended) {
					ended = true;
					try {
						stdoutCtrl.close();
					} catch {}
					resolveExit(143);
				}
			},
		};
	}) as unknown as SpawnFn;
}

function simpleProc(exitCode: number, stdoutText: string) {
	return {
		pid: 5555,
		stdout: new ReadableStream<Uint8Array>({
			start(c) {
				if (stdoutText) c.enqueue(new TextEncoder().encode(stdoutText));
				c.close();
			},
		}),
		stderr: new ReadableStream<Uint8Array>({
			start(c) {
				c.close();
			},
		}),
		stdin: undefined,
		exited: Promise.resolve(exitCode),
		kill() {},
	};
}

describe("AgySessionPort", () => {
	test("binds lazily, resumes --conversation across turns, isolates epochs, and streams TailFrames", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-port-"));
		const stateDir = join(home, "broker", "agy");
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir,
			gatewayHome: home,
			cwd: workspace,
			serverMode: "attached",
			spawn: makeFakeAgySpawn(invocations, (prompt, _cmd, convId) => ({
				reply: `echo(${convId}): ${prompt.slice(-20)}`,
				withTool: true,
			})),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			await client.preflight();
			await client.start();

			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true, mode: "auto", dangerouslySkipPermissions: true },
				authority,
			});

			// Bind epoch 1 (no LLM call made during bind)
			const binding1 = await port.bind({ originKey: "slack/channel/C1", epoch: 1, repo: workspace });
			expect(invocations).toHaveLength(0);

			const frames: TailFrame[] = [];
			const tail = await port.attachTail({
				sessionId: binding1.sessionId,
				brokerGeneration: client.generation,
				repo: workspace,
				onFrame: (frame) => {
					frames.push(frame);
				},
			});
			tail.beginTurn("gw-turn-1");

			let beforeWriteCalled = false;
			const res1 = await port.request({
				sessionId: binding1.sessionId,
				repo: workspace,
				text: "First message",
				systemPreamble: "SOUL: test persona",
				opRef: "gw-turn-1",
				relay: tail,
				fetchWorkerOutput: true,
				sampleContext: true,
				beforeWrite: () => {
					beforeWriteCalled = true;
				},
			});

			expect(beforeWriteCalled).toBe(true);
			expect(res1.status.status.status).toBe("terminal_ok");
			expect(res1.assistant.text).toContain("echo(agy-conv-1)");
			expect(res1.workerOutput?.status).toBe("proven");
			expect(res1.contextUsage?.tokens).toBe(110);
			expect(port.getAgyConversationId(binding1.sessionId)).toBe("agy-conv-1");

			// Verify argv flags on Turn 1 (no --conversation yet, omits --server in headless stream-json, uses --sandbox & --dangerously-skip-permissions)
			expect(invocations[0]?.cmd).not.toContain("--server");
			expect(invocations[0]?.cmd).not.toContain("--no-server");
			expect(invocations[0]?.cmd).toContain("--sandbox");
			expect(invocations[0]?.cmd).toContain("--dangerously-skip-permissions");
			expect(invocations[0]?.cmd).not.toContain("--conversation");
			expect(frames.map((f) => f.kind)).toEqual([
				"agent_start",
				"activity",
				"tool_execution_start",
				"tool_execution_end",
				"message_end",
				"agent_end",
			]);

			// Turn 2 on same session MUST pass `--conversation agy-conv-1`
			await port.setModel({ sessionId: binding1.sessionId, repo: workspace, selection: "claude-opus-5-5:high" });
			const res2 = await port.request({
				sessionId: binding1.sessionId,
				repo: workspace,
				text: "Second message",
				opRef: "gw-turn-2",
				relay: tail,
			});
			expect(res2.assistant.text).toContain("echo(agy-conv-1)");
			const secondCmd = invocations[1]?.cmd ?? [];
			const convIdx = secondCmd.indexOf("--conversation");
			expect(convIdx).toBeGreaterThan(0);
			expect(secondCmd[convIdx + 1]).toBe("agy-conv-1");
			expect(secondCmd).toContain("--model");
			expect(secondCmd).toContain("claude-opus-5-5");
			expect(secondCmd).toContain("--effort");
			expect(secondCmd).toContain("high");

			// Compaction delegates to `agy conversations compact agy-conv-1`
			const compact = await port.runCompaction({
				sessionId: binding1.sessionId,
				repo: workspace,
				originKey: "slack/channel/C1",
			});
			expect(compact.status).toBe("succeeded");
			expect(invocations[2]?.cmd.slice(1)).toEqual(["conversations", "compact", "agy-conv-1"]);

			// `/new` rotates epoch -> fresh sessionId -> no --conversation on Turn 1 of epoch 2
			store.transaction((tx) => {
				store.bindings.rotateEpoch(tx, "slack/channel/C1");
			});
			const binding2 = await port.bind({ originKey: "slack/channel/C1", epoch: 2, repo: workspace });
			expect(binding2.sessionId).not.toBe(binding1.sessionId);
			const res3 = await port.request({
				sessionId: binding2.sessionId,
				repo: workspace,
				text: "Fresh epoch",
				opRef: "gw-turn-3",
			});
			expect(res3.assistant.text).toContain("echo(agy-conv-2)");
			expect(invocations[3]?.cmd).not.toContain("--conversation");

			await tail.close();
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("stages inbound PromptImages into private temp dir with --add-dir and cleans up post-turn", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-img-"));
		const stateDir = join(home, "broker", "agy");
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		let seenImagePath: string | undefined;
		let existedDuringTurn = false;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir,
			gatewayHome: home,
			cwd: workspace,
			serverMode: "embedded",
			spawn: makeFakeAgySpawn(invocations, (prompt) => {
				const match = prompt.match(/- (\/[^\n]+\.jpg)/);
				seenImagePath = match?.[1];
				existedDuringTurn = seenImagePath ? existsSync(seenImagePath) : false;
				return { reply: "Saw image" };
			}),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			await client.preflight();
			await client.start();
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "embedded", sandbox: false },
				authority,
			});
			const binding = await port.bind({ originKey: "discord/dm/U1", epoch: 1, repo: workspace });
			const res = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "What is in this screenshot?",
				images: [{ mimeType: "image/jpeg", data: Buffer.from("fake-jpg").toString("base64") }],
				opRef: "gw-img-1",
			});
			expect(res.assistant.text).toBe("Saw image");
			expect(existedDuringTurn).toBe(true);
			expect(seenImagePath).toBeDefined();
			expect(seenImagePath ? existsSync(seenImagePath) : true).toBe(false);
			expect(invocations[0]?.cmd).toContain("--no-server");
			expect(invocations[0]?.cmd).not.toContain("--sandbox");
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("persistent stream-json worker reuses a single subprocess across turns", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-persist-"));
		const stateDir = join(home, "broker", "agy");
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir,
			gatewayHome: home,
			cwd: workspace,
			serverMode: "attached",
			spawn: makeFakeAgySpawn(invocations, (prompt, _cmd, convId) => ({
				reply: `persist(${convId}): ${prompt}`,
			})),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			await client.preflight();
			await client.start();
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", transport: "persistent" },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/U2", epoch: 1, repo: workspace });
			const r1 = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "Turn one",
				opRef: "gw-p-1",
			});
			const r2 = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "Turn two",
				opRef: "gw-p-2",
			});
			expect(r1.assistant.text).toBe("persist(agy-conv-1): Turn one");
			expect(r2.assistant.text).toBe("persist(agy-conv-1): Turn two");
			// Single persistent subprocess handled both turns!
			expect(invocations).toHaveLength(1);
			expect(invocations[0]?.stdinLines).toHaveLength(2);
			await port.close({ sessionId: binding.sessionId, repo: workspace });
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});
});
