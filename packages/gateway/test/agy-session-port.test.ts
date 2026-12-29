import { describe, expect, test } from "bun:test";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { homeLayout } from "@gajae-gateway/home";
import { GjcCliError } from "@gajae-gateway/subsession";
import { AgyClient } from "../src/orchestrator/agy-client";
import {
	type AgyProcessControl,
	type AgyProducerInspection,
	AgySessionPort,
} from "../src/orchestrator/agy-session-port";
import type { SpawnFn } from "../src/orchestrator/broker";
import { SessionRequestTimeoutError, SessionTerminalError } from "../src/orchestrator/session-port";
import type { TailFrame } from "../src/orchestrator/tail-runner";
import { Store } from "../src/store";

function stagedEntriesFor(home: string, opRef: string): string[] {
	try {
		return readdirSync(homeLayout(home).agyTempDir).filter((entry) => entry.startsWith(`${opRef}~`));
	} catch {
		return [];
	}
}

interface FakeTurnInvocation {
	readonly cmd: readonly string[];
	readonly stdinLines: string[];
	readonly cwd: string;
	readonly env?: Record<string, string>;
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
		readonly toolOutput?: string;
		/** End after emitting activity without a result event (stream/exit path). */
		readonly noResult?: boolean;
		/** Omitted `null` leaves the result without a usage field. */
		readonly totalTokens?: number | null;
	},
	lifecycle?: { readonly onEnd?: () => void },
	options: { readonly compactExitCode?: number; readonly compactStderr?: string } = {},
): SpawnFn {
	let nextConv = 1;
	return ((cmd: readonly string[], opts?: { cwd?: string }) => {
		if (cmd[1] === "--version") {
			return simpleProc(0, "agy 1.6.1\n");
		}
		if (cmd[1] === "server" && cmd[2] === "status") {
			return simpleProc(0, "Status: running\nPID: 7777\n");
		}
		if (cmd[1] === "conversations" && cmd[2] === "compact") {
			invocations.push({ cmd, stdinLines: [], cwd: opts?.cwd ?? "" });
			const exitCode = options.compactExitCode ?? 0;
			return simpleProc(
				exitCode,
				exitCode === 0 ? "Compacted\n" : "",
				exitCode === 0 ? "" : (options.compactStderr ?? ""),
			);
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
						...(outcome.toolOutput === undefined
							? {}
							: {
									tool_info: {
										name: "view_file",
										parameters: { Path: "/tmp/a" },
										output: outcome.toolOutput,
									},
								}),
					},
				});
			}
			if (outcome.noResult) return;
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
						...(outcome.totalTokens === null
							? {}
							: { usage: { input_tokens: 100, output_tokens: 10, total_tokens: outcome.totalTokens ?? 110 } }),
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
				lifecycle?.onEnd?.();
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

function simpleProc(exitCode: number, stdoutText: string, stderrText = "") {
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
				if (stderrText) c.enqueue(new TextEncoder().encode(stderrText));
				c.close();
			},
		}),
		stdin: undefined,
		exited: Promise.resolve(exitCode),
		kill() {},
	};
}

function makeSilentAgySpawn() {
	const invocations: FakeTurnInvocation[] = [];
	const releases: Array<(reply?: string) => void> = [];
	const exits: Array<(code?: number) => void> = [];
	const activities: Array<(text?: string) => void> = [];
	let nextConv = 1;
	const encoder = new TextEncoder();
	const spawn = ((cmd: readonly string[], opts?: { cwd?: string; env?: Record<string, string> }) => {
		if (cmd[1] === "--version") return simpleProc(0, "agy 1.6.1\n");
		if (cmd[1] === "server" && cmd[2] === "status") return simpleProc(0, "Status: running\nPID: 7777\n");
		const convFlagIdx = cmd.indexOf("--conversation");
		const existingConv = convFlagIdx >= 0 ? cmd[convFlagIdx + 1] : undefined;
		const convId = existingConv ?? `agy-conv-${nextConv++}`;
		const record: FakeTurnInvocation = { cmd, stdinLines: [], cwd: opts?.cwd ?? "", env: opts?.env };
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
		let finished = false;
		const emit = (obj: unknown) => {
			if (!finished) stdoutCtrl.enqueue(encoder.encode(`${JSON.stringify(obj)}\n`));
		};
		const activity = (text = "working") => {
			if (finished) return;
			emit({
				event: "step_update",
				step_update: {
					conversation_id: convId,
					step_index: 1,
					state: "ACTIVE",
					step_type: "tool",
					tool_name: "view_file",
					text_delta: text,
				},
			});
		};
		activities.push(activity);
		const exitWithoutResult = (code = 0) => {
			if (finished) return;
			finished = true;
			try {
				stdoutCtrl.close();
			} catch {}
			resolveExit(code);
		};
		exits.push(exitWithoutResult);
		const release = (reply = "released") => {
			if (finished) return;
			emit({ event: "init", conversation_id: convId, init: { model: "gemini-4-neon-low", cwd: opts?.cwd ?? "/" } });
			emit({
				event: "step_update",
				step_update: { conversation_id: convId, step_index: 0, state: "DONE", step_type: "user_input" },
			});
			emit({
				event: "step_update",
				step_update: {
					conversation_id: convId,
					step_index: 1,
					state: "DONE",
					step_type: "agent_response",
					text_delta: reply,
				},
			});
			emit({
				event: "result",
				result: {
					conversation_id: convId,
					status: "SUCCESS",
					response: reply,
					duration_seconds: 0.1,
					num_turns: 1,
					usage: { input_tokens: 100, output_tokens: 10, total_tokens: 110 },
				},
			});
			finished = true;
			try {
				stdoutCtrl.close();
			} catch {}
			resolveExit(0);
		};
		releases.push(release);
		return {
			pid: 9000 + invocations.length,
			stdout,
			stderr,
			stdin: {
				write(chunk: string | Uint8Array) {
					record.stdinLines.push(typeof chunk === "string" ? chunk : new TextDecoder().decode(chunk));
				},
				async flush() {},
				async end() {},
			},
			exited,
			kill() {
				if (finished) return;
				finished = true;
				try {
					stdoutCtrl.close();
				} catch {}
				resolveExit(143);
			},
		};
	}) as unknown as SpawnFn;
	return { spawn, invocations, releases, exits, activities };
}

interface FakeProducerState {
	identity: string;
	command: string;
	env: Map<string, string>;
	live: boolean;
}

function rewritePersistedReply(store: Store, sessionId: string, opRef: string, replyText: string): void {
	const key = `agy_op:${sessionId}:${opRef}`;
	const raw = store.core.metaGet(key);
	if (raw === undefined) throw new Error(`missing persisted operation ${key}`);
	const record = JSON.parse(raw) as Record<string, unknown>;
	record.replyText = replyText;
	store.core.metaSet(key, JSON.stringify(record));
}

function makeProcessControl(
	producers: Map<number, FakeProducerState>,
	unkillablePids: ReadonlySet<number> = new Set(),
) {
	const signals: Array<{ readonly pid: number; readonly signal: "SIGTERM" | "SIGKILL" }> = [];
	const control: AgyProcessControl = {
		async inspect(pid): Promise<AgyProducerInspection> {
			const producer = producers.get(pid);
			if (!producer?.live) return { outcome: "gone" };
			return {
				outcome: "live",
				snapshot: {
					identity: producer.identity,
					command: producer.command,
					async env(name) {
						const value = producer.env.get(name);
						return value === undefined ? { outcome: "absent" } : { outcome: "found", value };
					},
				},
			};
		},
		async kill(pid, signal) {
			signals.push({ pid, signal });
			const producer = producers.get(pid);
			if (!producer?.live) {
				const error = new Error("ESRCH") as NodeJS.ErrnoException;
				error.code = "ESRCH";
				throw error;
			}
			if (unkillablePids.has(pid)) return;
			producer.live = false;
		},
	};
	return { control, signals };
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

	test("concurrent sends sharing an opRef across sessions use distinct staging dirs and clean only their own", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-img-isolation-"));
		const workspace = join(home, "workspace");
		const observed: Array<{ readonly prompt: string; readonly path: string; readonly release: () => void }> = [];
		const encoder = new TextEncoder();
		const spawn = ((cmd: readonly string[]) => {
			if (cmd[1] === "--version") return simpleProc(0, "agy 1.6.1\n");
			if (cmd[1] === "server" && cmd[2] === "status") return simpleProc(0, "Status: running\nPID: 7777\n");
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
			const exited = new Promise<number>((resolve) => {
				resolveExit = resolve;
			});
			let finished = false;
			const finish = () => {
				if (finished) return;
				finished = true;
				try {
					stdoutCtrl.enqueue(
						encoder.encode(
							`${JSON.stringify({
								event: "result",
								result: {
									conversation_id: "agy-isolation-conv",
									status: "SUCCESS",
									response: "done",
									finished_reason: "end_turn",
								},
							})}\n`,
						),
					);
				} catch {}
				try {
					stdoutCtrl.close();
				} catch {}
				resolveExit(0);
			};
			let buffer = "";
			const processLine = (line: string) => {
				const trimmed = line.trim();
				if (!trimmed) return;
				const parsed = JSON.parse(trimmed) as { message?: { content?: string } };
				const prompt = parsed.message?.content ?? "";
				const match = prompt.match(/- (\/[^\n]+\.jpg)/);
				if (!match?.[1]) return;
				observed.push({ prompt, path: match[1], release: finish });
			};
			const stdin = {
				write(chunk: string | Uint8Array) {
					buffer += typeof chunk === "string" ? chunk : new TextDecoder().decode(chunk);
					let nl = buffer.indexOf("\n");
					while (nl >= 0) {
						processLine(buffer.slice(0, nl));
						buffer = buffer.slice(nl + 1);
						nl = buffer.indexOf("\n");
					}
				},
				async flush() {},
				async end() {
					if (buffer.trim()) processLine(buffer);
					buffer = "";
				},
			};
			return { pid: 9100, stdout, stderr, stdin, exited, kill: finish };
		}) as unknown as SpawnFn;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			serverMode: "embedded",
			spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "embedded", sandbox: false },
				authority,
			});
			const first = await port.bind({ originKey: "slack/dm/ISOLATE-A", epoch: 1, repo: workspace });
			const second = await port.bind({ originKey: "slack/dm/ISOLATE-B", epoch: 1, repo: workspace });
			const imagesFor = (marker: string) => [
				{ mimeType: "image/jpeg" as const, data: Buffer.from(marker, "utf8").toString("base64") },
			];
			await Promise.all([
				port.send({
					sessionId: first.sessionId,
					repo: workspace,
					text: "prompt-a",
					opRef: "shared-op-ref",
					images: imagesFor("image-a"),
				}),
				port.send({
					sessionId: second.sessionId,
					repo: workspace,
					text: "prompt-b",
					opRef: "shared-op-ref",
					images: imagesFor("image-b"),
				}),
			]);
			const deadline = Date.now() + 2_000;
			while (observed.length < 2 && Date.now() < deadline) await Bun.sleep(1);
			expect(observed).toHaveLength(2);
			const firstObserved = observed.find((entry) => entry.prompt.includes("prompt-a"));
			const secondObserved = observed.find((entry) => entry.prompt.includes("prompt-b"));
			expect(firstObserved).toBeDefined();
			expect(secondObserved).toBeDefined();
			if (!firstObserved || !secondObserved) return;
			expect(firstObserved.path).not.toBe(secondObserved.path);
			const firstDir = firstObserved.path.slice(0, firstObserved.path.lastIndexOf("/"));
			const secondDir = secondObserved.path.slice(0, secondObserved.path.lastIndexOf("/"));
			expect(firstDir).not.toBe(secondDir);
			expect(readFileSync(firstObserved.path, "utf8")).toBe("image-a");
			expect(readFileSync(secondObserved.path, "utf8")).toBe("image-b");

			firstObserved.release();
			const firstDoneDeadline = Date.now() + 2_000;
			while (existsSync(firstDir) && Date.now() < firstDoneDeadline) await Bun.sleep(1);
			expect(existsSync(firstDir)).toBe(false);
			expect(existsSync(secondDir)).toBe(true);
			expect(readFileSync(secondObserved.path, "utf8")).toBe("image-b");

			secondObserved.release();
			const secondDoneDeadline = Date.now() + 2_000;
			while (existsSync(secondDir) && Date.now() < secondDoneDeadline) await Bun.sleep(1);
			expect(existsSync(secondDir)).toBe(false);
			await port.close({ sessionId: first.sessionId, repo: workspace });
			await port.close({ sessionId: second.sessionId, repo: workspace });
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("close awaits a terminated per-turn child and rejects when exit cannot be confirmed", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-close-wait-"));
		const workspace = join(home, "workspace");
		const killSignals: string[] = [];
		let exited = false;
		let spawned = 0;
		let unconfirmedSpawned = 0;
		let releaseUnconfirmed: (() => void) | undefined;
		const spawn = ((cmd: readonly string[], mode: "escalates" | "unconfirmed") => {
			if (cmd[1] === "--version") return simpleProc(0, "agy 1.6.1\n");
			if (cmd[1] === "server" && cmd[2] === "status") return simpleProc(0, "Status: running\nPID: 7777\n");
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
			const exitedPromise = new Promise<number>((resolve) => {
				resolveExit = resolve;
			});
			const forceExit = () => {
				try {
					stdoutCtrl.close();
				} catch {}
				resolveExit(137);
			};
			const stdin = {
				write(_chunk: string | Uint8Array) {},
				async flush() {},
				async end() {},
			};
			const child = {
				pid: 9300,
				stdout,
				stderr,
				stdin,
				exited: exitedPromise,
				kill(signal: string) {
					killSignals.push(signal);
					if (signal === "SIGKILL" && mode === "escalates") {
						exited = true;
						forceExit();
					}
				},
			};
			if (mode === "escalates") spawned++;
			else {
				unconfirmedSpawned++;
				releaseUnconfirmed = forceExit;
			}
			return child;
		}) as unknown as (cmd: readonly string[], mode: "escalates" | "unconfirmed") => ReturnType<typeof simpleProc>;
		const makeClient = (mode: "escalates" | "unconfirmed") =>
			new AgyClient({
				executable: "/usr/local/bin/agy",
				stateDir: join(home, "broker", "agy"),
				gatewayHome: home,
				cwd: workspace,
				serverMode: "embedded",
				spawn: ((cmd: readonly string[]) => spawn(cmd, mode)) as unknown as SpawnFn,
			});
		try {
			const client = makeClient("escalates");
			const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
			const store = await Store.open(join(home, "gateway.db"), { authority });
			try {
				const port = new AgySessionPort({
					gatewayHome: home,
					workspace,
					database: store,
					client,
					config: { serverMode: "embedded", sandbox: false },
					authority,
				});
				const binding = await port.bind({ originKey: "slack/dm/CLOSE-WAIT", epoch: 1, repo: workspace });
				await port.send({ sessionId: binding.sessionId, repo: workspace, text: "wait", opRef: "gw-close-wait-1" });
				const deadline = Date.now() + 1_000;
				while (spawned === 0 && Date.now() < deadline) await Bun.sleep(1);
				expect(spawned).toBe(1);
				await port.close({ sessionId: binding.sessionId, repo: workspace });
				expect(killSignals).toEqual(["SIGTERM", "SIGKILL"]);
				expect(exited).toBe(true);
				while (await port.turnRunning({ sessionId: binding.sessionId, repo: workspace })) await Bun.sleep(1);
			} finally {
				store.close();
			}

			killSignals.length = 0;
			exited = false;
			const unconfirmedClient = makeClient("unconfirmed");
			const unconfirmedAuthority = {
				canonicalAgentDir: unconfirmedClient.agentDir,
				identity: `agy:${unconfirmedClient.agentDir}`,
			};
			const unconfirmedStore = await Store.open(join(home, "gateway2.db"), { authority: unconfirmedAuthority });
			try {
				const port = new AgySessionPort({
					gatewayHome: home,
					workspace,
					database: unconfirmedStore,
					client: unconfirmedClient,
					config: { serverMode: "embedded", sandbox: false },
					authority: unconfirmedAuthority,
				});
				const binding = await port.bind({ originKey: "slack/dm/CLOSE-STUCK", epoch: 1, repo: workspace });
				await port.send({ sessionId: binding.sessionId, repo: workspace, text: "stuck", opRef: "gw-close-stuck-1" });
				const deadline = Date.now() + 1_000;
				while (unconfirmedSpawned === 0 && Date.now() < deadline) await Bun.sleep(1);
				expect(unconfirmedSpawned).toBe(1);
				const error = await port
					.close({ sessionId: binding.sessionId, repo: workspace })
					.catch((caught: unknown) => caught);
				expect(error).toBeInstanceOf(GjcCliError);
				expect((error as GjcCliError).details).toMatchObject({ code: "termination_unconfirmed", pid: 9300 });
				expect(killSignals).toEqual(["SIGTERM", "SIGKILL"]);
				releaseUnconfirmed?.();
				while (await port.turnRunning({ sessionId: binding.sessionId, repo: workspace })) await Bun.sleep(1);
			} finally {
				unconfirmedStore.close();
			}
		} finally {
			await rm(home, { recursive: true, force: true });
		}
	}, 15_000);

	test("per-turn steer refuses definitively while a turn is active and keeps text out of later prompts", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-steer-"));
		const stateDir = join(home, "broker", "agy");
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const finishTurns: Array<() => void> = [];
		const spawn = ((cmd: readonly string[], opts?: { cwd?: string }) => {
			if (cmd[1] === "--version") return simpleProc(0, "agy 1.6.1\n");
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
			let finished = false;
			const finish = () => {
				if (finished) return;
				finished = true;
				stdoutCtrl.enqueue(
					new TextEncoder().encode(
						`${JSON.stringify({
							event: "result",
							result: {
								conversation_id: "agy-steer-conv",
								status: "SUCCESS",
								response: "finished",
								finished_reason: "end_turn",
							},
						})}\n`,
					),
				);
				stdoutCtrl.close();
				resolveExit(0);
			};
			let buffer = "";
			const stdin = {
				write(chunk: string | Uint8Array) {
					buffer += typeof chunk === "string" ? chunk : new TextDecoder().decode(chunk);
					const nl = buffer.indexOf("\n");
					if (nl >= 0) {
						record.stdinLines.push(buffer.slice(0, nl).trim());
						finishTurns.push(finish);
					}
				},
				async flush() {},
				async end() {},
			};
			return {
				pid: 8888,
				stdout,
				stderr,
				stdin,
				exited,
				kill() {
					finish();
				},
			};
		}) as unknown as SpawnFn;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir,
			gatewayHome: home,
			cwd: workspace,
			serverMode: "embedded",
			spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "embedded" },
				authority,
			});
			expect(port.supportsLiveSteer).toBe(false);
			const binding = await port.bind({ originKey: "slack/dm/STEER", epoch: 1, repo: workspace });
			const firstTurn = port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "first turn",
				opRef: "gw-steer-1",
				maxWaitMs: 2_000,
			});
			const deadline = Date.now() + 1_000;
			while (finishTurns.length === 0 && Date.now() < deadline) await Bun.sleep(5);
			expect(finishTurns).toHaveLength(1);

			let beforeWriteCalled = false;
			let steerError: unknown;
			try {
				await port.steer({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "mid-turn message",
					clientRef: "steer-ref-1",
					beforeWrite: () => {
						beforeWriteCalled = true;
					},
				});
			} catch (error) {
				steerError = error;
			}
			expect(steerError).toBeInstanceOf(GjcCliError);
			expect((steerError as GjcCliError).exitCode).toBe(0);
			expect((steerError as GjcCliError).details).toEqual({ code: "steer_refused", refused: true });
			expect(beforeWriteCalled).toBe(false);

			finishTurns.shift()?.();
			const first = await firstTurn;
			expect(first.assistant.text).toBe("finished");

			const secondTurn = port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "second turn",
				opRef: "gw-steer-2",
				maxWaitMs: 2_000,
			});
			const secondDeadline = Date.now() + 1_000;
			while (finishTurns.length === 0 && Date.now() < secondDeadline) await Bun.sleep(5);
			finishTurns.shift()?.();
			await secondTurn;
			const secondPrompt = invocations[1]?.stdinLines[0] ?? "";
			expect(secondPrompt).not.toContain("mid-turn message");
			expect(secondPrompt).toContain("second turn");
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("persistent live steer never replays a frame for the same clientRef", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-persist-steer-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		let flushCalls = 0;
		const encoder = new TextEncoder();
		let stdoutCtrl!: ReadableStreamDefaultController<Uint8Array>;
		let resolveExit!: (code: number) => void;
		const exited = new Promise<number>((resolve) => {
			resolveExit = resolve;
		});
		let processFinished = false;
		const emit = (obj: unknown) => {
			if (!processFinished) stdoutCtrl.enqueue(encoder.encode(`${JSON.stringify(obj)}\n`));
		};
		const finishTurn = (reply: string) => {
			emit({
				event: "init",
				conversation_id: "agy-persist-steer",
				init: { model: "gemini-4-neon-low", cwd: workspace },
			});
			emit({
				event: "step_update",
				step_update: {
					conversation_id: "agy-persist-steer",
					step_index: 0,
					state: "DONE",
					step_type: "user_input",
				},
			});
			emit({
				event: "step_update",
				step_update: {
					conversation_id: "agy-persist-steer",
					step_index: 1,
					state: "DONE",
					step_type: "agent_response",
					text_delta: reply,
				},
			});
			emit({
				event: "result",
				result: {
					conversation_id: "agy-persist-steer",
					status: "SUCCESS",
					response: reply,
					duration_seconds: 0.1,
					num_turns: 1,
					usage: { input_tokens: 100, output_tokens: 10, total_tokens: 110 },
				},
			});
		};
		const spawn = ((cmd: readonly string[], opts?: { cwd?: string; env?: Record<string, string> }) => {
			if (cmd[1] === "--version") return simpleProc(0, "agy 1.6.1\n");
			const record: FakeTurnInvocation = { cmd, stdinLines: [], cwd: opts?.cwd ?? "", env: opts?.env };
			invocations.push(record);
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
			return {
				pid: 8890,
				stdout,
				stderr,
				stdin: {
					write(chunk: string | Uint8Array) {
						record.stdinLines.push(typeof chunk === "string" ? chunk : new TextDecoder().decode(chunk));
					},
					async flush() {
						flushCalls++;
						if (flushCalls === 2) throw new Error("steer flush failed");
					},
					async end() {},
				},
				exited,
				kill() {
					if (processFinished) return;
					processFinished = true;
					try {
						stdoutCtrl.close();
					} catch {}
					resolveExit(143);
				},
			};
		}) as unknown as SpawnFn;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			serverMode: "attached",
			spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true, transport: "persistent" },
				authority,
			});
			expect(port.supportsLiveSteer).toBe(true);
			const binding = await port.bind({ originKey: "slack/dm/PERSIST-STEER", epoch: 1, repo: workspace });
			const turn = port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "first turn",
				opRef: "gw-persist-steer-1",
				pollMs: 5,
				maxWaitMs: 5_000,
			});
			const deadline = Date.now() + 1_000;
			while ((invocations[0]?.stdinLines.length ?? 0) < 1 && Date.now() < deadline) await Bun.sleep(1);
			expect(invocations[0]?.stdinLines).toHaveLength(1);

			let beforeWrite = 0;
			const firstError = await port
				.steer({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "mid-turn message",
					clientRef: "steer-ref-1",
					beforeWrite: () => {
						beforeWrite++;
					},
				})
				.catch((error: unknown) => error);
			expect(firstError).toBeInstanceOf(Error);
			expect((firstError as Error).message).toContain("steer flush failed");
			expect(beforeWrite).toBe(1);
			expect(invocations[0]?.stdinLines).toHaveLength(2);
			expect(invocations[0]?.stdinLines[1]).toContain("mid-turn message");

			const replayError = await port
				.steer({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "mid-turn message",
					clientRef: "steer-ref-1",
					beforeWrite: () => {
						beforeWrite++;
					},
				})
				.catch((error: unknown) => error);
			expect(replayError).toBeInstanceOf(Error);
			expect((replayError as Error).message).toContain("uncertain");
			expect(beforeWrite).toBe(1);
			expect(invocations[0]?.stdinLines).toHaveLength(2);

			await port.steer({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "another message",
				clientRef: "steer-ref-2",
			});
			expect(invocations[0]?.stdinLines).toHaveLength(3);
			await port.steer({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "another message",
				clientRef: "steer-ref-2",
			});
			expect(invocations[0]?.stdinLines).toHaveLength(3);

			finishTurn("done");
			expect((await turn).assistant.text).toBe("done");
			await port.steer({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "another message",
				clientRef: "steer-ref-2",
			});
			expect(invocations[0]?.stdinLines).toHaveLength(3);
			const afterTurnError = await port
				.steer({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "mid-turn message",
					clientRef: "steer-ref-1",
				})
				.catch((error: unknown) => error);
			expect(afterTurnError).toBeInstanceOf(Error);
			expect((afterTurnError as Error).message).toContain("uncertain");
			expect(invocations[0]?.stdinLines).toHaveLength(3);
			await port.close({ sessionId: binding.sessionId, repo: workspace });
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("persistent worker spawn failure settles the request and emits agent_failed", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-spawn-fail-"));
		const stateDir = join(home, "broker", "agy");
		const workspace = join(home, "workspace");
		const spawn = ((cmd: readonly string[]) => {
			if (cmd[1] === "--version") return simpleProc(0, "agy 1.6.1\n");
			if (cmd[1] === "server" && cmd[2] === "status") return simpleProc(0, "Status: running\nPID: 7777\n");
			if (cmd.includes("--input-format")) throw new Error("spawn agy ENOENT");
			return simpleProc(1, "");
		}) as unknown as SpawnFn;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir,
			gatewayHome: home,
			cwd: workspace,
			serverMode: "attached",
			spawn,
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
			const binding = await port.bind({ originKey: "slack/dm/SPAWN", epoch: 1, repo: workspace });
			const frames: TailFrame[] = [];
			const tail = await port.attachTail({
				sessionId: binding.sessionId,
				brokerGeneration: client.generation,
				repo: workspace,
				onFrame: (frame) => {
					frames.push(frame);
				},
			});
			let caught: unknown;
			try {
				await port.request({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "spawn should fail",
					opRef: "gw-spawn-1",
					maxWaitMs: 1_000,
				});
			} catch (error) {
				caught = error;
			}
			expect(caught).toBeInstanceOf(SessionTerminalError);
			const report = (caught as SessionTerminalError).status;
			expect(report.status.status).toBe("failed");
			expect(report.status.error?.code).toBe("agy_spawn_failed");
			expect(report.status.outcome?.phase).toBe("submission");
			expect(report.status.error?.message).toContain("spawn agy ENOENT");
			expect(frames.some((frame) => frame.kind === "agent_start")).toBe(true);
			expect(frames.some((frame) => frame.kind === "agent_failed")).toBe(true);
			await tail.close();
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

	test("model switch during an active persistent turn preserves the result and applies to the next turn", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-persist-model-busy-"));
		const workspace = join(home, "workspace");
		const fake = makeSilentAgySpawn();
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: fake.spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", transport: "persistent" },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/MODEL-BUSY", epoch: 1, repo: workspace });

			const firstRequest = port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "Turn one",
				opRef: "gw-model-busy-1",
				pollMs: 5,
				maxWaitMs: 5_000,
			});
			while ((fake.invocations[0]?.stdinLines.length ?? 0) < 1) await Bun.sleep(1);

			const set = await port.setModel({
				sessionId: binding.sessionId,
				repo: workspace,
				selection: "claude-opus-5-5:high",
			});
			expect(set.changed).toBe(true);
			await Bun.sleep(20);
			expect(await port.turnRunning({ sessionId: binding.sessionId, repo: workspace })).toBe(true);
			expect(fake.invocations).toHaveLength(1);

			fake.releases[0]?.("first reply");
			const r1 = await firstRequest;
			expect(r1.status.status.status).toBe("terminal_ok");
			expect(r1.assistant.text).toBe("first reply");

			const secondRequest = port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "Turn two",
				opRef: "gw-model-busy-2",
				pollMs: 5,
				maxWaitMs: 5_000,
			});
			while (fake.invocations.length < 2) await Bun.sleep(1);
			while ((fake.invocations[1]?.stdinLines.length ?? 0) < 1) await Bun.sleep(1);
			fake.releases[1]?.("second reply");
			const r2 = await secondRequest;
			expect(r2.status.status.status).toBe("terminal_ok");
			expect(r2.assistant.text).toBe("second reply");
			const secondCmd = fake.invocations[1]?.cmd ?? [];
			expect(secondCmd).toContain("--model");
			expect(secondCmd).toContain("claude-opus-5-5");
			expect(secondCmd).toContain("--effort");
			expect(secondCmd).toContain("high");
			expect(fake.invocations).toHaveLength(2);
			await port.close({ sessionId: binding.sessionId, repo: workspace });
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("failed idle persistent-worker retirement does not store the rejected model change", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-persist-model-retire-fail-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const baseSpawn = makeFakeAgySpawn(invocations, (prompt) => ({ reply: `reply:${prompt}` })) as unknown as (
			cmd: readonly string[],
			opts?: { readonly cwd?: string },
		) => {
			readonly pid: number;
			readonly stdout: ReadableStream<Uint8Array>;
			readonly stderr: ReadableStream<Uint8Array>;
			readonly stdin: {
				write(chunk: string | Uint8Array): void;
				flush(): Promise<void>;
				end(): Promise<void>;
			};
			readonly exited: Promise<number>;
			readonly kill: (signal: string) => void;
		};
		const killSignals: string[] = [];
		let releaseFirstExit: ((code: number) => void) | undefined;
		let wrappedFirst = false;
		const spawn = ((cmd: readonly string[], opts?: { readonly cwd?: string }) => {
			const child = baseSpawn(cmd, opts);
			if (cmd[1] !== "--input-format" || wrappedFirst) return child;
			wrappedFirst = true;
			let resolveExit!: (code: number) => void;
			const exited = new Promise<number>((resolve) => {
				resolveExit = resolve;
			});
			releaseFirstExit = (code) => resolveExit(code);
			return {
				...child,
				exited,
				stdin: { ...child.stdin, end: async () => {} },
				kill(signal: string) {
					killSignals.push(signal);
				},
			};
		}) as unknown as SpawnFn;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			serverMode: "attached",
			spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", transport: "persistent" },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/MODEL-RETIRE-FAIL", epoch: 1, repo: workspace });
			const first = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "Turn one",
				opRef: "gw-model-retire-fail-1",
			});
			expect(first.assistant.text).toBe("reply:Turn one");
			expect(invocations).toHaveLength(1);

			const error = await port
				.setModel({
					sessionId: binding.sessionId,
					repo: workspace,
					selection: "claude-opus-5-5:high",
				})
				.then(
					() => undefined,
					(caught: unknown) => caught,
				);
			releaseFirstExit?.(137);
			expect(error).toBeInstanceOf(GjcCliError);
			expect((error as GjcCliError).details).toMatchObject({ code: "termination_unconfirmed", pid: 8888 });
			expect(killSignals).toEqual(["SIGTERM", "SIGKILL"]);
			expect(store.core.metaGet(`agy_model:${binding.sessionId}`)).toBeUndefined();
			const deadline = Date.now() + 2_000;
			while (await port.turnRunning({ sessionId: binding.sessionId, repo: workspace })) {
				if (Date.now() > deadline) throw new Error("unconfirmed worker fence did not clear");
				await Bun.sleep(1);
			}

			const second = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "Turn two",
				opRef: "gw-model-retire-fail-2",
			});
			expect(second.assistant.text).toBe("reply:Turn two");
			expect(invocations).toHaveLength(2);
			expect(invocations[1]?.cmd).not.toContain("--model");
			await port.close({ sessionId: binding.sessionId, repo: workspace });
			await client.stop();
		} finally {
			releaseFirstExit?.(137);
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	}, 15_000);

	test("clearModel retires the idle persistent worker and omits --model on the next turn", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-persist-model-clear-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			serverMode: "attached",
			spawn: makeFakeAgySpawn(invocations, (prompt) => ({ reply: `reply:${prompt}` })),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", transport: "persistent" },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/MODEL-CLEAR", epoch: 1, repo: workspace });
			await port.setModel({
				sessionId: binding.sessionId,
				repo: workspace,
				selection: "claude-opus-5-5:high",
			});
			const first = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "Turn one",
				opRef: "gw-model-clear-1",
			});
			expect(first.assistant.text).toBe("reply:Turn one");
			expect(invocations[0]?.cmd).toContain("--model");
			const cleared = await port.clearModel({ sessionId: binding.sessionId, repo: workspace });
			expect(cleared.changed).toBe(true);
			expect(store.core.metaGet(`agy_model:${binding.sessionId}`)).toBeUndefined();
			const second = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "Turn two",
				opRef: "gw-model-clear-2",
			});
			expect(second.assistant.text).toBe("reply:Turn two");
			expect(invocations).toHaveLength(2);
			expect(invocations[1]?.cmd).not.toContain("--model");
			expect((await port.clearModel({ sessionId: binding.sessionId, repo: workspace })).changed).toBe(false);
			await port.close({ sessionId: binding.sessionId, repo: workspace });
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("model switch recycles an idle persistent worker immediately", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-persist-model-idle-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		let endCalls = 0;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			serverMode: "attached",
			spawn: makeFakeAgySpawn(invocations, (prompt, _cmd, convId) => ({ reply: `persist(${convId}): ${prompt}` }), {
				onEnd: () => {
					endCalls += 1;
				},
			}),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", transport: "persistent" },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/MODEL-IDLE", epoch: 1, repo: workspace });
			const r1 = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "Turn one",
				opRef: "gw-model-idle-1",
			});
			expect(r1.assistant.text).toBe("persist(agy-conv-1): Turn one");
			expect(invocations).toHaveLength(1);
			expect(endCalls).toBe(0);

			const set = await port.setModel({
				sessionId: binding.sessionId,
				repo: workspace,
				selection: "claude-opus-5-5:high",
			});
			expect(set.changed).toBe(true);
			expect(endCalls).toBe(1);

			const r2 = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "Turn two",
				opRef: "gw-model-idle-2",
			});
			expect(r2.assistant.text).toBe("persist(agy-conv-1): Turn two");
			expect(invocations).toHaveLength(2);
			const secondCmd = invocations[1]?.cmd ?? [];
			expect(secondCmd).toContain("--model");
			expect(secondCmd).toContain("claude-opus-5-5");
			expect(secondCmd).toContain("--effort");
			expect(secondCmd).toContain("high");
			await port.close({ sessionId: binding.sessionId, repo: workspace });
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("fences a per-turn child until confirmed exit after a stream error", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-stream-fence-"));
		const stateDir = join(home, "broker", "agy");
		const workspace = join(home, "workspace");
		const normalInvocations: FakeTurnInvocation[] = [];
		const normalSpawn = makeFakeAgySpawn(normalInvocations, (prompt) => ({ reply: `recovered: ${prompt}` }));
		let firstTurnSpawned = false;
		const killSignals: string[] = [];
		let resolveFirstExit!: (code: number) => void;
		const firstExit = new Promise<number>((resolve) => {
			resolveFirstExit = resolve;
		});
		const spawn = ((cmd: readonly string[], opts?: { cwd?: string; env?: Record<string, string> }) => {
			if (cmd.includes("--input-format") && !firstTurnSpawned) {
				firstTurnSpawned = true;
				let stdoutController!: ReadableStreamDefaultController<Uint8Array>;
				const stdout = new ReadableStream<Uint8Array>({
					start(controller) {
						stdoutController = controller;
					},
				});
				const stderr = new ReadableStream<Uint8Array>({
					start(controller) {
						controller.close();
					},
				});
				return {
					pid: 7777,
					stdout,
					stderr,
					stdin: {
						write() {},
						async flush() {},
						async end() {
							stdoutController.error(new Error("stdout read failed"));
						},
					},
					exited: firstExit,
					kill(signal?: string) {
						killSignals.push(signal ?? "default");
					},
				};
			}
			return (normalSpawn as unknown as (cmd: readonly string[], opts?: unknown) => unknown)(cmd, opts);
		}) as unknown as SpawnFn;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir,
			gatewayHome: home,
			cwd: workspace,
			spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/STREAM-ERR", epoch: 1, repo: workspace });
			await port.send({ sessionId: binding.sessionId, repo: workspace, text: "first turn", opRef: "gw-stream-1" });
			const deadline = Date.now() + 1_000;
			let report = await port.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-stream-1" });
			while (report.status.status !== "failed" && Date.now() < deadline) {
				await Bun.sleep(1);
				report = await port.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-stream-1" });
			}
			expect(report.status.status).toBe("failed");
			expect(report.status.error?.code).toBe("agy_stream_error");
			expect(killSignals).toContain("SIGTERM");

			const refused = await port
				.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "replacement too early",
					opRef: "gw-stream-2",
					busyWaitMs: 1,
				})
				.catch((error: unknown) => error);
			expect(refused).toBeInstanceOf(GjcCliError);
			expect((refused as GjcCliError).details).toEqual({ code: "busy", refused: true });
			expect(normalInvocations).toHaveLength(0);

			resolveFirstExit(143);
			const settledDeadline = Date.now() + 1_000;
			while (
				(await port.turnRunning({ sessionId: binding.sessionId, repo: workspace })) &&
				Date.now() < settledDeadline
			) {
				await Bun.sleep(1);
			}
			expect(await port.turnRunning({ sessionId: binding.sessionId, repo: workspace })).toBe(false);
			const recovered = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "replacement",
				opRef: "gw-stream-2",
				maxWaitMs: 1_000,
			});
			expect(recovered.status.status.status).toBe("terminal_ok");
			expect(recovered.assistant.text).toBe("recovered: replacement");
			expect(normalInvocations).toHaveLength(1);
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("keeps the session fenced after an unconfirmed per-turn error until child exit is confirmed", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-unconfirmed-per-turn-"));
		const workspace = join(home, "workspace");
		const normalInvocations: FakeTurnInvocation[] = [];
		const normalSpawn = makeFakeAgySpawn(normalInvocations, (prompt) => ({ reply: `recovered: ${prompt}` }));
		let firstTurnSpawned = false;
		const killSignals: string[] = [];
		let resolveFirstExit!: (code: number) => void;
		const firstExit = new Promise<number>((resolve) => {
			resolveFirstExit = resolve;
		});
		const spawn = ((cmd: readonly string[], opts?: { cwd?: string; env?: Record<string, string> }) => {
			if (cmd.includes("--input-format") && !firstTurnSpawned) {
				firstTurnSpawned = true;
				let stdoutController!: ReadableStreamDefaultController<Uint8Array>;
				const stdout = new ReadableStream<Uint8Array>({
					start(controller) {
						stdoutController = controller;
					},
				});
				const stderr = new ReadableStream<Uint8Array>({
					start(controller) {
						controller.close();
					},
				});
				return {
					pid: 7791,
					stdout,
					stderr,
					stdin: {
						write() {},
						async flush() {},
						async end() {
							stdoutController.error(new Error("stdout read failed"));
						},
					},
					exited: firstExit,
					kill(signal?: string) {
						killSignals.push(signal ?? "default");
					},
				};
			}
			return (normalSpawn as unknown as (cmd: readonly string[], opts?: unknown) => unknown)(cmd, opts);
		}) as unknown as SpawnFn;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/UNCONFIRMED-PER-TURN", epoch: 1, repo: workspace });
			await port.send({ sessionId: binding.sessionId, repo: workspace, text: "first turn", opRef: "gw-unconf-per-1" });
			const deadline = Date.now() + 1_000;
			let report = await port.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-unconf-per-1" });
			while (report.status.status !== "failed" && Date.now() < deadline) {
				await Bun.sleep(1);
				report = await port.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-unconf-per-1" });
			}
			expect(report.status.status).toBe("failed");
			expect(report.status.error?.code).toBe("agy_stream_error");
			expect(killSignals).toContain("SIGTERM");
			await Bun.sleep(3_300);
			const persistedRaw = store.core.metaGet(`agy_op:${binding.sessionId}:gw-unconf-per-1`);
			expect(persistedRaw).toBeDefined();
			expect(JSON.parse(persistedRaw ?? "{}").status).toBe("in_flight");

			const refused = await port
				.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "replacement too early",
					opRef: "gw-unconf-per-2",
					busyWaitMs: 1,
				})
				.catch((error: unknown) => error);
			expect(refused).toBeInstanceOf(GjcCliError);
			expect((refused as GjcCliError).details).toEqual({ code: "busy", refused: true });
			expect(normalInvocations).toHaveLength(0);

			resolveFirstExit(143);
			const settledDeadline = Date.now() + 2_000;
			let persisted: { status?: string; errorCode?: string } = {};
			while (Date.now() < settledDeadline) {
				persisted = JSON.parse(store.core.metaGet(`agy_op:${binding.sessionId}:gw-unconf-per-1`) ?? "{}");
				if (persisted.status === "failed") break;
				await Bun.sleep(5);
			}
			expect(persisted.status).toBe("failed");
			expect(persisted.errorCode).toBe("agy_stream_error");

			const recovered = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "replacement",
				opRef: "gw-unconf-per-2",
				maxWaitMs: 1_000,
			});
			expect(recovered.status.status.status).toBe("terminal_ok");
			expect(recovered.assistant.text).toBe("recovered: replacement");
			expect(normalInvocations).toHaveLength(1);
			await client.stop();
		} finally {
			resolveFirstExit(143);
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	}, 15_000);

	test("startup reconciliation fences an unconfirmed error producer instead of skipping a finalized op", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-unconfirmed-restart-"));
		const workspace = join(home, "workspace");
		const dbPath = join(home, "gateway.db");
		const normalInvocations: FakeTurnInvocation[] = [];
		const normalSpawn = makeFakeAgySpawn(normalInvocations, (prompt) => ({ reply: `recovered: ${prompt}` }));
		let firstTurnSpawned = false;
		let firstTurnEnv: Record<string, string> | undefined;
		const firstExit = new Promise<number>(() => {});
		const spawn = ((cmd: readonly string[], opts?: { cwd?: string; env?: Record<string, string> }) => {
			if (cmd.includes("--input-format") && !firstTurnSpawned) {
				firstTurnSpawned = true;
				firstTurnEnv = opts?.env;
				let stdoutController!: ReadableStreamDefaultController<Uint8Array>;
				const stdout = new ReadableStream<Uint8Array>({
					start(controller) {
						stdoutController = controller;
					},
				});
				const stderr = new ReadableStream<Uint8Array>({
					start(controller) {
						controller.close();
					},
				});
				return {
					pid: 7793,
					stdout,
					stderr,
					stdin: {
						write() {},
						async flush() {},
						async end() {
							stdoutController.error(new Error("stdout read failed"));
						},
					},
					exited: firstExit,
					kill() {},
				};
			}
			return (normalSpawn as unknown as (cmd: readonly string[], opts?: unknown) => unknown)(cmd, opts);
		}) as unknown as SpawnFn;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store1 = await Store.open(dbPath, { authority });
		let store1Closed = false;
		let store2: Store | undefined;
		try {
			const port1 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store1,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port1.bind({ originKey: "slack/dm/UNCONFIRMED-RESTART", epoch: 1, repo: workspace });
			await port1.send({ sessionId: binding.sessionId, repo: workspace, text: "first turn", opRef: "gw-unconf-r-1" });
			const deadline = Date.now() + 1_000;
			let report = await port1.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-unconf-r-1" });
			while (report.status.status !== "failed" && Date.now() < deadline) {
				await Bun.sleep(1);
				report = await port1.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-unconf-r-1" });
			}
			expect(report.status.status).toBe("failed");
			await Bun.sleep(3_300);
			const persistedRaw = store1.core.metaGet(`agy_op:${binding.sessionId}:gw-unconf-r-1`);
			expect(persistedRaw).toBeDefined();
			expect(JSON.parse(persistedRaw ?? "{}").status).toBe("in_flight");
			const token = firstTurnEnv?.GAJAEWAY_AGY_PRODUCER_TOKEN;
			expect(token).toBeDefined();
			store1.close();
			store1Closed = true;

			const producer: FakeProducerState = {
				identity: "7793:start",
				command: "/usr/local/bin/agy --input-format stream-json --output-format stream-json",
				env: new Map([["GAJAEWAY_AGY_PRODUCER_TOKEN", token ?? ""]]),
				live: true,
			};
			const producers = new Map<number, FakeProducerState>([[7793, producer]]);
			const { control, signals } = makeProcessControl(producers);
			store2 = await Store.open(dbPath, { authority });
			const port2 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store2,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
				processControl: control,
			});
			const recoveredReport = await port2.status({
				sessionId: binding.sessionId,
				repo: workspace,
				opRef: "gw-unconf-r-1",
			});
			expect(signals.map((signal) => signal.signal)).toContain("SIGTERM");
			expect(producer.live).toBe(false);
			expect(recoveredReport.status.status).toBe("failed");
			expect(recoveredReport.status.error?.code).toBe("agy_interrupted");

			const recovered = await port2.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "replacement",
				opRef: "gw-unconf-r-2",
				maxWaitMs: 1_000,
			});
			expect(recovered.status.status.status).toBe("terminal_ok");
			expect(recovered.assistant.text).toBe("recovered: replacement");
			expect(normalInvocations).toHaveLength(1);
		} finally {
			if (!store1Closed) store1.close();
			store2?.close();
			await rm(home, { recursive: true, force: true });
		}
	}, 15_000);

	test("keeps the session fenced after an unconfirmed persistent worker error", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-unconfirmed-persistent-"));
		const workspace = join(home, "workspace");
		const normalInvocations: FakeTurnInvocation[] = [];
		const normalSpawn = makeFakeAgySpawn(normalInvocations, (prompt) => ({ reply: `recovered: ${prompt}` }));
		let firstTurnSpawned = false;
		const killSignals: string[] = [];
		let resolveFirstExit!: (code: number) => void;
		const firstExit = new Promise<number>((resolve) => {
			resolveFirstExit = resolve;
		});
		const spawn = ((cmd: readonly string[], opts?: { cwd?: string; env?: Record<string, string> }) => {
			if (cmd.includes("--input-format") && !firstTurnSpawned) {
				firstTurnSpawned = true;
				let stdoutController!: ReadableStreamDefaultController<Uint8Array>;
				const stdout = new ReadableStream<Uint8Array>({
					start(controller) {
						stdoutController = controller;
					},
				});
				const stderr = new ReadableStream<Uint8Array>({
					start(controller) {
						controller.close();
					},
				});
				return {
					pid: 7794,
					stdout,
					stderr,
					stdin: {
						write() {
							stdoutController.error(new Error("persistent stdout failed"));
						},
						async flush() {},
						async end() {},
					},
					exited: firstExit,
					kill(signal?: string) {
						killSignals.push(signal ?? "default");
					},
				};
			}
			return (normalSpawn as unknown as (cmd: readonly string[], opts?: unknown) => unknown)(cmd, opts);
		}) as unknown as SpawnFn;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true, transport: "persistent" },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/UNCONFIRMED-PERSIST", epoch: 1, repo: workspace });
			await port.send({ sessionId: binding.sessionId, repo: workspace, text: "first turn", opRef: "gw-unconf-p-1" });
			const deadline = Date.now() + 5_000;
			let report = await port.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-unconf-p-1" });
			while (report.status.status !== "failed" && Date.now() < deadline) {
				await Bun.sleep(5);
				report = await port.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-unconf-p-1" });
			}
			expect(report.status.status).toBe("failed");
			expect(report.status.error?.code).toBe("agy_worker_exited");
			expect(killSignals).toContain("SIGTERM");
			await Bun.sleep(200);
			const persistedRaw = store.core.metaGet(`agy_op:${binding.sessionId}:gw-unconf-p-1`);
			expect(persistedRaw).toBeDefined();
			expect(JSON.parse(persistedRaw ?? "{}").status).toBe("in_flight");
			const refused = await port
				.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "replacement too early",
					opRef: "gw-unconf-p-2",
					busyWaitMs: 1,
				})
				.catch((error: unknown) => error);
			expect(refused).toBeInstanceOf(GjcCliError);
			expect((refused as GjcCliError).details).toEqual({ code: "busy", refused: true });
			expect(normalInvocations).toHaveLength(0);

			resolveFirstExit(143);
			const settledDeadline = Date.now() + 2_000;
			let persisted: { status?: string; errorCode?: string } = {};
			while (Date.now() < settledDeadline) {
				persisted = JSON.parse(store.core.metaGet(`agy_op:${binding.sessionId}:gw-unconf-p-1`) ?? "{}");
				if (persisted.status === "failed") break;
				await Bun.sleep(5);
			}
			expect(persisted.status).toBe("failed");
			expect(persisted.errorCode).toBe("agy_worker_exited");
			const recovered = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "replacement",
				opRef: "gw-unconf-p-2",
				maxWaitMs: 1_000,
			});
			expect(recovered.status.status.status).toBe("terminal_ok");
			expect(recovered.assistant.text).toBe("recovered: replacement");
			expect(normalInvocations).toHaveLength(1);
			await client.stop();
		} finally {
			resolveFirstExit(143);
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	}, 15_000);

	test("close rejects an unconfirmed persistent worker exit and keeps the session fenced until exit", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-close-persistent-"));
		const workspace = join(home, "workspace");
		const killSignals: string[] = [];
		let resolveExit!: (code: number) => void;
		const exited = new Promise<number>((resolve) => {
			resolveExit = resolve;
		});
		let spawned = 0;
		const spawn = ((cmd: readonly string[]) => {
			if (cmd[1] === "--version") return simpleProc(0, "agy 1.6.1\n");
			if (cmd[1] === "server" && cmd[2] === "status") return simpleProc(0, "Status: running\nPID: 7777\n");
			spawned += 1;
			let stdoutController!: ReadableStreamDefaultController<Uint8Array>;
			const stdout = new ReadableStream<Uint8Array>({
				start(controller) {
					stdoutController = controller;
				},
			});
			const stderr = new ReadableStream<Uint8Array>({
				start(controller) {
					controller.close();
				},
			});
			return {
				pid: 7795,
				stdout,
				stderr,
				stdin: {
					write() {
						stdoutController.enqueue(
							new TextEncoder().encode(
								`${JSON.stringify({
									event: "result",
									result: {
										conversation_id: "agy-conv-7795",
										status: "SUCCESS",
										response: "idle done",
										duration_seconds: 0.1,
										num_turns: 1,
										usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
									},
								})}\n`,
							),
						);
					},
					async flush() {},
					async end() {},
				},
				exited,
				kill(signal?: string) {
					killSignals.push(signal ?? "default");
				},
			};
		}) as unknown as SpawnFn;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true, transport: "persistent" },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/CLOSE-PERSISTENT", epoch: 1, repo: workspace });
			await port.send({ sessionId: binding.sessionId, repo: workspace, text: "turn", opRef: "gw-close-p-1" });
			const deadline = Date.now() + 1_000;
			let report = await port.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-close-p-1" });
			while (report.status.status !== "terminal_ok" && Date.now() < deadline) {
				await Bun.sleep(5);
				report = await port.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-close-p-1" });
			}
			expect(report.status.status).toBe("terminal_ok");
			expect(spawned).toBe(1);
			const closeError = await port
				.close({ sessionId: binding.sessionId, repo: workspace })
				.catch((error: unknown) => error);
			expect(closeError).toBeInstanceOf(GjcCliError);
			expect((closeError as GjcCliError).details).toMatchObject({ code: "termination_unconfirmed", pid: 7795 });
			expect(killSignals).toEqual(["SIGTERM", "SIGKILL"]);
			const persistedRaw = store.core.metaGet(`agy_op:${binding.sessionId}:gw-close-p-1`);
			expect(JSON.parse(persistedRaw ?? "{}")).toMatchObject({
				status: "terminal_ok",
				terminationUnconfirmed: true,
			});
			const refused = await port
				.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "replacement too early",
					opRef: "gw-close-p-2",
					busyWaitMs: 1,
				})
				.catch((error: unknown) => error);
			expect(refused).toBeInstanceOf(GjcCliError);
			expect((refused as GjcCliError).details).toEqual({ code: "busy", refused: true });

			resolveExit(143);
			const settledDeadline = Date.now() + 1_000;
			let persisted: { status?: string; terminationUnconfirmed?: boolean } = {};
			while (Date.now() < settledDeadline) {
				persisted = JSON.parse(store.core.metaGet(`agy_op:${binding.sessionId}:gw-close-p-1`) ?? "{}");
				if (persisted.terminationUnconfirmed === undefined) break;
				await Bun.sleep(5);
			}
			expect(persisted.status).toBe("terminal_ok");
			expect(persisted.terminationUnconfirmed).toBeUndefined();
			await port.close({ sessionId: binding.sessionId, repo: workspace });
		} finally {
			resolveExit(143);
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	}, 15_000);

	test("persistent worker retires and confirms child exit before releasing an active turn", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-persist-exit-fence-"));
		const workspace = join(home, "workspace");
		const normalInvocations: FakeTurnInvocation[] = [];
		const normalSpawn = makeFakeAgySpawn(normalInvocations, (prompt) => ({ reply: `recovered: ${prompt}` }));
		let firstTurnSpawned = false;
		const killSignals: string[] = [];
		let resolveFirstExit!: (code: number) => void;
		const firstExit = new Promise<number>((resolve) => {
			resolveFirstExit = resolve;
		});
		const spawn = ((cmd: readonly string[], opts?: { cwd?: string; env?: Record<string, string> }) => {
			if (cmd.includes("--input-format") && !firstTurnSpawned) {
				firstTurnSpawned = true;
				let stdoutController!: ReadableStreamDefaultController<Uint8Array>;
				const stdout = new ReadableStream<Uint8Array>({
					start(controller) {
						stdoutController = controller;
					},
				});
				const stderr = new ReadableStream<Uint8Array>({
					start(controller) {
						controller.close();
					},
				});
				return {
					pid: 7778,
					stdout,
					stderr,
					stdin: {
						write() {
							stdoutController.error(new Error("stdout read failed"));
						},
						async flush() {},
						async end() {},
					},
					exited: firstExit,
					kill(signal?: string) {
						killSignals.push(signal ?? "default");
					},
				};
			}
			return (normalSpawn as unknown as (cmd: readonly string[], opts?: unknown) => unknown)(cmd, opts);
		}) as unknown as SpawnFn;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true, transport: "persistent" },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/PERSIST-EXIT-FENCE", epoch: 1, repo: workspace });
			await port.send({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "first turn",
				opRef: "gw-persist-exit-1",
			});
			const killDeadline = Date.now() + 1_000;
			while (!killSignals.includes("SIGTERM") && Date.now() < killDeadline) await Bun.sleep(1);
			expect(killSignals).toContain("SIGTERM");
			const report = await port.status({
				sessionId: binding.sessionId,
				repo: workspace,
				opRef: "gw-persist-exit-1",
			});
			expect(report.status.status).toBe("in_flight");
			expect(await port.turnRunning({ sessionId: binding.sessionId, repo: workspace })).toBe(true);

			const refused = await port
				.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "replacement too early",
					opRef: "gw-persist-exit-2",
					busyWaitMs: 1,
				})
				.catch((error: unknown) => error);
			expect(refused).toBeInstanceOf(GjcCliError);
			expect((refused as GjcCliError).details).toEqual({ code: "busy", refused: true });
			expect(normalInvocations).toHaveLength(0);

			resolveFirstExit(143);
			const settledDeadline = Date.now() + 1_000;
			while (
				(await port.turnRunning({ sessionId: binding.sessionId, repo: workspace })) &&
				Date.now() < settledDeadline
			) {
				await Bun.sleep(1);
			}
			expect(await port.turnRunning({ sessionId: binding.sessionId, repo: workspace })).toBe(false);
			const failed = await port.status({
				sessionId: binding.sessionId,
				repo: workspace,
				opRef: "gw-persist-exit-1",
			});
			expect(failed.status.status).toBe("failed");
			expect(failed.status.error?.code).toBe("agy_worker_exited");

			const recovered = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "replacement",
				opRef: "gw-persist-exit-2",
				maxWaitMs: 1_000,
			});
			expect(recovered.status.status.status).toBe("terminal_ok");
			expect(recovered.assistant.text).toBe("recovered: replacement");
			expect(normalInvocations).toHaveLength(1);
			await port.close({ sessionId: binding.sessionId, repo: workspace });
			await client.stop();
		} finally {
			resolveFirstExit(143);
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("persistent worker retires and confirms exit after a failed prompt write", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-persist-write-fence-"));
		const workspace = join(home, "workspace");
		const normalInvocations: FakeTurnInvocation[] = [];
		const normalSpawn = makeFakeAgySpawn(normalInvocations, (prompt) => ({ reply: `recovered: ${prompt}` }));
		let firstTurnSpawned = false;
		const killSignals: string[] = [];
		let resolveFirstExit!: (code: number) => void;
		const firstExit = new Promise<number>((resolve) => {
			resolveFirstExit = resolve;
		});
		let firstStdoutController!: ReadableStreamDefaultController<Uint8Array>;
		const spawn = ((cmd: readonly string[], opts?: { cwd?: string; env?: Record<string, string> }) => {
			if (cmd.includes("--input-format") && !firstTurnSpawned) {
				firstTurnSpawned = true;
				const stdout = new ReadableStream<Uint8Array>({
					start(controller) {
						firstStdoutController = controller;
					},
				});
				const stderr = new ReadableStream<Uint8Array>({
					start(controller) {
						controller.close();
					},
				});
				return {
					pid: 7779,
					stdout,
					stderr,
					stdin: {
						write() {},
						async flush() {
							throw new Error("prompt flush failed");
						},
						async end() {},
					},
					exited: firstExit,
					kill(signal?: string) {
						killSignals.push(signal ?? "default");
					},
				};
			}
			return (normalSpawn as unknown as (cmd: readonly string[], opts?: unknown) => unknown)(cmd, opts);
		}) as unknown as SpawnFn;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true, transport: "persistent" },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/PERSIST-WRITE-FENCE", epoch: 1, repo: workspace });
			await port.send({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "first turn",
				opRef: "gw-persist-write-1",
			});
			const failedDeadline = Date.now() + 1_000;
			let report = await port.status({
				sessionId: binding.sessionId,
				repo: workspace,
				opRef: "gw-persist-write-1",
			});
			while (report.status.status !== "failed" && Date.now() < failedDeadline) {
				await Bun.sleep(1);
				report = await port.status({
					sessionId: binding.sessionId,
					repo: workspace,
					opRef: "gw-persist-write-1",
				});
			}
			expect(report.status.status).toBe("failed");
			expect(report.status.error?.code).toBe("agy_persistent_write_failed");
			expect(killSignals).toContain("SIGTERM");

			// Late output from the failed producer must not be attributed to the failed operation.
			firstStdoutController.enqueue(
				new TextEncoder().encode(
					`${JSON.stringify({
						event: "result",
						result: {
							conversation_id: "agy-conv-1",
							status: "SUCCESS",
							response: "late old reply",
							duration_seconds: 0.1,
							num_turns: 1,
							usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
						},
					})}\n`,
				),
			);
			await Bun.sleep(10);
			const stillFailed = await port.status({
				sessionId: binding.sessionId,
				repo: workspace,
				opRef: "gw-persist-write-1",
			});
			expect(stillFailed.status.status).toBe("failed");
			expect(stillFailed.status.error?.code).toBe("agy_persistent_write_failed");
			expect(await port.turnRunning({ sessionId: binding.sessionId, repo: workspace })).toBe(true);

			const refused = await port
				.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "replacement too early",
					opRef: "gw-persist-write-2",
					busyWaitMs: 1,
				})
				.catch((error: unknown) => error);
			expect(refused).toBeInstanceOf(GjcCliError);
			expect((refused as GjcCliError).details).toEqual({ code: "busy", refused: true });
			expect(normalInvocations).toHaveLength(0);

			resolveFirstExit(143);
			const settledDeadline = Date.now() + 1_000;
			while (
				(await port.turnRunning({ sessionId: binding.sessionId, repo: workspace })) &&
				Date.now() < settledDeadline
			) {
				await Bun.sleep(1);
			}
			expect(await port.turnRunning({ sessionId: binding.sessionId, repo: workspace })).toBe(false);
			const recovered = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "replacement",
				opRef: "gw-persist-write-2",
				maxWaitMs: 1_000,
			});
			expect(recovered.status.status.status).toBe("terminal_ok");
			expect(recovered.assistant.text).toBe("recovered: replacement");
			expect(normalInvocations).toHaveLength(1);
			await port.close({ sessionId: binding.sessionId, repo: workspace });
			await client.stop();
		} finally {
			resolveFirstExit(143);
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("persistent worker drains stderr concurrently so diagnostics cannot stall turns", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-persist-stderr-"));
		const stateDir = join(home, "broker", "agy");
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		let stderrPulls = 0;
		let resolveStderrConsumed: (() => void) | undefined;
		const stderrConsumed = new Promise<void>((resolve) => {
			resolveStderrConsumed = resolve;
		});
		const encoder = new TextEncoder();
		const spawn = ((cmd: readonly string[], opts?: { cwd?: string }) => {
			if (cmd[1] === "--version") return simpleProc(0, "agy 1.6.1\n");
			if (cmd[1] === "server" && cmd[2] === "status") return simpleProc(0, "Status: running\nPID: 7777\n");
			const record: FakeTurnInvocation = { cmd, stdinLines: [], cwd: opts?.cwd ?? "" };
			invocations.push(record);
			let stdoutCtrl!: ReadableStreamDefaultController<Uint8Array>;
			const stdout = new ReadableStream<Uint8Array>({
				start(controller) {
					stdoutCtrl = controller;
				},
			});
			let stderrCtrl!: ReadableStreamDefaultController<Uint8Array>;
			const stderr = new ReadableStream<Uint8Array>(
				{
					start(controller) {
						stderrCtrl = controller;
					},
					pull(controller) {
						stderrPulls += 1;
						if (stderrPulls > 4) {
							controller.close();
							return;
						}
						if (stderrPulls === 1) resolveStderrConsumed?.();
						controller.enqueue(encoder.encode(`${"diag ".repeat(2048)}\n`));
					},
				},
				new CountQueuingStrategy({ highWaterMark: 0 }),
			);
			let resolveExit!: (code: number) => void;
			const exited = new Promise<number>((res) => {
				resolveExit = res;
			});
			let closed = false;
			const closeProcess = () => {
				if (closed) return;
				closed = true;
				try {
					stdoutCtrl.close();
				} catch {}
				try {
					stderrCtrl.close();
				} catch {}
				resolveExit(0);
			};
			const handleLine = (line: string) => {
				const trimmed = line.trim();
				if (!trimmed) return;
				record.stdinLines.push(trimmed);
				const parsed = JSON.parse(trimmed) as { message?: { content?: string } };
				const prompt = parsed.message?.content ?? "";
				void stderrConsumed.then(() => {
					if (closed) return;
					const emit = (obj: unknown) => {
						stdoutCtrl.enqueue(encoder.encode(`${JSON.stringify(obj)}\n`));
					};
					emit({
						event: "init",
						conversation_id: "agy-stderr-conv",
						init: { model: "gemini-4-neon-low", cwd: workspace },
					});
					emit({
						event: "step_update",
						step_update: {
							conversation_id: "agy-stderr-conv",
							step_index: 0,
							state: "DONE",
							step_type: "agent_response",
							text_delta: `drained: ${prompt}`,
						},
					});
					emit({
						event: "result",
						result: {
							conversation_id: "agy-stderr-conv",
							status: "SUCCESS",
							response: `drained: ${prompt}`,
							finished_reason: "end_turn",
						},
					});
				});
			};
			let buffer = "";
			const stdin = {
				write(chunk: string | Uint8Array) {
					buffer += typeof chunk === "string" ? chunk : new TextDecoder().decode(chunk);
					let nl = buffer.indexOf("\n");
					while (nl >= 0) {
						const line = buffer.slice(0, nl);
						buffer = buffer.slice(nl + 1);
						handleLine(line);
						nl = buffer.indexOf("\n");
					}
				},
				async flush() {},
				async end() {
					closeProcess();
				},
			};
			return {
				pid: 8888,
				stdout,
				stderr,
				stdin,
				exited,
				kill() {
					closeProcess();
				},
			};
		}) as unknown as SpawnFn;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir,
			gatewayHome: home,
			cwd: workspace,
			serverMode: "attached",
			spawn,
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
			const binding = await port.bind({ originKey: "slack/dm/STDERR", epoch: 1, repo: workspace });
			const r1 = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "Turn one",
				opRef: "gw-stderr-1",
				maxWaitMs: 1_000,
			});
			const r2 = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "Turn two",
				opRef: "gw-stderr-2",
				maxWaitMs: 1_000,
			});
			expect(r1.assistant.text).toBe("drained: Turn one");
			expect(r2.assistant.text).toBe("drained: Turn two");
			expect(stderrPulls).toBeGreaterThan(0);
			expect(invocations).toHaveLength(1);
			await port.close({ sessionId: binding.sessionId, repo: workspace });
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("persistent worker routes each turn's frames and lifecycle to that turn's relay", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-persist-relay-"));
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
			const binding = await port.bind({ originKey: "slack/dm/RELAY", epoch: 1, repo: workspace });
			const tail1Frames: TailFrame[] = [];
			const tail1 = await port.attachTail({
				sessionId: binding.sessionId,
				brokerGeneration: client.generation,
				repo: workspace,
				onFrame: (frame) => {
					tail1Frames.push(frame);
				},
			});
			const tail2Frames: TailFrame[] = [];
			const tail2 = await port.attachTail({
				sessionId: binding.sessionId,
				brokerGeneration: client.generation,
				repo: workspace,
				onFrame: (frame) => {
					tail2Frames.push(frame);
				},
			});

			tail1.beginTurn("gw-relay-1");
			const r1 = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "Turn one",
				opRef: "gw-relay-1",
				relay: tail1,
			});
			const tail1AfterFirstTurn = tail1Frames.length;
			expect(r1.assistant.text).toBe("persist(agy-conv-1): Turn one");
			expect(tail1Frames.some((frame) => frame.kind === "agent_end")).toBe(true);
			expect(tail2Frames).toHaveLength(0);

			tail2.beginTurn("gw-relay-2");
			const r2 = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "Turn two",
				opRef: "gw-relay-2",
				relay: tail2,
			});
			expect(r2.assistant.text).toBe("persist(agy-conv-1): Turn two");
			expect(tail2Frames.some((frame) => frame.kind === "agent_start")).toBe(true);
			expect(tail2Frames.some((frame) => frame.kind === "agent_end")).toBe(true);
			expect(
				tail2Frames.some(
					(frame) => frame.kind === "message_end" && frame.assistantText === "persist(agy-conv-1): Turn two",
				),
			).toBe(true);
			expect(tail1Frames.slice(tail1AfterFirstTurn)).toHaveLength(0);
			expect(invocations).toHaveLength(1);
			await tail1.close();
			await tail2.close();
			await port.close({ sessionId: binding.sessionId, repo: workspace });
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("rejects an already-expired submission deadline before acceptance", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-deadline-idle-"));
		const workspace = join(home, "workspace");
		const clock = { now: 1_000 };
		const fake = makeSilentAgySpawn();
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: fake.spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
				now: () => clock.now,
			});
			const binding = await port.bind({ originKey: "slack/dm/EXPIRED", epoch: 1, repo: workspace });
			let beforeWrite = 0;
			const error = await port
				.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "too late",
					opRef: "gw-expired-idle",
					sendDeadlineAtMs: 1_000,
					beforeWrite: () => {
						beforeWrite++;
					},
				})
				.catch((caught: unknown) => caught);
			expect(error).toBeInstanceOf(GjcCliError);
			expect((error as GjcCliError).details).toMatchObject({ code: "submission_deadline_expired", refused: true });
			expect((error as Error).message).toMatch(/deadline/);
			expect(beforeWrite).toBe(0);
			expect(fake.invocations).toHaveLength(0);
			const status = await port.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-expired-idle" });
			expect(status.status.status).toBe("unknown");
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("rechecks the submission deadline after asynchronous image staging", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-deadline-stage-"));
		const workspace = join(home, "workspace");
		const clock = { now: 1_000 };
		const fake = makeSilentAgySpawn();
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: fake.spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
				now: () => clock.now,
			});
			const binding = await port.bind({ originKey: "slack/dm/STAGE", epoch: 1, repo: workspace });
			let beforeWrite = 0;
			queueMicrotask(() => {
				clock.now = 2_000;
			});
			const error = await port
				.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "stage image",
					opRef: "gw-expired-stage",
					images: [{ mimeType: "image/jpeg", data: Buffer.from("fake-jpg").toString("base64") }],
					sendDeadlineAtMs: 1_500,
					beforeWrite: () => {
						beforeWrite++;
					},
				})
				.catch((caught: unknown) => caught);
			expect(error).toBeInstanceOf(GjcCliError);
			expect((error as GjcCliError).details).toMatchObject({ code: "submission_deadline_expired", refused: true });
			expect(beforeWrite).toBe(0);
			expect(fake.invocations).toHaveLength(0);
			expect(stagedEntriesFor(home, "gw-expired-stage")).toEqual([]);
			const status = await port.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-expired-stage" });
			expect(status.status.status).toBe("unknown");
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("rechecks the submission deadline after waiting for an active turn to become idle", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-deadline-wait-"));
		const workspace = join(home, "workspace");
		const clock = { now: 1_000 };
		const fake = makeSilentAgySpawn();
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: fake.spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		let bindingId = "";
		let port!: AgySessionPort;
		try {
			port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
				now: () => clock.now,
				sleep: async () => {
					clock.now = 2_000;
					fake.releases[0]?.("first done");
					while (await port.turnRunning({ sessionId: bindingId, repo: workspace })) await Bun.sleep(1);
				},
			});
			const binding = await port.bind({ originKey: "slack/dm/WAIT", epoch: 1, repo: workspace });
			bindingId = binding.sessionId;
			await port.send({ sessionId: binding.sessionId, repo: workspace, text: "first", opRef: "gw-wait-1" });
			while (!(await port.turnRunning({ sessionId: binding.sessionId, repo: workspace }))) await Bun.sleep(1);
			let beforeWrite = 0;
			const error = await port
				.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "second",
					opRef: "gw-wait-2",
					sendDeadlineAtMs: 1_500,
					beforeWrite: () => {
						beforeWrite++;
					},
				})
				.catch((caught: unknown) => caught);
			expect(error).toBeInstanceOf(GjcCliError);
			expect((error as GjcCliError).details).toMatchObject({ code: "submission_deadline_expired", refused: true });
			expect(beforeWrite).toBe(0);
			expect(fake.invocations).toHaveLength(1);
			const first = await port.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-wait-1" });
			expect(first.status.status).toBe("terminal_ok");
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	for (const transport of ["per-turn", "persistent"] as const) {
		test(`request wait renews the inactivity lease on ${transport} turn activity`, async () => {
			const home = await mkdtemp(join(tmpdir(), `gajaeway-agy-lease-${transport}-`));
			const workspace = join(home, "workspace");
			const clock = { now: 0 };
			const fake = makeSilentAgySpawn();
			const client = new AgyClient({
				executable: "/usr/local/bin/agy",
				stateDir: join(home, "broker", "agy"),
				gatewayHome: home,
				cwd: workspace,
				spawn: fake.spawn,
			});
			const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
			const store = await Store.open(join(home, "gateway.db"), { authority });
			try {
				let slept = 0;
				const port = new AgySessionPort({
					gatewayHome: home,
					workspace,
					database: store,
					client,
					config: { serverMode: "attached", sandbox: true, transport },
					authority,
					now: () => clock.now,
					sleep: async (ms) => {
						clock.now += ms;
						slept += 1;
						if (clock.now < 80) {
							fake.activities[0]?.();
						} else if (clock.now >= 80) {
							fake.releases[0]?.("long work finished");
						}
						await Bun.sleep(1);
					},
				});
				const binding = await port.bind({ originKey: "slack/dm/LEASE", epoch: 1, repo: workspace });
				const result = await port.request({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "long work",
					opRef: "gw-lease-1",
					waitTimeoutMs: 30,
					maxWaitMs: 500,
					pollMs: 10,
				});
				expect(result.status.status.status).toBe("terminal_ok");
				expect(result.assistant.text).toBe("long work finished");
				expect(clock.now).toBeGreaterThanOrEqual(80);
				expect(slept).toBeGreaterThan(3);
				await port.close({ sessionId: binding.sessionId, repo: workspace });
				await client.stop();
			} finally {
				store.close();
				await rm(home, { recursive: true, force: true });
			}
		});
	}

	test("request wait still enforces maxWaitMs despite renewed activity", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-lease-cap-"));
		const workspace = join(home, "workspace");
		const clock = { now: 0 };
		const fake = makeSilentAgySpawn();
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: fake.spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
				now: () => clock.now,
				sleep: async (ms) => {
					clock.now += ms;
					fake.activities[0]?.();
					await Bun.sleep(1);
				},
			});
			const binding = await port.bind({ originKey: "slack/dm/LEASE-CAP", epoch: 1, repo: workspace });
			const failure = await port
				.request({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "endless work",
					opRef: "gw-lease-cap-1",
					waitTimeoutMs: 30,
					maxWaitMs: 60,
					pollMs: 10,
				})
				.catch((error: unknown) => error);
			expect(failure).toBeInstanceOf(SessionRequestTimeoutError);
			expect(clock.now).toBe(60);
			fake.releases[0]?.("finished after timeout");
			const deadline = Date.now() + 1_000;
			let report = await port.status({
				sessionId: binding.sessionId,
				repo: workspace,
				opRef: "gw-lease-cap-1",
			});
			while (report.status.status !== "terminal_ok" && Date.now() < deadline) {
				await Bun.sleep(1);
				report = await port.status({
					sessionId: binding.sessionId,
					repo: workspace,
					opRef: "gw-lease-cap-1",
				});
			}
			expect(report.status.status).toBe("terminal_ok");
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("request maxWaitMs bounds busy submission waiting before acceptance", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-req-busy-"));
		const workspace = join(home, "workspace");
		const clock = { now: 1_000 };
		const fake = makeSilentAgySpawn();
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: fake.spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
				now: () => clock.now,
				sleep: async (ms) => {
					clock.now += ms;
					await Bun.sleep(0);
				},
			});
			const binding = await port.bind({ originKey: "slack/dm/REQ-BUSY", epoch: 1, repo: workspace });
			await port.send({ sessionId: binding.sessionId, repo: workspace, text: "first", opRef: "gw-req-busy-1" });
			while (!(await port.turnRunning({ sessionId: binding.sessionId, repo: workspace }))) await Bun.sleep(1);

			const failure = await port
				.request({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "second",
					opRef: "gw-req-busy-2",
					maxWaitMs: 50,
					pollMs: 10,
				})
				.catch((error: unknown) => error);
			expect(failure).toBeInstanceOf(SessionRequestTimeoutError);
			expect(clock.now).toBe(1_050);
			expect(fake.invocations).toHaveLength(1);
			const status = await port.status({
				sessionId: binding.sessionId,
				repo: workspace,
				opRef: "gw-req-busy-2",
			});
			expect(status.status.status).toBe("unknown");
			fake.releases[0]?.("first done");
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("request maxWaitMs bounds image staging submission waiting", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-req-stage-"));
		const workspace = join(home, "workspace");
		const clock = { now: 1_000 };
		const fake = makeSilentAgySpawn();
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: fake.spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
				now: () => clock.now,
			});
			const binding = await port.bind({ originKey: "slack/dm/REQ-STAGE", epoch: 1, repo: workspace });
			queueMicrotask(() => {
				clock.now = 2_000;
			});
			const failure = await port
				.request({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "stage image",
					opRef: "gw-req-stage-1",
					images: [{ mimeType: "image/jpeg", data: Buffer.from("fake-jpg").toString("base64") }],
					maxWaitMs: 50,
				})
				.catch((error: unknown) => error);
			expect(failure).toBeInstanceOf(SessionRequestTimeoutError);
			expect(fake.invocations).toHaveLength(0);
			expect(stagedEntriesFor(home, "gw-req-stage-1")).toEqual([]);
			const status = await port.status({
				sessionId: binding.sessionId,
				repo: workspace,
				opRef: "gw-req-stage-1",
			});
			expect(status.status.status).toBe("unknown");
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("persists accepted operations before submission and reconciles them as failed after restart", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-restart-"));
		const workspace = join(home, "workspace");
		const dbPath = join(home, "gateway.db");
		const clock = { now: 1_000 };
		const fake = makeSilentAgySpawn();
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: fake.spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store1 = await Store.open(dbPath, { authority });
		let store1Closed = false;
		let store2: Store | undefined;
		try {
			const port1 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store1,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
				now: () => clock.now,
			});
			const binding = await port1.bind({ originKey: "slack/dm/RESTART", epoch: 1, repo: workspace });
			const receipt = await port1.send({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "interrupted turn",
				opRef: "gw-restart-1",
			});
			while (!(await port1.turnRunning({ sessionId: binding.sessionId, repo: workspace }))) await Bun.sleep(1);
			const before = await port1.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-restart-1" });
			expect(before.status.status).toBe("in_flight");
			store1.close();
			store1Closed = true;

			store2 = await Store.open(dbPath, { authority });
			const port2 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store2,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
				now: () => clock.now,
			});
			const report = await port2.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-restart-1" });
			expect(report.status.status).toBe("failed");
			expect(report.status.commandId).toBe(receipt.commandId);
			expect(report.status.turnId).toBe(receipt.turnId);
			expect(report.status.error?.code).toBe("agy_interrupted");
			expect(report.summaryCompleted).toBe(true);
			const output = await port2.fetchWorkerOutput({
				sessionId: binding.sessionId,
				repo: workspace,
				opRef: "gw-restart-1",
				notBeforeMs: receipt.acceptedAt ? Date.parse(receipt.acceptedAt) : 0,
			});
			expect(output).toMatchObject({ status: "unavailable", code: "output_unavailable", definitiveLoss: true });
			const replay = await port2.send({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "interrupted turn",
				opRef: "gw-restart-1",
			});
			expect(replay.commandId).toBe(receipt.commandId);
			expect(replay.turnId).toBe(receipt.turnId);
			expect(fake.invocations).toHaveLength(1);
		} finally {
			if (!store1Closed) store1.close();
			store2?.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	for (const transport of ["per-turn", "persistent"] as const) {
		test(`bounds terminal agy operation caches and falls back to persisted records (${transport})`, async () => {
			const home = await mkdtemp(join(tmpdir(), `gajaeway-agy-cache-${transport}-`));
			const workspace = join(home, "workspace");
			const invocations: FakeTurnInvocation[] = [];
			const client = new AgyClient({
				executable: "/usr/local/bin/agy",
				stateDir: join(home, "broker", "agy"),
				gatewayHome: home,
				cwd: workspace,
				spawn: makeFakeAgySpawn(invocations, (prompt) =>
					prompt.includes("fail") ? { reply: "", error: "failed" } : { reply: `reply:${prompt}` },
				),
			});
			const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
			const store = await Store.open(join(home, "gateway.db"), { authority });
			try {
				const port = new AgySessionPort({
					gatewayHome: home,
					workspace,
					database: store,
					client,
					config: { serverMode: "attached", sandbox: true, transport },
					authority,
					maxCachedTerminalOperations: 1,
				});
				const binding = await port.bind({ originKey: "slack/dm/CACHE", epoch: 1, repo: workspace });
				const first = await port.request({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "hello cache",
					opRef: "gw-cache-1",
					pollMs: 1,
					maxWaitMs: 5_000,
				});
				expect(first.assistant.text).toBe("reply:hello cache");

				await expect(
					port.request({
						sessionId: binding.sessionId,
						repo: workspace,
						text: "please fail",
						opRef: "gw-cache-2",
						pollMs: 1,
						maxWaitMs: 5_000,
					}),
				).rejects.toBeInstanceOf(SessionTerminalError);

				rewritePersistedReply(store, binding.sessionId, "gw-cache-1", "persisted old reply");
				const tail = await port.attachTail({
					sessionId: binding.sessionId,
					brokerGeneration: 1,
					repo: workspace,
				});
				const oldStatus = await port.status({
					sessionId: binding.sessionId,
					repo: workspace,
					opRef: "gw-cache-1",
				});
				expect(oldStatus.status.status).toBe("terminal_ok");
				const oldOutput = await port.fetchWorkerOutput({
					sessionId: binding.sessionId,
					repo: workspace,
					opRef: "gw-cache-1",
					notBeforeMs: 0,
				});
				expect(oldOutput).toMatchObject({ status: "proven", text: "persisted old reply" });
				expect((await port.fetchLastAssistant({ sessionId: binding.sessionId, repo: workspace })).text).toBe(
					"persisted old reply",
				);
				expect(
					(
						await port.fetchAssistantSince({
							sessionId: binding.sessionId,
							repo: workspace,
							notBeforeMs: 0,
						})
					)?.text,
				).toBe("persisted old reply");
				expect(
					(
						await port.contextUsage({
							sessionId: binding.sessionId,
							repo: workspace,
							relay: tail,
						})
					)?.tokens,
				).toBe(110);
				await port.close({ sessionId: binding.sessionId, repo: workspace });
			} finally {
				store.close();
				await rm(home, { recursive: true, force: true });
			}
		});
	}

	test("closing an agy session evicts terminal operation records", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-close-cache-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: makeFakeAgySpawn(invocations, (prompt) => ({ reply: `reply:${prompt}` })),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/CLOSE-CACHE", epoch: 1, repo: workspace });
			const result = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "close me",
				opRef: "gw-close-1",
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			expect(result.assistant.text).toBe("reply:close me");
			await port.close({ sessionId: binding.sessionId, repo: workspace });

			rewritePersistedReply(store, binding.sessionId, "gw-close-1", "persisted closed reply");
			const output = await port.fetchWorkerOutput({
				sessionId: binding.sessionId,
				repo: workspace,
				opRef: "gw-close-1",
				notBeforeMs: 0,
			});
			expect(output).toMatchObject({ status: "proven", text: "persisted closed reply" });
			expect((await port.fetchLastAssistant({ sessionId: binding.sessionId, repo: workspace })).text).toBe(
				"persisted closed reply",
			);
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("successful compaction invalidates pre-compaction context usage in memory", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-compact-context-memory-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: makeFakeAgySpawn(invocations, (prompt, _cmd, convId) =>
				prompt.includes("after")
					? { reply: `after:${convId}`, totalTokens: null }
					: { reply: `before:${convId}`, totalTokens: 250_000 },
			),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/COMPACT-CONTEXT", epoch: 1, repo: workspace });
			const tail = await port.attachTail({
				sessionId: binding.sessionId,
				brokerGeneration: 1,
				repo: workspace,
			});
			const usage = () => port.contextUsage({ sessionId: binding.sessionId, repo: workspace, relay: tail });

			const first = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "before compaction",
				opRef: "gw-compact-context-1",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			expect(first.assistant.text).toContain("before:agy-conv-1");
			expect(first.contextUsage).toEqual({ percent: 0, tokens: 250_000 });
			expect(await usage()).toEqual({ percent: 0, tokens: 250_000 });

			const compacted = await port.runCompaction({
				sessionId: binding.sessionId,
				repo: workspace,
				originKey: "slack/dm/COMPACT-CONTEXT",
			});
			expect(compacted.status).toBe("succeeded");
			expect(await usage()).toBeUndefined();

			const second = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "after compaction",
				opRef: "gw-compact-context-2",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			expect(second.assistant.text).toContain("after:agy-conv-1");
			expect(second.contextUsage).toBeUndefined();
			expect(await usage()).toBeUndefined();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("successful compaction invalidates pre-compaction context usage in persisted history", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-compact-context-persisted-"));
		const workspace = join(home, "workspace");
		const dbPath = join(home, "gateway.db");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: makeFakeAgySpawn(invocations, (prompt, _cmd, convId) =>
				prompt.includes("after")
					? { reply: `after:${convId}`, totalTokens: null }
					: { reply: `before:${convId}`, totalTokens: 250_000 },
			),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store1 = await Store.open(dbPath, { authority });
		let store1Closed = false;
		let store2: Store | undefined;
		try {
			const port1 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store1,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port1.bind({ originKey: "slack/dm/COMPACT-CONTEXT-PERSISTED", epoch: 1, repo: workspace });
			const first = await port1.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "before compaction",
				opRef: "gw-compact-persist-1",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			expect(first.assistant.text).toContain("before:agy-conv-1");
			expect(first.contextUsage).toEqual({ percent: 0, tokens: 250_000 });
			store1.close();
			store1Closed = true;

			store2 = await Store.open(dbPath, { authority });
			const port2 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store2,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const rebound = await port2.bind({ originKey: "slack/dm/COMPACT-CONTEXT-PERSISTED", epoch: 1, repo: workspace });
			expect(rebound.sessionId).toBe(binding.sessionId);
			const tail = await port2.attachTail({
				sessionId: binding.sessionId,
				brokerGeneration: 1,
				repo: workspace,
			});
			const usage = () => port2.contextUsage({ sessionId: binding.sessionId, repo: workspace, relay: tail });

			// Fresh port: the pre-compaction sample is read from persisted operation history.
			expect(await usage()).toEqual({ percent: 0, tokens: 250_000 });
			const compacted = await port2.runCompaction({
				sessionId: binding.sessionId,
				repo: workspace,
				originKey: "slack/dm/COMPACT-CONTEXT-PERSISTED",
			});
			expect(compacted.status).toBe("succeeded");
			expect(invocations.at(-1)?.cmd.slice(1)).toEqual(["conversations", "compact", "agy-conv-1"]);
			expect(await usage()).toBeUndefined();
			const persisted = store2.core.metaGet(`agy_op:${binding.sessionId}:gw-compact-persist-1`);
			expect(persisted).toBeDefined();
			expect(JSON.parse(persisted ?? "{}")).not.toHaveProperty("contextUsage");

			const second = await port2.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "after compaction",
				opRef: "gw-compact-persist-2",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			expect(second.assistant.text).toContain("after:agy-conv-1");
			expect(second.contextUsage).toBeUndefined();
			expect(await usage()).toBeUndefined();
		} finally {
			if (!store1Closed) store1.close();
			store2?.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("fences and terminates a surviving agy producer before reconciling the interrupted turn", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-fence-"));
		const workspace = join(home, "workspace");
		const dbPath = join(home, "gateway.db");
		const fake = makeSilentAgySpawn();
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: fake.spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store1 = await Store.open(dbPath, { authority });
		let store1Closed = false;
		let store2: Store | undefined;
		try {
			const port1 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store1,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port1.bind({ originKey: "slack/dm/FENCE", epoch: 1, repo: workspace });
			await port1.send({ sessionId: binding.sessionId, repo: workspace, text: "survivor", opRef: "gw-fence-1" });
			while (!(await port1.turnRunning({ sessionId: binding.sessionId, repo: workspace }))) await Bun.sleep(1);
			const invocation = fake.invocations[0];
			const token = invocation?.env?.GAJAEWAY_AGY_PRODUCER_TOKEN;
			expect(token).toBeDefined();
			const pid = 9000 + fake.invocations.length;
			store1.close();
			store1Closed = true;

			const producers = new Map<number, FakeProducerState>([
				[
					pid,
					{
						identity: `${pid}:start`,
						command: "/usr/local/bin/agy --input-format stream-json --output-format stream-json",
						env: new Map([["GAJAEWAY_AGY_PRODUCER_TOKEN", token ?? ""]]),
						live: true,
					},
				],
			]);
			const { control, signals } = makeProcessControl(producers);
			store2 = await Store.open(dbPath, { authority });
			const port2 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store2,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
				processControl: control,
			});
			const report = await port2.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-fence-1" });
			expect(signals).toEqual([{ pid, signal: "SIGTERM" }]);
			expect(producers.get(pid)?.live).toBe(false);
			expect(report.status.status).toBe("failed");
			expect(report.status.error?.code).toBe("agy_interrupted");
			expect(report.summaryCompleted).toBe(true);

			const replacement = await port2.send({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "replacement",
				opRef: "gw-fence-2",
			});
			expect(replacement.operationRef).toBe("gw-fence-2");
			while (fake.invocations.length < 2) await Bun.sleep(1);
			expect(fake.invocations).toHaveLength(2);
		} finally {
			if (!store1Closed) store1.close();
			store2?.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("keeps an interrupted turn unresolved and blocks replacement while its producer survives", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-unresolved-"));
		const workspace = join(home, "workspace");
		const dbPath = join(home, "gateway.db");
		const clock = { now: 1_000 };
		const fake = makeSilentAgySpawn();
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: fake.spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store1 = await Store.open(dbPath, { authority });
		let store1Closed = false;
		let store2: Store | undefined;
		try {
			const port1 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store1,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
				now: () => clock.now,
			});
			const binding = await port1.bind({ originKey: "slack/dm/UNRESOLVED", epoch: 1, repo: workspace });
			await port1.send({ sessionId: binding.sessionId, repo: workspace, text: "survivor", opRef: "gw-unresolved-1" });
			while (!(await port1.turnRunning({ sessionId: binding.sessionId, repo: workspace }))) await Bun.sleep(1);
			const token = fake.invocations[0]?.env?.GAJAEWAY_AGY_PRODUCER_TOKEN;
			expect(token).toBeDefined();
			const pid = 9000 + fake.invocations.length;
			store1.close();
			store1Closed = true;

			const producer: FakeProducerState = {
				identity: `${pid}:start`,
				command: "/usr/local/bin/agy --input-format stream-json --output-format stream-json",
				env: new Map([["GAJAEWAY_AGY_PRODUCER_TOKEN", token ?? ""]]),
				live: true,
			};
			const producers = new Map<number, FakeProducerState>([[pid, producer]]);
			const { control, signals } = makeProcessControl(producers, new Set([pid]));
			store2 = await Store.open(dbPath, { authority });
			const port2 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store2,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
				now: () => clock.now,
				sleep: async () => {
					clock.now += 10_000;
				},
				processControl: control,
			});
			const report = await port2.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-unresolved-1" });
			expect(report.status.status).toBe("in_flight");
			expect(report.summaryCompleted).toBe(false);
			expect(signals.map((signal) => signal.signal)).toContain("SIGTERM");
			expect(producer.live).toBe(true);
			const closeRefused = await port2
				.close({ sessionId: binding.sessionId, repo: workspace })
				.catch((error: unknown) => error);
			expect(closeRefused).toBeInstanceOf(GjcCliError);
			expect((closeRefused as GjcCliError).details).toEqual({ code: "producer_unresolved", refused: true });
			expect(producer.live).toBe(true);

			const refused = await port2
				.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "replacement",
					opRef: "gw-unresolved-2",
					busyWaitMs: 1,
				})
				.catch((error: unknown) => error);
			expect(refused).toBeInstanceOf(GjcCliError);
			expect((refused as GjcCliError).details).toEqual({ code: "busy", refused: true });
			expect(fake.invocations).toHaveLength(1);

			producer.live = false;
			const settled = await port2.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-unresolved-1" });
			expect(settled.status.status).toBe("failed");
			expect(settled.status.error?.code).toBe("agy_interrupted");
			await port2.close({ sessionId: binding.sessionId, repo: workspace });
			const replacement = await port2.send({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "replacement",
				opRef: "gw-unresolved-2",
			});
			expect(replacement.operationRef).toBe("gw-unresolved-2");
			while (fake.invocations.length < 2) await Bun.sleep(1);
			expect(fake.invocations).toHaveLength(2);
		} finally {
			if (!store1Closed) store1.close();
			store2?.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	for (const transport of ["per-turn", "persistent"] as const) {
		test(`work lane agy turns install the lane guard and strip GitHub tokens (${transport})`, async () => {
			const home = await mkdtemp(join(tmpdir(), `gajaeway-agy-lane-${transport}-`));
			const workspace = join(home, "workspace");
			const fake = makeSilentAgySpawn();
			const tokenNames = ["GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN"] as const;
			const previous = new Map<string, string | undefined>();
			for (const name of tokenNames) {
				previous.set(name, process.env[name]);
				process.env[name] = `gateway-${name.toLowerCase()}`;
			}
			let store: Store | undefined;
			let client: AgyClient | undefined;
			try {
				client = new AgyClient({
					executable: "/usr/local/bin/agy",
					stateDir: join(home, "broker", "agy"),
					gatewayHome: home,
					cwd: workspace,
					serverMode: "attached",
					spawn: fake.spawn,
				});
				const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
				store = await Store.open(join(home, "gateway.db"), { authority });
				const port = new AgySessionPort({
					gatewayHome: home,
					workspace,
					database: store,
					client,
					config: { serverMode: "attached", sandbox: true, transport },
					authority,
				});
				const binding = await port.bind({ originKey: "work/task/lane-env", epoch: 1, repo: workspace });
				const pending = port.request({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "lane turn",
					opRef: "gw-lane-env-1",
					pollMs: 5,
					maxWaitMs: 5_000,
				});
				while ((fake.invocations[0]?.stdinLines.length ?? 0) < 1) await Bun.sleep(1);
				const env = fake.invocations[0]?.env;
				if (!env) throw new Error("missing turn env");
				for (const name of tokenNames) expect(env[name]).toBeUndefined();
				expect(env.GH_CONFIG_DIR?.startsWith(`${join(home, "lane-gh")}/`)).toBe(true);
				expect(env.PATH?.startsWith(`${env.GH_CONFIG_DIR}/bin:`)).toBe(true);
				expect(typeof env.GAJAEWAY_SESSION_TOKEN).toBe("string");
				expect(typeof env.GAJAEWAY_AGY_PRODUCER_TOKEN).toBe("string");
				const denied = Bun.spawnSync(["/bin/sh", "-c", "gh pr merge --help"], { env });
				expect(denied.exitCode).not.toBe(0);
				expect(denied.stderr.toString()).toMatch(/merge/i);
				fake.releases[0]?.("lane done");
				expect((await pending).status.status.status).toBe("terminal_ok");
				await port.close({ sessionId: binding.sessionId, repo: workspace });
				await client.stop();
			} finally {
				store?.close();
				for (const name of tokenNames) {
					const value = previous.get(name);
					if (value === undefined) delete process.env[name];
					else process.env[name] = value;
				}
				await rm(home, { recursive: true, force: true });
			}
		});
	}

	test("non-work agy turns keep inherited GitHub tokens without a lane guard", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-persona-env-"));
		const workspace = join(home, "workspace");
		const fake = makeSilentAgySpawn();
		const tokenNames = ["GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN"] as const;
		const previous = new Map<string, string | undefined>();
		for (const name of tokenNames) {
			previous.set(name, process.env[name]);
			process.env[name] = `gateway-${name.toLowerCase()}`;
		}
		let store: Store | undefined;
		try {
			const client = new AgyClient({
				executable: "/usr/local/bin/agy",
				stateDir: join(home, "broker", "agy"),
				gatewayHome: home,
				cwd: workspace,
				serverMode: "attached",
				spawn: fake.spawn,
			});
			const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
			store = await Store.open(join(home, "gateway.db"), { authority });
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port.bind({ originKey: "discord/channel/C1", epoch: 1, repo: workspace });
			const pending = port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "persona turn",
				opRef: "gw-persona-env-1",
				pollMs: 5,
				maxWaitMs: 5_000,
			});
			while ((fake.invocations[0]?.stdinLines.length ?? 0) < 1) await Bun.sleep(1);
			const env = fake.invocations[0]?.env;
			if (!env) throw new Error("missing turn env");
			for (const name of tokenNames) expect(env[name]).toBe(`gateway-${name.toLowerCase()}`);
			expect(env.GH_CONFIG_DIR).toBeUndefined();
			expect(typeof env.GAJAEWAY_SESSION_TOKEN).toBe("string");
			fake.releases[0]?.("persona done");
			expect((await pending).status.status.status).toBe("terminal_ok");
			await port.close({ sessionId: binding.sessionId, repo: workspace });
			await client.stop();
		} finally {
			store?.close();
			for (const name of tokenNames) {
				const value = previous.get(name);
				if (value === undefined) delete process.env[name];
				else process.env[name] = value;
			}
			await rm(home, { recursive: true, force: true });
		}
	});

	test("does not signal a reused PID whose producer identity does not match", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-reused-"));
		const workspace = join(home, "workspace");
		const dbPath = join(home, "gateway.db");
		const fake = makeSilentAgySpawn();
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: fake.spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store1 = await Store.open(dbPath, { authority });
		let store1Closed = false;
		let store2: Store | undefined;
		try {
			const port1 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store1,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port1.bind({ originKey: "slack/dm/REUSED", epoch: 1, repo: workspace });
			await port1.send({ sessionId: binding.sessionId, repo: workspace, text: "interrupted", opRef: "gw-reused-1" });
			while (!(await port1.turnRunning({ sessionId: binding.sessionId, repo: workspace }))) await Bun.sleep(1);
			const pid = 9000 + fake.invocations.length;
			store1.close();
			store1Closed = true;

			const producer: FakeProducerState = {
				identity: `${pid}:start`,
				command: "/usr/local/bin/agy --input-format stream-json --output-format stream-json",
				env: new Map([["GAJAEWAY_AGY_PRODUCER_TOKEN", "someone-elses-token"]]),
				live: true,
			};
			const producers = new Map<number, FakeProducerState>([[pid, producer]]);
			const { control, signals } = makeProcessControl(producers);
			store2 = await Store.open(dbPath, { authority });
			const port2 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store2,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
				processControl: control,
			});
			const report = await port2.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-reused-1" });
			expect(signals).toHaveLength(0);
			expect(producer.live).toBe(true);
			expect(report.status.status).toBe("failed");
			expect(report.status.error?.code).toBe("agy_interrupted");
		} finally {
			if (!store1Closed) store1.close();
			store2?.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("prunes excess and expired terminal agy operations while preserving latest and unresolved records", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-retention-"));
		const workspace = join(home, "workspace");
		const clock = { now: 1_000 };
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: makeFakeAgySpawn(invocations, (prompt) => ({ reply: `reply:${prompt}` })),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
				now: () => clock.now,
				maxPersistedTerminalOperations: 1,
				persistedTerminalOperationTtlMs: 1_000,
			});
			const binding = await port.bind({ originKey: "slack/dm/RETAIN", epoch: 1, repo: workspace });
			const runTurn = async (opRef: string, at: number) => {
				clock.now = at;
				await port.request({
					sessionId: binding.sessionId,
					repo: workspace,
					text: opRef,
					opRef,
					pollMs: 1,
					maxWaitMs: 5_000,
				});
			};
			const opKey = (opRef: string) => `agy_op:${binding.sessionId}:${opRef}`;
			const unresolvedKey = `agy_op:${binding.sessionId}:gw-retain-live`;

			await runTurn("gw-retain-1", 1_000);
			await runTurn("gw-retain-2", 2_000);
			expect(store.core.metaGet(opKey("gw-retain-1"))).toBeUndefined();
			expect(store.core.metaGet(opKey("gw-retain-2"))).toBeDefined();

			store.core.metaSet(
				unresolvedKey,
				JSON.stringify({
					status: "in_flight",
					commandId: "cmd-live",
					turnId: "turn-live",
					acceptedAt: 2_500,
					startedAt: 2_500,
				}),
			);
			await runTurn("gw-retain-3", 3_000);
			expect(store.core.metaGet(unresolvedKey)).toBeDefined();
			expect(store.core.metaGet(opKey("gw-retain-2"))).toBeUndefined();
			expect(store.core.metaGet(opKey("gw-retain-3"))).toBeDefined();

			await runTurn("gw-retain-4", 5_000);
			expect(store.core.metaGet(opKey("gw-retain-3"))).toBeUndefined();
			expect(store.core.metaGet(opKey("gw-retain-4"))).toBeDefined();
			expect(store.core.metaGet(unresolvedKey)).toBeDefined();
			await port.close({ sessionId: binding.sessionId, repo: workspace });
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("removes partially staged image dirs when staging fails and sweeps orphans on startup", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-stage-cleanup-"));
		const workspace = join(home, "workspace");
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: makeSilentAgySpawn().spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const orphanDir = join(homeLayout(home).agyTempDir, "gw-orphan-stage");
			await mkdir(orphanDir, { recursive: true });
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/STAGE-CLEANUP", epoch: 1, repo: workspace });
			expect(existsSync(orphanDir)).toBe(false);

			const tempBase = homeLayout(home).agyTempDir;
			await mkdir(join(home, "tmp"), { recursive: true });
			await rm(tempBase, { recursive: true, force: true });
			await writeFile(tempBase, "not a directory");
			const error = await port
				.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "partial stage",
					opRef: "gw-stage-partial",
					images: [
						{ mimeType: "image/jpeg", data: Buffer.from("one").toString("base64") },
						{ mimeType: "image/jpeg", data: Buffer.from("two").toString("base64") },
					],
				})
				.catch((caught: unknown) => caught);
			expect(error).toBeInstanceOf(Error);
			expect(stagedEntriesFor(home, "gw-stage-partial")).toEqual([]);
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("terminateHost cancels a launch queued for a pool slot before reporting the host gone", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-cancel-pending-"));
		const workspace = join(home, "workspace");
		const fake = makeSilentAgySpawn();
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			maxPoolSize: 4,
			spawn: fake.spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const holders: string[] = [];
			for (let index = 0; index < 4; index++) {
				const binding = await port.bind({ originKey: `slack/dm/HOLD-${index}`, epoch: 1, repo: workspace });
				holders.push(binding.sessionId);
				await port.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: `hold ${index}`,
					opRef: `gw-hold-${index}`,
				});
			}
			while (fake.invocations.length < 4) await Bun.sleep(1);

			const target = await port.bind({ originKey: "slack/dm/CANCEL-TARGET", epoch: 1, repo: workspace });
			await port.send({
				sessionId: target.sessionId,
				repo: workspace,
				text: "must never run",
				opRef: "gw-cancel-1",
			});
			expect(await port.turnRunning({ sessionId: target.sessionId, repo: workspace })).toBe(true);

			const outcome = await port.terminateHost({ sessionId: target.sessionId, repo: workspace });
			expect(outcome.outcome).toBe("already_gone");

			// Releasing a slot must not let the cancelled launch write its prompt.
			fake.releases[0]?.("holder done");
			await Bun.sleep(100);
			expect(
				fake.invocations.some((invocation) => invocation.stdinLines.some((line) => line.includes("must never run"))),
			).toBe(false);
			const deadline = Date.now() + 1_000;
			let report = await port.status({ sessionId: target.sessionId, repo: workspace, opRef: "gw-cancel-1" });
			while (report.status.status === "in_flight" && Date.now() < deadline) {
				await Bun.sleep(5);
				report = await port.status({ sessionId: target.sessionId, repo: workspace, opRef: "gw-cancel-1" });
			}
			expect(report.status.status).toBe("failed");
			expect(report.status.error?.code).toBe("agy_launch_cancelled");

			for (const sessionId of holders) await port.close({ sessionId, repo: workspace });
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("persistent image turns retire the idle resident worker before the per-turn fallback", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-image-fallback-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			maxPoolSize: 4,
			spawn: makeFakeAgySpawn(invocations, () => ({ reply: "ok" })),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true, transport: "persistent" },
				authority,
			});
			const sessions: string[] = [];
			for (let index = 0; index < 4; index++) {
				const binding = await port.bind({ originKey: `slack/dm/IMAGE-${index}`, epoch: 1, repo: workspace });
				sessions.push(binding.sessionId);
				const warm = await port.request({
					sessionId: binding.sessionId,
					repo: workspace,
					text: `warm ${index}`,
					opRef: `gw-image-warm-${index}`,
					waitTimeoutMs: 10,
					maxWaitMs: 2_000,
					pollMs: 5,
				});
				expect(warm.status.status.status).toBe("terminal_ok");
			}
			// Four resident workers hold every pool slot.
			expect(invocations).toHaveLength(4);

			const target = sessions[0] as string;
			const imageTurn = await port.request({
				sessionId: target,
				repo: workspace,
				text: "image turn",
				opRef: "gw-image-1",
				images: [{ mimeType: "image/jpeg", data: Buffer.from("fake-jpg").toString("base64") }],
				waitTimeoutMs: 10,
				maxWaitMs: 2_000,
				pollMs: 5,
			});
			expect(imageTurn.status.status.status).toBe("terminal_ok");
			const imageInvocation = invocations.find((invocation) =>
				invocation.cmd.some((arg) => arg.includes("gw-image-1")),
			);
			expect(imageInvocation).toBeDefined();
			expect(imageInvocation?.stdinLines.some((line) => line.includes("image turn"))).toBe(true);

			for (const sessionId of sessions) await port.close({ sessionId, repo: workspace });
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});
	test("reclaims an idle persistent worker across sessions when the CLI pool is full", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-pool-idle-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			maxPoolSize: 4,
			spawn: makeFakeAgySpawn(invocations, (prompt) => ({ reply: `reply:${prompt}` })),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true, transport: "persistent" },
				authority,
			});
			const sessions: string[] = [];
			for (let index = 0; index < 4; index++) {
				const binding = await port.bind({ originKey: `slack/dm/POOL-IDLE-${index}`, epoch: 1, repo: workspace });
				sessions.push(binding.sessionId);
				const result = await port.request({
					sessionId: binding.sessionId,
					repo: workspace,
					text: `warm ${index}`,
					opRef: `gw-pool-idle-${index}`,
					waitTimeoutMs: 10,
					maxWaitMs: 2_000,
					pollMs: 5,
				});
				expect(result.status.status.status).toBe("terminal_ok");
			}
			expect(invocations).toHaveLength(4);
			expect(client.hasQueuedWaiters).toBe(false);

			const fifth = await port.bind({ originKey: "slack/dm/POOL-IDLE-4", epoch: 1, repo: workspace });
			sessions.push(fifth.sessionId);
			const result = await port.request({
				sessionId: fifth.sessionId,
				repo: workspace,
				text: "new session must not starve behind idle residents",
				opRef: "gw-pool-idle-4",
				waitTimeoutMs: 10,
				maxWaitMs: 2_000,
				pollMs: 5,
			});
			expect(result.status.status.status).toBe("terminal_ok");
			expect(invocations).toHaveLength(5);
			for (const sessionId of sessions) await port.close({ sessionId, repo: workspace });
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("retires an idle persistent worker when another session is already queued for a slot", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-pool-queued-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const finishTurns: Array<() => void> = [];
		const spawn = ((cmd: readonly string[], opts?: { cwd?: string }) => {
			if (cmd[1] === "--version") return simpleProc(0, "agy 1.6.1\n");
			if (cmd[1] === "server" && cmd[2] === "status") return simpleProc(0, "Status: running\nPID: 7777\n");
			const record: FakeTurnInvocation = { cmd, stdinLines: [], cwd: opts?.cwd ?? "" };
			invocations.push(record);
			const index = invocations.length;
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
			let turnFinished = false;
			let childClosed = false;
			const emit = (obj: unknown) => {
				if (!childClosed) stdoutCtrl.enqueue(new TextEncoder().encode(`${JSON.stringify(obj)}\n`));
			};
			const close = (code: number) => {
				if (childClosed) return;
				childClosed = true;
				try {
					stdoutCtrl.close();
				} catch {}
				resolveExit(code);
			};
			finishTurns[index] = () => {
				if (turnFinished) return;
				turnFinished = true;
				emit({
					event: "init",
					conversation_id: `queued-conv-${index}`,
					init: { model: "gemini-4-neon-low", cwd: workspace },
				});
				emit({
					event: "step_update",
					step_update: {
						conversation_id: `queued-conv-${index}`,
						step_index: 0,
						state: "DONE",
						step_type: "user_input",
					},
				});
				emit({
					event: "step_update",
					step_update: {
						conversation_id: `queued-conv-${index}`,
						step_index: 1,
						state: "DONE",
						step_type: "agent_response",
						text_delta: "done",
					},
				});
				emit({
					event: "result",
					result: {
						conversation_id: `queued-conv-${index}`,
						status: "SUCCESS",
						response: "done",
						duration_seconds: 0.1,
						num_turns: 1,
					},
				});
			};
			return {
				pid: 7000 + index,
				stdout,
				stderr,
				stdin: {
					write(chunk: string | Uint8Array) {
						record.stdinLines.push(typeof chunk === "string" ? chunk : new TextDecoder().decode(chunk));
					},
					async flush() {},
					async end() {
						close(0);
					},
				},
				exited,
				kill() {
					close(143);
				},
			};
		}) as unknown as SpawnFn;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			maxPoolSize: 4,
			spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true, transport: "persistent" },
				authority,
			});
			const sessions: string[] = [];
			for (let i = 0; i < 4; i++) {
				const binding = await port.bind({ originKey: `slack/dm/POOL-QUEUED-${i}`, epoch: 1, repo: workspace });
				sessions.push(binding.sessionId);
				await port.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: `active ${i}`,
					opRef: `gw-pool-queued-${i}`,
				});
			}
			while (invocations.length < 4 || invocations.some((invocation) => invocation.stdinLines.length === 0))
				await Bun.sleep(1);
			const fifth = await port.bind({ originKey: "slack/dm/POOL-QUEUED-4", epoch: 1, repo: workspace });
			sessions.push(fifth.sessionId);
			await port.send({
				sessionId: fifth.sessionId,
				repo: workspace,
				text: "queued behind four active workers",
				opRef: "gw-pool-queued-4",
			});
			while (!client.hasQueuedWaiters) await Bun.sleep(1);
			expect(invocations).toHaveLength(4);

			finishTurns[1]?.();
			const deadline = Date.now() + 2_000;
			while (invocations.length < 5 && Date.now() < deadline) await Bun.sleep(1);
			expect(invocations).toHaveLength(5);
			finishTurns[5]?.();
			let status = await port.status({
				sessionId: fifth.sessionId,
				repo: workspace,
				opRef: "gw-pool-queued-4",
			});
			while (status.status.status !== "terminal_ok" && Date.now() < deadline) {
				await Bun.sleep(1);
				status = await port.status({
					sessionId: fifth.sessionId,
					repo: workspace,
					opRef: "gw-pool-queued-4",
				});
			}
			expect(status.status.status).toBe("terminal_ok");
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("overlapping sends with the same opRef accept and run one turn", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-concurrent-op-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: makeFakeAgySpawn(invocations, () => ({ reply: "ok" })),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
				sleep: async () => {},
			});
			const binding = await port.bind({ originKey: "slack/dm/CONCURRENT-OP", epoch: 1, repo: workspace });
			const input = {
				sessionId: binding.sessionId,
				repo: workspace,
				text: "only once",
				opRef: "gw-concurrent-op-1",
			};
			const [first, second] = await Promise.all([port.send(input), port.send(input)]);
			expect(second.commandId).toBe(first.commandId);
			expect(second.turnId).toBe(first.turnId);
			const deadline = Date.now() + 1_000;
			let status = await port.status({ sessionId: binding.sessionId, repo: workspace, opRef: input.opRef });
			while (status.status.status === "in_flight" && Date.now() < deadline) {
				await Bun.sleep(1);
				status = await port.status({ sessionId: binding.sessionId, repo: workspace, opRef: input.opRef });
			}
			expect(status.status.status).toBe("terminal_ok");
			expect(invocations).toHaveLength(1);
			expect(invocations[0]?.stdinLines.filter((line) => line.includes("only once"))).toHaveLength(1);
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("overlapping sends with different opRefs do not start competing turns", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-concurrent-refs-"));
		const workspace = join(home, "workspace");
		const fake = makeSilentAgySpawn();
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: fake.spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/CONCURRENT-REFS", epoch: 1, repo: workspace });
			const results = await Promise.allSettled([
				port.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "first",
					opRef: "gw-concurrent-a",
					busyWaitMs: 50,
				}),
				port.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "second",
					opRef: "gw-concurrent-b",
					busyWaitMs: 50,
				}),
			]);
			const fulfilled = results.filter((result) => result.status === "fulfilled");
			const rejected = results.filter((result) => result.status === "rejected");
			expect(fulfilled).toHaveLength(1);
			expect(rejected).toHaveLength(1);
			const reason = (rejected[0] as PromiseRejectedResult).reason;
			expect(reason).toBeInstanceOf(GjcCliError);
			expect((reason as GjcCliError).details).toEqual({ code: "busy", refused: true });
			expect(fake.invocations).toHaveLength(1);
			fake.releases[0]?.("done");
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("releases the session reservation after a pre-acceptance preparation failure", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-prep-retry-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: makeFakeAgySpawn(invocations, () => ({ reply: "recovered" })),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/PREP-RETRY", epoch: 1, repo: workspace });
			const tempBase = homeLayout(home).agyTempDir;
			await mkdir(join(home, "tmp"), { recursive: true });
			await rm(tempBase, { recursive: true, force: true });
			await writeFile(tempBase, "not a directory");
			const images = [{ mimeType: "image/jpeg" as const, data: Buffer.from("fake-jpg").toString("base64") }];
			await expect(
				port.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "first attempt",
					opRef: "gw-prep-fail-1",
					images,
				}),
			).rejects.toThrow();
			expect(invocations).toHaveLength(0);
			await rm(tempBase, { force: true });
			await port.send({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "retry after failure",
				opRef: "gw-prep-fail-1",
				images,
			});
			const deadline = Date.now() + 1_000;
			let status = await port.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-prep-fail-1" });
			while (status.status.status === "in_flight" && Date.now() < deadline) {
				await Bun.sleep(1);
				status = await port.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-prep-fail-1" });
			}
			expect(status.status.status).toBe("terminal_ok");
			expect(invocations).toHaveLength(1);
			expect(invocations[0]?.stdinLines.some((line) => line.includes("retry after failure"))).toBe(true);
			await client.stop();
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("persists the agy operation intent before beforeWrite and fails closed on persistence errors", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-intent-order-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: makeFakeAgySpawn(invocations, () => ({ reply: "ok" })),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		const originalMetaSet = store.core.metaSet.bind(store.core);
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/INTENT-ORDER", epoch: 1, repo: workspace });
			let seenIntent: { status?: string; submitted?: boolean } | undefined;
			await port.send({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "ordered intent",
				opRef: "gw-intent-1",
				beforeWrite: () => {
					const raw = store.core.metaGet(`agy_op:${binding.sessionId}:gw-intent-1`);
					seenIntent = raw === undefined ? undefined : (JSON.parse(raw) as { status?: string; submitted?: boolean });
				},
			});
			expect(seenIntent).toMatchObject({ status: "in_flight", submitted: false });
			const deadline = Date.now() + 1_000;
			let report = await port.status({
				sessionId: binding.sessionId,
				repo: workspace,
				opRef: "gw-intent-1",
			});
			while (report.status.status === "in_flight" && Date.now() < deadline) {
				await Bun.sleep(1);
				report = await port.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-intent-1" });
			}
			expect(report.status.status).toBe("terminal_ok");

			let beforeWriteCalls = 0;
			store.core.metaSet = ((key: string, value: string) => {
				if (key.startsWith(`agy_op:${binding.sessionId}:`)) throw new Error("meta store unavailable");
				originalMetaSet(key, value);
			}) as typeof store.core.metaSet;
			await expect(
				port.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "intent persist failure",
					opRef: "gw-intent-fail-1",
					beforeWrite: () => {
						beforeWriteCalls += 1;
					},
				}),
			).rejects.toThrow("meta store unavailable");
			expect(beforeWriteCalls).toBe(0);
			expect(store.core.metaGet(`agy_op:${binding.sessionId}:gw-intent-fail-1`)).toBeUndefined();
			expect(invocations).toHaveLength(1);

			store.core.metaSet = originalMetaSet as typeof store.core.metaSet;
			beforeWriteCalls = 0;
			await expect(
				port.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "write fence rejects",
					opRef: "gw-intent-fail-2",
					beforeWrite: () => {
						beforeWriteCalls += 1;
						throw new Error("write fence rejects");
					},
				}),
			).rejects.toThrow("write fence rejects");
			expect(beforeWriteCalls).toBe(1);
			expect(store.core.metaGet(`agy_op:${binding.sessionId}:gw-intent-fail-2`)).toBeUndefined();
			expect(invocations).toHaveLength(1);

			let failSubmissionWrite = true;
			store.core.metaSet = ((key: string, value: string) => {
				if (key.startsWith(`agy_op:${binding.sessionId}:`) && failSubmissionWrite) {
					const payload = JSON.parse(value) as { submitted?: boolean; status?: string };
					if (payload.submitted === true && payload.status === "in_flight")
						throw new Error("submission metadata persist failure");
				}
				originalMetaSet(key, value);
			}) as typeof store.core.metaSet;
			await port.send({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "must not reach stdin",
				opRef: "gw-intent-fail-3",
			});
			const failDeadline = Date.now() + 1_000;
			let failed = await port.status({
				sessionId: binding.sessionId,
				repo: workspace,
				opRef: "gw-intent-fail-3",
			});
			while (failed.status.status === "in_flight" && Date.now() < failDeadline) {
				await Bun.sleep(1);
				failed = await port.status({ sessionId: binding.sessionId, repo: workspace, opRef: "gw-intent-fail-3" });
			}
			expect(failed.status.status).toBe("failed");
			expect(failed.status.error?.code).toBe("agy_persist_failed");
			expect(failed.status.outcome?.phase).toBe("submission");
			expect(invocations[1]?.stdinLines ?? []).toHaveLength(0);
			failSubmissionWrite = false;
			store.core.metaSet = originalMetaSet as typeof store.core.metaSet;
			await client.stop();
		} finally {
			store.core.metaSet = originalMetaSet as typeof store.core.metaSet;
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("reconciles a persisted non-submitted intent as submission-retryable", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-intent-reconcile-"));
		const workspace = join(home, "workspace");
		const dbPath = join(home, "gateway.db");
		const invocations: FakeTurnInvocation[] = [];
		const fake = makeFakeAgySpawn(invocations, () => ({ reply: "retry ok" }));
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: fake,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store1 = await Store.open(dbPath, { authority });
		let closed1 = false;
		let store2: Store | undefined;
		try {
			const port1 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store1,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port1.bind({ originKey: "slack/dm/INTENT-RECONCILE", epoch: 1, repo: workspace });
			store1.core.metaSet(
				`agy_op:${binding.sessionId}:gw-intent-crashed`,
				JSON.stringify({
					status: "in_flight",
					submitted: false,
					commandId: "cmd-crashed",
					turnId: "turn-crashed",
					acceptedAt: 1_000,
					startedAt: 1_000,
				}),
			);
			store1.close();
			closed1 = true;
			store2 = await Store.open(dbPath, { authority });
			const port2 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store2,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const report = await port2.status({
				sessionId: binding.sessionId,
				repo: workspace,
				opRef: "gw-intent-crashed",
			});
			expect(report.status.status).toBe("failed");
			expect(report.status.error?.code).toBe("agy_not_submitted");
			expect(report.status.outcome?.phase).toBe("submission");
			expect(report.summaryCompleted).toBe(true);
			const replacement = await port2.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "safe retry",
				opRef: "gw-intent-retry",
				waitTimeoutMs: 10,
				maxWaitMs: 2_000,
				pollMs: 5,
			});
			expect(replacement.status.status.status).toBe("terminal_ok");
		} finally {
			if (!closed1) store1.close();
			store2?.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("preserves persisted conversation model overrides while reporting those agy cannot serve", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-model-migrate-"));
		const workspace = join(home, "workspace");
		const agentDir = join(home, "gjc-agent");
		await mkdir(agentDir, { recursive: true });
		await Bun.write(
			join(agentDir, "models.yml"),
			[
				"profiles:",
				"  agy-balanced:",
				"    model_mapping: { default: 'google-antigravity/gemini-4-pro:high' }",
				"  gjc-only:",
				"    model_mapping: { default: 'openai-codex/gpt-6-luna:high' }",
			].join("\n"),
		);
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			store.transaction((tx) => {
				store.bindings.modelSet(tx, "slack/dm/MODEL-OLD", { preset: "gjc-only" }, "owner");
				store.bindings.modelSet(tx, "slack/dm/MODEL-GOOD", { preset: "agy-balanced" }, "owner");
				store.bindings.modelSet(tx, "slack/dm/MODEL-LITERAL", "claude-opus-5-5:high", "owner");
			});
			const logs: string[] = [];
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				gjcAgentDir: agentDir,
				authority,
				log: (line) => logs.push(line),
			});
			const binding = await port.bind({ originKey: "slack/dm/MODEL-WAIT", epoch: 1, repo: workspace });
			// Applying a resolvable GJC profile stores the normalized AGY selector only
			// in the engine-local session state, never in the shared override row.
			await port.setModel({ sessionId: binding.sessionId, repo: workspace, selection: { preset: "agy-balanced" } });
			expect(store.bindings.modelGet("slack/dm/MODEL-WAIT")).toBeUndefined();
			// The shared override keeps the owner's selection as typed: an AGY
			// selector written back here would later be consumed by GJC as a profile id.
			expect(store.bindings.modelGet("slack/dm/MODEL-OLD")?.selection).toEqual({ preset: "gjc-only" });
			expect(store.bindings.modelGet("slack/dm/MODEL-GOOD")?.selection).toEqual({ preset: "agy-balanced" });
			expect(store.bindings.modelGet("slack/dm/MODEL-LITERAL")?.selection).toBe("claude-opus-5-5:high");
			expect(logs.some((line) => line.includes("agy_model_override_incompatible origin=slack/dm/MODEL-OLD"))).toBe(
				true,
			);
			expect(logs.some((line) => line.includes("agy_model_override_migrated"))).toBe(false);
			expect(logs.some((line) => line.includes("agy_model_override_invalidated"))).toBe(false);
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("refuses service tiers the agy engine cannot apply", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-service-tier-"));
		const workspace = join(home, "workspace");
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/SERVICE-TIER", epoch: 1, repo: workspace });
			for (const tier of ["none", "auto", "default"] as const)
				expect(await port.setServiceTier({ sessionId: binding.sessionId, repo: workspace, tier })).toEqual({
					changed: false,
				});
			for (const tier of ["priority", "flex", "scale"] as const)
				await expect(
					port.setServiceTier({ sessionId: binding.sessionId, repo: workspace, tier }),
				).rejects.toMatchObject({
					details: { code: "unsupported_service_tier" },
				});
		} finally {
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("a successful agy compaction is marked effect-unverified for post-turn verification", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-compact-unverified-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: makeFakeAgySpawn(invocations, (prompt) => ({ reply: `reply:${prompt}` })),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/UNVERIFIED", epoch: 1, repo: workspace });
			await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "seed conversation",
				opRef: "gw-unverified-1",
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			expect(
				await port.runCompaction({
					sessionId: binding.sessionId,
					repo: workspace,
					originKey: "slack/dm/UNVERIFIED",
				}),
			).toEqual({ status: "succeeded", answered: true, effectUnverified: true, contextTokensBefore: 110 });
		} finally {
			await client.stop();
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("a post-compaction agy context sample carries estimated turn growth once", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-compact-growth-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: makeFakeAgySpawn(invocations, (prompt) => {
				if (prompt === "after compaction")
					return {
						reply: "r".repeat(60),
						withTool: true,
						toolOutput: "z".repeat(300),
						totalTokens: 210_000,
					};
				if (prompt === "later") return { reply: "later", totalTokens: 220_000 };
				return { reply: "first", totalTokens: 250_000 };
			}),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/COMPACT-GROWTH", epoch: 1, repo: workspace });
			const first = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "before",
				opRef: "gw-compact-growth-1",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			expect(first.contextUsage).toEqual({ percent: 0, tokens: 250_000 });
			expect(
				await port.runCompaction({
					sessionId: binding.sessionId,
					repo: workspace,
					originKey: "slack/dm/COMPACT-GROWTH",
				}),
			).toEqual({ status: "succeeded", answered: true, effectUnverified: true, contextTokensBefore: 250_000 });

			const second = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "after compaction",
				opRef: "gw-compact-growth-2",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			const toolParameterBytes = Buffer.byteLength(JSON.stringify({ Path: "/tmp/a" }), "utf8");
			const expectedTurnTokens = Math.floor(
				(Buffer.byteLength("after compaction", "utf8") + 60 + toolParameterBytes + 300) / 6,
			);
			const expectedSample = { percent: 0, tokens: 210_000, turnTokensAdded: expectedTurnTokens };
			expect(second.contextUsage).toEqual(expectedSample);
			const tail = await port.attachTail({
				sessionId: binding.sessionId,
				brokerGeneration: 1,
				repo: workspace,
			});
			expect(await port.contextUsage({ sessionId: binding.sessionId, repo: workspace, relay: tail })).toEqual(
				expectedSample,
			);
			const persisted = JSON.parse(store.core.metaGet(`agy_op:${binding.sessionId}:gw-compact-growth-2`) ?? "{}");
			expect(persisted.contextUsage).toEqual(expectedSample);

			const third = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "later",
				opRef: "gw-compact-growth-3",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			expect(third.contextUsage).toEqual({ percent: 0, tokens: 220_000 });
		} finally {
			await client.stop();
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("post-compaction growth without usage accumulates durably across a restart", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-compact-no-usage-restart-"));
		const workspace = join(home, "workspace");
		const dbPath = join(home, "gateway.db");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: makeFakeAgySpawn(invocations, (prompt) => {
				if (prompt === "tool without usage")
					return {
						reply: "r".repeat(60),
						withTool: true,
						toolOutput: "z".repeat(300),
						totalTokens: null,
					};
				if (prompt === "after restart") return { reply: "s".repeat(40), totalTokens: 210_000 };
				return { reply: "first", totalTokens: 250_000 };
			}),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store1 = await Store.open(dbPath, { authority });
		let store1Closed = false;
		let store2: Store | undefined;
		try {
			const port1 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store1,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port1.bind({ originKey: "slack/dm/COMPACT-NO-USAGE-RESTART", epoch: 1, repo: workspace });
			const first = await port1.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "before compaction",
				opRef: "gw-no-usage-1",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			expect(first.contextUsage).toEqual({ percent: 0, tokens: 250_000 });
			expect(
				await port1.runCompaction({
					sessionId: binding.sessionId,
					repo: workspace,
					originKey: "slack/dm/COMPACT-NO-USAGE-RESTART",
				}),
			).toMatchObject({ status: "succeeded", answered: true, effectUnverified: true });

			const unsampled = await port1.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "tool without usage",
				opRef: "gw-no-usage-2",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			expect(unsampled.assistant.text).toBe("r".repeat(60));
			expect(unsampled.contextUsage).toBeUndefined();

			store1.close();
			store1Closed = true;
			store2 = await Store.open(dbPath, { authority });
			const port2 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store2,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const rebound = await port2.bind({ originKey: "slack/dm/COMPACT-NO-USAGE-RESTART", epoch: 1, repo: workspace });
			expect(rebound.sessionId).toBe(binding.sessionId);
			const sampled = await port2.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "after restart",
				opRef: "gw-no-usage-3",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			const toolParameterBytes = Buffer.byteLength(JSON.stringify({ Path: "/tmp/a" }), "utf8");
			const firstTurnBytes = Buffer.byteLength("tool without usage", "utf8") + 60 + toolParameterBytes + 300;
			const secondTurnBytes = Buffer.byteLength("after restart", "utf8") + 40;
			const expectedTurnTokens = Math.floor((firstTurnBytes + secondTurnBytes) / 6);
			expect(sampled.contextUsage).toEqual({ percent: 0, tokens: 210_000, turnTokensAdded: expectedTurnTokens });
			expect(store2.core.metaGet(`agy_compaction_sample:${binding.sessionId}`)).toBeUndefined();
		} finally {
			if (!store1Closed) store1.close();
			store2?.close();
			await client.stop();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("a transient pending-sample read failure retries accumulation before the next sample", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-compact-transient-read-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: makeFakeAgySpawn(invocations, (prompt) => {
				if (prompt === "no usage transient")
					return {
						reply: "r".repeat(60),
						withTool: true,
						toolOutput: "z".repeat(300),
						totalTokens: null,
					};
				if (prompt === "after transient") return { reply: "s".repeat(40), totalTokens: 220_000 };
				return { reply: "first", totalTokens: 250_000 };
			}),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/COMPACT-TRANSIENT-READ", epoch: 1, repo: workspace });
			await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "before compaction",
				opRef: "gw-transient-read-1",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			await port.runCompaction({
				sessionId: binding.sessionId,
				repo: workspace,
				originKey: "slack/dm/COMPACT-TRANSIENT-READ",
			});
			const markerKey = `agy_compaction_sample:${binding.sessionId}`;
			const originalMetaGet = store.core.metaGet.bind(store.core);
			let markerReads = 0;
			store.core.metaGet = ((key: string) => {
				if (key === markerKey && ++markerReads === 2) throw new Error("transient pending-sample read failure");
				return originalMetaGet(key);
			}) as typeof store.core.metaGet;
			try {
				await port.request({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "no usage transient",
					opRef: "gw-transient-read-2",
					sampleContext: true,
					pollMs: 1,
					maxWaitMs: 5_000,
				});
			} finally {
				store.core.metaGet = originalMetaGet as typeof store.core.metaGet;
			}
			expect(markerReads).toBeGreaterThanOrEqual(3);
			expect(JSON.parse(store.core.metaGet(markerKey) ?? "{}")).toMatchObject({ bytes: expect.any(Number) });
			const sampled = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "after transient",
				opRef: "gw-transient-read-3",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			const toolParameterBytes = Buffer.byteLength(JSON.stringify({ Path: "/tmp/a" }), "utf8");
			const firstTurnBytes = Buffer.byteLength("no usage transient", "utf8") + 60 + toolParameterBytes + 300;
			const secondTurnBytes = Buffer.byteLength("after transient", "utf8") + 40;
			const expectedTurnTokens = Math.floor((firstTurnBytes + secondTurnBytes) / 6);
			expect(sampled.contextUsage).toEqual({ percent: 0, tokens: 220_000, turnTokensAdded: expectedTurnTokens });
			await client.stop();
			store.close();
		} finally {
			await rm(home, { recursive: true, force: true });
		}
	});

	test("a pending compaction sample survives when its corrected reading cannot be persisted, across a restart", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-compact-sample-atomic-"));
		const workspace = join(home, "workspace");
		const dbPath = join(home, "gateway.db");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: makeFakeAgySpawn(invocations, (prompt) => {
				if (prompt === "sample turn")
					return {
						reply: "r".repeat(60),
						withTool: true,
						toolOutput: "z".repeat(300),
						totalTokens: 205_000,
					};
				if (prompt === "after restart") return { reply: "s".repeat(40), totalTokens: 220_000 };
				return { reply: "first", totalTokens: 250_000 };
			}),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store1 = await Store.open(dbPath, { authority });
		const originalMetaDelete = store1.core.metaDelete.bind(store1.core);
		let store1Closed = false;
		let store2: Store | undefined;
		try {
			const port1 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store1,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port1.bind({ originKey: "slack/dm/COMPACT-SAMPLE-ATOMIC", epoch: 1, repo: workspace });
			await port1.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "before compaction",
				opRef: "gw-atomic-1",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			await port1.runCompaction({
				sessionId: binding.sessionId,
				repo: workspace,
				originKey: "slack/dm/COMPACT-SAMPLE-ATOMIC",
			});
			const opKey = `agy_op:${binding.sessionId}:gw-atomic-2`;
			const pendingKey = `agy_compaction_sample:${binding.sessionId}`;
			store1.core.metaDelete = ((key: string) => {
				if (key === pendingKey) throw new Error("crash before the marker delete can commit");
				originalMetaDelete(key);
			}) as typeof store1.core.metaDelete;
			try {
				await port1.request({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "sample turn",
					opRef: "gw-atomic-2",
					sampleContext: true,
					pollMs: 1,
					maxWaitMs: 5_000,
				});
			} finally {
				store1.core.metaDelete = originalMetaDelete as typeof store1.core.metaDelete;
			}
			const toolParameterBytes = Buffer.byteLength(JSON.stringify({ Path: "/tmp/a" }), "utf8");
			const firstTurnBytes = Buffer.byteLength("sample turn", "utf8") + 60 + toolParameterBytes + 300;
			expect(JSON.parse(store1.core.metaGet(pendingKey) ?? "{}")).toEqual({ bytes: firstTurnBytes });
			const fallbackOp = JSON.parse(store1.core.metaGet(opKey) ?? "{}");
			expect(fallbackOp.contextUsage).toBeUndefined();

			store1.close();
			store1Closed = true;
			store2 = await Store.open(dbPath, { authority });
			const port2 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store2,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const rebound = await port2.bind({ originKey: "slack/dm/COMPACT-SAMPLE-ATOMIC", epoch: 1, repo: workspace });
			expect(rebound.sessionId).toBe(binding.sessionId);
			const sampled = await port2.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "after restart",
				opRef: "gw-atomic-3",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			const secondTurnBytes = Buffer.byteLength("after restart", "utf8") + 40;
			const expectedTurnTokens = Math.floor((firstTurnBytes + secondTurnBytes) / 6);
			expect(sampled.contextUsage).toEqual({ percent: 0, tokens: 220_000, turnTokensAdded: expectedTurnTokens });
		} finally {
			store1.core.metaDelete = originalMetaDelete as typeof store1.core.metaDelete;
			if (!store1Closed) store1.close();
			store2?.close();
			await client.stop();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("a second agy compaction before a sample keeps accumulated post-compaction growth", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-compact-second-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: makeFakeAgySpawn(invocations, (prompt) => {
				if (prompt === "tool without usage")
					return {
						reply: "r".repeat(60),
						withTool: true,
						toolOutput: "z".repeat(300),
						totalTokens: null,
					};
				if (prompt === "sampled after second") return { reply: "s".repeat(40), totalTokens: 210_000 };
				return { reply: "first", totalTokens: 250_000 };
			}),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/COMPACT-SECOND", epoch: 1, repo: workspace });
			await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "before",
				opRef: "gw-second-1",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			expect(
				await port.runCompaction({
					sessionId: binding.sessionId,
					repo: workspace,
					originKey: "slack/dm/COMPACT-SECOND",
				}),
			).toEqual({ status: "succeeded", answered: true, effectUnverified: true, contextTokensBefore: 250_000 });
			await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "tool without usage",
				opRef: "gw-second-2",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			const markerBefore = store.core.metaGet(`agy_compaction_sample:${binding.sessionId}`);
			expect(markerBefore).toContain('"bytes"');
			// A second compaction before any sample must preserve the accumulator.
			expect(
				await port.runCompaction({
					sessionId: binding.sessionId,
					repo: workspace,
					originKey: "slack/dm/COMPACT-SECOND",
				}),
			).toEqual({ status: "succeeded", answered: true, effectUnverified: true });
			expect(store.core.metaGet(`agy_compaction_sample:${binding.sessionId}`)).toBe(markerBefore);
			const sampled = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "sampled after second",
				opRef: "gw-second-3",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			const toolParameterBytes = Buffer.byteLength(JSON.stringify({ Path: "/tmp/a" }), "utf8");
			const firstNoUsageBytes = Buffer.byteLength("tool without usage", "utf8") + 60 + toolParameterBytes + 300;
			const sampledTurnBytes = Buffer.byteLength("sampled after second", "utf8") + 40;
			expect(sampled.contextUsage).toEqual({
				percent: 0,
				tokens: 210_000,
				turnTokensAdded: Math.floor((firstNoUsageBytes + sampledTurnBytes) / 6),
			});
		} finally {
			await client.stop();
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("a post-compaction turn ending without a result event accumulates its growth", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-compact-no-result-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: makeFakeAgySpawn(invocations, (prompt) => {
				if (prompt === "no result turn")
					return {
						reply: "",
						withTool: true,
						toolOutput: "z".repeat(300),
						noResult: true,
					};
				if (prompt === "sampled after failure") return { reply: "s".repeat(40), totalTokens: 210_000 };
				return { reply: "first", totalTokens: 250_000 };
			}),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/COMPACT-NO-RESULT", epoch: 1, repo: workspace });
			await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "before",
				opRef: "gw-no-result-1",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			await port.runCompaction({
				sessionId: binding.sessionId,
				repo: workspace,
				originKey: "slack/dm/COMPACT-NO-RESULT",
			});
			const markerKey = `agy_compaction_sample:${binding.sessionId}`;
			const originalMetaGet = store.core.metaGet.bind(store.core);
			let markerReads = 0;
			store.core.metaGet = ((key: string) => {
				if (key === markerKey && ++markerReads === 2) throw new Error("transient no-result settlement read failure");
				return originalMetaGet(key);
			}) as typeof store.core.metaGet;
			try {
				await port
					.request({
						sessionId: binding.sessionId,
						repo: workspace,
						text: "no result turn",
						opRef: "gw-no-result-2",
						sampleContext: true,
						pollMs: 1,
						maxWaitMs: 5_000,
					})
					.catch(() => undefined);
			} finally {
				store.core.metaGet = originalMetaGet as typeof store.core.metaGet;
			}
			expect(markerReads).toBeGreaterThanOrEqual(3);
			const sampled = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "sampled after failure",
				opRef: "gw-no-result-3",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			const toolParameterBytes = Buffer.byteLength(JSON.stringify({ Path: "/tmp/a" }), "utf8");
			const failedTurnBytes = Buffer.byteLength("no result turn", "utf8") + toolParameterBytes + 300;
			const sampledTurnBytes = Buffer.byteLength("sampled after failure", "utf8") + 40;
			expect(sampled.contextUsage).toEqual({
				percent: 0,
				tokens: 210_000,
				turnTokensAdded: Math.floor((failedTurnBytes + sampledTurnBytes) / 6),
			});
		} finally {
			await client.stop();
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("a restart during an in-flight post-compaction turn marks the pending sample inconclusive", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-compact-inflight-restart-"));
		const workspace = join(home, "workspace");
		const dbPath = join(home, "gateway.db");
		const invocations: FakeTurnInvocation[] = [];
		const baseSpawn = makeFakeAgySpawn(invocations, (prompt) => {
			if (prompt === "after restart") return { reply: "s".repeat(40), totalTokens: 210_000 };
			return { reply: "first", totalTokens: 250_000 };
		});
		const silent = makeSilentAgySpawn();
		let useSilent = false;
		const spawn = ((cmd: string[], opts?: { cwd?: string; env?: Record<string, string> }) => {
			if (
				useSilent &&
				cmd[1] !== "--version" &&
				!(cmd[1] === "server" && cmd[2] === "status") &&
				cmd[1] !== "conversations"
			)
				return silent.spawn(cmd, opts);
			return baseSpawn(cmd, opts);
		}) as unknown as SpawnFn;
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn,
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store1 = await Store.open(dbPath, { authority });
		let store1Closed = false;
		let store2: Store | undefined;
		try {
			const port1 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store1,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port1.bind({ originKey: "slack/dm/COMPACT-INFLIGHT", epoch: 1, repo: workspace });
			await port1.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "before",
				opRef: "gw-inflight-1",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			await port1.runCompaction({
				sessionId: binding.sessionId,
				repo: workspace,
				originKey: "slack/dm/COMPACT-INFLIGHT",
			});
			useSilent = true;
			await port1.send({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "interrupted in flight",
				opRef: "gw-inflight-2",
			});
			while (!(await port1.turnRunning({ sessionId: binding.sessionId, repo: workspace }))) await Bun.sleep(1);
			while (silent.invocations.length < 1) await Bun.sleep(1);
			silent.activities[0]?.("interrupted tool growth");
			await Bun.sleep(1);
			const token = silent.invocations[0]?.env?.GAJAEWAY_AGY_PRODUCER_TOKEN;
			expect(token).toBeDefined();
			const pid = 9000 + silent.invocations.length;
			store1.close();
			store1Closed = true;
			const producers = new Map<number, FakeProducerState>([
				[
					pid,
					{
						identity: `${pid}:start`,
						command: "/usr/local/bin/agy --input-format stream-json --output-format stream-json",
						env: new Map([["GAJAEWAY_AGY_PRODUCER_TOKEN", token ?? ""]]),
						live: true,
					},
				],
			]);
			const { control } = makeProcessControl(producers);
			const markerKey = `agy_compaction_sample:${binding.sessionId}`;
			const opKey = `agy_op:${binding.sessionId}:gw-inflight-2`;
			store2 = await Store.open(dbPath, { authority });
			const store2MetaSet = store2.core.metaSet.bind(store2.core);
			let failMarkerWrites = true;
			store2.core.metaSet = ((key: string, value: string) => {
				if (failMarkerWrites && key === markerKey && value.includes('"unmeasured":true')) {
					throw new Error("transient failure before the unmeasured marker commits");
				}
				store2MetaSet(key, value);
			}) as typeof store2.core.metaSet;
			const port2 = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store2,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
				processControl: control,
			});
			await port2.status({
				sessionId: binding.sessionId,
				repo: workspace,
				opRef: "gw-inflight-2",
			});
			// The marker write failed inside the transaction, so the terminal op
			// write rolled back together and the next recovery must redo both.
			expect(store2.core.metaGet(opKey)).toContain('"status":"in_flight"');
			expect(store2.core.metaGet(markerKey)).not.toContain('"unmeasured":true');
			// While the transaction keeps failing, the retained producer fence blocks
			// successor work in this process instead of allowing a new turn to race it.
			let blockedCode: string | undefined;
			try {
				await port2.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "blocked successor",
					opRef: "gw-inflight-blocked",
					busyWaitMs: 30,
				});
			} catch (error) {
				if (error instanceof GjcCliError) blockedCode = String((error.details as { code?: unknown } | undefined)?.code);
			}
			expect(blockedCode).toBe("busy");
			expect(store2.core.metaGet(`agy_op:${binding.sessionId}:gw-inflight-blocked`)).toBeUndefined();
			expect(store2.core.metaGet(opKey)).toContain('"status":"in_flight"');
			expect(store2.core.metaGet(markerKey)).not.toContain('"unmeasured":true');

			// A transient persisted-operation read failure also retains the fence.
			failMarkerWrites = false;
			let failOpRead = true;
			const store2MetaGet = store2.core.metaGet.bind(store2.core);
			store2.core.metaGet = ((key: string) => {
				if (failOpRead && key === opKey) throw new Error("transient operation read failure");
				return store2MetaGet(key);
			}) as typeof store2.core.metaGet;
			let blockedReadCode: string | undefined;
			try {
				await port2.send({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "blocked on read failure",
					opRef: "gw-inflight-blocked-read",
					busyWaitMs: 30,
				});
			} catch (error) {
				if (error instanceof GjcCliError)
					blockedReadCode = String((error.details as { code?: unknown } | undefined)?.code);
			} finally {
				failOpRead = false;
				store2.core.metaGet = store2MetaGet as typeof store2.core.metaGet;
			}
			expect(blockedReadCode).toBe("busy");
			expect(store2.core.metaGet(opKey)).toContain('"status":"in_flight"');
			expect(store2.core.metaGet(markerKey)).not.toContain('"unmeasured":true');

			silent.releases[0]?.("late result after the old store closed");
			await Bun.sleep(10);

			failMarkerWrites = false;
			const report = await port2.status({
				sessionId: binding.sessionId,
				repo: workspace,
				opRef: "gw-inflight-2",
			});
			expect(report.status.status).toBe("failed");
			expect(report.status.error?.code).toBe("agy_interrupted");
			expect(store2.core.metaGet(markerKey)).toContain('"unmeasured":true');
			useSilent = false;
			await port2.bind({ originKey: "slack/dm/COMPACT-INFLIGHT", epoch: 1, repo: workspace });
			const sampled = await port2.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "after restart",
				opRef: "gw-inflight-3",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			expect(sampled.contextUsage).toMatchObject({
				percent: 0,
				tokens: 210_000,
				turnGrowthUnmeasured: true,
			});
		} finally {
			if (!store1Closed) store1.close();
			store2?.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	for (const mode of ["late result", "late exit without result"] as const) {
		test(`an old persistent-transport port settles after its store closes and receives a ${mode}`, async () => {
			const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-persist-late-close-"));
			const workspace = join(home, "workspace");
			const silent = makeSilentAgySpawn();
			const client = new AgyClient({
				executable: "/usr/local/bin/agy",
				stateDir: join(home, "broker", "agy"),
				gatewayHome: home,
				cwd: workspace,
				spawn: silent.spawn,
			});
			const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
			const store = await Store.open(join(home, "gateway.db"), { authority });
			let storeClosed = false;
			try {
				const port = new AgySessionPort({
					gatewayHome: home,
					workspace,
					database: store,
					client,
					config: { serverMode: "attached", sandbox: true, transport: "persistent" },
					authority,
				});
				const binding = await port.bind({
					originKey: `slack/dm/PERSIST-LATE-${mode}`,
					epoch: 1,
					repo: workspace,
				});
				store.core.metaSet(`agy_compaction_sample:${binding.sessionId}`, "1");
				const pendingRequest = port.request({
					sessionId: binding.sessionId,
					repo: workspace,
					text: "late persistent turn",
					opRef: "gw-persist-late-1",
					sampleContext: true,
					fetchWorkerOutput: true,
					pollMs: 1,
					maxWaitMs: 2_000,
				});
				while (silent.invocations.length < 1) await Bun.sleep(1);
				while ((silent.invocations[0]?.stdinLines.length ?? 0) < 1) await Bun.sleep(1);
				store.close();
				storeClosed = true;
				if (mode === "late result") silent.releases[0]?.("late persistent reply");
				else silent.exits[0]?.(0);
				let timer: ReturnType<typeof setTimeout> | undefined;
				const timeout = new Promise<{ readonly kind: "hung" }>((resolve) => {
					timer = setTimeout(() => resolve({ kind: "hung" }), 1_000);
				});
				const outcome = await Promise.race([
					pendingRequest.then(
						(result) => ({ kind: "resolved" as const, result }),
						(error) => ({ kind: "rejected" as const, error }),
					),
					timeout,
				]);
				if (timer !== undefined) clearTimeout(timer);
				expect(outcome.kind).not.toBe("hung");
				if (mode === "late result") {
					expect(outcome.kind).toBe("resolved");
					if (outcome.kind === "resolved") {
						expect(outcome.result.assistant.text).toBe("late persistent reply");
						expect(outcome.result.workerOutput).toMatchObject({
							status: "proven",
							text: "late persistent reply",
						});
					}
				} else {
					expect(outcome.kind).toBe("rejected");
					if (outcome.kind === "rejected") expect(outcome.error).toBeInstanceOf(SessionTerminalError);
				}
			} finally {
				if (!storeClosed) store.close();
				await client.stop();
				await rm(home, { recursive: true, force: true });
			}
		});
	}

	test("runCompaction returns a structured failure if the store closes during the command", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-compact-store-closed-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: makeFakeAgySpawn(invocations, (prompt) => ({ reply: `reply:${prompt}`, totalTokens: 250_000 })),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		let storeClosed = false;
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/COMPACT-STORE-CLOSED", epoch: 1, repo: workspace });
			await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "seed conversation",
				opRef: "gw-store-closed-1",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			const originalRunCommand = client.runCommand.bind(client);
			let closedDuringCommand = false;
			client.runCommand = async (args, options) => {
				if (args[0] === "conversations" && args[1] === "compact") {
					store.close();
					storeClosed = true;
					closedDuringCommand = true;
				}
				return await originalRunCommand(args, options);
			};
			const result = await port.runCompaction({
				sessionId: binding.sessionId,
				repo: workspace,
				originKey: "slack/dm/COMPACT-STORE-CLOSED",
			});
			expect(closedDuringCommand).toBe(true);
			expect(result).toEqual({
				status: "failed",
				code: "store_closed",
				detail: "store closed before compaction state could be recorded",
				answered: true,
			});
		} finally {
			if (!storeClosed) store.close();
			await client.stop();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("an open-store conversation mapping read failure fails a send instead of launching a fresh conversation", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-conv-read-fail-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: makeFakeAgySpawn(invocations, (prompt) => ({ reply: `reply:${prompt}`, totalTokens: 250_000 })),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/CONV-READ-FAIL", epoch: 1, repo: workspace });
			await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "first turn",
				opRef: "gw-conv-fail-1",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			expect(invocations).toHaveLength(1);
			const conversationKey = `agy_conv:${binding.sessionId}`;
			const originalMetaGet = store.core.metaGet.bind(store.core);
			let failRead = true;
			store.core.metaGet = ((key: string) => {
				if (failRead && key === conversationKey) {
					failRead = false;
					throw new Error("transient conversation lookup failure");
				}
				return originalMetaGet(key);
			}) as typeof store.core.metaGet;
			try {
				await expect(
					port.request({
						sessionId: binding.sessionId,
						repo: workspace,
						text: "must not launch a new conversation",
						opRef: "gw-conv-fail-2",
						images: [{ mimeType: "image/jpeg", data: Buffer.from("fake-jpg").toString("base64") }],
						pollMs: 1,
						maxWaitMs: 1_000,
					}),
				).rejects.toThrow("transient conversation lookup failure");
			} finally {
				store.core.metaGet = originalMetaGet as typeof store.core.metaGet;
			}
			expect(invocations).toHaveLength(1);
			const failedOpKey = `agy_op:${binding.sessionId}:gw-conv-fail-2`;
			expect(store.core.metaGet(failedOpKey)).toBeUndefined();
			expect(stagedEntriesFor(home, "gw-conv-fail-2")).toEqual([]);
			const retried = await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "retry after read failure",
				opRef: "gw-conv-fail-2",
				sampleContext: true,
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			expect(retried.assistant.text).toBe("reply:retry after read failure");
			expect(invocations).toHaveLength(2);
		} finally {
			await client.stop();
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("a transient unconfirmed-flag clear failure retains the producer fence until retry commits", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-unconfirmed-clear-fail-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: makeFakeAgySpawn(invocations, (prompt) => ({ reply: `reply:${prompt}`, totalTokens: 250_000 })),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const setupPort = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await setupPort.bind({ originKey: "slack/dm/UNCONFIRMED-CLEAR", epoch: 1, repo: workspace });
			const sessionId = binding.sessionId;
			const opRef = "gw-unconfirmed-1";
			const opKey = `agy_op:${sessionId}:${opRef}`;
			const seededAt = Date.now();
			store.core.metaSet(
				opKey,
				JSON.stringify({
					status: "terminal_ok",
					submitted: true,
					commandId: "cmd-1",
					turnId: "turn-1",
					acceptedAt: seededAt,
					startedAt: seededAt,
					terminalAt: seededAt,
					replyText: "done",
					terminationUnconfirmed: true,
				}),
			);
			let failClear = true;
			const originalMetaSet = store.core.metaSet.bind(store.core);
			store.core.metaSet = ((key: string, value: string) => {
				if (failClear && key === opKey) throw new Error("transient unconfirmed clear failure");
				return originalMetaSet(key, value);
			}) as typeof store.core.metaSet;
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			let blockedCode: string | undefined;
			try {
				await port.send({
					sessionId,
					repo: workspace,
					text: "blocked by retained fence",
					opRef: "gw-unconfirmed-blocked",
					busyWaitMs: 30,
				});
			} catch (error) {
				if (error instanceof GjcCliError) blockedCode = String((error.details as { code?: unknown } | undefined)?.code);
			}
			expect(blockedCode).toBe("busy");
			expect(invocations).toHaveLength(0);
			failClear = false;
			store.core.metaSet = originalMetaSet as typeof store.core.metaSet;
			await port.status({ sessionId, repo: workspace, opRef });
			const persisted = JSON.parse(store.core.metaGet(opKey) ?? "{}") as { terminationUnconfirmed?: boolean };
			expect(persisted.terminationUnconfirmed).toBeUndefined();
		} finally {
			await client.stop();
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});

	test("a failed agy compaction captures a safe diagnostic detail on exit_1", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-compact-failure-"));
		const workspace = join(home, "workspace");
		const invocations: FakeTurnInvocation[] = [];
		const client = new AgyClient({
			executable: "/usr/local/bin/agy",
			stateDir: join(home, "broker", "agy"),
			gatewayHome: home,
			cwd: workspace,
			spawn: makeFakeAgySpawn(invocations, (prompt) => ({ reply: `reply:${prompt}` }), undefined, {
				compactExitCode: 1,
				compactStderr: "compact failed: /home/alice/.agy/session.db is locked\n",
			}),
		});
		const authority = { canonicalAgentDir: client.agentDir, identity: `agy:${client.agentDir}` };
		const store = await Store.open(join(home, "gateway.db"), { authority });
		try {
			const port = new AgySessionPort({
				gatewayHome: home,
				workspace,
				database: store,
				client,
				config: { serverMode: "attached", sandbox: true },
				authority,
			});
			const binding = await port.bind({ originKey: "slack/dm/COMPACT-FAIL", epoch: 1, repo: workspace });
			await port.request({
				sessionId: binding.sessionId,
				repo: workspace,
				text: "seed conversation",
				opRef: "gw-compact-fail-1",
				pollMs: 1,
				maxWaitMs: 5_000,
			});
			const result = await port.runCompaction({
				sessionId: binding.sessionId,
				repo: workspace,
				originKey: "slack/dm/COMPACT-FAIL",
			});
			expect(result).toEqual({
				status: "failed",
				code: "exit_1",
				detail: "compact failed: [path]",
				answered: true,
			});
		} finally {
			await client.stop();
			store.close();
			await rm(home, { recursive: true, force: true });
		}
	});
});
