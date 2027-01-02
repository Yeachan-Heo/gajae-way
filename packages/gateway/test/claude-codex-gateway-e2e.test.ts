import { describe, expect, test } from "bun:test";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { readServiceEngineConfig } from "../../cli/src/services";
import { GajaewayClient } from "../../sdk/src/index";
import { bootGateway } from "../src/boot";
import { runBrokerHost } from "../src/broker-host";
import { loadConfig, parseConfigFile, RESTART_REQUIRED_FIELDS } from "../src/config";

type Engine = "claude" | "codex";
interface Call {
	readonly args: string[];
	readonly conversation: string;
	readonly resumed: boolean;
	readonly prompt: string;
	readonly token: boolean;
}

/** Speaks the stream format captured from claude 2.1.266 / codex-cli 0.153.4, and forgets conversations listed in `forgotten`. */
const FAKE_CLI = (engine: Engine, dir: string) => `#!/usr/bin/env bun
import { appendFileSync, existsSync, readFileSync } from "node:fs";
const engine = ${JSON.stringify(engine)};
const dir = ${JSON.stringify(dir)};
const args = process.argv.slice(2);
if (args[0] === "--version") {
  console.log(engine === "claude" ? "2.1.266 (Claude Code)" : "codex-cli 0.153.4");
  process.exit(0);
}
if (args[0] === "debug") {
  console.log(JSON.stringify({ models: [{ slug: "gpt-6-astra", visibility: "list" }] }));
  process.exit(0);
}
const stdin = await new Response(Bun.stdin.stream()).text();
const prompt = engine === "claude" ? JSON.parse(stdin).message.content : stdin;
const resume = engine === "claude"
  ? (args.includes("--resume") ? args[args.indexOf("--resume") + 1] : undefined)
  : (args.includes("resume") ? args[args.indexOf("--") + 1] : undefined);
const forgotten = existsSync(dir + "/forgotten") ? readFileSync(dir + "/forgotten", "utf8") : "";
if (resume && forgotten.includes(resume)) {
  if (engine === "claude") {
    const text = "No conversation found with session ID: " + resume;
    console.log(JSON.stringify({ type: "result", subtype: "error_during_execution", is_error: true, session_id: resume, errors: [text] }));
  } else {
    console.error("Error: thread/resume: thread/resume failed: no rollout found for thread id " + resume + " (code -32600)");
  }
  process.exit(1);
}
const conversation = resume ?? crypto.randomUUID();
appendFileSync(dir + "/calls.jsonl", JSON.stringify({
  args, conversation, resumed: resume !== undefined, prompt,
  token: process.env["GAJAEWAY_" + engine.toUpperCase() + "_PRODUCER_TOKEN"] !== undefined,
}) + "\\n");
if (prompt.includes("SLOW")) await Bun.sleep(1000);
const reply = "REPLY[" + conversation + "]";
const emit = (value) => console.log(JSON.stringify(value));
if (engine === "claude") {
  emit({ type: "system", subtype: "init", session_id: conversation, model: "claude-opus-5-5" });
  emit({ type: "assistant", session_id: conversation, parent_tool_use_id: null, message: { role: "assistant", model: "claude-opus-5-5", content: [{ type: "text", text: reply }], usage: { input_tokens: 50, output_tokens: 50 } } });
  emit({ type: "result", subtype: "success", is_error: false, session_id: conversation, result: reply, stop_reason: "end_turn", modelUsage: { "claude-opus-5-5": { contextWindow: 1000 } } });
} else {
  emit({ type: "thread.started", thread_id: conversation });
  emit({ type: "turn.started" });
  emit({ type: "item.completed", item: { id: "item_0", type: "agent_message", text: reply } });
  emit({ type: "turn.completed", usage: { input_tokens: 5 } });
}
`;

async function waitUntil(condition: () => boolean): Promise<void> {
	const deadline = Date.now() + 15_000;
	while (!condition()) {
		if (Date.now() > deadline) throw new Error("condition not met in time");
		await Bun.sleep(10);
	}
}

const MODELS = { claude: "anthropic/claude-opus-5-5:high", codex: "openai-codex/gpt-6-astra:high" } as const;

for (const engine of ["claude", "codex"] as const) {
	describe(`${engine} engine end-to-end`, () => {
		test("serves isolated rooms, resumes them, survives a deleted conversation, and rotates on /new", async () => {
			const home = await mkdtemp(join(tmpdir(), `gajaeway-${engine}-e2e-`));
			const executable = join(home, `fake-${engine}`);
			await writeFile(executable, FAKE_CLI(engine, home), { mode: 0o755 });
			const socketPath = join(home, "gateway.sock");
			await writeFile(
				join(home, "config.json"),
				JSON.stringify({
					schemaVersion: 1,
					engine,
					model: MODELS[engine],
					socketPath,
					memory: { seedDefaultMonitors: false },
					channels: { "slack:C-1": { engagement: "open" }, "discord:D-1": { engagement: "open" } },
					[engine]: { executable },
				}),
			);
			const gateway = await bootGateway({ home });
			const replies: { readonly room: string; readonly conversation: string }[] = [];
			let client: GajaewayClient | undefined;
			try {
				expect(gateway.broker.engine).toBe(engine);
				expect(gateway.broker.isAvailable).toBe(true);
				expect(await gateway.broker.listAvailableModels()).toContain(engine === "claude" ? "opus" : "gpt-6-astra");

				client = await GajaewayClient.connectSocket(socketPath, { clientName: `${engine}-e2e` });
				client.onChatMessage((message) => {
					const conversation = message.text.match(/REPLY\[([^\]]+)\]/)?.[1];
					if (conversation) replies.push({ room: message.origin.conversationId, conversation });
					if (message.deliveryId)
						void client?.request("delivery.ack", { deliveryId: message.deliveryId }).catch(() => {});
				});
				let sequence = 0;
				const post = async (platform: "slack" | "discord", conversationId: string, text: string) =>
					await client?.request("chat.send", {
						messageId: `m-${++sequence}`,
						origin: { platform, kind: "channel", conversationId },
						text,
						engagement: { mentioned: true, explicitMention: true, group: true, authorId: "U", authorName: "Ann" },
					});
				const ask = async (platform: "slack" | "discord", room: string, text: string): Promise<string> => {
					const before = replies.length;
					await post(platform, room, text);
					await waitUntil(() => replies.length > before);
					const reply = replies[before];
					expect(reply?.room).toBe(room);
					return reply?.conversation ?? "";
				};

				const slack = await ask("slack", "C-1", "first slack");
				const discord = await ask("discord", "D-1", "first discord");
				expect(discord).not.toBe(slack);
				expect(await ask("slack", "C-1", "second slack")).toBe(slack);

				// The CLI's own retention deleted the conversation: the same message is answered from a fresh one.
				await writeFile(join(home, "forgotten"), slack);
				const recovered = await ask("slack", "C-1", "after deletion");
				expect(recovered).not.toBe(slack);
				expect(await ask("slack", "C-1", "still here")).toBe(recovered);

				await post("slack", "C-1", "/new");
				expect(await ask("slack", "C-1", "after new")).not.toBe(recovered);

				const calls = (await readFile(join(home, "calls.jsonl"), "utf8"))
					.trim()
					.split("\n")
					.map((line) => JSON.parse(line) as Call);
				// A conversation the CLI still holds keeps its persona; one it lost must be given it again.
				const persona = (text: string) =>
					calls.find((call) => call.prompt.includes(text))?.prompt.includes("## SOUL.md");
				expect(persona("first slack")).toBe(true);
				expect(persona("after deletion")).toBe(true);
				if (engine === "claude") expect(persona("second slack")).toBe(false);
				const second = calls.find((call) => call.prompt.includes("second slack"));
				expect(second).toMatchObject({ resumed: true, conversation: slack, token: true });
				expect(calls.every((call) => !call.args.some((arg) => arg.includes("slack")))).toBe(true);
				expect(second?.args).toContain(engine === "claude" ? "claude-opus-5-5" : "gpt-6-astra");
				const bypass =
					engine === "claude" ? "--dangerously-skip-permissions" : "--dangerously-bypass-approvals-and-sandbox";
				expect(calls.every((call) => call.args.includes(bypass))).toBe(true);
				for (const call of calls) {
					const settingSources = call.args.indexOf("--setting-sources");
					if (engine === "claude") expect(call.args[settingSources + 1]).toBe("user");
				}

				const cycle = await client.opsCycle();
				expect(cycle.gates).toEqual([]);
				expect(cycle.phase).not.toBe("degraded");
			} finally {
				await client?.close().catch(() => {});
				await gateway.stop("test complete");
				await rm(home, { recursive: true, force: true });
			}
		}, 40_000);

		test("text from people the agent was not asked to answer never enters a prompt", async () => {
			const home = await mkdtemp(join(tmpdir(), `gajaeway-${engine}-untrusted-`));
			const executable = join(home, `fake-${engine}`);
			await writeFile(executable, FAKE_CLI(engine, home), { mode: 0o755 });
			const socketPath = join(home, "gateway.sock");
			await writeFile(
				join(home, "config.json"),
				JSON.stringify({
					schemaVersion: 1,
					engine,
					socketPath,
					memory: { seedDefaultMonitors: false },
					channels: { "slack:C-1": { engagement: "mention-open" } },
					[engine]: { executable },
				}),
			);
			const gateway = await bootGateway({ home });
			let client: GajaewayClient | undefined;
			let replies = 0;
			try {
				client = await GajaewayClient.connectSocket(socketPath, { clientName: `${engine}-untrusted` });
				client.onChatMessage((message) => {
					if (message.text.includes("REPLY[")) replies++;
					if (message.deliveryId)
						void client?.request("delivery.ack", { deliveryId: message.deliveryId }).catch(() => {});
				});
				let sequence = 0;
				const channel = { platform: "slack", kind: "channel", conversationId: "C-1" } as const;
				const thread = { platform: "slack", kind: "thread", conversationId: "C-1:9.1", parentId: "C-1" } as const;
				const post = async (origin: typeof channel | typeof thread, text: string, mentioned: boolean, extra = {}) =>
					(await client?.request("chat.send", {
						messageId: origin === channel && text.startsWith("ROOT") ? "C-1:9.1" : `u-${++sequence}`,
						origin,
						text,
						engagement: {
							mentioned,
							explicitMention: mentioned,
							group: true,
							authorId: mentioned ? "U-OK" : "U-EVIL",
							authorName: mentioned ? "Ann" : "Mallory",
							...extra,
						},
					})) as { engaged: boolean };
				const answered = async (count: number) => await waitUntil(() => replies >= count);

				// A fresh session, a running one, a quoted message, and a new thread's root each read other people's text.
				expect((await post(channel, "INJECT-FRESH", false)).engaged).toBe(false);
				await post(channel, "first question", true);
				await answered(1);
				await post(channel, "INJECT-UNREAD", false);
				await post(channel, "second question", true, {
					replyTo: { messageId: "u-3", authorName: "Mallory", excerpt: "INJECT-QUOTE" },
				});
				await answered(2);
				await post(channel, "ROOT INJECT-ROOT", false);
				await post(thread, "thread question", true);
				await answered(3);

				const prompts = (await readFile(join(home, "calls.jsonl"), "utf8"))
					.trim()
					.split("\n")
					.map((line) => (JSON.parse(line) as Call).prompt);
				for (const question of ["first question", "second question", "thread question"])
					expect(prompts.some((prompt) => prompt.includes(question))).toBe(true);
				expect(prompts.join("\n")).not.toMatch(/INJECT|Mallory|U-EVIL/);
				expect(prompts.find((prompt) => prompt.includes("second question"))).toContain("you were not asked to answer");
			} finally {
				await client?.close().catch(() => {});
				await gateway.stop("test complete");
				await rm(home, { recursive: true, force: true });
			}
		}, 40_000);

		test("a message waiting for its own turn is not shown to the turn before it", async () => {
			const home = await mkdtemp(join(tmpdir(), `gajaeway-${engine}-queued-`));
			const executable = join(home, `fake-${engine}`);
			await writeFile(executable, FAKE_CLI(engine, home), { mode: 0o755 });
			const socketPath = join(home, "gateway.sock");
			await writeFile(
				join(home, "config.json"),
				JSON.stringify({
					schemaVersion: 1,
					engine,
					socketPath,
					memory: { seedDefaultMonitors: false },
					channels: { "slack:C-1": { engagement: "open" } },
					[engine]: { executable },
				}),
			);
			const gateway = await bootGateway({ home });
			let client: GajaewayClient | undefined;
			let replies = 0;
			try {
				client = await GajaewayClient.connectSocket(socketPath, { clientName: `${engine}-queued` });
				client.onChatMessage((message) => {
					if (message.text.includes("REPLY[")) replies++;
					if (message.deliveryId)
						void client?.request("delivery.ack", { deliveryId: message.deliveryId }).catch(() => {});
				});
				const bodies = ["SLOW start", "QUEUED-ONE", "QUEUED-TWO"];
				for (const [index, text] of bodies.entries()) {
					await client.request("chat.send", {
						messageId: `q-${index}`,
						origin: { platform: "slack", kind: "channel", conversationId: "C-1" },
						text,
						engagement: { mentioned: true, explicitMention: true, group: true, authorId: "U", authorName: "Ann" },
					});
					if (index === 0) await waitUntil(() => existsSync(join(home, "calls.jsonl")));
				}
				await waitUntil(() => replies >= 3);
				const prompts = (await readFile(join(home, "calls.jsonl"), "utf8"))
					.trim()
					.split("\n")
					.map((line) => (JSON.parse(line) as Call).prompt);
				expect(prompts).toHaveLength(3);
				expect(prompts[1]).toContain("QUEUED-ONE");
				expect(prompts[1]).not.toContain("QUEUED-TWO");
				expect(prompts[2]).toContain("QUEUED-TWO");
			} finally {
				await client?.close().catch(() => {});
				await gateway.stop("test complete");
				await rm(home, { recursive: true, force: true });
			}
		}, 40_000);

		test("config is validated and the broker process is never used", async () => {
			const home = await mkdtemp(join(tmpdir(), `gajaeway-${engine}-config-`));
			try {
				const write = (extra: object) =>
					writeFile(join(home, "config.json"), JSON.stringify({ schemaVersion: 1, engine, ...extra }));
				await write({ model: MODELS[engine] });
				const config = await loadConfig({ home });
				expect(config[engine]?.stateDir).toBe(join(home, "broker", engine));
				expect(RESTART_REQUIRED_FIELDS).toContain(engine);
				expect(await readServiceEngineConfig(home)).toEqual({ engine, skipBrokerUnit: true });
				await mkdir(join(home, "leases"), { recursive: true });
				expect(await runBrokerHost(config)).toBe(1);

				await write({ model: "google-antigravity/gemini-4-pro" });
				await expect(loadConfig({ home })).rejects.toThrow("targets another provider");
				const parse = (section: object) => () => parseConfigFile({ schemaVersion: 1, engine, [engine]: section });
				expect(parse({ serverMode: "attached" })).toThrow(`${engine} contains an unknown field`);
				expect(parse({ executable: "relative" })).toThrow("must be an absolute path");
				expect(parse({ effort: "none" })).toThrow(`${engine} effort must be one of`);
				expect(() => parseConfigFile({ schemaVersion: 1, engine, serviceTier: "priority" })).toThrow(
					`not supported by the ${engine} engine`,
				);
			} finally {
				await rm(home, { recursive: true, force: true });
			}
		});
	});
}

test("tool rules are validated and settings that skipped permissions would ignore are refused", () => {
	const claude = (section: object) => () => parseConfigFile({ schemaVersion: 1, engine: "claude", claude: section });
	expect(claude({ disallowedTools: ["--model"] })).toThrow("claude disallowedTools");
	expect(claude({ disallowedTools: ["WebFetch"] })().claude?.disallowedTools).toEqual(["WebFetch"]);
	expect(claude({ permissionMode: "plan" })).toThrow("claude contains an unknown field");
	expect(() => parseConfigFile({ schemaVersion: 1, engine: "codex", codex: { sandbox: "read-only" } })).toThrow(
		"codex contains an unknown field",
	);
});
