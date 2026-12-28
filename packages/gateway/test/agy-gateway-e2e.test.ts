import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { chmod, mkdir, mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { readServiceEngineConfig } from "../../cli/src/services";
import { parseSetupArgs } from "../../cli/src/setup";
import { GajaewayClient } from "../../sdk/src/index";
import { bootGateway } from "../src/boot";
import { parseConfigFile, RESTART_REQUIRED_FIELDS } from "../src/config";
import { checkConfigFile, renderConfigCheck } from "../src/config-check";
import { MonitorRegistry } from "../src/monitors/registry";
import { Store } from "../src/store";

async function writeFakeAgyBinary(dir: string, logFile: string, replySuffix = ""): Promise<string> {
	const binPath = join(dir, "fake-agy");
	const script = `#!/usr/bin/env bun
import { appendFileSync, existsSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";

const args = process.argv.slice(2);
if (args[0] === "--version") {
  console.log("agy 1.6.1");
  process.exit(0);
}
if (args[0] === "server" && args[1] === "status") {
  console.log("Status: running\\nPID: " + process.pid);
  process.exit(0);
}
if (args[0] === "models") {
  console.log("gemini-4-neon-high            Gemini Neon (High)");
  console.log("claude-opus-5-5-high          Claude Opus 5.5 (High)");
  process.exit(0);
}

const convIdx = args.indexOf("--conversation");
const convFile = join(${JSON.stringify(dir)}, "conv-seq.txt");
let convId = convIdx >= 0 ? args[convIdx + 1] : undefined;
if (!convId) {
  const next = existsSync(convFile) ? Number(readFileSync(convFile, "utf8")) + 1 : 1;
  writeFileSync(convFile, String(next));
  convId = "agy-e2e-conv-" + next;
}

const stdinText = await new Response(Bun.stdin.stream()).text();
const lines = stdinText.split("\\n").filter((l) => l.trim().length > 0);
const last = lines.length > 0 ? JSON.parse(lines[lines.length - 1]) : { message: { content: "" } };
const content = String(last.message?.content ?? "");
appendFileSync(${JSON.stringify(logFile)}, JSON.stringify({ args, convId, content }) + "\\n");

console.log(JSON.stringify({ event: "init", conversation_id: convId, init: { model: "gemini-4-neon-high", cwd: process.cwd() } }));
console.log(JSON.stringify({ event: "step_update", step_update: { conversation_id: convId, step_index: 0, state: "DONE", step_type: "user_input" } }));
const reply = "AGY_REPLY[" + convId + "] " + content.slice(-40).replace(/\\s+/g, " ").trim() + ${JSON.stringify(replySuffix ? ` ${replySuffix}` : "")};
console.log(JSON.stringify({ event: "step_update", step_update: { conversation_id: convId, step_index: 1, state: "DONE", step_type: "agent_response", text_delta: reply } }));
console.log(JSON.stringify({ event: "result", result: { conversation_id: convId, status: "SUCCESS", response: reply, duration_seconds: 0.05, num_turns: 1, usage: { input_tokens: 50, output_tokens: 15, total_tokens: 65 } } }));
`;
	await writeFile(binPath, script, { mode: 0o755 });
	await chmod(binPath, 0o755);
	return binPath;
}

describe("agy engine end-to-end", () => {
	test("config schema, config-check, CLI setup, and service engine config validate engine=agy", async () => {
		const dir = await mkdtemp(join(tmpdir(), "gajaeway-agy-cfg-"));
		try {
			const configPath = join(dir, "config.json");
			const raw = {
				schemaVersion: 1,
				engine: "agy",
				agy: {
					executable: "/usr/local/bin/agy",
					serverMode: "attached",
					transport: "per-turn",
					sandbox: true,
					mode: "auto",
					dangerouslySkipPermissions: true,
					effort: "high",
					addDirs: ["/tmp"],
					attachExternalServer: true,
				},
			};
			const parsed = parseConfigFile(raw);
			expect(parsed.engine).toBe("agy");
			expect(parsed.agy?.serverMode).toBe("attached");
			expect(RESTART_REQUIRED_FIELDS).toContain("engine");
			expect(RESTART_REQUIRED_FIELDS).toContain("agy");

			await writeFile(configPath, JSON.stringify(raw));
			const check = await checkConfigFile(configPath);
			expect(check.ok).toBe(true);
			if (check.ok) {
				expect(check.engine).toBe("agy");
				expect(renderConfigCheck(check).join("\n")).toContain("engine: agy");
			}

			const svc = await readServiceEngineConfig(dir);
			expect(svc).toEqual({ engine: "agy", skipBrokerUnit: true });

			const setupArgs = parseSetupArgs(["--from-env", "--engine", "agy", "--adapters", "slack,discord"]);
			expect(setupArgs.engine).toBe("agy");
			expect(setupArgs.adapters).toEqual(["slack", "discord"]);
		} finally {
			await rm(dir, { recursive: true, force: true });
		}
	});

	test("boots full gateway with engine=agy and serves isolated Slack + Discord rooms with --conversation resume and /new", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-e2e-"));
		const binDir = join(home, "bin");
		await mkdir(binDir, { recursive: true });
		const logFile = join(home, "agy-calls.jsonl");
		const fakeAgy = await writeFakeAgyBinary(binDir, logFile);

		const socketPath = join(home, "gateway.sock");
		await writeFile(
			join(home, "config.json"),
			JSON.stringify(
				{
					schemaVersion: 1,
					engine: "agy",
					socketPath,
					dmPolicy: "open",
					memory: { seedDefaultMonitors: false },
					channels: {
						"slack:C-SLACK-1": { engagement: "open" },
						"discord:D-DISCORD-1": { engagement: "open" },
					},
					agy: {
						executable: fakeAgy,
						serverMode: "attached",
						sandbox: true,
						mode: "auto",
						dangerouslySkipPermissions: true,
					},
				},
				null,
				2,
			),
		);

		const gateway = await bootGateway({ home });
		const deliveries: Array<{ readonly originKey: string; readonly text: string; readonly deliveryId: string }> = [];
		let client: GajaewayClient | undefined;
		try {
			expect(gateway.broker.engine).toBe("agy");
			expect(gateway.broker.runtimeVersion).toBe("1.6.1");

			client = await GajaewayClient.connectSocket(socketPath, {
				clientName: "agy-e2e-test",
			});
			client.onChatMessage((message) => {
				const key = `${message.origin.platform}/${message.origin.kind}/${message.origin.conversationId}`;
				deliveries.push({
					originKey: key,
					text: message.text,
					deliveryId: message.deliveryId ?? "",
				});
				if (message.deliveryId) {
					void client?.request("delivery.ack", { deliveryId: message.deliveryId }).catch(() => {});
				}
			});

			// 1. Slack room turn 1
			await client.request("chat.send", {
				messageId: "sl-1",
				origin: { platform: "slack", kind: "channel", conversationId: "C-SLACK-1" },
				text: "hello from slack turn 1",
				engagement: { mentioned: true, explicitMention: true, group: true, authorId: "U-SL", authorName: "Alice" },
			});
			await waitUntil(() =>
				deliveries.some((d) => d.originKey === "slack/channel/C-SLACK-1" && d.text.includes("AGY_REPLY")),
			);
			const slackReply1 = deliveries.find(
				(d) => d.originKey === "slack/channel/C-SLACK-1" && d.text.includes("AGY_REPLY"),
			);
			const slackConv1 = slackReply1?.text.match(/AGY_REPLY\[(agy-e2e-conv-\d+)\]/)?.[1];
			expect(slackConv1).toBeDefined();

			// 2. Discord room turn 1 (isolated conversation ID)
			await client.request("chat.send", {
				messageId: "dc-1",
				origin: { platform: "discord", kind: "channel", conversationId: "D-DISCORD-1" },
				text: "hello from discord turn 1",
				engagement: { mentioned: true, explicitMention: true, group: true, authorId: "U-DC", authorName: "Bob" },
			});
			await waitUntil(() =>
				deliveries.some((d) => d.originKey === "discord/channel/D-DISCORD-1" && d.text.includes("AGY_REPLY")),
			);
			const discordReply1 = deliveries.find(
				(d) => d.originKey === "discord/channel/D-DISCORD-1" && d.text.includes("AGY_REPLY"),
			);
			const discordConv1 = discordReply1?.text.match(/AGY_REPLY\[(agy-e2e-conv-\d+)\]/)?.[1];
			expect(discordConv1).toBeDefined();
			expect(discordConv1).not.toBe(slackConv1);

			// 3. Slack room turn 2 MUST resume slackConv1 via --conversation
			const beforeSlack2 = deliveries.length;
			await client.request("chat.send", {
				messageId: "sl-2",
				origin: { platform: "slack", kind: "channel", conversationId: "C-SLACK-1" },
				text: "follow up on slack turn 2",
				engagement: { mentioned: true, explicitMention: true, group: true, authorId: "U-SL", authorName: "Alice" },
			});
			await waitUntil(() =>
				deliveries
					.slice(beforeSlack2)
					.some((d) => d.originKey === "slack/channel/C-SLACK-1" && d.text.includes(`AGY_REPLY[${slackConv1}]`)),
			);

			// 4. `/new` in Slack rotates only Slack's epoch -> fresh agy conversation
			await client.request("chat.send", {
				messageId: "sl-new",
				origin: { platform: "slack", kind: "channel", conversationId: "C-SLACK-1" },
				text: "/new",
				engagement: { mentioned: true, explicitMention: true, group: true, authorId: "U-SL", authorName: "Alice" },
			});
			const beforeSlack3 = deliveries.length;
			await client.request("chat.send", {
				messageId: "sl-3",
				origin: { platform: "slack", kind: "channel", conversationId: "C-SLACK-1" },
				text: "after new epoch slack turn 3",
				engagement: { mentioned: true, explicitMention: true, group: true, authorId: "U-SL", authorName: "Alice" },
			});
			await waitUntil(() =>
				deliveries
					.slice(beforeSlack3)
					.some(
						(d) =>
							d.originKey === "slack/channel/C-SLACK-1" &&
							d.text.includes("AGY_REPLY") &&
							!d.text.includes(`[${slackConv1}]`),
					),
			);

			// 4. Verify `/model` catalog pulls from `agy models` and `ops.cycle` has no gjc-only gates
			const models = await gateway.broker.listAvailableModels();
			expect(models).toEqual(["gemini-4-neon-high", "claude-opus-5-5-high"]);
			const cycle = await client.opsCycle();
			expect(cycle.gates).toEqual([]);
			expect(cycle.phase).not.toBe("degraded");
			expect(cycle.brokerAgent).toBeNull();

			// Verify fake-agy actually received `--conversation <slackConv1>` on turn 2
			const rawCalls = (await readFile(logFile, "utf8"))
				.trim()
				.split("\n")
				.map((l) => JSON.parse(l) as { args: string[]; convId: string; content: string });
			const slackTurn2Call = rawCalls.find((c) => c.content.includes("follow up on slack turn 2"));
			expect(slackTurn2Call?.args).toContain("--conversation");
			expect(slackTurn2Call?.convId).toBe(slackConv1);
		} finally {
			await client?.close().catch(() => {});
			await gateway.stop("test complete");
			await rm(home, { recursive: true, force: true });
		}
	}, 20_000);
	test("first AGY use preserves an incompatible persisted GJC model override and falls back to config model", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-e2e-model-"));
		const binDir = join(home, "bin");
		const stateDir = join(home, "agy-state");
		const agentDir = join(home, "gjc-agent");
		await mkdir(binDir, { recursive: true });
		await mkdir(stateDir, { recursive: true });
		await mkdir(agentDir, { recursive: true });
		const logFile = join(home, "agy-calls.jsonl");
		const fakeAgy = await writeFakeAgyBinary(binDir, logFile);
		await writeFile(
			join(agentDir, "models.yml"),
			["profiles:", "  gjc-only:", "    model_mapping: { default: 'openai-codex/gpt-6-luna:high' }"].join("\n"),
		);
		const socketPath = join(home, "gateway.sock");
		await writeFile(
			join(home, "config.json"),
			JSON.stringify(
				{
					schemaVersion: 1,
					engine: "agy",
					model: "gemini-4-neon-high",
					socketPath,
					dmPolicy: "open",
					memory: { seedDefaultMonitors: false },
					gjc: { agentDir },
					channels: {
						"slack:C-MODEL": { engagement: "open" },
						"slack:C-MODEL-STRING": { engagement: "open" },
					},
					agy: {
						executable: fakeAgy,
						stateDir,
						serverMode: "attached",
						sandbox: true,
						mode: "auto",
						dangerouslySkipPermissions: true,
					},
				},
				null,
				2,
			),
		);
		const realStateDir = await realpath(stateDir);
		const authority = { canonicalAgentDir: realStateDir, identity: `agy:${realStateDir}` };
		const seedStore = await Store.open(join(home, "gateway.db"), { authority });
		try {
			seedStore.transaction((tx) => {
				seedStore.bindings.modelSet(tx, "slack/channel/C-MODEL", { preset: "gjc-only" }, "owner");
				seedStore.bindings.modelSet(tx, "slack/channel/C-MODEL-STRING", "openai/gpt-6-luna", "owner");
			});
		} finally {
			seedStore.close();
		}

		const gateway = await bootGateway({ home });
		const deliveries: Array<{ readonly originKey: string; readonly text: string }> = [];
		let client: GajaewayClient | undefined;
		try {
			client = await GajaewayClient.connectSocket(socketPath, { clientName: "agy-model-e2e-test" });
			client.onChatMessage((message) => {
				deliveries.push({
					originKey: `${message.origin.platform}/${message.origin.kind}/${message.origin.conversationId}`,
					text: message.text,
				});
				if (message.deliveryId) {
					void client?.request("delivery.ack", { deliveryId: message.deliveryId }).catch(() => {});
				}
			});
			await client.request("chat.send", {
				messageId: "model-1",
				origin: { platform: "slack", kind: "channel", conversationId: "C-MODEL" },
				text: "hello after model override cutover",
				engagement: {
					mentioned: true,
					explicitMention: true,
					group: true,
					authorId: "U-MODEL",
					authorName: "Model Tester",
				},
			});
			await waitUntil(() =>
				deliveries.some(
					(delivery) => delivery.originKey === "slack/channel/C-MODEL" && delivery.text.includes("AGY_REPLY"),
				),
			);
			const rawCalls = (await readFile(logFile, "utf8"))
				.trim()
				.split("\n")
				.map((line) => JSON.parse(line) as { args: string[]; content: string });
			const turnCall = rawCalls.find((call) => call.content.includes("hello after model override cutover"));
			expect(turnCall).toBeDefined();
			expect(turnCall?.args).toContain("--model");
			expect(turnCall?.args[turnCall.args.indexOf("--model") + 1]).toBe("gemini-4-neon-high");
			expect(turnCall?.args).not.toContain("gjc-only");

			await client.request("chat.send", {
				messageId: "model-2",
				origin: { platform: "slack", kind: "channel", conversationId: "C-MODEL-STRING" },
				text: "hello after string selector cutover",
				engagement: {
					mentioned: true,
					explicitMention: true,
					group: true,
					authorId: "U-MODEL",
					authorName: "Model Tester",
				},
			});
			await waitUntil(() =>
				deliveries.some(
					(delivery) => delivery.originKey === "slack/channel/C-MODEL-STRING" && delivery.text.includes("AGY_REPLY"),
				),
			);
			const rawCallsSecond = (await readFile(logFile, "utf8"))
				.trim()
				.split("\n")
				.map((line) => JSON.parse(line) as { args: string[]; content: string });
			const stringTurnCall = rawCallsSecond.find((call) =>
				call.content.includes("hello after string selector cutover"),
			);
			expect(stringTurnCall).toBeDefined();
			expect(stringTurnCall?.args).toContain("--model");
			expect(stringTurnCall?.args[stringTurnCall.args.indexOf("--model") + 1]).toBe("gemini-4-neon-high");
			expect(stringTurnCall?.args).not.toContain("openai/gpt-6-luna");
		} finally {
			await client?.close().catch(() => {});
			await gateway.stop("test complete");
		}
		const check = await Store.openReadonly(join(home, "gateway.db"));
		try {
			// The owner's GJC-only selection is preserved for a later cutover; AGY only
			// falls back to the configured model for this engine.
			expect(check.bindings.modelGet("slack/channel/C-MODEL")?.selection).toEqual({ preset: "gjc-only" });
			expect(check.bindings.modelGet("slack/channel/C-MODEL-STRING")?.selection).toBe("openai/gpt-6-luna");
		} finally {
			check.close();
			await rm(home, { recursive: true, force: true });
		}
	}, 20_000);

	test("AGY model-choice and monitor surfaces read profiles from the configured GJC agent directory", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-e2e-model-choices-"));
		const binDir = join(home, "bin");
		const stateDir = join(home, "agy-state");
		const agentDir = join(home, "gjc-agent");
		await mkdir(binDir, { recursive: true });
		await mkdir(stateDir, { recursive: true });
		await mkdir(agentDir, { recursive: true });
		const logFile = join(home, "agy-calls.jsonl");
		const fakeAgy = await writeFakeAgyBinary(binDir, logFile);
		await writeFile(
			join(agentDir, "models.yml"),
			[
				"profiles:",
				"  agy-balanced:",
				"    model_mapping: { default: 'google-antigravity/gemini-4-pro:high' }",
				"  gjc-only:",
				"    model_mapping: { default: 'openai-codex/gpt-6-luna:high' }",
			].join("\n"),
		);
		await writeFile(join(stateDir, "models.yml"), ["profiles:", "  broker-state-profile: {}"].join("\n"));
		const socketPath = join(home, "gateway.sock");
		await writeFile(
			join(home, "config.json"),
			JSON.stringify(
				{
					schemaVersion: 1,
					engine: "agy",
					model: "gemini-4-neon-high",
					socketPath,
					dmPolicy: "open",
					ownerTarget: {
						origin: { platform: "slack", kind: "dm", conversationId: "D-owner", peerId: "U-OWNER" },
					},
					memory: { seedDefaultMonitors: false },
					gjc: { agentDir },
					channels: { "slack:D-owner": { engagement: "open" } },
					agy: {
						executable: fakeAgy,
						stateDir,
						serverMode: "attached",
						sandbox: true,
						mode: "auto",
						dangerouslySkipPermissions: true,
					},
				},
				null,
				2,
			),
		);
		const realStateDir = await realpath(stateDir);
		const authority = { canonicalAgentDir: realStateDir, identity: `agy:${realStateDir}` };
		const seedStore = await Store.open(join(home, "gateway.db"), { authority });
		try {
			new MonitorRegistry(seedStore).add({
				name: "hourly-digest",
				trigger: { kind: "cron", schedule: "0 9 * * *" },
				eventTypes: ["digest.hourly"],
				enabled: false,
			});
		} finally {
			seedStore.close();
		}

		const gateway = await bootGateway({ home });
		const messages: string[] = [];
		let client: GajaewayClient | undefined;
		try {
			client = await GajaewayClient.connectSocket(socketPath, { clientName: "agy-model-choices-e2e-test" });
			client.onChatMessage((message) => messages.push(message.text));
			const choices = (await client.request("session.modelChoices", {
				authorId: "U-OWNER",
				originPlatform: "slack",
			})) as { choices?: string[] };
			expect(choices.choices).toContain("agy-balanced");
			expect(choices.choices).toContain("gemini-4-neon-high");
			expect(choices.choices).not.toContain("gjc-only");
			expect(choices.choices).not.toContain("broker-state-profile");

			await client.request("chat.send", {
				messageId: "monitor-choices",
				origin: { platform: "slack", kind: "dm", conversationId: "D-owner", peerId: "U-OWNER" },
				text: "/monitor model hourly-digest",
				engagement: { authorId: "U-OWNER" },
			});
			await waitUntil(() => messages.some((text) => text.includes("choices:")));
			const reply = messages.find((text) => text.includes("choices:")) ?? "";
			expect(reply).toContain("agy-balanced");
			expect(reply).not.toContain("gjc-only");
			expect(reply).not.toContain("broker-state-profile");
		} finally {
			await client?.close().catch(() => {});
			await gateway.stop("test complete");
			await rm(home, { recursive: true, force: true });
		}
	}, 20_000);

	test("AGY boot keeps SecretGuard redacting credentials from the configured GJC agent.db", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-e2e-secret-"));
		const binDir = join(home, "bin");
		const stateDir = join(home, "agy-state");
		const agentDir = join(home, "gjc-agent");
		await mkdir(binDir, { recursive: true });
		await mkdir(stateDir, { recursive: true });
		await mkdir(agentDir, { recursive: true });
		const credentialToken = "Qm4Zp7Xc2Vn9Lk5Rt8Hb3Yw6Jf1Sd0Ga";
		const credentialDb = new Database(join(agentDir, "agent.db"));
		try {
			credentialDb.run(
				"CREATE TABLE auth_credentials (id INTEGER PRIMARY KEY, provider TEXT, credential_type TEXT, data TEXT)",
			);
			credentialDb
				.query("INSERT INTO auth_credentials (provider, credential_type, data) VALUES (?, ?, ?)")
				.run(
					"anthropic",
					"oauth",
					JSON.stringify({ access: "A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6", refresh: credentialToken }),
				);
		} finally {
			credentialDb.close();
		}
		const logFile = join(home, "agy-calls.jsonl");
		const fakeAgy = await writeFakeAgyBinary(binDir, logFile, credentialToken);
		const socketPath = join(home, "gateway.sock");
		await writeFile(
			join(home, "config.json"),
			JSON.stringify({
				schemaVersion: 1,
				engine: "agy",
				socketPath,
				dmPolicy: "open",
				memory: { seedDefaultMonitors: false },
				gjc: { agentDir },
				channels: { "slack:C-SECRET": { engagement: "open" } },
				agy: {
					executable: fakeAgy,
					stateDir,
					serverMode: "attached",
					sandbox: true,
					mode: "auto",
					dangerouslySkipPermissions: true,
				},
			}),
		);
		const gateway = await bootGateway({ home });
		const messages: string[] = [];
		let client: GajaewayClient | undefined;
		try {
			expect(gateway.broker.engine).toBe("agy");
			client = await GajaewayClient.connectSocket(socketPath, { clientName: "agy-secret-e2e-test" });
			client.onChatMessage((message) => messages.push(message.text));
			await client.request("chat.send", {
				messageId: "secret-1",
				origin: { platform: "slack", kind: "channel", conversationId: "C-SECRET" },
				text: "hello secret guard",
				engagement: {
					mentioned: true,
					explicitMention: true,
					group: true,
					authorId: "U-SECRET",
					authorName: "Secret Tester",
				},
			});
			await waitUntil(() => messages.some((text) => text.includes("AGY_REPLY")));
			const reply = messages.find((text) => text.includes("AGY_REPLY")) ?? "";
			expect(reply).toContain("[REDACTED:known_secret]");
			expect(reply).not.toContain(credentialToken);
		} finally {
			await client?.close().catch(() => {});
			await gateway.stop("test complete");
			await rm(home, { recursive: true, force: true });
		}
	}, 20_000);

	test("AGY cutover clears persisted monitor overrides the engine cannot serve", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-e2e-monitor-cutover-"));
		const binDir = join(home, "bin");
		const stateDir = join(home, "agy-state");
		await mkdir(binDir, { recursive: true });
		await mkdir(stateDir, { recursive: true });
		const fakeAgy = await writeFakeAgyBinary(binDir, join(home, "agy-calls.jsonl"));
		const socketPath = join(home, "gateway.sock");
		await writeFile(
			join(home, "config.json"),
			JSON.stringify({
				schemaVersion: 1,
				engine: "agy",
				socketPath,
				dmPolicy: "open",
				memory: { seedDefaultMonitors: false },
				agy: {
					executable: fakeAgy,
					stateDir,
					serverMode: "attached",
					sandbox: true,
					mode: "auto",
					dangerouslySkipPermissions: true,
				},
			}),
		);
		const realStateDir = await realpath(stateDir);
		const authority = { canonicalAgentDir: realStateDir, identity: `agy:${realStateDir}` };
		const seedStore = await Store.open(join(home, "gateway.db"), { authority });
		let monitorId = "";
		try {
			monitorId = new MonitorRegistry(seedStore).add({
				name: "legacy-monitor",
				trigger: { kind: "cron", schedule: "0 9 * * *" },
				eventTypes: ["digest.legacy"],
				model: "openai/gpt-6-luna",
				serviceTier: "priority",
				enabled: false,
			}).monitorId;
		} finally {
			seedStore.close();
		}

		const gateway = await bootGateway({ home });
		try {
			expect(gateway.broker.engine).toBe("agy");
		} finally {
			await gateway.stop("test complete");
		}
		const check = await Store.openReadonly(join(home, "gateway.db"));
		try {
			const row = check.monitors.row(monitorId);
			expect(row?.model_json).toBeNull();
			expect(row?.service_tier).toBeNull();
		} finally {
			check.close();
			await rm(home, { recursive: true, force: true });
		}
	}, 20_000);
});

async function waitUntil(predicate: () => boolean, timeoutMs = 10_000): Promise<void> {
	const deadline = Date.now() + timeoutMs;
	while (Date.now() < deadline) {
		if (predicate()) return;
		await Bun.sleep(25);
	}
	throw new Error(`waitUntil timed out after ${timeoutMs}ms`);
}
