import { describe, expect, test } from "bun:test";
import { chmod, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ReconnectingGateway } from "../../adapter-discord/src/main";
import type { SlackWebApi } from "../../adapter-slack/src/api";
import { resolveSlackMessageOrigin, slackMessageId } from "../../adapter-slack/src/origin";
import { liveGateway, stopLiveGatewaysAfterEach } from "../../adapter-slack/test/live-gateways";
import { bootGateway } from "../src/boot";

stopLiveGatewaysAfterEach();

async function writeFakeAgyBinary(dir: string, logFile: string): Promise<string> {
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
  console.log("gemini-4-neon-low            Gemini Neon (Low)");
  console.log("gemini-4-neon-medium         Gemini Neon (Medium)");
  process.exit(0);
}

const convIdx = args.indexOf("--conversation");
const modelIdx = args.indexOf("--model");
const model = modelIdx >= 0 ? args[modelIdx + 1] : "default";
const convFile = join(${JSON.stringify(dir)}, "conv-seq.txt");
let convId = convIdx >= 0 ? args[convIdx + 1] : undefined;
if (!convId) {
  const next = existsSync(convFile) ? Number(readFileSync(convFile, "utf8")) + 1 : 1;
  writeFileSync(convFile, String(next));
  convId = "agy-sd-conv-" + next;
}

const stdinText = await new Response(Bun.stdin.stream()).text();
const lines = stdinText.split("\\n").filter((l) => l.trim().length > 0);
const last = lines.length > 0 ? JSON.parse(lines[lines.length - 1]) : { message: { content: "" } };
const content = String(last.message?.content ?? "");
appendFileSync(${JSON.stringify(logFile)}, JSON.stringify({ args, convId, model, content }) + "\\n");

console.log(JSON.stringify({ event: "init", conversation_id: convId, init: { model, cwd: process.cwd() } }));
console.log(JSON.stringify({ event: "step_update", step_update: { conversation_id: convId, step_index: 0, state: "DONE", step_type: "user_input" } }));
let reply = "**done** [" + convId + ":" + model + "] — see [docs](https://example.com)";
if (content.includes("REACT_TEST")) reply = "[REACT:👍]";
console.log(JSON.stringify({ event: "step_update", step_update: { conversation_id: convId, step_index: 1, state: "DONE", step_type: "agent_response", text_delta: reply } }));
console.log(JSON.stringify({ event: "result", result: { conversation_id: convId, status: "SUCCESS", response: reply, duration_seconds: 0.05, num_turns: 1 } }));
`;
	await writeFile(binPath, script, { mode: 0o755 });
	await chmod(binPath, 0o755);
	return binPath;
}

async function waitUntil<T>(fn: () => T | undefined, timeoutMs = 10_000): Promise<T> {
	const deadline = Date.now() + timeoutMs;
	while (Date.now() < deadline) {
		const value = fn();
		if (value !== undefined) return value;
		await Bun.sleep(25);
	}
	throw new Error(`waitUntil timed out after ${timeoutMs}ms`);
}

describe("Slack + Discord real adapters over engine=agy", () => {
	test("delivers Slack mrkdwn/threads/reactions and Discord channel replies + /model set via agy", async () => {
		const home = await mkdtemp(join(tmpdir(), "gajaeway-agy-sd-"));
		const binDir = join(home, "bin");
		await mkdir(binDir, { recursive: true });
		const logFile = join(home, "agy-calls.jsonl");
		const fakeAgy = await writeFakeAgyBinary(binDir, logFile);
		const socketPath = join(home, "gateway.sock");
		const ownerDiscord = "1000000000000000001";

		await writeFile(
			join(home, "config.json"),
			JSON.stringify(
				{
					schemaVersion: 1,
					engine: "agy",
					socketPath,
					model: "gemini-4-neon-low",
					dmPolicy: "open",
					memory: { seedDefaultMonitors: false },
					channels: {
						"slack:C-SD-1": { engagement: "mention-open" },
						"discord:D-SD-1": { engagement: "mention-open" },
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
		const slackPosts: Array<{ channel: string; text: string; threadTs?: string }> = [];
		const slackReactions: Array<{ channel: string; ts: string; name: string }> = [];
		const discordPosts: Array<{ channelId: string; content: string }> = [];

		try {
			const slackApi: Pick<SlackWebApi, "postMessage" | "addReaction" | "removeReaction"> = {
				async postMessage(channel, text, threadTs) {
					slackPosts.push({ channel, text, ...(threadTs === undefined ? {} : { threadTs }) });
					return { ts: `${Date.now() / 1000}`, channel };
				},
				async addReaction(channel, ts, name) {
					slackReactions.push({ channel, ts, name });
				},
				async removeReaction() {},
			};
			const slackAdapter = liveGateway(socketPath, slackApi);
			await slackAdapter.connect();

			const discordClient = {
				channels: {
					async fetch(channelId: string) {
						return {
							id: channelId,
							isTextBased: () => true,
							async send(payload: string | { content?: string }) {
								const content = typeof payload === "string" ? payload : (payload.content ?? "");
								discordPosts.push({ channelId, content });
								return { id: `dc-out-${discordPosts.length}` };
							},
							async sendTyping() {},
						};
					},
				},
				application: undefined,
			};
			const discordAdapter = new ReconnectingGateway(
				socketPath,
				discordClient as never,
				{ tokenFile: "token", token: "redacted", configPath: "config", channels: {} } as never,
			);
			discordAdapter.setAppOwnerIds([ownerDiscord]);
			await discordAdapter.connect();

			// 1. Slack mention -> Markdown converted to mrkdwn in thread
			const slackOrigin = resolveSlackMessageOrigin({ channel: "C-SD-1", user: "U-SL", ts: "1726543210.000100" }, true);
			const sl1 = await slackAdapter.requestInbound(
				slackMessageId("C-SD-1", "1726543210.000100"),
				slackOrigin,
				"hello slack",
				{ mentioned: true, explicitMention: true, group: true, authorId: "U-SL", authorName: "Alice" },
				"2026-12-20T00:00:01.000Z",
			);
			expect(sl1?.engaged).toBe(true);
			const post1 = await waitUntil(() => slackPosts[0]);
			expect(post1.channel).toBe("C-SD-1");
			expect(post1.threadTs).toBe("1726543210.000100");
			expect(post1.text).toContain("*done*");
			expect(post1.text).toContain("<https://example.com|docs>");
			const slackConv = post1.text.match(/\[(agy-sd-conv-\d+):gemini-4-neon-low\]/)?.[1];
			expect(slackConv).toBeDefined();

			// 2. Slack reaction reply (`[REACT:👍]`) settles via Slack addReaction API
			await slackAdapter.requestInbound(
				slackMessageId("C-SD-1", "1726543215.000200"),
				slackOrigin,
				"REACT_TEST please",
				{ mentioned: true, explicitMention: true, group: true, authorId: "U-SL", authorName: "Alice" },
				"2026-12-20T00:00:05.000Z",
			);
			const reaction = await waitUntil(() => slackReactions[0]);
			expect(reaction.channel).toBe("C-SD-1");
			expect(reaction.name).toBe("+1");

			// 3. Discord mention -> isolated agy conversation + /model set live switch
			const discordOrigin = { platform: "discord", kind: "channel", conversationId: "D-SD-1" } as const;
			const dc1 = await discordAdapter.requestInbound("dc-1", discordOrigin, "hello discord", {
				mentioned: true,
				explicitMention: true,
				group: true,
				authorId: ownerDiscord,
				authorName: "Owner",
			});
			expect(dc1?.engaged).toBe(true);
			const dcPost1 = await waitUntil(() => discordPosts[0]);
			const discordConv = dcPost1.content.match(/\[(agy-sd-conv-\d+):gemini-4-neon-low\]/)?.[1];
			expect(discordConv).toBeDefined();
			expect(discordConv).not.toBe(slackConv);

			await discordAdapter.requestInbound("dc-model", discordOrigin, "/model set gemini-4-neon-medium", {
				mentioned: true,
				explicitMention: true,
				group: true,
				authorId: ownerDiscord,
				authorName: "Owner",
			});
			await waitUntil(() => discordPosts[1]);

			const beforeDc2 = discordPosts.length;
			await discordAdapter.requestInbound("dc-2", discordOrigin, "turn after model set", {
				mentioned: true,
				explicitMention: true,
				group: true,
				authorId: ownerDiscord,
				authorName: "Owner",
			});
			const dcPost2 = await waitUntil(() => discordPosts[beforeDc2]);
			expect(dcPost2.content).toContain(`[${discordConv}:gemini-4-neon-medium]`);

			// Verify fake-agy log recorded `--conversation` resume + switched `--model`
			const calls = (await readFile(logFile, "utf8"))
				.trim()
				.split("\n")
				.map((line) => JSON.parse(line) as { convId: string; model: string; args: string[]; content: string });
			const switchedCall = calls.find((c) => c.content.includes("turn after model set"));
			expect(switchedCall?.convId).toBe(discordConv);
			expect(switchedCall?.model).toBe("gemini-4-neon-medium");
			expect(switchedCall?.args).toContain("--conversation");
		} finally {
			await gateway.stop("test complete");
			await rm(home, { recursive: true, force: true });
		}
	}, 20_000);
});
