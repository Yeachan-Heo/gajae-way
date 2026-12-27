import { afterEach, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { decideInbound, ReconnectingGateway } from "../../adapter-discord/src/main";
import { discordMessageOrigin } from "../../adapter-discord/src/origin";
import { snowflakeFromTimestamp } from "../../adapter-discord/src/recovery";
import { GajaewayClient } from "../../sdk/src/index";
import type { GatewayConfig } from "../src/config";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, sessionPortFromResponder } from "./session-port.fake";

let directory = "";
let server: GatewayServer | undefined;
let client: GajaewayClient | undefined;
let adapter: ReconnectingGateway | undefined;

afterEach(async () => {
	if (adapter) {
		await adapter.cursorsFlushed;
		adapter.cancelRecoveryRetry();
		adapter = undefined;
	}
	await client?.close();
	client = undefined;
	await server?.stop();
	server = undefined;
	if (directory) await rm(directory, { recursive: true, force: true });
	directory = "";
});

test("losing the Discord thread-creation race puts existing thread replies in the first turn context", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-thread-race-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { "channel-1": { engagement: "open" } },
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const sessionPort = sessionPortFromResponder({
		bind: async (originKey, epoch) => `session-${originKey}-${epoch}`,
		respond: async (_sessionId, text) => {
			turns.push(text);
			return "acknowledged";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	client = await GajaewayClient.connectSocket(config.socketPath);

	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const replyId = snowflakeFromTimestamp(now - 30_000);
	const replyText = "The helper bot already answered: the build is green.";
	const reply = {
		id: replyId,
		content: replyText,
		author: { id: "helper-bot", bot: true, username: "helper" },
		channel: { id: triggerId, type: 11, parentId: "channel-1" },
		mentions: { has: () => false },
		createdTimestamp: now - 30_000,
	};
	const threadChannel = {
		id: triggerId,
		type: 11,
		parentId: "channel-1",
		messages: {
			async fetch(options: { after?: string; limit: number }) {
				const after = options.after ?? "0";
				return BigInt(replyId) > BigInt(after) ? [reply] : [];
			},
		},
	};
	const trigger = {
		id: triggerId,
		content: `<@${bot.id}> what is the build status?`,
		author: { id: "human-1", username: "alice" },
		channel: { id: "channel-1", type: 0, name: "general" },
		guild: { name: "guild" },
		mentions: { has: (user: unknown) => user === bot },
		createdTimestamp: now - 60_001,
		startThread: async () => {
			throw Object.assign(new Error("Thread already created"), { code: 160004 });
		},
	};
	const discord = {
		channels: {
			fetch: async (id: string) => (id === triggerId ? threadChannel : undefined),
		},
	};
	adapter = new ReconnectingGateway(
		"socket",
		discord as never,
		{
			tokenFile: "token",
			token: "redacted",
			configPath: "config",
			channels: {},
		} as never,
		undefined,
		undefined,
		join(directory, "recovery-cursor.json"),
		() => bot,
		client,
		async () => {},
	);
	const engagement = decideInbound(trigger as never, bot, undefined);
	if (!engagement) throw new Error("expected mention engagement");
	const channelOrigin = discordMessageOrigin(trigger as never);
	const threadOrigin = await adapter.prepareThreadOrigin(trigger as never, engagement, channelOrigin);
	expect(threadOrigin).toEqual({
		platform: "discord",
		kind: "thread",
		conversationId: triggerId,
		parentId: "channel-1",
		threadVisibility: "public",
	});

	const sent = await adapter.requestInboundResult(
		triggerId,
		threadOrigin,
		trigger.content,
		engagement,
		new Date(now - 60_001).toISOString(),
	);
	expect(sent.verdict).toBe("acked");
	for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(10);
	expect(turns).toHaveLength(1);
	expect(turns[0]).toContain(replyText);
	await Bun.sleep(50);
	expect(turns).toHaveLength(1);
});
