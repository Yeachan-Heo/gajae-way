import { afterEach, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createDiscordMessageCreateHandler, decideInbound, ReconnectingGateway } from "../../adapter-discord/src/main";
import { discordMessageOrigin } from "../../adapter-discord/src/origin";
import { snowflakeFromTimestamp } from "../../adapter-discord/src/recovery";
import { GajaewayClient } from "../../sdk/src/index";
import type { GatewayConfig } from "../src/config";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, sessionPortFromResponder, sessionPortFromScript } from "./session-port.fake";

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

test("a concurrent child messageCreate waits for the root trigger's durable acceptance", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-thread-race-concurrent-"));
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
	const steers: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (originKey, epoch) => `session-${originKey}-${epoch}`,
		respond: async (_sessionId, text) => {
			turns.push(text);
			return "acknowledged";
		},
		onSteer: (input) => {
			steers.push(input.text);
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	client = await GajaewayClient.connectSocket(config.socketPath);

	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const mentionId = snowflakeFromTimestamp(now - 30_000);
	const triggerContent = `<@${bot.id}> what is the thread about?`;
	const mentionContent = `<@${bot.id}> and one more detail`;
	const mention = {
		id: mentionId,
		content: mentionContent,
		author: { id: "human-1", username: "alice" },
		channel: { id: triggerId, type: 11, parentId: "channel-1" },
		mentions: { has: (user: unknown) => user === bot },
		createdTimestamp: now - 30_000,
	};
	let historyFetchStarted!: () => void;
	const fetchStarted = new Promise<void>((resolve) => {
		historyFetchStarted = resolve;
	});
	let releaseHistory!: () => void;
	const historyGate = new Promise<void>((resolve) => {
		releaseHistory = resolve;
	});
	const threadChannel = {
		id: triggerId,
		type: 11,
		parentId: "channel-1",
		messages: {
			async fetch(options: { after?: string; limit: number }) {
				if (options.after === undefined) {
					historyFetchStarted();
					await historyGate;
				}
				return [mention];
			},
		},
	};
	const trigger = {
		id: triggerId,
		content: triggerContent,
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
			channels: { "channel-1": { engagement: "open" } },
		} as never,
		undefined,
		undefined,
		join(directory, "recovery-cursor.json"),
		() => bot,
		client,
		async () => {},
	);
	const handler = createDiscordMessageCreateHandler(adapter, {
		getBotUser: () => bot,
		channels: { "channel-1": { engagement: "open" } },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	let historyReleased = false;
	const releaseHistoryOnce = () => {
		if (historyReleased) return;
		historyReleased = true;
		releaseHistory();
	};
	try {
		handler(trigger);
		await fetchStarted;
		handler(mention);
		await Bun.sleep(50);
		expect(turns).toHaveLength(0);
		expect(steers).toHaveLength(0);
		releaseHistoryOnce();
		for (let attempt = 0; attempt < 400 && turns.length < 1; attempt++) await Bun.sleep(10);
		expect(turns.length).toBeGreaterThanOrEqual(1);
		// The root trigger is the first admitted turn and carries the child reply in
		// its joined-thread history; the child lands afterward as a steer or a later turn.
		expect(turns[0]).toContain(triggerContent);
		expect(turns[0]).toContain(mentionContent);
		for (let attempt = 0; attempt < 400 && steers.length === 0 && turns.length < 2; attempt++) await Bun.sleep(10);
		const childText = steers[0] ?? turns[1];
		expect(childText).toContain(mentionContent);
		expect(turns[0]).toContain(triggerContent);
		await Bun.sleep(50);
	} finally {
		releaseHistoryOnce();
	}
});

test("a thread mention missed during restart opens its own turn alongside the joined-thread snapshot", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-thread-race-mention-"));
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
	const triggerId = snowflakeFromTimestamp(now - 120_000);
	const helperReplyId = snowflakeFromTimestamp(now - 90_000);
	const mentionId = snowflakeFromTimestamp(now - 60_000);
	const laterHelperReplyId = snowflakeFromTimestamp(now - 30_000);
	const helperText = "The helper bot already answered: the build is green.";
	const laterHelperText = "The helper bot added a follow-up note.";
	const mentionText = `<@${bot.id}> also check the failing test`;
	const helperReply = {
		id: helperReplyId,
		content: helperText,
		author: { id: "helper-bot", bot: true, username: "helper" },
		channel: { id: triggerId, type: 11, parentId: "channel-1" },
		mentions: { has: () => false },
		createdTimestamp: now - 90_000,
	};
	const mentionReply = {
		id: mentionId,
		content: mentionText,
		author: { id: "human-1", username: "alice" },
		channel: { id: triggerId, type: 11, parentId: "channel-1" },
		mentions: { has: (user: unknown) => user === bot },
		createdTimestamp: now - 60_000,
	};
	const laterHelperReply = {
		id: laterHelperReplyId,
		content: laterHelperText,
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
				return [helperReply, mentionReply, laterHelperReply].filter((reply) => BigInt(reply.id) > BigInt(after));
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
		createdTimestamp: now - 120_001,
		startThread: async () => {
			throw Object.assign(new Error("Thread already created"), { code: 160004 });
		},
	};
	const parentChannel = {
		id: "channel-1",
		type: 0,
		messages: {
			async fetch(options: { after?: string; limit: number }) {
				const after = options.after ?? "0";
				return BigInt(triggerId) > BigInt(after) ? [trigger] : [];
			},
		},
		threads: {
			fetchActive: async () => ({ threads: [threadChannel] }),
			fetchArchived: async () => ({ threads: [], hasMore: false }),
		},
	};
	let threadFetches = 0;
	const discord = {
		channels: {
			fetch: async (id: string) => {
				if (id === "channel-1") return parentChannel;
				if (id === triggerId) {
					// The first fetch is the parent trigger's backfill; the second is the
					// thread recovery pass, which runs after the trigger turn settles.
					if (threadFetches++ > 0) {
						for (let attempt = 0; attempt < 400 && turns.length < 1; attempt++) await Bun.sleep(5);
						await Bun.sleep(200);
					}
					return threadChannel;
				}
				return undefined;
			},
		},
	};
	adapter = new ReconnectingGateway(
		"socket",
		discord as never,
		{
			tokenFile: "token",
			token: "redacted",
			configPath: "config",
			channels: { "channel-1": { engagement: "open" } },
		} as never,
		undefined,
		undefined,
		join(directory, "recovery-cursor.json"),
		() => bot,
		client,
		async () => {},
	);
	await adapter.recoverMissedMessages();
	for (let attempt = 0; attempt < 400 && turns.length < 2; attempt++) await Bun.sleep(10);
	expect(turns).toHaveLength(2);
	expect(turns[0]).toContain(helperText);
	expect(turns[0]).toContain(laterHelperText);
	expect(turns[0]?.indexOf(helperText)).toBeLessThan(turns[0]?.indexOf(laterHelperText) ?? -1);
	expect(turns[0]).toContain(mentionText);
	expect(turns[1]).toContain(mentionText);
	await Bun.sleep(50);
	expect(turns).toHaveLength(2);
});

test("an unmentioned human follow-up in a mention-open thread gets its own turn after restart recovery", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-thread-race-followup-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { "channel-1": { engagement: "mention-open" } },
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
	const triggerId = snowflakeFromTimestamp(now - 120_000);
	const followUpId = snowflakeFromTimestamp(now - 60_000);
	const followUpText = "a human follow up without any mention";
	const followUp = {
		id: followUpId,
		content: followUpText,
		author: { id: "human-1", username: "alice" },
		channel: { id: triggerId, type: 11, parentId: "channel-1" },
		mentions: { has: () => false },
		createdTimestamp: now - 60_000,
	};
	const threadChannel = {
		id: triggerId,
		type: 11,
		parentId: "channel-1",
		messages: {
			async fetch(options: { after?: string; limit: number }) {
				const after = options.after ?? "0";
				return BigInt(followUpId) > BigInt(after) ? [followUp] : [];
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
		createdTimestamp: now - 120_001,
		startThread: async () => {
			throw Object.assign(new Error("Thread already created"), { code: 160004 });
		},
	};
	const parentChannel = {
		id: "channel-1",
		type: 0,
		messages: {
			async fetch(options: { after?: string; limit: number }) {
				const after = options.after ?? "0";
				return BigInt(triggerId) > BigInt(after) ? [trigger] : [];
			},
		},
		threads: {
			fetchActive: async () => ({ threads: [threadChannel] }),
			fetchArchived: async () => ({ threads: [], hasMore: false }),
		},
	};
	let threadFetches = 0;
	const discord = {
		channels: {
			fetch: async (id: string) => {
				if (id === "channel-1") return parentChannel;
				if (id === triggerId) {
					// The first fetch is the parent trigger's history snapshot; the second is
					// the thread recovery pass, which runs after the trigger turn settles.
					if (threadFetches++ > 0) {
						for (let attempt = 0; attempt < 400 && turns.length < 1; attempt++) await Bun.sleep(5);
						await Bun.sleep(200);
					}
					return threadChannel;
				}
				return undefined;
			},
		},
	};
	adapter = new ReconnectingGateway(
		"socket",
		discord as never,
		{
			tokenFile: "token",
			token: "redacted",
			configPath: "config",
			channels: { "channel-1": { engagement: "mention-open" } },
		} as never,
		undefined,
		undefined,
		join(directory, "recovery-cursor.json"),
		() => bot,
		client,
		async () => {},
	);
	await adapter.recoverMissedMessages();
	for (let attempt = 0; attempt < 400 && turns.length < 2; attempt++) await Bun.sleep(10);
	expect(turns).toHaveLength(2);
	expect(turns[0]).toContain("what is the build status?");
	expect(turns[1]).toContain(followUpText);
	await Bun.sleep(50);
	expect(turns).toHaveLength(2);
});
