import { Database } from "bun:sqlite";
import { afterEach, expect, test } from "bun:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { MAX_FRAME_BYTES, originKey, ProtocolError } from "@gajae-gateway/protocol";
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
	client = await GajaewayClient.connectSocket(config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});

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
	client = await GajaewayClient.connectSocket(config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});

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
		// its joined-thread history; the child lands afterward as a steer, a later
		// turn, or unread context consumed by the root turn when it arrives before
		// dispatch prepares its context window.
		expect(turns[0]).toContain(triggerContent);
		expect(turns[0]).toContain(mentionContent);
		const threadKey = originKey({
			platform: "discord",
			kind: "thread",
			conversationId: triggerId,
			parentId: "channel-1",
			threadVisibility: "public",
		});
		for (let attempt = 0; attempt < 400; attempt++) {
			const child = database.inbox.messageRow(mentionId, threadKey);
			if (steers[0] !== undefined || turns[1] !== undefined || child?.state === "done") break;
			await Bun.sleep(10);
		}
		const childText = steers[0] ?? turns[1];
		if (childText !== undefined) expect(childText).toContain(mentionContent);
		else expect(database.inbox.messageRow(mentionId, threadKey)?.state).toBe("done");
		expect(turns[0]).toContain(triggerContent);
		await Bun.sleep(50);
	} finally {
		releaseHistoryOnce();
	}
});

test("a pending parent-origin root is reconciled to the joined thread with history before its child", async () => {
	const {
		database,
		client: threadClient,
		turns,
		steers,
	} = await openThreadRaceGateway("gajaeway-discord-root-reconcile-");
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const replyId = snowflakeFromTimestamp(now - 30_000);
	const childId = snowflakeFromTimestamp(now - 15_000);
	const replyText = "The helper bot already answered: the build is green.";
	const triggerContent = `<@${bot.id}> what is the build status?`;
	const childContent = `<@${bot.id}> and one more detail`;
	seedParentChannelRoot(database, triggerId, triggerContent, now - 60_000);

	const fixture = makeDiscordThreadRetry({
		directory,
		client: threadClient,
		bot,
		now,
		triggerId,
		triggerContent,
		reply: { id: replyId, content: replyText },
	});
	adapter = fixture.adapter;
	const threadOrigin = await adapter.prepareThreadOrigin(
		fixture.trigger as never,
		fixture.engagement,
		fixture.channelOrigin,
	);
	const child = childThreadMessage(bot, now, triggerId, childId, childContent);
	const childPromise = adapter.requestInboundResult(
		childId,
		threadOrigin,
		childContent,
		child.engagement,
		new Date(now - 15_000).toISOString(),
	);
	const rootSent = await adapter.requestInboundResult(
		triggerId,
		threadOrigin,
		triggerContent,
		fixture.engagement,
		new Date(now - 60_000).toISOString(),
	);
	const childSent = await childPromise;
	if (rootSent.verdict !== "acked") throw new Error("expected acked root");
	expect(rootSent.turnId).toEqual(expect.any(String));
	expect(childSent.verdict).toBe("acked");

	for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(10);
	expect(turns[0]).toContain(triggerContent);
	expect(turns[0]).toContain(replyText);
	const threadKey = originKey(threadOrigin);
	const childEvidence = { database, messageId: childId, originKey: threadKey };
	for (let attempt = 0; attempt < 400 && !childObserved(turns, steers, childContent, childEvidence); attempt++)
		await Bun.sleep(10);
	expect(childObserved(turns, steers, childContent, childEvidence)).toBe(true);
	const moved = database.inbox.messageRow(triggerId, threadKey);
	expect(moved?.origin_key).toBe(threadKey);
	expect(moved?.history_json).toContain(replyText);
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")).toBeUndefined();
	expect(database.inbox.contextRowByMessage(threadKey, triggerId)).toBeDefined();
	expect(database.inbox.contextRowByMessage("discord/channel/channel-1", triggerId)).toBeUndefined();
});

test("a processing parent-origin root holds its thread child until it reaches a terminal state", async () => {
	const {
		config,
		database,
		client: threadClient,
		turns,
	} = await openThreadRaceGateway("gajaeway-discord-root-processing-");
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const childId = snowflakeFromTimestamp(now - 15_000);
	const triggerContent = `<@${bot.id}> what is the build status?`;
	const childContent = `<@${bot.id}> and one more detail`;
	seedParentChannelRoot(database, triggerId, triggerContent, now - 60_000);
	setInboundState(config.dbPath, triggerId, "processing");

	const fixture = makeDiscordThreadRetry({
		directory,
		client: threadClient,
		bot,
		now,
		triggerId,
		triggerContent,
	});
	adapter = fixture.adapter;
	const threadOrigin = await adapter.prepareThreadOrigin(
		fixture.trigger as never,
		fixture.engagement,
		fixture.channelOrigin,
	);
	const child = childThreadMessage(bot, now, triggerId, childId, childContent);
	const childPromise = adapter.requestInboundResult(
		childId,
		threadOrigin,
		childContent,
		child.engagement,
		new Date(now - 15_000).toISOString(),
	);
	const attempt = await adapter.requestInboundResult(
		triggerId,
		threadOrigin,
		triggerContent,
		fixture.engagement,
		new Date(now - 60_000).toISOString(),
	);
	expect(attempt.verdict).toBe("unavailable");
	if (attempt.verdict !== "unavailable") throw new Error("expected unavailable");
	expect(attempt.failure).toBe("retryable");
	await Bun.sleep(50);
	expect(turns).toHaveLength(0);
	expect(database.inbox.messageExists(childId)).toBe(false);

	setInboundState(config.dbPath, triggerId, "done");
	const released = await adapter.requestInboundResult(
		triggerId,
		threadOrigin,
		triggerContent,
		fixture.engagement,
		new Date(now - 60_000).toISOString(),
	);
	if (released.verdict !== "acked") throw new Error("expected acked release");
	expect(released.turnId).toBeNull();
	const childSent = await childPromise;
	expect(childSent.verdict).toBe("acked");
	for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(10);
	expect(turns).toHaveLength(1);
	expect(turns[0]).toContain(childContent);
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")?.state).toBe("done");
	expect(database.inbox.messageRow(triggerId, originKey(threadOrigin))).toBeUndefined();
});

test("a terminal parent-origin root releases its thread child without re-running the root", async () => {
	const {
		config,
		database,
		client: threadClient,
		turns,
	} = await openThreadRaceGateway("gajaeway-discord-root-terminal-");
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const childId = snowflakeFromTimestamp(now - 15_000);
	const triggerContent = `<@${bot.id}> what is the build status?`;
	const childContent = `<@${bot.id}> and one more detail`;
	seedParentChannelRoot(database, triggerId, triggerContent, now - 60_000);
	setInboundState(config.dbPath, triggerId, "done");

	const fixture = makeDiscordThreadRetry({
		directory,
		client: threadClient,
		bot,
		now,
		triggerId,
		triggerContent,
	});
	adapter = fixture.adapter;
	const threadOrigin = await adapter.prepareThreadOrigin(
		fixture.trigger as never,
		fixture.engagement,
		fixture.channelOrigin,
	);
	const child = childThreadMessage(bot, now, triggerId, childId, childContent);
	const childPromise = adapter.requestInboundResult(
		childId,
		threadOrigin,
		childContent,
		child.engagement,
		new Date(now - 15_000).toISOString(),
	);
	await Bun.sleep(30);
	expect(turns).toHaveLength(0);
	const duplicate = await adapter.requestInboundResult(
		triggerId,
		threadOrigin,
		triggerContent,
		fixture.engagement,
		new Date(now - 60_000).toISOString(),
	);
	if (duplicate.verdict !== "acked") throw new Error("expected acked duplicate");
	expect(duplicate.turnId).toBeNull();
	const childSent = await childPromise;
	expect(childSent.verdict).toBe("acked");
	for (let attempt = 0; attempt < 400 && !turns.some((text) => text.includes(childContent)); attempt++)
		await Bun.sleep(10);
	expect(turns).toHaveLength(1);
	expect(turns[0]).toContain(childContent);
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")?.state).toBe("done");
	expect(database.inbox.messageRow(triggerId, originKey(threadOrigin))).toBeUndefined();
});

test("a terminal parent-origin duplicate retains its joined-thread snapshot for a child before backfill", async () => {
	const {
		config,
		database,
		client: threadClient,
		turns,
	} = await openThreadRaceGateway("gajaeway-discord-terminal-snapshot-");
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const replyId = snowflakeFromTimestamp(now - 40_000);
	const childId = snowflakeFromTimestamp(now - 15_000);
	const replyText = "The helper bot already answered: the build is green.";
	const triggerContent = `<@${bot.id}> what is the build status?`;
	const childContent = `<@${bot.id}> and one more detail`;
	seedParentChannelRoot(database, triggerId, triggerContent, now - 60_000);
	setInboundState(config.dbPath, triggerId, "done");

	const fixture = makeDiscordThreadRetry({
		directory,
		client: threadClient,
		bot,
		now,
		triggerId,
		triggerContent,
		reply: { id: replyId, content: replyText },
	});
	adapter = fixture.adapter;
	const threadOrigin = await adapter.prepareThreadOrigin(
		fixture.trigger as never,
		fixture.engagement,
		fixture.channelOrigin,
	);
	const child = childThreadMessage(bot, now, triggerId, childId, childContent);
	const childPromise = adapter.requestInboundResult(
		childId,
		threadOrigin,
		childContent,
		child.engagement,
		new Date(now - 15_000).toISOString(),
	);
	await Bun.sleep(30);
	expect(turns).toEqual([]);
	const duplicate = await adapter.requestInboundResult(
		triggerId,
		threadOrigin,
		triggerContent,
		fixture.engagement,
		new Date(now - 60_000).toISOString(),
	);
	if (duplicate.verdict !== "acked") throw new Error("expected acked duplicate");
	expect(duplicate.turnId).toBeNull();
	const childSent = await childPromise;
	expect(childSent.verdict).toBe("acked");
	for (let attempt = 0; attempt < 400 && !turns.some((text) => text.includes(childContent)); attempt++)
		await Bun.sleep(10);
	expect(turns).toHaveLength(1);
	expect(turns[0]).toContain(childContent);
	expect(turns[0]).toContain(replyText);
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")?.state).toBe("done");
	expect(database.inbox.messageRow(triggerId, originKey(threadOrigin))).toBeUndefined();
});

test("a swept parent-origin root releases its thread child instead of blocking on a missing row", async () => {
	const { database, client: threadClient, turns } = await openThreadRaceGateway("gajaeway-discord-root-swept-");
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const childId = snowflakeFromTimestamp(now - 15_000);
	const triggerContent = `<@${bot.id}> what is the build status?`;
	const childContent = `<@${bot.id}> and one more detail`;
	database.core.metaSet(`discord-swept:${triggerId}`, "discord/channel/channel-1");

	const fixture = makeDiscordThreadRetry({
		directory,
		client: threadClient,
		bot,
		now,
		triggerId,
		triggerContent,
	});
	adapter = fixture.adapter;
	const threadOrigin = await adapter.prepareThreadOrigin(
		fixture.trigger as never,
		fixture.engagement,
		fixture.channelOrigin,
	);
	const child = childThreadMessage(bot, now, triggerId, childId, childContent);
	const childPromise = adapter.requestInboundResult(
		childId,
		threadOrigin,
		childContent,
		child.engagement,
		new Date(now - 15_000).toISOString(),
	);
	await Bun.sleep(30);
	const duplicate = await adapter.requestInboundResult(
		triggerId,
		threadOrigin,
		triggerContent,
		fixture.engagement,
		new Date(now - 60_000).toISOString(),
	);
	if (duplicate.verdict !== "acked") throw new Error("expected acked duplicate");
	expect(duplicate.turnId).toBeNull();
	const childSent = await childPromise;
	expect(childSent.verdict).toBe("acked");
	for (let attempt = 0; attempt < 400 && !turns.some((text) => text.includes(childContent)); attempt++)
		await Bun.sleep(10);
	expect(turns).toHaveLength(1);
	expect(turns[0]).toContain(childContent);
	expect(database.inbox.messageExists(triggerId)).toBe(false);
});

test("a pending parent-origin root persisted across gateway restart reconciles before its child", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-root-restart-"));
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
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const replyId = snowflakeFromTimestamp(now - 30_000);
	const childId = snowflakeFromTimestamp(now - 15_000);
	const replyText = "The helper bot already answered: the build is green.";
	const triggerContent = `<@${bot.id}> what is the build status?`;
	const childContent = `<@${bot.id}> and one more detail`;

	const first = await Store.open(config.dbPath);
	attachTestBrokerOwnership(
		first,
		sessionPortFromResponder({
			bind: async (key, epoch) => `session-${key}-${epoch}`,
			respond: async () => "acknowledged",
		}),
		join(directory, "agent"),
	);
	seedParentChannelRoot(first, triggerId, triggerContent, now - 60_000);
	first.close();

	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const steers: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => `session-${key}-${epoch}`,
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
	client = await GajaewayClient.connectSocket(config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});
	await Bun.sleep(50);
	expect(turns).toEqual([]);
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")).toMatchObject({
		state: "pending",
		turn_role: null,
	});

	const fixture = makeDiscordThreadRetry({
		directory,
		client,
		bot,
		now,
		triggerId,
		triggerContent,
		reply: { id: replyId, content: replyText },
	});
	adapter = fixture.adapter;
	const threadOrigin = await adapter.prepareThreadOrigin(
		fixture.trigger as never,
		fixture.engagement,
		fixture.channelOrigin,
	);
	const child = childThreadMessage(bot, now, triggerId, childId, childContent);
	const childPromise = adapter.requestInboundResult(
		childId,
		threadOrigin,
		childContent,
		child.engagement,
		new Date(now - 15_000).toISOString(),
	);
	const rootSent = await adapter.requestInboundResult(
		triggerId,
		threadOrigin,
		triggerContent,
		fixture.engagement,
		new Date(now - 60_000).toISOString(),
	);
	const childSent = await childPromise;
	if (rootSent.verdict !== "acked") throw new Error("expected acked root");
	expect(rootSent.turnId).toEqual(expect.any(String));
	expect(childSent.verdict).toBe("acked");
	for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(10);
	expect(turns[0]).toContain(triggerContent);
	expect(turns[0]).toContain(replyText);
	const threadKey = originKey(threadOrigin);
	const childEvidence = { database, messageId: childId, originKey: threadKey };
	for (let attempt = 0; attempt < 400 && !childObserved(turns, steers, childContent, childEvidence); attempt++)
		await Bun.sleep(10);
	expect(childObserved(turns, steers, childContent, childEvidence)).toBe(true);
	expect(database.inbox.messageRow(triggerId, threadKey)?.history_json).toContain(replyText);
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")).toBeUndefined();
});

test("a persisted origin-less adapter ACK reconciles a pending parent-origin root before its child", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-legacy-ack-reconcile-"));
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
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 120_000);
	const replyId = snowflakeFromTimestamp(now - 90_000);
	const childId = snowflakeFromTimestamp(now - 15_000);
	const replyText = "The helper bot already answered: the build is green.";
	const triggerContent = `<@${bot.id}> what is the build status?`;
	const childContent = `<@${bot.id}> and one more detail`;

	const seeded = await Store.open(config.dbPath);
	attachTestBrokerOwnership(
		seeded,
		sessionPortFromResponder({
			bind: async (key, epoch) => `session-${key}-${epoch}`,
			respond: async () => "acknowledged",
		}),
		join(directory, "agent"),
	);
	seedParentChannelRoot(seeded, triggerId, triggerContent, now - 120_000);
	seeded.close();
	// The base adapter persisted only the message id before the upgrade/crash, while
	// the base gateway still holds the root pending under the parent-channel origin.
	await writeFile(
		join(directory, "recovery-cursor.json"),
		JSON.stringify({
			recoveredThrough: {},
			quarantined: {},
			knownDms: {},
			attempts: {},
			acknowledged: { [triggerId]: 1 },
			deadLetters: [],
			deadLetterDigest: {},
			sequence: 1,
		}),
	);

	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const steers: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => `session-${key}-${epoch}`,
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
	client = await GajaewayClient.connectSocket(config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});
	await Bun.sleep(50);
	expect(turns).toEqual([]);
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")).toMatchObject({
		state: "pending",
		turn_role: null,
	});

	const fixture = makeDiscordRecoveryFixture({
		directory,
		client,
		bot,
		now,
		triggerId,
		triggerContent,
		replies: [
			{ id: replyId, content: replyText, bot: true, atMs: now - 90_000 },
			{ id: childId, content: childContent, mentioned: true, atMs: now - 15_000 },
		],
	});
	adapter = fixture.adapter;
	await adapter.recoverMissedMessages();
	for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(10);
	expect(turns[0]).toContain(triggerContent);
	expect(turns[0]).toContain(replyText);
	const threadKey = originKey(fixture.threadOrigin);
	const childEvidence = { database, messageId: childId, originKey: threadKey };
	for (let attempt = 0; attempt < 400 && !childObserved(turns, steers, childContent, childEvidence); attempt++)
		await Bun.sleep(10);
	expect(childObserved(turns, steers, childContent, childEvidence)).toBe(true);
	expect(database.inbox.messageRow(triggerId, threadKey)?.history_json).toContain(replyText);
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")).toBeUndefined();
});

test("startup recovery reconciles a pending legacy root that the persisted watermark already skipped", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-watermark-legacy-root-"));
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
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 120_000);
	const triggerContent = `<@${bot.id}> what is the build status?`;

	const seeded = await Store.open(config.dbPath);
	attachTestBrokerOwnership(
		seeded,
		sessionPortFromResponder({
			bind: async (key, epoch) => `session-${key}-${epoch}`,
			respond: async () => "acknowledged",
		}),
		join(directory, "agent"),
	);
	seedParentChannelRoot(seeded, triggerId, triggerContent, now - 120_000);
	seeded.close();
	// The persisted Discord watermark is at/past the root id, so the normal
	// after-watermark scan cannot see this still-pending parent-origin root.
	await writeFile(
		join(directory, "recovery-cursor.json"),
		JSON.stringify({
			recoveredThrough: { "channel-1": triggerId },
			quarantined: {},
			knownDms: {},
			attempts: {},
			acknowledged: { [triggerId]: 1 },
			deadLetters: [],
			deadLetterDigest: {},
			sequence: 1,
		}),
	);

	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const parentRootTurns: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => `session-${key}-${epoch}`,
		respond: async (sessionId, text) => {
			turns.push(text);
			if (sessionId === "session-discord/channel/channel-1-0") parentRootTurns.push(text);
			return "acknowledged";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	client = await GajaewayClient.connectSocket(config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});
	const fixture = makeDiscordRecoveryFixture({
		directory,
		client,
		bot,
		now,
		triggerId,
		triggerContent,
		replies: [],
	});
	adapter = fixture.adapter;
	await adapter.recoverMissedMessages();
	for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(10);
	expect(turns).toHaveLength(1);
	expect(turns[0]).toContain(triggerContent);
	expect(parentRootTurns).toEqual([]);
	const threadKey = originKey(fixture.threadOrigin);
	expect(database.inbox.messageRow(triggerId, threadKey)).toBeDefined();
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")).toBeUndefined();
});

test("a failed pending-root query keeps a watermark-skipped legacy root held until a retry reconciles it", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-pending-query-failure-"));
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
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 120_000);
	const triggerContent = `<@${bot.id}> what is the build status?`;

	const seeded = await Store.open(config.dbPath);
	attachTestBrokerOwnership(
		seeded,
		sessionPortFromResponder({
			bind: async (key, epoch) => `session-${key}-${epoch}`,
			respond: async () => "acknowledged",
		}),
		join(directory, "agent"),
	);
	seedParentChannelRoot(seeded, triggerId, triggerContent, now - 120_000);
	seeded.close();
	// The persisted Discord watermark is at/past the root id, so the normal
	// after-watermark scan cannot see this still-pending parent-origin root.
	await writeFile(
		join(directory, "recovery-cursor.json"),
		JSON.stringify({
			recoveredThrough: { "channel-1": triggerId },
			quarantined: {},
			knownDms: {},
			attempts: {},
			acknowledged: { [triggerId]: 1 },
			deadLetters: [],
			deadLetterDigest: {},
			sequence: 1,
		}),
	);

	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const parentRootTurns: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => `session-${key}-${epoch}`,
		respond: async (sessionId, text) => {
			turns.push(text);
			if (sessionId === "session-discord/channel/channel-1-0") parentRootTurns.push(text);
			return "acknowledged";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	client = await GajaewayClient.connectSocket(config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});
	const fixture = makeDiscordRecoveryFixture({
		directory,
		client,
		bot,
		now,
		triggerId,
		triggerContent,
		replies: [],
	});
	adapter = fixture.adapter;
	const connected = client;
	const request = connected.request.bind(connected);
	const reports: unknown[] = [];
	let failQuery = true;
	connected.request = (async (verb: string, params: unknown) => {
		if (verb === "gateway.adapterRecovery") {
			if ((params as { readonly messageIds?: unknown }).messageIds !== undefined)
				return await request(verb as never, params as never);
			const { complete } = params as { readonly complete: boolean };
			reports.push(complete);
			if (!complete && failQuery) throw new Error("query unavailable");
		}
		return await request(verb as never, params as never);
	}) as typeof connected.request;
	await adapter.recoverMissedMessages();
	await Bun.sleep(100);
	expect(reports).toEqual([false]);
	expect(turns).toEqual([]);
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")?.state).toBe("pending");
	failQuery = false;
	await adapter.recoverMissedMessages();
	expect(reports.at(-1)).toBe(true);
	for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(10);
	expect(turns).toHaveLength(1);
	expect(turns[0]).toContain(triggerContent);
	expect(parentRootTurns).toEqual([]);
	const threadKey = originKey(fixture.threadOrigin);
	expect(database.inbox.messageRow(triggerId, threadKey)).toBeDefined();
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")).toBeUndefined();
});

test("a pending-root query unresolved past the adapter watchdog keeps the legacy root held", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-watchdog-hold-"));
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
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 120_000);
	const triggerContent = `<@${bot.id}> what is the build status?`;

	const seeded = await Store.open(config.dbPath);
	attachTestBrokerOwnership(
		seeded,
		sessionPortFromResponder({
			bind: async (key, epoch) => `session-${key}-${epoch}`,
			respond: async () => "acknowledged",
		}),
		join(directory, "agent"),
	);
	seedParentChannelRoot(seeded, triggerId, triggerContent, now - 120_000);
	seeded.close();
	// The persisted Discord watermark is at/past the root id, so the normal
	// after-watermark scan cannot see this still-pending parent-origin root.
	await writeFile(
		join(directory, "recovery-cursor.json"),
		JSON.stringify({
			recoveredThrough: { "channel-1": triggerId },
			quarantined: {},
			knownDms: {},
			attempts: {},
			acknowledged: { [triggerId]: 1 },
			deadLetters: [],
			deadLetterDigest: {},
			sequence: 1,
		}),
	);

	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const parentRootTurns: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => `session-${key}-${epoch}`,
		respond: async (sessionId, text) => {
			turns.push(text);
			if (sessionId === "session-discord/channel/channel-1-0") parentRootTurns.push(text);
			return "acknowledged";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		legacyDiscordThreadRootAdapterWaitMs: 300,
	});
	client = await GajaewayClient.connectSocket(config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});
	const fixture = makeDiscordRecoveryFixture({
		directory,
		client,
		bot,
		now,
		triggerId,
		triggerContent,
		replies: [],
	});
	adapter = fixture.adapter;
	const connected = client;
	const request = connected.request.bind(connected);
	const reports: unknown[] = [];
	let failQuery = true;
	connected.request = (async (verb: string, params: unknown) => {
		if (verb === "gateway.adapterRecovery") {
			if ((params as { readonly messageIds?: unknown }).messageIds !== undefined)
				return await request(verb as never, params as never);
			const { complete } = params as { readonly complete: boolean };
			reports.push(complete);
			if (!complete && failQuery) throw new Error("query unavailable");
		}
		return await request(verb as never, params as never);
	}) as typeof connected.request;
	await adapter.recoverMissedMessages();
	await Bun.sleep(600);
	// The watchdog expired while the capable adapter's pending-root query was
	// failing, but the watermark-skipped root must remain held under its parent
	// origin instead of being admitted unreconciled.
	expect(turns).toEqual([]);
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")?.state).toBe("pending");
	failQuery = false;
	await adapter.recoverMissedMessages();
	expect(reports.at(-1)).toBe(true);
	for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(10);
	expect(turns).toHaveLength(1);
	expect(turns[0]).toContain(triggerContent);
	expect(parentRootTurns).toEqual([]);
	const threadKey = originKey(fixture.threadOrigin);
	expect(database.inbox.messageRow(triggerId, threadKey)).toBeDefined();
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")).toBeUndefined();
});

test("an unrelated failing channel does not keep a deleted legacy root held", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-unrelated-failure-"));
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
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 120_000);
	const triggerContent = `<@${bot.id}> what is the build status?`;

	const seeded = await Store.open(config.dbPath);
	attachTestBrokerOwnership(
		seeded,
		sessionPortFromResponder({
			bind: async (key, epoch) => `session-${key}-${epoch}`,
			respond: async () => "acknowledged",
		}),
		join(directory, "agent"),
	);
	seedParentChannelRoot(seeded, triggerId, triggerContent, now - 120_000);
	seeded.close();
	// The persisted Discord watermark is at/past the root id, so the normal
	// after-watermark scan cannot see this still-pending parent-origin root.
	await writeFile(
		join(directory, "recovery-cursor.json"),
		JSON.stringify({
			recoveredThrough: { "channel-1": triggerId },
			quarantined: {},
			knownDms: {},
			attempts: {},
			acknowledged: { [triggerId]: 1 },
			deadLetters: [],
			deadLetterDigest: {},
			sequence: 1,
		}),
	);

	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const parentRootTurns: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => `session-${key}-${epoch}`,
		respond: async (sessionId, text) => {
			turns.push(text);
			if (sessionId === "session-discord/channel/channel-1-0") parentRootTurns.push(text);
			return "acknowledged";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		legacyDiscordThreadRootAdapterWaitMs: 300,
	});
	client = await GajaewayClient.connectSocket(config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});
	const fixture = makeDiscordRecoveryFixture({
		directory,
		client,
		bot,
		now,
		triggerId,
		triggerContent,
		replies: [],
		triggerDeleted: true,
		failingChannelId: "channel-2",
	});
	adapter = fixture.adapter;
	await adapter.recoverMissedMessages();
	for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(10);
	expect(turns).toHaveLength(1);
	expect(parentRootTurns).toHaveLength(1);
	expect(turns[0]).toContain(triggerContent);
});

test("a legacy root the gateway permanently rejects is answered in its parent channel", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-rejected-root-"));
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
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 120_000);
	const triggerContent = `<@${bot.id}> what is the build status?`;

	const seeded = await Store.open(config.dbPath);
	attachTestBrokerOwnership(
		seeded,
		sessionPortFromResponder({
			bind: async (key, epoch) => `session-${key}-${epoch}`,
			respond: async () => "acknowledged",
		}),
		join(directory, "agent"),
	);
	seedParentChannelRoot(seeded, triggerId, triggerContent, now - 120_000);
	seeded.close();
	// The persisted Discord watermark is at/past the root id, so the normal
	// after-watermark scan cannot see this still-pending parent-origin root.
	await writeFile(
		join(directory, "recovery-cursor.json"),
		JSON.stringify({
			recoveredThrough: { "channel-1": triggerId },
			quarantined: {},
			knownDms: {},
			attempts: {},
			// No saved ACK: a saved one would settle the root on its first rejection.
			acknowledged: {},
			deadLetters: [],
			deadLetterDigest: {},
			sequence: 1,
		}),
	);

	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const parentRootTurns: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => `session-${key}-${epoch}`,
		respond: async (sessionId, text) => {
			turns.push(text);
			if (sessionId === "session-discord/channel/channel-1-0") parentRootTurns.push(text);
			return "acknowledged";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		legacyDiscordThreadRootAdapterWaitMs: 300,
	});
	client = await GajaewayClient.connectSocket(config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});
	const fixture = makeDiscordRecoveryFixture({
		directory,
		client,
		bot,
		now,
		triggerId,
		triggerContent,
		replies: [],
	});
	adapter = fixture.adapter;
	const connected = client;
	const request = connected.request.bind(connected);
	let rejections = 0;
	connected.request = (async (verb: string, params: unknown) => {
		if (verb === "chat.send" && (params as { readonly messageId?: unknown }).messageId === triggerId) {
			rejections++;
			// A typed rejection keeps the link up, so only classification can end the hold.
			throw new ProtocolError("verb_failed", "payload too large");
		}
		return await request(verb as never, params as never);
	}) as typeof connected.request;
	for (let pass = 0; pass < 3 && turns.length === 0; pass++) {
		await adapter.recoverMissedMessages();
		await Bun.sleep(200);
	}
	expect(rejections).toBeGreaterThan(0);
	expect(turns).toHaveLength(1);
	expect(parentRootTurns).toHaveLength(1);
	expect(turns[0]).toContain(triggerContent);
});

test("a startup legacy root is admitted after the watchdog when no adapter connects", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-no-adapter-watchdog-"));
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
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 120_000);
	const triggerContent = `<@${bot.id}> what is the build status?`;

	const seeded = await Store.open(config.dbPath);
	attachTestBrokerOwnership(
		seeded,
		sessionPortFromResponder({
			bind: async (key, epoch) => `session-${key}-${epoch}`,
			respond: async () => "acknowledged",
		}),
		join(directory, "agent"),
	);
	seedParentChannelRoot(seeded, triggerId, triggerContent, now - 120_000);
	seeded.close();

	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const sessionPort = sessionPortFromResponder({
		bind: async (key, epoch) => `session-${key}-${epoch}`,
		respond: async (_sessionId, text) => {
			turns.push(text);
			return "acknowledged";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		legacyDiscordThreadRootAdapterWaitMs: 100,
	});
	// No adapter ever connects: after the bounded wait the root must be admitted
	// under its parent origin rather than waiting forever on a capable adapter.
	for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(10);
	expect(turns).toHaveLength(1);
	expect(turns[0]).toContain(triggerContent);
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")?.state).toBe("done");
});

test("an older Discord adapter declaration releases a held startup legacy root when no capable adapter arrives", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-old-adapter-release-"));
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
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 120_000);
	const triggerContent = `<@${bot.id}> what is the build status?`;

	const seeded = await Store.open(config.dbPath);
	attachTestBrokerOwnership(
		seeded,
		sessionPortFromResponder({
			bind: async (key, epoch) => `session-${key}-${epoch}`,
			respond: async () => "acknowledged",
		}),
		join(directory, "agent"),
	);
	seedParentChannelRoot(seeded, triggerId, triggerContent, now - 120_000);
	seeded.close();

	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const sessionPort = sessionPortFromResponder({
		bind: async (key, epoch) => `session-${key}-${epoch}`,
		respond: async (_sessionId, text) => {
			turns.push(text);
			return "acknowledged";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		legacyDiscordThreadRootAdapterWaitMs: 300,
	});
	client = await GajaewayClient.connectSocket(config.socketPath, { adapterPlatform: "discord" });
	for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(10);
	expect(turns).toHaveLength(1);
	expect(turns[0]).toContain(triggerContent);
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")?.state).toBe("done");
});

test("startup recovery reconciles an old pending legacy root when no watermark exists", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-old-root-no-watermark-"));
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
	const bot = { id: "bot-9" };
	const now = Date.now();
	const oldAt = now - 25 * 60 * 60 * 1000;
	const triggerId = snowflakeFromTimestamp(oldAt);
	const triggerContent = `<@${bot.id}> what is the old build status?`;

	const seeded = await Store.open(config.dbPath);
	attachTestBrokerOwnership(
		seeded,
		sessionPortFromResponder({
			bind: async (key, epoch) => `session-${key}-${epoch}`,
			respond: async () => "acknowledged",
		}),
		join(directory, "agent"),
	);
	seedParentChannelRoot(seeded, triggerId, triggerContent, oldAt);
	seeded.close();

	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const parentRootTurns: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => `session-${key}-${epoch}`,
		respond: async (sessionId, text) => {
			turns.push(text);
			if (sessionId === "session-discord/channel/channel-1-0") parentRootTurns.push(text);
			return "acknowledged";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	client = await GajaewayClient.connectSocket(config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});
	const fixture = makeDiscordRecoveryFixture({
		directory,
		client,
		bot,
		now,
		triggerId,
		triggerContent,
		triggerCreatedAtMs: oldAt,
		replies: [],
	});
	adapter = fixture.adapter;
	await adapter.recoverMissedMessages();
	for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(10);
	expect(turns).toHaveLength(1);
	expect(turns[0]).toContain(triggerContent);
	expect(parentRootTurns).toEqual([]);
	const threadKey = originKey(fixture.threadOrigin);
	expect(database.inbox.messageRow(triggerId, threadKey)).toBeDefined();
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")).toBeUndefined();
});

test("gateway startup holds a legacy parent-origin root until Discord recovery reconciles its thread", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-legacy-ack-deferred-"));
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
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 120_000);
	const replyId = snowflakeFromTimestamp(now - 90_000);
	const childId = snowflakeFromTimestamp(now - 15_000);
	const replyText = "The helper bot already answered: the build is green.";
	const triggerContent = `<@${bot.id}> what is the build status?`;
	const childContent = `<@${bot.id}> and one more detail`;

	const seeded = await Store.open(config.dbPath);
	attachTestBrokerOwnership(
		seeded,
		sessionPortFromResponder({
			bind: async (key, epoch) => `session-${key}-${epoch}`,
			respond: async () => "acknowledged",
		}),
		join(directory, "agent"),
	);
	seedParentChannelRoot(seeded, triggerId, triggerContent, now - 120_000);
	seeded.close();
	await writeFile(
		join(directory, "recovery-cursor.json"),
		JSON.stringify({
			recoveredThrough: {},
			quarantined: {},
			knownDms: {},
			attempts: {},
			acknowledged: { [triggerId]: 1 },
			deadLetters: [],
			deadLetterDigest: {},
			sequence: 1,
		}),
	);

	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const parentRootTurns: string[] = [];
	const steers: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => `session-${key}-${epoch}`,
		respond: async (sessionId, text) => {
			turns.push(text);
			if (sessionId === "session-discord/channel/channel-1-0") parentRootTurns.push(text);
			return "acknowledged";
		},
		onSteer: (input) => {
			steers.push(input.text);
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	client = await GajaewayClient.connectSocket(config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});

	// Gateway startup recovery leaves the legacy parent-origin root pending/unbound
	// until Discord recovery submits its resolved thread origin.
	await Bun.sleep(100);
	expect(turns).toEqual([]);
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")).toMatchObject({
		state: "pending",
		turn_role: null,
	});

	const fixture = makeDiscordRecoveryFixture({
		directory,
		client,
		bot,
		now,
		triggerId,
		triggerContent,
		replies: [
			{ id: replyId, content: replyText, bot: true, atMs: now - 90_000 },
			{ id: childId, content: childContent, mentioned: true, atMs: now - 15_000 },
		],
	});
	adapter = fixture.adapter;
	await adapter.recoverMissedMessages();
	for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(10);
	expect(turns[0]).toContain(triggerContent);
	expect(turns[0]).toContain(replyText);
	expect(turns[0]).toContain(childContent);
	expect(turns.filter((text) => text.includes(triggerContent))).toHaveLength(1);
	expect(parentRootTurns).toEqual([]);
	const threadKey = originKey(fixture.threadOrigin);
	expect(database.inbox.messageRow(triggerId, threadKey)?.history_json).toContain(replyText);
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")).toBeUndefined();
});

test("a recovery pass awaiting Discord history does not release a replacement connection's held legacy root", async () => {
	const f = await openHeldLegacyRootForRecovery("gajaeway-discord-stale-pass-history-");
	const { database, bot, now, triggerId, childId, triggerContent, childContent, turns, steers } = f;
	let fetchStarted!: () => void;
	const fetchStartedPromise = new Promise<void>((resolve) => {
		fetchStarted = resolve;
	});
	let releaseFetch!: () => void;
	const fetchGate = new Promise<void>((resolve) => {
		releaseFetch = resolve;
	});
	const fixture = makeDiscordRecoveryFixture({
		directory,
		client: f.client,
		bot,
		now,
		triggerId,
		triggerContent,
		replies: [],
		beforeParentFetch: async () => {
			fetchStarted();
			await fetchGate;
		},
	});
	adapter = fixture.adapter;
	// The stale connection queried a gateway that had no pending roots; the replacement
	// gateway still holds the startup legacy root.
	const originalARequest = f.client.request.bind(f.client);
	const aRecovery: boolean[] = [];
	f.client.request = (async (verb: string, params: unknown) => {
		if (verb === "gateway.adapterRecovery") {
			if ((params as { readonly messageIds?: unknown }).messageIds !== undefined)
				return await originalARequest(verb as never, params as never);
			const { complete } = params as { readonly complete: boolean };
			aRecovery.push(complete);
			if (!complete) return { recorded: true };
		}
		return await originalARequest(verb as never, params as never);
	}) as typeof f.client.request;
	const stalePass = adapter.recoverMissedMessages();
	await fetchStartedPromise;
	let replacement: GajaewayClient | undefined;
	try {
		let queryStarted!: () => void;
		const queryStartedPromise = new Promise<void>((resolve) => {
			queryStarted = resolve;
		});
		let releaseQuery!: () => void;
		const queryGate = new Promise<void>((resolve) => {
			releaseQuery = resolve;
		});
		let gatedQuery = true;
		const bEvents: string[] = [];
		replacement = await GajaewayClient.connectSocket(f.config.socketPath, {
			adapterPlatform: "discord",
			adapterThreadRootReconciliation: true,
		});
		const originalBRequest = replacement.request.bind(replacement);
		replacement.request = (async (verb: string, params: unknown) => {
			if (verb === "gateway.adapterRecovery") {
				if ((params as { readonly messageIds?: unknown }).messageIds !== undefined)
					return await originalBRequest(verb as never, params as never);
				const { complete } = params as { readonly complete: boolean };
				if (!complete && gatedQuery) {
					gatedQuery = false;
					queryStarted();
					await queryGate;
				}
				bEvents.push(`adapterRecovery:${complete}`);
			} else if (verb === "chat.send") {
				const messageId = (params as { readonly messageId?: unknown }).messageId;
				if (messageId === triggerId) bEvents.push(`chat.send:${triggerId}`);
			}
			return await originalBRequest(verb as never, params as never);
		}) as typeof replacement.request;
		adapter.adoptClient(replacement);
		await adapter.recoverMissedMessages();
		releaseFetch();
		await stalePass;
		adapter.cancelRecoveryRetry();
		await Bun.sleep(50);
		expect(aRecovery).toEqual([false]);
		expect(bEvents).toEqual([]);
		expect(turns).toEqual([]);
		expect(steers).toEqual([]);
		expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")?.state).toBe("pending");
		const replacementPass = adapter.recoverMissedMessages();
		await queryStartedPromise;
		const child = childThreadMessage(bot, now, triggerId, childId, childContent);
		createDiscordMessageCreateHandler(adapter, {
			getBotUser: () => bot,
			channels: { "channel-1": { engagement: "open" } },
			voice: undefined,
			prepareImages: async () => ({ images: [] }),
		})(child.message);
		await Bun.sleep(100);
		expect(turns).toEqual([]);
		expect(steers).toEqual([]);
		releaseQuery();
		await replacementPass;
		const seenChild = () => [...turns, ...steers].some((text) => text.includes(childContent));
		for (let attempt = 0; attempt < 400 && !seenChild(); attempt++) await Bun.sleep(10);
		expect(seenChild()).toBe(true);
		expect(turns[0]).toContain(triggerContent);
		const queryIndex = bEvents.indexOf("adapterRecovery:false");
		const rootSendIndex = bEvents.indexOf(`chat.send:${triggerId}`);
		const completeIndex = bEvents.indexOf("adapterRecovery:true");
		expect(queryIndex).toBeGreaterThanOrEqual(0);
		expect(rootSendIndex).toBeGreaterThan(queryIndex);
		expect(completeIndex).toBeGreaterThan(rootSendIndex);
		const threadKey = originKey(fixture.threadOrigin);
		expect(database.inbox.messageRow(triggerId, threadKey)).toBeDefined();
		expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")).toBeUndefined();
	} finally {
		releaseFetch();
		await replacement?.close();
	}
});

test("a recovery pass awaiting cursor persistence does not release a replacement connection's held legacy root", async () => {
	const f = await openHeldLegacyRootForRecovery("gajaeway-discord-stale-pass-cursor-");
	const { database, bot, now, triggerId, childId, triggerContent, childContent, turns, steers } = f;
	let saveStarted!: () => void;
	const saveStartedPromise = new Promise<void>((resolve) => {
		saveStarted = resolve;
	});
	let releaseSave!: () => void;
	const saveGate = new Promise<void>((resolve) => {
		releaseSave = resolve;
	});
	const fixture = makeDiscordRecoveryFixture({
		directory,
		client: f.client,
		bot,
		now,
		triggerId,
		triggerContent,
		replies: [],
		saveCursors: async () => {
			saveStarted();
			await saveGate;
		},
	});
	adapter = fixture.adapter;
	const originalARequest = f.client.request.bind(f.client);
	const aRecovery: boolean[] = [];
	f.client.request = (async (verb: string, params: unknown) => {
		if (verb === "gateway.adapterRecovery") {
			if ((params as { readonly messageIds?: unknown }).messageIds !== undefined)
				return await originalARequest(verb as never, params as never);
			const { complete } = params as { readonly complete: boolean };
			aRecovery.push(complete);
			if (!complete) return { recorded: true };
		}
		return await originalARequest(verb as never, params as never);
	}) as typeof f.client.request;
	const stalePass = adapter.recoverMissedMessages();
	await saveStartedPromise;
	let replacement: GajaewayClient | undefined;
	try {
		let queryStarted!: () => void;
		const queryStartedPromise = new Promise<void>((resolve) => {
			queryStarted = resolve;
		});
		let releaseQuery!: () => void;
		const queryGate = new Promise<void>((resolve) => {
			releaseQuery = resolve;
		});
		let gatedQuery = true;
		const bEvents: string[] = [];
		replacement = await GajaewayClient.connectSocket(f.config.socketPath, {
			adapterPlatform: "discord",
			adapterThreadRootReconciliation: true,
		});
		const originalBRequest = replacement.request.bind(replacement);
		replacement.request = (async (verb: string, params: unknown) => {
			if (verb === "gateway.adapterRecovery") {
				if ((params as { readonly messageIds?: unknown }).messageIds !== undefined)
					return await originalBRequest(verb as never, params as never);
				const { complete } = params as { readonly complete: boolean };
				if (!complete && gatedQuery) {
					gatedQuery = false;
					queryStarted();
					await queryGate;
				}
				bEvents.push(`adapterRecovery:${complete}`);
			} else if (verb === "chat.send") {
				const messageId = (params as { readonly messageId?: unknown }).messageId;
				if (messageId === triggerId) bEvents.push(`chat.send:${triggerId}`);
			}
			return await originalBRequest(verb as never, params as never);
		}) as typeof replacement.request;
		adapter.adoptClient(replacement);
		// The replacement connection has not queried its pending roots yet.
		releaseSave();
		await stalePass;
		adapter.cancelRecoveryRetry();
		await Bun.sleep(50);
		expect(aRecovery).toEqual([false]);
		expect(bEvents).toEqual([]);
		expect(turns).toEqual([]);
		expect(steers).toEqual([]);
		expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")?.state).toBe("pending");
		const replacementPass = adapter.recoverMissedMessages();
		await queryStartedPromise;
		const child = childThreadMessage(bot, now, triggerId, childId, childContent);
		createDiscordMessageCreateHandler(adapter, {
			getBotUser: () => bot,
			channels: { "channel-1": { engagement: "open" } },
			voice: undefined,
			prepareImages: async () => ({ images: [] }),
		})(child.message);
		await Bun.sleep(100);
		expect(turns).toEqual([]);
		expect(steers).toEqual([]);
		releaseQuery();
		await replacementPass;
		const seenChild = () => [...turns, ...steers].some((text) => text.includes(childContent));
		for (let attempt = 0; attempt < 400 && !seenChild(); attempt++) await Bun.sleep(10);
		expect(seenChild()).toBe(true);
		expect(turns[0]).toContain(triggerContent);
		const queryIndex = bEvents.indexOf("adapterRecovery:false");
		const rootSendIndex = bEvents.indexOf(`chat.send:${triggerId}`);
		const completeIndex = bEvents.indexOf("adapterRecovery:true");
		expect(queryIndex).toBeGreaterThanOrEqual(0);
		expect(rootSendIndex).toBeGreaterThan(queryIndex);
		expect(completeIndex).toBeGreaterThan(rootSendIndex);
		const threadKey = originKey(fixture.threadOrigin);
		expect(database.inbox.messageRow(triggerId, threadKey)).toBeDefined();
		expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")).toBeUndefined();
	} finally {
		releaseSave();
		await replacement?.close();
	}
});

test("a live thread child waits for pending-root discovery before the legacy root", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-query-window-child-"));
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
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 120_000);
	const childId = snowflakeFromTimestamp(now - 15_000);
	const triggerContent = `<@${bot.id}> what is the build status?`;
	const childContent = `<@${bot.id}> and one more detail`;

	const seeded = await Store.open(config.dbPath);
	attachTestBrokerOwnership(
		seeded,
		sessionPortFromResponder({
			bind: async (key, epoch) => `session-${key}-${epoch}`,
			respond: async () => "acknowledged",
		}),
		join(directory, "agent"),
	);
	seedParentChannelRoot(seeded, triggerId, triggerContent, now - 120_000);
	seeded.close();
	await writeFile(
		join(directory, "recovery-cursor.json"),
		JSON.stringify({
			recoveredThrough: { "channel-1": triggerId },
			quarantined: {},
			knownDms: {},
			attempts: {},
			acknowledged: { [triggerId]: 1 },
			deadLetters: [],
			deadLetterDigest: {},
			sequence: 1,
		}),
	);

	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const steers: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => `session-${key}-${epoch}`,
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
	client = await GajaewayClient.connectSocket(config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});

	let queryStarted!: () => void;
	const queryStartedPromise = new Promise<void>((resolve) => {
		queryStarted = resolve;
	});
	let releaseQuery!: () => void;
	const queryGate = new Promise<void>((resolve) => {
		releaseQuery = resolve;
	});
	const originalRequest = client.request.bind(client);
	let gatedQuery = true;
	client.request = (async (verb: string, params: unknown) => {
		if (
			verb === "gateway.adapterRecovery" &&
			(params as { readonly complete?: unknown }).complete === false &&
			(params as { readonly messageIds?: unknown }).messageIds === undefined &&
			gatedQuery
		) {
			gatedQuery = false;
			queryStarted();
			await queryGate;
		}
		return await originalRequest(verb as never, params as never);
	}) as typeof client.request;

	const fixture = makeDiscordRecoveryFixture({
		directory,
		client,
		bot,
		now,
		triggerId,
		triggerContent,
		replies: [],
	});
	adapter = fixture.adapter;
	const recovery = adapter.recoverMissedMessages();
	await queryStartedPromise;

	const child = childThreadMessage(bot, now, triggerId, childId, childContent);
	const handler = createDiscordMessageCreateHandler(adapter, {
		getBotUser: () => bot,
		channels: { "channel-1": { engagement: "open" } },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	handler(child.message);
	await Bun.sleep(150);
	expect(turns).toEqual([]);
	expect(steers).toEqual([]);
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")?.state).toBe("pending");

	releaseQuery();
	await recovery;
	for (
		let attempt = 0;
		attempt < 400 &&
		!(turns.some((text) => text.includes(childContent)) || steers.some((text) => text.includes(childContent)));
		attempt++
	)
		await Bun.sleep(10);
	expect(turns[0]).toContain(triggerContent);
	expect(turns.some((text) => text.includes(childContent)) || steers.some((text) => text.includes(childContent))).toBe(
		true,
	);
});

test("a live thread child waits during legacy root fetch until the root is reconciled", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-root-fetch-window-child-"));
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
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 120_000);
	const childId = snowflakeFromTimestamp(now - 15_000);
	const triggerContent = `<@${bot.id}> what is the build status?`;
	const childContent = `<@${bot.id}> and one more detail`;

	const seeded = await Store.open(config.dbPath);
	attachTestBrokerOwnership(
		seeded,
		sessionPortFromResponder({
			bind: async (key, epoch) => `session-${key}-${epoch}`,
			respond: async () => "acknowledged",
		}),
		join(directory, "agent"),
	);
	seedParentChannelRoot(seeded, triggerId, triggerContent, now - 120_000);
	seeded.close();
	await writeFile(
		join(directory, "recovery-cursor.json"),
		JSON.stringify({
			recoveredThrough: { "channel-1": triggerId },
			quarantined: {},
			knownDms: {},
			attempts: {},
			acknowledged: { [triggerId]: 1 },
			deadLetters: [],
			deadLetterDigest: {},
			sequence: 1,
		}),
	);

	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const steers: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => `session-${key}-${epoch}`,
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
	client = await GajaewayClient.connectSocket(config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});

	let fetchStarted!: () => void;
	const fetchStartedPromise = new Promise<void>((resolve) => {
		fetchStarted = resolve;
	});
	let releaseFetch!: () => void;
	const fetchGate = new Promise<void>((resolve) => {
		releaseFetch = resolve;
	});
	const fixture = makeDiscordRecoveryFixture({
		directory,
		client,
		bot,
		now,
		triggerId,
		triggerContent,
		replies: [],
		beforeParentFetch: async (fetchOptions) => {
			if (fetchOptions === triggerId) {
				fetchStarted();
				await fetchGate;
			}
		},
	});
	adapter = fixture.adapter;
	const recovery = adapter.recoverMissedMessages();
	await fetchStartedPromise;

	const child = childThreadMessage(bot, now, triggerId, childId, childContent);
	const handler = createDiscordMessageCreateHandler(adapter, {
		getBotUser: () => bot,
		channels: { "channel-1": { engagement: "open" } },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	handler(child.message);
	await Bun.sleep(150);
	expect(turns).toEqual([]);
	expect(steers).toEqual([]);

	releaseFetch();
	await recovery;
	for (
		let attempt = 0;
		attempt < 400 &&
		!(turns.some((text) => text.includes(childContent)) || steers.some((text) => text.includes(childContent)));
		attempt++
	)
		await Bun.sleep(10);
	expect(turns[0]).toContain(triggerContent);
	expect(turns.some((text) => text.includes(childContent)) || steers.some((text) => text.includes(childContent))).toBe(
		true,
	);
});

test("a new parent-channel mention dispatches immediately while pending-root discovery is blocked", async () => {
	const f = await openPendingLegacyRootChildScenario("gajaeway-discord-new-mention-during-discovery-");
	let queryStarted!: () => void;
	const queryStartedPromise = new Promise<void>((resolve) => {
		queryStarted = resolve;
	});
	let releaseQuery!: () => void;
	const queryGate = new Promise<void>((resolve) => {
		releaseQuery = resolve;
	});
	const originalRequest = f.client.request.bind(f.client);
	let gatedQuery = true;
	f.client.request = (async (verb: string, params: unknown) => {
		if (
			verb === "gateway.adapterRecovery" &&
			(params as { readonly complete?: unknown }).complete === false &&
			(params as { readonly messageIds?: unknown }).messageIds === undefined &&
			gatedQuery
		) {
			gatedQuery = false;
			queryStarted();
			await queryGate;
		}
		return await originalRequest(verb as never, params as never);
	}) as typeof f.client.request;
	const fixture = f.makeFixture();
	adapter = fixture.adapter;
	const recovery = adapter.recoverMissedMessages();
	await queryStartedPromise;
	const freshId = snowflakeFromTimestamp(f.now - 10_000);
	const freshContent = `<@${f.bot.id}> fresh channel mention`;
	const fresh = {
		id: freshId,
		content: freshContent,
		author: { id: "human-1", username: "alice" },
		channel: { id: "channel-1", type: 0, name: "general" },
		guild: { name: "guild" },
		mentions: { has: (user: unknown) => user === f.bot },
		createdTimestamp: f.now - 10_000,
		startThread: async () => ({ id: freshId }),
	};
	const handler = createDiscordMessageCreateHandler(adapter, {
		getBotUser: () => f.bot,
		channels: { "channel-1": { engagement: "open" } },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	handler(fresh as never);
	for (let attempt = 0; attempt < 200 && !f.turns.some((text) => text.includes(freshContent)); attempt++)
		await Bun.sleep(10);
	expect(f.turns.some((text) => text.includes(freshContent))).toBe(true);
	releaseQuery();
	await recovery;
});

test("a failed pending-root query keeps live and recovered thread children behind the legacy root", async () => {
	const f = await openPendingLegacyRootChildScenario("gajaeway-discord-query-failure-release-");
	let queryStarted!: () => void;
	const queryStartedPromise = new Promise<void>((resolve) => {
		queryStarted = resolve;
	});
	let releaseQuery!: () => void;
	const queryGate = new Promise<void>((resolve) => {
		releaseQuery = resolve;
	});
	const originalRequest = f.client.request.bind(f.client);
	let gatedQuery = true;
	f.client.request = (async (verb: string, params: unknown) => {
		if (
			verb === "gateway.adapterRecovery" &&
			(params as { readonly complete?: unknown }).complete === false &&
			(params as { readonly messageIds?: unknown }).messageIds === undefined &&
			gatedQuery
		) {
			gatedQuery = false;
			queryStarted();
			await queryGate;
			throw new Error("query unavailable");
		}
		return await originalRequest(verb as never, params as never);
	}) as typeof f.client.request;
	const fixture = f.makeFixture();
	adapter = fixture.adapter;
	const recovery = adapter.recoverMissedMessages();
	await queryStartedPromise;
	const child = childThreadMessage(f.bot, f.now, f.triggerId, f.childId, f.childContent);
	const handler = createDiscordMessageCreateHandler(adapter, {
		getBotUser: () => f.bot,
		channels: { "channel-1": { engagement: "open" } },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	handler(child.message);
	await Bun.sleep(100);
	expect(f.turns).toEqual([]);
	releaseQuery();
	// The pass goes on to recover the thread itself; it must neither deliver the
	// child nor block on the held live copy.
	await recovery;
	const recovered = await adapter.requestRecovered(f.childId, fixture.threadOrigin, f.childContent, child.engagement);
	expect(recovered).toMatchObject({ verdict: "unavailable", failure: "retryable" });
	await Bun.sleep(100);
	expect(f.turns).toEqual([]);
	expect(f.database.inbox.messageRow(f.triggerId, "discord/channel/channel-1")?.state).toBe("pending");
	await adapter.recoverMissedMessages();
	await expectRootBeforeChild(f);
});

test("a live thread child waits when recovery starts before Discord is ready", async () => {
	const f = await openPendingLegacyRootChildScenario("gajaeway-discord-not-ready-child-");
	const fixture = f.makeFixture();
	adapter = fixture.adapter;
	const originalRequest = f.client.request.bind(f.client);
	let failQuery = true;
	f.client.request = (async (verb: string, params: unknown) => {
		if (
			failQuery &&
			verb === "gateway.adapterRecovery" &&
			(params as { readonly complete?: unknown }).complete === false &&
			(params as { readonly messageIds?: unknown }).messageIds === undefined
		) {
			failQuery = false;
			throw new Error("query unavailable");
		}
		return await originalRequest(verb as never, params as never);
	}) as typeof f.client.request;
	await adapter.recoverMissedMessages();
	const ready = adapter as unknown as { getBotUser: () => unknown };
	const getBotUser = ready.getBotUser;
	ready.getBotUser = () => undefined;
	await adapter.recoverMissedMessages();
	ready.getBotUser = getBotUser;
	const child = childThreadMessage(f.bot, f.now, f.triggerId, f.childId, f.childContent);
	createDiscordMessageCreateHandler(adapter, {
		getBotUser: () => f.bot,
		channels: { "channel-1": { engagement: "open" } },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	})(child.message);
	await Bun.sleep(100);
	expect(f.turns).toEqual([]);
	await adapter.recoverMissedMessages();
	await expectRootBeforeChild(f);
});

test("a gateway link loss releases a waiting live thread child", async () => {
	const f = await openPendingLegacyRootChildScenario("gajaeway-discord-link-loss-release-");
	let queryStarted!: () => void;
	const queryStartedPromise = new Promise<void>((resolve) => {
		queryStarted = resolve;
	});
	let releaseQuery!: () => void;
	const queryGate = new Promise<void>((resolve) => {
		releaseQuery = resolve;
	});
	const originalRequest = f.client.request.bind(f.client);
	let gatedQuery = true;
	f.client.request = (async (verb: string, params: unknown) => {
		if (
			verb === "gateway.adapterRecovery" &&
			(params as { readonly complete?: unknown }).complete === false &&
			(params as { readonly messageIds?: unknown }).messageIds === undefined &&
			gatedQuery
		) {
			gatedQuery = false;
			queryStarted();
			await queryGate;
		}
		return await originalRequest(verb as never, params as never);
	}) as typeof f.client.request;
	const fixture = f.makeFixture();
	adapter = fixture.adapter;
	const recovery = adapter.recoverMissedMessages();
	await queryStartedPromise;
	const child = childThreadMessage(f.bot, f.now, f.triggerId, f.childId, f.childContent);
	let settled = false;
	const childPromise = adapter
		.requestInboundResult(
			f.childId,
			fixture.threadOrigin,
			f.childContent,
			child.engagement,
			new Date(f.now - 15_000).toISOString(),
		)
		.then((result) => {
			settled = true;
			return result;
		});
	await Bun.sleep(100);
	expect(settled).toBe(false);
	await f.client.close();
	const result = await childPromise;
	expect(settled).toBe(true);
	expect(result.verdict).toBe("unavailable");
	releaseQuery();
	await recovery;
});

test("an old gateway without thread-root reconciliation does not hold a live thread child", async () => {
	const f = await openPendingLegacyRootChildScenario("gajaeway-discord-old-gateway-child-");
	(f.client as { negotiatedCapabilities: readonly string[] }).negotiatedCapabilities = [];
	const originalRequest = f.client.request.bind(f.client);
	let recoveryQueries = 0;
	f.client.request = (async (verb: string, params: unknown) => {
		if (
			verb === "gateway.adapterRecovery" &&
			(params as { readonly complete?: unknown }).complete === false &&
			(params as { readonly messageIds?: unknown }).messageIds === undefined
		) {
			recoveryQueries++;
		}
		return await originalRequest(verb as never, params as never);
	}) as typeof f.client.request;
	const fixture = f.makeFixture();
	adapter = fixture.adapter;
	const recovery = adapter.recoverMissedMessages();
	const child = childThreadMessage(f.bot, f.now, f.triggerId, f.childId, f.childContent);
	const handler = createDiscordMessageCreateHandler(adapter, {
		getBotUser: () => f.bot,
		channels: { "channel-1": { engagement: "open" } },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	handler(child.message);
	for (
		let attempt = 0;
		attempt < 400 &&
		!(f.turns.some((text) => text.includes(f.childContent)) || f.steers.some((text) => text.includes(f.childContent)));
		attempt++
	)
		await Bun.sleep(10);
	expect(
		f.turns.some((text) => text.includes(f.childContent)) || f.steers.some((text) => text.includes(f.childContent)),
	).toBe(true);
	expect(recoveryQueries).toBe(0);
	await recovery;
});

test("a deleted legacy root releases its waiting live thread child after classification", async () => {
	const f = await openPendingLegacyRootChildScenario("gajaeway-discord-deleted-root-child-");
	let fetchStarted!: () => void;
	const fetchStartedPromise = new Promise<void>((resolve) => {
		fetchStarted = resolve;
	});
	let releaseFetch!: () => void;
	const fetchGate = new Promise<void>((resolve) => {
		releaseFetch = resolve;
	});
	const fixture = f.makeFixture({
		triggerDeleted: true,
		beforeParentFetch: async (fetchOptions) => {
			if (fetchOptions === f.triggerId) {
				fetchStarted();
				await fetchGate;
			}
		},
	});
	adapter = fixture.adapter;
	const recovery = adapter.recoverMissedMessages();
	await fetchStartedPromise;
	const child = childThreadMessage(f.bot, f.now, f.triggerId, f.childId, f.childContent);
	const handler = createDiscordMessageCreateHandler(adapter, {
		getBotUser: () => f.bot,
		channels: { "channel-1": { engagement: "open" } },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	handler(child.message);
	await Bun.sleep(100);
	expect(f.turns).toEqual([]);
	expect(f.steers).toEqual([]);
	releaseFetch();
	await recovery;
	for (
		let attempt = 0;
		attempt < 400 &&
		!(f.turns.some((text) => text.includes(f.childContent)) || f.steers.some((text) => text.includes(f.childContent)));
		attempt++
	)
		await Bun.sleep(10);
	expect(
		f.turns.some((text) => text.includes(f.childContent)) || f.steers.some((text) => text.includes(f.childContent)),
	).toBe(true);
});

test("a permanently rejected legacy root releases its waiting live thread child after classification", async () => {
	const f = await openPendingLegacyRootChildScenario("gajaeway-discord-rejected-root-child-");
	let queryStarted!: () => void;
	const queryStartedPromise = new Promise<void>((resolve) => {
		queryStarted = resolve;
	});
	let releaseQuery!: () => void;
	const queryGate = new Promise<void>((resolve) => {
		releaseQuery = resolve;
	});
	const originalRequest = f.client.request.bind(f.client);
	let gatedQuery = true;
	let rejections = 0;
	f.client.request = (async (verb: string, params: unknown) => {
		if (
			verb === "gateway.adapterRecovery" &&
			(params as { readonly complete?: unknown }).complete === false &&
			(params as { readonly messageIds?: unknown }).messageIds === undefined &&
			gatedQuery
		) {
			gatedQuery = false;
			queryStarted();
			await queryGate;
		}
		if (verb === "chat.send" && (params as { readonly messageId?: unknown }).messageId === f.triggerId) {
			rejections++;
			throw new ProtocolError("verb_failed", "payload too large");
		}
		return await originalRequest(verb as never, params as never);
	}) as typeof f.client.request;
	const fixture = f.makeFixture();
	adapter = fixture.adapter;
	const recovery = adapter.recoverMissedMessages();
	await queryStartedPromise;
	const child = childThreadMessage(f.bot, f.now, f.triggerId, f.childId, f.childContent);
	const handler = createDiscordMessageCreateHandler(adapter, {
		getBotUser: () => f.bot,
		channels: { "channel-1": { engagement: "open" } },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	handler(child.message);
	await Bun.sleep(100);
	expect(f.turns).toEqual([]);
	releaseQuery();
	for (
		let attempt = 0;
		attempt < 600 &&
		!(f.turns.some((text) => text.includes(f.childContent)) || f.steers.some((text) => text.includes(f.childContent)));
		attempt++
	)
		await Bun.sleep(10);
	await recovery;
	expect(rejections).toBeGreaterThan(0);
	expect(
		f.turns.some((text) => text.includes(f.childContent)) || f.steers.some((text) => text.includes(f.childContent)),
	).toBe(true);
});

test("a retryable root fetch failure keeps the thread child held until a later pass reconciles it", async () => {
	const f = await openPendingLegacyRootChildScenario("gajaeway-discord-root-retry-hold-");
	let failFetch = true;
	const fixture = f.makeFixture({
		beforeParentFetch: async () => {
			if (failFetch) throw new Error("service temporarily unavailable");
		},
	});
	adapter = fixture.adapter;
	await adapter.recoverMissedMessages();
	const child = childThreadMessage(f.bot, f.now, f.triggerId, f.childId, f.childContent);
	const handler = createDiscordMessageCreateHandler(adapter, {
		getBotUser: () => f.bot,
		channels: { "channel-1": { engagement: "open" } },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	handler(child.message);
	await Bun.sleep(150);
	expect(f.turns).toEqual([]);
	expect(f.steers).toEqual([]);
	expect(f.database.inbox.messageRow(f.triggerId, "discord/channel/channel-1")?.state).toBe("pending");
	failFetch = false;
	await adapter.recoverMissedMessages();
	for (
		let attempt = 0;
		attempt < 400 &&
		!(f.turns.some((text) => text.includes(f.childContent)) || f.steers.some((text) => text.includes(f.childContent)));
		attempt++
	)
		await Bun.sleep(10);
	expect(f.turns[0]).toContain(f.triggerContent);
	expect(
		f.turns.some((text) => text.includes(f.childContent)) || f.steers.some((text) => text.includes(f.childContent)),
	).toBe(true);
});

test("a Discord recovery completion releases a legacy parent-origin root that stayed in the channel", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-legacy-root-release-"));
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
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const triggerContent = `<@${bot.id}> what is the build status?`;
	const seeded = await Store.open(config.dbPath);
	attachTestBrokerOwnership(
		seeded,
		sessionPortFromResponder({
			bind: async (key, epoch) => `session-${key}-${epoch}`,
			respond: async () => "acknowledged",
		}),
		join(directory, "agent"),
	);
	seedParentChannelRoot(seeded, triggerId, triggerContent, now - 60_000);
	seeded.close();

	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const sessionPort = sessionPortFromResponder({
		bind: async (key, epoch) => `session-${key}-${epoch}`,
		respond: async (_sessionId, text) => {
			turns.push(text);
			return "acknowledged";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	client = await GajaewayClient.connectSocket(config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});
	await Bun.sleep(50);
	expect(turns).toEqual([]);
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")).toMatchObject({
		state: "pending",
		turn_role: null,
	});
	await client.request("gateway.adapterRecovery", { platform: "discord", complete: true });
	for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(10);
	expect(turns).toHaveLength(1);
	expect(turns[0]).toContain(triggerContent);
	expect(database.inbox.messageRow(triggerId, "discord/channel/channel-1")?.state).toBe("done");
});

test("a new Discord channel mention after startup dispatches without waiting for adapter recovery", async () => {
	const f = await openThreadRaceGateway("gajaeway-discord-new-mention-immediate-");
	const now = Date.now();
	const messageId = snowflakeFromTimestamp(now - 10_000);
	const content = "fresh channel mention after startup";
	await f.client.request("chat.send", {
		origin: { platform: "discord", kind: "channel", conversationId: "channel-1" },
		text: content,
		messageId,
		receivedAt: new Date(now).toISOString(),
		engagement: { mentioned: true, group: true, authorId: "human-1" },
	});
	for (let attempt = 0; attempt < 400 && f.turns.length === 0; attempt++) await Bun.sleep(10);
	expect(f.turns).toHaveLength(1);
	expect(f.turns[0]).toContain(content);
});

test("a startup legacy root and a new mention on the same origin keep order until recovery releases both", async () => {
	const now = Date.now();
	const rootId = snowflakeFromTimestamp(now - 120_000);
	const newId = snowflakeFromTimestamp(now - 10_000);
	const rootContent = "startup legacy parent-channel root";
	const newContent = "new mention after startup";
	const f = await openThreadRaceGateway("gajaeway-discord-legacy-new-mixed-", {
		seed: (database) => seedParentChannelRoot(database, rootId, rootContent, now - 120_000),
	});
	await f.client.request("chat.send", {
		origin: { platform: "discord", kind: "channel", conversationId: "channel-1" },
		text: newContent,
		messageId: newId,
		receivedAt: new Date(now).toISOString(),
		engagement: { mentioned: true, group: true, authorId: "human-1" },
	});
	await Bun.sleep(100);
	expect(f.turns).toEqual([]);
	expect(f.database.inbox.messageRow(rootId, "discord/channel/channel-1")?.state).toBe("pending");
	expect(f.database.inbox.messageRow(newId, "discord/channel/channel-1")?.state).toBe("pending");
	await f.client.request("gateway.adapterRecovery", { platform: "discord", complete: true });
	for (
		let attempt = 0;
		attempt < 400 && !(f.turns.length > 0 && [...f.turns, ...f.steers].some((text) => text.includes(newContent)));
		attempt++
	)
		await Bun.sleep(10);
	expect(f.turns[0]).toContain(rootContent);
	expect([...f.turns, ...f.steers].some((text) => text.includes(newContent))).toBe(true);
});

test("a startup legacy root and its persisted thread child wait together and process the root first", async () => {
	const f = await openLegacyRootChildGateway("gajaeway-discord-paired-restart-", {
		waitMs: 10_000,
		connect: "capable",
	});
	if (!f.client) throw new Error("expected a capable adapter client");
	const threadOrigin = {
		platform: "discord" as const,
		kind: "thread" as const,
		conversationId: f.rootId,
		parentId: "channel-1",
		threadVisibility: "public" as const,
	};
	const threadKey = originKey(threadOrigin);
	await Bun.sleep(100);
	expect(f.turns).toEqual([]);
	expect(f.steers).toEqual([]);
	expect(f.database.inbox.messageRow(f.rootId, "discord/channel/channel-1")?.state).toBe("pending");
	expect(f.database.inbox.messageRow(f.childId, threadKey)?.state).toBe("pending");

	// The adapter retries the root under its reconciled thread origin. Moving the
	// pending root into the thread actor must dispatch the root before its child.
	await f.client.request("chat.send", {
		origin: threadOrigin,
		messageId: f.rootId,
		text: f.rootContent,
		receivedAt: new Date(f.now - 120_000).toISOString(),
		engagement: { mentioned: true, group: true, authorId: "human-1", authorName: "alice" },
	});
	for (let attempt = 0; attempt < 400 && f.turns.length === 0; attempt++) await Bun.sleep(10);
	expect(f.turns[0]).toContain(f.rootContent);
	const childSeen = () =>
		childObserved(f.turns, f.steers, f.childContent, {
			database: f.database,
			messageId: f.childId,
			originKey: threadKey,
		});
	for (let attempt = 0; attempt < 400 && !childSeen(); attempt++) await Bun.sleep(10);
	expect(childSeen()).toBe(true);
	expect(f.database.inbox.messageRow(f.rootId, "discord/channel/channel-1")).toBeUndefined();
});

test("a reconciled legacy root sorts before an older persisted thread child in its thread actor", async () => {
	const f = await openLegacyRootChildGateway("gajaeway-discord-paired-sort-", {
		waitMs: 10_000,
		connect: "capable",
		seed: (database, ids) => {
			// The parent-channel row can land after the thread reply when the old
			// adapter accepted the root late; the moved root must still sort first.
			seedParentChannelRoot(database, ids.rootId, ids.rootContent, ids.now - 15_000);
			seedPendingThreadMessage(database, {
				messageId: ids.childId,
				threadId: ids.rootId,
				body: ids.childContent,
				atMs: ids.now - 120_000,
			});
		},
	});
	if (!f.client) throw new Error("expected a capable adapter client");
	const threadOrigin = {
		platform: "discord" as const,
		kind: "thread" as const,
		conversationId: f.rootId,
		parentId: "channel-1",
		threadVisibility: "public" as const,
	};
	const threadKey = originKey(threadOrigin);
	await Bun.sleep(100);
	expect(f.turns).toEqual([]);
	await f.client.request("chat.send", {
		origin: threadOrigin,
		messageId: f.rootId,
		text: f.rootContent,
		receivedAt: new Date(f.now - 15_000).toISOString(),
		engagement: { mentioned: true, group: true, authorId: "human-1", authorName: "alice" },
	});
	for (let attempt = 0; attempt < 400 && f.turns.length === 0; attempt++) await Bun.sleep(10);
	expect(f.turns[0]).toContain(f.rootContent);
	const childSeen = () =>
		childObserved(f.turns, f.steers, f.childContent, {
			database: f.database,
			messageId: f.childId,
			originKey: threadKey,
		});
	for (let attempt = 0; attempt < 400 && !childSeen(); attempt++) await Bun.sleep(10);
	expect(childSeen()).toBe(true);
});

test("a classified legacy root releases its paired persisted thread child", async () => {
	const f = await openLegacyRootChildGateway("gajaeway-discord-paired-classified-", {
		waitMs: 10_000,
		connect: "capable",
	});
	if (!f.client) throw new Error("expected a capable adapter client");
	await Bun.sleep(100);
	expect(f.turns).toEqual([]);
	await writeFile(
		join(f.directory, "recovery-cursor.json"),
		JSON.stringify({
			recoveredThrough: { "channel-1": f.rootId },
			quarantined: {},
			knownDms: {},
			attempts: {},
			acknowledged: { [f.rootId]: 1 },
			deadLetters: [],
			deadLetterDigest: {},
			sequence: 1,
		}),
	);
	const fixture = makeDiscordRecoveryFixture({
		directory: f.directory,
		client: f.client,
		bot: f.bot,
		now: f.now,
		triggerId: f.rootId,
		triggerContent: f.rootContent,
		triggerDeleted: true,
		replies: [],
	});
	adapter = fixture.adapter;
	await adapter.recoverMissedMessages();
	const rootSeen = () => f.turns.some((text) => text.includes(f.rootContent));
	const childSeen = () => [...f.turns, ...f.steers].some((text) => text.includes(f.childContent));
	for (let attempt = 0; attempt < 400 && !(rootSeen() && childSeen()); attempt++) await Bun.sleep(10);
	expect(rootSeen()).toBe(true);
	expect(childSeen()).toBe(true);
});

test("a new thread child arriving while its legacy root is held waits for release", async () => {
	const f = await openLegacyRootChildGateway("gajaeway-discord-paired-live-child-", {
		waitMs: 10_000,
		connect: "capable",
		seed: (database, ids) => {
			seedParentChannelRoot(database, ids.rootId, ids.rootContent, ids.now - 120_000);
			seedPendingThreadMessage(database, {
				messageId: ids.childId,
				threadId: ids.rootId,
				body: ids.childContent,
				atMs: ids.now - 15_000,
			});
		},
	});
	if (!f.client) throw new Error("expected a capable adapter client");
	const threadOrigin = {
		platform: "discord" as const,
		kind: "thread" as const,
		conversationId: f.rootId,
		parentId: "channel-1",
		threadVisibility: "public" as const,
	};
	const threadKey = originKey(threadOrigin);
	const liveChildId = snowflakeFromTimestamp(f.now - 5_000);
	const liveChildContent = `<@${f.bot.id}> one more live reply`;
	await Bun.sleep(100);
	await f.client.request("chat.send", {
		origin: threadOrigin,
		messageId: liveChildId,
		text: liveChildContent,
		receivedAt: new Date(f.now - 5_000).toISOString(),
		engagement: { mentioned: true, group: true, authorId: "human-1", authorName: "alice" },
	});
	await Bun.sleep(150);
	expect(f.turns).toEqual([]);
	expect(f.steers).toEqual([]);
	expect(f.database.inbox.messageRow(f.childId, threadKey)?.state).toBe("pending");
	expect(f.database.inbox.messageRow(liveChildId, threadKey)?.state).toBe("pending");
	await f.client.request("gateway.adapterRecovery", { platform: "discord", complete: true });
	const rootSeen = () => f.turns.some((text) => text.includes(f.rootContent));
	const liveChildSeen = () =>
		childObserved(f.turns, f.steers, liveChildContent, {
			database: f.database,
			messageId: liveChildId,
			originKey: threadKey,
		});
	for (let attempt = 0; attempt < 400 && !(rootSeen() && liveChildSeen()); attempt++) await Bun.sleep(10);
	expect(rootSeen()).toBe(true);
	expect(liveChildSeen()).toBe(true);
});

test("without a capable adapter the paired legacy root and thread child release after the watchdog", async () => {
	const f = await openLegacyRootChildGateway("gajaeway-discord-paired-no-adapter-", {
		waitMs: 400,
		connect: "none",
	});
	await Bun.sleep(100);
	expect(f.turns).toEqual([]);
	expect(f.steers).toEqual([]);
	const rootSeen = () => f.turns.some((text) => text.includes(f.rootContent));
	const childSeen = () => [...f.turns, ...f.steers].some((text) => text.includes(f.childContent));
	for (let attempt = 0; attempt < 400 && !(rootSeen() && childSeen()); attempt++) await Bun.sleep(10);
	expect(rootSeen()).toBe(true);
	expect(childSeen()).toBe(true);
});

test("an older Discord adapter releases both the paired legacy root and stored thread child", async () => {
	const f = await openLegacyRootChildGateway("gajaeway-discord-paired-old-adapter-", {
		waitMs: 400,
		connect: "none",
	});
	await Bun.sleep(100);
	expect(f.turns).toEqual([]);
	expect(f.steers).toEqual([]);
	client = await GajaewayClient.connectSocket(f.config.socketPath, { adapterPlatform: "discord" });
	const rootSeen = () => f.turns.some((text) => text.includes(f.rootContent));
	const childSeen = () => [...f.turns, ...f.steers].some((text) => text.includes(f.childContent));
	for (let attempt = 0; attempt < 400 && !(rootSeen() && childSeen()); attempt++) await Bun.sleep(10);
	expect(rootSeen()).toBe(true);
	expect(childSeen()).toBe(true);
});

test("a legacy Discord adapter hello does not prevent a later capable adapter from reconciling a pending root", async () => {
	const f = await openLegacyRootChildGateway("gajaeway-discord-legacy-then-capable-", {
		waitMs: 10_000,
		connect: "old",
		afterSeed: async (dbPath, ids) => {
			await writeFile(
				join(dirname(dbPath), "recovery-cursor.json"),
				JSON.stringify({
					recoveredThrough: { "channel-1": ids.rootId },
					quarantined: {},
					knownDms: {},
					attempts: {},
					acknowledged: { [ids.rootId]: 1 },
					deadLetters: [],
					deadLetterDigest: {},
					sequence: 1,
				}),
			);
		},
	});
	const legacy = f.client;
	if (!legacy) throw new Error("expected a legacy adapter client");
	await Bun.sleep(100);
	expect(f.turns).toEqual([]);
	expect(f.database.inbox.messageRow(f.rootId, "discord/channel/channel-1")?.state).toBe("pending");
	await legacy.close();
	const capable = await GajaewayClient.connectSocket(f.config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});
	client = capable;
	const fixture = makeDiscordRecoveryFixture({
		directory: f.directory,
		client: capable,
		bot: f.bot,
		now: f.now,
		triggerId: f.rootId,
		triggerContent: f.rootContent,
		replies: [],
	});
	adapter = fixture.adapter;
	await adapter.recoverMissedMessages();
	for (let attempt = 0; attempt < 400 && f.turns.length === 0; attempt++) await Bun.sleep(10);
	expect(f.turns[0]).toContain(f.rootContent);
	const threadKey = originKey(fixture.threadOrigin);
	expect(f.database.inbox.messageRow(f.rootId, threadKey)).toBeDefined();
	expect(f.database.inbox.messageRow(f.rootId, "discord/channel/channel-1")).toBeUndefined();
});

test("an unrelated or already-classified thread is not held by a legacy root", async () => {
	const f = await openLegacyRootChildGateway("gajaeway-discord-paired-unrelated-", {
		waitMs: 10_000,
		connect: "capable",
		seed: (database, ids) => {
			seedParentChannelRoot(database, ids.rootId, ids.rootContent, ids.now - 120_000);
			seedPendingThreadMessage(database, {
				messageId: ids.childId,
				threadId: snowflakeFromTimestamp(ids.now - 30_000),
				body: ids.childContent,
				atMs: ids.now - 15_000,
			});
		},
	});
	for (let attempt = 0; attempt < 400 && f.turns.length === 0; attempt++) await Bun.sleep(10);
	expect(f.turns[0]).toContain(f.childContent);
	expect(f.turns.some((text) => text.includes(f.rootContent))).toBe(false);
	expect(f.database.inbox.messageRow(f.rootId, "discord/channel/channel-1")?.state).toBe("pending");
});

test("a deleted or classified legacy root does not hold its thread child at startup", async () => {
	for (const rootState of ["missing", "classified"] as const) {
		if (server) await server.stop();
		server = undefined;
		if (client) await client.close();
		client = undefined;
		if (adapter) {
			adapter.cancelRecoveryRetry();
			adapter = undefined;
		}
		if (directory) await rm(directory, { recursive: true, force: true });
		const f = await openLegacyRootChildGateway(`gajaeway-discord-paired-${rootState}-root-`, {
			waitMs: 10_000,
			connect: "capable",
			seed: (database, ids) => {
				if (rootState === "classified") seedParentChannelRoot(database, ids.rootId, ids.rootContent, ids.now - 120_000);
				seedPendingThreadMessage(database, {
					messageId: ids.childId,
					threadId: ids.rootId,
					body: ids.childContent,
					atMs: ids.now - 15_000,
				});
			},
			afterSeed: (dbPath, ids) => {
				if (rootState === "classified") setInboundState(dbPath, ids.rootId, "done");
			},
		});
		for (let attempt = 0; attempt < 400 && !f.turns.some((text) => text.includes(f.childContent)); attempt++)
			await Bun.sleep(10);
		expect(f.turns.some((text) => text.includes(f.childContent))).toBe(true);
		await Bun.sleep(100);
		expect(f.turns).toHaveLength(1);
	}
});

test("gateway.adapterRecovery pages pending legacy roots within one frame and resumes by message id cursor", async () => {
	const rootCount = 4_000;
	const channelId = "c".repeat(240);
	const channelKey = `discord/channel/${channelId}`;
	const rootIds = Array.from({ length: rootCount }, (_, index) => String(1000000000000000000n + BigInt(index)));
	const f = await openThreadRaceGateway("gajaeway-discord-pending-roots-pages-", {
		seed: (database) => {
			database.transaction((tx) => {
				const origin = { platform: "discord" as const, kind: "channel" as const, conversationId: channelId };
				const originRefJson = JSON.stringify(origin);
				for (let index = 0; index < rootIds.length; index++) {
					const messageId = rootIds[index] as string;
					const receivedAt = new Date(1_800_000_000_000 + index).toISOString();
					database.inbox.contextRecord(tx, {
						messageId,
						originKey: channelKey,
						authorId: "human-1",
						authorName: "alice",
						authorIsBot: false,
						body: "pending legacy root",
						receivedAt,
					});
					database.inbox.enqueue(tx, {
						messageId,
						originKey: channelKey,
						originRefJson,
						body: "pending legacy root",
						engagementJson: JSON.stringify({
							mentioned: true,
							group: true,
							authorId: "human-1",
							authorName: "alice",
						}),
						receivedAt,
					});
				}
			});
		},
	});
	const seen: string[] = [];
	let cursor: string | undefined;
	let pages = 0;
	let firstPageCount = 0;
	for (;;) {
		const result = (await f.client.request("gateway.adapterRecovery", {
			platform: "discord",
			complete: false,
			...(cursor === undefined ? {} : { cursor }),
		})) as {
			readonly pendingThreadRoots?: readonly { readonly messageId: string; readonly channelId: string }[];
			readonly nextCursor?: string;
		};
		expect(Buffer.byteLength(JSON.stringify(result))).toBeLessThanOrEqual(MAX_FRAME_BYTES);
		const roots = result.pendingThreadRoots ?? [];
		expect(roots.length).toBeGreaterThan(0);
		for (const root of roots) {
			expect(root.channelId).toBe(channelId);
			seen.push(root.messageId);
		}
		pages++;
		if (pages === 1) {
			firstPageCount = roots.length;
			expect(result.nextCursor).toBe(roots.at(-1)?.messageId);
			// Roots handled between pages must not shift the next page into
			// skipping later entries: the cursor is the last message id, not an offset.
			const raw = new Database(f.config.dbPath);
			try {
				raw.exec("PRAGMA busy_timeout = 5000");
				raw
					.query("UPDATE inbound_messages SET state = 'done' WHERE origin_key = ? AND message_id <= ?")
					.run(channelKey, result.nextCursor as string);
			} finally {
				raw.close();
			}
		}
		if (result.nextCursor === undefined) break;
		expect(result.nextCursor).not.toBe(cursor);
		cursor = result.nextCursor;
		expect(pages).toBeLessThan(20);
	}
	expect(pages).toBeGreaterThan(1);
	expect(seen).toHaveLength(rootCount);
	expect(new Set(seen).size).toBe(rootCount);
	expect(seen.length - firstPageCount).toBe(rootCount - firstPageCount);
	const evidence = (await f.client.request("gateway.adapterRecovery", {
		platform: "discord",
		complete: false,
		messageIds: rootIds.slice(0, 500),
	})) as {
		readonly recorded: true;
		readonly acceptedMessageIds?: readonly string[];
		readonly declinedMessageIds?: readonly string[];
		readonly legacyContextMessageIds?: readonly string[];
		readonly pendingThreadRoots?: unknown;
		readonly nextCursor?: unknown;
	};
	expect(evidence).toEqual({
		recorded: true,
		acceptedMessageIds: rootIds.slice(0, 500),
		declinedMessageIds: [],
		legacyContextMessageIds: [],
	});
	expect(evidence.pendingThreadRoots).toBeUndefined();
	expect(evidence.nextCursor).toBeUndefined();
	for (const invalid of [
		{ platform: "discord", complete: false, cursor: "" },
		{ platform: "discord", complete: false, cursor: "not-a-message-id" },
		{ platform: "discord", complete: false, cursor: 7 },
		{ platform: "discord", complete: true, cursor: rootIds[0] },
		{ platform: "discord", complete: true, messageIds: [rootIds[0]] },
		{ platform: "discord", complete: false, cursor: rootIds[0], messageIds: [rootIds[0]] },
		{ platform: "discord", complete: false, messageIds: [] },
		{ platform: "discord", complete: false, messageIds: [rootIds[0], rootIds[0]] },
		{ platform: "discord", complete: false, messageIds: ["not a message id"] },
		{ platform: "discord", complete: false, messageIds: rootIds.slice(0, 501) },
	]) {
		await expect(f.client.request("gateway.adapterRecovery", invalid as never)).rejects.toMatchObject({
			code: "invalid_params",
		});
	}
});

test("Discord adapter registers every pending-root page before releasing discovery and reporting completion", async () => {
	const f = await openLegacyRootChildGateway("gajaeway-discord-adapter-pages-", {
		waitMs: 10_000,
		connect: "capable",
		seed: (database, ids) => {
			seedParentChannelRoot(database, ids.rootId, ids.rootContent, ids.now - 120_000);
		},
	});
	if (!f.client) throw new Error("expected a capable adapter client");
	const events: string[] = [];
	let queryCount = 0;
	let pagesStarted!: () => void;
	const pagesStartedPromise = new Promise<void>((resolve) => {
		pagesStarted = resolve;
	});
	let releaseSecondPage!: () => void;
	const secondPageGate = new Promise<void>((resolve) => {
		releaseSecondPage = resolve;
	});
	const originalRequest = f.client.request.bind(f.client);
	f.client.request = (async (verb: string, params: unknown) => {
		if (verb === "gateway.adapterRecovery") {
			if ((params as { readonly messageIds?: unknown }).messageIds !== undefined)
				return await originalRequest(verb as never, params as never);
			const { complete, cursor } = params as { readonly complete?: boolean; readonly cursor?: string };
			if (complete === true) {
				events.push("adapterRecovery:true");
				return await originalRequest(verb as never, params as never);
			}
			queryCount++;
			if (queryCount === 1) {
				events.push("adapterRecovery:false:0");
				return {
					recorded: true,
					pendingThreadRoots: [{ messageId: f.rootId, channelId: "channel-1" }],
					nextCursor: f.rootId,
				};
			}
			if (queryCount === 2) {
				events.push(`adapterRecovery:false:${cursor ?? ""}`);
				pagesStarted();
				await secondPageGate;
				return { recorded: true, pendingThreadRoots: [] };
			}
		}
		if (verb === "chat.send" && (params as { readonly messageId?: unknown }).messageId === f.rootId)
			events.push(`chat.send:${f.rootId}`);
		return await originalRequest(verb as never, params as never);
	}) as typeof f.client.request;
	const bot = f.bot;
	const threadOrigin = {
		platform: "discord" as const,
		kind: "thread" as const,
		conversationId: f.rootId,
		parentId: "channel-1",
		threadVisibility: "public" as const,
	};
	const threadKey = originKey(threadOrigin);
	const fixture = makeDiscordRecoveryFixture({
		directory: f.directory,
		client: f.client,
		bot,
		now: f.now,
		triggerId: f.rootId,
		triggerContent: f.rootContent,
		replies: [],
	});
	adapter = fixture.adapter;
	const recovery = adapter.recoverMissedMessages();
	await pagesStartedPromise;
	const child = childThreadMessage(bot, f.now, f.rootId, f.childId, f.childContent);
	const handler = createDiscordMessageCreateHandler(adapter, {
		getBotUser: () => bot,
		channels: { "channel-1": { engagement: "open" } },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	handler(child.message);
	await Bun.sleep(150);
	expect(f.turns).toEqual([]);
	expect(f.steers).toEqual([]);
	expect(events.some((event) => event === "adapterRecovery:true")).toBe(false);
	releaseSecondPage();
	await recovery;
	const rootSeen = () => f.turns.some((text) => text.includes(f.rootContent));
	const childSeen = () =>
		childObserved(f.turns, f.steers, f.childContent, {
			database: f.database,
			messageId: f.childId,
			originKey: threadKey,
		});
	for (let attempt = 0; attempt < 400 && !(rootSeen() && childSeen()); attempt++) await Bun.sleep(10);
	expect(rootSeen()).toBe(true);
	expect(childSeen()).toBe(true);
	expect(f.turns[0]).toContain(f.rootContent);
	expect(events.filter((event) => event === "adapterRecovery:false:0")).toHaveLength(1);
	expect(events.filter((event) => event === `adapterRecovery:false:${f.rootId}`)).toHaveLength(1);
	const queryIndex = events.indexOf(`adapterRecovery:false:${f.rootId}`);
	const sendIndex = events.indexOf(`chat.send:${f.rootId}`);
	const completeIndex = events.indexOf("adapterRecovery:true");
	expect(sendIndex).toBeGreaterThan(queryIndex);
	expect(completeIndex).toBeGreaterThan(queryIndex);
});

test("a failed middle pending-root page keeps the discovery hold and withholds completion", async () => {
	const f = await openLegacyRootChildGateway("gajaeway-discord-adapter-page-failure-", {
		waitMs: 10_000,
		connect: "capable",
		seed: (database, ids) => {
			seedParentChannelRoot(database, ids.rootId, ids.rootContent, ids.now - 120_000);
		},
	});
	if (!f.client) throw new Error("expected a capable adapter client");
	const events: string[] = [];
	let queryCount = 0;
	let failMiddle = true;
	const originalRequest = f.client.request.bind(f.client);
	f.client.request = (async (verb: string, params: unknown) => {
		if (verb === "gateway.adapterRecovery") {
			if ((params as { readonly messageIds?: unknown }).messageIds !== undefined)
				return await originalRequest(verb as never, params as never);
			const { complete, cursor } = params as { readonly complete?: boolean; readonly cursor?: string };
			if (complete === true) events.push("adapterRecovery:true");
			else {
				queryCount++;
				if (failMiddle && queryCount === 1) {
					events.push("adapterRecovery:false:first");
					return {
						recorded: true,
						pendingThreadRoots: [{ messageId: f.rootId, channelId: "channel-1" }],
						nextCursor: f.rootId,
					};
				}
				if (failMiddle && cursor === f.rootId) {
					events.push("adapterRecovery:false:failed-middle");
					throw new Error("middle page unavailable");
				}
			}
		}
		return await originalRequest(verb as never, params as never);
	}) as typeof f.client.request;
	const threadOrigin = {
		platform: "discord" as const,
		kind: "thread" as const,
		conversationId: f.rootId,
		parentId: "channel-1",
		threadVisibility: "public" as const,
	};
	const threadKey = originKey(threadOrigin);
	await writeFile(
		join(f.directory, "recovery-cursor.json"),
		JSON.stringify({
			recoveredThrough: { "channel-1": f.rootId },
			quarantined: {},
			knownDms: {},
			attempts: {},
			acknowledged: { [f.rootId]: 1 },
			deadLetters: [],
			deadLetterDigest: {},
			sequence: 1,
		}),
	);
	const fixture = makeDiscordRecoveryFixture({
		directory: f.directory,
		client: f.client,
		bot: f.bot,
		now: f.now,
		triggerId: f.rootId,
		triggerContent: f.rootContent,
		replies: [],
	});
	adapter = fixture.adapter;
	await adapter.recoverMissedMessages();
	expect(events).toContain("adapterRecovery:false:first");
	expect(events).toContain("adapterRecovery:false:failed-middle");
	expect(events).not.toContain("adapterRecovery:true");
	const child = childThreadMessage(f.bot, f.now, f.rootId, f.childId, f.childContent);
	createDiscordMessageCreateHandler(adapter, {
		getBotUser: () => f.bot,
		channels: { "channel-1": { engagement: "open" } },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	})(child.message);
	await Bun.sleep(150);
	expect(f.turns).toEqual([]);
	expect(f.steers).toEqual([]);
	failMiddle = false;
	void adapter.recoverMissedMessages();
	const rootSeen = () => f.turns.some((text) => text.includes(f.rootContent));
	const childSeen = () =>
		childObserved(f.turns, f.steers, f.childContent, {
			database: f.database,
			messageId: f.childId,
			originKey: threadKey,
		});
	for (let attempt = 0; attempt < 400 && !(rootSeen() && childSeen()); attempt++) await Bun.sleep(10);
	expect(rootSeen()).toBe(true);
	expect(childSeen()).toBe(true);
	expect(f.turns[0]).toContain(f.rootContent);
});

test("a replaced connection during a pending-root page fails the whole query", async () => {
	const f = await openLegacyRootChildGateway("gajaeway-discord-adapter-page-replace-", {
		waitMs: 10_000,
		connect: "capable",
		seed: (database, ids) => {
			seedParentChannelRoot(database, ids.rootId, ids.rootContent, ids.now - 120_000);
		},
	});
	if (!f.client) throw new Error("expected a capable adapter client");
	await writeFile(
		join(f.directory, "recovery-cursor.json"),
		JSON.stringify({
			recoveredThrough: { "channel-1": f.rootId },
			quarantined: {},
			knownDms: {},
			attempts: {},
			acknowledged: { [f.rootId]: 1 },
			deadLetters: [],
			deadLetterDigest: {},
			sequence: 1,
		}),
	);
	const events: string[] = [];
	let secondStarted!: () => void;
	const secondStartedPromise = new Promise<void>((resolve) => {
		secondStarted = resolve;
	});
	let releaseSecondPage!: () => void;
	const secondPageGate = new Promise<void>((resolve) => {
		releaseSecondPage = resolve;
	});
	const originalRequest = f.client.request.bind(f.client);
	f.client.request = (async (verb: string, params: unknown) => {
		if (verb === "gateway.adapterRecovery") {
			if ((params as { readonly messageIds?: unknown }).messageIds !== undefined)
				return await originalRequest(verb as never, params as never);
			const { complete, cursor } = params as { readonly complete?: boolean; readonly cursor?: string };
			if (complete === true) {
				events.push("old:complete");
				return await originalRequest(verb as never, params as never);
			}
			if (cursor === undefined) {
				events.push("old:page1");
				return {
					recorded: true,
					pendingThreadRoots: [{ messageId: f.rootId, channelId: "channel-1" }],
					nextCursor: f.rootId,
				};
			}
			events.push(`old:page2:start:${cursor}`);
			secondStarted();
			await secondPageGate;
			events.push("old:page2:return");
			return { recorded: true, pendingThreadRoots: [] };
		}
		if (verb === "chat.send" && (params as { readonly messageId?: unknown }).messageId === f.rootId)
			events.push(`old:send:${f.rootId}`);
		return await originalRequest(verb as never, params as never);
	}) as typeof f.client.request;
	const fixture = makeDiscordRecoveryFixture({
		directory: f.directory,
		client: f.client,
		bot: f.bot,
		now: f.now,
		triggerId: f.rootId,
		triggerContent: f.rootContent,
		replies: [],
	});
	adapter = fixture.adapter;
	const oldPass = adapter.recoverMissedMessages();
	await secondStartedPromise;
	const replacement = await GajaewayClient.connectSocket(f.config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});
	try {
		adapter.adoptClient(replacement);
		releaseSecondPage();
		await oldPass;
		adapter.cancelRecoveryRetry();
		expect(events).toContain("old:page1");
		expect(events).toContain(`old:page2:start:${f.rootId}`);
		expect(events).toContain("old:page2:return");
		expect(events).not.toContain("old:complete");
		expect(events).not.toContain(`old:send:${f.rootId}`);
		expect(f.database.inbox.messageRow(f.rootId, "discord/channel/channel-1")?.state).toBe("pending");
	} finally {
		releaseSecondPage();
		await replacement.close();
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
	client = await GajaewayClient.connectSocket(config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});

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
	client = await GajaewayClient.connectSocket(config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});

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

async function openHeldLegacyRootForRecovery(label: string): Promise<{
	readonly config: GatewayConfig;
	readonly database: Store;
	readonly client: GajaewayClient;
	readonly bot: { readonly id: string };
	readonly now: number;
	readonly triggerId: string;
	readonly childId: string;
	readonly triggerContent: string;
	readonly childContent: string;
	readonly turns: string[];
	readonly steers: string[];
}> {
	directory = await mkdtemp(join(tmpdir(), label));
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
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 120_000);
	const childId = snowflakeFromTimestamp(now - 15_000);
	const triggerContent = `<@${bot.id}> what is the build status?`;
	const childContent = `<@${bot.id}> and one more detail`;
	const seeded = await Store.open(config.dbPath);
	attachTestBrokerOwnership(
		seeded,
		sessionPortFromResponder({
			bind: async (key, epoch) => `session-${key}-${epoch}`,
			respond: async () => "acknowledged",
		}),
		join(directory, "agent"),
	);
	seedParentChannelRoot(seeded, triggerId, triggerContent, now - 120_000);
	seeded.close();
	await writeFile(
		join(directory, "recovery-cursor.json"),
		JSON.stringify({
			recoveredThrough: { "channel-1": triggerId, [triggerId]: triggerId },
			quarantined: {},
			knownDms: {},
			attempts: {},
			acknowledged: { [triggerId]: 1 },
			deadLetters: [],
			deadLetterDigest: {},
			sequence: 1,
		}),
	);
	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const steers: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => `session-${key}-${epoch}`,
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
	client = await GajaewayClient.connectSocket(config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});
	await Bun.sleep(100);
	return {
		config,
		database,
		client,
		bot,
		now,
		triggerId,
		childId,
		triggerContent,
		childContent,
		turns,
		steers,
	};
}

async function openThreadRaceGateway(
	label: string,
	options?: {
		readonly bind?: (originKey: string, epoch: number) => string | Promise<string>;
		readonly seed?: (database: Store) => void;
	},
): Promise<{
	readonly config: GatewayConfig;
	readonly database: Store;
	readonly client: GajaewayClient;
	readonly turns: string[];
	readonly steers: string[];
}> {
	directory = await mkdtemp(join(tmpdir(), label));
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
		bind: async (key, epoch) => options?.bind?.(key, epoch) ?? `session-${key}-${epoch}`,
		respond: async (_sessionId, text) => {
			turns.push(text);
			return "acknowledged";
		},
		onSteer: (input) => {
			steers.push(input.text);
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	options?.seed?.(database);
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	const connectedClient = await GajaewayClient.connectSocket(config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});
	client = connectedClient;
	return { config, database, client: connectedClient, turns, steers };
}

function seedParentChannelRoot(database: Store, messageId: string, body: string, atMs: number): void {
	const parentOrigin = { platform: "discord" as const, kind: "channel" as const, conversationId: "channel-1" };
	const parentKey = "discord/channel/channel-1";
	const receivedAt = new Date(atMs).toISOString();
	database.transaction((tx) => {
		database.inbox.contextRecord(tx, {
			messageId,
			originKey: parentKey,
			authorId: "human-1",
			authorName: "alice",
			authorIsBot: false,
			body,
			receivedAt,
		});
		database.inbox.enqueue(tx, {
			messageId,
			originKey: parentKey,
			originRefJson: JSON.stringify(parentOrigin),
			body,
			engagementJson: JSON.stringify({ mentioned: true, group: true, authorId: "human-1", authorName: "alice" }),
			receivedAt,
		});
	});
}

function seedPendingThreadMessage(
	database: Store,
	input: {
		readonly messageId: string;
		readonly threadId: string;
		readonly parentId?: string;
		readonly body: string;
		readonly atMs: number;
		readonly mentioned?: boolean;
	},
): void {
	const origin = {
		platform: "discord" as const,
		kind: "thread" as const,
		conversationId: input.threadId,
		parentId: input.parentId ?? "channel-1",
		threadVisibility: "public" as const,
	};
	const key = originKey(origin);
	const receivedAt = new Date(input.atMs).toISOString();
	database.transaction((tx) => {
		database.inbox.contextRecord(tx, {
			messageId: input.messageId,
			originKey: key,
			authorId: "human-1",
			authorName: "alice",
			authorIsBot: false,
			body: input.body,
			receivedAt,
		});
		database.inbox.enqueue(tx, {
			messageId: input.messageId,
			originKey: key,
			originRefJson: JSON.stringify(origin),
			body: input.body,
			engagementJson: JSON.stringify({
				mentioned: input.mentioned !== false,
				group: true,
				authorId: "human-1",
				authorName: "alice",
			}),
			receivedAt,
		});
	});
}

function setInboundState(dbPath: string, messageId: string, state: "pending" | "processing" | "done"): void {
	const raw = new Database(dbPath);
	try {
		raw.exec("PRAGMA busy_timeout = 5000");
		raw.query("UPDATE inbound_messages SET state = ? WHERE message_id = ?").run(state, messageId);
	} finally {
		raw.close();
	}
}

function makeDiscordThreadRetry(options: {
	readonly directory: string;
	readonly client: GajaewayClient;
	readonly bot: { readonly id: string };
	readonly now: number;
	readonly triggerId: string;
	readonly triggerContent: string;
	readonly reply?: { readonly id: string; readonly content: string };
}) {
	const replyMessage = options.reply
		? {
				id: options.reply.id,
				content: options.reply.content,
				author: { id: "helper-bot", bot: true, username: "helper" },
				channel: { id: options.triggerId, type: 11, parentId: "channel-1" },
				mentions: { has: () => false },
				createdTimestamp: options.now - 30_000,
			}
		: undefined;
	const threadChannel = {
		id: options.triggerId,
		type: 11,
		parentId: "channel-1",
		messages: {
			async fetch(fetchOptions: { after?: string; limit: number }) {
				if (!replyMessage) return [];
				const after = fetchOptions.after ?? "0";
				return BigInt(replyMessage.id) > BigInt(after) ? [replyMessage] : [];
			},
		},
	};
	const trigger = {
		id: options.triggerId,
		content: options.triggerContent,
		author: { id: "human-1", username: "alice" },
		channel: { id: "channel-1", type: 0, name: "general" },
		guild: { name: "guild" },
		mentions: { has: (user: unknown) => user === options.bot },
		createdTimestamp: options.now - 60_001,
		startThread: async () => {
			throw Object.assign(new Error("Thread already created"), { code: 160004 });
		},
	};
	const discord = {
		channels: {
			fetch: async (id: string) => (id === options.triggerId ? threadChannel : undefined),
		},
	};
	const adapter = new ReconnectingGateway(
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
		join(options.directory, "recovery-cursor.json"),
		() => options.bot,
		options.client,
		async () => {},
	);
	const engagement = decideInbound(trigger as never, options.bot, undefined);
	if (!engagement) throw new Error("expected trigger engagement");
	return {
		adapter,
		trigger,
		engagement,
		channelOrigin: discordMessageOrigin(trigger as never),
	};
}

function makeDiscordRecoveryFixture(options: {
	readonly directory: string;
	readonly client: GajaewayClient;
	readonly bot: { readonly id: string };
	readonly now: number;
	readonly triggerId: string;
	readonly triggerContent: string;
	readonly triggerCreatedAtMs?: number;
	readonly triggerDeleted?: boolean;
	readonly failingChannelId?: string;
	readonly beforeParentFetch?: (fetchOptions: unknown) => Promise<void> | void;
	readonly saveCursors?: (path: string, state: unknown) => Promise<void>;
	readonly replies: readonly {
		readonly id: string;
		readonly content: string;
		readonly bot?: boolean;
		readonly mentioned?: boolean;
		readonly atMs: number;
	}[];
}) {
	const replies = options.replies.map((entry) => ({
		id: entry.id,
		content: entry.content,
		author: entry.bot
			? { id: "helper-bot", bot: true, username: "helper" }
			: { id: `author-${entry.id}`, username: "alice" },
		channel: { id: options.triggerId, type: 11, parentId: "channel-1" },
		mentions: { has: (user: unknown) => entry.mentioned === true && user === options.bot },
		createdTimestamp: entry.atMs,
	}));
	const threadChannel = {
		id: options.triggerId,
		type: 11,
		parentId: "channel-1",
		messages: {
			async fetch(fetchOptions: { after?: string; limit: number }) {
				const after = fetchOptions.after ?? "0";
				return replies.filter((reply) => BigInt(reply.id) > BigInt(after)).slice(0, fetchOptions.limit);
			},
		},
	};
	const trigger = {
		id: options.triggerId,
		content: options.triggerContent,
		author: { id: "human-1", username: "alice" },
		channel: { id: "channel-1", type: 0, name: "general" },
		guild: { name: "guild" },
		mentions: { has: (user: unknown) => user === options.bot },
		createdTimestamp: options.triggerCreatedAtMs ?? options.now - 120_001,
		startThread: async () => {
			throw Object.assign(new Error("Thread already created"), { code: 160004 });
		},
	};
	const parentChannel = {
		id: "channel-1",
		type: 0,
		name: "general",
		messages: {
			async fetch(fetchOptions: { after?: string; limit: number }) {
				await options.beforeParentFetch?.(fetchOptions);
				const after = (fetchOptions as { readonly after?: string }).after ?? "0";
				return !options.triggerDeleted && BigInt(options.triggerId) > BigInt(after) ? [trigger] : [];
			},
		},
		threads: {
			fetchActive: async () => ({ threads: [threadChannel] }),
			fetchArchived: async () => ({ threads: [], hasMore: false }),
		},
	};
	const discord = {
		channels: {
			fetch: async (id: string) => {
				if (id === options.failingChannelId) throw new Error("service temporarily unavailable");
				if (id === "channel-1") return parentChannel;
				if (id === options.triggerId) return threadChannel;
				return undefined;
			},
		},
	};
	const adapter = new ReconnectingGateway(
		"socket",
		discord as never,
		{
			tokenFile: "token",
			token: "redacted",
			configPath: "config",
			channels: {
				"channel-1": { engagement: "open" },
				...(options.failingChannelId ? { [options.failingChannelId]: { engagement: "open" } } : {}),
			},
		} as never,
		undefined,
		undefined,
		join(options.directory, "recovery-cursor.json"),
		() => options.bot,
		options.client,
		async () => {},
		undefined,
		undefined,
		undefined,
		undefined,
		options.saveCursors,
	);
	return {
		adapter,
		threadOrigin: {
			platform: "discord" as const,
			kind: "thread" as const,
			conversationId: options.triggerId,
			parentId: "channel-1",
			threadVisibility: "public" as const,
		},
	};
}

async function expectRootBeforeChild(f: Awaited<ReturnType<typeof openPendingLegacyRootChildScenario>>): Promise<void> {
	const seen = () => [...f.turns, ...f.steers].some((text) => text.includes(f.childContent));
	for (let attempt = 0; attempt < 400 && !seen(); attempt++) await Bun.sleep(10);
	expect(seen()).toBe(true);
	expect(f.turns[0]).toContain(f.triggerContent);
}

async function openPendingLegacyRootChildScenario(label: string): Promise<{
	readonly directory: string;
	readonly config: GatewayConfig;
	readonly database: Store;
	readonly client: GajaewayClient;
	readonly bot: { readonly id: string };
	readonly now: number;
	readonly triggerId: string;
	readonly childId: string;
	readonly triggerContent: string;
	readonly childContent: string;
	readonly turns: string[];
	readonly steers: string[];
	readonly makeFixture: (overrides?: {
		readonly triggerDeleted?: boolean;
		readonly beforeParentFetch?: (fetchOptions: unknown) => Promise<void> | void;
	}) => {
		readonly adapter: ReconnectingGateway;
		readonly threadOrigin: {
			readonly platform: "discord";
			readonly kind: "thread";
			readonly conversationId: string;
			readonly parentId: string;
			readonly threadVisibility: "public";
		};
	};
}> {
	directory = await mkdtemp(join(tmpdir(), label));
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
	const bot = { id: "bot-9" };
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 120_000);
	const childId = snowflakeFromTimestamp(now - 15_000);
	const triggerContent = `<@${bot.id}> what is the build status?`;
	const childContent = `<@${bot.id}> and one more detail`;
	const seeded = await Store.open(config.dbPath);
	attachTestBrokerOwnership(
		seeded,
		sessionPortFromResponder({
			bind: async (key, epoch) => `session-${key}-${epoch}`,
			respond: async () => "acknowledged",
		}),
		join(directory, "agent"),
	);
	seedParentChannelRoot(seeded, triggerId, triggerContent, now - 120_000);
	seeded.close();
	await writeFile(
		join(directory, "recovery-cursor.json"),
		JSON.stringify({
			recoveredThrough: { "channel-1": triggerId },
			quarantined: {},
			knownDms: {},
			attempts: {},
			acknowledged: { [triggerId]: 1 },
			deadLetters: [],
			deadLetterDigest: {},
			sequence: 1,
		}),
	);
	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const steers: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => `session-${key}-${epoch}`,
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
	client = await GajaewayClient.connectSocket(config.socketPath, {
		adapterPlatform: "discord",
		adapterThreadRootReconciliation: true,
	});
	const connected = client;
	return {
		directory,
		config,
		database,
		client: connected,
		bot,
		now,
		triggerId,
		childId,
		triggerContent,
		childContent,
		turns,
		steers,
		makeFixture: (overrides) =>
			makeDiscordRecoveryFixture({
				directory,
				client: connected,
				bot,
				now,
				triggerId,
				triggerContent,
				replies: [],
				...(overrides?.triggerDeleted ? { triggerDeleted: true } : {}),
				...(overrides?.beforeParentFetch ? { beforeParentFetch: overrides.beforeParentFetch } : {}),
			}),
	};
}

async function openLegacyRootChildGateway(
	label: string,
	options: {
		readonly waitMs?: number;
		readonly connect?: "capable" | "old" | "none";
		readonly seed?: (
			database: Store,
			ids: {
				readonly rootId: string;
				readonly childId: string;
				readonly rootContent: string;
				readonly childContent: string;
				readonly now: number;
			},
		) => void;
		readonly afterSeed?: (
			dbPath: string,
			ids: {
				readonly rootId: string;
				readonly childId: string;
				readonly rootContent: string;
				readonly childContent: string;
				readonly now: number;
			},
		) => void;
	} = {},
): Promise<{
	readonly directory: string;
	readonly config: GatewayConfig;
	readonly database: Store;
	readonly client: GajaewayClient | undefined;
	readonly bot: { readonly id: string };
	readonly now: number;
	readonly rootId: string;
	readonly childId: string;
	readonly rootContent: string;
	readonly childContent: string;
	readonly turns: string[];
	readonly steers: string[];
}> {
	directory = await mkdtemp(join(tmpdir(), label));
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
	const bot = { id: "bot-9" };
	const now = Date.now();
	const rootId = snowflakeFromTimestamp(now - 120_000);
	const childId = snowflakeFromTimestamp(now - 15_000);
	const rootContent = `<@${bot.id}> what is the build status?`;
	const childContent = `<@${bot.id}> and one more detail`;
	const seeded = await Store.open(config.dbPath);
	attachTestBrokerOwnership(
		seeded,
		sessionPortFromResponder({
			bind: async (key, epoch) => `session-${key}-${epoch}`,
			respond: async () => "acknowledged",
		}),
		join(directory, "agent"),
	);
	if (options.seed) options.seed(seeded, { rootId, childId, rootContent, childContent, now });
	else {
		seedParentChannelRoot(seeded, rootId, rootContent, now - 120_000);
		seedPendingThreadMessage(seeded, {
			messageId: childId,
			threadId: rootId,
			body: childContent,
			atMs: now - 15_000,
		});
	}
	seeded.close();
	options.afterSeed?.(config.dbPath, { rootId, childId, rootContent, childContent, now });
	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const steers: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (key, epoch) => `session-${key}-${epoch}`,
		respond: async (_sessionId, text) => {
			turns.push(text);
			return "acknowledged";
		},
		onSteer: (input) => {
			steers.push(input.text);
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({
		config,
		database,
		sessionPort,
		onStop: () => database.close(),
		...(options.waitMs === undefined ? {} : { legacyDiscordThreadRootAdapterWaitMs: options.waitMs }),
	});
	const connect = options.connect ?? "capable";
	let connected: GajaewayClient | undefined;
	if (connect !== "none") {
		connected = await GajaewayClient.connectSocket(config.socketPath, {
			adapterPlatform: "discord",
			...(connect === "capable" ? { adapterThreadRootReconciliation: true } : {}),
		});
		client = connected;
	}
	return {
		directory,
		config,
		database,
		client: connected,
		bot,
		now,
		rootId,
		childId,
		rootContent,
		childContent,
		turns,
		steers,
	};
}

function childThreadMessage(
	bot: { readonly id: string },
	now: number,
	triggerId: string,
	childId: string,
	content: string,
) {
	const message = {
		id: childId,
		content,
		author: { id: "human-1", username: "alice" },
		channel: { id: triggerId, type: 11, parentId: "channel-1" },
		mentions: { has: (user: unknown) => user === bot },
		createdTimestamp: now - 15_000,
	};
	const engagement = decideInbound(message as never, bot, undefined);
	if (!engagement) throw new Error("expected child engagement");
	return { message, engagement };
}

function childObserved(
	turns: readonly string[],
	steers: readonly string[],
	childContent: string,
	consumed?: { readonly database: Store; readonly messageId: string; readonly originKey: string },
): boolean {
	return (
		steers.some((text) => text.includes(childContent)) ||
		turns.slice(1).some((text) => text.includes(childContent)) ||
		(consumed !== undefined &&
			turns.some((text) => text.includes(childContent)) &&
			consumed.database.inbox.messageRow(consumed.messageId, consumed.originKey)?.state === "done")
	);
}
