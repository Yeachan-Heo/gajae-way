import { afterEach, expect, test } from "bun:test";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { preparePromptImages } from "@gajae-gateway/images";
import { ProtocolError } from "@gajae-gateway/protocol";
import { decideInbound, ReconnectingGateway } from "../../adapter-discord/src/main";
import { discordMessageOrigin } from "../../adapter-discord/src/origin";
import { snowflakeFromTimestamp } from "../../adapter-discord/src/recovery";
import { GajaewayClient } from "../../sdk/src/index";
import type { GatewayConfig } from "../src/config";
import { type GatewayServer, startUnixServer } from "../src/server/server";
import { Store } from "../src/store";
import { attachTestBrokerOwnership, sessionPortFromScript } from "./session-port.fake";

const ORIGIN_KEY = "discord/channel/chan-1";
const VALID_PROMPT_PNG = Uint8Array.from(
	Buffer.from(
		"iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEklEQVR4nGP4z8DAAMIM/4EAAB/uBfsL2WiLAAAAAElFTkSuQmCC",
		"base64",
	),
);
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

test("a declined image message stays in the gateway context for the next engaged turn", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-declined-image-context-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { "chan-1": { engagement: "mention-open" } },
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (originKey, epoch) => `session-${originKey}-${epoch}`,
		respond: async (_session, text) => {
			turns.push(text);
			return "acknowledged";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	client = await GajaewayClient.connectSocket(config.socketPath, { adapterPlatform: "discord" });

	const bot = { id: "bot-9" };
	const now = Date.now();
	const imageId = snowflakeFromTimestamp(now - 60_000);
	const followId = snowflakeFromTimestamp(now - 30_000);
	const imageMessage = {
		id: imageId,
		content: "look at this screenshot",
		author: { id: "human-1", username: "alice" },
		channel: { id: "chan-1", name: "general" },
		guild: { name: "guild" },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
		createdTimestamp: now - 60_000,
	};
	let preparations = 0;
	adapter = new ReconnectingGateway(
		config.socketPath,
		{ channels: { fetch: async () => ({ messages: { fetch: async () => imageMessage } }) } } as never,
		{
			tokenFile: "token",
			token: "redacted",
			configPath: "config",
			channels: { "chan-1": { engagement: "mention-open" } },
		} as never,
		undefined,
		undefined,
		join(directory, "recovery-cursor.json"),
		() => bot,
		client,
		async () => {},
		undefined,
		undefined,
		async () => {
			preparations++;
			throw new Error("a declined image must not be prepared");
		},
	);
	const engagement = decideInbound(imageMessage as never, bot, undefined);
	if (!engagement) throw new Error("expected adapter engagement");
	expect(await adapter.processImage(imageMessage as never, engagement)).toBe("acked");
	expect(preparations).toBe(0);
	expect(database.inbox.contextUnread(ORIGIN_KEY).map((row) => row.message_id)).toEqual([imageId]);

	const sent = await adapter.requestInboundResult(
		followId,
		discordMessageOrigin(imageMessage as never),
		"what was on my screen?",
		{
			mentioned: true,
			group: true,
			authorId: "human-1",
			authorName: "alice",
		},
		new Date(now - 30_000).toISOString(),
	);
	expect(sent.verdict).toBe("acked");
	for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(10);
	expect(turns).toHaveLength(1);
	expect(turns[0]).toContain("look at this screenshot");
	expect(turns[0]).toContain(imageId);
	expect(turns[0]).toContain("photo.png");
	expect(preparations).toBe(0);
});

test("a negative image preflight remains durable when the adapter crashes before its declined marker commits", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-negative-preflight-crash-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { "chan-1": { engagement: "mention-open" }, "chan-2": { engagement: "mention-open" } },
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (originKey, epoch) => `session-${originKey}-${epoch}`,
		respond: async (_session, text) => {
			turns.push(text);
			return "acknowledged";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	client = await GajaewayClient.connectSocket(config.socketPath, { adapterPlatform: "discord" });

	const bot = { id: "bot-9" };
	const now = Date.now();
	const imageId = snowflakeFromTimestamp(now - 60_000);
	const imageMessage = {
		id: imageId,
		content: "look at this screenshot",
		author: { id: "human-1", username: "alice" },
		channel: { id: "chan-1", name: "general" },
		guild: { name: "guild" },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
		createdTimestamp: now - 60_000,
	};
	const engagement = decideInbound(imageMessage as never, bot, undefined);
	if (!engagement) throw new Error("expected adapter engagement");
	const cursorPath = join(directory, "recovery-cursor.json");
	const outboxPath = join(directory, "image-outbox.json");
	let crashAfterPreflight!: () => void;
	const preflightReturned = new Promise<void>((resolve) => {
		crashAfterPreflight = resolve;
	});
	const originalRequest = client.request.bind(client);
	const wrappedRequest = (async (verb: string, params?: unknown) => {
		const result = await originalRequest(verb, params);
		if (
			verb === "chat.preflight" &&
			(params as { messageId?: string } | undefined)?.messageId === imageId &&
			(result as { engaged?: boolean } | undefined)?.engaged === false
		) {
			crashAfterPreflight();
			// Hold the adapter after the gateway's durable negative response and before it can
			// receive and persist its local declined marker: a crash in that window.
			await new Promise<void>(() => {});
		}
		return result;
	}) as typeof client.request;
	client.request = wrappedRequest;
	let preparations = 0;
	const crashedAdapter = new ReconnectingGateway(
		config.socketPath,
		{ channels: { fetch: async () => ({ messages: { fetch: async () => imageMessage } }) } } as never,
		{
			tokenFile: "token",
			token: "redacted",
			configPath: "config",
			channels: { "chan-1": { engagement: "mention-open" } },
		} as never,
		undefined,
		undefined,
		cursorPath,
		() => bot,
		client,
		async () => {},
		undefined,
		undefined,
		async () => {
			preparations++;
			throw new Error("a declined image must not be prepared");
		},
	);
	void crashedAdapter.processImage(imageMessage as never, engagement);
	await preflightReturned;
	// The gateway recorded the negative decision before returning; the adapter had not yet
	// committed its local declined marker, leaving only the preflight pending outbox row.
	expect(database.inbox.chatDeclinedReceipt("discord", imageId)).toBe(ORIGIN_KEY);
	expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
		expect.objectContaining({ messageId: imageId, preflight: "pending" }),
	]);
	expect(database.inbox.contextUnread(ORIGIN_KEY)).toEqual([]);
	client.request = originalRequest as typeof client.request;
	// A caller from another channel cannot overwrite the first channel's receipt with a
	// negative preflight for the same message id.
	const otherOrigin = { platform: "discord", kind: "channel", conversationId: "chan-2" } as const;
	const otherPreflight = await client.request("chat.preflight", {
		origin: otherOrigin,
		messageId: imageId,
		engagement: { mentioned: false, group: true, authorId: "human-2", authorName: "bob" },
	});
	expect(otherPreflight).toEqual({ engaged: false });
	expect(database.inbox.chatDeclinedReceipt("discord", imageId)).toBe(ORIGIN_KEY);
	await crashedAdapter.close();

	// A later engagement/policy change would now allow this image; restarting the adapter
	// replays its pending outbox row and re-runs preflight, but the durable negative receipt
	// must keep it context-only instead of preparing bytes or opening a turn.
	const allowingEngagement = { mentioned: true, group: true, authorId: "human-1", authorName: "alice" };
	const allowingPreflight = await client.request("chat.preflight", {
		origin: discordMessageOrigin(imageMessage as never),
		messageId: imageId,
		engagement: allowingEngagement,
	});
	expect(allowingPreflight).toEqual({ engaged: false });
	const replayMessage = { ...imageMessage, mentions: { has: () => true } };
	const replayEngagement = decideInbound(replayMessage as never, bot, undefined);
	if (!replayEngagement) throw new Error("expected replay engagement");
	adapter = new ReconnectingGateway(
		config.socketPath,
		{ channels: { fetch: async () => ({ messages: { fetch: async () => replayMessage } }) } } as never,
		{
			tokenFile: "token",
			token: "redacted",
			configPath: "config",
			channels: { "chan-1": { engagement: "mention-open" } },
		} as never,
		undefined,
		undefined,
		cursorPath,
		() => bot,
		client,
		async () => {},
		undefined,
		undefined,
		async () => {
			preparations++;
			throw new Error("a returned image replay must not be prepared");
		},
	);
	expect(await adapter.processImage(replayMessage as never, replayEngagement)).toBe("acked");
	expect(preparations).toBe(0);
	expect(database.inbox.messageImagesJson(imageId, ORIGIN_KEY)).toBeUndefined();
	expect(database.inbox.admissionMessage(imageId)).toBeUndefined();
	expect(database.inbox.contextUnread(ORIGIN_KEY).filter((row) => row.message_id === imageId)).toHaveLength(1);
	expect(turns).toEqual([]);
	expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
		expect.objectContaining({ messageId: imageId, declined: true, completed: true }),
	]);
}, 15_000);

test("a declined image whose context record fails is retried before later messages", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-declined-image-context-retry-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { "chan-1": { engagement: "mention-open" } },
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (originKey, epoch) => `session-${originKey}-${epoch}`,
		respond: async (_session, text) => {
			turns.push(text);
			return "acknowledged";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });

	const bot = { id: "bot-9" };
	const now = Date.now();
	const imageId = snowflakeFromTimestamp(now - 60_000);
	const followId = snowflakeFromTimestamp(now - 30_000);
	const imageMessage = {
		id: imageId,
		content: "look at this screenshot",
		author: { id: "human-1", username: "alice" },
		channel: { id: "chan-1", name: "general" },
		guild: { name: "guild" },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
		createdTimestamp: now - 60_000,
	};
	let dropContext = true;
	client = await GajaewayClient.connectSocket(config.socketPath, { adapterPlatform: "discord" });
	// Interpose a disconnect on the first context-only send, then let the retry reach
	// the real gateway sendChat.
	const request = client.request.bind(client);
	client.request = (async (verb: string, params?: unknown) => {
		if (
			dropContext &&
			verb === "chat.send" &&
			(params as { engagement?: { contextOnly?: boolean } })?.engagement?.contextOnly === true
		) {
			dropContext = false;
			throw new ProtocolError("verb_failed", "gateway temporarily unavailable");
		}
		return request(verb, params);
	}) as typeof client.request;
	adapter = new ReconnectingGateway(
		config.socketPath,
		{ channels: { fetch: async () => ({ messages: { fetch: async () => imageMessage } }) } } as never,
		{
			tokenFile: "token",
			token: "redacted",
			configPath: "config",
			channels: { "chan-1": { engagement: "mention-open" } },
		} as never,
		undefined,
		undefined,
		join(directory, "recovery-cursor.json"),
		() => bot,
		client,
		async () => {},
	);
	const engagement = decideInbound(imageMessage as never, bot, undefined);
	if (!engagement) throw new Error("expected adapter engagement");
	expect(await adapter.processImage(imageMessage as never, engagement)).toBe("unavailable");
	expect(database.inbox.contextUnread(ORIGIN_KEY)).toEqual([]);

	expect(await adapter.processImage(imageMessage as never, engagement)).toBe("acked");
	expect(database.inbox.contextUnread(ORIGIN_KEY).map((row) => row.message_id)).toEqual([imageId]);
	const sent = await adapter.requestInboundResult(
		followId,
		discordMessageOrigin(imageMessage as never),
		"what was on my screen?",
		{ mentioned: true, group: true, authorId: "human-1", authorName: "alice" },
		new Date(now - 30_000).toISOString(),
	);
	expect(sent.verdict).toBe("acked");
	for (let attempt = 0; attempt < 400 && turns.length === 0; attempt++) await Bun.sleep(10);
	expect(turns).toHaveLength(1);
	expect(turns[0]).toContain("look at this screenshot");
	expect(turns[0]).toContain(imageId);
});

test("a declined image replay cannot be promoted into a turn by a policy change", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-discord-declined-receipt-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { "chan-1": { engagement: "mention-open" } },
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (originKey, epoch) => `session-${originKey}-${epoch}`,
		respond: async (_session, text) => {
			turns.push(text);
			return "acknowledged";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	client = await GajaewayClient.connectSocket(config.socketPath, { adapterPlatform: "discord" });
	const { images } = await preparePromptImages([VALID_PROMPT_PNG]);
	const image = images[0];
	if (!image) throw new Error("test image preparation returned no prompt image");
	const origin = { platform: "discord", kind: "channel", conversationId: "chan-1" } as const;
	const messageId = snowflakeFromTimestamp(Date.now() - 60_000);
	const declined = await client.request("chat.send", {
		origin,
		messageId,
		text: "unengaged image",
		engagement: { mentioned: false, group: true, authorId: "human-1", authorName: "alice" },
		images: [image],
	});
	expect(declined).toEqual({ turnId: null, engaged: false });
	expect(database.inbox.messageImagesJson(messageId, ORIGIN_KEY)).toBeUndefined();
	// The replay now carries a mention that would engage under the current policy, but the
	// durable per-message decline receipt must keep it context-only.
	const promoted = await client.request("chat.send", {
		origin,
		messageId,
		text: "unengaged image",
		engagement: { mentioned: true, group: true, authorId: "human-1", authorName: "alice" },
		images: [image],
	});
	expect(promoted).toEqual({ turnId: null, engaged: false });
	expect(turns).toEqual([]);
	expect(database.inbox.messageImagesJson(messageId, ORIGIN_KEY)).toBeUndefined();
	expect(database.inbox.contextUnread(ORIGIN_KEY).filter((row) => row.message_id === messageId)).toHaveLength(1);
});

test("a context-only ingestion cannot later be promoted into a turn", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-context-only-receipt-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { "chan-1": { engagement: "mention-open" } },
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (originKey, epoch) => `session-${originKey}-${epoch}`,
		respond: async (_session, text) => {
			turns.push(text);
			return "acknowledged";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	client = await GajaewayClient.connectSocket(config.socketPath, { adapterPlatform: "discord" });
	const origin = { platform: "discord", kind: "channel", conversationId: "chan-1" } as const;
	const messageId = snowflakeFromTimestamp(Date.now() - 60_000);
	const contexts = await client.request("chat.send", {
		origin,
		messageId,
		text: "older context",
		engagement: { mentioned: false, group: true, authorId: "human-1", authorName: "alice", contextOnly: true },
	});
	expect(contexts).toEqual({ turnId: null, engaged: false });
	const promoted = await client.request("chat.send", {
		origin,
		messageId,
		text: "older context",
		engagement: { mentioned: true, group: true, authorId: "human-1", authorName: "alice" },
	});
	expect(promoted).toEqual({ turnId: null, engaged: false });
	expect(turns).toEqual([]);
	expect(database.inbox.contextUnread(ORIGIN_KEY).filter((row) => row.message_id === messageId)).toHaveLength(1);
});

test("accepted inbound evidence excludes context-only and declined ids", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-accepted-inbound-evidence-"));
	const database = await Store.open(join(directory, "gateway.db"));
	const originRefJson = JSON.stringify({ platform: "discord", kind: "channel", conversationId: "chan-1" });
	try {
		database.transaction((tx) => {
			database.inbox.enqueue(tx, {
				messageId: "accepted-record",
				originKey: ORIGIN_KEY,
				originRefJson,
				body: "accepted",
			});
			database.inbox.contextRecord(tx, {
				messageId: "context-only-record",
				originKey: ORIGIN_KEY,
				body: "context only",
			});
			database.inbox.enqueue(tx, {
				messageId: "conflict-record",
				originKey: ORIGIN_KEY,
				originRefJson,
				body: "accepted then context-only conflict",
			});
			database.inbox.enqueue(tx, {
				messageId: "lane-report-record",
				originKey: ORIGIN_KEY,
				originRefJson,
				body: "lane report",
				source: "lane_report",
			});
		});
		database.core.metaSet("discord-swept:swept-record", ORIGIN_KEY);
		database.inbox.recordChatDeclinedReceipt("discord", "declined-record", ORIGIN_KEY);
		database.inbox.recordChatDeclinedReceipt("discord", "conflict-record", ORIGIN_KEY);
		database.inbox.recordChatDeclinedReceipt("discord", "swept-record", ORIGIN_KEY);
		expect(database.inbox.chatDeclinedReceipt("discord", "conflict-record")).toBeUndefined();
		expect(database.inbox.chatDeclinedReceipt("discord", "swept-record")).toBeUndefined();
		const candidates = [
			"context-only-record",
			"accepted-record",
			"conflict-record",
			"declined-record",
			"lane-report-record",
			"swept-record",
			"missing-record",
		];
		expect(database.inbox.inboundEvidence("discord", candidates)).toEqual({
			acceptedMessageIds: ["accepted-record", "conflict-record", "swept-record"],
			declinedMessageIds: ["declined-record"],
			legacyContextMessageIds: [],
		});
	} finally {
		database.close();
	}
});

test("legacy context-only evidence respects accepted and declined precedence and the floor", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-legacy-context-evidence-"));
	const database = await Store.open(join(directory, "gateway.db"));
	const originRefJson = JSON.stringify({ platform: "discord", kind: "channel", conversationId: "chan-1" });
	try {
		database.transaction((tx) => {
			database.inbox.enqueue(tx, {
				messageId: "accepted-overlap",
				originKey: ORIGIN_KEY,
				originRefJson,
				body: "accepted then context",
			});
			database.inbox.contextRecord(tx, {
				messageId: "accepted-overlap",
				originKey: ORIGIN_KEY,
				body: "accepted then context",
			});
			database.inbox.contextRecord(tx, {
				messageId: "context-only-legacy",
				originKey: ORIGIN_KEY,
				body: "base context only",
			});
			database.inbox.contextRecord(tx, {
				messageId: "declined-legacy",
				originKey: ORIGIN_KEY,
				body: "declined with receipt and context",
			});
		});
		database.inbox.markLegacyContextFloor();
		database.transaction((tx) => {
			database.inbox.contextRecord(tx, {
				messageId: "context-after-floor",
				originKey: ORIGIN_KEY,
				body: "current receipt era context",
			});
		});
		database.inbox.recordChatDeclinedReceipt("discord", "declined-legacy", ORIGIN_KEY);
		expect(
			database.inbox.inboundEvidence("discord", [
				"accepted-overlap",
				"context-only-legacy",
				"declined-legacy",
				"context-after-floor",
				"missing-record",
			]),
		).toEqual({
			acceptedMessageIds: ["accepted-overlap"],
			declinedMessageIds: ["declined-legacy"],
			legacyContextMessageIds: ["context-only-legacy"],
		});
	} finally {
		database.close();
	}
});

test("base-era accepted image identity outranks a post-upgrade decline policy", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-accepted-image-decline-policy-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { "chan-1": { engagement: "mention-open" } },
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (originKey, epoch) => `session-${originKey}-${epoch}`,
		respond: async (_session, text) => {
			turns.push(text);
			return "acknowledged";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	client = await GajaewayClient.connectSocket(config.socketPath, { adapterPlatform: "discord" });
	const origin = { platform: "discord", kind: "channel", conversationId: "chan-1" } as const;
	const messageId = snowflakeFromTimestamp(Date.now() - 60_000);
	// Base gateway persisted the accepted inbound row before responding; the crash
	// happened before the adapter received its acknowledgement.
	database.transaction((tx) => {
		database.inbox.enqueue(tx, {
			messageId,
			originKey: ORIGIN_KEY,
			originRefJson: JSON.stringify(origin),
			body: "look at this screenshot",
			imagesJson: JSON.stringify([{ data: "base-era-image", mimeType: "image/jpeg" }]),
		});
	});
	const engagement = { mentioned: false, group: true, authorId: "human-1", authorName: "alice" };
	const preflight = await client.request("chat.preflight", { origin, messageId, engagement });
	expect(preflight).toEqual({ engaged: true, duplicate: true });
	// Context-only ingestion must not write a declined receipt over accepted identity.
	const contextOnly = await client.request("chat.send", {
		origin,
		messageId,
		text: "look at this screenshot",
		engagement: { ...engagement, contextOnly: true },
	});
	expect(contextOnly).toEqual({ turnId: null, engaged: false, duplicate: true });
	expect(database.inbox.chatDeclinedReceipt("discord", messageId)).toBeUndefined();
	// A normal retry under the decline policy acknowledges the accepted duplicate,
	// not a fresh decline.
	const replay = await client.request("chat.send", {
		origin,
		messageId,
		text: "look at this screenshot",
		engagement,
	});
	expect(replay).toEqual({ turnId: null, engaged: true });
	expect(database.inbox.chatDeclinedReceipt("discord", messageId)).toBeUndefined();
	expect(database.inbox.messageExists(messageId)).toBe(true);
	expect(turns).toEqual([]);
	// Even a stale stored decline receipt (from a pre-fix context-only write) cannot
	// supersede the accepted inbound row.
	database.core.metaSet(
		`chat-declined:discord:${messageId}`,
		JSON.stringify({ originKey: ORIGIN_KEY, recordedAt: Date.now() }),
	);
	const conflictingPreflight = await client.request("chat.preflight", { origin, messageId, engagement });
	expect(conflictingPreflight).toEqual({ engaged: true, duplicate: true });
	const conflictingContext = await client.request("chat.send", {
		origin,
		messageId,
		text: "look at this screenshot",
		engagement: { ...engagement, contextOnly: true },
	});
	expect(conflictingContext).toEqual({ turnId: null, engaged: false, duplicate: true });
	expect(database.inbox.inboundEvidence("discord", [messageId])).toEqual({
		acceptedMessageIds: [messageId],
		declinedMessageIds: [],
		legacyContextMessageIds: [],
	});
});

test("base-era context-only image with a lost ACK is fenced on upgrade instead of promoted", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-legacy-image-lost-ack-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		// The policy now admits an unaddressed image in this channel; only the durable
		// legacy-context fence keeps the old declined image from being promoted.
		channels: { "chan-1": { engagement: "open" } },
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (originKey, epoch) => `session-${originKey}-${epoch}`,
		respond: async (_session, text) => {
			turns.push(text);
			return "acknowledged";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	const now = Date.now();
	const imageId = snowflakeFromTimestamp(now - 60_000);
	// Base gateway wrote only conversation_context for a declined image and the
	// adapter never received its acknowledgement, so no receipt or ACK survived.
	database.transaction((tx) => {
		database.inbox.contextRecord(tx, {
			messageId: imageId,
			originKey: ORIGIN_KEY,
			authorId: "human-1",
			authorName: "alice",
			body: "look at this screenshot",
		});
	});
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	client = await GajaewayClient.connectSocket(config.socketPath, { adapterPlatform: "discord" });
	const bot = { id: "bot-9" };
	const imageMessage = {
		id: imageId,
		content: "look at this screenshot",
		author: { id: "human-1", username: "alice" },
		channel: { id: "chan-1", name: "general" },
		guild: { name: "guild" },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
		createdTimestamp: now - 60_000,
	};
	let preparations = 0;
	adapter = new ReconnectingGateway(
		config.socketPath,
		{ channels: { fetch: async () => ({ messages: { fetch: async () => imageMessage } }) } } as never,
		{
			tokenFile: "token",
			token: "redacted",
			configPath: "config",
			channels: { "chan-1": { engagement: "open" } },
		} as never,
		undefined,
		undefined,
		join(directory, "recovery-cursor.json"),
		() => bot,
		client,
		async () => {},
		undefined,
		undefined,
		async () => {
			preparations++;
			throw new Error("a fenced legacy image must not be prepared");
		},
	);
	const engagement = decideInbound(imageMessage as never, bot, undefined);
	if (!engagement) throw new Error("expected adapter engagement");
	expect(await adapter.processImage(imageMessage as never, engagement)).toBe("acked");
	expect(preparations).toBe(0);
	expect(turns).toEqual([]);
	expect(database.inbox.chatDeclinedReceipt("discord", imageId)).toBe(ORIGIN_KEY);
	expect(database.inbox.admissionMessage(imageId)).toBeUndefined();
	expect(database.inbox.contextUnread(ORIGIN_KEY).filter((row) => row.message_id === imageId)).toHaveLength(1);
});

test("chat.preflight and chat.send fence legacy image replays but not text without a receipt", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-legacy-image-fence-"));
	const config: GatewayConfig = {
		schemaVersion: 1,
		home: directory,
		gjc: { agentDir: join(directory, "agent") },
		configPath: join(directory, "config.json"),
		socketPath: join(directory, "gateway.sock"),
		dbPath: join(directory, "gateway.db"),
		logVerbosity: "info",
		channels: { "chan-1": { engagement: "open" } },
		dmPolicy: "open",
	};
	const database = await Store.open(config.dbPath);
	const turns: string[] = [];
	const sessionPort = sessionPortFromScript({
		bind: async (originKey, epoch) => `session-${originKey}-${epoch}`,
		respond: async (_session, text) => {
			turns.push(text);
			return "acknowledged";
		},
	});
	attachTestBrokerOwnership(database, sessionPort, join(directory, "agent"));
	const messageId = snowflakeFromTimestamp(Date.now() - 60_000);
	database.transaction((tx) => {
		database.inbox.contextRecord(tx, {
			messageId,
			originKey: ORIGIN_KEY,
			authorId: "human-1",
			authorName: "alice",
			body: "look at this screenshot",
		});
	});
	const textMessageId = snowflakeFromTimestamp(Date.now() - 50_000);
	database.transaction((tx) => {
		database.inbox.contextRecord(tx, {
			messageId: textMessageId,
			originKey: ORIGIN_KEY,
			authorId: "human-1",
			authorName: "alice",
			body: "legacy text context",
		});
	});
	server = await startUnixServer({ config, database, sessionPort, onStop: () => database.close() });
	client = await GajaewayClient.connectSocket(config.socketPath, { adapterPlatform: "discord" });
	const origin = { platform: "discord", kind: "channel", conversationId: "chan-1" } as const;
	const { images } = await preparePromptImages([VALID_PROMPT_PNG]);
	const image = images[0];
	if (!image) throw new Error("test image preparation returned no prompt image");
	const engagement = { mentioned: true, group: true, authorId: "human-1", authorName: "alice" };
	const preflight = await client.request("chat.preflight", { origin, messageId, engagement });
	expect(preflight).toEqual({ engaged: false });
	const replay = await client.request("chat.send", {
		origin,
		messageId,
		text: "look at this screenshot",
		engagement,
		images: [image],
	});
	expect(replay).toEqual({ turnId: null, engaged: false });
	expect(database.inbox.chatDeclinedReceipt("discord", messageId)).toBe(ORIGIN_KEY);
	expect(database.inbox.admissionMessage(messageId)).toBeUndefined();
	expect(turns).toEqual([]);
	const secondReplay = await client.request("chat.send", {
		origin,
		messageId,
		text: "look at this screenshot",
		engagement,
		images: [image],
	});
	expect(secondReplay).toEqual({ turnId: null, engaged: false });
	expect(turns).toEqual([]);
	const textReplay = await client.request("chat.send", {
		origin,
		messageId: textMessageId,
		text: "legacy text context",
		engagement,
	});
	// A text row may be a request interrupted before admission, so it stays retryable.
	expect(textReplay).toMatchObject({ engaged: true, turnId: expect.any(String) });
	expect(database.inbox.chatDeclinedReceipt("discord", textMessageId)).toBeUndefined();
	expect(database.inbox.admissionMessage(textMessageId)).toBeDefined();
});

test("chat decline receipts are retained only within the history window", async () => {
	directory = await mkdtemp(join(tmpdir(), "gajaeway-declined-receipt-retention-"));
	const database = await Store.open(join(directory, "gateway.db"));
	try {
		database.inbox.recordChatDeclinedReceipt("discord", "old-message", "discord/channel/chan-1", 1_000);
		expect(database.inbox.chatDeclinedReceipt("discord", "old-message", 1_001)).toBe("discord/channel/chan-1");
		database.sweep(new Date(), 500);
		expect(database.inbox.chatDeclinedReceipt("discord", "old-message", 1_001)).toBeUndefined();
		const recent = Date.now();
		database.inbox.recordChatDeclinedReceipt("discord", "recent-message", "discord/channel/chan-1", recent);
		database.sweep(new Date(recent + 29 * 24 * 60 * 60 * 1000), 500);
		expect(database.inbox.chatDeclinedReceipt("discord", "recent-message")).toBe("discord/channel/chan-1");
	} finally {
		database.close();
	}
});
