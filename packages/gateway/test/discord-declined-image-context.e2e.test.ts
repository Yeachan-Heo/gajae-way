import { afterEach, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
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
		{ channels: { fetch: async () => undefined } } as never,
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
		{ channels: { fetch: async () => undefined } } as never,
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
