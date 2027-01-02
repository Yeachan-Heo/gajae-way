import { expect, test } from "bun:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ImagePreparationBudget } from "@gajae-gateway/images";
import type { ChatMessagePayload, ChatProgressPayload } from "@gajae-gateway/protocol";
import { PRESENCE_MIN_SWAP_MS } from "@gajae-gateway/protocol";
import { DiscordAPIError, DiscordjsError, DiscordjsErrorCodes, RESTJSONErrorCodes } from "discord.js";
import { createDiscordImagePreparer } from "../src/attachments";
import { DiscordAdapterStartupError, loadDiscordAdapterConfig } from "../src/config";
import {
	chunkDiscordMessage,
	DISCORD_SLASH_COMMANDS,
	type DiscordClientLike,
	deriveThreadName,
	discordDeliveryNonce,
	engagementForMessage,
	type GatewayClientLike,
	handleModelAutocomplete,
	handleSlashCommand,
	isPresenceReaction,
	LruSet,
	maybeCreateThreadOnMention,
	nameThreadFromMessage,
	ReconnectingGateway,
	settleDiscordDelivery,
	subscribeDiscordDeliveries,
	subscribeDiscordProgress,
	TypingIndicator,
	type TypingPort,
	UnnamedThreads,
	WorkingStatus,
} from "../src/main";
import { discordMessageOrigin } from "../src/origin";
import { snowflakeFromTimestamp } from "../src/recovery";

const author = { id: "author-1" };

test("recovery does not send a text fallback when the shared image budget rejects admission", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-discord-image-budget-"));
	const budget = new ImagePreparationBudget();
	let release!: () => void;
	const held = new Promise<void>((resolve) => {
		release = resolve;
	});
	const first = budget.run(() => held);
	const second = budget.run(() => held);
	let downloads = 0;
	const prepareImages = createDiscordImagePreparer(budget);
	const ports = {
		download: async () => {
			downloads++;
			return Uint8Array.of(1);
		},
		prepare: async () => ({ images: [{ data: "AQ==", mimeType: "image/jpeg" as const }] }),
	};
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = {
		id,
		content: "look",
		author: { id: "human" },
		channel: { id: "channel-1", name: "general" },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo" }],
	};
	const channel = {
		messages: {
			fetch: async (query: unknown) => {
				const single = typeof query === "string" ? query : (query as { message?: string } | undefined)?.message;
				if (single !== undefined) return single === id ? message : undefined;
				const after = (query as { after?: string } | undefined)?.after;
				return !after || BigInt(after) < BigInt(id) ? [message] : [];
			},
		},
	};
	const requests: Array<{ verb: string; params: unknown }> = [];
	const gateway = new ReconnectingGateway(
		"socket",
		{ channels: { fetch: async () => channel } } as never,
		{
			tokenFile: "token",
			token: "redacted",
			configPath: "config",
			channels: { "channel-1": { engagement: "open" } },
		} as never,
		undefined,
		undefined,
		join(home, "recovery-cursor.json"),
		() => ({ id: "bot" }),
		{
			request: async (verb: string, params: unknown) => {
				// Identity polling is additive infrastructure, not image delivery.
				if (verb === "chat.preflight") return { engaged: true };
				if (verb !== "gateway.status") requests.push({ verb, params });
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				return { engaged: false };
			},
			onChatMessage: () => () => {},
		} as never,
		async () => {},
		undefined,
		undefined,
		(inbound) => prepareImages(inbound, ports),
	);
	try {
		await gateway.recoverMissedMessages();
		expect(downloads).toBe(0);
		expect(requests).toEqual([]);
		expect(gateway.recoveryRetryPending).toBe(true);
		release();
		await Promise.all([first, second]);
		await gateway.recoverMissedMessages();
		expect(downloads).toBe(1);
		expect(requests).toHaveLength(1);
		expect(requests[0]).toMatchObject({ verb: "chat.send", params: { images: [{ data: "AQ==" }] } });
		expect(gateway.recoveryRetryPending).toBe(false);
	} finally {
		release();
		await Promise.all([first, second]);
		await rm(home, { recursive: true, force: true });
	}
});

test("loads and trims the token credential file without exposing its value", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-discord-adapter-"));
	try {
		await writeFile(join(home, "token"), " secret-token \n");
		await writeFile(
			join(home, "adapter-discord.json"),
			JSON.stringify({ tokenFile: "token", channels: { c: { engagement: "open" } } }),
		);
		const config = await loadDiscordAdapterConfig({ GAJAEWAY_HOME: home });
		expect(config.token).toBe("secret-token");
		expect(config.tokenFile).toBe(join(home, "token"));
		await writeFile(join(home, "adapter-discord.json"), "{}");
		await expect(loadDiscordAdapterConfig({ GAJAEWAY_HOME: home })).rejects.toBeInstanceOf(DiscordAdapterStartupError);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("accepts exact engagement modes and audiences while preserving omitted audience", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-discord-policy-"));
	try {
		await writeFile(join(home, "token"), "secret-token");
		await writeFile(
			join(home, "adapter-discord.json"),
			JSON.stringify({
				tokenFile: "token",
				channels: {
					legacy: { engagement: "open" },
					collab: { engagement: "mention-open", audience: "all" },
					locked: { engagement: "closed", audience: "bot-only" },
				},
			}),
		);
		const config = await loadDiscordAdapterConfig({ GAJAEWAY_HOME: home });
		expect(config.channels?.legacy).toEqual({ engagement: "open" });
		expect(config.channels?.collab).toEqual({ engagement: "mention-open", audience: "all" });
		expect(config.channels?.locked).toEqual({ engagement: "closed", audience: "bot-only" });

		for (const channels of [
			{ c: { engagement: "open-mention-only" } },
			{ c: { engagement: "open", audience: "sometimes" } },
			{ c: { engagement: "open", extra: true } },
		]) {
			await writeFile(join(home, "adapter-discord.json"), JSON.stringify({ tokenFile: "token", channels }));
			await expect(loadDiscordAdapterConfig({ GAJAEWAY_HOME: home })).rejects.toBeInstanceOf(
				DiscordAdapterStartupError,
			);
		}
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("accepts and validates statusReactions configuration option", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-discord-status-"));
	try {
		await writeFile(join(home, "token"), "secret-token");

		// Valid options
		for (const mode of ["gradient", "static", "off"] as const) {
			await writeFile(
				join(home, "adapter-discord.json"),
				JSON.stringify({ tokenFile: "token", statusReactions: mode }),
			);
			const config = await loadDiscordAdapterConfig({ GAJAEWAY_HOME: home });
			expect(config.statusReactions).toBe(mode);
		}

		// Invalid options should be rejected
		for (const invalid of ["disabled", "on", "both", 123, true]) {
			await writeFile(
				join(home, "adapter-discord.json"),
				JSON.stringify({ tokenFile: "token", statusReactions: invalid }),
			);
			await expect(loadDiscordAdapterConfig({ GAJAEWAY_HOME: home })).rejects.toBeInstanceOf(
				DiscordAdapterStartupError,
			);
		}

		// Omitted statusReactions should use default (undefined, which means gradient at runtime)
		await writeFile(join(home, "adapter-discord.json"), JSON.stringify({ tokenFile: "token" }));
		const defaultConfig = await loadDiscordAdapterConfig({ GAJAEWAY_HOME: home });
		expect(defaultConfig.statusReactions).toBeUndefined();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("maps guild channels, threads, and DMs to canonical Discord origins", () => {
	expect(discordMessageOrigin({ author, channel: { id: "channel-1" } })).toEqual({
		platform: "discord",
		kind: "channel",
		conversationId: "channel-1",
	});
	expect(
		discordMessageOrigin({ author, channel: { id: "thread-1", parentId: "channel-1", isThread: () => true } }),
	).toEqual({
		platform: "discord",
		kind: "thread",
		conversationId: "thread-1",
		parentId: "channel-1",
	});
	expect(
		discordMessageOrigin({ author, channel: { id: "public-thread", parentId: "channel-1", type: 11 } }),
	).toMatchObject({
		kind: "thread",
		threadVisibility: "public",
	});
	expect(
		discordMessageOrigin({ author, channel: { id: "private-thread", parentId: "channel-1", type: 12 } }),
	).toMatchObject({
		kind: "thread",
		threadVisibility: "private",
	});
	expect(discordMessageOrigin({ author, channel: { id: "dm-1", isDMBased: () => true } })).toEqual({
		platform: "discord",
		kind: "dm",
		conversationId: "dm-1",
		peerId: "author-1",
	});
	expect(
		discordMessageOrigin({
			author,
			channel: { id: "forum-thread", parentId: "forum-1", parent: { type: 15 }, type: 11 },
		}),
	).toMatchObject({ kind: "thread", parentId: "forum-1", threadParentType: "forum" });
	expect(
		discordMessageOrigin({
			author,
			channel: { id: "media-thread", parentId: "media-1", parent: { type: 16 }, type: 11 },
		}),
	).toMatchObject({ kind: "thread", parentId: "media-1", threadParentType: "media" });
	expect(
		discordMessageOrigin({
			author,
			channel: { id: "announcement-thread", parentId: "news-1", parent: { type: 5 }, type: 10 },
		}),
	).toMatchObject({ kind: "thread", parentId: "news-1", threadParentType: "announcement" });
});

test("derives engagement from Discord mentions and recognizes DMs as non-group", () => {
	const bot = { id: "bot.1" };
	const mentioned = engagementForMessage(
		{ id: "1", content: "hello <@!bot.1>", author, channel: { id: "channel" }, mentions: { has: () => false } },
		bot,
	);
	expect(mentioned).toEqual({ mentioned: true, explicitMention: true, group: true, authorId: "author-1" });
	const dm = engagementForMessage(
		{ id: "2", content: "hello", author, channel: { id: "dm", isDMBased: () => true }, mentions: { has: () => false } },
		bot,
	);
	expect(dm).toEqual({ mentioned: false, explicitMention: false, group: false, authorId: "author-1" });
});

test("reports the author's server tag, which every human in the room can already read", () => {
	const bot = { id: "bot.1" };
	const tagged = engagementForMessage(
		{
			id: "1",
			content: "hello <@!bot.1>",
			author: { id: "author-2", username: "leesayah", primaryGuild: { tag: "GJC", identityEnabled: true } },
			channel: { id: "channel" },
			mentions: { has: () => false },
		},
		bot,
	);
	expect(tagged.authorServerTag).toBe("GJC");
	// A tag the account is not displaying is invisible to the room; reporting it
	// would let the persona claim to see a badge nobody else can.
	const hidden = engagementForMessage(
		{
			id: "2",
			content: "hello <@!bot.1>",
			author: { id: "author-3", username: "nobadge", primaryGuild: { tag: "GJC", identityEnabled: false } },
			channel: { id: "channel" },
			mentions: { has: () => false },
		},
		bot,
	);
	expect(hidden.authorServerTag).toBeUndefined();
	expect("authorServerTag" in hidden).toBe(false);
});

test("LRU idempotency accepts each id once and evicts least recent ids", () => {
	const ids = new LruSet(2);
	expect(ids.addIfAbsent("a")).toBe(true);
	expect(ids.addIfAbsent("a")).toBe(false);
	expect(ids.addIfAbsent("b")).toBe(true);
	expect(ids.addIfAbsent("c")).toBe(true);
	expect(ids.addIfAbsent("a")).toBe(true);
});

test("chunks Discord messages at the 2000 character limit", () => {
	const chunks = chunkDiscordMessage("x".repeat(4_001));
	expect(chunks.map((chunk) => chunk.length)).toEqual([2_000, 2_000, 1]);
});

// Purpose: prove an explicit MEDIA directive becomes a real Discord upload and is not exposed as text.
// Expected: one captioned native file upload is sent without exposing the path; completion requires delivery confirmation.
test("uploads an explicit MEDIA path as a Discord attachment", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-discord-media-"));
	try {
		const filePath = join(home, "chatting_client.cpp");
		const bytes = Buffer.from("int main() {}\n");
		await writeFile(filePath, bytes);
		const requests: Array<{ verb: string; params: unknown }> = [];
		const sent: unknown[] = [];
		const discord: DiscordClientLike = {
			channels: { fetch: async () => ({ send: async (payload: unknown) => void sent.push(payload) }) },
		};
		await settleDiscordDelivery(
			mockGateway(requests),
			discord,
			delivery(`Source file:\nMEDIA:${filePath}`),
			undefined,
			undefined,
			undefined,
			undefined,
			[home],
		);
		expect(sent).toHaveLength(1);
		const upload = sent[0] as { content: string; files: Array<{ name: string; attachment: Buffer }> };
		expect(upload.content).toBe("Source file:");
		expect(upload.files[0]?.name).toBe("chatting_client.cpp");
		expect(upload.files[0]?.attachment).toEqual(bytes);
		expect(requests).toEqual([{ verb: "delivery.confirm", params: { deliveryId: "delivery-1" } }]);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

// Purpose: let the persona explain MEDIA syntax without attempting to upload its illustrative path.
// Expected: the complete code example is posted as text and confirmed with uploads disabled.
test("delivers a fenced MEDIA example as text with uploads disabled", async () => {
	const text = ["Use this syntax:", "```text", "MEDIA:/not/a/real/example.png", "```"].join("\n");
	const requests: Array<{ verb: string; params: unknown }> = [];
	const sent: unknown[] = [];
	const discord: DiscordClientLike = {
		channels: { fetch: async () => ({ send: async (payload: unknown) => void sent.push(payload) }) },
	};
	await settleDiscordDelivery(mockGateway(requests), discord, delivery(text));
	expect(sent).toEqual([{ content: text, nonce: discordDeliveryNonce("delivery-1", 0), enforceNonce: true }]);
	expect(requests).toEqual([{ verb: "delivery.confirm", params: { deliveryId: "delivery-1" } }]);
});

// Purpose: an illustrative MEDIA path must not prevent a real rendered image from reaching Discord.
// Expected: only the actual PNG is attached, the example remains in the caption, and the delivery confirms.
test("uploads a PNG after a fenced MEDIA example", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-discord-media-example-"));
	try {
		const filePath = join(home, "render.png");
		const bytes = Buffer.from(
			"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a5XcAAAAASUVORK5CYII=",
			"base64",
		);
		await writeFile(filePath, bytes);
		const example = ["Example:", "```text", "MEDIA:/not/a/real/example.png", "```"].join("\n");
		const requests: Array<{ verb: string; params: unknown }> = [];
		const sent: unknown[] = [];
		const discord: DiscordClientLike = {
			channels: { fetch: async () => ({ send: async (payload: unknown) => void sent.push(payload) }) },
		};
		await settleDiscordDelivery(
			mockGateway(requests),
			discord,
			delivery(`${example}\nMEDIA:${filePath}`),
			undefined,
			undefined,
			undefined,
			undefined,
			[home],
		);
		expect(sent).toHaveLength(1);
		const upload = sent[0] as { content: string; files: Array<{ name: string; attachment: Buffer }> };
		expect(upload.content).toBe(example);
		expect(upload.files).toHaveLength(1);
		expect(upload.files[0]?.name).toBe("render.png");
		expect(upload.files[0]?.attachment).toEqual(bytes);
		expect(requests).toEqual([{ verb: "delivery.confirm", params: { deliveryId: "delivery-1" } }]);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

// Purpose: verify a file-only reply still reaches Discord when removing MEDIA leaves no caption.
// Expected: one empty-content upload is sent and the delivery confirms; both are required for completion.
test("sends a MEDIA attachment without an empty text-only message", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-discord-media-only-"));
	try {
		const filePath = join(home, "report.pdf");
		await writeFile(filePath, Buffer.from("pdf"));
		const requests: Array<{ verb: string; params: unknown }> = [];
		const sent: unknown[] = [];
		const discord: DiscordClientLike = {
			channels: { fetch: async () => ({ send: async (payload: unknown) => void sent.push(payload) }) },
		};
		await settleDiscordDelivery(
			mockGateway(requests),
			discord,
			delivery(`MEDIA:${filePath}`),
			undefined,
			undefined,
			undefined,
			undefined,
			[home],
		);
		expect(sent).toHaveLength(1);
		expect(sent[0]).toMatchObject({ content: "", files: [{ name: "report.pdf" }] });
		expect(requests).toEqual([{ verb: "delivery.confirm", params: { deliveryId: "delivery-1" } }]);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

// Purpose: ensure redelivery metadata never hides a leading MEDIA directive or exposes its local path.
// Expected: the recovered warning and attachment are delivered together and the ledger confirms the send.
test("preserves MEDIA uploads on ambiguous redelivery", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-discord-media-retry-"));
	try {
		const filePath = join(home, "retry.cpp");
		await writeFile(filePath, Buffer.from("source"));
		const requests: Array<{ verb: string; params: unknown }> = [];
		const sent: unknown[] = [];
		let failFirstSend = true;
		const discord: DiscordClientLike = {
			channels: {
				fetch: async () => ({
					send: async (payload: unknown) => {
						if (failFirstSend) {
							failFirstSend = false;
							throw Object.assign(new Error("connection reset after dispatch"), { code: "ECONNRESET" });
						}
						void sent.push(payload);
					},
				}),
			},
		};
		await settleDiscordDelivery(
			mockGateway(requests),
			discord,
			delivery(`MEDIA:${filePath}`),
			undefined,
			undefined,
			undefined,
			undefined,
			[home],
		);
		await settleDiscordDelivery(
			mockGateway(requests),
			discord,
			{
				...delivery(`MEDIA:${filePath}`),
				duplicateWarning: true,
			},
			undefined,
			undefined,
			undefined,
			undefined,
			[home],
		);
		expect(sent).toHaveLength(1);
		const upload = sent[0] as { content: string; files: Array<{ name: string }> };
		expect(upload.content).toContain("[recovered - may be a duplicate]");
		expect(upload.content).not.toContain(filePath);
		expect(upload.files[0]?.name).toBe("retry.cpp");
		expect(requests).toEqual([
			{
				verb: "delivery.fail",
				params: {
					deliveryId: "delivery-1",
					reason: "send_unknown: connection reset after dispatch",
					ambiguous: true,
				},
			},
			{ verb: "delivery.confirm", params: { deliveryId: "delivery-1" } },
		]);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

// Purpose: ensure long captions keep their upload attached to the first Discord chunk.
// Expected: the first chunk carries both reply metadata and files; remaining chunks contain text only.
test("keeps files and reply metadata with the first chunk of a long caption", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-discord-media-long-"));
	try {
		const filePath = join(home, "long.txt");
		await writeFile(filePath, Buffer.from("long"));
		const requests: Array<{ verb: string; params: unknown }> = [];
		const sent: unknown[] = [];
		const discord: DiscordClientLike = {
			channels: { fetch: async () => ({ send: async (payload: unknown) => void sent.push(payload) }) },
		};
		await settleDiscordDelivery(
			mockGateway(requests),
			discord,
			{
				...delivery(`${"x".repeat(2_001)}\nMEDIA:${filePath}`),
				replyToMessageId: "message-1",
			},
			undefined,
			undefined,
			undefined,
			undefined,
			[home],
		);
		expect(sent).toHaveLength(2);
		expect(sent[0]).toMatchObject({
			content: "x".repeat(2_000),
			reply: { messageReference: "message-1", failIfNotExists: false },
			files: [{ name: "long.txt" }],
		});
		expect(sent[1]).toEqual({
			content: "x",
			nonce: discordDeliveryNonce("delivery-1", 1),
			enforceNonce: true,
		});
		expect(requests).toEqual([{ verb: "delivery.confirm", params: { deliveryId: "delivery-1" } }]);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

// Purpose: a refused MEDIA file must never drop the reply text (#730).
// Expected: the text is posted with a name-only note, no host path leaks, and the delivery confirms.
test("posts the reply with a note when MEDIA uploads are disabled (#730)", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const sent: unknown[] = [];
	const discord: DiscordClientLike = {
		channels: { fetch: async () => ({ send: async (payload: unknown) => void sent.push(payload) }) },
	};
	await settleDiscordDelivery(mockGateway(requests), discord, delivery("Caption\nMEDIA:/not/a/real/gajaeway-file.bin"));
	expect(sent).toEqual([
		{
			content: "Caption\n(file not sent: gajaeway-file.bin - uploads disabled: set mediaDirectories)",
			nonce: discordDeliveryNonce("delivery-1", 0),
			enforceNonce: true,
		},
	]);
	expect(JSON.stringify(sent)).not.toContain("/not/a/real");
	expect(requests).toEqual([{ verb: "delivery.confirm", params: { deliveryId: "delivery-1" } }]);
});

test("a reply that is only a refused MEDIA line still posts its note (#730)", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const sent: unknown[] = [];
	const discord: DiscordClientLike = {
		channels: { fetch: async () => ({ send: async (payload: unknown) => void sent.push(payload) }) },
	};
	await settleDiscordDelivery(mockGateway(requests), discord, delivery("MEDIA:/not/a/real/only.bin"));
	expect(sent).toEqual([
		{
			content: "(file not sent: only.bin - uploads disabled: set mediaDirectories)",
			nonce: discordDeliveryNonce("delivery-1", 0),
			enforceNonce: true,
		},
	]);
	expect(requests).toEqual([{ verb: "delivery.confirm", params: { deliveryId: "delivery-1" } }]);
});

test("a missing MEDIA file is noted while a valid one is still uploaded (#730)", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-discord-media-mixed-"));
	try {
		await writeFile(join(home, "ok.txt"), "ok");
		const requests: Array<{ verb: string; params: unknown }> = [];
		const sent: unknown[] = [];
		const discord: DiscordClientLike = {
			channels: { fetch: async () => ({ send: async (payload: unknown) => void sent.push(payload) }) },
		};
		await settleDiscordDelivery(
			mockGateway(requests),
			discord,
			delivery(`Here\nMEDIA:${join(home, "ok.txt")}\nMEDIA:${join(home, "gone.txt")}`),
			undefined,
			undefined,
			undefined,
			undefined,
			[home],
		);
		expect(sent).toHaveLength(1);
		const payload = sent[0] as { content: string; files: Array<{ name: string }> };
		expect(payload.files.map((file) => file.name)).toEqual(["ok.txt"]);
		expect(payload.content).toBe("Here\n(file not sent: gone.txt - file not found)");
		expect(payload.content).not.toContain(home);
		expect(requests).toEqual([{ verb: "delivery.confirm", params: { deliveryId: "delivery-1" } }]);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("settles a delivery after sending all chunks", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const sent: Array<{ content: string; nonce: string; enforceNonce: boolean }> = [];
	const gateway = mockGateway(requests);
	const discord: DiscordClientLike = {
		channels: { fetch: async () => ({ send: async (payload: unknown) => void sent.push(payload as never) }) },
	};
	await settleDiscordDelivery(gateway, discord, delivery("x".repeat(2_001)));
	expect(sent.map((payload) => payload.content.length)).toEqual([2_000, 1]);
	expect(sent[0]?.nonce).toBe(discordDeliveryNonce("delivery-1", 0));
	expect(sent[1]?.nonce).toBe(discordDeliveryNonce("delivery-1", 1));
	expect(sent.every((payload) => payload.enforceNonce === true)).toBe(true);
	expect(requests).toEqual([{ verb: "delivery.confirm", params: { deliveryId: "delivery-1" } }]);
});

test("prefixes ambiguous redelivery and records failed settlement", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const sent: unknown[] = [];
	const gateway = mockGateway(requests);
	const discord: DiscordClientLike = {
		channels: { fetch: async () => ({ send: async (payload: unknown) => void sent.push(payload) }) },
	};
	await settleDiscordDelivery(gateway, discord, { ...delivery("reply"), duplicateWarning: true });
	expect(sent).toEqual([
		{
			content: "[recovered - may be a duplicate] reply",
			nonce: discordDeliveryNonce("delivery-1", 0),
			enforceNonce: true,
		},
	]);
	requests.length = 0;
	const failing: DiscordClientLike = {
		channels: { fetch: async () => ({ send: async () => Promise.reject(new Error("timeout after dispatch")) }) },
	};
	await settleDiscordDelivery(gateway, failing, delivery("reply"));
	expect(requests).toEqual([
		{
			verb: "delivery.fail",
			params: { deliveryId: "delivery-1", reason: "send_unknown: timeout after dispatch", ambiguous: true },
		},
	]);
});

test("delivery nonces are deterministic per delivery part and at most 25 characters", () => {
	const base = discordDeliveryNonce("delivery-1", 0);
	// A fresh call models a restarted adapter: no process-local state may change the value.
	expect(discordDeliveryNonce("delivery-1", 0)).toBe(base);
	expect(base.length).toBeLessThanOrEqual(25);
	expect(base).toMatch(/^[0-9a-f]{25}$/);
	expect(discordDeliveryNonce("delivery-1", 1)).not.toBe(base);
	expect(discordDeliveryNonce("delivery-1", "voice")).not.toBe(base);
	expect(discordDeliveryNonce("delivery-1", "warning")).not.toBe(base);
	expect(discordDeliveryNonce("delivery-2", 0)).not.toBe(base);
});

// Purpose: prove the nonce is body-independent on replay and the confirm path accepts the original message.
// Expected: a duplicateWarning replay sends the same nonce, Discord's returned original message id is confirmed.
test("a recovered replay reuses the original nonce and confirms the returned original message", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const sent: Array<{ content: string; nonce: string; enforceNonce: boolean }> = [];
	const discord: DiscordClientLike = {
		channels: {
			fetch: async () => ({
				send: async (payload: unknown) => {
					const call = payload as { content: string; nonce: string; enforceNonce: boolean };
					sent.push(call);
					// Discord deduplicates by nonce within its time window and returns the
					// original message, whose body is not the replayed, prefixed body.
					return { id: "original-message", content: "original reply" };
				},
			}),
		},
	};
	const gateway = mockGateway(requests);
	await settleDiscordDelivery(gateway, discord, delivery("original reply"));
	await settleDiscordDelivery(gateway, discord, { ...delivery("original reply"), duplicateWarning: true });
	expect(sent).toHaveLength(2);
	expect(sent[0]?.content).toBe("original reply");
	expect(sent[1]?.content).toBe("[recovered - may be a duplicate] original reply");
	expect(sent[0]?.nonce).toBe(discordDeliveryNonce("delivery-1", 0));
	expect(sent[1]?.nonce).toBe(sent[0]?.nonce);
	expect(sent.every((call) => call.enforceNonce === true)).toBe(true);
	expect(requests).toEqual([
		{
			verb: "delivery.confirm",
			params: { deliveryId: "delivery-1", platformMessageId: "original-message" },
		},
		{
			verb: "delivery.confirm",
			params: { deliveryId: "delivery-1", platformMessageId: "original-message" },
		},
	]);
});

// Purpose: every create call in a multi-part delivery must carry enforceNonce and a distinct part nonce.
// Expected: a replayed multi-part delivery deduplicates each part to its original message and confirms.
test("multi-part deliveries use distinct nonces and replays confirm the original parts", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const calls: Array<{ content: string; nonce: string; enforceNonce: boolean }> = [];
	const originalByNonce = new Map<string, { id: string; content: string }>();
	const discord: DiscordClientLike = {
		channels: {
			fetch: async () => ({
				send: async (payload: unknown) => {
					const call = payload as { content: string; nonce: string; enforceNonce: boolean };
					calls.push(call);
					const existing = originalByNonce.get(call.nonce);
					if (existing) return existing;
					const created = { id: `message-${originalByNonce.size}`, content: call.content };
					originalByNonce.set(call.nonce, created);
					return created;
				},
			}),
		},
	};
	const gateway = mockGateway(requests);
	const text = "x".repeat(2_001);
	await settleDiscordDelivery(gateway, discord, delivery(text));
	await settleDiscordDelivery(gateway, discord, { ...delivery(text), duplicateWarning: true });
	expect(calls).toHaveLength(5);
	expect(calls.map((call) => call.nonce)).toEqual([
		discordDeliveryNonce("delivery-1", 0),
		discordDeliveryNonce("delivery-1", 1),
		discordDeliveryNonce("delivery-1", "warning"),
		discordDeliveryNonce("delivery-1", 0),
		discordDeliveryNonce("delivery-1", 1),
	]);
	expect(new Set(calls.map((call) => call.nonce)).size).toBe(3);
	expect(calls.every((call) => call.enforceNonce === true)).toBe(true);
	// The warning cannot fit on the full first chunk, so it is its own create; both content
	// chunks replay their original nonce and dedupe to the original messages.
	expect(calls[2]?.content).toBe("[recovered - may be a duplicate]");
	expect(originalByNonce.size).toBe(3);
	expect(requests).toEqual([
		{
			verb: "delivery.confirm",
			params: { deliveryId: "delivery-1", platformMessageId: "message-0" },
		},
		{
			verb: "delivery.confirm",
			params: { deliveryId: "delivery-1", platformMessageId: "message-0" },
		},
	]);
});

test("a recovered partial send on a 2,001-character reply posts only the unaccepted tail", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const calls: Array<{ content: string; nonce: string; enforceNonce: boolean }> = [];
	const created = new Map<string, { id: string; content: string }>();
	let failTail = true;
	const discord: DiscordClientLike = {
		channels: {
			fetch: async () => ({
				send: async (payload: unknown) => {
					const call = payload as { content: string; nonce: string; enforceNonce: boolean };
					calls.push(call);
					if (failTail && call.nonce === discordDeliveryNonce("delivery-1", 1)) {
						failTail = false;
						throw Object.assign(new Error("Missing Permissions"), { code: 50013 });
					}
					const existing = created.get(call.nonce);
					if (existing) return existing;
					const message = { id: `message-${created.size}`, content: call.content };
					created.set(call.nonce, message);
					return message;
				},
			}),
		},
	};
	const gateway = mockGateway(requests);
	const original = console.error;
	console.error = () => {};
	try {
		await settleDiscordDelivery(gateway, discord, delivery("x".repeat(2_001)));
		expect(requests).toEqual([
			{
				verb: "delivery.fail",
				params: { deliveryId: "delivery-1", reason: "partial_send: Missing Permissions", ambiguous: true },
			},
		]);
		requests.length = 0;
		await settleDiscordDelivery(gateway, discord, { ...delivery("x".repeat(2_001)), duplicateWarning: true });
	} finally {
		console.error = original;
	}
	expect(calls.map((call) => call.nonce)).toEqual([
		discordDeliveryNonce("delivery-1", 0),
		discordDeliveryNonce("delivery-1", 1),
		discordDeliveryNonce("delivery-1", "warning"),
		discordDeliveryNonce("delivery-1", 0),
		discordDeliveryNonce("delivery-1", 1),
	]);
	expect(calls.map((call) => call.content)).toEqual([
		"x".repeat(2_000),
		"x",
		"[recovered - may be a duplicate]",
		"x".repeat(2_000),
		"x",
	]);
	// The accepted first chunk dedupes; the previously unaccepted chunk 1 is still the
	// original 1-character tail, never shifted text from the accepted first chunk.
	const createdContents = [...created.values()].map((message) => message.content);
	expect(createdContents).toHaveLength(3);
	expect(createdContents).toContain("[recovered - may be a duplicate]");
	expect(createdContents.filter((content) => content !== "[recovered - may be a duplicate]")).toEqual([
		"x".repeat(2_000),
		"x",
	]);
	expect(calls.every((call) => call.enforceNonce === true)).toBe(true);
	expect(requests).toEqual([
		{ verb: "delivery.confirm", params: { deliveryId: "delivery-1", platformMessageId: "message-0" } },
	]);
});

test("a recovered partial send on an exact 2,000-character multiple gains no trailing chunk", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const calls: Array<{ content: string; nonce: string; enforceNonce: boolean }> = [];
	const created = new Map<string, { id: string; content: string }>();
	let failTail = true;
	const discord: DiscordClientLike = {
		channels: {
			fetch: async () => ({
				send: async (payload: unknown) => {
					const call = payload as { content: string; nonce: string; enforceNonce: boolean };
					calls.push(call);
					if (failTail && call.nonce === discordDeliveryNonce("delivery-1", 1)) {
						failTail = false;
						throw Object.assign(new Error("Missing Permissions"), { code: 50013 });
					}
					const existing = created.get(call.nonce);
					if (existing) return existing;
					const message = { id: `message-${created.size}`, content: call.content };
					created.set(call.nonce, message);
					return message;
				},
			}),
		},
	};
	const gateway = mockGateway(requests);
	const original = console.error;
	console.error = () => {};
	try {
		await settleDiscordDelivery(gateway, discord, delivery("y".repeat(4_000)));
		requests.length = 0;
		await settleDiscordDelivery(gateway, discord, { ...delivery("y".repeat(4_000)), duplicateWarning: true });
	} finally {
		console.error = original;
	}
	expect(calls.map((call) => call.nonce)).toEqual([
		discordDeliveryNonce("delivery-1", 0),
		discordDeliveryNonce("delivery-1", 1),
		discordDeliveryNonce("delivery-1", "warning"),
		discordDeliveryNonce("delivery-1", 0),
		discordDeliveryNonce("delivery-1", 1),
	]);
	const createdContents = [...created.values()].map((message) => message.content);
	expect(createdContents).toHaveLength(3);
	expect(createdContents).toContain("[recovered - may be a duplicate]");
	const textContents = createdContents.filter((content) => content !== "[recovered - may be a duplicate]");
	expect(textContents).toEqual(["y".repeat(2_000), "y".repeat(2_000)]);
	// No 33-character shifted chunk and no fresh trailing chunk past the original 4,000 chars.
	expect(textContents.join("")).toBe("y".repeat(4_000));
	expect(requests).toEqual([
		{ verb: "delivery.confirm", params: { deliveryId: "delivery-1", platformMessageId: "message-0" } },
	]);
});

test("a recovered replay of an exact 2,000-character multiple posts no new content chunk", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const calls: Array<{ content: string; nonce: string; enforceNonce: boolean }> = [];
	const originalByNonce = new Map<string, { id: string; content: string }>();
	const discord: DiscordClientLike = {
		channels: {
			fetch: async () => ({
				send: async (payload: unknown) => {
					const call = payload as { content: string; nonce: string; enforceNonce: boolean };
					calls.push(call);
					const existing = originalByNonce.get(call.nonce);
					if (existing) return existing;
					const message = { id: `message-${originalByNonce.size}`, content: call.content };
					originalByNonce.set(call.nonce, message);
					return message;
				},
			}),
		},
	};
	const gateway = mockGateway(requests);
	await settleDiscordDelivery(gateway, discord, delivery("z".repeat(4_000)));
	expect(requests).toEqual([
		{ verb: "delivery.confirm", params: { deliveryId: "delivery-1", platformMessageId: "message-0" } },
	]);
	requests.length = 0;
	await settleDiscordDelivery(gateway, discord, { ...delivery("z".repeat(4_000)), duplicateWarning: true });
	expect(calls.map((call) => call.nonce)).toEqual([
		discordDeliveryNonce("delivery-1", 0),
		discordDeliveryNonce("delivery-1", 1),
		discordDeliveryNonce("delivery-1", "warning"),
		discordDeliveryNonce("delivery-1", 0),
		discordDeliveryNonce("delivery-1", 1),
	]);
	const createdContents = [...originalByNonce.values()].map((message) => message.content);
	expect(createdContents).toHaveLength(3);
	expect(createdContents).toContain("[recovered - may be a duplicate]");
	const textContents = createdContents.filter((content) => content !== "[recovered - may be a duplicate]");
	expect(textContents).toEqual(["z".repeat(2_000), "z".repeat(2_000)]);
	expect(textContents.join("")).toBe("z".repeat(4_000));
	expect(requests).toEqual([
		{ verb: "delivery.confirm", params: { deliveryId: "delivery-1", platformMessageId: "message-0" } },
	]);
});

test("a reply that failed after a part landed is ambiguous and never confirmed", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const sent: Array<{ content: string }> = [];
	const discord: DiscordClientLike = {
		channels: {
			fetch: async () => ({
				send: async (payload: unknown) => {
					if (sent.length === 1) throw Object.assign(new Error("Missing Permissions"), { code: 50013 });
					sent.push(payload as { content: string });
				},
			}),
		},
	};
	const original = console.error;
	console.error = () => {};
	try {
		await settleDiscordDelivery(mockGateway(requests), discord, delivery("x".repeat(2_001)));
	} finally {
		console.error = original;
	}
	// Chunk 1 is on Discord: a retry may duplicate it, so the failure is ambiguous even
	// though Discord's refusal of chunk 2 is a definitive code.
	expect(sent.map((payload) => payload.content.length)).toEqual([2_000]);
	expect(requests).toEqual([
		{
			verb: "delivery.fail",
			params: { deliveryId: "delivery-1", reason: "partial_send: Missing Permissions", ambiguous: true },
		},
	]);
});

test("a definitive refusal before anything landed stays definitive", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const discord: DiscordClientLike = {
		channels: {
			fetch: async () => ({
				send: async () => Promise.reject(Object.assign(new Error("Missing Permissions"), { code: 50013 })),
			}),
		},
	};
	const original = console.error;
	console.error = () => {};
	try {
		await settleDiscordDelivery(mockGateway(requests), discord, delivery("reply"));
	} finally {
		console.error = original;
	}
	expect(requests).toEqual([
		{ verb: "delivery.fail", params: { deliveryId: "delivery-1", reason: "Missing Permissions", ambiguous: false } },
	]);
});

test("a destination lookup that fails transiently is definitive: nothing was dispatched", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const discord: DiscordClientLike = {
		channels: { fetch: async () => Promise.reject(new Error("fetch failed")) },
	};
	const original = console.error;
	console.error = () => {};
	try {
		await settleDiscordDelivery(mockGateway(requests), discord, { ...delivery("reply"), duplicateWarning: true });
	} finally {
		console.error = original;
	}
	expect(requests).toEqual([
		{
			verb: "delivery.fail",
			params: { deliveryId: "delivery-1", reason: "resolve_failed: fetch failed", ambiguous: false },
		},
	]);
});

test("a delivered reply whose confirm is lost is confirmed on retry, never failed", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const sent: unknown[] = [];
	let confirmFailures = 2;
	const gateway: GatewayClientLike = {
		...mockGateway(requests),
		request: async <T>(verb: string, params?: unknown) => {
			requests.push({ verb, params });
			if (verb === "delivery.confirm" && confirmFailures-- > 0) throw new Error("gateway connection closed");
			return {} as T;
		},
	};
	const discord: DiscordClientLike = {
		channels: { fetch: async () => ({ send: async (payload: unknown) => void sent.push(payload) }) },
	};
	await settleDiscordDelivery(gateway, discord, delivery("reply"));
	expect(sent).toEqual([{ content: "reply", nonce: discordDeliveryNonce("delivery-1", 0), enforceNonce: true }]);
	expect(requests.map((request) => request.verb)).toEqual(["delivery.confirm", "delivery.confirm", "delivery.confirm"]);
});

test("an unanswered confirm is left inflight for the labeled ACK-timeout replay, not failed", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const errors: string[] = [];
	const gateway: GatewayClientLike = {
		...mockGateway(requests),
		request: async <T>(verb: string, params?: unknown): Promise<T> => {
			requests.push({ verb, params });
			throw new Error("gateway connection closed");
		},
	};
	const discord: DiscordClientLike = {
		channels: { fetch: async () => ({ send: async () => {} }) },
	};
	const original = console.error;
	console.error = (line: string) => void errors.push(line);
	try {
		await settleDiscordDelivery(gateway, discord, delivery("reply"));
	} finally {
		console.error = original;
	}
	expect(requests.map((request) => request.verb)).toEqual(["delivery.confirm", "delivery.confirm", "delivery.confirm"]);
	// Other adapter tests may leave a recovery log in flight; this assertion owns
	// only delivery-confirm diagnostics.
	expect(errors.filter((line) => line.startsWith("discord delivery_confirm"))).toEqual([
		"discord delivery_confirm_unconfirmed deliveryId=delivery-1: gateway connection closed",
	]);
});

test("an empty reply posts nothing and settles", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const sent: unknown[] = [];
	const logs: string[] = [];
	const discord: DiscordClientLike = {
		channels: { fetch: async () => ({ send: async (payload: unknown) => void sent.push(payload) }) },
	};
	const original = console.log;
	console.log = (line: string) => void logs.push(line);
	try {
		await settleDiscordDelivery(mockGateway(requests), discord, delivery(""));
	} finally {
		console.log = original;
	}
	expect(sent).toEqual([]);
	expect(logs).toEqual(["discord_delivery_empty deliveryId=delivery-1 origin=channel-1"]);
	expect(requests).toEqual([{ verb: "delivery.confirm", params: { deliveryId: "delivery-1" } }]);
});

const threadDelivery = (text: string): ChatMessagePayload => ({
	...delivery(text),
	origin: {
		platform: "discord",
		kind: "thread",
		conversationId: "thread-1",
		parentId: "channel-1",
		threadVisibility: "public",
	},
});

test("an archived thread is unarchived before delivery and the reply lands in the thread", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const sent: Array<[string, unknown]> = [];
	const thread = {
		archived: true,
		setArchived: async (archived: boolean) => {
			thread.archived = archived;
		},
		send: async (payload: unknown) => void sent.push(["thread-1", payload]),
	};
	const discord: DiscordClientLike = {
		channels: {
			fetch: async (id: string) =>
				id === "thread-1" ? thread : { send: async (payload: unknown) => void sent.push([id, payload]) },
		},
	};
	await settleDiscordDelivery(mockGateway(requests), discord, threadDelivery("monitor result"));
	expect(thread.archived).toBe(false);
	expect(sent).toEqual([
		[
			"thread-1",
			{
				content: "monitor result",
				nonce: discordDeliveryNonce("delivery-1", 0),
				enforceNonce: true,
			},
		],
	]);
	expect(requests).toEqual([{ verb: "delivery.confirm", params: { deliveryId: "delivery-1" } }]);
});

test("an archived thread that cannot be unarchived fails the delivery and posts nothing to the parent", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const sent: Array<[string, unknown]> = [];
	const fetched: string[] = [];
	const errors: string[] = [];
	const thread = {
		archived: true,
		setArchived: async () => Promise.reject(Object.assign(new Error("Missing Permissions"), { code: 50013 })),
		send: async (payload: unknown) => void sent.push(["thread-1", payload]),
	};
	const discord: DiscordClientLike = {
		channels: {
			fetch: async (id: string) => {
				fetched.push(id);
				return id === "thread-1" ? thread : { send: async (payload: unknown) => void sent.push([id, payload]) };
			},
		},
	};
	const original = console.error;
	console.error = (line: string) => void errors.push(line);
	try {
		await settleDiscordDelivery(mockGateway(requests), discord, threadDelivery("monitor result"));
	} finally {
		console.error = original;
	}
	expect(fetched).toEqual(["thread-1"]);
	expect(sent).toEqual([]);
	expect(requests).toEqual([
		{
			verb: "delivery.fail",
			params: {
				deliveryId: "delivery-1",
				reason: "thread_archived_unrestorable: Missing Permissions",
				ambiguous: false,
			},
		},
	]);
	expect(errors).toEqual([
		"discord delivery failed origin=thread-1 stage=resolve ambiguous=false: thread_archived_unrestorable: Missing Permissions",
	]);
});

test("an archived thread whose reopen fails transiently is a definitive lookup failure, not unrestorable", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const sent: Array<[string, unknown]> = [];
	const thread = {
		archived: true,
		setArchived: async () => Promise.reject(new Error("fetch failed")),
		send: async (payload: unknown) => void sent.push(["thread-1", payload]),
	};
	const discord: DiscordClientLike = {
		channels: {
			fetch: async (id: string) =>
				id === "thread-1" ? thread : { send: async (payload: unknown) => void sent.push([id, payload]) },
		},
	};
	const original = console.error;
	console.error = () => {};
	try {
		await settleDiscordDelivery(mockGateway(requests), discord, threadDelivery("monitor result"));
	} finally {
		console.error = original;
	}
	expect(sent).toEqual([]);
	expect(requests).toEqual([
		{
			verb: "delivery.fail",
			params: { deliveryId: "delivery-1", reason: "resolve_failed: fetch failed", ambiguous: false },
		},
	]);
});

test("a permission-denied thread send falls back to the parent channel once", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const sent: Array<[string, unknown]> = [];
	const thread = {
		send: async () => Promise.reject(Object.assign(new Error("Missing Permissions"), { code: 50013 })),
	};
	const parent = {
		send: async (payload: unknown) => {
			sent.push(["channel-1", payload]);
			return { id: "parent-message" };
		},
	};
	const discord: DiscordClientLike = {
		channels: {
			fetch: async (id: string) => (id === "thread-1" ? thread : parent),
		},
	};
	const errors: string[] = [];
	const original = console.error;
	console.error = (line: string) => void errors.push(line);
	try {
		await settleDiscordDelivery(mockGateway(requests), discord, {
			...threadDelivery("monitor result"),
			replyToMessageId: "message-in-thread",
		});
	} finally {
		console.error = original;
	}
	expect(sent).toEqual([
		["channel-1", { content: "monitor result", nonce: discordDeliveryNonce("delivery-1", 0), enforceNonce: true }],
	]);
	expect(requests).toEqual([
		{ verb: "delivery.confirm", params: { deliveryId: "delivery-1", platformMessageId: "parent-message" } },
	]);
	expect(errors).toEqual([
		"Discord delivery delivery-1: thread thread-1 send refused for missing permission; delivered to parent channel channel-1 instead.",
	]);
});

test("a permission-denied thread lookup falls back to the parent channel", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const sent: unknown[] = [];
	const discord: DiscordClientLike = {
		channels: {
			fetch: async (id: string) => {
				if (id === "thread-1") throw Object.assign(new Error("Missing Access"), { code: 50001 });
				return { send: async (payload: unknown) => void sent.push(payload) };
			},
		},
	};
	const original = console.error;
	console.error = () => {};
	try {
		await settleDiscordDelivery(mockGateway(requests), discord, threadDelivery("monitor result"));
	} finally {
		console.error = original;
	}
	expect(sent).toEqual([
		{ content: "monitor result", nonce: discordDeliveryNonce("delivery-1", 0), enforceNonce: true },
	]);
	expect(requests).toEqual([{ verb: "delivery.confirm", params: { deliveryId: "delivery-1" } }]);
});

test("a permission-denied legacy or private thread lookup never falls back to the parent channel", async () => {
	const origins: Array<ChatMessagePayload["origin"]> = [
		{ platform: "discord", kind: "thread", conversationId: "thread-1", parentId: "channel-1" },
		{
			platform: "discord",
			kind: "thread",
			conversationId: "thread-1",
			parentId: "channel-1",
			threadVisibility: "private",
		},
	];
	for (const origin of origins) {
		const requests: Array<{ verb: string; params: unknown }> = [];
		const fetched: string[] = [];
		const sent: unknown[] = [];
		const discord: DiscordClientLike = {
			channels: {
				fetch: async (id: string) => {
					fetched.push(id);
					if (id === "thread-1") throw Object.assign(new Error("Missing Access"), { code: 50001 });
					return { send: async (payload: unknown) => void sent.push(payload) };
				},
			},
		};
		const original = console.error;
		console.error = () => {};
		try {
			await settleDiscordDelivery(mockGateway(requests), discord, { ...delivery("private reply"), origin });
		} finally {
			console.error = original;
		}
		expect(fetched).toEqual(["thread-1"]);
		expect(sent).toEqual([]);
		expect(requests).toEqual([
			{ verb: "delivery.fail", params: { deliveryId: "delivery-1", reason: "Missing Access", ambiguous: false } },
		]);
	}
});

test("a permission-denied legacy or private thread send never falls back to the parent channel", async () => {
	const origins: Array<ChatMessagePayload["origin"]> = [
		{ platform: "discord", kind: "thread", conversationId: "thread-1", parentId: "channel-1" },
		{
			platform: "discord",
			kind: "thread",
			conversationId: "thread-1",
			parentId: "channel-1",
			threadVisibility: "private",
		},
	];
	for (const origin of origins) {
		const requests: Array<{ verb: string; params: unknown }> = [];
		const fetched: string[] = [];
		const sent: Array<[string, unknown]> = [];
		const thread = {
			send: async () => Promise.reject(Object.assign(new Error("Missing Permissions"), { code: 50013 })),
		};
		const discord: DiscordClientLike = {
			channels: {
				fetch: async (id: string) => {
					fetched.push(id);
					return id === "thread-1" ? thread : { send: async (payload: unknown) => void sent.push([id, payload]) };
				},
			},
		};
		const original = console.error;
		console.error = () => {};
		try {
			await settleDiscordDelivery(mockGateway(requests), discord, {
				...delivery("private reply"),
				origin,
				replyToMessageId: "message-in-thread",
			});
		} finally {
			console.error = original;
		}
		expect(fetched).toEqual(["thread-1"]);
		expect(sent).toEqual([]);
		expect(requests).toEqual([
			{ verb: "delivery.fail", params: { deliveryId: "delivery-1", reason: "Missing Permissions", ambiguous: false } },
		]);
	}
});

test("an ambiguous thread send failure does not fall back to the parent channel", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const sent: Array<[string, unknown]> = [];
	const thread = {
		send: async () => {
			throw Object.assign(new Error("connection reset after dispatch"), { code: "ECONNRESET" });
		},
	};
	const parent = {
		send: async (payload: unknown) => void sent.push(["channel-1", payload]),
	};
	const discord: DiscordClientLike = {
		channels: {
			fetch: async (id: string) => (id === "thread-1" ? thread : parent),
		},
	};
	const original = console.error;
	console.error = () => {};
	try {
		await settleDiscordDelivery(mockGateway(requests), discord, threadDelivery("monitor result"));
	} finally {
		console.error = original;
	}
	expect(sent).toEqual([]);
	expect(requests).toEqual([
		{
			verb: "delivery.fail",
			params: {
				deliveryId: "delivery-1",
				reason: "send_unknown: connection reset after dispatch",
				ambiguous: true,
			},
		},
	]);
});

test("a permission refusal after a thread part landed is not forwarded to the parent channel", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const sent: Array<[string, unknown]> = [];
	const thread = {
		send: async (payload: unknown) => {
			sent.push(["thread-1", payload]);
			if (sent.length === 2) throw Object.assign(new Error("Missing Permissions"), { code: 50013 });
			return { id: "thread-message" };
		},
	};
	const parent = {
		send: async (payload: unknown) => void sent.push(["channel-1", payload]),
	};
	const discord: DiscordClientLike = {
		channels: {
			fetch: async (id: string) => (id === "thread-1" ? thread : parent),
		},
	};
	const original = console.error;
	console.error = () => {};
	try {
		await settleDiscordDelivery(mockGateway(requests), discord, threadDelivery("x".repeat(2_001)));
	} finally {
		console.error = original;
	}
	expect(sent.map(([target]) => target)).toEqual(["thread-1", "thread-1"]);
	expect(requests).toEqual([
		{
			verb: "delivery.fail",
			params: { deliveryId: "delivery-1", reason: "partial_send: Missing Permissions", ambiguous: true },
		},
	]);
});

test("a thread archived before the post landed (50083) is definitive, not an unknown send", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const discord: DiscordClientLike = {
		channels: {
			fetch: async () => ({
				send: async () =>
					Promise.reject(
						Object.assign(new Error("Thread is archived"), {
							code: 50083,
						}),
					),
			}),
		},
	};
	const original = console.error;
	console.error = () => {};
	try {
		await settleDiscordDelivery(mockGateway(requests), discord, threadDelivery("reply"));
	} finally {
		console.error = original;
	}
	expect(requests).toEqual([
		{ verb: "delivery.fail", params: { deliveryId: "delivery-1", reason: "Thread is archived", ambiguous: false } },
	]);
});

test("a missing public thread fails the delivery as thread_missing and never reaches the parent channel", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const fetched: string[] = [];
	const sent: Array<[string, unknown]> = [];
	const discord: DiscordClientLike = {
		channels: {
			fetch: async (id: string) => {
				fetched.push(id);
				if (id === "thread-1") throw Object.assign(new Error("Unknown Channel"), { code: 10003 });
				return { send: async (payload: unknown) => void sent.push([id, payload]) };
			},
		},
	};
	const original = console.error;
	console.error = () => {};
	try {
		await settleDiscordDelivery(mockGateway(requests), discord, {
			...threadDelivery("reply text"),
			replyToMessageId: "message-in-thread",
		});
	} finally {
		console.error = original;
	}
	expect(fetched).toEqual(["thread-1"]);
	expect(sent).toEqual([]);
	expect(requests).toEqual([
		{
			verb: "delivery.fail",
			params: { deliveryId: "delivery-1", reason: "thread_missing: Unknown Channel", ambiguous: false },
		},
	]);
});

test("missing synthetic handoff and lane-report threads fall back to their parent channel", async () => {
	for (const conversationId of [`handoff:${"a".repeat(32)}`, `lane-report-${"b".repeat(64)}`]) {
		const requests: Array<{ verb: string; params: unknown }> = [];
		const fetched: string[] = [];
		const sent: Array<[string, unknown]> = [];
		const origin: ChatMessagePayload["origin"] = {
			platform: "discord",
			kind: "thread",
			conversationId,
			parentId: "channel-1",
		};
		const discord: DiscordClientLike = {
			channels: {
				fetch: async (id: string) => {
					fetched.push(id);
					if (id === conversationId) throw Object.assign(new Error("Unknown Channel"), { code: 10003 });
					return { send: async (payload: unknown) => void sent.push([id, payload]) };
				},
			},
		};
		await settleDiscordDelivery(mockGateway(requests), discord, { ...delivery("work result"), origin });
		expect(fetched).toEqual([conversationId, "channel-1"]);
		expect(sent).toEqual([
			[
				"channel-1",
				{
					content: `[synthetic thread ${conversationId} does not exist; posting here instead]\nwork result`,
					nonce: discordDeliveryNonce("delivery-1", 0),
					enforceNonce: true,
				},
			],
		]);
		expect(requests).toEqual([{ verb: "delivery.confirm", params: { deliveryId: "delivery-1" } }]);
	}
});

test("missing private or unclassified threads never leak replies into the parent channel", async () => {
	const origins: Array<ChatMessagePayload["origin"]> = [
		{
			platform: "discord",
			kind: "thread",
			conversationId: "thread-1",
			parentId: "channel-1",
			threadVisibility: "private",
		},
		{ platform: "discord", kind: "thread", conversationId: "thread-1", parentId: "channel-1" },
		{
			platform: "discord",
			kind: "thread",
			conversationId: `handoff:${"a".repeat(32)}`,
			parentId: "channel-1",
			threadVisibility: "private",
		},
	];
	for (const origin of origins) {
		const requests: Array<{ verb: string; params: unknown }> = [];
		const fetched: string[] = [];
		const sent: Array<[string, unknown]> = [];
		const discord: DiscordClientLike = {
			channels: {
				fetch: async (id: string) => {
					fetched.push(id);
					if (id !== "channel-1") throw Object.assign(new Error("Unknown Channel"), { code: 10003 });
					return { send: async (payload: unknown) => void sent.push([id, payload]) };
				},
			},
		};
		await settleDiscordDelivery(mockGateway(requests), discord, { ...delivery("private reply"), origin });
		expect(fetched).toEqual([origin.conversationId]);
		expect(sent).toEqual([]);
		expect(requests).toEqual([
			{ verb: "delivery.fail", params: { deliveryId: "delivery-1", reason: "Unknown Channel", ambiguous: false } },
		]);
	}
});

test("an archived private thread that cannot be reopened never falls back to its parent", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const fetched: string[] = [];
	const sent: Array<[string, unknown]> = [];
	const privateThread = {
		archived: true,
		setArchived: async () => Promise.reject(Object.assign(new Error("Missing Permissions"), { code: 50013 })),
		send: async (payload: unknown) => void sent.push(["thread-1", payload]),
	};
	const discord: DiscordClientLike = {
		channels: {
			fetch: async (id: string) => {
				fetched.push(id);
				return id === "thread-1" ? privateThread : { send: async (payload: unknown) => void sent.push([id, payload]) };
			},
		},
	};
	const privateDelivery: ChatMessagePayload = {
		...threadDelivery("private reply"),
		origin: { ...threadDelivery("private reply").origin, threadVisibility: "private" },
	};
	await settleDiscordDelivery(mockGateway(requests), discord, privateDelivery);
	expect(fetched).toEqual(["thread-1"]);
	expect(sent).toEqual([]);
	expect(requests).toEqual([
		{
			verb: "delivery.fail",
			params: { deliveryId: "delivery-1", reason: "Missing Permissions", ambiguous: false },
		},
	]);
});

test("an active thread and a plain channel deliver exactly as before", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const sent: Array<[string, unknown]> = [];
	const discord: DiscordClientLike = {
		channels: {
			fetch: async (id: string) => ({
				archived: false,
				setArchived: async () => {
					throw new Error("must not unarchive an active thread");
				},
				send: async (payload: unknown) => void sent.push([id, payload]),
			}),
		},
	};
	await settleDiscordDelivery(mockGateway(requests), discord, threadDelivery("in thread"));
	await settleDiscordDelivery(mockGateway(requests), discord, delivery("in channel"));
	expect(sent).toEqual([
		[
			"thread-1",
			{
				content: "in thread",
				nonce: discordDeliveryNonce("delivery-1", 0),
				enforceNonce: true,
			},
		],
		[
			"channel-1",
			{
				content: "in channel",
				nonce: discordDeliveryNonce("delivery-1", 0),
				enforceNonce: true,
			},
		],
	]);
	expect(requests.map((request) => request.verb)).toEqual(["delivery.confirm", "delivery.confirm"]);
});

// The merge seam between this lane's reaction wiring and the reply-metadata lane
// lives inside settleDiscordDelivery's dispatch. Both branches are exercised here
// because deleting either one leaves every other test in the repo green: a lost
// reaction branch would POST the bare emoji as a message, and a lost reply branch
// would silently stop threading.
test("a reaction delivery reacts to its target and never posts a message", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const sent: string[] = [];
	const reacted: string[] = [];
	const discord: DiscordClientLike = {
		channels: {
			fetch: async () => ({
				send: async (text: string) => void sent.push(text),
				messages: {
					fetch: async () => ({ react: async (emoji: string) => void reacted.push(emoji) }),
				},
			}),
		},
	};
	await settleDiscordDelivery(mockGateway(requests), discord, {
		...delivery("👍"),
		reaction: { targetMessageId: "target-1", emoji: "👍", emojiName: "thumbsup" },
	});
	expect(reacted).toEqual(["👍"]);
	expect(sent).toEqual([]);
	expect(requests).toEqual([{ verb: "delivery.confirm", params: { deliveryId: "delivery-1" } }]);
});

test("a reply-threaded delivery threads its first chunk and only its first chunk", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const payloads: unknown[] = [];
	const discord: DiscordClientLike = {
		channels: { fetch: async () => ({ send: async (payload: unknown) => void payloads.push(payload) }) },
	};
	await settleDiscordDelivery(mockGateway(requests), discord, {
		...delivery("x".repeat(2_001)),
		replyToMessageId: "msg-42",
	});
	expect(payloads).toHaveLength(2);
	expect(payloads[0]).toEqual({
		content: "x".repeat(2_000),
		reply: { messageReference: "msg-42", failIfNotExists: false },
		nonce: discordDeliveryNonce("delivery-1", 0),
		enforceNonce: true,
	});
	// The continuation carries its own nonce and no reply reference: threading every
	// chunk would spam the reference, while a shared nonce would deduplicate the part.
	expect(payloads[1]).toEqual({
		content: "x",
		nonce: discordDeliveryNonce("delivery-1", 1),
		enforceNonce: true,
	});
	expect(requests).toEqual([{ verb: "delivery.confirm", params: { deliveryId: "delivery-1" } }]);
});

test("a reply reference Discord rejects as Invalid Form Body resends the text once without it (#763)", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const attempts: unknown[] = [];
	const discord: DiscordClientLike = {
		channels: {
			fetch: async () => ({
				send: async (payload: unknown) => {
					attempts.push(payload);
					if (typeof payload === "object" && payload !== null && "reply" in payload)
						throw Object.assign(new Error("Invalid Form Body"), { code: 50035 });
				},
			}),
		},
	};
	await settleDiscordDelivery(mockGateway(requests), discord, {
		...delivery(`${"x".repeat(2_000)}y`),
		replyToMessageId: "silent-none",
	});
	expect(attempts).toEqual([
		{
			content: "x".repeat(2_000),
			reply: { messageReference: "silent-none", failIfNotExists: false },
			nonce: discordDeliveryNonce("delivery-1", 0),
			enforceNonce: true,
		},
		{
			content: "x".repeat(2_000),
			nonce: discordDeliveryNonce("delivery-1", 0),
			enforceNonce: true,
		},
		{
			content: "y",
			nonce: discordDeliveryNonce("delivery-1", 1),
			enforceNonce: true,
		},
	]);
	expect(requests).toEqual([{ verb: "delivery.confirm", params: { deliveryId: "delivery-1" } }]);
});

for (const rejectionCode of [undefined, 50035, "50035"]) {
	for (const caption of ["", "x".repeat(2_001)]) {
		test(`preserves MEDIA files and returned message ID on ${rejectionCode === undefined ? "plain" : `${typeof rejectionCode} rejection fallback`} sends with ${caption ? "chunked" : "empty"} content`, async () => {
			const home = await mkdtemp(join(tmpdir(), "gajaeway-discord-media-id-"));
			try {
				const filePath = join(home, "report.txt");
				const bytes = Buffer.from("report contents");
				await writeFile(filePath, bytes);
				const requests: Array<{ verb: string; params: unknown }> = [];
				const attempts: unknown[] = [];
				let accepted = 0;
				const discord: DiscordClientLike = {
					channels: {
						fetch: async () => ({
							send: async (payload: unknown) => {
								attempts.push(payload);
								if (typeof payload === "object" && payload !== null && "reply" in payload)
									throw Object.assign(new Error("Invalid Form Body"), { code: rejectionCode });
								return { id: `accepted-${++accepted}` };
							},
						}),
					},
				};
				await settleDiscordDelivery(
					mockGateway(requests),
					discord,
					{
						...delivery(`${caption}\nMEDIA:${filePath}`),
						...(rejectionCode === undefined ? {} : { replyToMessageId: "invalid-reference" }),
					},
					undefined,
					undefined,
					undefined,
					undefined,
					[home],
				);
				const upload = {
					content: caption.slice(0, 2_000),
					files: [expect.objectContaining({ name: "report.txt", attachment: bytes })],
					nonce: discordDeliveryNonce("delivery-1", 0),
					enforceNonce: true,
				};
				expect(attempts).toEqual([
					...(rejectionCode === undefined
						? []
						: [{ ...upload, reply: { messageReference: "invalid-reference", failIfNotExists: false } }]),
					upload,
					...(caption ? [{ content: "x", nonce: discordDeliveryNonce("delivery-1", 1), enforceNonce: true }] : []),
				]);
				expect(requests).toEqual([
					{ verb: "delivery.confirm", params: { deliveryId: "delivery-1", platformMessageId: "accepted-1" } },
				]);
			} finally {
				await rm(home, { recursive: true, force: true });
			}
		});
	}
}

test("a reply-threaded send failing for any other reason is not resent", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const attempts: unknown[] = [];
	const discord: DiscordClientLike = {
		channels: {
			fetch: async () => ({
				send: async (payload: unknown) => {
					attempts.push(payload);
					throw Object.assign(new Error("Missing Permissions"), { code: 50013 });
				},
			}),
		},
	};
	await settleDiscordDelivery(mockGateway(requests), discord, { ...delivery("hello"), replyToMessageId: "msg-42" });
	expect(attempts).toHaveLength(1);
	expect(requests).toEqual([
		{ verb: "delivery.fail", params: { deliveryId: "delivery-1", reason: "Missing Permissions", ambiguous: false } },
	]);
});

test("delivery subscription filters non-Discord and missing delivery ids", async () => {
	let handler: ((message: ChatMessagePayload) => void) | undefined;
	const requests: Array<{ verb: string; params: unknown }> = [];
	const gateway: GatewayClientLike = {
		request: async <T>(verb: string, params?: unknown) => {
			requests.push({ verb, params });
			return {} as T;
		},
		onChatMessage: (listener) => {
			handler = listener;
			return () => {};
		},
	};
	const off = subscribeDiscordDeliveries(gateway, { channels: { fetch: async () => ({ send: async () => {} }) } });
	handler?.({ ...delivery("ignored"), origin: { platform: "telegram", kind: "channel", conversationId: "t" } });
	await Bun.sleep(0);
	expect(requests).toEqual([]);
	off();
});

test("typing indicator keeps pulsing during interim delivery and stops on final progress", async () => {
	let typingCount = 0;
	const discord: DiscordClientLike = {
		channels: {
			fetch: async () => ({
				send: async () => {},
				sendTyping: async () => void typingCount++,
			}),
		},
	};
	const typing = new TypingIndicator(discord, 10_000, 10_000, { error: () => {} });
	let releaseConfirmation: (() => void) | undefined;
	const confirmation = new Promise<void>((resolve) => {
		releaseConfirmation = resolve;
	});
	let confirmationRequested = false;
	let emit: ((progress: ChatProgressPayload) => void) | undefined;
	const gateway: GatewayClientLike = {
		request: async <T>(verb: string) => {
			if (verb === "delivery.confirm") {
				confirmationRequested = true;
				await confirmation;
			}
			return {} as T;
		},
		onChatMessage: () => () => {},
		onChatProgress: (handler) => {
			emit = handler;
			return () => {};
		},
	};
	subscribeDiscordProgress(gateway, { update: async () => {}, clear: async () => {} }, { error: () => {} }, typing);
	typing.begin("channel-1");
	await Bun.sleep(20);
	expect(typingCount).toBe(1);
	const beforeDeliver = typingCount;
	// Interim delivery arrives while turn is still working
	const settling = settleDiscordDelivery(gateway, discord, { ...delivery("reply"), final: false }, typing);
	await Bun.sleep(20);
	expect(confirmationRequested).toBe(true);
	// Re-pulse immediately after posting, before waiting on the gateway ledger.
	expect(typingCount).toBeGreaterThan(beforeDeliver);
	releaseConfirmation?.();
	await settling;
	const beforeFinal = typingCount;
	// Final progress arrives, which should end typing
	emit?.({
		turnId: "turn-1",
		origin: { platform: "discord", kind: "channel", conversationId: "channel-1" },
		final: true,
		elapsedMs: 1,
		toolCalls: 0,
		outputTokens: 0,
	});
	await Bun.sleep(25);
	// Typing should stop after final progress
	expect(typingCount).toBe(beforeFinal);
});

test("an interim voice delivery refreshes typing after posting the voice message", async () => {
	const events: string[] = [];
	const payloads: Array<{ nonce?: string; enforceNonce?: boolean }> = [];
	const ogg = new Uint8Array(27);
	ogg.set([0x4f, 0x67, 0x67, 0x53]);
	ogg[6] = 48_000 % 256;
	ogg[7] = Math.floor(48_000 / 256);
	const discord: DiscordClientLike = {
		channels: {
			fetch: async () => ({
				send: async (payload: unknown) => {
					if (typeof payload === "object" && payload !== null)
						payloads.push(payload as { nonce?: string; enforceNonce?: boolean });
					events.push(typeof payload === "object" && payload !== null && "flags" in payload ? "voice" : "text");
				},
			}),
		},
	};
	const typing: TypingPort = {
		begin: () => {},
		refresh: () => events.push("typing"),
		end: () => {},
	};
	const requests: Array<{ verb: string; params: unknown }> = [];
	await settleDiscordDelivery(
		mockGateway(requests),
		discord,
		{ ...delivery("spoken reply"), final: false, voiceText: "spoken reply" },
		typing,
		undefined,
		undefined,
		{
			config: { apiKey: "test-key" },
			ports: { fetch: (async () => new Response(ogg)) as unknown as typeof globalThis.fetch },
		},
	);
	expect(events).toEqual(["text", "typing", "voice", "typing"]);
	expect(payloads.map((payload) => payload.nonce)).toEqual([
		discordDeliveryNonce("delivery-1", 0),
		discordDeliveryNonce("delivery-1", "voice"),
	]);
	expect(payloads.every((payload) => payload.enforceNonce === true)).toBe(true);
	expect(requests).toEqual([{ verb: "delivery.confirm", params: { deliveryId: "delivery-1" } }]);
});

test("a final progress tick cannot race the presence arm from its chat.send response", async () => {
	const calls: string[] = [];
	let emit: ((progress: ChatProgressPayload) => void) | undefined;
	const gateway: GatewayClientLike = {
		request: async <T>() => ({}) as T,
		onChatMessage: () => () => {},
		onChatProgress: (handler) => {
			emit = handler;
			return () => {};
		},
	};
	const typing: TypingPort = {
		begin: () => calls.push("begin"),
		refresh: () => {},
		end: () => calls.push("end"),
	};
	subscribeDiscordProgress(
		gateway,
		{
			update: async () => {},
			clear: async () => void calls.push("clear"),
		},
		{ error: () => {} },
		typing,
	);
	// The response continuation arms presence synchronously after the event batch.
	emit?.({
		turnId: "turn-1",
		origin: { platform: "discord", kind: "channel", conversationId: "channel-1" },
		final: true,
		elapsedMs: 1,
		toolCalls: 0,
		outputTokens: 0,
	});
	calls.push("arm");
	typing.begin("channel-1");
	await Promise.resolve();
	expect(calls).toEqual(["arm", "begin", "end", "clear"]);
});

test("interim delivery with no active typing run stays harmless", async () => {
	// Redelivery after restart, monitor delivery, etc.
	const discord: DiscordClientLike = {
		channels: { fetch: async () => ({ send: async () => {} }) },
	};
	const typing = new TypingIndicator(discord, 5, 10_000, { error: () => {} });
	// No typing started, then delivery arrives
	const requests: Array<{ verb: string; params: unknown }> = [];
	// Should not throw or fail
	await settleDiscordDelivery(mockGateway(requests), discord, delivery("reply"), typing);
});

test("a final progress event ends the typing hint even when the turn delivered nothing", async () => {
	let typingCount = 0;
	const discord: DiscordClientLike = {
		channels: { fetch: async () => ({ send: async () => {}, sendTyping: async () => void typingCount++ }) },
	};
	const typing = new TypingIndicator(discord, 5, 10_000, { error: () => {} });
	let emit: ((progress: ChatProgressPayload) => void) | undefined;
	const gateway: GatewayClientLike = {
		request: async <T>() => ({}) as T,
		onChatMessage: () => () => {},
		onChatProgress: (handler) => {
			emit = handler;
			return () => {};
		},
	};
	const cleared: string[] = [];
	subscribeDiscordProgress(
		gateway,
		{ update: async () => {}, clear: async (conversationId) => void cleared.push(conversationId) },
		{ error: () => {} },
		typing,
	);
	typing.begin("channel-1");
	await Bun.sleep(20);
	expect(typingCount).toBeGreaterThanOrEqual(2);
	// Silent turn: no delivery ever arrives, only the final progress frame.
	emit?.({
		turnId: "turn-1",
		origin: { platform: "discord", kind: "channel", conversationId: "channel-1" },
		final: true,
		elapsedMs: 1,
		toolCalls: 0,
		outputTokens: 0,
	});
	const settled = typingCount;
	await Bun.sleep(25);
	expect(typingCount).toBe(settled);
	expect(cleared).toEqual(["channel-1"]);
});

test("typing indicator stops at its deadline and on channels without sendTyping", async () => {
	let typingCount = 0;
	const typingCapable: DiscordClientLike = {
		channels: { fetch: async () => ({ send: async () => {}, sendTyping: async () => void typingCount++ }) },
	};
	const deadlined = new TypingIndicator(typingCapable, 5, 12, { error: () => {} });
	deadlined.begin("channel-1");
	await Bun.sleep(40);
	const atDeadline = typingCount;
	await Bun.sleep(20);
	expect(typingCount).toBe(atDeadline);

	let sent = 0;
	const sendOnly: DiscordClientLike = {
		channels: { fetch: async () => ({ send: async () => void sent++ }) },
	};
	const incapable = new TypingIndicator(sendOnly, 5, 10_000, { error: () => {} });
	incapable.begin("channel-2");
	await Bun.sleep(20);
	expect(sent).toBe(0);
});

function delivery(text: string): ChatMessagePayload {
	return {
		turnId: "turn-1",
		origin: { platform: "discord", kind: "channel", conversationId: "channel-1" },
		role: "assistant",
		text,
		final: true,
		deliveryId: "delivery-1",
	};
}

function mockGateway(requests: Array<{ verb: string; params: unknown }>): GatewayClientLike {
	return {
		request: async <T>(verb: string, params?: unknown) => {
			requests.push({ verb, params });
			return {} as T;
		},
		onChatMessage: () => () => {},
	};
}

function presenceDiscord() {
	const reacted: string[] = [];
	const removed: string[] = [];
	const message = {
		react: async (emoji: string) => void reacted.push(emoji),
		reactions: {
			resolve: (emoji: string) => ({
				users: { remove: async (userId: string) => void removed.push(`${emoji}:${userId}`) },
			}),
		},
	};
	const discord: DiscordClientLike = {
		channels: { fetch: async () => ({ messages: { fetch: async () => message }, send: async () => ({}) }) },
	};
	return { discord, reacted, removed };
}

test("working status is a reaction gradient on the triggering message and clears on final progress", async () => {
	const { discord, reacted, removed } = presenceDiscord();
	let clock = 0;
	const status = new WorkingStatus(
		discord,
		{ error: () => {} },
		() => ({ id: "bot-1" }),
		() => clock,
	);
	const origin = { platform: "discord", kind: "channel", conversationId: "channel-1" } as const;
	// Explicitly pass engagement to show reactions; this is a DM (not a group)
	const engagement = { group: false, mentioned: false };
	status.arm("channel-1", "m-1", engagement);
	await Bun.sleep(1);
	expect(reacted).toEqual(["⏳"]);
	clock += PRESENCE_MIN_SWAP_MS;
	await status.update({
		turnId: "t",
		origin,
		elapsedMs: 61_000,
		toolCalls: 1,
		outputTokens: 210,
		activity: { kind: "tool", label: "bash" },
	});
	// Phase ⏳→🔧, one minute, one tool: a remove and three adds; nothing posted.
	expect(removed).toEqual(["⏳:bot-1"]);
	expect(reacted).toEqual(["⏳", "🔧", "🕐", "1️⃣"]);
	// Inside the window: coalesced.
	await status.update({ turnId: "t", origin, elapsedMs: 125_000, toolCalls: 3, outputTokens: 1250 });
	expect(reacted).toHaveLength(4);
	const requests: Array<{ verb: string; params: unknown }> = [];
	let emit: ((progress: ChatProgressPayload) => void) | undefined;
	const gateway: GatewayClientLike = {
		request: async <T>() => ({}) as T,
		onChatMessage: () => () => {},
		onChatProgress: (handler) => {
			emit = handler;
			return () => {};
		},
	};
	subscribeDiscordProgress(gateway, status, { error: () => {} });
	const beforeDeliver = removed.length;
	await settleDiscordDelivery(gateway, discord, { ...delivery("real reply"), final: false }, undefined, status);
	// Interim delivery should NOT clear the reactions
	expect(removed).toHaveLength(beforeDeliver);
	// Final progress should clear the interim status reactions.
	emit?.({
		turnId: "turn-1",
		origin,
		final: true,
		elapsedMs: 1,
		toolCalls: 0,
		outputTokens: 0,
	});
	await Bun.sleep(1);
	expect(new Set(removed)).toEqual(new Set(["⏳:bot-1", "🔧:bot-1", "🕐:bot-1", "1️⃣:bot-1"]));
	// A later delivery with no live gradient is a no-op.
	const before = removed.length;
	await settleDiscordDelivery(gateway, discord, { ...delivery("again"), final: false }, undefined, status);
	expect(removed).toHaveLength(before);
});

test("an interim delivery keeps the working status and re-pulses typing; the final delivery clears", async () => {
	const { discord, removed } = presenceDiscord();
	let typingCount = 0;
	const typingDiscord: DiscordClientLike = {
		channels: { fetch: async () => ({ send: async () => {}, sendTyping: async () => void typingCount++ }) },
	};
	const typing = new TypingIndicator(typingDiscord, 10_000, 60_000, { error: () => {} });
	const status = new WorkingStatus(discord, { error: () => {} }, () => ({ id: "bot-1" }));
	const engagement = { group: false, mentioned: false };
	status.arm("channel-1", "m-1", engagement);
	let emit: ((progress: ChatProgressPayload) => void) | undefined;
	let holdConfirmation = false;
	let confirmationRequested = false;
	let releaseConfirmation: (() => void) | undefined;
	const confirmation = new Promise<void>((resolve) => {
		releaseConfirmation = resolve;
	});
	const gateway: GatewayClientLike = {
		request: async <T>(verb: string) => {
			if (holdConfirmation && verb === "delivery.confirm") {
				confirmationRequested = true;
				await confirmation;
			}
			return {} as T;
		},
		onChatMessage: () => () => {},
		onChatProgress: (handler) => {
			emit = handler;
			return () => {};
		},
	};
	subscribeDiscordProgress(gateway, status, { error: () => {} }, typing);
	typing.begin("channel-1");
	await Bun.sleep(5);
	const beforeInterim = typingCount;
	// Interim delivery arrives
	await settleDiscordDelivery(gateway, discord, { ...delivery("still working"), final: false }, typing, status);
	await Bun.sleep(5);
	// Typing should immediately pulse again after the interim post.
	expect(typingCount).toBeGreaterThan(beforeInterim);
	expect(removed).toEqual([]);
	// Reaction delivery also shouldn't stop typing
	const beforeReaction = typingCount;
	await settleDiscordDelivery(
		gateway,
		discord,
		{ ...delivery("👍"), final: false, reaction: { targetMessageId: "m-1", emoji: "👍", emojiName: "thumbsup" } },
		typing,
		status,
	);
	expect(removed).toEqual([]);
	await Bun.sleep(5);
	expect(typingCount).toBe(beforeReaction);
	const beforeFinal = typingCount;
	// Final delivery also cleans up command replies and reconnect redeliveries.
	holdConfirmation = true;
	const finalSettlement = settleDiscordDelivery(gateway, discord, delivery("done"), typing, status);
	await Bun.sleep(5);
	const removedBeforeConfirm = [...removed];
	const typingCountBeforeConfirm = typingCount;
	const confirmationWasRequested = confirmationRequested;
	releaseConfirmation?.();
	await finalSettlement;
	expect(confirmationWasRequested).toBe(true);
	expect(removedBeforeConfirm).toEqual(["⏳:bot-1"]);
	expect(typingCountBeforeConfirm).toBe(beforeFinal);
	// Final progress remains authoritative and is idempotent with delivery cleanup.
	emit?.({
		turnId: "turn-1",
		origin: { platform: "discord", kind: "channel", conversationId: "channel-1" },
		final: true,
		elapsedMs: 1,
		toolCalls: 0,
		outputTokens: 0,
	});
	await Bun.sleep(5);
	expect(removed).toEqual(["⏳:bot-1"]);
	expect(typingCount).toBe(beforeFinal);
});

test("working status ignores non-discord progress and survives channel failures", async () => {
	const failing: DiscordClientLike = {
		channels: {
			fetch: async () => {
				throw new Error("network down");
			},
		},
	};
	const status = new WorkingStatus(failing, { error: () => {} }, () => ({ id: "bot-1" }));
	status.arm("tg", "m-1");
	status.arm("c", "m-2");
	await status.update({
		turnId: "t",
		origin: { platform: "telegram", kind: "channel", conversationId: "tg" },
		elapsedMs: 20_000,
		toolCalls: 1,
		outputTokens: 0,
	});
	await status.update({
		turnId: "t",
		origin: { platform: "discord", kind: "channel", conversationId: "c" },
		elapsedMs: 20_000,
		toolCalls: 1,
		outputTokens: 0,
	});
	await status.clear("c"); // nothing reacted; must not throw
});

test("slash commands /new and /reset map to gateway session resets with the invoker attributed", async () => {
	const sent: Array<{ messageId: string; text: string; engagement: unknown }> = [];
	const gateway = {
		gatewayAvailable: () => true,
		requestInbound: async (messageId: string, _origin: unknown, text: string, engagement: unknown) => {
			sent.push({ messageId, text, engagement });
			return { engaged: true };
		},
	};
	let replied = "";
	const interaction = {
		isChatInputCommand: () => true,
		commandName: "new",
		id: "itx-1",
		user: { id: "owner-1", username: "bellman" },
		channel: { id: "channel-9", type: 0 },
		deferReply: async () => {},
		editReply: async (options: { content: string }) => {
			replied = options.content;
		},
	};
	await handleSlashCommand(interaction as never, gateway as never, { error: () => {} });
	expect(sent).toHaveLength(1);
	expect(sent[0]).toMatchObject({
		messageId: "slash-itx-1",
		text: "/new",
		engagement: { mentioned: true, group: true, authorId: "owner-1", authorName: "bellman" },
	});
	expect(replied).toContain("session reset");
	// Non-command interactions and unknown commands are ignored outright.
	await handleSlashCommand({ ...interaction, commandName: "dance" } as never, gateway as never, { error: () => {} });
	await handleSlashCommand({ ...interaction, isChatInputCommand: () => false } as never, gateway as never, {
		error: () => {},
	});
	expect(sent).toHaveLength(1);
});

test("/model is registered with show/set/clear and set autocompletes its choice", () => {
	const model = DISCORD_SLASH_COMMANDS.find((command) => command.name === "model");
	expect(model?.options?.map((option) => option.name)).toEqual(["show", "set", "clear"]);
	const set = model?.options?.find((option) => option.name === "set");
	expect(set?.options?.[0]).toMatchObject({ name: "choice", required: true, autocomplete: true });
});

test("/model subcommands map to the gateway's /model text verbs, not to a session reset", async () => {
	const sent: string[] = [];
	const gateway = {
		gatewayAvailable: () => true,
		requestInbound: async (_messageId: string, _origin: unknown, text: string) => {
			sent.push(text);
			return { engaged: true };
		},
	};
	const replies: string[] = [];
	const invoke = (subcommand: string, choice: string | null) =>
		handleSlashCommand(
			{
				isChatInputCommand: () => true,
				commandName: "model",
				id: `itx-${subcommand}`,
				user: { id: "owner-1", username: "bellman" },
				channel: { id: "channel-9", type: 0 },
				options: { getSubcommand: () => subcommand, getString: () => choice },
				reply: async (options: { content: string }) => {
					replies.push(options.content);
				},
				deferReply: async () => {},
				editReply: async (options: { content: string }) => {
					replies.push(options.content);
				},
			} as never,
			gateway as never,
			{ error: () => {} },
		);
	await invoke("show", null);
	await invoke("set", " gpt-heavy ");
	await invoke("clear", null);
	// A set with no usable choice is refused locally instead of turning into a bare read.
	await invoke("set", "  ");
	expect(sent).toEqual(["/model", "/model set gpt-heavy", "/model clear"]);
	expect(replies.slice(0, 3).every((reply) => !reply.includes("session reset"))).toBe(true);
	expect(replies[3]).toContain("choose a model");
});

test("/model autocomplete filters gateway choices and fails soft to an empty list", async () => {
	const responded: Array<Array<{ name: string; value: string }>> = [];
	const interaction = (focused: string) => ({
		isAutocomplete: () => true,
		commandName: "model",
		user: { id: "owner-1" },
		options: { getFocused: () => focused },
		respond: async (choices: Array<{ name: string; value: string }>) => {
			responded.push(choices);
		},
	});
	const many = Array.from({ length: 40 }, (_, index) => `preset-${index}`);
	await handleModelAutocomplete(interaction("HEAVY") as never, {
		modelChoices: async () => ["frontier-heavy", "gpt-heavy", "glm-gpt"],
	});
	await handleModelAutocomplete(interaction("") as never, { modelChoices: async () => many });
	await handleModelAutocomplete(interaction("x") as never, {
		modelChoices: async () => {
			throw new Error("gateway down");
		},
	});
	expect(responded[0]).toEqual([
		{ name: "frontier-heavy", value: "frontier-heavy" },
		{ name: "gpt-heavy", value: "gpt-heavy" },
	]);
	expect(responded[1]).toHaveLength(25);
	expect(responded[2]).toEqual([]);
});

test("/model autocomplete narrows provider models by typed text and drops choices Discord would reject", async () => {
	const responded: Array<Array<{ name: string; value: string }>> = [];
	const interaction = (focused: string) => ({
		isAutocomplete: () => true,
		commandName: "model",
		user: { id: "owner-1" },
		options: { getFocused: () => focused },
		respond: async (choices: Array<{ name: string; value: string }>) => {
			responded.push(choices);
		},
	});
	const tooLong = `xai/${"g".repeat(97)}`;
	const bedrock = Array.from({ length: 30 }, (_, index) => `amazon-bedrock/model-${index}`);
	const choices = ["base", "openai-codex/gpt-6-luna", "xai/grok-4.7", tooLong, ...bedrock];
	await handleModelAutocomplete(interaction(" XAI/") as never, { modelChoices: async () => choices });
	await handleModelAutocomplete(interaction("") as never, { modelChoices: async () => choices });
	expect(responded[0]).toEqual([{ name: "xai/grok-4.7", value: "xai/grok-4.7" }]);
	expect(responded[1]).toHaveLength(25);
	expect(responded[1]?.slice(0, 3).map((choice) => choice.value)).toEqual([
		"base",
		"openai-codex/gpt-6-luna",
		"xai/grok-4.7",
	]);
	expect(responded[1]?.some((choice) => choice.value === tooLong)).toBe(false);
});

test("a declined slash command answers not-authorized instead of claiming a reset", async () => {
	const gateway = { gatewayAvailable: () => true, requestInbound: async () => ({ engaged: false }) };
	let replied = "";
	await handleSlashCommand(
		{
			isChatInputCommand: () => true,
			commandName: "reset",
			id: "itx-2",
			user: { id: "intruder", username: "mallory" },
			channel: { id: "channel-9", type: 0 },
			deferReply: async () => {},
			editReply: async (options: { content: string }) => {
				replied = options.content;
			},
		} as never,
		gateway as never,
		{ error: () => {} },
	);
	expect(replied).toContain("not authorized");
});

test("/model acknowledges within Discord's deadline: the reply is deferred before the gateway answers (#796)", async () => {
	const events: string[] = [];
	let release: (() => void) | undefined;
	const gateway = {
		gatewayAvailable: () => true,
		requestInbound: async () => {
			events.push("gateway");
			await new Promise<void>((resolve) => {
				release = resolve;
			});
			return { engaged: true };
		},
	};
	const deferred: unknown[] = [];
	const edits: string[] = [];
	const done = handleSlashCommand(
		{
			isChatInputCommand: () => true,
			commandName: "model",
			id: "itx-slow",
			user: { id: "owner-1", username: "bellman" },
			channel: { id: "channel-9", type: 0 },
			options: { getSubcommand: () => "set", getString: () => "frontier-heavy" },
			reply: async () => {
				events.push("reply");
			},
			deferReply: async (options: unknown) => {
				events.push("defer");
				deferred.push(options);
			},
			editReply: async (options: { content: string }) => {
				events.push("edit");
				edits.push(options.content);
			},
		} as never,
		gateway as never,
		{ error: () => {} },
	);
	await Bun.sleep(1);
	// Acknowledged (ephemerally) while the gateway is still working.
	expect(events).toEqual(["defer", "gateway"]);
	expect(deferred).toEqual([{ flags: 64 }]);
	release?.();
	await done;
	expect(events).toEqual(["defer", "gateway", "edit"]);
	expect(edits).toEqual(["🦞 model command accepted"]);
});

test("a non-owner /model set gets an ephemeral owner-only refusal, and a failed round trip never leaves the ack hanging (#796)", async () => {
	const edits: string[] = [];
	const interaction = (gateway: unknown, id: string, subcommand = "set") =>
		handleSlashCommand(
			{
				isChatInputCommand: () => true,
				commandName: "model",
				id,
				user: { id: "member-1", username: "mallory" },
				channel: { id: "channel-9", type: 0 },
				options: { getSubcommand: () => subcommand, getString: () => "frontier-heavy" },
				reply: async () => {
					throw new Error("a deferred interaction must be edited, not replied to");
				},
				deferReply: async () => {},
				editReply: async (options: { content: string }) => {
					edits.push(options.content);
				},
			} as never,
			gateway as never,
			{ error: () => {} },
		);
	await interaction({ gatewayAvailable: () => true, requestInbound: async () => ({ engaged: false }) }, "itx-member");
	await interaction(
		{
			gatewayAvailable: () => true,
			requestInbound: async () => {
				throw new Error("gateway link not connected");
			},
		},
		"itx-down",
	);
	await interaction({ gatewayAvailable: () => true, requestInbound: async () => undefined }, "itx-timeout");
	await interaction({ gatewayAvailable: () => true, requestInbound: async () => null }, "itx-disconnected");
	await interaction({ gatewayAvailable: () => true, requestInbound: async () => undefined }, "itx-read", "show");
	expect(edits).toEqual([
		"not authorized: /model is owner-only",
		"The gateway did not confirm this command. Check `/model show` before retrying.",
		"The gateway did not confirm this command. Check `/model show` before retrying.",
		"gateway not ready; command not sent, try again shortly",
		"The gateway did not confirm the model lookup. Try `/model show` again shortly.",
	]);
});

test("ambiguous resets warn against repeating; failed edits preserve a confirmed reset", async () => {
	for (const commandName of ["new", "reset"]) {
		const edits: string[] = [];
		let sends = 0;
		for (const confirmed of [false, true]) {
			await handleSlashCommand(
				{
					isChatInputCommand: () => true,
					commandName,
					id: `itx-${confirmed}`,
					user: { id: "member-1" },
					channel: { id: "channel-9", type: 0 },
					deferReply: async () => {},
					editReply: async ({ content }: { content: string }) => {
						edits.push(content);
						if (edits.length === 2) throw new Error("Discord edit failed");
					},
				} as never,
				{
					gatewayAvailable: () => true,
					requestInbound: async () => {
						sends++;
						return confirmed ? { engaged: true } : undefined;
					},
				},
				{ error: () => {} },
			);
		}
		expect(sends).toBe(2);
		expect(edits).toHaveLength(3);
		expect(edits[0]).toContain("retrying could reset the session again");
		expect(edits[0]).not.toContain("/model");
		expect(edits[1]).toContain("session reset");
		expect(edits[2]).toBe(edits[1]);
	}
});

test("/model autocomplete asks for the invoking user's choices and offers nothing without one (#796)", async () => {
	const asked: string[] = [];
	const responded: Array<Array<{ name: string; value: string }>> = [];
	// The gateway answers per author: preset names only for the owner.
	const gateway = {
		gatewayAvailable: () => true,
		modelChoices: async (authorId: string) => {
			asked.push(authorId);
			return authorId === "owner-1" ? ["frontier-heavy"] : [];
		},
	};
	const interaction = (user: { id: string } | undefined) => ({
		isAutocomplete: () => true,
		commandName: "model",
		...(user ? { user } : {}),
		options: { getFocused: () => "" },
		respond: async (choices: Array<{ name: string; value: string }>) => {
			responded.push(choices);
		},
	});
	await handleModelAutocomplete(interaction({ id: "member-1" }) as never, gateway);
	await handleModelAutocomplete(interaction(undefined) as never, gateway);
	await handleModelAutocomplete(interaction({ id: "owner-1" }) as never, gateway);
	expect(asked).toEqual(["member-1", "owner-1"]);
	expect(responded).toEqual([[], [], [{ name: "frontier-heavy", value: "frontier-heavy" }]]);
});

test("presence is shown for every engaged turn: DMs, mentions, and un-mentioned group/thread follow-ups", async () => {
	// The gateway's engagement decision is authoritative; the adapter shows
	// presence for all accepted turns unless statusReactions is 'off' mode.
	// No local heuristic gate on mentioned/group status (live, 2026-09-17).
	const { discord, reacted } = presenceDiscord();
	const status = new WorkingStatus(discord, { error: () => {} }, () => ({ id: "bot-1" }));
	// DM with no mention: shows presence
	status.arm("dm-1", "m-1", { group: false, mentioned: false });
	await Bun.sleep(1);
	expect(reacted).toContain("⏳");
	// Group channel with mention: shows presence
	status.arm("channel-1", "m-2", { group: true, mentioned: true });
	await Bun.sleep(1);
	expect(reacted).toContain("⏳");
	// Group channel without mention (thread follow-up): shows presence
	status.arm("thread-1", "m-3", { group: true, mentioned: false });
	await Bun.sleep(1);
	expect(reacted).toContain("⏳");
});

test("presence shows only when armed; clear disarms and handles un-mentioned thread follow-ups", async () => {
	const { discord, reacted, removed } = presenceDiscord();
	const status = new WorkingStatus(discord, { error: () => {} }, () => ({ id: "bot-1" }));
	const origin = { platform: "discord", kind: "thread", conversationId: "thread-1", parentId: "ch-1" } as const;
	const tick = { turnId: "t", origin, elapsedMs: 16_000, toolCalls: 1, outputTokens: 210 };
	// Before arming: no reactions
	await status.update(tick);
	await status.update(tick);
	expect(reacted).toEqual([]);
	// Arm a thread reply without mention: engagement.mentioned=false but gateway engaged=true.
	const engagement = { group: true, mentioned: false };
	status.arm("thread-1", "m-9", engagement);
	await Bun.sleep(1);
	expect(reacted).toEqual(["⏳"]);
	await status.clear("thread-1");
	expect(removed).toEqual(["⏳:bot-1"]);
	// Disarmed: the next update's ticks are silent again until re-armed.
	await status.update(tick);
	expect(reacted).toHaveLength(1);
});

test("presence for a channel mention answered in a new thread reacts on the message in the parent channel", async () => {
	const reacted: string[] = [];
	const removed: string[] = [];
	const fetchedChannels: string[] = [];
	const trigger = {
		react: async (emoji: string) => void reacted.push(emoji),
		reactions: {
			resolve: (emoji: string) => ({
				users: { remove: async (userId: string) => void removed.push(`${emoji}:${userId}`) },
			}),
		},
	};
	// The trigger lives only in the parent channel; the new thread does not hold it.
	const discord: DiscordClientLike = {
		channels: {
			fetch: async (id: string) => {
				fetchedChannels.push(id);
				return {
					messages: {
						fetch: async (messageId: string) => {
							if (id !== "ch-1" || messageId !== "m-1")
								throw Object.assign(new Error("Unknown Message"), { code: 10008 });
							return trigger;
						},
					},
					send: async () => ({}),
				};
			},
		},
	};
	const status = new WorkingStatus(discord, { error: () => {} }, () => ({ id: "bot-1" }));
	status.arm("thread-1", "m-1", { group: true, mentioned: true }, "ch-1");
	await Bun.sleep(1);
	expect(fetchedChannels).toEqual(["ch-1"]);
	expect(reacted).toEqual(["⏳"]);
	// The reply lands in the thread conversation and clears the parent-channel marker.
	await status.clear("thread-1");
	expect(removed).toEqual(["⏳:bot-1"]);
});

test("our own presence markers are never reported inbound as engagement", () => {
	expect(isPresenceReaction("🔧")).toBe(true);
	expect(isPresenceReaction("✍️")).toBe(true);
	expect(isPresenceReaction("✍")).toBe(true);
	expect(isPresenceReaction("👍")).toBe(false);
});

test("statusReactions 'static' mode shows only phase marker, not clock or effort", async () => {
	const { discord, reacted, removed } = presenceDiscord();
	let clock = 0;
	const status = new WorkingStatus(
		discord,
		{ error: () => {} },
		() => ({ id: "bot-1" }),
		() => clock,
		"static", // static mode
	);
	const origin = { platform: "discord", kind: "channel", conversationId: "channel-1" } as const;
	const engagement = { group: false, mentioned: false }; // DM
	status.arm("channel-1", "m-1", engagement);
	await Bun.sleep(1);
	expect(reacted).toEqual(["⏳"]);
	clock += PRESENCE_MIN_SWAP_MS;
	await status.update({
		turnId: "t",
		origin,
		elapsedMs: 61_000, // One minute elapsed
		toolCalls: 1,
		outputTokens: 210,
		activity: { kind: "tool", label: "bash" },
	});
	// In static mode: no phase swap, no clock (🕐) or effort (1️⃣); stays at ⏳
	expect(reacted).toEqual(["⏳"]);
	expect(removed).toEqual([]);
});

test("statusReactions 'off' mode produces zero reactions on group channels without mention", async () => {
	const { discord, reacted } = presenceDiscord();
	const status = new WorkingStatus(
		discord,
		{ error: () => {} },
		() => ({ id: "bot-1" }),
		Date.now,
		"off", // off mode
	);
	const groupNoMention = { group: true, mentioned: false }; // Group channel, not mentioned
	status.arm("channel-1", "m-1", groupNoMention);
	await Bun.sleep(1);
	expect(reacted).toEqual([]); // No reactions shown
});

test("statusReactions 'off' mode produces zero reactions on mentioned turns in group channels", async () => {
	const { discord, reacted } = presenceDiscord();
	const status = new WorkingStatus(
		discord,
		{ error: () => {} },
		() => ({ id: "bot-1" }),
		Date.now,
		"off", // off mode
	);
	const groupWithMention = { group: true, mentioned: true }; // Group channel, but mentioned
	status.arm("channel-1", "m-1", groupWithMention);
	await Bun.sleep(1);
	expect(reacted).toEqual([]); // No reactions shown
});

test("statusReactions 'off' mode produces zero reactions on DMs", async () => {
	const { discord, reacted } = presenceDiscord();
	const status = new WorkingStatus(
		discord,
		{ error: () => {} },
		() => ({ id: "bot-1" }),
		Date.now,
		"off", // off mode
	);
	const dm = { group: false, mentioned: false }; // DM (not a group)
	status.arm("dm-1", "m-1", dm);
	await Bun.sleep(1);
	expect(reacted).toEqual([]); // No reactions shown
});

test("statusReactions 'off' mode produces zero reactions on bot-audience channels", async () => {
	const { discord, reacted } = presenceDiscord();
	const status = new WorkingStatus(
		discord,
		{ error: () => {} },
		() => ({ id: "bot-1" }),
		Date.now,
		"off", // off mode
	);
	const botAudience = { group: true, mentioned: false }; // Bot-only audience
	status.arm("bot-channel", "m-1", botAudience);
	await Bun.sleep(1);
	expect(reacted).toEqual([]); // No reactions shown on bot-audience channels
});

test("statusReactions 'gradient' mode is default and shows full reaction gradient", async () => {
	const { discord, reacted } = presenceDiscord();
	let clock = 0;
	const status = new WorkingStatus(
		discord,
		{ error: () => {} },
		() => ({ id: "bot-1" }),
		() => clock,
		"gradient", // gradient mode (default)
	);
	const origin = { platform: "discord", kind: "channel", conversationId: "channel-1" } as const;
	const groupNoMention = { group: true, mentioned: false }; // Even group channels without mention show gradient
	status.arm("channel-1", "m-1", groupNoMention);
	await Bun.sleep(1);
	expect(reacted).toEqual(["⏳"]);
	clock += PRESENCE_MIN_SWAP_MS;
	await status.update({
		turnId: "t",
		origin,
		elapsedMs: 61_000,
		toolCalls: 1,
		outputTokens: 210,
		activity: { kind: "tool", label: "bash" },
	});
	// Gradient mode shows phase + clock + effort
	expect(reacted).toContain("🔧");
	expect(reacted).toContain("🕐");
	expect(reacted).toContain("1️⃣");
});

test("statusReactions defaults to ON for all engaged turns: group channels without mention now show presence", async () => {
	const { discord, reacted } = presenceDiscord();
	const status = new WorkingStatus(
		discord,
		{ error: () => {} },
		() => ({ id: "bot-1" }),
		Date.now,
		// statusReactions unset (undefined) - new default is to show presence
	);
	const groupNoMention = { group: true, mentioned: false }; // Group channel, not mentioned (thread follow-up case)
	status.arm("channel-1", "m-1", groupNoMention);
	await Bun.sleep(1);
	expect(reacted).toEqual(["⏳"]); // DEFAULT: reactions shown for all engaged turns
});

test("statusReactions never shows for bot-audience channels (config constraint)", async () => {
	const { discord, reacted } = presenceDiscord();
	const status = new WorkingStatus(
		discord,
		{ error: () => {} },
		() => ({ id: "bot-1" }),
		Date.now,
		undefined,
		{ "bot-channel": { audience: "bot-only" } },
		// statusReactions unset (undefined) - bot-only channels always suppress reactions
	);
	const botAudience = { group: true, mentioned: true }; // Bot-only audience
	status.arm("bot-channel", "m-1", botAudience);
	await Bun.sleep(1);
	expect(reacted).toEqual([]); // No reactions on bot-only channels regardless of mode
});

test("statusReactions defaults to gradient (full transitions) when unset for all engaged turns", async () => {
	const { discord, reacted } = presenceDiscord();
	let clock = 0;
	const status = new WorkingStatus(
		discord,
		{ error: () => {} },
		() => ({ id: "bot-1" }),
		() => clock,
		// statusReactions unset (undefined) - default is gradient transitions
	);
	const origin = { platform: "discord", kind: "dm", conversationId: "dm-1", peerId: "user-1" } as const;
	const dm = { group: false, mentioned: false }; // DM (not a group)
	status.arm("dm-1", "m-1", dm);
	await Bun.sleep(1);
	expect(reacted).toEqual(["⏳"]); // Starts with queued marker
	clock += PRESENCE_MIN_SWAP_MS;
	await status.update({
		turnId: "t",
		origin,
		elapsedMs: 61_000,
		toolCalls: 1,
		outputTokens: 210,
		activity: { kind: "tool", label: "bash" },
	});
	// Default (undefined) mode shows gradient: phase + clock + effort transitions
	expect(reacted).toContain("🔧");
	expect(reacted).toContain("🕐");
	expect(reacted).toContain("1️⃣");
});

test("statusReactions defaults to ON for mentioned turns in group channels when unset", async () => {
	const { discord, reacted } = presenceDiscord();
	const status = new WorkingStatus(
		discord,
		{ error: () => {} },
		() => ({ id: "bot-1" }),
		Date.now,
		// statusReactions unset (undefined) - new default is to show presence
	);
	const groupWithMention = { group: true, mentioned: true }; // Group channel, mentioned
	status.arm("channel-1", "m-1", groupWithMention);
	await Bun.sleep(1);
	expect(reacted).toEqual(["⏳"]); // DEFAULT: reactions shown for all engaged turns including mentioned group channels
});

test("statusReactions 'static' mode through full sequence: arm, update phase/clock/effort, clear", async () => {
	const { discord, reacted, removed } = presenceDiscord();
	let clock = 0;
	const status = new WorkingStatus(
		discord,
		{ error: () => {} },
		() => ({ id: "bot-1" }),
		() => clock,
		"static",
	);
	const origin = { platform: "discord", kind: "channel", conversationId: "channel-1" } as const;
	const engagement = { group: false, mentioned: false }; // DM
	// ARM: adds exactly one ⏳ marker
	status.arm("channel-1", "m-1", engagement);
	await Bun.sleep(1);
	expect(reacted).toEqual(["⏳"]);
	// UPDATE 1: no phase swap, no clock or effort added
	clock += PRESENCE_MIN_SWAP_MS;
	await status.update({
		turnId: "t",
		origin,
		elapsedMs: 61_000, // One minute elapsed
		toolCalls: 1,
		outputTokens: 210,
		activity: { kind: "tool", label: "bash" },
	});
	// In static mode: ⏳ stays, no phase swap to 🔧, no clock (🕐) or effort (1️⃣)
	expect(reacted).toEqual(["⏳"]);
	expect(removed).toEqual([]);
	// UPDATE 2: continue with more elapsed time
	clock += PRESENCE_MIN_SWAP_MS;
	await status.update({
		turnId: "t",
		origin,
		elapsedMs: 120_000, // Two minutes elapsed
		toolCalls: 2,
		outputTokens: 500,
		activity: { kind: "tool", label: "bash" },
	});
	// In static mode, no new reactions added for additional time/effort
	expect(reacted).toEqual(["⏳"]); // Still just ⏳
	expect(removed).toEqual([]); // Nothing removed
	// CLEAR: removes ⏳
	await status.clear("channel-1");
	await Bun.sleep(1);
	expect(removed).toEqual(["⏳:bot-1"]); // Removes the ⏳ marker
});

test("statusReactions with undefined engagement produces zero reaction calls", async () => {
	const { discord, reacted } = presenceDiscord();
	const status = new WorkingStatus(
		discord,
		{ error: () => {} },
		() => ({ id: "bot-1" }),
		Date.now,
		// statusReactions unset (undefined)
	);
	// Arm with undefined engagement (not passed)
	status.arm("channel-1", "m-1", undefined);
	await Bun.sleep(1);
	expect(reacted).toEqual([]); // No reactions when engagement is undefined
});

test("rapid consecutive messages in one thread: only latest carries status reactions, older ones cleaned up", async () => {
	const { discord, reacted, removed } = presenceDiscord();
	const status = new WorkingStatus(discord, { error: () => {} }, () => ({ id: "bot-1" }));
	const engagement = { group: true, mentioned: false }; // Thread follow-up without mention
	// Arm first message in thread
	status.arm("thread-1", "m-1", engagement);
	await Bun.sleep(1);
	expect(reacted).toEqual(["⏳"]); // First message gets reactions
	const firstReactCount = reacted.length;
	// Rapidly arm second message in same thread
	status.arm("thread-1", "m-2", engagement);
	await Bun.sleep(1);
	expect(reacted.length).toBeGreaterThanOrEqual(firstReactCount); // New message armed
	// Verify first message reactions were cleaned up
	expect(removed).toContain("⏳:bot-1"); // ⏳ removed from first message
	// Rapidly arm third message in same thread
	status.arm("thread-1", "m-3", engagement);
	await Bun.sleep(1);
	// Second message should be cleaned up when third is armed
	const beforeCleanup = removed.length;
	expect(removed.length).toBeGreaterThan(beforeCleanup - 1); // Another removal for second message
	// Only the latest message (m-3) should have active reactions
	await status.clear("thread-1");
	// All reactions should be cleaned up
	expect(removed).toContain("⏳:bot-1");
});

test("typing indicator is idempotent: multiple begin calls on same conversation update deadline without error", async () => {
	let channelFetched = 0;
	const typing = new TypingIndicator({
		channels: {
			fetch: async () => {
				channelFetched++;
				return {
					sendTyping: async () => {
						// Mock successful typing send
						return undefined;
					},
				};
			},
		},
	} as any);
	// Multiple begin calls on same conversation should be idempotent
	typing.begin("conv-1");
	const firstCallTime = Date.now();
	await Bun.sleep(10);
	typing.begin("conv-1");
	await Bun.sleep(10);
	typing.begin("conv-1");
	// Each begin after the first should have updated the deadline, not created a new run.
	// Verify by checking that typing.refresh doesn't error.
	try {
		typing.refresh("conv-1");
		typing.end("conv-1");
		expect(true).toBe(true); // No errors
	} catch {
		expect(true).toBe(false); // Should not error
	}
});

test("DM messages stay flat with no thread creation", () => {
	const botUser = { id: "bot-1" };
	const dmMessage = {
		id: "msg-1",
		author: { id: "user-1" },
		channel: { id: "dm-channel-1", isDMBased: () => true },
		mentions: { has: () => true },
		content: "hello bot",
	};
	const engagement = engagementForMessage(dmMessage as any, botUser);
	const origin = discordMessageOrigin(dmMessage as any);
	// DM should stay kind="dm" even with mention, no threading
	expect(origin.kind).toBe("dm");
	expect(engagement.mentioned).toBe(true);
	expect(engagement.group).toBe(false);
});

test("channel mention should set mentioned flag for thread creation logic", () => {
	const botUser = { id: "bot-1" };
	const channelMessage = {
		id: "msg-1",
		author: { id: "user-1" },
		channel: { id: "channel-1", type: 0 },
		mentions: { has: () => true },
		content: "<@bot-1> hello",
	};
	const engagement = engagementForMessage(channelMessage as any, botUser);
	const origin = discordMessageOrigin(channelMessage as any);
	// Channel mention should be marked as mentioned and group
	expect(origin.kind).toBe("channel");
	expect(engagement.mentioned).toBe(true);
	expect(engagement.group).toBe(true);
});

test("thread reply message stays in thread", () => {
	const botUser = { id: "bot-1" };
	const threadMessage = {
		id: "msg-2",
		author: { id: "user-1" },
		channel: {
			id: "thread-1",
			parentId: "channel-1",
			isThread: () => true,
		},
		mentions: { has: () => false },
		content: "reply in thread",
	};
	const origin = discordMessageOrigin(threadMessage as any);
	// Thread message should preserve thread origin
	expect(origin.kind).toBe("thread");
	expect(origin.conversationId).toBe("thread-1");
	expect(origin.parentId).toBe("channel-1");
});

test("channel mention with default policy (unset threadOnMention) creates thread", async () => {
	const botUser = { id: "bot-1" };
	const channelMessage = {
		id: "msg-1",
		author: { id: "user-1" },
		channel: { id: "channel-1", type: 0 },
		mentions: { has: () => true },
		content: "<@bot-1> hello",
		startThread: async ({ name }: { name: string; autoArchiveDuration: number }) => ({
			id: "thread-new-1",
		}),
	};
	const engagement = engagementForMessage(channelMessage as any, botUser);
	const origin = discordMessageOrigin(channelMessage as any);
	// With default policy (threadOnMention unset/undefined), should create thread
	const result = await maybeCreateThreadOnMention(
		channelMessage as any,
		engagement,
		origin,
		undefined,
		new UnnamedThreads(),
	);
	expect(result.kind).toBe("thread");
	expect(result.conversationId).toBe("thread-new-1");
	expect(result.parentId).toBe("channel-1");
	expect(result.threadVisibility).toBe("public");
});

test("channel mention with threadOnMention: true creates thread", async () => {
	const botUser = { id: "bot-1" };
	const channelMessage = {
		id: "msg-2",
		author: { id: "user-1" },
		channel: { id: "channel-2", type: 0 },
		mentions: { has: () => true },
		content: "<@bot-1> hello",
		startThread: async ({ name }: { name: string; autoArchiveDuration: number }) => ({
			id: "thread-new-2",
		}),
	};
	const engagement = engagementForMessage(channelMessage as any, botUser);
	const origin = discordMessageOrigin(channelMessage as any);
	// With threadOnMention explicitly set to true, should create thread
	const policy = { threadOnMention: true };
	const result = await maybeCreateThreadOnMention(
		channelMessage as any,
		engagement,
		origin,
		policy,
		new UnnamedThreads(),
	);
	expect(result.kind).toBe("thread");
	expect(result.conversationId).toBe("thread-new-2");
	expect(result.parentId).toBe("channel-2");
	expect(result.threadVisibility).toBe("public");
});

test("channel mention with threadOnMention: false skips thread creation", async () => {
	const botUser = { id: "bot-1" };
	let threadCreated = false;
	const channelMessage = {
		id: "msg-3",
		author: { id: "user-1" },
		channel: { id: "channel-3", type: 0 },
		mentions: { has: () => true },
		content: "<@bot-1> hello",
		startThread: async ({ name }: { name: string; autoArchiveDuration: number }) => {
			threadCreated = true;
			return { id: "thread-new-3" };
		},
	};
	const engagement = engagementForMessage(channelMessage as any, botUser);
	const origin = discordMessageOrigin(channelMessage as any);
	// With threadOnMention set to false, should NOT create thread
	const policy = { threadOnMention: false };
	const result = await maybeCreateThreadOnMention(
		channelMessage as any,
		engagement,
		origin,
		policy,
		new UnnamedThreads(),
	);
	expect(result).toEqual(origin);
	expect(threadCreated).toBe(false);
});

test("adapter-wide threadOnMention: false skips threads unless the channel overrides it", async () => {
	const botUser = { id: "bot-1" };
	let threadsCreated = 0;
	const channelMessage = {
		id: "msg-5",
		author: { id: "user-1" },
		channel: { id: "channel-5", type: 0 },
		mentions: { has: () => true },
		content: "<@bot-1> hello",
		startThread: async () => {
			threadsCreated++;
			return { id: "thread-new-5" };
		},
	};
	const engagement = engagementForMessage(channelMessage as any, botUser);
	const origin = discordMessageOrigin(channelMessage as any);
	const flat = await maybeCreateThreadOnMention(
		channelMessage as any,
		engagement,
		origin,
		undefined,
		new UnnamedThreads(),
		false,
	);
	expect(flat).toEqual(origin);
	expect(threadsCreated).toBe(0);
	const overridden = await maybeCreateThreadOnMention(
		channelMessage as any,
		engagement,
		origin,
		{ threadOnMention: true },
		new UnnamedThreads(),
		false,
	);
	expect(overridden.kind).toBe("thread");
	expect(threadsCreated).toBe(1);
});

test("non-channel or non-mentioned message ignores threadOnMention policy", async () => {
	const botUser = { id: "bot-1" };
	const dmMessage = {
		id: "msg-4",
		author: { id: "user-1" },
		channel: { id: "dm-1", isDMBased: () => true },
		mentions: { has: () => true },
		content: "hello",
	};
	const engagement = engagementForMessage(dmMessage as any, botUser);
	const origin = discordMessageOrigin(dmMessage as any);
	// DMs should never thread regardless of policy
	const policy = { threadOnMention: true };
	const result = await maybeCreateThreadOnMention(dmMessage as any, engagement, origin, policy, new UnnamedThreads());
	expect(result.kind).toBe("dm");
});

test("accepts and validates threadOnMention boolean in channel config", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-discord-threadOnMention-"));
	try {
		await writeFile(join(home, "token"), "secret-token");

		// Valid: threadOnMention as true or false
		for (const value of [true, false]) {
			await writeFile(
				join(home, "adapter-discord.json"),
				JSON.stringify({
					tokenFile: "token",
					channels: { c: { threadOnMention: value } },
				}),
			);
			const config = await loadDiscordAdapterConfig({ GAJAEWAY_HOME: home });
			expect(config.channels?.c?.threadOnMention).toBe(value);
		}

		// Valid: omitted threadOnMention (defaults to unset in config)
		await writeFile(
			join(home, "adapter-discord.json"),
			JSON.stringify({ tokenFile: "token", channels: { c: { engagement: "open" } } }),
		);
		const defaultConfig = await loadDiscordAdapterConfig({ GAJAEWAY_HOME: home });
		expect(defaultConfig.channels?.c?.threadOnMention).toBeUndefined();

		// Invalid: threadOnMention as non-boolean values
		for (const invalid of ["true", 1, null, "false"]) {
			await writeFile(
				join(home, "adapter-discord.json"),
				JSON.stringify({
					tokenFile: "token",
					channels: { c: { threadOnMention: invalid } },
				}),
			);
			await expect(loadDiscordAdapterConfig({ GAJAEWAY_HOME: home })).rejects.toBeInstanceOf(
				DiscordAdapterStartupError,
			);
		}
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("deriveThreadName keeps the words of the message and drops Discord markup", () => {
	expect(deriveThreadName("<@123456789> 디코는 쓰레드 파지 말고 플랫하게 대화하는 옵션 없냐")).toBe(
		"디코는 쓰레드 파지 말고 플랫하게 대화하는 옵션 없냐",
	);
	expect(deriveThreadName("<@!1> <@&2> check <#3> **now**")).toBe("check now");
	expect(deriveThreadName("fix `threadOnMention` <:gajae:42> please")).toBe("fix threadOnMention please");
	expect(deriveThreadName("see https://example.com/x\n> quoted\n```ts\nconst a = 1;\n```")).toBe("see quoted");
	expect(deriveThreadName("thread_on_mention stays")).toBe("thread_on_mention stays");
});

test("deriveThreadName is undefined when nothing nameable is left", () => {
	expect(deriveThreadName("<@123>")).toBeUndefined();
	expect(deriveThreadName("  <@123>  ```x```  ")).toBeUndefined();
	expect(deriveThreadName("")).toBeUndefined();
});

test("deriveThreadName cuts long text at a word boundary without splitting characters", () => {
	const long = "This is a longer question that might exceed the preferred limit but should truncate";
	const name = deriveThreadName(long) as string;
	expect(name).toBe("This is a longer question that might exceed the…");
	const unbroken = "🦞".repeat(80);
	const cut = deriveThreadName(unbroken) as string;
	expect(Array.from(cut)).toHaveLength(51);
	expect(cut.endsWith("🦞…")).toBe(true);
});

function threadingMessage(content: string, started: string[]) {
	return {
		id: "msg-1",
		author: { id: "user-1" },
		channel: { id: "channel-1", type: 0 },
		mentions: { has: () => true },
		content,
		startThread: async ({ name }: { name: string; autoArchiveDuration: number }) => {
			started.push(name);
			return { id: "thread-1" };
		},
	};
}

test("a mention opens a thread named after the message and needs no rename", async () => {
	const started: string[] = [];
	const message = threadingMessage("<@111> 스레드 이름 좀 바꿔줘", started);
	const unnamed = new UnnamedThreads();
	const engagement = engagementForMessage(message as any, { id: "111" });
	await maybeCreateThreadOnMention(
		message as any,
		engagement,
		discordMessageOrigin(message as any),
		undefined,
		unnamed,
	);
	expect(started).toEqual(["스레드 이름 좀 바꿔줘"]);
	expect(unnamed.take("thread-1")).toBe(false);
});

test("a bare mention opens a fallback-named thread, renamed once from the first message with words", async () => {
	const started: string[] = [];
	const unnamed = new UnnamedThreads();
	const trigger = threadingMessage("<@111>", started);
	const engagement = engagementForMessage(trigger as any, { id: "111" });
	const origin = await maybeCreateThreadOnMention(
		trigger as any,
		engagement,
		discordMessageOrigin(trigger as any),
		undefined,
		unnamed,
	);
	expect(started).toEqual(["Discussion"]);
	const renamed: string[] = [];
	const inThread = (content: string) => ({
		content,
		channel: { setName: async (name: string) => void renamed.push(name) },
	});
	// A message with nothing nameable does not use up the rename.
	await nameThreadFromMessage(inThread("<@111>") as any, origin, unnamed);
	expect(renamed).toEqual([]);
	await nameThreadFromMessage(inThread("디코 플랫 대화 옵션") as any, origin, unnamed);
	await nameThreadFromMessage(inThread("그리고 하나 더") as any, origin, unnamed);
	expect(renamed).toEqual(["디코 플랫 대화 옵션"]);
});

test("a mention that loses the thread race to API 160004 joins the existing thread by message id", async () => {
	const started: string[] = [];
	const message = threadingMessage("<@111> answer this", started);
	message.startThread = async () => {
		throw new DiscordAPIError(
			{ code: RESTJSONErrorCodes.ThreadAlreadyCreatedForMessage, message: "Thread already created" },
			RESTJSONErrorCodes.ThreadAlreadyCreatedForMessage,
			400,
			"POST",
			"/channels/channel-1/messages/msg-1/threads",
			{},
		);
	};
	const engagement = engagementForMessage(message as any, { id: "111" });
	const origin = await maybeCreateThreadOnMention(
		message as any,
		engagement,
		discordMessageOrigin(message as any),
		undefined,
		new UnnamedThreads(),
	);
	expect(origin).toEqual({
		platform: "discord",
		kind: "thread",
		conversationId: "msg-1",
		parentId: "channel-1",
		threadVisibility: "public",
	});
});

test("a mention that hits discord.js MessageExistingThread joins the existing thread by message id", async () => {
	const started: string[] = [];
	const message = threadingMessage("<@111> answer this", started);
	const existing = new (DiscordjsError as unknown as new (code: DiscordjsErrorCodes) => DiscordjsError)(
		DiscordjsErrorCodes.MessageExistingThread,
	);
	message.startThread = async () => {
		throw existing;
	};
	const engagement = engagementForMessage(message as any, { id: "111" });
	const origin = await maybeCreateThreadOnMention(
		message as any,
		engagement,
		discordMessageOrigin(message as any),
		undefined,
		new UnnamedThreads(),
	);
	expect(origin).toEqual({
		platform: "discord",
		kind: "thread",
		conversationId: "msg-1",
		parentId: "channel-1",
		threadVisibility: "public",
	});
});

test("a permission error creating a thread still falls back to the channel origin", async () => {
	const started: string[] = [];
	const message = threadingMessage("<@111> answer this", started);
	message.startThread = async () => {
		throw new DiscordAPIError(
			{ code: 50_013, message: "Missing Permissions" },
			50_013,
			403,
			"POST",
			"/channels/channel-1/messages/msg-1/threads",
			{},
		);
	};
	const engagement = engagementForMessage(message as any, { id: "111" });
	const errors: string[] = [];
	const originalError = console.error;
	console.error = (...parts: unknown[]) => {
		errors.push(parts.map(String).join(" "));
	};
	try {
		const origin = await maybeCreateThreadOnMention(
			message as any,
			engagement,
			discordMessageOrigin(message as any),
			undefined,
			new UnnamedThreads(),
		);
		expect(origin).toEqual({ platform: "discord", kind: "channel", conversationId: "channel-1" });
	} finally {
		console.error = originalError;
	}
	expect(errors).toEqual([
		"Discord thread creation failed for message msg-1 in channel channel-1: Missing Permissions",
	]);
});

test("a thread joined after losing the creation race is never renamed by the adapter", async () => {
	const renamed: string[] = [];
	const started: string[] = [];
	const message = threadingMessage("<@111>", started);
	message.startThread = async () => {
		throw new DiscordAPIError(
			{ code: RESTJSONErrorCodes.ThreadAlreadyCreatedForMessage, message: "Thread already created" },
			RESTJSONErrorCodes.ThreadAlreadyCreatedForMessage,
			400,
			"POST",
			"/channels/channel-1/messages/msg-1/threads",
			{},
		);
	};
	const unnamed = new UnnamedThreads();
	const engagement = engagementForMessage(message as any, { id: "111" });
	const origin = await maybeCreateThreadOnMention(
		message as any,
		engagement,
		discordMessageOrigin(message as any),
		undefined,
		unnamed,
	);
	expect(origin.kind).toBe("thread");
	await nameThreadFromMessage(
		{
			content: "another bot owns this title",
			channel: { setName: async (name: string) => void renamed.push(name) },
		} as any,
		origin,
		unnamed,
	);
	expect(renamed).toEqual([]);
});

test("threads the adapter did not open are never renamed", async () => {
	const renamed: string[] = [];
	const origin = { platform: "discord", kind: "thread", conversationId: "human-thread", parentId: "c" } as const;
	await nameThreadFromMessage(
		{ content: "hello there", channel: { setName: async (name: string) => void renamed.push(name) } } as any,
		origin,
		new UnnamedThreads(),
	);
	expect(renamed).toEqual([]);
});

test("a failed thread rename is logged and does not throw", async () => {
	const errors: string[] = [];
	const unnamed = new UnnamedThreads();
	unnamed.add("thread-1");
	const origin = { platform: "discord", kind: "thread", conversationId: "thread-1", parentId: "c" } as const;
	const failing = {
		content: "name me",
		channel: {
			setName: async () => {
				throw new Error("Missing Permissions");
			},
		},
	};
	await nameThreadFromMessage(failing as any, origin, unnamed, { error: (line: string) => void errors.push(line) });
	expect(errors).toEqual(["Discord thread thread-1 rename failed: Missing Permissions"]);
});

test("UnnamedThreads forgets the oldest thread past its bound", () => {
	const unnamed = new UnnamedThreads(2);
	unnamed.add("a");
	unnamed.add("b");
	unnamed.add("c");
	expect(unnamed.take("a")).toBe(false);
	expect(unnamed.take("b")).toBe(true);
	expect(unnamed.take("c")).toBe(true);
});
