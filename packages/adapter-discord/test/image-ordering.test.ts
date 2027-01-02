import { afterEach, expect, spyOn, test } from "bun:test";
import { Buffer } from "node:buffer";
import { mkdir, mkdtemp, readFile, rename, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { ImagePreparationBudgetError } from "@gajae-gateway/images";
import { originKey, ProtocolError } from "@gajae-gateway/protocol";
import { GajaewayClient } from "@gajae-gateway/sdk";
import { Client } from "discord.js";
import { DiscordImagePreparationError, imageSourceIdentity } from "../src/attachments";
import {
	IMAGE_REPLAY_RETENTION_MS,
	ImageOutbox,
	ImageOutboxCapacityError,
	ImageOutboxClosedError,
	type PendingImage,
} from "../src/image-outbox";
import { decideInbound, type ImageOutcome, ReconnectingGateway, startDiscordAdapter } from "../src/main";
import {
	loadRecoveryCursors,
	RECOVERY_DECLINED_ACKNOWLEDGED_CAP,
	RECOVERY_RETRY_BASE_MS,
	RECOVERY_RETRY_MAX_MS,
	saveRecoveryCursors,
	snowflakeFromTimestamp,
	snowflakeIsAfter,
} from "../src/recovery";

const bot = { id: "bot" };
const image = { data: "AQID", mimeType: "image/jpeg" as const };
// The same valid PNG fixture the other adapter image tests download.
const png = Uint8Array.from(
	Buffer.from(
		"iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEklEQVR4nGP4z8DAAMIM/4EAAB/uBfsL2WiLAAAAAElFTkSuQmCC",
		"base64",
	),
);
const emptyCursors = () => ({
	recoveredThrough: {},
	quarantined: {},
	knownDms: {},
	attempts: {},
	acknowledged: {},
	deadLetters: [],
	deadLetterDigest: {},
	sequence: 0,
	gatewayDbIdentity: "test-db",
});

function imageRequest(id: string, channelId: string) {
	return {
		messageId: id,
		text: "describe this\n[image · photo.png]",
		images: [image],
		origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
		engagement: { mentioned: false, group: false, authorId: "human" },
	};
}

function dmMessage(id: string, channelId: string, withImage = false) {
	return {
		id,
		content: withImage ? "describe this" : "later text",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, isDMBased: () => true },
		attachments: withImage
			? [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }]
			: [],
	};
}

/**
 * discord.js fetches one message by bare id or by `{ message, force }`. Test doubles accept
 * both so a forced verification fetch and a history page can share one fake.
 */
const singleFetchId = (query: unknown): string | undefined =>
	typeof query === "string" ? query : (query as { message?: string } | undefined)?.message;
const historyAfter = (query: unknown): string | undefined =>
	typeof query === "string" ? undefined : (query as { after?: string } | undefined)?.after;

function deferred() {
	let release!: () => void;
	const promise = new Promise<void>((resolve) => {
		release = resolve;
	});
	return { promise, release };
}

async function bounded<T>(promise: Promise<T>, ms = 8_000): Promise<T> {
	return Promise.race([
		promise,
		delay(ms).then(() => {
			throw new Error("Timed out waiting for ingress progress");
		}),
	]);
}

async function eventually(predicate: () => boolean, ms = 8_000) {
	const deadline = Date.now() + ms;
	while (!predicate() && Date.now() < deadline) await delay(25);
	expect(predicate()).toBe(true);
}

async function eventuallyAsync(predicate: () => Promise<boolean>, ms = 8_000) {
	const deadline = Date.now() + ms;
	let settled = await predicate();
	while (!settled && Date.now() < deadline) {
		await delay(25);
		settled = await predicate();
	}
	expect(settled).toBe(true);
}

function trackTimers() {
	const realSetTimeout = globalThis.setTimeout;
	const timers: ReturnType<typeof setTimeout>[] = [];
	const spy = spyOn(globalThis, "setTimeout").mockImplementation(((...args: Parameters<typeof setTimeout>) => {
		const timer = realSetTimeout(...args);
		timer.unref?.();
		timers.push(timer);
		return timer;
	}) as typeof setTimeout);
	return () => {
		for (const timer of timers) clearTimeout(timer);
		spy.mockRestore();
	};
}

const adapters: ReconnectingGateway[] = [];

afterEach(() => {
	for (const adapter of adapters.splice(0)) adapter.dispose();
});

function gateway(
	cursorPath: string,
	fetchChannel: (id: string) => Promise<unknown>,
	requests: Array<{ verb: string; params: any }>,
	channels: Record<string, { engagement: string; threadOnMention?: boolean }> = {},
	requestImpl?: (verb: string, params: unknown) => Promise<unknown>,
	prepareImpl?: () => Promise<{ images: Array<{ data: string; mimeType: "image/jpeg" }>; notice: string }>,
	withClient = true,
	socketPath = "unused-socket",
	sleepImpl: (ms: number) => Promise<void> = async () => {},
	preflightImpl?: (params: unknown) => Promise<unknown> | unknown,
	saveCursorsImpl?: (path: string, state: Parameters<typeof saveRecoveryCursors>[1]) => Promise<void>,
	capabilities?: readonly string[],
) {
	const adapter = new ReconnectingGateway(
		socketPath,
		{ channels: { fetch: fetchChannel } } as never,
		{ token: "unused", tokenFile: "unused", configPath: "unused", channels } as never,
		undefined,
		undefined,
		cursorPath,
		() => bot,
		withClient
			? ({
					...(capabilities ? { negotiatedCapabilities: capabilities } : {}),
					request: async (verb: string, params: unknown) => {
						// Read-only engagement probes are infrastructure, not sends.
						if (verb === "chat.preflight") return preflightImpl ? await preflightImpl(params) : { engaged: true };
						if (verb !== "gateway.status") requests.push({ verb, params });
						if (!requestImpl && verb === "gateway.status") return { database: { identity: "test-db" } };
						return requestImpl ? requestImpl(verb, params) : { engaged: false, turnId: null };
					},
				} as never)
			: undefined,
		sleepImpl,
		undefined,
		undefined,
		prepareImpl ?? (async () => ({ images: [image], notice: "" })),
		undefined,
		saveCursorsImpl,
	);
	adapters.push(adapter);
	return adapter;
}

/** Every delay `scheduleImageRetry`/`scheduleRecoveryRetry` can arm. */
const RETRY_BACKOFF_MS = new Set(
	Array.from({ length: 7 }, (_, index) => Math.min(RECOVERY_RETRY_MAX_MS, RECOVERY_RETRY_BASE_MS * 2 ** index)),
);

/**
 * Hold the timers the adapter arms with the recovery backoff so the test fires the armed
 * retry path itself. Every backoff-schedule timer is cleared and cancelled again at
 * teardown, so neither a wall-clock delay nor a leaked pass can decide the assertion.
 * Product sleeps on these paths are injected no-ops, so nothing awaited is held.
 */
function holdRetryTimers() {
	const realSetTimeout = globalThis.setTimeout;
	const handles: ReturnType<typeof setTimeout>[] = [];
	const armed: Array<{ delay: number; fire: () => void }> = [];
	const spy = spyOn(globalThis, "setTimeout").mockImplementation(((...args: Parameters<typeof setTimeout>) => {
		const timer = realSetTimeout(...args);
		timer.unref?.();
		const delay = typeof args[1] === "number" ? args[1] : 0;
		// Only the recovery backoff schedule is held; other product timers keep their
		// schedule, and the runner's own test timeout stays intact.
		if (!RETRY_BACKOFF_MS.has(delay)) return timer;
		handles.push(timer);
		clearTimeout(timer);
		armed.push({
			delay,
			fire: () => (args[0] as unknown as (...rest: unknown[]) => void)(...args.slice(2)),
		});
		return timer;
	}) as typeof setTimeout);
	return {
		/** One entry per retry timer armed at the backoff floor (the first re-arm). */
		retries: () => armed.filter((entry) => entry.delay === RECOVERY_RETRY_BASE_MS),
		cleanup() {
			for (const handle of handles) clearTimeout(handle);
			spy.mockRestore();
		},
	};
}

/** Capture every recovery pass this adapter starts so a fired retry can be joined. */
function trackRecoveryPasses(adapter: ReconnectingGateway) {
	const passes: Array<Promise<void>> = [];
	const seam = adapter as unknown as { recoverMissedMessages(): Promise<void> };
	const real = seam.recoverMissedMessages.bind(adapter);
	seam.recoverMissedMessages = () => {
		const pass = real();
		passes.push(pass);
		return pass;
	};
	return {
		passes,
		restore() {
			seam.recoverMissedMessages = real;
		},
	};
}

/**
 * Capture the closure each scheduled retry will run, so its outcome can be awaited. The
 * fired timer invokes that closure synchronously before it yields, which makes the captured
 * promise the authoritative completion of the armed path.
 */
function trackScheduledRetries(adapter: ReconnectingGateway) {
	const outcomes = new Map<string, Promise<ImageOutcome>>();
	const seam = adapter as unknown as {
		scheduleImageRetry(id: string, channelId: string, retry: () => Promise<ImageOutcome>): void;
	};
	const real = seam.scheduleImageRetry.bind(adapter);
	seam.scheduleImageRetry = (id, channelId, retry) =>
		real(id, channelId, () => {
			const outcome = retry();
			outcomes.set(id, outcome);
			return outcome;
		});
	return {
		outcomes,
		restore() {
			seam.scheduleImageRetry = real;
		},
	};
}

/** A live DM text message as discord.js would hand it to `messageCreate`. */
function liveDmText(id: string, channelId: string, content: string) {
	return {
		id,
		content,
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, isDMBased: () => true },
		attachments: [],
	};
}

/** A live guild text message as discord.js would hand it to `messageCreate`. */
function liveGuildText(id: string, channelId: string, content: string) {
	return {
		id,
		content,
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [],
	};
}

/** A native image message the adapter itself admitted as live thread ingress. */
function liveThreadImage(id: string, threadId: string, parentId: string) {
	return {
		id,
		content: "what is in this one?",
		author: { id: "human", username: "human", bot: false },
		channel: {
			id: threadId,
			parentId,
			type: 11,
			isDMBased: () => false,
			isThread: () => true,
		},
		attachments: [
			{
				name: "photo.png",
				contentType: "image/png",
				url: "https://cdn.discordapp.com/attachments/1/2/thread-photo.png",
			},
		],
	};
}

/** A durable image admitted in a parent channel whose acknowledged turn targets the thread. */
function threadImageRequest(id: string, threadId: string, parentId: string) {
	return {
		messageId: id,
		text: "from the parent channel\n[image · photo.png]",
		images: [image],
		origin: {
			platform: "discord",
			kind: "thread",
			conversationId: threadId,
			parentId,
			threadVisibility: "public",
		},
		engagement: { mentioned: false, group: true, authorId: "human" },
	};
}

/**
 * Start a real adapter process over a seeded home: cursors and the durable image outbox are on
 * disk, so this is the adapter as it comes back after a restart. The gateway transport is a
 * fake, but every Discord event below travels the production `messageCreate` handler and every
 * conversation ordering decision is made by the adapter itself.
 */
async function startRestartedAdapter(options: {
	imageId: string;
	cursor: Record<string, unknown>;
	outbox: unknown;
	/** Discord messages a replay revalidation may re-read; defaults to the live test source. */
	sources?: Readonly<Record<string, unknown>>;
	/** History page for a channel (DM or configured parent); defaults to empty. */
	history?: (channelId: string, after: string | undefined) => unknown[] | Promise<unknown[]>;
	channels?: Record<string, { engagement: "open" }>;
	chatSend: (messageId: string, params: unknown) => Promise<unknown>;
}) {
	const home = await mkdtemp(join(tmpdir(), "discord-image-live-barrier-"));
	const oldHome = process.env.GAJAEWAY_HOME;
	process.env.GAJAEWAY_HOME = home;
	const directory = join(home, "adapters", "discord");
	await mkdir(directory, { recursive: true });
	await saveRecoveryCursors(join(directory, "recovery-cursor.json"), options.cursor as never);
	await writeFile(join(directory, "image-outbox.json"), JSON.stringify(options.outbox));
	const chatSends: Array<{ messageId: string; params: any }> = [];
	const cleanupTimers = trackTimers();
	let discord: Client | undefined;
	const transport = {
		onChatMessage: () => () => {},
		onChatProgress: () => () => {},
		request: async (verb: string, params: unknown) => {
			if (verb === "gateway.status") return { database: { identity: "test-db" } };
			if (verb === "chat.preflight") return { engaged: true };
			if (verb !== "chat.send") return { engaged: false, turnId: null };
			const messageId = (params as { messageId: string }).messageId;
			const result = await options.chatSend(messageId, params);
			chatSends.push({ messageId, params });
			return result;
		},
	};
	const connect = spyOn(GajaewayClient, "connectSocketWithBackoff").mockImplementation((async (path: string) => {
		if (path !== join(home, "unused.sock")) throw new Error(`unexpected gateway socket ${path}`);
		return transport as never;
	}) as never);
	const reconnect = spyOn(GajaewayClient, "connectSocket").mockImplementation((async (path: string) => {
		if (path !== join(home, "unused.sock")) throw new Error(`unexpected gateway socket ${path}`);
		return transport as never;
	}) as never);
	const login = spyOn(Client.prototype, "login").mockImplementation(async function (this: Client) {
		discord = this;
		Object.defineProperty(this, "user", { value: { id: "bot" }, configurable: true });
		this.channels.fetch = (async (id: string) => ({
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single === undefined) return options.history?.(id, historyAfter(query)) ?? [];
					return (
						options.sources?.[single] ?? (single === options.imageId ? dmMessage(options.imageId, id, true) : undefined)
					);
				},
			},
		})) as never;
		return "offline-test-token";
	});
	let restored = false;
	let adapter: ReconnectingGateway | undefined;
	const restore = async () => {
		if (restored) return;
		restored = true;
		adapter?.dispose();
		cleanupTimers();
		login.mockRestore();
		reconnect.mockRestore();
		connect.mockRestore();
		if (oldHome === undefined) delete process.env.GAJAEWAY_HOME;
		else process.env.GAJAEWAY_HOME = oldHome;
		await rm(home, { recursive: true, force: true });
	};
	try {
		adapter = await startDiscordAdapter({
			tokenFile: join(home, "unused-token"),
			token: "offline-test-token",
			configPath: join(home, "adapter-discord.json"),
			gatewaySocket: join(home, "unused.sock"),
			statusReactions: "off",
			channels: options.channels,
		});
	} catch (error) {
		await restore();
		throw error;
	}
	return { chatSends, discord: () => discord, home, restore };
}

test("recovery delivers an older durable image below the watermark before newer history text", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-history-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "dm-history";
	const olderId = snowflakeFromTimestamp(Date.now() - 120_000);
	const watermark = snowflakeFromTimestamp(Date.now() - 90_000);
	const newerId = snowflakeFromTimestamp(Date.now() - 60_000);
	const later = dmMessage(newerId, channelId);
	const request = {
		messageId: olderId,
		text: "describe this\n[image · photo.png]",
		images: [image],
		origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
		engagement: { mentioned: false, group: false, authorId: "human" },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(join(home, "image-outbox.json"), JSON.stringify([{ messageId: olderId, channelId, request }]));
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single !== undefined) return single === olderId ? dmMessage(olderId, channelId, true) : undefined;
					const after = historyAfter(query);
					return !after || BigInt(after) < BigInt(newerId) ? [later] : [];
				},
			},
		};
		const adapter = gateway(cursorPath, async () => channel, requests);
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([
			olderId,
			newerId,
		]);
		expect(requests.find((entry) => entry.verb === "chat.send")?.params).toEqual(request);
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(2);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
});

test("without a cursor, durable replay waits behind the bootstrap history window", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-bootstrap-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "bootstrap-dm";
	const olderId = snowflakeFromTimestamp(Date.now() - 180_000);
	const imageId = snowflakeFromTimestamp(Date.now() - 120_000);
	const request = {
		messageId: imageId,
		text: "describe this\n[image · photo.png]",
		images: [image],
		origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
		engagement: { mentioned: false, group: false, authorId: "human" },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(join(home, "image-outbox.json"), JSON.stringify([{ messageId: imageId, channelId, request }]));
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					if (singleFetchId(query) !== undefined) return dmMessage(imageId, channelId, true);
					const after = historyAfter(query);
					return !after || BigInt(after) < BigInt(imageId)
						? [dmMessage(olderId, channelId), dmMessage(imageId, channelId, true)]
						: [];
				},
			},
		};
		const adapter = gateway(cursorPath, async () => channel, requests);
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([
			olderId,
			imageId,
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
});

test("a failing unrelated channel cannot starve a repaired live image intent below its watermark", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-isolation-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "healthy-dm";
	const id = snowflakeFromTimestamp(Date.now() - 120_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	let failedHistoryFetches = 0;
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(Date.now() - 60_000) },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(outboxPath, "not JSON");
		const adapter = gateway(
			cursorPath,
			async (id) =>
				id === "broken-channel"
					? {
							messages: {
								fetch: async () => {
									failedHistoryFetches++;
									throw new Error("temporary history failure");
								},
							},
						}
					: { messages: { fetch: async (query: unknown) => (singleFetchId(query) !== undefined ? message : []) } },
			requests,
			{ "broken-channel": { engagement: "open" } },
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		expect(requests).toEqual([]);
		await bounded(adapter.recoverMissedMessages());
		expect(failedHistoryFetches).toBeGreaterThan(0);
		await writeFile(outboxPath, "[]\n");
		await eventually(() => requests.some((entry) => entry.verb === "chat.send"));
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([id]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a cursor-store write failure does not block image delivery or duplicate it after repair", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-turn-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "new-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		const channel = {
			messages: { fetch: async (query: unknown) => (singleFetchId(query) !== undefined ? message : [message]) },
		};
		const adapter = gateway(cursorPath, async () => channel, requests);
		await bounded(adapter.recoverMissedMessages());
		// Replacing the cursor file with a directory makes the DM registration's
		// atomic rename fail after the outbox intent has already been persisted.
		await rm(cursorPath);
		await mkdir(cursorPath);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([id]);
		expect(JSON.parse(await readFile(join(home, "image-outbox.json"), "utf8"))).toEqual([
			{
				messageId: id,
				channelId,
				completed: true,
				completedAt: expect.any(Number),
				declined: true,
				dm: true,
				sourceIdentity: expect.any(String),
				sourceText: "describe this",
			},
		]);
		await rm(cursorPath, { recursive: true });
		await saveRecoveryCursors(cursorPath, emptyCursors());
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(1);
		// The registration is re-persisted once the store is repaired, and the
		// completed tombstone keeps the repaired pass from replaying the send.
		expect((await loadRecoveryCursors(cursorPath)).knownDms[channelId]).toBeDefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("a deleted image message is dead-lettered instead of retrying forever", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-deleted-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "gone-dm";
	const id = snowflakeFromTimestamp(Date.now() - 120_000);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(join(home, "image-outbox.json"), JSON.stringify([{ messageId: id, channelId }]));
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					if (singleFetchId(query) === undefined) return [];
					throw Object.assign(new Error("Unknown Message"), { code: 10_008, status: 404 });
				},
			},
		};
		const adapter = gateway(cursorPath, async () => channel, requests);
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect(adapter.deadLetters.map((entry) => entry.messageId)).toEqual([id]);
		expect(JSON.parse(await readFile(join(home, "image-outbox.json"), "utf8"))).toEqual([
			{ messageId: id, channelId, terminal: true, audited: true },
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a requestless intent survives a repairable permission failure instead of dead-lettering", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-blocked-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "broken-dm";
	const id = snowflakeFromTimestamp(Date.now() - 120_000);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(join(home, "image-outbox.json"), JSON.stringify([{ messageId: id, channelId }]));
		const denied = Object.assign(new Error("Missing Access"), { code: 50_001, status: 403 });
		const channel = {
			messages: {
				fetch: async () => {
					throw denied;
				},
			},
		};
		const adapter = gateway(cursorPath, async () => channel, requests);
		await bounded(adapter.recoverMissedMessages());
		// A crash between intent admission and request persistence must not turn an
		// operator-fixable permission outage into a permanent rejection.
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect(adapter.deadLetters).toEqual([]);
		const persisted = JSON.parse(await readFile(join(home, "image-outbox.json"), "utf8"))[0];
		expect(persisted.terminal).toBeUndefined();
		expect(persisted.failureAt).toBeNumber();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a terminal chat.send rejection is dead-lettered after the bounded attempt budget", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-terminal-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "new-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	const channel = {
		messages: { fetch: async (query: unknown) => (singleFetchId(query) !== undefined ? message : []) },
	};
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{},
			async () => {
				throw Object.assign(new Error("frame exceeds limit"), { code: "payload_too_large" });
			},
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		let sends = 0;
		const client = {
			request: async (verb: string) => {
				// The first status poll of the database identity is additive, not a send.
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb === "chat.preflight") return { engaged: true };
				if (verb !== "chat.send") return {};
				sends++;
				throw Object.assign(new Error("frame exceeds limit"), { code: "payload_too_large" });
			},
		};
		adapter.adoptClient(client as never);
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		adapter.adoptClient(client as never);
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		const waiting = adapter.waitForImage(message as never, Promise.resolve("unavailable"));
		adapter.adoptClient(client as never);
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("skip");
		await bounded(waiting, 2_000);
		expect(sends).toBe(3);
		expect(adapter.deadLetters.map((entry) => entry.messageId)).toEqual([id]);
		expect(JSON.parse(await readFile(join(home, "image-outbox.json"), "utf8"))).toEqual([
			{ messageId: id, channelId, terminal: true, audited: true, dm: true },
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("recovery does not wait behind a live image whose ingress turn is still held", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-wait-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "new-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	const turn = deferred();
	const channel = {
		messages: { fetch: async (query: unknown) => (singleFetchId(query) !== undefined ? message : [message]) },
	};
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		const adapter = gateway(cursorPath, async () => channel, requests);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		const live = adapter.processImage(message as never, engagement!, undefined, turn.promise);
		await delay(100);
		await bounded(adapter.recoverMissedMessages(), 3_000);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		turn.release();
		expect(await bounded(live)).toBe("acked");
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(1);
	} finally {
		turn.release();
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("consecutive preparation failures re-arm the image retry timer", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-rearm-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "new-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	const channel = {
		messages: { fetch: async (query?: unknown) => (singleFetchId(query) !== undefined ? message : []) },
	};
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{},
			undefined,
			async () => {
				preparations++;
				if (preparations <= 6) throw new DiscordImagePreparationError("retryable");
				return { images: [image], notice: "" };
			},
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		// Two timer-driven attempts must follow the first in-invocation budget.
		await eventually(() => requests.some((entry) => entry.verb === "chat.send"), 8_000);
		expect(preparations).toBe(7);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(1);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("an intent unacknowledged for 24 hours is dead-lettered instead of wedging ingress", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-expired-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "stuck-dm";
	const id = snowflakeFromTimestamp(Date.now() - 120_000);
	const requests: Array<{ verb: string; params: any }> = [];
	const channel = {
		messages: {
			fetch: async (query?: unknown) => (singleFetchId(query) !== undefined ? dmMessage(id, channelId, true) : []),
		},
	};
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		const request = {
			messageId: id,
			text: "look\n[image · photo.png]",
			origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
			engagement: { mentioned: false, group: false, authorId: "human" },
			images: [image],
		};
		await writeFile(
			join(home, "image-outbox.json"),
			JSON.stringify([{ messageId: id, channelId, request, dm: true, failureAt: Date.now() - 25 * 60 * 60 * 1000 }]),
		);
		const adapter = gateway(cursorPath, async () => channel, requests);
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect(adapter.deadLetters.map((entry) => entry.messageId)).toEqual([id]);
		expect(JSON.parse(await readFile(join(home, "image-outbox.json"), "utf8"))).toEqual([
			{ messageId: id, channelId, terminal: true, audited: true, dm: true },
		]);
		await bounded(adapter.waitForImage({ id } as never, Promise.resolve("unavailable")), 2_000);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("an image refused by the admission bound releases the conversation chain", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-capacity-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	await saveRecoveryCursors(cursorPath, emptyCursors());
	const channelId = "capacity-dm";
	const base = 1571558400000000000n;
	await writeFile(
		outboxPath,
		JSON.stringify(
			Array.from({ length: 1_000 }, (_, index) => ({
				messageId: String(base + BigInt(index)),
				channelId,
				dm: true,
			})),
		),
	);
	try {
		const requests: Array<{ verb: string; params: unknown }> = [];
		const adapter = gateway(cursorPath, async () => ({ messages: { fetch: async () => [] } }), requests);
		const id = String(base + 10_000n);
		const message = dmMessage(id, channelId, true);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		const first = adapter.processImage(message as never, engagement!);
		const waiter = adapter.waitForImage(message as never, first);
		expect(await bounded(first)).toBe("unavailable");
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("skip");
		await bounded(waiter, 2_000);
		expect(adapter.deadLetters.map((entry) => entry.messageId)).toEqual([id]);
		expect(adapter.deadLetters[0]!.summary).toContain("admission");
		expect(
			JSON.parse(await readFile(outboxPath, "utf8")).some((entry: { messageId: string }) => entry.messageId === id),
		).toBe(false);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect((await loadRecoveryCursors(cursorPath)).knownDms[channelId]).toBeDefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 30_000);

test("a transient source-fetch failure starts the failure clock and expires", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-source-fail-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "source-fail-dm";
	const id = snowflakeFromTimestamp(Date.now() - 120_000);
	await saveRecoveryCursors(cursorPath, {
		...emptyCursors(),
		knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
		sequence: 1,
	});
	await writeFile(outboxPath, JSON.stringify([{ messageId: id, channelId, dm: true }]));
	try {
		const failing = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async () => {
						throw new Error("temporary source failure");
					},
				},
			}),
			[],
		);
		await bounded(failing.recoverMissedMessages());
		const afterFailure = JSON.parse(await readFile(outboxPath, "utf8"));
		expect(afterFailure[0].failureAt).toEqual(expect.any(Number));
		expect(afterFailure[0].terminal).toBeUndefined();
		await writeFile(outboxPath, JSON.stringify([{ ...afterFailure[0], failureAt: Date.now() - 25 * 60 * 60 * 1000 }]));
		const expired = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async () => {
						throw new Error("temporary source failure");
					},
				},
			}),
			[],
		);
		await bounded(expired.recoverMissedMessages());
		expect(expired.deadLetters.map((entry) => entry.messageId)).toEqual([id]);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
			{ messageId: id, channelId, terminal: true, audited: true, dm: true },
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("an in-window pending image stays behind older missed history", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-inwindow-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "dm-inwindow";
	const watermark = snowflakeFromTimestamp(Date.now() - 180_000);
	const textId = snowflakeFromTimestamp(Date.now() - 120_000);
	const imageId = snowflakeFromTimestamp(Date.now() - 60_000);
	const text = dmMessage(textId, channelId);
	const imageMessage = dmMessage(imageId, channelId, true);
	const request = {
		messageId: imageId,
		text: "describe this\n[image · photo.png]",
		images: [image],
		origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
		engagement: { mentioned: false, group: false, authorId: "human" },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(join(home, "image-outbox.json"), JSON.stringify([{ messageId: imageId, channelId, request }]));
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					if (singleFetchId(query) !== undefined) return imageMessage;
					const after = historyAfter(query);
					return !after || BigInt(after) < BigInt(imageId) ? [imageMessage, text] : [];
				},
			},
		};
		const adapter = gateway(cursorPath, async () => channel, requests);
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([
			textId,
			imageId,
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a truncated backfill does not let an above-horizon image overtake history", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-truncated-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "truncated-dm";
	const watermark = snowflakeFromTimestamp(Date.now() - 180_000);
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const request = {
		messageId: id,
		text: "describe this\n[image · photo.png]",
		images: [image],
		origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
		engagement: { mentioned: false, group: false, authorId: "human" },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(outboxPath, JSON.stringify([{ messageId: id, channelId, request }]));
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async () => {
						throw new Error("temporary history truncation");
					},
				},
			}),
			requests,
		);
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		const persisted = JSON.parse(await readFile(outboxPath, "utf8"));
		expect(persisted).toEqual([{ messageId: id, channelId, request, failureAt: expect.any(Number) }]);
		await writeFile(
			outboxPath,
			JSON.stringify([{ messageId: id, channelId, request, failureAt: Date.now() - 25 * 60 * 60 * 1000 }]),
		);
		const expired = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async () => {
						throw new Error("temporary history truncation");
					},
				},
			}),
			requests,
		);
		await bounded(expired.recoverMissedMessages());
		expect(expired.deadLetters.map((entry) => entry.messageId)).toEqual([id]);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
			{ messageId: id, channelId, terminal: true, audited: true },
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a late old-client image ACK after restore reconciliation cannot suppress replay", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-restore-late-ack-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "restore-late-ack-dm";
	const now = Date.now();
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	const sendEntered = deferred();
	const sendRelease = deferred();
	let identity = "old-db";
	let firstSend = true;
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: "old-db",
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				isDMBased: () => true,
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === id ? message : undefined;
						const after = historyAfter(query);
						return after && BigInt(after) < BigInt(id) ? [message] : [];
					},
				},
			}),
			requests,
			{},
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const messageId = (params as { messageId: string }).messageId;
				if (messageId === id && firstSend) {
					firstSend = false;
					sendEntered.release();
					await sendRelease.promise;
				}
				return { engaged: true, turnId: `turn-${messageId}` };
			},
			async () => ({ images: [image], notice: "" }),
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		const live = adapter.processImage(message as never, engagement!);
		await bounded(sendEntered.promise);
		// A database replacement is reconciled while the old client's chat.send is
		// still in flight. Its late response must not write the old ACK into the cursor.
		identity = "new-db";
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect((await loadRecoveryCursors(cursorPath)).gatewayDbIdentity).toBe("new-db");
		sendRelease.release();
		expect(await bounded(live)).toBe("unavailable");
		await adapter.cursorsFlushed;
		expect((await loadRecoveryCursors(cursorPath)).acknowledged[id]).toBeUndefined();
		// Replaying against the restored gateway must still send the image.
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([
			id,
			id,
		]);
	} finally {
		sendRelease.release();
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 20_000);

test("live dispatch is held while recovery cursor state is unavailable", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-cursor-unavailable-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	await mkdir(join(home, "cursor-dir"), { recursive: true });
	await symlink(join(home, "cursor-dir"), cursorPath);
	const channelId = "dm-cursor-unavailable";
	const now = Date.now();
	const olderId = snowflakeFromTimestamp(now - 120_000);
	const newerId = snowflakeFromTimestamp(now - 20_000);
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const olderMessage = dmMessage(olderId, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	const events: string[] = [];
	try {
		await writeFile(
			outboxPath,
			JSON.stringify([{ messageId: olderId, channelId, completed: true, completedAt: now - 60_000, dm: true }]),
		);
		const adapter = gateway(
			cursorPath,
			async () => ({
				isDMBased: () => true,
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === olderId ? olderMessage : undefined;
						const after = historyAfter(query);
						return after && BigInt(after) < BigInt(olderId) ? [olderMessage] : [];
					},
				},
			}),
			requests,
			{},
			undefined,
			async () => ({ images: [image], notice: "" }),
			false,
			"unused-socket",
			(ms) => delay(Math.min(ms, 5)),
		);
		adapter.adoptClient({
			request: async (verb: string, params: unknown) => {
				if (verb === "gateway.status") return { database: { identity: "new-db" } };
				if (verb === "chat.preflight") return { engaged: true };
				requests.push({ verb, params });
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const messageId = (params as { messageId: string }).messageId;
				events.push(`send:${messageId}`);
				return { engaged: true, turnId: `turn-${messageId}` };
			},
			onChatMessage: () => () => {},
		} as never);
		await eventually(() => adapter.cursorFault?.includes("EISDIR") === true);
		let resolved = false;
		const barrier = adapter.awaitImagePredecessors(newerId, channelId).then(() => {
			resolved = true;
			events.push("barrier");
		});
		await delay(200);
		// The missing cursor may be followed by a database replacement; live dispatch
		// must wait for the cursor load and identity reconciliation to succeed.
		expect(resolved).toBe(false);
		expect(requests).toEqual([]);
		// Repair the cursor store atomically with the old baseline; the new identity is
		// reconciled and the prior completed image becomes a restored replay intent.
		const repairedCursor = join(home, "repaired-cursor.json");
		await saveRecoveryCursors(repairedCursor, {
			...emptyCursors(),
			gatewayDbIdentity: "old-db",
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			sequence: 1,
		});
		await rename(repairedCursor, cursorPath);
		await bounded(
			(async () => {
				for (;;) {
					const state = await loadRecoveryCursors(cursorPath).catch(() => undefined);
					if (state?.gatewayDbIdentity === "new-db") return;
					await delay(10);
				}
			})(),
		);
		// The barrier's own predecessor nudge is above the restored history horizon; let it
		// defer first so the history pass below owns the replay without a live owner collision.
		await bounded(
			(async () => {
				for (;;) {
					const rows = JSON.parse(await readFile(outboxPath, "utf8")) as PendingImage[];
					if (rows.find((entry) => entry.messageId === olderId)?.failureAt !== undefined) return;
					await delay(10);
				}
			})(),
		);
		await bounded(adapter.recoverMissedMessages());
		await bounded(barrier);
		expect(events.indexOf(`send:${olderId}`)).toBeGreaterThan(-1);
		expect(events.indexOf(`send:${olderId}`)).toBeLessThan(events.indexOf("barrier"));
	} finally {
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 20_000);

test("a first-time channel uses the bootstrap floor before independent image replay", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-bootstrap-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "dm-bootstrap";
	const textId = snowflakeFromTimestamp(Date.now() - 120_000);
	const imageId = snowflakeFromTimestamp(Date.now() - 60_000);
	const text = dmMessage(textId, channelId);
	const imageMessage = dmMessage(imageId, channelId, true);
	const request = {
		messageId: imageId,
		text: "describe this\n[image · photo.png]",
		images: [image],
		origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
		engagement: { mentioned: false, group: false, authorId: "human" },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(join(home, "image-outbox.json"), JSON.stringify([{ messageId: imageId, channelId, request }]));
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					if (singleFetchId(query) !== undefined) return imageMessage;
					const after = historyAfter(query);
					return !after || BigInt(after) < BigInt(imageId) ? [imageMessage, text] : [];
				},
			},
		};
		const adapter = gateway(cursorPath, async () => channel, requests);
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([
			textId,
			imageId,
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a recovered image mention creates one thread before delivery", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-nothread-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "guild-channel";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	let created = 0;
	const message = {
		id,
		content: "<@bot> look",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, isDMBased: () => false },
		guild: { id: "guild" },
		mentions: { has: () => true },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
		startThread: async () => {
			created++;
			return { id: "created-thread" };
		},
	};
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		const channel = {
			messages: { fetch: async (query?: unknown) => (singleFetchId(query) !== undefined ? message : [message]) },
		};
		const adapter = gateway(cursorPath, async () => channel, requests, { [channelId]: { engagement: "open" } });
		await bounded(adapter.recoverMissedMessages());
		expect(created).toBe(1);
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([id]);
		expect(
			requests.find((entry) => entry.verb === "chat.send" && entry.params.messageId === id)?.params.origin,
		).toMatchObject({ kind: "thread", conversationId: "created-thread", parentId: channelId });
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a duplicate live image event is coalesced while its first send is settling", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-duplicate-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "duplicate-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	let sends = 0;
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []) } }),
			requests,
			{},
			async (verb) => {
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				sends++;
				if (sends === 1) throw new Error("temporary send failure");
				return { engaged: false, turnId: null };
			},
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		const first = adapter.processImage(message as never, engagement!);
		const waiter = adapter.waitForImage(message as never, first);
		expect(await bounded(first)).toBe("unavailable");
		adapter.adoptClient({
			request: async (verb: string, params: unknown) => {
				if (verb === "chat.preflight") return { engaged: true };
				requests.push({ verb, params });
				// The first status poll of the database identity is additive, not a send.
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb === "chat.send") sends++;
				return { engaged: false, turnId: null };
			},
		} as never);
		expect(adapter.imageInFlight(id)).toBe(true);
		expect(["unavailable", "acked"]).toContain(await adapter.processImage(message as never, engagement!));
		await bounded(waiter);
		expect(sends).toBe(2);
		expect(JSON.parse(await readFile(join(home, "image-outbox.json"), "utf8"))).toEqual([
			{
				messageId: id,
				channelId,
				completed: true,
				completedAt: expect.any(Number),
				declined: true,
				dm: true,
				sourceIdentity: expect.any(String),
				sourceText: "describe this",
			},
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a request older than gateway dedupe retention is not replayed", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-dedupe-age-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "old-dm";
	const id = snowflakeFromTimestamp(Date.now() - 31 * 24 * 60 * 60 * 1000);
	const request = {
		messageId: id,
		text: "describe this\n[image · photo.png]",
		images: [image],
		origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
		engagement: { mentioned: false, group: false, authorId: "human" },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(
			outboxPath,
			JSON.stringify([{ messageId: id, channelId, request, createdAt: Date.now() - 31 * 24 * 60 * 60 * 1000 }]),
		);
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => (singleFetchId(query) === id ? dmMessage(id, channelId, true) : []),
				},
			}),
			requests,
		);
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect(adapter.deadLetters.map((entry) => entry.messageId)).toEqual([id]);
		expect(adapter.deadLetters[0]!.summary).toContain("dedupe retention");
		// The bootstrap watermark passed this id, so the terminal evidence compacted safely.
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("an old source is rejected even when its outbox row was stamped recently", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-source-age-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "source-age-dm";
	const id = snowflakeFromTimestamp(Date.now() - 31 * 24 * 60 * 60 * 1000);
	const request = {
		messageId: id,
		text: "describe this\n[image · photo.png]",
		images: [image],
		origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
		engagement: { mentioned: false, group: false, authorId: "human" },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(outboxPath, JSON.stringify([{ messageId: id, channelId, request, createdAt: Date.now() }]));
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => (singleFetchId(query) === id ? dmMessage(id, channelId, true) : []),
				},
			}),
			requests,
		);
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect(adapter.deadLetters[0]?.summary).toContain("dedupe retention");
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("an unknown database identity holds recovery once a generation was adopted", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-identity-unknown-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "identity-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	let fetches = 0;
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: "known-db",
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		const adapter = gateway(
			cursorPath,
			async () => {
				fetches++;
				return { messages: { fetch: async () => [message] } };
			},
			requests,
			{},
			async (verb) => (verb === "gateway.status" ? { database: {} } : { engaged: false, turnId: null }),
		);
		await bounded(adapter.recoverMissedMessages());
		expect(fetches).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a deleted source invalidates a pending exact-request replay", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-source-delete-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "delete-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const request = {
		messageId: id,
		text: "describe this\n[image · photo.png]",
		images: [image],
		origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
		engagement: { mentioned: false, group: false, authorId: "human" },
	};
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		await writeFile(outboxPath, JSON.stringify([{ messageId: id, channelId, request, dm: true }]));
		const adapter = gateway(cursorPath, async () => ({ messages: { fetch: async () => [] } }), []);
		await adapter.invalidateImageSource(id, "image source message was deleted");
		const persisted = JSON.parse(await readFile(outboxPath, "utf8"));
		expect(persisted[0]).toMatchObject({ messageId: id, terminal: true });
		expect(adapter.deadLetters[0]?.summary).toContain("deleted");
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a persisted request revalidates its source before the first replay", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-source-revalidate-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "revalidate-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const request = {
		messageId: id,
		text: "describe this\n[image · photo.png]",
		images: [image],
		origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
		engagement: { mentioned: false, group: false, authorId: "human" },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(Date.now() - 30_000) },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{ messageId: id, channelId, dm: true, request, sourceIdentity: "attachment-old", sourceText: "describe this" },
			]),
		);
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						if (singleFetchId(query) !== id) return [];
						throw Object.assign(new Error("Unknown Message"), { code: 10_008, status: 404 });
					},
				},
			}),
			requests,
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect(adapter.deadLetters[0]?.summary).toContain("message unavailable");
		expect(JSON.parse(await readFile(outboxPath, "utf8"))[0]).toMatchObject({ messageId: id, terminal: true });
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a replay verification fetch bypasses the discord.js message cache", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-replay-cache-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "cache-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const stale = dmMessage(id, channelId, true);
	const request = {
		messageId: id,
		text: "describe this\n[image · photo.png]",
		images: [image],
		origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
		engagement: { mentioned: false, group: false, authorId: "human" },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(Date.now() - 30_000) },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: id,
					channelId,
					dm: true,
					request,
					sourceIdentity: imageSourceIdentity(stale),
					sourceText: "describe this",
				},
			]),
		);
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single === undefined) return [];
						// Model discord.js: a bare id, or an object without `force`, is served from the
						// message cache. Only `force: true` reaches the API and observes the delete
						// that landed while the link was down; the cache would replay a missing message.
						if (typeof query === "object" && query !== null && (query as { force?: boolean }).force === true) {
							if (single === id) throw Object.assign(new Error("Unknown Message"), { code: 10_008, status: 404 });
							return undefined;
						}
						return single === id ? stale : undefined;
					},
				},
			}),
			requests,
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect(adapter.deadLetters[0]?.summary).toContain("message unavailable");
		expect(JSON.parse(await readFile(outboxPath, "utf8"))[0]).toMatchObject({ messageId: id, terminal: true });
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("an expired signed url is refreshed with a forced fetch, not a cached message", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-refresh-forced-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "refresh-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const expired = dmMessage(id, channelId, true);
	// Re-signing changes the url, not the attachment identity the intent was recorded for.
	const fresh = dmMessage(id, channelId, true);
	(fresh.attachments[0] as { url?: string }).url = "https://cdn.discordapp.com/photo.png?signature=fresh";
	const companion = (signature: string) => ({
		id: "42",
		name: "notes.txt",
		contentType: "text/plain",
		url: `https://cdn.discordapp.com/attachments/1/42/notes.txt?ex=123&is=456&hm=${signature}`,
	});
	expired.attachments.push(companion("old"));
	fresh.attachments.push(companion("new"));
	const requests: Array<{ verb: string; params: any }> = [];
	let served = "expired";
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single === undefined) return [];
						// Model discord.js: only a forced read reaches the API for the re-signed url.
						if (typeof query === "object" && query !== null && (query as { force?: boolean }).force === true) {
							if (single !== id) return undefined;
							served = "fresh";
							return fresh;
						}
						return single === id ? expired : undefined;
					},
				},
			}),
			requests,
			{},
			undefined,
			async () => {
				// A cache hit would return the same expired url and this refresh could never
				// succeed, wedging the intent until it dead-lettered.
				if (served === "expired") throw new DiscordImagePreparationError("retryable", "expired signed url", true);
				return { images: [image], notice: "" };
			},
		);
		const engagement = decideInbound(expired as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(expired as never, engagement!))).toBe("acked");
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(1);
		expect(requests.find((entry) => entry.verb === "chat.send")?.params.text).toContain(companion("new").url);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a transient source read during replay defers instead of dead-lettering", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-source-transient-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "transient-source-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const request = {
		messageId: id,
		text: "describe this\n[image · photo.png]",
		images: [image],
		origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
		engagement: { mentioned: false, group: false, authorId: "human" },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(Date.now() - 30_000) },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(outboxPath, JSON.stringify([{ messageId: id, channelId, dm: true, request }]));
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						if (singleFetchId(query) !== id) return [];
						throw new Error("socket hang up");
					},
				},
			}),
			requests,
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect(adapter.deadLetters).toEqual([]);
		const persisted = JSON.parse(await readFile(outboxPath, "utf8"))[0];
		expect(persisted.terminal).toBeUndefined();
		expect(persisted.failureAt).toBeNumber();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a permission-only source read during replay defers instead of dead-lettering", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-source-permission-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "permission-source-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const request = {
		messageId: id,
		text: "describe this\n[image · photo.png]",
		images: [image],
		origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
		engagement: { mentioned: false, group: false, authorId: "human" },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(Date.now() - 30_000) },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(outboxPath, JSON.stringify([{ messageId: id, channelId, dm: true, request }]));
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						if (singleFetchId(query) !== id) return [];
						throw Object.assign(new Error("Missing Access"), { code: 50_001, status: 403 });
					},
				},
			}),
			requests,
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect(adapter.deadLetters).toEqual([]);
		const persisted = JSON.parse(await readFile(outboxPath, "utf8"))[0];
		expect(persisted.terminal).toBeUndefined();
		expect(persisted.failureAt).toBeNumber();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a persisted request whose source attachment was replaced is not replayed", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-source-replaced-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "replaced-source-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const request = {
		messageId: id,
		text: "describe this\n[image · photo.png]",
		images: [image],
		origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
		engagement: { mentioned: false, group: false, authorId: "human" },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(Date.now() - 30_000) },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(
			outboxPath,
			JSON.stringify([{ messageId: id, channelId, dm: true, request, sourceIdentity: "attachment-old" }]),
		);
		const edited = dmMessage(id, channelId, true);
		(edited.attachments[0] as { id?: string }).id = "attachment-new";
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async (query: unknown) => (singleFetchId(query) === id ? edited : []) } }),
			requests,
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect(adapter.deadLetters[0]?.summary).toContain("source changed");
		expect(JSON.parse(await readFile(outboxPath, "utf8"))[0]).toMatchObject({ messageId: id, terminal: true });
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("removing an auxiliary attachment from a mixed PNG message prevents stale replay", async () => {
	for (const auxiliary of [
		{ name: "animation.gif", contentType: "image/gif", url: "https://cdn.discordapp.com/animation.gif" },
		{ name: "notes.pdf", contentType: "application/pdf", url: "https://cdn.discordapp.com/notes.pdf" },
	]) {
		const home = await mkdtemp(join(tmpdir(), "discord-image-order-auxiliary-removed-"));
		const cleanupTimers = trackTimers();
		const cursorPath = join(home, "recovery-cursor.json");
		const outboxPath = join(home, "image-outbox.json");
		const channelId = "auxiliary-removed-dm";
		const id = snowflakeFromTimestamp(Date.now() - 60_000);
		const original = dmMessage(id, channelId, true);
		original.attachments.push(auxiliary);
		const edited = dmMessage(id, channelId, true);
		const request = { ...imageRequest(id, channelId), text: `describe this\n[image · photo.png]\n${auxiliary.name}` };
		const requests: Array<{ verb: string; params: any }> = [];
		try {
			await saveRecoveryCursors(cursorPath, {
				...emptyCursors(),
				recoveredThrough: { [channelId]: snowflakeFromTimestamp(Date.now() - 30_000) },
				knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
				sequence: 1,
			});
			await writeFile(
				outboxPath,
				JSON.stringify([
					{ messageId: id, channelId, dm: true, request, sourceIdentity: imageSourceIdentity(original) },
				]),
			);
			const adapter = gateway(
				cursorPath,
				async () => ({ messages: { fetch: async (query: unknown) => (singleFetchId(query) === id ? edited : []) } }),
				requests,
			);
			await bounded(adapter.recoverMissedMessages());
			await adapter.cursorsFlushed;
			expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
			expect(adapter.deadLetters[0]?.summary).toContain("source changed");
			expect(JSON.parse(await readFile(outboxPath, "utf8"))[0]).toMatchObject({ messageId: id, terminal: true });
		} finally {
			cleanupTimers();
			await rm(home, { recursive: true, force: true });
		}
	}
}, 20_000);

test("a delete during image preparation cannot resurrect the request", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-prep-race-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "prep-race-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	const preparation = deferred();
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => message } }),
			requests,
			{},
			undefined,
			async () => {
				await preparation.promise;
				return { images: [image], notice: "" };
			},
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		const first = adapter.processImage(message as never, engagement!);
		let admitted = false;
		for (let attempt = 0; attempt < 200 && !admitted; attempt++) {
			try {
				admitted = JSON.parse(await readFile(outboxPath, "utf8")).some(
					(row: { messageId: string }) => row.messageId === id,
				);
			} catch {}
			if (!admitted) await delay(10);
		}
		expect(admitted).toBe(true);
		await bounded(adapter.invalidateImageSource(id, "image source message was deleted"));
		preparation.release();
		expect(await bounded(first)).toBe("skip");
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))[0]).toMatchObject({ messageId: id, terminal: true });
	} finally {
		preparation.release();
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a cache-missed removal before chat.send cannot send already-prepared image bytes", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-send-recheck-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "send-recheck-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	const edited = { ...message, attachments: [], editedTimestamp: Date.now() };
	const requests: Array<{ verb: string; params: any }> = [];
	const preparation = deferred();
	let preparing!: () => void;
	const preparationStarted = new Promise<void>((resolve) => {
		preparing = resolve;
	});
	let current: unknown = message;
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						return single === id ? current : [];
					},
				},
			}),
			requests,
			{},
			undefined,
			async () => {
				preparing();
				await preparation.promise;
				return { images: [image], notice: "" };
			},
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		const first = adapter.processImage(message as never, engagement!);
		await bounded(preparationStarted);
		// No messageUpdate is delivered; the Discord API now reports the image gone.
		current = edited;
		preparation.release();
		expect(await bounded(first)).toBe("skip");
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect(adapter.deadLetters[0]?.summary).toContain("source changed after the message was edited");
		expect(JSON.parse(await readFile(outboxPath, "utf8"))[0]).toMatchObject({ messageId: id, terminal: true });
	} finally {
		preparation.release();
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a cache-missed message update that removes an image invalidates the pending intent", async () => {
	const channelId = "cache-miss-removal-dm";
	const now = Date.now();
	const imageId = snowflakeFromTimestamp(now - 60_000);
	const original = dmMessage(imageId, channelId, true);
	const edited = { ...original, attachments: [], editedTimestamp: now };
	const adapter = await startRestartedAdapter({
		imageId,
		cursor: {
			...emptyCursors(),
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(now - 120_000) },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			sequence: 1,
		},
		outbox: [
			{
				messageId: imageId,
				channelId,
				dm: true,
				request: imageRequest(imageId, channelId),
				sourceIdentity: imageSourceIdentity(original),
				sourceText: original.content,
			},
		],
		history: () => [],
		chatSend: async () => ({ engaged: true, turnId: "turn-1" }),
	});
	try {
		// Both snapshots are cache-miss partials with no attachments, so the
		// before/after image predicate alone cannot recognize the removal.
		const before = { id: imageId, channelId, partial: true, attachments: [] };
		const after = {
			id: imageId,
			channelId,
			partial: true,
			attachments: [],
			editedTimestamp: now,
			fetch: async () => edited,
		};
		adapter.discord()!.emit("messageUpdate", before as never, after as never);
		const outboxPath = join(adapter.home, "adapters", "discord", "image-outbox.json");
		let terminal = false;
		for (let attempt = 0; attempt < 200 && !terminal; attempt++) {
			try {
				const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
				terminal = rows.some((row) => row.messageId === imageId && row.terminal === true);
			} catch {}
			if (!terminal) await delay(10);
		}
		expect(terminal).toBe(true);
		expect(adapter.chatSends).toEqual([]);
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(rows.find((row) => row.messageId === imageId)).toMatchObject({ terminal: true, audited: true });
	} finally {
		await adapter.restore();
	}
}, 15_000);

test("completed image evidence compacts only below the recovery watermark", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-completed-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "completed-dm";
	const watermark = snowflakeFromTimestamp(Date.now() - 60_000);
	const below = snowflakeFromTimestamp(Date.now() - 120_000);
	const above = snowflakeFromTimestamp(Date.now() + 60_000);
	const row = (messageId: string, completedAt: number) => ({ messageId, channelId, completed: true, completedAt });
	const withinRestoreWindow = row(below, Date.now() - 8 * 24 * 60 * 60 * 1000);
	const beyondRestoreWindow = row(
		snowflakeFromTimestamp(Date.now() - 31 * 24 * 60 * 60 * 1000),
		Date.now() - 31 * 24 * 60 * 60 * 1000,
	);
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(outboxPath, JSON.stringify([withinRestoreWindow, beyondRestoreWindow, row(above, Date.now())]));
		const adapter = gateway(cursorPath, async () => ({ messages: { fetch: async () => [] } }), []);
		await bounded(adapter.recoverMissedMessages());
		expect(
			JSON.parse(await readFile(outboxPath, "utf8")).map((entry: { messageId: string }) => entry.messageId),
		).toEqual([withinRestoreWindow.messageId, above]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a persistent pre-intent outbox failure releases ingress after bounded attempts", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-unwritable-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "unwritable-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		await mkdir(outboxPath);
		const adapter = gateway(cursorPath, async () => ({ messages: { fetch: async () => [] } }), requests);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		const first = adapter.processImage(message as never, engagement!);
		const waiter = adapter.waitForImage(message as never, first);
		expect(await bounded(first)).toBe("unavailable");
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("skip");
		expect(requests).toEqual([]);
		expect(adapter.deadLetters.map((entry) => entry.messageId)).toEqual([id]);
		expect(adapter.deadLetters[0]!.summary).toContain("3 admission attempts");
		await bounded(waiter, 2_000);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("recovered admission failures never take the live terminal release", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-recovered-admission-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "recovered-dm";
	const base = 1571558400000000000n;
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		await writeFile(
			outboxPath,
			JSON.stringify(
				Array.from({ length: 1_000 }, (_, index) => ({
					messageId: String(base + BigInt(index)),
					channelId,
				})),
			),
		);
		const adapter = gateway(cursorPath, async () => ({ messages: { fetch: async () => [] } }), requests);
		const id = String(base + 10_000n);
		const message = dmMessage(id, channelId, true);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!, undefined, undefined, true))).toBe(
			"unavailable",
		);
		expect(adapter.deadLetters).toEqual([]);
		expect(requests).toEqual([]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("recovered pre-intent outbox failures hold progress without dead-lettering", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-recovered-io-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "recovered-io-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		await mkdir(outboxPath);
		const adapter = gateway(cursorPath, async () => ({ messages: { fetch: async () => [] } }), []);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		for (let attempt = 0; attempt < 5; attempt++)
			expect(await bounded(adapter.processImage(message as never, engagement!, undefined, undefined, true))).toBe(
				"unavailable",
			);
		expect(adapter.deadLetters).toEqual([]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a history join inherits a capacity hold from the live owner", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-join-capacity-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "join-capacity-dm";
	const base = 1571558400000000000n;
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		await writeFile(
			outboxPath,
			JSON.stringify(
				Array.from({ length: 1_000 }, (_, index) => ({
					messageId: String(base + BigInt(index)),
					channelId,
				})),
			),
		);
		const adapter = gateway(cursorPath, async () => ({ messages: { fetch: async () => [] } }), requests);
		const id = String(base + 10_000n);
		const message = dmMessage(id, channelId, true);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		const live = adapter.processImage(message as never, engagement!);
		const waiter = adapter.waitForImage(message as never, live);
		const history = adapter.processImage(message as never, engagement!, undefined, undefined, true);
		expect(await bounded(live)).toBe("unavailable");
		expect(await bounded(history)).toBe("unavailable");
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("skip");
		await bounded(waiter, 2_000);
		expect(requests).toEqual([]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("offline edited completed DM image is not redelivered after gateway replacement", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-offline-edited-completed-dm-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "offline-edited-completed-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const original = dmMessage(id, channelId, true);
	const edited = {
		...original,
		attachments: [
			{ name: "replacement.png", contentType: "image/png", url: "https://cdn.discordapp.com/replacement.png" },
		],
	};
	const requests: Array<{ verb: string; params: any }> = [];
	const fetched: string[] = [];
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => original } }),
			requests,
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "test-db" } } : { engaged: true, turnId: "original-turn" },
		);
		const engagement = decideInbound(original as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(original as never, engagement!))).toBe("acked");
		await adapter.cursorsFlushed;
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([id]);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toMatchObject([
			{ messageId: id, channelId, dm: true, completed: true },
		]);

		// Restart from the adapter's own completion record, not a hand-built tombstone.
		const restarted = gateway(
			cursorPath,
			async (requested) => {
				fetched.push(requested);
				return {
					messages: {
						fetch: async (query: unknown) => {
							if (singleFetchId(query) === id) return edited;
							const after = historyAfter(query);
							return after && BigInt(after) < BigInt(id) ? [edited] : [];
						},
					},
				};
			},
			requests,
			{},
			async (verb) =>
				verb === "gateway.status"
					? { database: { identity: "replacement-db" } }
					: { engaged: true, turnId: "unexpected-redelivery" },
		);
		await bounded(restarted.recoverMissedMessages());
		await restarted.cursorsFlushed;
		expect(fetched).toContain(channelId);
		expect((await loadRecoveryCursors(cursorPath)).gatewayDbIdentity).toBe("replacement-db");
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([id]);
		expect(restarted.deadLetters).toEqual(
			expect.arrayContaining([
				expect.objectContaining({ messageId: id, summary: "image source changed after the message was edited" }),
			]),
		);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toMatchObject([
			{ messageId: id, channelId, terminal: true },
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a replaced gateway database requeues completed images from unconfigured guild channels", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-restore-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "restore-guild";
	const id = snowflakeFromTimestamp(Date.now() - 3 * 86400000);
	const visited: string[] = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: "0:0",
		});
		await writeFile(
			outboxPath,
			JSON.stringify([{ messageId: id, channelId, completed: true, completedAt: Date.now() }]),
		);
		const adapter = gateway(
			cursorPath,
			async (target) => {
				visited.push(target);
				return { messages: { fetch: async () => [] } };
			},
			[],
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "new-db" } } : { engaged: false, turnId: null },
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(visited).toContain(channelId);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
			{ messageId: id, channelId, restored: true, failureAt: expect.any(Number) },
		]);
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors.gatewayDbIdentity).toBe("new-db");
		const watermark = cursors.recoveredThrough[channelId] ?? cursors.quarantined[channelId]?.watermark;
		expect(watermark).toBeDefined();
		expect(BigInt(watermark!)).toBeLessThan(BigInt(snowflakeFromTimestamp(Date.now() - 29 * 24 * 60 * 60 * 1000)));
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a gateway replacement rewinds a known DM without a watermark or completed image row", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-restore-known-dm-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "known-unwatermarked-dm";
	const now = Date.now();
	const id = snowflakeFromTimestamp(now - 20 * 24 * 60 * 60 * 1000);
	const message = dmMessage(id, channelId);
	const afters: string[] = [];
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: "old-db",
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(join(home, "image-outbox.json"), "[]");
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const after = historyAfter(query);
						if (after) afters.push(after);
						return after && BigInt(after) < BigInt(id) ? [message] : [];
					},
				},
			}),
			requests,
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "new-db" } } : { engaged: true, turnId: "turn-1" },
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(afters.length).toBeGreaterThan(0);
		expect(BigInt(afters[0]!)).toBeLessThan(BigInt(snowflakeFromTimestamp(now - 29 * 24 * 60 * 60 * 1000)));
		expect(BigInt(afters[0]!)).toBeGreaterThan(BigInt(snowflakeFromTimestamp(now - 31 * 24 * 60 * 60 * 1000)));
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([id]);
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors.gatewayDbIdentity).toBe("new-db");
		expect(cursors.recoveredThrough[channelId]).toBe(id);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("live completion compacts eligible evidence without a recovery pass", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-live-compact-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "live-compact-dm";
	const old = snowflakeFromTimestamp(Date.now() - 31 * 24 * 60 * 60 * 1000);
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(Date.now() - 30 * 24 * 60 * 60 * 1000) },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{ messageId: old, channelId, completed: true, completedAt: Date.now() - 31 * 24 * 60 * 60 * 1000 },
			]),
		);
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []) } }),
			[],
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		await delay(20);
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<{ messageId: string }>;
		expect(rows.map((row) => row.messageId)).not.toContain(old);
		expect(rows.map((row) => row.messageId)).toContain(id);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a declined image is marked reclaimable evidence instead of completion quota", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-declined-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	// A bot-visible channel that is never configured for recovery: its row has no
	// watermark to compact against, so a quota-charged tombstone would accumulate
	// until it blocked images in every other channel.
	const channelId = "bot-visible-guild-channel";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general" },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	try {
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []) } }),
			[],
			{},
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
			{
				messageId: id,
				channelId,
				completed: true,
				completedAt: expect.any(Number),
				declined: true,
				origin: { platform: "discord", kind: "channel", conversationId: channelId },
			},
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a declined acknowledgement survives a pre-rename completion failure on same-process retry", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-declined-completion-retry-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-guild-channel";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = {
		...dmMessage(id, channelId, true),
		channel: { id: channelId, name: "general" },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	const originalPut = ImageOutbox.prototype.put;
	let failures = 1;
	const putSpy = spyOn(ImageOutbox.prototype, "put").mockImplementation(async function (
		this: ImageOutbox,
		entry: PendingImage,
	) {
		if (entry.messageId === id && entry.completed && failures > 0) {
			failures--;
			expect(entry.declined).toBe(true);
			// Fail before calling put: neither the file nor its in-memory index is updated.
			throw Object.assign(new Error("EIO: completion write before rename"), { code: "EIO" });
		}
		return originalPut.call(this, entry);
	});
	try {
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []) } }),
			requests,
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		expect(failures).toBe(0);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))[0].completed).toBeUndefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(1);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
			{
				messageId: id,
				channelId,
				completed: true,
				completedAt: expect.any(Number),
				declined: true,
				origin: { platform: "discord", kind: "channel", conversationId: channelId },
			},
		]);
	} finally {
		putSpy.mockRestore();
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a declined send completion overflowing fence quota settles through the context-only budget", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-completion-context-only-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-context-only-completion";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = {
		...dmMessage(id, channelId, true),
		channel: { id: channelId, name: "general" },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	const originalPut = ImageOutbox.prototype.put;
	let capacityFailures = 1;
	const putSpy = spyOn(ImageOutbox.prototype, "put").mockImplementation(async function (
		this: ImageOutbox,
		entry: PendingImage,
	) {
		if (
			entry.messageId === id &&
			entry.completed &&
			entry.declined === true &&
			entry.declinedPending !== true &&
			entry.contextOnly !== true &&
			capacityFailures > 0
		) {
			capacityFailures--;
			throw new ImageOutboxCapacityError();
		}
		return originalPut.call(this, entry);
	});
	try {
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []) } }),
			requests,
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		expect(capacityFailures).toBe(0);
		const persisted = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(persisted).toMatchObject([{ messageId: id, channelId, completed: true, declined: true, contextOnly: true }]);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(1);
	} finally {
		putSpy.mockRestore();
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a deadline-bound acknowledged completion terminates the unresolved row instead of trapping successors", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-completion-deadline-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-completion-deadline";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = {
		...dmMessage(id, channelId, true),
		channel: { id: channelId, name: "general" },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	const originalPut = ImageOutbox.prototype.put;
	let failures = 1;
	const putSpy = spyOn(ImageOutbox.prototype, "put").mockImplementation(async function (
		this: ImageOutbox,
		entry: PendingImage,
	) {
		if (entry.messageId === id && entry.completed && entry.declined === true && failures > 0) {
			failures--;
			throw Object.assign(new Error("EIO: completion write before rename"), { code: "EIO" });
		}
		return originalPut.call(this, entry);
	});
	try {
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []) } }),
			requests,
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		expect(failures).toBe(0);
		await adapter.cursorsFlushed;
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors?.acknowledged[id]?.declined).toBe(true);
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			...cursors,
			attempts: {
				...(cursors?.attempts ?? {}),
				[id]: {
					conversationId: channelId,
					attempts: 1,
					terminalAttempts: 0,
					firstAt: Date.now() - 25 * 60 * 60 * 1000,
					seq: 1,
					summary: "completion failure",
				},
			},
		});
		failures = 1;
		const restarted = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []) } }),
			requests,
		);
		expect(await bounded(restarted.processImage(message as never, engagement!))).toBe("skip");
		expect(failures).toBe(0);
		const persisted = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(persisted).toHaveLength(1);
		expect(persisted[0]).toMatchObject({ messageId: id, terminal: true });
		expect(persisted[0]?.completed).toBeUndefined();
	} finally {
		putSpy.mockRestore();
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("an aged-out declined image keeps the gateway context fallback when fence budgets refuse persistence", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-aged-out-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-aged-out";
	const id = snowflakeFromTimestamp(Date.now() - IMAGE_REPLAY_RETENTION_MS - 120_000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const requests: Array<{ verb: string; params: any }> = [];
	const originalPut = ImageOutbox.prototype.put;
	const putSpy = spyOn(ImageOutbox.prototype, "put").mockImplementation(async function (
		this: ImageOutbox,
		entry: PendingImage,
	) {
		if (entry.messageId === id && (entry.declinedPending === true || entry.contextOnly === true))
			throw new ImageOutboxCapacityError();
		return originalPut.call(this, entry);
	});
	try {
		await writeFile(outboxPath, "[]\n");
		const channel = {
			messages: {
				fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []),
			},
		};
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{ [channelId]: { engagement: "open" } },
			async (verb, params) => {
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				return { engaged: false, turnId: null };
			},
			async () => ({ images: [image], notice: "" }),
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: false }),
		);
		const engagement = decideInbound(message as never, bot, { [channelId]: { engagement: "open" } });
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<{ messageId: string }>;
		expect(rows.find((row) => row.messageId === id)).toBeUndefined();
		await adapter.cursorsFlushed;
		expect((await loadRecoveryCursors(cursorPath)).acknowledged[id]).toBeUndefined();
	} finally {
		putSpy.mockRestore();
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("an existing unresolved intent keeps its decline when both fence budgets refuse persistence", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-both-budgets-existing-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-both-budgets-existing";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const requests: Array<{ verb: string; params: any }> = [];
	const originalPut = ImageOutbox.prototype.put;
	const putSpy = spyOn(ImageOutbox.prototype, "put").mockImplementation(async function (
		this: ImageOutbox,
		entry: PendingImage,
	) {
		if (entry.messageId === id && (entry.declinedPending === true || entry.contextOnly === true))
			throw new ImageOutboxCapacityError();
		return originalPut.call(this, entry);
	});
	let policyEngages = false;
	let preparations = 0;
	try {
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: id,
					channelId,
					createdAt: Date.now(),
					origin: { platform: "discord", kind: "channel", conversationId: channelId },
				},
			]),
		);
		const channel = {
			messages: {
				fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []),
			},
		};
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{ [channelId]: { engagement: "open" } },
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
				if (contextOnly) return { engaged: false, turnId: null };
				return { engaged: policyEngages, turnId: policyEngages ? "promoted" : null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: policyEngages }),
		);
		const engagement = decideInbound(message as never, bot, { [channelId]: { engagement: "open" } });
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		const firstSends = requests.filter((entry) => entry.verb === "chat.send");
		expect(firstSends).toHaveLength(1);
		expect(firstSends[0]?.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors?.acknowledged[id]?.declined).toBe(true);

		policyEngages = true;
		const restartedRequests: Array<{ verb: string; params: any }> = [];
		const restarted = gateway(
			cursorPath,
			async () => channel,
			restartedRequests,
			{ [channelId]: { engagement: "open" } },
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
				if (contextOnly) return { engaged: false, turnId: null };
				return { engaged: policyEngages, turnId: policyEngages ? "promoted" : null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: policyEngages }),
		);
		expect(await bounded(restarted.processImage(message as never, engagement!))).toBe("acked");
		expect(preparations).toBe(0);
		expect(restartedRequests.filter((entry) => entry.verb === "chat.send")).toHaveLength(0);
	} finally {
		putSpy.mockRestore();
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("both declined dispositions full keeps the retryable intent when cursor overflow is full", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-overflow-bound-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-overflow-bound";
	const now = Date.now();
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const requests: Array<{ verb: string; params: any }> = [];
	const originalPut = ImageOutbox.prototype.put;
	const putSpy = spyOn(ImageOutbox.prototype, "put").mockImplementation(async function (
		this: ImageOutbox,
		entry: PendingImage,
	) {
		if (entry.messageId === id && (entry.declinedPending === true || entry.contextOnly === true))
			throw new ImageOutboxCapacityError();
		return originalPut.call(this, entry);
	});
	try {
		await writeFile(outboxPath, "[]\n");
		const ids = Array.from({ length: RECOVERY_DECLINED_ACKNOWLEDGED_CAP }, (_, index) =>
			snowflakeFromTimestamp(now - 300_000 + index),
		);
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			sequence: ids.length,
			acknowledged: Object.fromEntries(
				ids.map((deprecatedId, index) => [
					deprecatedId,
					{ seq: index + 1, declined: true, originKey: "discord/channel/other-channel" },
				]),
			),
		});
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => [] } }),
			requests,
			{},
			async (verb) => {
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				return { engaged: false, turnId: null };
			},
			async () => ({ images: [image], notice: "" }),
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: false }),
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		await adapter.cursorsFlushed;
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(0);
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(rows).toHaveLength(1);
		expect(rows[0]).toMatchObject({
			messageId: id,
			channelId,
			preflight: "declined",
			failureAt: expect.any(Number),
		});
		expect(rows[0]?.completed).toBeUndefined();
		expect(rows[0]?.declined).toBeUndefined();
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(Object.keys(cursors.acknowledged)).toHaveLength(RECOVERY_DECLINED_ACKNOWLEDGED_CAP);
		expect(cursors.acknowledged[id]).toBeUndefined();
	} finally {
		putSpy.mockRestore();
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a gateway-declined image fences through the outbox when the declined cursor overflow is full", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-send-overflow-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-send-overflow";
	const now = Date.now();
	const id = snowflakeFromTimestamp(now - 60_000);
	const blockedId = snowflakeFromTimestamp(now - 50_000);
	const messageFor = (id: string) => ({
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	});
	const message = messageFor(id);
	const blocked = messageFor(blockedId);
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		await writeFile(outboxPath, "[]\n");
		const ids = Array.from({ length: RECOVERY_DECLINED_ACKNOWLEDGED_CAP }, (_, index) =>
			snowflakeFromTimestamp(now - 300_000 + index),
		);
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			sequence: ids.length,
			acknowledged: Object.fromEntries(
				ids.map((entryId, index) => [
					entryId,
					{ seq: index + 1, declined: true, originKey: "discord/channel/other-channel" },
				]),
			),
		});
		const sources = new Map<string, unknown>([
			[id, message],
			[blockedId, blocked],
		]);
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						return single === undefined ? [] : sources.get(single);
					},
				},
			}),
			requests,
			{},
			async (verb) => {
				if (verb !== "chat.send") return { engaged: true, turnId: null };
				return { engaged: false, turnId: null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: true }),
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		expect(preparations).toBe(1);
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<{
			messageId: string;
			completed?: boolean;
			declined?: boolean;
			request?: unknown;
		}>;
		expect(rows).toContainEqual(expect.objectContaining({ messageId: id, completed: true, declined: true }));
		expect((await loadRecoveryCursors(cursorPath)).acknowledged[id]).toBeUndefined();

		const originalPut = ImageOutbox.prototype.put;
		const putSpy = spyOn(ImageOutbox.prototype, "put").mockImplementation(async function (
			this: ImageOutbox,
			entry: PendingImage,
		) {
			if (entry.messageId === blockedId && entry.completed === true && entry.declined === true)
				throw new ImageOutboxCapacityError();
			return originalPut.call(this, entry);
		});
		try {
			const blockedEngagement = decideInbound(blocked as never, bot, {});
			expect(blockedEngagement).toBeDefined();
			expect(await bounded(adapter.processImage(blocked as never, blockedEngagement!))).toBe("unavailable");
			const after = JSON.parse(await readFile(outboxPath, "utf8")) as Array<{
				messageId: string;
				completed?: boolean;
				declined?: boolean;
				request?: unknown;
			}>;
			const blockedRow = after.find((row) => row.messageId === blockedId);
			expect(blockedRow?.request).toBeDefined();
			expect(blockedRow?.completed).toBeUndefined();
			expect(blockedRow?.declined).toBeUndefined();
		} finally {
			putSpy.mockRestore();
		}
	} finally {
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("unengaged guild images cannot exhaust declined-fence admission for an authorized image", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-preflight-fences-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "mention-gated-channel";
	const now = Date.now();
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	const guildMessage = (id: string, mentioned: boolean) => ({
		id,
		content: mentioned ? `<@${bot.id}> look` : "look",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: (user: unknown) => mentioned && user === bot },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	});
	try {
		// Fill all but one slot of the channel's declined-fence budget with restore fences.
		const fences = Array.from({ length: 1_999 }, (_, index) => ({
			messageId: snowflakeFromTimestamp(now - 120_000 - (2_000 - index)),
			channelId,
			completed: true,
			completedAt: now,
			declined: true,
		}));
		await writeFile(outboxPath, JSON.stringify(fences));
		const unengaged = Array.from({ length: 4 }, (_, index) =>
			guildMessage(snowflakeFromTimestamp(now - 60_000 - index), false),
		);
		const authorized = guildMessage(snowflakeFromTimestamp(now - 30_000), true);
		const sources = new Map<string, unknown>([...unengaged, authorized].map((entry) => [entry.id, entry]));
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) =>
						typeof query === "string" ? sources.get(query) : sources.get((query as { message?: string }).message ?? ""),
				},
			}),
			requests,
			{ [channelId]: { engagement: "mention-open" } },
			async (verb, params) => {
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const mentioned = (params as { engagement?: { mentioned?: boolean } }).engagement?.mentioned === true;
				return { engaged: mentioned, turnId: mentioned ? "turn-authorized" : null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async (params) => ({
				engaged: (params as { engagement?: { mentioned?: boolean } }).engagement?.mentioned === true,
			}),
		);
		// The last channel slot admits one first-seen decline fence and records its context.
		const firstEngagement = decideInbound(unengaged[0] as never, bot, {});
		expect(firstEngagement).toBeDefined();
		expect(await bounded(adapter.processImage(unengaged[0] as never, firstEngagement!))).toBe("acked");
		// Once the channel's 2,000-fence budget is full, further first-seen declines keep
		// their replay-safe context-only disposition without evicting any live fence, and
		// still record their context instead of dropping it.
		for (const message of unengaged.slice(1)) {
			const engagement = decideInbound(message as never, bot, {});
			expect(engagement).toBeDefined();
			expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		}
		expect(preparations).toBe(0);
		const unengagedSends = requests.filter((entry) => entry.verb === "chat.send");
		expect(unengagedSends.map((entry) => entry.params.messageId)).toEqual(unengaged.map((entry) => entry.id));
		for (const send of unengagedSends) {
			expect(send.params.engagement.contextOnly).toBe(true);
			expect(send.params.images).toBeUndefined();
			expect(send.params.text).toContain("look");
		}

		const authorizedEngagement = decideInbound(authorized as never, bot, {});
		expect(authorizedEngagement).toBeDefined();
		expect(await bounded(adapter.processImage(authorized as never, authorizedEngagement!))).toBe("acked");
		expect(preparations).toBe(1);
		expect(
			requests
				.filter((entry) => entry.verb === "chat.send")
				.filter((entry) => entry.params.images !== undefined || entry.params.engagement.contextOnly !== true)
				.map((entry) => entry.params.messageId),
		).toEqual([authorized.id]);
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<{
			messageId: string;
			completed?: boolean;
			declined?: boolean;
			contextOnly?: boolean;
		}>;
		// The channel's regular fence budget stays capped at 2,000 without evicting any
		// legacy fence; over-budget declines use the completion-evidence fallback, and the
		// authorized image is still admitted past the declined-fence budget.
		expect(rows.filter((entry) => entry.declined === true && entry.contextOnly !== true)).toHaveLength(2_000);
		expect(rows.filter((entry) => entry.contextOnly === true)).toHaveLength(unengaged.length - 1);
		expect(rows.filter((entry) => entry.declined === true)).toHaveLength(1_999 + unengaged.length);
		expect(rows.find((entry) => entry.messageId === fences[0]?.messageId)).toMatchObject({ declined: true });
		expect(rows.find((entry) => entry.messageId === authorized.id)).toMatchObject({ completed: true });
		expect(rows.filter((entry) => entry.messageId === unengaged[0]?.id)).toEqual([
			expect.objectContaining({ completed: true, declined: true }),
		]);
		expect(rows.filter((entry) => entry.messageId === unengaged[1]?.id)).toEqual([
			expect.objectContaining({ completed: true, declined: true, contextOnly: true }),
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("repeated preflight-authorized declines cannot exceed the declined-fence budget", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-authorized-decline-budget-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "authorized-decline-budget";
	const now = Date.now();
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	const guildMessage = (id: string) => ({
		id,
		content: `<@${bot.id}> look`,
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: (user: unknown) => user === bot },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	});
	try {
		// Fill the channel's declined-fence budget with live replay fences.
		const fences = Array.from({ length: 2_000 }, (_, index) => ({
			messageId: snowflakeFromTimestamp(now - 120_000 - (2_000 - index)),
			channelId,
			completed: true,
			completedAt: now,
			declined: true,
		}));
		await writeFile(outboxPath, JSON.stringify(fences));
		const messages = Array.from({ length: 2 }, (_, index) =>
			guildMessage(snowflakeFromTimestamp(now - 30_000 - index)),
		);
		const sources = new Map<string, unknown>(messages.map((entry) => [entry.id, entry]));
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) =>
						typeof query === "string" ? sources.get(query) : sources.get((query as { message?: string }).message ?? ""),
				},
			}),
			requests,
			{ [channelId]: { engagement: "mention-open" } },
			async (verb) => {
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				// Another accepted turn spent the remaining budget during image preparation.
				return { engaged: false, turnId: null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: true }),
		);
		for (const message of messages) {
			const engagement = decideInbound(message as never, bot, {});
			expect(engagement).toBeDefined();
			expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		}
		// A regression that bypassed the bound would let each repeat add a third
		// ordinary fence; the completion must transfer to the context-only budget.
		expect(preparations).toBe(2);
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<{
			messageId: string;
			completed?: boolean;
			declined?: boolean;
			contextOnly?: boolean;
		}>;
		expect(rows.filter((entry) => entry.declined === true && entry.contextOnly !== true)).toHaveLength(2_000);
		expect(rows.filter((entry) => entry.contextOnly === true)).toHaveLength(2);
		for (const message of messages) {
			expect(rows.find((entry) => entry.messageId === message.id)).toMatchObject({
				completed: true,
				declined: true,
				contextOnly: true,
			});
		}
		expect(rows.find((entry) => entry.messageId === fences[0]?.messageId)).toEqual(fences[0]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("preflight-authorized pre-authorization control rejection settles as a context-only fence", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-authorized-control-budget-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "authorized-control-budget-dm";
	const now = Date.now();
	const id = snowflakeFromTimestamp(now - 30_000);
	const message = { ...dmMessage(id, channelId, true), content: "/new" };
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		const fences = Array.from({ length: 2_000 }, (_, index) => ({
			messageId: snowflakeFromTimestamp(now - 120_000 - (2_000 - index)),
			channelId,
			completed: true,
			completedAt: now,
			declined: true,
		}));
		await writeFile(outboxPath, JSON.stringify(fences));
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []) } }),
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				return { engaged: true, turnId: "turn" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: true }),
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("skip");
		expect(preparations).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(0);
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<{
			messageId: string;
			completed?: boolean;
			declined?: boolean;
			adapterDeclined?: boolean;
			contextOnly?: boolean;
		}>;
		expect(rows.filter((entry) => entry.declined === true && entry.contextOnly !== true)).toHaveLength(2_000);
		expect(rows.find((entry) => entry.messageId === id)).toMatchObject({
			completed: true,
			declined: true,
			adapterDeclined: true,
			contextOnly: true,
		});
		expect(rows.find((entry) => entry.messageId === fences[0]?.messageId)).toEqual(fences[0]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("a preflight-declined image records context without preparing and retries after a gateway refusal", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-context-retry-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-context-channel";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = {
		...dmMessage(id, channelId, true),
		channel: { id: channelId, name: "general" },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		await writeFile(outboxPath, "[]\n");
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: { fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []) },
			}),
			requests,
			{},
			async (verb, params) => {
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
				if (contextOnly && requests.filter((entry) => entry.verb === "chat.send").length === 1)
					throw new ProtocolError("verb_failed", "gateway temporarily unavailable");
				return { engaged: false, turnId: null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: false }),
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		expect(preparations).toBe(0);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
			{
				messageId: id,
				channelId,
				completed: true,
				completedAt: expect.any(Number),
				declined: true,
				declinedPending: true,
				origin: { platform: "discord", kind: "channel", conversationId: channelId },
			},
		]);
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		expect(preparations).toBe(0);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
			{
				messageId: id,
				channelId,
				completed: true,
				completedAt: expect.any(Number),
				declined: true,
				origin: { platform: "discord", kind: "channel", conversationId: channelId },
			},
		]);
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(2);
		for (const send of sends) {
			expect(send.params).toMatchObject({
				origin: { platform: "discord", kind: "channel", conversationId: channelId },
				text: "describe this\n[image · photo.png]",
				engagement: { mentioned: false, group: true, authorId: "human", contextOnly: true },
				messageId: id,
			});
			expect(send.params.images).toBeUndefined();
		}
		await adapter.cursorsFlushed;
	} finally {
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a first-seen declined fence cannot exceed the per-channel count budget", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-first-seen-fence-cap-"));
	try {
		const path = join(home, "image-outbox.json");
		const channelId = "busy-channel";
		const origin = { platform: "discord", kind: "channel", conversationId: channelId } as const;
		const now = Date.now();
		const fence = (offset: number) => ({
			messageId: snowflakeFromTimestamp(now - offset),
			channelId,
			completed: true,
			completedAt: now,
			declined: true,
			origin,
		});
		const rows = Array.from({ length: 2_000 }, (_, index) => fence(60_000 + index));
		await writeFile(path, JSON.stringify(rows));
		const outbox = new ImageOutbox(path);
		await expect(outbox.put(fence(1_000))).rejects.toBeInstanceOf(ImageOutboxCapacityError);
		const persisted = JSON.parse(await readFile(path, "utf8")) as unknown[];
		expect(persisted).toHaveLength(2_000);
		expect(persisted[0]).toEqual(rows[0]!);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("a first-seen declined fence compacts optional evidence within the byte budget", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-first-seen-fence-budget-"));
	try {
		const path = join(home, "image-outbox.json");
		const channelId = "busy-channel";
		const origin = { platform: "discord", kind: "channel", conversationId: channelId } as const;
		const now = Date.now();
		const messageId = snowflakeFromTimestamp(now - 60_000);
		const outbox = new ImageOutbox(path);
		await outbox.put({
			messageId,
			channelId,
			completed: true,
			completedAt: now,
			declined: true,
			origin,
			sourceText: "x".repeat(600 * 1024),
		});
		expect(JSON.parse(await readFile(path, "utf8"))).toEqual([
			{ messageId, channelId, completed: true, completedAt: now, declined: true },
		]);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("a first-seen preflight-declined image keeps its fence across restore when policy changes", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-preflight-fence-restore-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-fence-channel";
	const now = Date.now();
	const id = snowflakeFromTimestamp(now - 60_000);
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const requests: Array<{ verb: string; params: any }> = [];
	let policyEngages = false;
	let dbIdentity = "old-db";
	let preparations = 0;
	try {
		await writeFile(outboxPath, "[]\n");
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: "old-db",
			recoveredThrough: { [channelId]: watermark },
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === id ? message : undefined;
						const after = historyAfter(query);
						return after === undefined || BigInt(after) < BigInt(id) ? [message] : [];
					},
				},
			}),
			requests,
			{ [channelId]: { engagement: "open" } },
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: dbIdentity } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				return policyEngages ? { engaged: true, turnId: "turn-restored" } : { engaged: false, turnId: null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: policyEngages }),
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		expect(preparations).toBe(0);
		const fence = {
			messageId: id,
			channelId,
			completed: true,
			completedAt: expect.any(Number),
			declined: true,
			origin: { platform: "discord", kind: "channel", conversationId: channelId },
		};
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([fence]);
		const initialSends = requests.filter((entry) => entry.verb === "chat.send");
		expect(initialSends).toHaveLength(1);
		expect(initialSends[0]?.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
		expect(initialSends[0]?.params.images).toBeUndefined();

		// Simulate a gateway database restore and a later policy change that now engages.
		dbIdentity = "new-db";
		policyEngages = true;
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(
			sends.filter((entry) => entry.params.images !== undefined || entry.params.engagement?.contextOnly !== true),
		).toEqual([]);
		expect(sends.length).toBeGreaterThanOrEqual(2);
		expect(sends.every((entry) => entry.params.messageId === id)).toBe(true);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([fence]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("a first-seen preflight-declined image is not acknowledged until its fence is durable", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-preflight-fence-failure-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-fence-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	const originalPut = ImageOutbox.prototype.put;
	let failures = 1;
	const putSpy = spyOn(ImageOutbox.prototype, "put").mockImplementation(async function (
		this: ImageOutbox,
		entry: PendingImage,
	) {
		if (entry.messageId === id && entry.completed === true && entry.declined === true && failures > 0) {
			failures--;
			throw Object.assign(new Error("EIO: declined fence write"), { code: "EIO" });
		}
		return originalPut.call(this, entry);
	});
	try {
		await writeFile(outboxPath, "[]\n");
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: { fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []) },
			}),
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				return { engaged: false, turnId: null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: false }),
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		expect(failures).toBe(0);
		expect(preparations).toBe(0);
		// The preflight placeholder intent stays retryable (not completed/declined)
		// while the durable declined fence write is still pending, but its durable
		// declined preflight disposition prevents a policy change from promoting it.
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
			{
				messageId: id,
				channelId,
				createdAt: expect.any(Number),
				sourceIdentity: imageSourceIdentity(message),
				sourceText: "describe this",
				preflight: "declined",
				live: true,
				dm: true,
				failureAt: expect.any(Number),
			},
		]);
		// Publishing context-only ingestion waits on the durable declined disposition.
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(0);

		// Retrying persists the disposition, records context once and finalizes the fence.
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		expect(preparations).toBe(0);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
			{
				messageId: id,
				channelId,
				completed: true,
				completedAt: expect.any(Number),
				declined: true,
				dm: true,
				sourceIdentity: imageSourceIdentity(message),
				sourceText: "describe this",
			},
		]);
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		for (const send of sends) {
			expect(send.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
			expect(send.params.images).toBeUndefined();
		}
	} finally {
		putSpy.mockRestore();
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a base-era accepted image preflight duplicate never fences the id as declined", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-preflight-accepted-duplicate-"));
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "accepted-image-decline-policy";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => [] } }),
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb === "chat.send") return { engaged: true, turnId: null };
				return { engaged: false, turnId: null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: true, duplicate: true }),
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("skip");
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<PendingImage>;
		expect(rows).toMatchObject([{ messageId: id, channelId, completed: true, dm: true }]);
		expect(rows[0]?.declined).toBeUndefined();
		expect((await loadRecoveryCursors(cursorPath)).acknowledged[id]?.declined).toBeUndefined();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("an ID-only preflight duplicate cannot make an edited image replayable after restore", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-preflight-edited-replay-"));
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "id-only-edited-replay-dm";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 120_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	// The gateway accepted image P before the adapter lost its cursor. The user
	// then edited the message to Q while the adapter was offline.
	const edited = dmMessage(id, channelId, true);
	edited.content = "describe this edited image";
	(edited.attachments[0] as { url?: string }).url = "https://cdn.discordapp.com/photo-edited.png";
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	let identity = "old-db";
	try {
		await writeFile(outboxPath, "[]\n");
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: identity,
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			sequence: 1,
		});
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single !== undefined) return single === id ? edited : undefined;
					const after = historyAfter(query);
					return !after || BigInt(after) < BigInt(id) ? [edited] : [];
				},
			},
		};
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity } };
				if (verb === "gateway.adapterRecovery") return { recorded: true, acceptedMessageIds: [] };
				return { engaged: true, turnId: "turn-unexpected" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: true, duplicate: true }),
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<PendingImage>;
		expect(rows).toMatchObject([{ messageId: id, channelId, completed: true, payloadUnknown: true }]);
		expect(rows[0]?.declined).toBeUndefined();
		expect(rows[0]?.sourceIdentity).toBeUndefined();
		const ack = (await loadRecoveryCursors(cursorPath)).acknowledged[id];
		expect(ack).toBeDefined();
		expect(ack?.declined).toBeUndefined();
		expect(ack?.sourceIdentity).toBeUndefined();

		// A supported gateway database replacement restores a snapshot lacking P's
		// accepted row. The unknown-payload tombstone must not become a replay intent.
		identity = "restored-db";
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		const afterRestore = JSON.parse(await readFile(outboxPath, "utf8")) as Array<PendingImage>;
		expect(afterRestore).toMatchObject([{ messageId: id, channelId, completed: true, payloadUnknown: true }]);
		expect(afterRestore[0]?.sourceIdentity).toBeUndefined();
		expect((await loadRecoveryCursors(cursorPath)).gatewayDbIdentity).toBe("restored-db");
	} finally {
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("an ID-only base ACK cannot make an edited image replayable after restore", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-base-ack-edited-replay-"));
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "base-ack-edited-replay-dm";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 120_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const edited = dmMessage(id, channelId, true);
	edited.content = "describe this edited image";
	(edited.attachments[0] as { url?: string }).url = "https://cdn.discordapp.com/photo-edited.png";
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	// The gateway database is replaced before this recovery pass ever observes the message.
	let identity = "restored-db";
	try {
		await writeFile(outboxPath, "[]\n");
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: "old-db",
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			acknowledged: { [id]: { seq: 2, originKey: `discord/dm/${channelId}` } },
			sequence: 2,
		});
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single !== undefined) return single === id ? edited : undefined;
					const after = historyAfter(query);
					return !after || BigInt(after) < BigInt(id) ? [edited] : [];
				},
			},
		};
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity } };
				if (verb === "gateway.adapterRecovery") return { recorded: true, acceptedMessageIds: [] };
				return { engaged: true, turnId: "turn-unexpected" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: true, duplicate: true }),
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<PendingImage>;
		expect(rows).toMatchObject([{ messageId: id, channelId, completed: true, payloadUnknown: true }]);
		expect(rows[0]?.declined).toBeUndefined();
		expect(rows[0]?.sourceIdentity).toBeUndefined();

		identity = "third-db";
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		const afterRestore = JSON.parse(await readFile(outboxPath, "utf8")) as Array<PendingImage>;
		expect(afterRestore).toMatchObject([{ messageId: id, channelId, completed: true, payloadUnknown: true }]);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("a source-less accepted ACK retains a durable unknown-payload fence when completed budgets are full", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-source-less-ack-completed-full-"));
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "full-budget-dm";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 120_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	let identity = "test-db";
	const rowBase = (BigInt(now - 300_000) - 1_420_070_400_000n) << 22n;
	const completedRows = Array.from({ length: 10_000 }, (_, index) => ({
		messageId: String(rowBase + BigInt(index)),
		channelId: index % 5 === 0 ? channelId : `full-budget-other-${index % 5}`,
		completed: true,
		completedAt: now,
		payloadUnknown: true,
	}));
	try {
		// The journal is at both the global completed bound and this channel's share.
		await writeFile(outboxPath, JSON.stringify(completedRows));
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: identity,
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			acknowledged: { [id]: { seq: 2, originKey: `discord/dm/${channelId}` } },
			sequence: 2,
		});
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single !== undefined) return single === id ? message : undefined;
					const after = historyAfter(query);
					return !after || BigInt(after) < BigInt(id) ? [message] : [];
				},
			},
		};
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity } };
				if (verb === "gateway.adapterRecovery") return { recorded: true, acceptedMessageIds: [] };
				return { engaged: true, turnId: "turn-unexpected" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: true, duplicate: true }),
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<PendingImage>;
		expect(rows).toHaveLength(10_000);
		expect(rows.find((entry) => entry.messageId === id)).toBeUndefined();
		const ack = (await loadRecoveryCursors(cursorPath)).acknowledged[id];
		expect(ack).toMatchObject({ payloadUnknown: true });
		expect(ack?.declined).toBeUndefined();
		expect(ack?.sourceIdentity).toBeUndefined();

		// A later restore and edit cannot turn the source-less ACK into replayable work.
		identity = "restored-db";
		message.content = "describe this edited image";
		(message.attachments[0] as { url?: string }).url = "https://cdn.discordapp.com/photo-edited.png";
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toHaveLength(10_000);
		const restoredAck = (await loadRecoveryCursors(cursorPath)).acknowledged[id];
		expect(restoredAck).toMatchObject({ payloadUnknown: true });
	} finally {
		await rm(home, { recursive: true, force: true });
	}
}, 20_000);

test("a source-less restored intent records source evidence before a later edit and restore", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-restored-source-fill-"));
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "restored-source-fill-dm";
	const now = Date.now();
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	let identity = "old-db";
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: identity,
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(now - 120_000) },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(outboxPath, JSON.stringify([{ messageId: id, channelId, dm: true }]));
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single !== undefined) return single === id ? message : undefined;
					return [message];
				},
			},
		};
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity } };
				return { engaged: true, turnId: "turn-p" };
			},
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		await adapter.cursorsFlushed;
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<PendingImage>;
		expect(rows).toMatchObject([
			{
				messageId: id,
				completed: true,
				sourceIdentity: imageSourceIdentity(message as never),
				sourceText: "describe this",
			},
		]);
		expect(rows[0]?.payloadUnknown).toBeUndefined();
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(1);

		// P accepted with recorded source evidence; the user edits to Q and the gateway
		// database is replaced, so the replay must detect the mismatch instead of sending Q.
		message.content = "describe this edited image";
		(message.attachments[0] as { url?: string }).url = "https://cdn.discordapp.com/photo-edited.png";
		identity = "restored-db";
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(1);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("a source-less request completion is fenced unknown instead of replayable", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-requestless-source-fence-"));
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "request-source-fence-dm";
	const now = Date.now();
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: id,
					channelId,
					request: imageRequest(id, channelId),
					dm: true,
				},
			]),
		);
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => (singleFetchId(query) !== undefined ? message : [message]),
				},
			}),
			requests,
			{},
			async () => ({ engaged: true, turnId: "turn-p" }),
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		await adapter.cursorsFlushed;
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<PendingImage>;
		expect(rows).toMatchObject([{ messageId: id, completed: true, dm: true, payloadUnknown: true }]);
		expect(rows[0]?.sourceIdentity).toBeUndefined();
		expect(rows[0]?.declined).toBeUndefined();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("a context-only send that reports accepted identity replaces the declined fence", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-context-accepted-race-"));
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "context-accepted-image";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		await writeFile(outboxPath, "[]\n");
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: { fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []) },
			}),
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				return { turnId: null, engaged: false, duplicate: true };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: false }),
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("skip");
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<PendingImage>;
		expect(rows).toMatchObject([{ messageId: id, channelId, completed: true, dm: true }]);
		expect(rows[0]?.declined).toBeUndefined();
		expect((await loadRecoveryCursors(cursorPath)).acknowledged[id]?.declined).toBeUndefined();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("recovery context repair promotes a declined fence when the gateway reports accepted identity", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-recovery-accepted-context-"));
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "recovery-accepted-context-dm";
	const now = Date.now();
	const id = snowflakeFromTimestamp(now - 60_000);
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: id,
					channelId,
					completed: true,
					completedAt: now - 50_000,
					declined: true,
					declinedPending: true,
					dm: true,
					sourceIdentity: imageSourceIdentity(message),
					sourceText: message.content,
				},
			]),
		);
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: "test-db",
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			sequence: 1,
		});
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single !== undefined) return single === id ? message : undefined;
					const after = historyAfter(query);
					return !after || BigInt(after) < BigInt(id) ? [message] : [];
				},
			},
		};
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{},
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				expect(params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
				return { turnId: null, engaged: false, duplicate: true };
			},
			async () => ({ images: [image], notice: "" }),
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<PendingImage>;
		expect(rows).toMatchObject([{ messageId: id, channelId, completed: true, dm: true }]);
		expect(rows[0]?.declined).toBeUndefined();
		expect(rows[0]?.declinedPending).toBeUndefined();
		const ack = (await loadRecoveryCursors(cursorPath)).acknowledged[id];
		expect(ack).toBeDefined();
		expect(ack?.declined).toBeUndefined();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("accepted gateway evidence supersedes a persisted declined cursor and fence", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-evidence-conflict-"));
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-evidence-conflict-dm";
	const now = Date.now();
	const id = snowflakeFromTimestamp(now - 60_000);
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: id,
					channelId,
					completed: true,
					completedAt: now - 50_000,
					declined: true,
					dm: true,
					sourceIdentity: imageSourceIdentity(message),
					sourceText: message.content,
				},
			]),
		);
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: "old-db",
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			acknowledged: { [id]: { seq: 2, declined: true, contextRepair: true } },
			sequence: 2,
		});
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single !== undefined) return single === id ? message : undefined;
					const after = historyAfter(query);
					return !after || BigInt(after) < BigInt(id) ? [message] : [];
				},
			},
		};
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{},
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "restored-db" } };
				if (verb === "gateway.adapterRecovery") {
					const messageIds = (params as { messageIds?: string[] }).messageIds;
					if (messageIds !== undefined) {
						return {
							recorded: true,
							acceptedMessageIds: messageIds.filter((candidate) => candidate === id),
							declinedMessageIds: [],
						};
					}
					return { recorded: true, pendingThreadRoots: [] };
				}
				if (verb === "chat.send") return { turnId: null, engaged: false, duplicate: true };
				return { engaged: false, turnId: null };
			},
			async () => ({ images: [image], notice: "" }),
			true,
			"unused-socket",
			async () => {},
			undefined,
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<PendingImage>;
		expect(rows).toMatchObject([{ messageId: id, channelId, completed: true, dm: true }]);
		expect(rows[0]?.declined).toBeUndefined();
		const ack = (await loadRecoveryCursors(cursorPath)).acknowledged[id];
		expect(ack).toBeDefined();
		expect(ack?.declined).toBeUndefined();
		expect(ack?.contextRepair).toBeUndefined();
	} finally {
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("a failed final declined-fence write keeps policy-change retries context-repair-only", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-fence-policy-change-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-policy-channel";
	const now = Date.now();
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const requests: Array<{ verb: string; params: any }> = [];
	let policyEngages = false;
	let preparations = 0;
	const originalPut = ImageOutbox.prototype.put;
	let finalFenceFailures = 1;
	const putSpy = spyOn(ImageOutbox.prototype, "put").mockImplementation(async function (
		this: ImageOutbox,
		entry: PendingImage,
	) {
		if (
			entry.messageId === id &&
			entry.completed === true &&
			entry.declined === true &&
			entry.declinedPending !== true &&
			finalFenceFailures > 0
		) {
			finalFenceFailures--;
			throw Object.assign(new Error("EIO: final declined fence write"), { code: "EIO" });
		}
		return originalPut.call(this, entry);
	});
	try {
		await writeFile(outboxPath, "[]\n");
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: { fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []) },
			}),
			requests,
			{ [channelId]: { engagement: "open" } },
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
				if (contextOnly) return { engaged: false, turnId: null };
				return policyEngages ? { engaged: true, turnId: "turn-promoted" } : { engaged: false, turnId: null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: policyEngages }),
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		expect(finalFenceFailures).toBe(0);
		expect(preparations).toBe(0);
		const disposition = {
			messageId: id,
			channelId,
			completed: true,
			completedAt: expect.any(Number),
			declined: true,
			declinedPending: true,
			origin: { platform: "discord", kind: "channel", conversationId: channelId },
		};
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([disposition]);
		const initialSends = requests.filter((entry) => entry.verb === "chat.send");
		expect(initialSends).toHaveLength(1);
		expect(initialSends[0]?.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
		expect(initialSends[0]?.params.images).toBeUndefined();

		// The disposition is authoritative: policy now engages, but the retry repairs
		// context only and never prepares or sends an image turn.
		policyEngages = true;
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		expect(preparations).toBe(0);
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(2);
		for (const send of sends) {
			expect(send.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
			expect(send.params.images).toBeUndefined();
		}
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
			{
				messageId: id,
				channelId,
				completed: true,
				completedAt: expect.any(Number),
				declined: true,
				origin: { platform: "discord", kind: "channel", conversationId: channelId },
			},
		]);
	} finally {
		putSpy.mockRestore();
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a pending declined disposition survives restart recovery as context-only after policy change", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-restart-policy-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-restart-channel";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const disposition = {
		messageId: id,
		channelId,
		completed: true,
		completedAt: now,
		declined: true,
		declinedPending: true,
		origin: { platform: "discord", kind: "channel", conversationId: channelId },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		await writeFile(outboxPath, JSON.stringify([disposition]));
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: "test-db",
			recoveredThrough: { [channelId]: watermark },
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === id ? message : undefined;
						const after = historyAfter(query);
						return after === undefined || BigInt(after) < BigInt(id) ? [message] : [];
					},
				},
			}),
			requests,
			{ [channelId]: { engagement: "open" } },
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				return { engaged: true, turnId: "turn-restored" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: true }),
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends.length).toBeGreaterThanOrEqual(1);
		for (const send of sends) {
			expect(send.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
			expect(send.params.images).toBeUndefined();
		}
		const { declinedPending: _pending, ...finalFence } = disposition;
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
			{ ...finalFence, completedAt: expect.any(Number) },
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a declined-fence quota refusal persists context-only across restart and policy change", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-quota-restart-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-quota-restart";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const fences = Array.from({ length: 2_000 }, (_, index) => ({
		messageId: snowflakeFromTimestamp(now - 180_000 - (2_000 - index)),
		channelId,
		completed: true,
		completedAt: now,
		declined: true,
	}));
	let policyEngages = false;
	let preparations = 0;
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await writeFile(outboxPath, JSON.stringify(fences));
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: watermark },
		});
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single !== undefined) return single === id ? message : undefined;
					const after = historyAfter(query);
					return after === undefined || BigInt(after) < BigInt(id) ? [message] : [];
				},
			},
		};
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{ [channelId]: { engagement: "open" } },
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
				if (contextOnly) return { engaged: false, turnId: null };
				return policyEngages ? { engaged: true, turnId: "turn-promoted" } : { engaged: false, turnId: null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: policyEngages }),
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		expect(preparations).toBe(0);
		await adapter.cursorsFlushed;
		const firstSends = requests.filter((entry) => entry.verb === "chat.send");
		expect(firstSends).toHaveLength(1);
		expect(firstSends[0]?.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
		const persisted = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(persisted).toHaveLength(2_001);
		expect(persisted.find((entry) => entry.messageId === id)).toMatchObject({
			messageId: id,
			channelId,
			completed: true,
			declined: true,
			contextOnly: true,
			origin: { platform: "discord", kind: "channel", conversationId: channelId },
		});
		expect(persisted.find((entry) => entry.messageId === fences[0]?.messageId)).toEqual(fences[0]);

		// Restart with the policy changed to engage: recovery still consumes the context-only
		// disposition, records context idempotently, and never prepares or sends an image turn.
		policyEngages = true;
		const restartedRequests: Array<{ verb: string; params: any }> = [];
		const restarted = gateway(
			cursorPath,
			async () => channel,
			restartedRequests,
			{ [channelId]: { engagement: "open" } },
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
				if (contextOnly) return { engaged: false, turnId: null };
				return { engaged: true, turnId: "turn-promoted" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: true }),
		);
		await bounded(restarted.recoverMissedMessages());
		await restarted.cursorsFlushed;
		expect(preparations).toBe(0);
		const restartSends = restartedRequests.filter((entry) => entry.verb === "chat.send");
		expect(restartSends.length).toBeGreaterThanOrEqual(1);
		for (const send of restartSends) {
			expect(send.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
			expect(send.params.images).toBeUndefined();
		}
		expect(
			restartedRequests.filter(
				(entry) =>
					entry.verb === "chat.send" &&
					(entry.params.images !== undefined || entry.params.engagement?.contextOnly !== true),
			),
		).toEqual([]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("a failed final decline completion is crash-safe across restart and policy change", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-completion-restart-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-completion-restart";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	let policyEngages = false;
	let preparations = 0;
	const originalPut = ImageOutbox.prototype.put;
	let completionFailures = 1;
	const putSpy = spyOn(ImageOutbox.prototype, "put").mockImplementation(async function (
		this: ImageOutbox,
		entry: PendingImage,
	) {
		if (entry.messageId === id && entry.completed === true && completionFailures > 0) {
			completionFailures--;
			expect(entry.declined).toBe(true);
			// Fail before calling put: neither the file nor its in-memory index is updated.
			throw Object.assign(new Error("EIO: completion write before rename"), { code: "EIO" });
		}
		return originalPut.call(this, entry);
	});
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await writeFile(outboxPath, "[]\n");
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: watermark },
		});
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single !== undefined) return single === id ? message : undefined;
					const after = historyAfter(query);
					return after === undefined || BigInt(after) < BigInt(id) ? [message] : [];
				},
			},
		};
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{ [channelId]: { engagement: "open" } },
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				return { engaged: policyEngages, turnId: policyEngages ? "turn-1" : null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: true }),
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		expect(completionFailures).toBe(0);
		expect(preparations).toBe(1);
		await adapter.cursorsFlushed;
		const failedRow = (JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>).find(
			(entry) => entry.messageId === id,
		);
		expect(failedRow?.completed).toBeUndefined();
		expect(failedRow?.request).toBeDefined();
		const initialSends = requests.filter((entry) => entry.verb === "chat.send");
		expect(initialSends).toHaveLength(1);
		expect(initialSends[0]?.params.images).toBeDefined();
		putSpy.mockRestore();

		// Restart with a policy that would now engage the same image: recovery must preserve
		// the durable decline and finalize the tombstone without sending a turn request.
		policyEngages = true;
		const restartedRequests: Array<{ verb: string; params: any }> = [];
		const restarted = gateway(
			cursorPath,
			async () => channel,
			restartedRequests,
			{ [channelId]: { engagement: "open" } },
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
				if (contextOnly) return { engaged: false, turnId: null };
				return { engaged: true, turnId: "turn-promoted" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: true }),
		);
		await bounded(restarted.recoverMissedMessages());
		await restarted.cursorsFlushed;
		expect(preparations).toBe(1);
		expect(restartedRequests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		const finalized = (JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>).find(
			(entry) => entry.messageId === id,
		);
		expect(finalized).toMatchObject({
			messageId: id,
			channelId,
			completed: true,
			declined: true,
			origin: { platform: "discord", kind: "channel", conversationId: channelId },
		});
		const restartedCursors = await loadRecoveryCursors(cursorPath);
		expect(restartedCursors.acknowledged[id]).toMatchObject({ declined: true });
	} finally {
		putSpy.mockRestore();
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("both declined dispositions full keeps decline across gateway restore and policy change", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-restore-cursor-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-restore-cursor";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const fences = Array.from({ length: 2_000 }, (_, index) => ({
		messageId: snowflakeFromTimestamp(now - 180_000 - (2_000 - index)),
		channelId,
		completed: true,
		completedAt: now,
		declined: true,
	}));
	const fallbacks = Array.from({ length: 2_000 }, (_, index) => ({
		messageId: snowflakeFromTimestamp(now - 240_000 - (2_000 - index)),
		channelId,
		completed: true,
		completedAt: now,
		declined: true,
		contextOnly: true,
	}));
	let identity = "old-db";
	let policyEngages = false;
	let preparations = 0;
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await writeFile(outboxPath, JSON.stringify([...fences, ...fallbacks]));
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: identity,
			recoveredThrough: { [channelId]: watermark },
		});
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single !== undefined) return single === id ? message : undefined;
					const after = historyAfter(query);
					return after === undefined || BigInt(after) < BigInt(id) ? [message] : [];
				},
			},
		};
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{ [channelId]: { engagement: "open" } },
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
				if (contextOnly) return { engaged: false, turnId: null };
				return policyEngages ? { engaged: true, turnId: "turn-promoted" } : { engaged: false, turnId: null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: policyEngages }),
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		expect(preparations).toBe(0);
		await adapter.cursorsFlushed;
		expect((JSON.parse(await readFile(outboxPath, "utf8")) as unknown[]).length).toBe(4_000);
		const firstSends = requests.filter((entry) => entry.verb === "chat.send");
		expect(firstSends).toHaveLength(1);
		expect(firstSends[0]?.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
		expect((await loadRecoveryCursors(cursorPath)).acknowledged[id]).toMatchObject({ declined: true });

		// A gateway database replacement drops gateway receipts, but the clamped cursor
		// declined record survives and rebuilds context-only ingestion; fences stay full.
		identity = "new-db";
		policyEngages = true;
		const restartedRequests: Array<{ verb: string; params: any }> = [];
		const restarted = gateway(
			cursorPath,
			async () => channel,
			restartedRequests,
			{ [channelId]: { engagement: "open" } },
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity } };
				const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
				if (contextOnly) return { engaged: false, turnId: null };
				return { engaged: true, turnId: "turn-promoted" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: true }),
		);
		await bounded(restarted.recoverMissedMessages());
		await restarted.cursorsFlushed;
		expect(preparations).toBe(0);
		expect(
			restartedRequests.filter(
				(entry) =>
					entry.verb === "chat.send" &&
					(entry.params.images !== undefined || entry.params.engagement?.contextOnly !== true),
			),
		).toEqual([]);
		expect(restartedRequests.filter((entry) => entry.verb === "chat.send").length).toBeGreaterThanOrEqual(1);
		expect((JSON.parse(await readFile(outboxPath, "utf8")) as unknown[]).length).toBe(4_000);
		expect((await loadRecoveryCursors(cursorPath)).acknowledged[id]).toMatchObject({
			declined: true,
			contextRepair: true,
		});
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("both declined dispositions full keeps retryable intent when cursor is unavailable and retries later", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-cursor-unavailable-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-cursor-unavailable";
	const now = Date.now();
	// Older than the 24h bootstrap window so recovery replays it without a watermark,
	// while still inside the 30d replay horizon where a declined fence matters.
	const id = snowflakeFromTimestamp(now - 2 * 24 * 60 * 60 * 1000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const fences = Array.from({ length: 2_000 }, (_, index) => ({
		messageId: snowflakeFromTimestamp(now - 180_000 - (2_000 - index)),
		channelId,
		completed: true,
		completedAt: now,
		declined: true,
	}));
	const fallbacks = Array.from({ length: 2_000 }, (_, index) => ({
		messageId: snowflakeFromTimestamp(now - 240_000 - (2_000 - index)),
		channelId,
		completed: true,
		completedAt: now,
		declined: true,
		contextOnly: true,
	}));
	const placeholder = {
		messageId: id,
		channelId,
		createdAt: now,
		sourceIdentity: imageSourceIdentity(message as never),
		sourceText: message.content,
		preflight: "pending",
	};
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		// Preflight-pending rows are admitted despite both declined pools being full.
		await writeFile(outboxPath, JSON.stringify([...fences, ...fallbacks, placeholder]));
		// An unreadable cursor store makes markDeclined return unavailable.
		await mkdir(cursorPath);
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single !== undefined) return single === id ? message : undefined;
					return [];
				},
			},
		};
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{ [channelId]: { engagement: "open" } },
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				return { engaged: false, turnId: null };
			},
			async () => ({ images: [image], notice: "" }),
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: false }),
		);
		// The active recovery pass is allowed to run without cursors (unlike live dispatch).
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(0);
		let rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(rows).toHaveLength(4_001);
		const retained = rows.find((row) => row.messageId === id);
		expect(retained).toMatchObject({ preflight: "declined", failureAt: expect.any(Number) });
		expect(retained?.completed).toBeUndefined();
		expect(retained?.declined).toBeUndefined();

		// Once the cursor store is repaired the retained intent settles with a durable
		// declined acknowledgement and only then acknowledges the message.
		await rm(cursorPath, { recursive: true, force: true });
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(now - 60_000) },
		});
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
		rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(rows).toHaveLength(4_000);
		expect(rows.find((row) => row.messageId === id)).toBeUndefined();
		expect((await loadRecoveryCursors(cursorPath)).acknowledged[id]).toMatchObject({ declined: true });
	} finally {
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("both declined dispositions full keeps retryable intent when cursor flush fails and retries later", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-cursor-flush-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-cursor-flush";
	const now = Date.now();
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const fences = Array.from({ length: 2_000 }, (_, index) => ({
		messageId: snowflakeFromTimestamp(now - 180_000 - (2_000 - index)),
		channelId,
		completed: true,
		completedAt: now,
		declined: true,
	}));
	const fallbacks = Array.from({ length: 2_000 }, (_, index) => ({
		messageId: snowflakeFromTimestamp(now - 240_000 - (2_000 - index)),
		channelId,
		completed: true,
		completedAt: now,
		declined: true,
		contextOnly: true,
	}));
	const requests: Array<{ verb: string; params: any }> = [];
	let failDeclinedSave = true;
	let declinedSaveFailures = 0;
	try {
		await writeFile(outboxPath, JSON.stringify([...fences, ...fallbacks]));
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(now - 90_000) },
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: { fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []) },
			}),
			requests,
			{ [channelId]: { engagement: "open" } },
			async () => ({ engaged: false, turnId: null }),
			async () => ({ images: [image], notice: "" }),
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: false }),
			async (path, state) => {
				if (failDeclinedSave && state.acknowledged[id]?.declined === true) {
					declinedSaveFailures++;
					throw Object.assign(new Error("EIO: cursor save failed"), { code: "EIO" });
				}
				await saveRecoveryCursors(path, state);
			},
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		await adapter.cursorsFlushed;
		expect(declinedSaveFailures).toBe(1);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(0);
		let rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(rows).toHaveLength(4_001);
		const placeholder = rows.find((row) => row.messageId === id);
		expect(placeholder).toMatchObject({ preflight: "declined", failureAt: expect.any(Number) });
		expect(placeholder?.completed).toBeUndefined();
		expect(placeholder?.declined).toBeUndefined();
		expect((await loadRecoveryCursors(cursorPath)).acknowledged[id]).toBeUndefined();

		// The decline now exists in memory only. A retry or recovery pass that sees it
		// while saves still fail must not treat it as durable evidence.
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(declinedSaveFailures).toBeGreaterThan(1);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(0);
		rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(rows).toHaveLength(4_001);
		expect(rows.find((row) => row.messageId === id)).toMatchObject({ preflight: "declined" });
		expect((await loadRecoveryCursors(cursorPath)).acknowledged[id]).toBeUndefined();

		// A later retry persists the declined acknowledgement before acknowledging.
		failDeclinedSave = false;
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		await adapter.cursorsFlushed;
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
		rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(rows).toHaveLength(4_000);
		expect(rows.find((row) => row.messageId === id)).toBeUndefined();
		expect((await loadRecoveryCursors(cursorPath)).acknowledged[id]).toMatchObject({ declined: true });
	} finally {
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("dual decline-fence persistence failure survives restart and policy change as context-only", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-dual-restart-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-dual-restart";
	const now = Date.now();
	// Older than the bootstrap lookback so durable replay runs without a cursor.
	const id = snowflakeFromTimestamp(now - 2 * 24 * 60 * 60 * 1000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const fences = Array.from({ length: 2_000 }, (_, index) => ({
		messageId: snowflakeFromTimestamp(now - 180_000 - (2_000 - index)),
		channelId,
		completed: true,
		completedAt: now,
		declined: true,
	}));
	const fallbacks = Array.from({ length: 2_000 }, (_, index) => ({
		messageId: snowflakeFromTimestamp(now - 240_000 - (2_000 - index)),
		channelId,
		completed: true,
		completedAt: now,
		declined: true,
		contextOnly: true,
	}));
	const placeholder = {
		messageId: id,
		channelId,
		createdAt: now,
		sourceIdentity: imageSourceIdentity(message as never),
		sourceText: message.content,
		preflight: "pending",
	};
	const requests: Array<{ verb: string; params: any }> = [];
	let policyEngages = false;
	const channel = {
		messages: {
			fetch: async (query: unknown) => {
				const single = singleFetchId(query);
				if (single !== undefined) return single === id ? message : undefined;
				const after = historyAfter(query);
				return !after || BigInt(after) < BigInt(id) ? [message] : [];
			},
		},
	};
	const requestImpl = async (verb: string, params: unknown) => {
		if (verb === "gateway.status") return { database: { identity: "test-db" } };
		if (verb !== "chat.send") return { engaged: false, turnId: null };
		const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
		if (contextOnly) return { engaged: false, turnId: null };
		return policyEngages ? { engaged: true, turnId: "turn-promoted" } : { engaged: false, turnId: null };
	};
	try {
		// Both local fence budgets are full and the cursor store is unreadable: the
		// decline fence cannot persist anywhere yet when preflight declines.
		await writeFile(outboxPath, JSON.stringify([...fences, ...fallbacks, placeholder]));
		await mkdir(cursorPath);
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{ [channelId]: { engagement: "open" } },
			requestImpl,
			async () => {
				throw new Error("image preparation must not run for a declined image");
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: policyEngages }),
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(0);
		let rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(rows).toHaveLength(4_001);
		expect(rows.find((row) => row.messageId === id)).toMatchObject({
			preflight: "declined",
			failureAt: expect.any(Number),
		});

		// Restart after repairing the cursor while the policy now engages. The
		// durable declined preflight disposition must keep recovery context-only.
		await rm(cursorPath, { recursive: true, force: true });
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(now - 90_000) },
		});
		policyEngages = true;
		const restartedRequests: Array<{ verb: string; params: any }> = [];
		const restarted = gateway(
			cursorPath,
			async () => channel,
			restartedRequests,
			{ [channelId]: { engagement: "open" } },
			requestImpl,
			async () => {
				throw new Error("image preparation must not run after restart");
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: policyEngages }),
		);
		await bounded(restarted.recoverMissedMessages());
		await restarted.cursorsFlushed;
		expect(
			restartedRequests.filter(
				(entry) =>
					entry.verb === "chat.send" &&
					(entry.params.images !== undefined || entry.params.engagement?.contextOnly !== true),
			),
		).toEqual([]);
		const sends = restartedRequests.filter((entry) => entry.verb === "chat.send");
		expect(sends.length).toBeGreaterThanOrEqual(1);
		for (const send of sends) expect(send.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
		rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(rows.find((row) => row.messageId === id)).toBeUndefined();
		expect((await loadRecoveryCursors(cursorPath)).acknowledged[id]).toMatchObject({ declined: true });
	} finally {
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("a failed final decline completion survives gateway restore without creating a turn", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-completion-restore-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-completion-restore";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	let identity = "old-db";
	let policyEngages = false;
	let preparations = 0;
	const originalPut = ImageOutbox.prototype.put;
	let completionFailures = 1;
	const putSpy = spyOn(ImageOutbox.prototype, "put").mockImplementation(async function (
		this: ImageOutbox,
		entry: PendingImage,
	) {
		if (entry.messageId === id && entry.completed === true && completionFailures > 0) {
			completionFailures--;
			throw Object.assign(new Error("EIO: completion write before rename"), { code: "EIO" });
		}
		return originalPut.call(this, entry);
	});
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await writeFile(outboxPath, "[]\n");
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: identity,
			recoveredThrough: { [channelId]: watermark },
		});
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single !== undefined) return single === id ? message : undefined;
					const after = historyAfter(query);
					return after === undefined || BigInt(after) < BigInt(id) ? [message] : [];
				},
			},
		};
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{ [channelId]: { engagement: "open" } },
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity } };
				return { engaged: policyEngages, turnId: policyEngages ? "turn-1" : null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: true }),
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		expect(completionFailures).toBe(0);
		expect(preparations).toBe(1);
		await adapter.cursorsFlushed;
		putSpy.mockRestore();

		identity = "new-db";
		policyEngages = true;
		const restartedRequests: Array<{ verb: string; params: any }> = [];
		const restarted = gateway(
			cursorPath,
			async () => channel,
			restartedRequests,
			{ [channelId]: { engagement: "open" } },
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity } };
				const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
				if (contextOnly) return { engaged: false, turnId: null };
				return { engaged: true, turnId: "turn-promoted" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: true }),
		);
		await bounded(restarted.recoverMissedMessages());
		await restarted.cursorsFlushed;
		expect(preparations).toBe(1);
		const sends = restartedRequests.filter((entry) => entry.verb === "chat.send");
		expect(sends.length).toBeGreaterThanOrEqual(1);
		for (const send of sends) {
			expect(send.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
			expect(send.params.images).toBeUndefined();
		}
		const finalized = (JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>).find(
			(entry) => entry.messageId === id,
		);
		expect(finalized).toMatchObject({
			messageId: id,
			channelId,
			completed: true,
			declined: true,
			origin: { platform: "discord", kind: "channel", conversationId: channelId },
		});
		expect((await loadRecoveryCursors(cursorPath)).acknowledged[id]).toMatchObject({
			declined: true,
			contextRepair: true,
		});
	} finally {
		putSpy.mockRestore();
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("a terminal declined image stays terminal after gateway restore context repair", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-terminal-restore-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-terminal-restore";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const terminalRow = {
		messageId: id,
		channelId,
		terminal: true,
		audited: true,
		origin: { platform: "discord", kind: "channel", conversationId: channelId },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		await writeFile(outboxPath, `${JSON.stringify([terminalRow])}\n`);
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: "old-db",
			recoveredThrough: { [channelId]: watermark },
			acknowledged: { [id]: { seq: 1, declined: true, contextRepair: true } },
		});
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single !== undefined) return single === id ? message : undefined;
					const after = historyAfter(query);
					return after === undefined || BigInt(after) < BigInt(id) ? [message] : [];
				},
			},
		};
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{ [channelId]: { engagement: "open" } },
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "new-db" } };
				return { engaged: true, turnId: "turn-promoted" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: true }),
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([terminalRow]);
	} finally {
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

for (const { name, error, advanceMs } of [
	{ name: "definitively refused", error: ["payload_too_large", "too large"], advanceMs: 0 },
	{ name: "unrecordable for 24 hours", error: ["verb_failed", "refused"], advanceMs: 25 * 60 * 60 * 1000 },
] as const) {
	test(`a declined image context ${name} is dead-lettered and releases later messages`, async () => {
		const home = await mkdtemp(join(tmpdir(), "discord-image-declined-context-refused-"));
		const held = holdRetryTimers();
		const cursorPath = join(home, "recovery-cursor.json");
		const outboxPath = join(home, "image-outbox.json");
		const channelId = "declined-context-refused";
		const id = snowflakeFromTimestamp(Date.now() - 60_000);
		const message = { ...dmMessage(id, channelId, true), channel: { id: channelId, name: "general" } };
		const requests: Array<{ verb: string; params: any }> = [];
		const realNow = Date.now;
		try {
			await writeFile(outboxPath, "[]\n");
			const adapter = gateway(
				cursorPath,
				async () => ({
					messages: { fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []) },
				}),
				requests,
				{},
				async (verb) => {
					if (verb === "chat.send") throw new ProtocolError(error[0], error[1]);
					return { engaged: false, turnId: null };
				},
				async () => ({ images: [image], notice: "" }),
				true,
				"unused-socket",
				async () => {},
				async () => ({ engaged: false }),
			);
			const engagement = decideInbound(message as never, bot, {});
			expect(engagement).toBeDefined();
			const initial = adapter.processImage(message as never, engagement!);
			let released = false;
			const waiter = adapter.waitForImage(message as never, initial).then(() => {
				released = true;
			});
			expect(await bounded(initial)).toBe("unavailable");
			expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
			expect(released).toBe(false);
			await adapter.cursorsFlushed;
			expect((await loadRecoveryCursors(cursorPath)).attempts[id]?.firstAt).toBeGreaterThan(0);
			Date.now = () => realNow() + advanceMs;
			expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("skip");
			await bounded(waiter);
			expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(3);
			await adapter.cursorsFlushed;
			expect(await readFile(cursorPath, "utf8")).toContain("declined image context refused");
			expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
				{
					messageId: id,
					channelId,
					completed: true,
					completedAt: expect.any(Number),
					declined: true,
					adapterDeclined: true,
					origin: { platform: "discord", kind: "channel", conversationId: channelId },
				},
			]);
		} finally {
			Date.now = realNow;
			held.cleanup();
			await rm(home, { recursive: true, force: true });
		}
	}, 12_000);
}

test("recovery keeps the cursor behind a declined image whose context record fails", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-context-cursor-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-context-recovery";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = {
		id,
		content: "look at this screenshot",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const channel = {
		messages: {
			fetch: async (query: unknown) => {
				if (singleFetchId(query) !== undefined) return message;
				const after = historyAfter(query);
				return !after || BigInt(after) < BigInt(id) ? [message] : [];
			},
		},
	};
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		await writeFile(outboxPath, "[]\n");
		await saveRecoveryCursors(cursorPath, { ...emptyCursors(), recoveredThrough: { [channelId]: watermark } });
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{ [channelId]: { engagement: "mention-open" } },
			async (verb, params) => {
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
				if (contextOnly && requests.filter((entry) => entry.verb === "chat.send").length === 1)
					throw new ProtocolError("verb_failed", "gateway temporarily unavailable");
				return { engaged: false, turnId: null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: false }),
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		expect((await loadRecoveryCursors(cursorPath)).recoveredThrough[channelId]).toBe(watermark);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
			{
				messageId: id,
				channelId,
				completed: true,
				completedAt: expect.any(Number),
				declined: true,
				declinedPending: true,
				origin: { platform: "discord", kind: "channel", conversationId: channelId },
			},
		]);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		expect((await loadRecoveryCursors(cursorPath)).recoveredThrough[channelId]).toBe(id);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
			{
				messageId: id,
				channelId,
				completed: true,
				completedAt: expect.any(Number),
				declined: true,
				origin: { platform: "discord", kind: "channel", conversationId: channelId },
			},
		]);
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(2);
		for (const send of sends) {
			expect(send.params.engagement.contextOnly).toBe(true);
			expect(send.params.images).toBeUndefined();
			expect(send.params.messageId).toBe(id);
			expect(send.params.text).toBe("look at this screenshot\n[image · photo.png]");
		}
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("recovery dead-letters a permanently refused declined context without wedging the cursor", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-context-recovery-refused-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-context-recovery-refused";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = {
		id,
		content: "look at this screenshot",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const channel = {
		messages: {
			fetch: async (query: unknown) => {
				if (singleFetchId(query) !== undefined) return message;
				const after = historyAfter(query);
				return !after || BigInt(after) < BigInt(id) ? [message] : [];
			},
		},
	};
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		await writeFile(outboxPath, "[]\n");
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: watermark },
		});
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{ [channelId]: { engagement: "mention-open" } },
			async (verb) => {
				if (verb === "chat.send") throw new ProtocolError("payload_too_large", "too large");
				return { engaged: false, turnId: null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: false }),
		);
		for (let pass = 0; pass < 2; pass++) {
			await bounded(adapter.recoverMissedMessages());
			await adapter.cursorsFlushed;
			expect((await loadRecoveryCursors(cursorPath)).recoveredThrough[channelId]).toBe(watermark);
		}
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect((await loadRecoveryCursors(cursorPath)).recoveredThrough[channelId]).toBe(id);
		expect(preparations).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(3);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
			{
				messageId: id,
				channelId,
				completed: true,
				completedAt: expect.any(Number),
				declined: true,
				adapterDeclined: true,
				origin: { platform: "discord", kind: "channel", conversationId: channelId },
			},
		]);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(3);
		for (const send of sends) {
			expect(send.params.engagement.contextOnly).toBe(true);
			expect(send.params.images).toBeUndefined();
		}
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a persisted image request replays even when the recovery cursor is unreadable", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-cursor-read-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "new-dm";
	const id = snowflakeFromTimestamp(Date.now() - 25 * 60 * 60 * 1000);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await mkdir(cursorPath);
		const request = {
			messageId: id,
			text: "look\n[image · photo.png]",
			origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
			engagement: { mentioned: false, group: false, authorId: "human" },
			images: [image],
		};
		await writeFile(join(home, "image-outbox.json"), JSON.stringify([{ messageId: id, channelId, request, dm: true }]));
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => (singleFetchId(query) === id ? dmMessage(id, channelId, true) : []),
				},
			}),
			requests,
		);
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([id]);
		expect(JSON.parse(await readFile(join(home, "image-outbox.json"), "utf8"))).toEqual([
			{ messageId: id, channelId, completed: true, completedAt: expect.any(Number), declined: true, dm: true },
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a fresh durable image waits for history when the recovery cursor is unreadable", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-cursor-read-fresh-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "fresh-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await mkdir(cursorPath);
		const request = {
			messageId: id,
			text: "look\n[image · photo.png]",
			origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
			engagement: { mentioned: false, group: false, authorId: "human" },
			images: [image],
		};
		await writeFile(join(home, "image-outbox.json"), JSON.stringify([{ messageId: id, channelId, request, dm: true }]));
		const adapter = gateway(cursorPath, async () => ({ messages: { fetch: async () => [] } }), requests);
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect(JSON.parse(await readFile(join(home, "image-outbox.json"), "utf8"))[0].messageId).toBe(id);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("an admitted source identity is retained across a restart before request persistence", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-source-retain-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "retained-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		await writeFile(
			join(home, "image-outbox.json"),
			JSON.stringify([
				{ messageId: id, channelId, dm: true, sourceIdentity: "attachment-old", sourceText: "describe this" },
			]),
		);
		const edited = dmMessage(id, channelId, true);
		edited.content = "describe this differently";
		const replacement: any = {
			name: "photo.png",
			contentType: "image/png",
			url: "https://cdn.discordapp.com/photo.png",
			id: "attachment-new",
		};
		edited.attachments = [replacement];
		const adapter = gateway(cursorPath, async () => ({ messages: { fetch: async () => [] } }), requests);
		const engagement = decideInbound(edited as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(edited as never, engagement!))).toBe("skip");
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect(JSON.parse(await readFile(join(home, "image-outbox.json"), "utf8"))[0].terminal).toBe(true);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a budget-refused live image releases ingress while retrying", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-budget-release-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "budget-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		await writeFile(outboxPath, JSON.stringify([{ messageId: id, channelId, dm: true }]));
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => message } }),
			[],
			{},
			undefined,
			async () => {
				throw new ImagePreparationBudgetError();
			},
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		const first = adapter.processImage(message as never, engagement!);
		const waiter = adapter.waitForImage(message as never, first);
		await bounded(waiter, 1_500);
		expect(await bounded(first)).toBe("unavailable");
		// The parked state is durable, so a restart cannot charge the work pool for bytes
		// that were never prepared.
		const parked = JSON.parse(await readFile(outboxPath, "utf8"));
		expect(parked[0]).toMatchObject({ deferred: true, failureAt: expect.any(Number) });
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a full deferred pool preserves the admitted image for retry after budget reset", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-budget-overflow-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "budget-overflow-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	// The parked pool is already at its global bound, spread across channels so no
	// single channel explains the refusal.
	const parked = Array.from({ length: 250 }, (_, index) => ({
		messageId: snowflakeFromTimestamp(Date.now() - 3_600_000 + index),
		channelId: `parked-${index % 5}`,
		deferred: true,
	}));
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		await writeFile(outboxPath, JSON.stringify([...parked, { messageId: id, channelId, dm: true }]));
		let exhausted = true;
		const requests: Array<{ verb: string; params: any }> = [];
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => message } }),
			requests,
			{},
			undefined,
			async () => {
				if (exhausted) throw new ImagePreparationBudgetError();
				return { images: [image], notice: "" };
			},
		);
		const engagement = decideInbound(message as never, bot, {});
		if (!engagement) throw new Error("expected the DM to engage");
		expect(await bounded(adapter.processImage(message as never, engagement))).toBe("unavailable");
		expect(adapter.deadLetters).toHaveLength(0);
		const persisted: PendingImage[] = JSON.parse(await readFile(outboxPath, "utf8"));
		expect(persisted.filter((entry) => entry.deferred)).toEqual(parked);
		const pending = persisted.find((entry) => entry.messageId === id);
		expect(pending?.failureAt).toEqual(expect.any(Number));
		expect(pending?.terminal).not.toBe(true);
		exhausted = false;
		expect(await bounded(adapter.processImage(message as never, engagement))).toBe("acked");
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(1);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a full work pool parks budget backpressure durably and releases ingress", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-full-pool-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "full-pool-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	const base = 1571558400000000000n;
	const work = Array.from({ length: 1_000 }, (_, index) => ({
		messageId: String(base + BigInt(index)),
		channelId: "work-channel",
	}));
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		await writeFile(outboxPath, JSON.stringify([...work, { messageId: id, channelId, dm: true }]));
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => message } }),
			[],
			{},
			undefined,
			async () => {
				throw new ImagePreparationBudgetError();
			},
		);
		const engagement = decideInbound(message as never, bot, {});
		if (!engagement) throw new Error("expected the DM to engage");
		const first = adapter.processImage(message as never, engagement);
		const waiter = adapter.waitForImage(message as never, first);
		// A parked row has no bytes and no authorization to wait for, so the ordered ingress
		// chain must not be held behind it even while the work pool is full.
		await bounded(waiter, 1_500);
		expect(await bounded(first)).toBe("unavailable");
		expect(adapter.deadLetters).toEqual([]);
		const persisted: Array<Record<string, unknown>> = JSON.parse(await readFile(outboxPath, "utf8"));
		expect(persisted.find((entry) => entry.messageId === id)).toMatchObject({
			deferred: true,
			failureAt: expect.any(Number),
		});
		expect(persisted.find((entry) => entry.messageId === id)?.terminal).toBeUndefined();
		// The parked row is charged to its own quota, so the authorized work pool keeps its
		// exact membership; no admitted intent was evicted to make room for backpressure.
		expect(persisted.filter((entry) => !entry.completed && !entry.terminal && entry.deferred !== true)).toHaveLength(
			1_000,
		);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a transient parked-write failure retries the intent instead of dead-lettering it", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-park-eio-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "park-eio-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	const originalPut = ImageOutbox.prototype.put;
	let failures = 1;
	const putSpy = spyOn(ImageOutbox.prototype, "put").mockImplementation(async function (
		this: ImageOutbox,
		entry: PendingImage,
	) {
		// Exactly one transient journal write failure, where local backpressure parks the
		// intent. A full parked pool is a capacity verdict; an I/O error is not.
		if (entry.messageId === id && entry.deferred === true && failures > 0) {
			failures--;
			throw Object.assign(new Error("EIO: i/o error, write"), { code: "EIO" });
		}
		return originalPut.call(this, entry);
	});
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		await writeFile(outboxPath, JSON.stringify([{ messageId: id, channelId, dm: true }]));
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					// The forced source fetch takes `{ message, force }`; the background recovery
					// history scan takes `{ after, limit }` and expects a collection-like page.
					fetch: async (query: unknown) => (singleFetchId(query) !== undefined ? message : new Map<string, unknown>()),
				},
			}),
			[],
			{},
			undefined,
			async () => {
				throw new ImagePreparationBudgetError();
			},
		);
		const engagement = decideInbound(message as never, bot, {});
		if (!engagement) throw new Error("expected the DM to engage");
		const first = adapter.processImage(message as never, engagement);
		const waiter = adapter.waitForImage(message as never, first);
		expect(await bounded(first)).toBe("unavailable");
		// A journal failure is not an unabsorbable backlog: the intent must stay recoverable,
		// with no dead letter and no terminal row.
		expect(adapter.deadLetters).toEqual([]);
		const failed: Array<Record<string, unknown>> = JSON.parse(await readFile(outboxPath, "utf8"));
		expect(failed.find((entry) => entry.messageId === id)?.terminal).toBeUndefined();
		// The scheduled retry re-parks the same durable id once the journal recovers.
		// Parking is two durable writes: the deferred marker, then the failure evidence
		// that starts the intent deadline. Wait for both so this observes the completed
		// hand-off instead of the window between them.
		const deadline = Date.now() + 8_000;
		let parked: Record<string, unknown> | undefined;
		while (Date.now() < deadline) {
			const rows: Array<Record<string, unknown>> = JSON.parse(await readFile(outboxPath, "utf8"));
			parked = rows.find((entry) => entry.messageId === id);
			if (parked?.deferred === true && typeof parked.failureAt === "number") break;
			await delay(25);
		}
		expect(parked).toMatchObject({ messageId: id, deferred: true, failureAt: expect.any(Number) });
		expect(parked?.terminal).toBeUndefined();
		expect(adapter.deadLetters).toEqual([]);
		// Parking is the durable hand-off: the conversation chain must not stay behind the
		// journal failure that delayed the park by one retry.
		await bounded(waiter, 8_000);
	} finally {
		putSpy.mockRestore();
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a restored parked row resumes once the image budget frees up", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-park-restart-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "restored-park-dm";
	const id = snowflakeFromTimestamp(Date.now() - 120_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		// A restart that happens while the shared image budget is exhausted leaves the intent
		// parked: no bytes were prepared, so the row must be retried, never lost or terminal.
		await writeFile(
			outboxPath,
			JSON.stringify([{ messageId: id, channelId, dm: true, deferred: true, failureAt: Date.now() }]),
		);
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					if (singleFetchId(query) !== undefined) return message;
					const after = historyAfter(query);
					return !after || BigInt(after) < BigInt(id) ? [message] : [];
				},
			},
		};
		const adapter = gateway(cursorPath, async () => channel, requests);
		await bounded(adapter.recoverMissedMessages());
		// The budget is available again, so the parked row is promoted into the work pool and
		// delivered with its exact id.
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([id]);
		const persisted = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(persisted.find((entry) => entry.messageId === id)).toMatchObject({ completed: true });
		expect(persisted.find((entry) => entry.messageId === id)?.deferred).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("terminal image rows are compacted only after the watermark passes them", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-compact-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "channel-1";
	const insideChannel = "channel-2";
	const recentChannel = "channel-3";
	const below = snowflakeFromTimestamp(Date.now() - 31 * 24 * 60 * 60 * 1000);
	const above = snowflakeFromTimestamp(Date.now() + 60_000);
	const inside = snowflakeFromTimestamp(Date.now() - 20 * 24 * 60 * 60 * 1000);
	const recent = snowflakeFromTimestamp(Date.now() - 8 * 24 * 60 * 60 * 1000);
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: {
				[channelId]: snowflakeFromTimestamp(Date.now() - 30 * 24 * 60 * 60 * 1000),
				[insideChannel]: snowflakeFromTimestamp(Date.now() - 19 * 24 * 60 * 60 * 1000),
				[recentChannel]: snowflakeFromTimestamp(Date.now() - 7 * 24 * 60 * 60 * 1000),
			},
		});
		await writeFile(
			join(home, "image-outbox.json"),
			JSON.stringify([
				{ messageId: below, channelId, terminal: true, audited: true },
				{ messageId: above, channelId, terminal: true, audited: true },
				{ messageId: inside, channelId: insideChannel, terminal: true, audited: true },
				{ messageId: recent, channelId: recentChannel, terminal: true, audited: true },
			]),
		);
		const adapter = gateway(cursorPath, async () => ({ messages: { fetch: async () => [] } }), []);
		await bounded(adapter.recoverMissedMessages());
		// `inside` (20 days) and `recent` (8 days) both sit past their channel's watermark but
		// still inside the 30-day replay horizon. A restore rewinds history by that horizon,
		// so their evidence must survive or the rejected image would be rediscovered as a
		// fresh send; only the 31-day row is past the retention window.
		expect(JSON.parse(await readFile(join(home, "image-outbox.json"), "utf8"))).toEqual([
			{ messageId: above, channelId, terminal: true, audited: true },
			{ messageId: inside, channelId: insideChannel, terminal: true, audited: true },
			{ messageId: recent, channelId: recentChannel, terminal: true, audited: true },
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a gateway-unavailable image intent records its failure clock and expires", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-noclient-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "new-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		const request = {
			messageId: id,
			text: "look\n[image · photo.png]",
			origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
			engagement: { mentioned: false, group: false, authorId: "human" },
			images: [image],
		};
		const outboxPath = join(home, "image-outbox.json");
		await writeFile(outboxPath, JSON.stringify([{ messageId: id, channelId, request, dm: true }]));
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => [] } }),
			requests,
			{},
			undefined,
			undefined,
			false,
		);
		const message = dmMessage(id, channelId, true);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		const afterFailure = JSON.parse(await readFile(outboxPath, "utf8"));
		expect(afterFailure[0].failureAt).toEqual(expect.any(Number));
		await writeFile(outboxPath, JSON.stringify([{ ...afterFailure[0], failureAt: Date.now() - 25 * 60 * 60 * 1000 }]));
		const restarted = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => [] } }),
			requests,
			{},
			undefined,
			undefined,
			false,
		);
		expect(await bounded(restarted.processImage(message as never, engagement!))).toBe("skip");
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect(restarted.deadLetters.map((entry) => entry.messageId)).toEqual([id]);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
			{ messageId: id, channelId, terminal: true, audited: true, dm: true },
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a retried image adopts its persisted thread destination", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-origin-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "origin-guild";
	const threadOrigin = {
		platform: "discord",
		kind: "thread",
		conversationId: "thread-1",
		parentId: channelId,
	};
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const inbound = {
		id,
		content: "describe this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general" },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		await writeFile(
			outboxPath,
			JSON.stringify([{ messageId: id, channelId, origin: threadOrigin, createdAt: Date.now(), live: true }]),
		);
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === id ? inbound : undefined;
						return [inbound];
					},
				},
			}),
			requests,
			{
				[channelId]: { engagement: "open" },
			},
		);
		await bounded(adapter.recoverMissedMessages());
		const send = requests.find((entry) => entry.verb === "chat.send");
		expect(send?.params.origin).toMatchObject({ kind: "thread", conversationId: "thread-1" });
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("restoring a completed thread-bound image replays to its persisted thread", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-restore-thread-destination-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const parentId = snowflakeFromTimestamp(Date.now() - 86_400_000);
	const imageId = snowflakeFromTimestamp(Date.now() - 60_000);
	const watermark = snowflakeFromTimestamp(Date.now() - 30_000);
	const threadOrigin = {
		platform: "discord",
		kind: "thread",
		conversationId: "thread-image",
		parentId,
		threadVisibility: "private",
	};
	const source = {
		id: imageId,
		content: "<@bot> describe this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: parentId, isDMBased: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: "old-db",
			recoveredThrough: { [parentId]: watermark },
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: imageId,
					channelId: parentId,
					completed: true,
					completedAt: Date.now(),
					origin: threadOrigin,
				},
			]),
		);
		const adapter = gateway(
			cursorPath,
			async (id) => {
				if (id === parentId)
					return {
						messages: {
							fetch: async (query: unknown) => {
								const single = singleFetchId(query);
								if (single !== undefined) return single === imageId ? source : undefined;
								const after = historyAfter(query);
								return after && BigInt(after) < BigInt(imageId) ? [source] : [];
							},
						},
						threads: {
							fetchActive: async () => ({ threads: new Map(), hasMore: false }),
							fetchArchived: async () => ({ threads: new Map(), hasMore: false }),
						},
					};
				return { messages: { fetch: async () => [] } };
			},
			requests,
			{ [parentId]: { engagement: "open", threadOnMention: true } },
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "new-db" } } : { engaged: true, turnId: "turn-1" },
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends.map((entry) => entry.params.messageId)).toEqual([imageId]);
		expect(sends[0]?.params.origin).toEqual(threadOrigin);
		const persisted = JSON.parse(await readFile(outboxPath, "utf8")) as Array<{
			origin?: unknown;
			completed?: boolean;
		}>;
		expect(persisted.find((entry) => entry.completed === true)?.origin).toEqual(threadOrigin);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("completed DM tombstones are rebound into recovery targets before invalidation", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-restore-dm-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { other: snowflakeFromTimestamp(Date.now() - 60_000) },
			gatewayDbIdentity: "0:0",
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: snowflakeFromTimestamp(Date.now() - 60_000),
					channelId: "lost-dm",
					dm: true,
					completed: true,
					completedAt: Date.now(),
				},
			]),
		);
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => [] } }),
			[],
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "new-db" } } : { engaged: false, turnId: null },
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect((await loadRecoveryCursors(cursorPath)).knownDms["lost-dm"]).toBeDefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
});

test("a restore rediscovers an in-window completed DM evicted from knownDms", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-restore-evicted-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "evicted-dm";
	const id = snowflakeFromTimestamp(Date.now() - 8 * 24 * 60 * 60 * 1000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	const fetched: string[] = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { other: snowflakeFromTimestamp(Date.now() - 60_000) },
			knownDms: Object.fromEntries(
				Array.from({ length: 100 }, (_, index) => [
					`known-${index}`,
					{ lastSeenAt: new Date().toISOString(), seq: index + 1 },
				]),
			),
			sequence: 100,
			gatewayDbIdentity: "0:0",
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: id,
					channelId,
					dm: true,
					completed: true,
					completedAt: Date.now() - 8 * 24 * 60 * 60 * 1000,
				},
			]),
		);
		const adapter = gateway(
			cursorPath,
			async (requested: string) => {
				fetched.push(requested);
				return {
					messages: {
						fetch: async (query: unknown) => {
							const single = singleFetchId(query);
							if (single !== undefined) return single === id ? message : undefined;
							return requested === channelId ? [message] : [];
						},
					},
				};
			},
			requests,
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "new-db" } } : { engaged: false, turnId: null },
			async () => ({ images: [image], notice: "" }),
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(fetched).toContain(channelId);
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([id]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
});

test("a restore keeps declined DM tombstones as fences when policy later allows the sender", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-restore-declined-dm-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-dm";
	const forgotten = "forgotten-declined-dm";
	const id = snowflakeFromTimestamp(Date.now() - 120_000);
	const forgottenId = snowflakeFromTimestamp(Date.now() - 240_000);
	const watermark = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	const fetched: string[] = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
			gatewayDbIdentity: "old-db",
		});
		const tombstones = [
			{
				messageId: id,
				channelId,
				dm: true,
				completed: true,
				completedAt: Date.now(),
				declined: true,
				sourceIdentity: imageSourceIdentity(message),
				sourceText: "describe this",
			},
			{
				messageId: forgottenId,
				channelId: forgotten,
				dm: true,
				completed: true,
				completedAt: Date.now(),
				declined: true,
				adapterDeclined: true,
			},
		];
		await writeFile(outboxPath, JSON.stringify(tombstones));
		const adapter = gateway(
			cursorPath,
			async (requested: string) => {
				fetched.push(requested);
				return {
					messages: {
						fetch: async (query: unknown) => {
							const single = singleFetchId(query);
							if (single !== undefined) return single === id ? message : undefined;
							const after = historyAfter(query);
							return requested === channelId && after && BigInt(after) < BigInt(id) ? [message] : [];
						},
					},
				};
			},
			requests,
			{},
			// The restored database now allows this sender, so only the tombstone fence can stop the replay.
			async (verb, params) =>
				verb === "gateway.status"
					? { database: { identity: "new-db" } }
					: (params as { engagement?: { contextOnly?: boolean } } | undefined)?.engagement?.contextOnly === true
						? { engaged: false, turnId: null }
						: { engaged: true, turnId: "turn-1" },
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(fetched).toContain(channelId);
		expect(fetched).not.toContain(forgotten);
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params).toMatchObject({
			messageId: id,
			engagement: { contextOnly: true },
		});
		expect(sends[0]?.params.images).toBeUndefined();
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual(tombstones);
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors.gatewayDbIdentity).toBe("new-db");
		expect(cursors.knownDms[forgotten]).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
});

test("a restore repairs context for an evicted gateway-declined DM but not adapter-declined rows", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-restore-context-dm-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const gatewayChannelId = "evicted-gateway-declined-dm";
	const adapterChannelId = "evicted-adapter-declined-dm";
	const id = snowflakeFromTimestamp(Date.now() - 120_000);
	const adapterId = snowflakeFromTimestamp(Date.now() - 240_000);
	const gatewayMessage = dmMessage(id, gatewayChannelId, true);
	const adapterMessage = dmMessage(adapterId, adapterChannelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	const fetched: string[] = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { other: snowflakeFromTimestamp(Date.now() - 60_000) },
			knownDms: Object.fromEntries(
				Array.from({ length: 100 }, (_, index) => [
					`known-${index}`,
					{ lastSeenAt: new Date().toISOString(), seq: index + 1 },
				]),
			),
			sequence: 100,
			gatewayDbIdentity: "old-db",
		});
		const gatewayTombstone = {
			messageId: id,
			channelId: gatewayChannelId,
			dm: true,
			completed: true,
			completedAt: Date.now(),
			declined: true,
			sourceIdentity: imageSourceIdentity(gatewayMessage),
			sourceText: "describe this",
		};
		const adapterTombstone = {
			messageId: adapterId,
			channelId: adapterChannelId,
			dm: true,
			completed: true,
			completedAt: Date.now(),
			declined: true,
			adapterDeclined: true,
		};
		await writeFile(outboxPath, JSON.stringify([gatewayTombstone, adapterTombstone]));
		const adapter = gateway(
			cursorPath,
			async (requested: string) => {
				fetched.push(requested);
				return {
					messages: {
						fetch: async (query: unknown) => {
							const single = singleFetchId(query);
							if (single !== undefined)
								return single === id ? gatewayMessage : single === adapterId ? adapterMessage : undefined;
							const after = historyAfter(query);
							if (requested === gatewayChannelId && after && BigInt(after) < BigInt(id)) return [gatewayMessage];
							if (requested === adapterChannelId && after && BigInt(after) < BigInt(adapterId)) return [adapterMessage];
							return [];
						},
					},
				};
			},
			requests,
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "new-db" } } : { engaged: false, turnId: null },
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(fetched).toContain(gatewayChannelId);
		expect(fetched).not.toContain(adapterChannelId);
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params).toMatchObject({
			messageId: id,
			engagement: { contextOnly: true },
		});
		expect(sends[0]?.params.images).toBeUndefined();
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([gatewayTombstone, adapterTombstone]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
});

test("restored declined guild-image context repair holds newer live ingress until repair settles", async () => {
	const channelId = "channel-declined-race";
	const now = Date.now();
	const imageId = snowflakeFromTimestamp(now - 120_000);
	const liveId = snowflakeFromTimestamp(now - 20_000);
	const olderMessage = {
		id: imageId,
		content: "look at this screenshot",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const historyStarted = deferred();
	const releaseHistory = deferred();
	let historyHeld = false;
	const sent: Array<{ messageId: string; contextOnly: boolean }> = [];
	const adapter = await startRestartedAdapter({
		imageId,
		channels: { [channelId]: { engagement: "open" } },
		cursor: {
			...emptyCursors(),
			gatewayDbIdentity: "old-db",
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(now - 90_000) },
		},
		outbox: [
			{
				messageId: imageId,
				channelId,
				completed: true,
				completedAt: now - 60_000,
				declined: true,
				origin: { platform: "discord", kind: "channel", conversationId: channelId },
			},
		],
		sources: { [imageId]: olderMessage },
		history: async (_requested, after) => {
			if (!historyHeld) {
				historyHeld = true;
				historyStarted.release();
				await releaseHistory.promise;
			}
			return !after || BigInt(after) < BigInt(imageId) ? [olderMessage] : [];
		},
		chatSend: async (messageId, params) => {
			const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
			sent.push({ messageId, contextOnly });
			return contextOnly ? { engaged: false, turnId: null } : { engaged: true, turnId: `turn-${messageId}` };
		},
	});
	try {
		// The restore reconciliation has settled and the history pass is paused before it
		// fetches the older image source; newer same-channel ingress now arrives.
		await bounded(historyStarted.promise);
		adapter.discord()!.emit("messageCreate", liveGuildText(liveId, channelId, "what was on my screen?") as never);
		await eventually(() => sent.some((entry) => entry.messageId === liveId));
		expect(sent).toEqual([
			{ messageId: imageId, contextOnly: true },
			{ messageId: liveId, contextOnly: false },
		]);
		const rows = JSON.parse(
			await readFile(join(adapter.home, "adapters", "discord", "image-outbox.json"), "utf8"),
		) as Array<Record<string, unknown>>;
		expect(rows).toEqual([
			{
				messageId: imageId,
				channelId,
				completed: true,
				completedAt: now - 60_000,
				declined: true,
				origin: { platform: "discord", kind: "channel", conversationId: channelId },
			},
		]);
	} finally {
		releaseHistory.release();
		await delay(20);
		await adapter.restore();
	}
}, 20_000);

test("a restore repairs declined guild-image context at its resolved thread origin", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-declined-thread-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const parentId = "channel-declined-parent";
	const threadId = "thread-declined-origin";
	const id = snowflakeFromTimestamp(Date.now() - 120_000);
	const watermark = snowflakeFromTimestamp(Date.now() - 60_000);
	const origin = {
		platform: "discord",
		kind: "thread",
		conversationId: threadId,
		parentId,
		threadVisibility: "public",
	};
	const message = {
		id,
		content: "describe this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: parentId, name: "general" },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [parentId]: watermark },
			gatewayDbIdentity: "old-db",
		});
		const tombstone = {
			messageId: id,
			channelId: parentId,
			completed: true,
			completedAt: Date.now(),
			declined: true,
			origin,
		};
		await writeFile(outboxPath, JSON.stringify([tombstone]));
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						if (singleFetchId(query) === id) return message;
						const after = historyAfter(query);
						return after && BigInt(after) < BigInt(id) ? [message] : [];
					},
				},
			}),
			requests,
			{ [parentId]: { engagement: "open" } },
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "new-db" } } : { engaged: false, turnId: null },
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params).toMatchObject({
			messageId: id,
			origin,
			engagement: { contextOnly: true },
		});
		expect(sends[0]?.params.images).toBeUndefined();
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([tombstone]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
});

test("a late lower-snowflake live image cannot deadlock ingress behind held earlier work", async () => {
	const fetchSpy = spyOn(globalThis, "fetch").mockImplementation(
		(async () => new Response(png, { headers: { "content-type": "image/png" } })) as unknown as typeof fetch,
	);
	const now = Date.now();
	const channelId = "dm-late-lower-image";
	const textId = snowflakeFromTimestamp(now - 80_000);
	const highId = snowflakeFromTimestamp(now - 20_000);
	const lowId = snowflakeFromTimestamp(now - 40_000);
	const textStarted = deferred();
	const releaseText = deferred();
	const sent: string[] = [];
	const adapter = await startRestartedAdapter({
		imageId: highId,
		cursor: {
			...emptyCursors(),
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			sequence: 1,
		},
		outbox: [],
		sources: {
			[highId]: dmMessage(highId, channelId, true),
			[lowId]: dmMessage(lowId, channelId, true),
		},
		chatSend: async (messageId) => {
			if (messageId === textId) {
				textStarted.release();
				await releaseText.promise;
			}
			sent.push(messageId);
			return { engaged: true, turnId: `turn-${messageId}` };
		},
	});
	try {
		adapter.discord()!.emit("messageCreate", liveDmText(textId, channelId, "held earlier text") as never);
		await bounded(textStarted.promise);
		// H is higher-snowflake and admitted first; L is lower-snowflake and admitted while H is queued.
		adapter.discord()!.emit("messageCreate", dmMessage(highId, channelId, true) as never);
		adapter.discord()!.emit("messageCreate", dmMessage(lowId, channelId, true) as never);
		await delay(150);
		releaseText.release();
		await eventually(() => sent.length === 3, 12_000);
		expect(sent[0]).toBe(textId);
		expect(new Set(sent)).toEqual(new Set([textId, highId, lowId]));
		expect(sent.indexOf(highId)).toBeLessThan(sent.indexOf(lowId));
	} finally {
		releaseText.release();
		fetchSpy.mockRestore();
		await adapter.restore();
	}
}, 20_000);

test("expired completed rows outside every recovery target are reclaimed", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-reclaim-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const orphanId = snowflakeFromTimestamp(Date.now() - 31 * 86400000);
	const durableId = snowflakeFromTimestamp(Date.now() - 120_000);
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { other: snowflakeFromTimestamp(Date.now() - 60_000) },
			gatewayDbIdentity: "0:0",
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: orphanId,
					channelId: "unconfigured-orphan",
					completed: true,
					completedAt: Date.now(),
				},
				{
					// Durable scope: this channel has a watermark, so a later pass can read
					// it even though neither config nor knownDms names it.
					messageId: durableId,
					channelId: "other",
					completed: true,
					completedAt: Date.now() - 60_000,
				},
			]),
		);
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => [] } }),
			[],
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "0:0" } } : { engaged: false, turnId: null },
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
			{
				messageId: durableId,
				channelId: "other",
				completed: true,
				completedAt: expect.any(Number),
			},
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a recent declined guild fence outside every recovery target is kept until the replay horizon", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-declined-reclaim-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const now = Date.now();
	const recent = {
		messageId: snowflakeFromTimestamp(now - 120_000),
		channelId: "unconfigured-declined",
		completed: true,
		completedAt: now,
		declined: true,
		origin: { platform: "discord", kind: "channel", conversationId: "unconfigured-declined" },
	};
	// Declined rows are the only fence protecting a replay after a later channel
	// reconfiguration; once the source is past the replay horizon it protects nothing.
	const aged = {
		messageId: snowflakeFromTimestamp(now - 31 * 86400000),
		channelId: "unconfigured-declined-aged",
		completed: true,
		completedAt: now,
		declined: true,
	};
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { other: snowflakeFromTimestamp(now - 60_000) },
			gatewayDbIdentity: "0:0",
		});
		await writeFile(outboxPath, JSON.stringify([recent, aged]));
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => [] } }),
			[],
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "0:0" } } : { engaged: false, turnId: null },
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([recent]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("aged completed DMs are reclaimed without a watermark and release the completion quota", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-reclaim-dm-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const now = Date.now();
	const aged = now - 31 * 86400000;
	// A DM that aged out of the bounded known-DM set has no watermark, so ordinary
	// watermark compaction can never reach these rows.
	const agedRows = Array.from({ length: 10_000 }, (_, index) => ({
		messageId: String(((BigInt(aged) - 1_420_070_400_000n) << 22n) + BigInt(index)),
		channelId: `gone-dm-${index % 100}`,
		dm: true,
		completed: true,
		completedAt: aged,
	}));
	const recentId = snowflakeFromTimestamp(now - 120_000);
	const recent = { messageId: recentId, channelId: "live-dm", dm: true, completed: true, completedAt: now };
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { other: snowflakeFromTimestamp(now - 60_000) },
			gatewayDbIdentity: "0:0",
		});
		await writeFile(outboxPath, JSON.stringify([...agedRows, recent]));
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => [] } }),
			[],
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "0:0" } } : { engaged: false, turnId: null },
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		// Recent completion evidence still guards a restore replay; only rows no rewind
		// can reach are dropped.
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([recent]);
		// Ten thousand reclaimed rows are one horizon of DMs, not a permanent quota
		// wall: a new image intent must be admitted without manual intervention.
		await expect(
			new ImageOutbox(outboxPath).put({ messageId: snowflakeFromTimestamp(now), channelId: "new-dm", dm: true }),
		).resolves.toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 20_000);

test("a restore never displaces recent live known DMs with completed tombstones", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-restore-cap-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const recent = new Date(Date.now() - 60_000).toISOString();
	const knownDms = Object.fromEntries(
		Array.from({ length: 100 }, (_, index) => [`dm-${index}`, { lastSeenAt: recent, seq: index + 1 }]),
	);
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { other: snowflakeFromTimestamp(Date.now() - 60_000) },
			knownDms,
			sequence: 100,
			gatewayDbIdentity: "0:0",
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: snowflakeFromTimestamp(Date.now() - 24 * 60 * 60 * 1000),
					channelId: "dm-a",
					dm: true,
					completed: true,
					completedAt: Date.now() - 24 * 60 * 60 * 1000,
				},
				{
					messageId: snowflakeFromTimestamp(Date.now() - 48 * 60 * 60 * 1000),
					channelId: "dm-b",
					dm: true,
					completed: true,
					completedAt: Date.now() - 48 * 60 * 60 * 1000,
				},
			]),
		);
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => [] } }),
			[],
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "new-db" } } : { engaged: false, turnId: null },
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(Object.keys(cursors.knownDms)).toHaveLength(100);
		expect(cursors.knownDms["dm-0"]).toBeDefined();
		expect(cursors.knownDms["dm-a"]).toBeUndefined();
		expect(cursors.knownDms["dm-b"]).toBeUndefined();
		expect(cursors.sequence).toBeGreaterThanOrEqual(100);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("incomplete thread discovery never reclaims completed evidence", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-incomplete-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const parent = {
		messages: { fetch: async () => [] },
		threads: {
			fetchActive: async () => {
				throw new Error("temporary thread discovery failure");
			},
			fetchArchived: async () => ({ threads: [], hasMore: false }),
		},
	};
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { "channel-1": snowflakeFromTimestamp(Date.now() - 60_000) },
			gatewayDbIdentity: "0:0",
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: snowflakeFromTimestamp(Date.now() - 60_000),
					channelId: "orphan-thread",
					completed: true,
					completedAt: Date.now(),
				},
			]),
		);
		const adapter = gateway(
			cursorPath,
			async () => parent,
			[],
			{ "channel-1": { engagement: "open" } },
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "0:0" } } : { engaged: false, turnId: null },
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toHaveLength(1);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a restore keeps the newest completed DM tombstones when one slot is free", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-restore-recency-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const recent = new Date(Date.now() - 60_000).toISOString();
	const knownDms = Object.fromEntries(
		Array.from({ length: 99 }, (_, index) => [`dm-${index}`, { lastSeenAt: recent, seq: index + 1 }]),
	);
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { other: snowflakeFromTimestamp(Date.now() - 60_000) },
			knownDms,
			sequence: 99,
			gatewayDbIdentity: "0:0",
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: snowflakeFromTimestamp(Date.now() - 24 * 60 * 60 * 1000),
					channelId: "dm-a",
					dm: true,
					completed: true,
					completedAt: Date.now() - 24 * 60 * 60 * 1000,
				},
				{
					messageId: snowflakeFromTimestamp(Date.now() - 48 * 60 * 60 * 1000),
					channelId: "dm-b",
					dm: true,
					completed: true,
					completedAt: Date.now() - 48 * 60 * 60 * 1000,
				},
			]),
		);
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => [] } }),
			[],
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "new-db" } } : { engaged: false, turnId: null },
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(Object.keys(cursors.knownDms)).toHaveLength(100);
		expect(cursors.knownDms["dm-0"]).toBeDefined();
		// The newer completion holds the only free slot; the older one is behind it.
		expect(cursors.knownDms["dm-a"]).toBeDefined();
		expect(cursors.knownDms["dm-b"]).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("persistent partial thread discovery stops driving retries but never reclaims", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-partial-bounded-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const parent = {
		messages: { fetch: async () => [] },
		threads: {
			fetchActive: async () => {
				throw new Error("temporary thread discovery failure");
			},
			fetchArchived: async () => ({ threads: [], hasMore: false }),
		},
	};
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { "channel-1": snowflakeFromTimestamp(Date.now() - 60_000) },
			gatewayDbIdentity: "0:0",
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: snowflakeFromTimestamp(Date.now() - 60_000),
					channelId: "orphan-thread",
					completed: true,
					completedAt: Date.now(),
				},
			]),
		);
		const adapter = gateway(
			cursorPath,
			async () => parent,
			[],
			{ "channel-1": { engagement: "open" } },
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "0:0" } } : { engaged: false, turnId: null },
		);
		const warnings: string[] = [];
		const originalWarn = console.warn;
		console.warn = (...args: unknown[]) => {
			warnings.push(args.map(String).join(" "));
		};
		try {
			// A retry timer from an earlier pass may add a pass of its own; four awaited
			// passes guarantee the bounded attempt count is reached either way.
			for (let pass = 0; pass < 4; pass++) {
				await bounded(adapter.recoverMissedMessages());
				await adapter.cursorsFlushed;
			}
		} finally {
			console.warn = originalWarn;
		}
		expect(warnings.some((line) => line.includes("quarantined partial thread discovery"))).toBe(true);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toHaveLength(1);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a failed cursor checkpoint preserves completed DM evidence until restore can retry", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-restore-durable-dm-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const row = { messageId: id, channelId: "lost-dm", dm: true, completed: true, completedAt: Date.now() };
	try {
		await saveRecoveryCursors(cursorPath, { ...emptyCursors(), gatewayDbIdentity: "old-db" });
		await writeFile(outboxPath, JSON.stringify([row]));
		const requests: Array<{ verb: string; params: any }> = [];
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => [] } }),
			requests,
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "new-db" } } : { engaged: false, turnId: null },
			undefined,
			undefined,
			undefined,
			undefined,
			undefined,
			async () => {
				throw new Error("simulated cursor checkpoint failure");
			},
		);
		await bounded(adapter.recoverMissedMessages());
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([row]);
		expect((await loadRecoveryCursors(cursorPath)).knownDms["lost-dm"]).toBeUndefined();
		expect(adapter.recoveryRetryPending).toBe(true);

		const restarted = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						if (singleFetchId(query) !== undefined) return dmMessage(id, "lost-dm", true);
						const after = historyAfter(query);
						return !after || BigInt(after) < BigInt(id) ? [dmMessage(id, "lost-dm", true)] : [];
					},
				},
			}),
			requests,
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "new-db" } } : { engaged: false, turnId: null },
		);
		await bounded(restarted.recoverMissedMessages());
		expect((await loadRecoveryCursors(cursorPath)).knownDms["lost-dm"]).toBeDefined();
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([id]);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toMatchObject([
			{ messageId: id, dm: true, completed: true },
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
});

test("restore preserves and visits DM targets beyond the known-DM cap", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-restore-dm-overflow-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const now = Date.now();
	const rows = Array.from({ length: 101 }, (_, index) => ({
		messageId: snowflakeFromTimestamp(now - 60_000 + index),
		channelId: `dm-${index}`,
		dm: true,
		completed: true,
		completedAt: now,
	}));
	const fetched = new Set<string>();
	try {
		await saveRecoveryCursors(cursorPath, { ...emptyCursors(), gatewayDbIdentity: "old-db" });
		await writeFile(outboxPath, JSON.stringify(rows));
		const adapter = gateway(
			cursorPath,
			async (id) => {
				fetched.add(id);
				throw new Error("temporarily unavailable");
			},
			[],
			{},
			async (verb) => (verb === "gateway.status" ? { database: { identity: "new-db" } } : {}),
		);
		await bounded(adapter.recoverMissedMessages(), 30_000);
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(Object.keys(cursors.knownDms)).toHaveLength(100);
		expect(fetched.size).toBe(101);
		const pending = JSON.parse(await readFile(outboxPath, "utf8")) as Array<{ channelId: string; completed?: boolean }>;
		expect(new Set(pending.map((entry) => entry.channelId))).toEqual(new Set(rows.map((entry) => entry.channelId)));
		expect(pending.every((entry) => !entry.completed)).toBe(true);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 35_000);

test("audited terminal rows in unconfigured channels get a recovery watermark and are reclaimed", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-terminal-orphan-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "unconfigured-channel";
	// Use a message older than 30 days (IMAGE_REPLAY_RETENTION_MS) to verify compaction
	const id = snowflakeFromTimestamp(Date.now() - 31 * 24 * 60 * 60 * 1000);
	const message = { ...dmMessage(id, channelId, true), channel: { id: channelId } };
	let channelFetches = 0;
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(Date.now() - 32 * 24 * 60 * 60 * 1000) },
		});
		await writeFile(outboxPath, JSON.stringify([{ messageId: id, channelId, terminal: true, audited: true }]));
		const adapter = gateway(
			cursorPath,
			async () => {
				channelFetches++;
				return {
					messages: {
						fetch: async ({ after }: { after?: string }) => (!after || BigInt(after) < BigInt(id) ? [message] : []),
					},
				};
			},
			requests,
		);
		await bounded(adapter.recoverMissedMessages());
		expect(channelFetches).toBe(1);
		expect(requests.filter((entry) => entry.verb !== "gateway.status")).toEqual([]);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([]);
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors.recoveredThrough[channelId] ?? cursors.quarantined[channelId]?.watermark).toBe(id);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
});

test("an edited caption or replaced attachment is not mixed with refreshed image bytes", async () => {
	for (const edit of ["caption", "attachment"] as const) {
		const home = await mkdtemp(join(tmpdir(), "discord-image-refresh-snapshot-"));
		const cleanupTimers = trackTimers();
		const cursorPath = join(home, "recovery-cursor.json");
		const channelId = "snapshot-dm";
		const id = snowflakeFromTimestamp(Date.now() - 60_000);
		const message = dmMessage(id, channelId, true);
		const fresh =
			edit === "caption"
				? { ...message, content: "edited caption" }
				: {
						...message,
						attachments: [
							{ name: "replacement.png", contentType: "image/png", url: "https://cdn.discordapp.com/new.png" },
						],
					};
		let preparations = 0;
		const requests: Array<{ verb: string; params: any }> = [];
		try {
			await saveRecoveryCursors(cursorPath, emptyCursors());
			const adapter = gateway(
				cursorPath,
				async () => ({ messages: { fetch: async () => fresh } }),
				requests,
				{},
				undefined,
				async () => {
					preparations++;
					if (preparations === 1) throw new DiscordImagePreparationError("retryable", undefined, true);
					return { images: [image], notice: "" };
				},
			);
			const engagement = decideInbound(message as never, bot, {});
			expect(engagement).toBeDefined();
			expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("skip");
			expect(preparations).toBe(1);
			expect(requests).toEqual([]);
			expect(adapter.deadLetters.map((entry) => entry.summary)).toContain(
				"image source changed after the message was edited",
			);
		} finally {
			cleanupTimers();
			await rm(home, { recursive: true, force: true });
		}
	}
});

test("completed DM tombstones do not refresh recovery recency", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-recency-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		await writeFile(
			outboxPath,
			JSON.stringify([{ messageId: id, channelId: "old-dm", completed: true, completedAt: Date.now(), dm: true }]),
		);
		const adapter = gateway(cursorPath, async () => ({ messages: { fetch: async () => [] } }), []);
		await bounded(adapter.recoverMissedMessages());
		expect((await loadRecoveryCursors(cursorPath)).knownDms["old-dm"]).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("legacy populated cursors rewind on the first gateway identity", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-legacy-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "legacy-dm";
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(Date.now() - 60_000) },
		});
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => [] } }),
			[],
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "first-db" } } : { engaged: false, turnId: null },
		);
		await bounded(adapter.recoverMissedMessages());
		const cursors = await loadRecoveryCursors(cursorPath);
		const watermark = cursors.recoveredThrough[channelId] ?? cursors.quarantined[channelId]?.watermark;
		expect(watermark).toBeDefined();
		expect(BigInt(watermark!)).toBeLessThan(BigInt(snowflakeFromTimestamp(Date.now() - 29 * 24 * 60 * 60 * 1000)));
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a legacy ACK-only image stays unresolved instead of completing context-only when policy now admits it", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-legacy-ack-context-image-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "legacy-ack-dm";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		await writeFile(outboxPath, "[]\n");
		const { gatewayDbIdentity: _identity, ...legacy } = emptyCursors();
		await saveRecoveryCursors(cursorPath, {
			...legacy,
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			// Base adapters persisted the transport ACK without recording whether it
			// opened a turn or only ingested context, and the base gateway wrote no
			// decline receipt for that context-only path.
			acknowledged: { [id]: { seq: 2 } },
			sequence: 2,
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === id ? message : undefined;
						const after = historyAfter(query);
						return !after || BigInt(after) < BigInt(id) ? [message] : [];
					},
				},
			}),
			requests,
			{},
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "first-db" } };
				if (verb === "gateway.adapterRecovery") return { recorded: true, acceptedMessageIds: [] };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
				return contextOnly ? { engaged: false, turnId: null } : { engaged: true, turnId: "turn-promoted" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			undefined,
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(preparations).toBe(0);
		// Missing legacy evidence may have been context-only: neither replay it as a
		// turn nor fabricate a context-only completion before evidence resolves it.
		expect(sends).toEqual([]);
		const acknowledged = (await loadRecoveryCursors(cursorPath)).acknowledged[id];
		expect(acknowledged).toMatchObject({ legacyUnresolved: true });
		expect(acknowledged?.declined).toBeUndefined();
		expect(acknowledged?.contextRepair).toBeUndefined();
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("an accepted legacy image is reconciled without duplication", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-legacy-ack-accepted-image-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "legacy-accepted-dm";
	const now = Date.now();
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = dmMessage(id, channelId, true);
	const request = imageRequest(id, channelId);
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		await writeFile(
			outboxPath,
			JSON.stringify([{ messageId: id, channelId, request, completed: true, completedAt: now - 50_000, dm: true }]),
		);
		const { gatewayDbIdentity: _identity, ...legacy } = emptyCursors();
		await saveRecoveryCursors(cursorPath, {
			...legacy,
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(now - 90_000) },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			acknowledged: { [id]: { seq: 1 } },
			sequence: 1,
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === id ? message : undefined;
						const after = historyAfter(query);
						return !after || BigInt(after) < BigInt(id) ? [message] : [];
					},
				},
			}),
			requests,
			{},
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "first-db" } };
				if (verb === "gateway.adapterRecovery")
					return {
						recorded: true,
						acceptedMessageIds: (params as { messageIds: string[] }).messageIds,
					};
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				return { engaged: true, turnId: "turn-duplicate" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			undefined,
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors.acknowledged[id]).toBeDefined();
		expect(cursors.acknowledged[id]?.declined).toBeUndefined();
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<PendingImage>;
		expect(rows).toMatchObject([{ messageId: id, completed: true }]);
		expect(rows[0]?.declined).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("an accepted legacy image root still reconciles its thread origin", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-legacy-accepted-image-root-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "legacy-root-channel";
	const now = Date.now();
	const id = snowflakeFromTimestamp(now - 60_000);
	const threadId = snowflakeFromTimestamp(now - 30_000);
	let created = 0;
	const parentOrigin = { platform: "discord", kind: "channel", conversationId: channelId } as const;
	const message = {
		id,
		content: `describe this <@${bot.id}>`,
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		guild: { name: "guild" },
		mentions: { has: (user: unknown) => user === bot },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
		createdTimestamp: now - 60_000,
		startThread: async () => {
			created++;
			return { id: threadId };
		},
	};
	const request = {
		messageId: id,
		text: message.content,
		images: [image],
		origin: parentOrigin,
		engagement: { mentioned: true, group: true, authorId: "human" },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	const channel = {
		messages: {
			fetch: async (query: unknown) => {
				const single = singleFetchId(query);
				if (single !== undefined) return single === id ? message : undefined;
				const after = historyAfter(query);
				return !after || BigInt(after) < BigInt(id) ? [message] : [];
			},
		},
	};
	try {
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: id,
					channelId,
					request,
					origin: parentOrigin,
					sourceIdentity: imageSourceIdentity(message as never),
					sourceText: message.content,
					completed: true,
					completedAt: now - 50_000,
				},
			]),
		);
		const { gatewayDbIdentity: _identity, ...legacy } = emptyCursors();
		await saveRecoveryCursors(cursorPath, {
			...legacy,
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(now - 90_000) },
			acknowledged: { [id]: { seq: 1 } },
			sequence: 1,
		});
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{ [channelId]: { engagement: "open" } },
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "first-db" } };
				if (verb === "gateway.adapterRecovery")
					return { recorded: true, acceptedMessageIds: (params as { messageIds: string[] }).messageIds };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				return { engaged: true, turnId: "turn-root" };
			},
			undefined,
			true,
			"unused-socket",
			async () => {},
			undefined,
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(created).toBe(1);
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params).toMatchObject({
			messageId: id,
			images: [image],
			origin: { platform: "discord", kind: "thread", conversationId: threadId, parentId: channelId },
		});
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors.acknowledged[id]).toBeDefined();
		expect(cursors.acknowledged[id]?.declined).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test.each([
	["already exists", { code: 160004 }],
	["times out", { name: "AbortError" }],
])(
	"a source-less legacy image root ACK reconciles its existing thread before completing (thread creation %s)",
	async (_case, failure) => {
		const home = await mkdtemp(join(tmpdir(), "discord-legacy-source-less-image-root-"));
		const cleanupTimers = trackTimers();
		const cursorPath = join(home, "recovery-cursor.json");
		const outboxPath = join(home, "image-outbox.json");
		const channelId = "legacy-source-less-root-channel";
		const now = Date.now();
		const id = snowflakeFromTimestamp(now - 60_000);
		const threadId = id;
		const parentOrigin = { platform: "discord", kind: "channel", conversationId: channelId } as const;
		const threadOrigin = {
			platform: "discord",
			kind: "thread",
			conversationId: threadId,
			parentId: channelId,
			threadVisibility: "public",
		} as const;
		const message = {
			id,
			content: `<@${bot.id}> describe this`,
			author: { id: "human", username: "human", bot: false },
			channel: { id: channelId, name: "general", isDMBased: () => false },
			guild: { name: "guild" },
			mentions: { has: (user: unknown) => user === bot },
			attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
			createdTimestamp: now - 60_000,
			startThread: async () => {
				throw Object.assign(new Error("thread creation failed"), failure);
			},
		};
		const thread = {
			id: threadId,
			parentId: channelId,
			type: 11,
			isThread: () => true,
			isDMBased: () => false,
			messages: { fetch: async () => [] },
		};
		const parent = {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single !== undefined) return single === id ? message : undefined;
					return [];
				},
			},
		};
		const requests: Array<{ verb: string; params: any }> = [];
		try {
			await writeFile(outboxPath, "[]\n");
			await saveRecoveryCursors(cursorPath, {
				...emptyCursors(),
				recoveredThrough: { [channelId]: snowflakeFromTimestamp(now) },
				acknowledged: { [id]: { seq: 1, originKey: originKey(parentOrigin) } },
				sequence: 1,
			});
			const adapter = gateway(
				cursorPath,
				async (requestedId) => (requestedId === channelId ? parent : thread),
				requests,
				{ [channelId]: { engagement: "open", threadOnMention: true } },
				async (verb, params) => {
					if (verb === "gateway.status") return { database: { identity: "test-db" } };
					if (verb === "gateway.adapterRecovery") {
						const query = params as { complete?: boolean; messageIds?: string[]; cursor?: string };
						if (query.messageIds !== undefined) return { recorded: true, acceptedMessageIds: query.messageIds };
						if (query.complete === true) return { recorded: true };
						return {
							recorded: true,
							pendingThreadRoots: query.cursor === undefined ? [{ messageId: id, channelId }] : [],
						};
					}
					if (verb !== "chat.send") return { engaged: false, turnId: null };
					return { engaged: true, turnId: "turn-root" };
				},
				undefined,
				true,
				"unused-socket",
				async () => {},
				(params) =>
					(params as { messageId?: string }).messageId !== undefined
						? { engaged: true, duplicate: true }
						: { engaged: true },
				undefined,
				["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
			);
			await bounded(adapter.recoverMissedMessages());
			await adapter.cursorsFlushed;
			const sends = requests.filter((entry) => entry.verb === "chat.send");
			expect(sends).toHaveLength(1);
			expect(sends[0]?.params).toMatchObject({ messageId: id, images: [image], origin: threadOrigin });
			const cursors = await loadRecoveryCursors(cursorPath);
			expect(cursors.acknowledged[id]?.sourceIdentity).toBe(imageSourceIdentity(message as never));
			expect(cursors.acknowledged[id]?.sourceText).toBe(message.content);
			expect(cursors.acknowledged[id]?.declined).toBeUndefined();
		} finally {
			cleanupTimers();
			await rm(home, { recursive: true, force: true });
		}
	},
	12_000,
);

test("a never-acknowledged image still recovers after a gateway database restore", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-unacked-image-restore-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "unacked-restore-dm";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		await writeFile(outboxPath, "[]\n");
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: "old-db",
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			sequence: 1,
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === id ? message : undefined;
						const after = historyAfter(query);
						return !after || BigInt(after) < BigInt(id) ? [message] : [];
					},
				},
			}),
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "new-db" } };
				if (verb === "chat.send") return { engaged: true, turnId: "turn-recovered" };
				return { engaged: false, turnId: null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(preparations).toBe(1);
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends.map((entry) => entry.params)).toMatchObject([{ messageId: id, images: [image] }]);
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors.gatewayDbIdentity).toBe("new-db");
		expect(cursors.acknowledged[id]).toBeDefined();
		expect(cursors.acknowledged[id]?.declined).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("an exact image-content conflict on legacy rewind retires the image and releases subsequent messages", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-legacy-conflict-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "legacy-conflict-dm";
	const now = Date.now();
	const imageId = snowflakeFromTimestamp(now - 2 * 24 * 60 * 60 * 1000);
	const textId = snowflakeFromTimestamp(now - 60_000);
	const messages = [dmMessage(imageId, channelId, true), dmMessage(textId, channelId)];
	const requests: Array<{ verb: string; params: any }> = [];
	const conflict = "messageId was already accepted with different image content";
	try {
		const { gatewayDbIdentity: _identity, ...legacy } = emptyCursors();
		await saveRecoveryCursors(cursorPath, {
			...legacy,
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(now - 30_000) },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			sequence: 1,
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return messages.find((message) => message.id === single);
						const after = historyAfter(query);
						return messages.filter((message) => !after || BigInt(message.id) > BigInt(after));
					},
				},
			}),
			requests,
			{},
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "first-db" } };
				if (verb === "chat.send" && (params as { messageId: string }).messageId === imageId)
					throw Object.assign(new Error(conflict), { code: "invalid_params" });
				return { engaged: true, turnId: "turn-text" };
			},
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([
			imageId,
			textId,
		]);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toMatchObject([
			{ messageId: imageId, terminal: true, audited: true },
		]);
		expect(adapter.deadLetters.find((entry) => entry.messageId === imageId)?.summary).toContain(conflict);
		expect((await loadRecoveryCursors(cursorPath)).recoveredThrough[channelId]).toBe(textId);
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(2);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a restored DM replay never evicts a live known DM", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-restore-replay-cap-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const recent = new Date(Date.now() - 60_000).toISOString();
	const completedAt = Date.now() - 60 * 60 * 1000;
	const row = {
		messageId: snowflakeFromTimestamp(completedAt),
		channelId: "dm-a",
		dm: true,
		completed: true,
		completedAt,
	};
	const message = dmMessage(row.messageId, "dm-a", true);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			knownDms: Object.fromEntries(
				Array.from({ length: 100 }, (_, index) => [`dm-${index}`, { lastSeenAt: recent, seq: index + 1 }]),
			),
			sequence: 100,
			gatewayDbIdentity: "0:0",
		});
		await writeFile(outboxPath, JSON.stringify([row]));
		const adapter = gateway(
			cursorPath,
			async (id) =>
				id === "dm-a"
					? {
							messages: {
								fetch: async (query: unknown) => (singleFetchId(query) !== undefined ? message : [message]),
							},
						}
					: { messages: { fetch: async () => [] } },
			requests,
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "new-db" } } : { engaged: true, turnId: "turn-1" },
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(Object.keys(cursors.knownDms)).toHaveLength(100);
		expect(cursors.knownDms["dm-0"]).toBeDefined();
		// The restored target replays from the outbox row, never from a promoted slot.
		expect(cursors.knownDms["dm-a"]).toBeUndefined();
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([
			row.messageId,
		]);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toMatchObject([
			{ messageId: row.messageId, completed: true, dm: true },
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a request-bearing restored DM retry never evicts a live DM", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-restore-replay-retry-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const recent = new Date(Date.now() - 60_000).toISOString();
	const completedAt = Date.now() - 60 * 60 * 1000;
	const id = snowflakeFromTimestamp(completedAt);
	const request = {
		messageId: id,
		text: "describe this\n[image · photo.png]",
		images: [image],
		origin: { platform: "discord", kind: "dm", conversationId: "dm-a", peerId: "human" },
		engagement: { mentioned: false, group: false, authorId: "human" },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			// The watermark is past the intent, so the request retry runs instead of
			// deferring behind a history pass.
			recoveredThrough: { "dm-a": snowflakeFromTimestamp(Date.now()) },
			knownDms: Object.fromEntries(
				Array.from({ length: 100 }, (_, index) => [`dm-${index}`, { lastSeenAt: recent, seq: index + 1 }]),
			),
			sequence: 100,
			gatewayDbIdentity: "0:0",
		});
		// The state left after a restored replay prepared its message and the first send
		// failed: the persisted request still carries the restore marker.
		await writeFile(
			outboxPath,
			JSON.stringify([{ messageId: id, channelId: "dm-a", dm: true, restored: true, request, failureAt: Date.now() }]),
		);
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: { fetch: async (query: unknown) => (singleFetchId(query) === id ? dmMessage(id, "dm-a", true) : []) },
			}),
			requests,
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "0:0" } } : { engaged: true, turnId: "turn-1" },
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(Object.keys(cursors.knownDms)).toHaveLength(100);
		expect(cursors.knownDms["dm-0"]).toBeDefined();
		expect(cursors.knownDms["dm-a"]).toBeUndefined();
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([id]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 20_000);

test("reversed durable request rows below the watermark replay in snowflake order", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-reversed-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "dm-reversed";
	const olderId = snowflakeFromTimestamp(Date.now() - 180_000);
	const newerId = snowflakeFromTimestamp(Date.now() - 120_000);
	const watermark = snowflakeFromTimestamp(Date.now() - 60_000);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		// Journal insertion order is the reverse of Discord order: the newer intent was
		// admitted first. Durable replay must not send it ahead of its predecessor.
		await writeFile(
			outboxPath,
			JSON.stringify([
				{ messageId: newerId, channelId, request: imageRequest(newerId, channelId) },
				{ messageId: olderId, channelId, request: imageRequest(olderId, channelId) },
			]),
		);
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					return single === undefined ? [] : dmMessage(single, channelId, true);
				},
			},
		};
		const adapter = gateway(cursorPath, async () => channel, requests);
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([
			olderId,
			newerId,
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("an older repairable source failure holds a newer durable send in the same conversation", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-hold-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "dm-held";
	const olderId = snowflakeFromTimestamp(Date.now() - 180_000);
	const newerId = snowflakeFromTimestamp(Date.now() - 120_000);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(Date.now() - 60_000) },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{ messageId: newerId, channelId, request: imageRequest(newerId, channelId) },
				{ messageId: olderId, channelId },
			]),
		);
		const denied = Object.assign(new Error("Missing Access"), { code: 50_001, status: 403 });
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single === undefined) return [];
					if (single === olderId) throw denied;
					return dmMessage(single, channelId, true);
				},
			},
		};
		const adapter = gateway(cursorPath, async () => channel, requests);
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as PendingImage[];
		expect(rows.find((entry) => entry.messageId === olderId)?.failureAt).toBeNumber();
		expect(rows.find((entry) => entry.messageId === newerId)?.completed).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("an older requestless intent is replayed before a newer durable request", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-requestless-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "dm-requestless";
	const olderId = snowflakeFromTimestamp(Date.now() - 180_000);
	const newerId = snowflakeFromTimestamp(Date.now() - 120_000);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(Date.now() - 60_000) },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{ messageId: newerId, channelId, request: imageRequest(newerId, channelId) },
				{ messageId: olderId, channelId },
			]),
		);
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					return single === undefined ? [] : dmMessage(single, channelId, true);
				},
			},
		};
		const adapter = gateway(cursorPath, async () => channel, requests);
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([
			olderId,
			newerId,
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("an unavailable conversation does not hold durable sends in an unrelated conversation", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-unrelated-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const blockedId = "dm-blocked";
	const healthyId = "dm-healthy";
	const blockedMessageId = snowflakeFromTimestamp(Date.now() - 180_000);
	const healthyMessageId = snowflakeFromTimestamp(Date.now() - 120_000);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		const watermark = snowflakeFromTimestamp(Date.now() - 60_000);
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [blockedId]: watermark, [healthyId]: watermark },
			knownDms: {
				[blockedId]: { lastSeenAt: new Date().toISOString(), seq: 1 },
				[healthyId]: { lastSeenAt: new Date().toISOString(), seq: 2 },
			},
			sequence: 2,
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{ messageId: healthyMessageId, channelId: healthyId, request: imageRequest(healthyMessageId, healthyId) },
				{ messageId: blockedMessageId, channelId: blockedId },
			]),
		);
		const denied = Object.assign(new Error("Missing Access"), { code: 50_001, status: 403 });
		const channelFor = (channelId: string) => ({
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single === undefined) return [];
					if (channelId === blockedId) throw denied;
					return dmMessage(single, channelId, true);
				},
			},
		});
		const adapter = gateway(cursorPath, async (id) => channelFor(id), requests);
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([
			healthyMessageId,
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a budget-parked predecessor keeps the documented ordering exception", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-parked-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "dm-parked";
	const olderId = snowflakeFromTimestamp(Date.now() - 180_000);
	const newerId = snowflakeFromTimestamp(Date.now() - 120_000);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(Date.now() - 60_000) },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{ messageId: newerId, channelId, request: imageRequest(newerId, channelId) },
				{ messageId: olderId, channelId, deferred: true },
			]),
		);
		const denied = Object.assign(new Error("Missing Access"), { code: 50_001, status: 403 });
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single === undefined) return [];
					if (single === olderId) throw denied;
					return dmMessage(single, channelId, true);
				},
			},
		};
		const adapter = gateway(cursorPath, async () => channel, requests);
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([
			newerId,
		]);
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as PendingImage[];
		expect(rows.find((entry) => entry.messageId === olderId)?.deferred).toBe(true);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("an armed image retry cannot overtake an older unavailable intent in the same conversation", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-retry-hold-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "dm-retry-hold";
	const olderId = snowflakeFromTimestamp(Date.now() - 180_000);
	const newerId = snowflakeFromTimestamp(Date.now() - 120_000);
	const watermark = snowflakeFromTimestamp(Date.now() - 60_000);
	const requests: Array<{ verb: string; params: any }> = [];
	const sent: string[] = [];
	let sourceRepaired = false;
	let newerAttempts = 0;
	const denied = Object.assign(new Error("Missing Access"), { code: 50_001, status: 403 });
	const channel = {
		messages: {
			fetch: async (query: unknown) => {
				const single = singleFetchId(query);
				if (single === undefined) return [];
				if (single === olderId && !sourceRepaired) throw denied;
				return dmMessage(single, channelId, true);
			},
		},
	};
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{ messageId: newerId, channelId, request: imageRequest(newerId, channelId), live: true },
				{ messageId: olderId, channelId },
			]),
		);
		// Constructed after the durable fixtures so its first cursor load sees them.
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{},
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const messageId = (params as { messageId: string }).messageId;
				// A per-payload rejection keeps the gateway link up: one failed attempt is
				// enough to arm the intent's own retry closure without a reconnect. The gate
				// is limited to the pre-repair phase so the ordered drain after the older
				// intent is repaired is not poisoned by the arming failure.
				if (messageId === newerId && !sourceRepaired && newerAttempts++ === 0)
					throw Object.assign(new Error("payload too large"), { code: "payload_too_large" });
				sent.push(messageId);
				return { engaged: false, turnId: null };
			},
		);
		const passes = trackRecoveryPasses(adapter);
		const scheduled = trackScheduledRetries(adapter);
		try {
			const live = dmMessage(newerId, channelId, true);
			const engagement = decideInbound(live as never, bot, {});
			expect(engagement).toBeDefined();
			// The prior live attempt fails, arming this intent's timer while the older
			// requestless intent in the same conversation is still unavailable.
			expect(await bounded(adapter.processImage(live as never, engagement!))).toBe("unavailable");
			const retries = held.retries();
			expect(retries).toHaveLength(1);
			expect(retries[0].delay).toBe(RECOVERY_RETRY_BASE_MS);

			retries[0].fire();
			await bounded(passes.passes[0]);
			// The recovery pass itself held the newer intent behind the unavailable older one.
			expect(sent).toEqual([]);
			const overtaking = scheduled.outcomes.get(newerId);
			if (overtaking) await bounded(overtaking);
			// The timer's individual closure ran afterwards and must not send past it either.
			expect(sent).toEqual([]);
			const rows = JSON.parse(await readFile(outboxPath, "utf8")) as PendingImage[];
			expect(rows.find((entry) => entry.messageId === olderId)?.failureAt).toBeNumber();
			expect(rows.find((entry) => entry.messageId === newerId)?.completed).toBeUndefined();

			sourceRepaired = true;
			await bounded(adapter.recoverMissedMessages());
			await eventually(() => sent.includes(olderId) && sent.includes(newerId));
			expect(sent).toEqual([olderId, newerId]);
		} finally {
			scheduled.restore();
			passes.restore();
		}
	} finally {
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("an armed image retry still sends when its unavailable predecessor is in another conversation", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-retry-unrelated-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const blockedId = "dm-retry-blocked";
	const healthyId = "dm-retry-healthy";
	const olderId = snowflakeFromTimestamp(Date.now() - 180_000);
	const newerId = snowflakeFromTimestamp(Date.now() - 120_000);
	const watermark = snowflakeFromTimestamp(Date.now() - 60_000);
	const requests: Array<{ verb: string; params: any }> = [];
	const sent: string[] = [];
	let newerAttempts = 0;
	const denied = Object.assign(new Error("Missing Access"), { code: 50_001, status: 403 });
	const channelFor = (channelId: string) => ({
		messages: {
			fetch: async (query: unknown) => {
				const single = singleFetchId(query);
				if (single === undefined) return [];
				if (channelId === blockedId && single === olderId) throw denied;
				return dmMessage(single, channelId, true);
			},
		},
	});
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [blockedId]: watermark, [healthyId]: watermark },
			knownDms: {
				[blockedId]: { lastSeenAt: new Date().toISOString(), seq: 1 },
				[healthyId]: { lastSeenAt: new Date().toISOString(), seq: 2 },
			},
			sequence: 2,
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{ messageId: olderId, channelId: blockedId, request: imageRequest(olderId, blockedId) },
				{ messageId: newerId, channelId: healthyId, request: imageRequest(newerId, healthyId), live: true },
			]),
		);
		// Constructed after the durable fixtures so its first cursor load sees them.
		const adapter = gateway(
			cursorPath,
			async (id) => channelFor(id),
			requests,
			{},
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const messageId = (params as { messageId: string }).messageId;
				if (messageId === newerId && newerAttempts++ === 0)
					throw Object.assign(new Error("payload too large"), { code: "payload_too_large" });
				sent.push(messageId);
				return { engaged: false, turnId: null };
			},
		);
		const passes = trackRecoveryPasses(adapter);
		const scheduled = trackScheduledRetries(adapter);
		try {
			const live = dmMessage(newerId, healthyId, true);
			const engagement = decideInbound(live as never, bot, {});
			expect(engagement).toBeDefined();
			expect(await bounded(adapter.processImage(live as never, engagement!))).toBe("unavailable");
			const retries = held.retries();
			expect(retries).toHaveLength(1);
			retries[0].fire();
			await bounded(passes.passes[0]);
			const overtaking = scheduled.outcomes.get(newerId);
			if (overtaking) await bounded(overtaking);
			// A blocked conversation must not hold a healthy one through the timer path either.
			expect(sent).toEqual([newerId]);
			const rows = JSON.parse(await readFile(outboxPath, "utf8")) as PendingImage[];
			expect(rows.find((entry) => entry.messageId === olderId)?.failureAt).toBeNumber();
			expect(rows.find((entry) => entry.messageId === olderId)?.completed).toBeUndefined();
			expect(rows.find((entry) => entry.messageId === newerId)?.completed).toBe(true);
		} finally {
			scheduled.restore();
			passes.restore();
		}
	} finally {
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("an armed image retry still sends past a budget-parked predecessor", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-retry-parked-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "dm-retry-parked";
	const olderId = snowflakeFromTimestamp(Date.now() - 180_000);
	const newerId = snowflakeFromTimestamp(Date.now() - 120_000);
	const watermark = snowflakeFromTimestamp(Date.now() - 60_000);
	const requests: Array<{ verb: string; params: any }> = [];
	const sent: string[] = [];
	let newerAttempts = 0;
	const denied = Object.assign(new Error("Missing Access"), { code: 50_001, status: 403 });
	const channel = {
		messages: {
			fetch: async (query: unknown) => {
				const single = singleFetchId(query);
				if (single === undefined) return [];
				if (single === olderId) throw denied;
				return dmMessage(single, channelId, true);
			},
		},
	};
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{ messageId: newerId, channelId, request: imageRequest(newerId, channelId), live: true },
				{ messageId: olderId, channelId, deferred: true },
			]),
		);
		// Constructed after the durable fixtures so its first cursor load sees them.
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{},
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const messageId = (params as { messageId: string }).messageId;
				if (messageId === newerId && newerAttempts++ === 0)
					throw Object.assign(new Error("payload too large"), { code: "payload_too_large" });
				sent.push(messageId);
				return { engaged: false, turnId: null };
			},
		);
		const passes = trackRecoveryPasses(adapter);
		const scheduled = trackScheduledRetries(adapter);
		try {
			const live = dmMessage(newerId, channelId, true);
			const engagement = decideInbound(live as never, bot, {});
			expect(engagement).toBeDefined();
			expect(await bounded(adapter.processImage(live as never, engagement!))).toBe("unavailable");
			const retries = held.retries();
			expect(retries).toHaveLength(1);
			retries[0].fire();
			await bounded(passes.passes[0]);
			const overtaking = scheduled.outcomes.get(newerId);
			if (overtaking) await bounded(overtaking);
			// Parked backpressure is not deliverable work and must not hold the newer send.
			expect(sent).toEqual([newerId]);
			const rows = JSON.parse(await readFile(outboxPath, "utf8")) as PendingImage[];
			expect(rows.find((entry) => entry.messageId === olderId)?.deferred).toBe(true);
			expect(rows.find((entry) => entry.messageId === olderId)?.completed).toBeUndefined();
			expect(rows.find((entry) => entry.messageId === newerId)?.completed).toBe(true);
		} finally {
			scheduled.restore();
			passes.restore();
		}
	} finally {
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("a history-armed image retry does not bypass a horizon that a restore moved behind it", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-order-retry-horizon-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "dm-retry-horizon";
	const olderId = snowflakeFromTimestamp(Date.now() - 120_000);
	const newerId = snowflakeFromTimestamp(Date.now() - 60_000);
	const watermark = snowflakeFromTimestamp(Date.now() - 90_000);
	const requests: Array<{ verb: string; params: any }> = [];
	const sent: string[] = [];
	let identity = "old-db";
	let olderTextBroken = true;
	let newerAttempts = 0;
	const channel = {
		messages: {
			fetch: async (query: unknown) => {
				const single = singleFetchId(query);
				if (single !== undefined) return dmMessage(single, channelId, single === newerId);
				const after = historyAfter(query);
				if (after === undefined) return [];
				// The first pass starts above the older message; the restore rewind extends the
				// replay window behind it, so the next pass must deliver it first.
				if (BigInt(after) < BigInt(olderId))
					return [dmMessage(olderId, channelId), dmMessage(newerId, channelId, true)];
				if (BigInt(after) < BigInt(newerId)) return [dmMessage(newerId, channelId, true)];
				return [];
			},
		},
	};
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: "old-db",
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(
			outboxPath,
			JSON.stringify([{ messageId: newerId, channelId, request: imageRequest(newerId, channelId) }]),
		);
		// Constructed after the durable fixtures so its first cursor load sees them.
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{},
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const messageId = (params as { messageId: string }).messageId;
				if (messageId === olderId) {
					if (olderTextBroken) throw Object.assign(new Error("temporarily unavailable"), { status: 503 });
					sent.push(messageId);
					return { engaged: false, turnId: null };
				}
				if (messageId === newerId && newerAttempts++ === 0)
					throw Object.assign(new Error("payload too large"), { code: "payload_too_large" });
				sent.push(messageId);
				return { engaged: false, turnId: null };
			},
		);
		const passes = trackRecoveryPasses(adapter);
		const scheduled = trackScheduledRetries(adapter);
		try {
			// The history pass reaches the newer intent and its delivery fails, so the armed
			// retry keeps the ordered context of a pass that never completed the watermark.
			await bounded(adapter.recoverMissedMessages());
			expect(sent).toEqual([]);
			const retries = held.retries();
			expect(retries).toHaveLength(2);
			// The delivery's image retry is armed before the pass arms its own backoff.
			const imageRetry = retries[0];
			expect(imageRetry.delay).toBe(RECOVERY_RETRY_BASE_MS);

			// A gateway database restore rewinds the watermark behind the newer intent and
			// re-exposes an older message that has to be replayed first.
			identity = "restored-db";
			imageRetry.fire();
			await bounded(passes.passes[1]);
			// The post-restore history pass held the newer intent above the rewound horizon.
			expect(sent).toEqual([]);
			const overtaking = scheduled.outcomes.get(newerId);
			if (overtaking) await bounded(overtaking);
			// The armed retry may not reuse the stale ordered context to overtake it.
			expect(sent).toEqual([]);
			const rows = JSON.parse(await readFile(outboxPath, "utf8")) as PendingImage[];
			expect(rows.find((entry) => entry.messageId === newerId)?.completed).toBeUndefined();

			olderTextBroken = false;
			await bounded(adapter.recoverMissedMessages());
			await eventually(() => sent.includes(olderId) && sent.includes(newerId));
			expect(sent).toEqual([olderId, newerId]);
		} finally {
			scheduled.restore();
			passes.restore();
		}
	} finally {
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("a restored unresolved image gates newer live text while unrelated conversations keep flowing", async () => {
	const channelId = "dm-restored-barrier";
	const otherChannelId = "dm-unrelated-barrier";
	const now = Date.now();
	const imageId = snowflakeFromTimestamp(now - 120_000);
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const liveId = snowflakeFromTimestamp(now - 20_000);
	const otherId = snowflakeFromTimestamp(now - 10_000);
	const request = imageRequest(imageId, channelId);
	let attempts = 0;
	let releaseFirstAttempt!: () => void;
	const firstAttemptGate = new Promise<void>((resolve) => {
		releaseFirstAttempt = resolve;
	});
	const adapter = await startRestartedAdapter({
		imageId,
		cursor: {
			...emptyCursors(),
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
			sequence: 1,
		},
		outbox: [{ messageId: imageId, channelId, request, createdAt: now - 120_000 }],
		chatSend: async (messageId) => {
			if (messageId !== imageId) return { engaged: true, turnId: `turn-${messageId}` };
			attempts++;
			if (attempts === 1) {
				// Hold the restart replay in flight so the live messages below arrive while
				// the older image is still unresolved, then fail it once.
				await firstAttemptGate;
				throw new Error("discord image delivery temporarily unavailable");
			}
			return { engaged: true, turnId: `turn-${messageId}` };
		},
	});
	try {
		await eventually(() => attempts === 1);
		adapter.discord()!.emit("messageCreate", liveDmText(liveId, channelId, "what about this next?") as never);
		adapter.discord()!.emit("messageCreate", liveDmText(otherId, otherChannelId, "unrelated room") as never);
		// Another conversation never waits for this one's unresolved predecessor.
		await eventually(() => adapter.chatSends.some((entry) => entry.messageId === otherId));
		expect(adapter.chatSends.some((entry) => entry.messageId === liveId)).toBe(false);
		// Still held while the image retry is outstanding: no newer live text may overtake it.
		await delay(250);
		expect(adapter.chatSends.some((entry) => entry.messageId === liveId)).toBe(false);
		releaseFirstAttempt();
		await eventually(
			() =>
				adapter.chatSends.some((entry) => entry.messageId === imageId) &&
				adapter.chatSends.some((entry) => entry.messageId === liveId),
			12_000,
		);
		const order = adapter.chatSends.map((entry) => entry.messageId);
		expect(order.indexOf(imageId)).toBeLessThan(order.indexOf(liveId));
		// A retry, not the original first attempt, delivered the restored intent.
		expect(attempts).toBeGreaterThan(1);
		// The acknowledged send still carries the persisted request untouched.
		expect(adapter.chatSends.find((entry) => entry.messageId === imageId)?.params).toEqual(request);
	} finally {
		await adapter.restore();
	}
}, 20_000);

test("an unreadable image outbox holds live dispatch instead of failing open", async () => {
	const channelId = "dm-outbox-unreadable";
	const now = Date.now();
	const imageId = snowflakeFromTimestamp(now - 120_000);
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const liveId = snowflakeFromTimestamp(now - 20_000);
	const request = imageRequest(imageId, channelId);
	let readable = false;
	const realLoad = ImageOutbox.prototype.load;
	const loadSpy = spyOn(ImageOutbox.prototype, "load").mockImplementation(function (this: ImageOutbox) {
		if (!readable) return Promise.reject(new Error("image outbox unreadable in test"));
		return realLoad.call(this);
	});
	let adapter: Awaited<ReturnType<typeof startRestartedAdapter>> | undefined;
	try {
		adapter = await startRestartedAdapter({
			imageId,
			cursor: {
				...emptyCursors(),
				recoveredThrough: { [channelId]: watermark },
				knownDms: { [channelId]: { lastSeenAt: new Date().toISOString(), seq: 1 } },
				sequence: 1,
			},
			outbox: [{ messageId: imageId, channelId, request, createdAt: now - 120_000 }],
			chatSend: async (messageId) => ({ engaged: true, turnId: `turn-${messageId}` }),
		});
		adapter.discord()!.emit("messageCreate", liveDmText(liveId, channelId, "did you see this?") as never);
		// The journal is the ordering authority: with it unreadable nothing is dispatched.
		await delay(300);
		expect(adapter.chatSends).toHaveLength(0);
		readable = true;
		await eventually(
			() =>
				adapter!.chatSends.some((entry) => entry.messageId === imageId) &&
				adapter!.chatSends.some((entry) => entry.messageId === liveId),
		);
		const order = adapter.chatSends.map((entry) => entry.messageId);
		expect(order.indexOf(imageId)).toBeLessThan(order.indexOf(liveId));
		expect(adapter.chatSends.find((entry) => entry.messageId === imageId)?.params).toEqual(request);
	} finally {
		if (adapter) await adapter.restore();
		loadSpy.mockRestore();
	}
}, 20_000);

test("durable image ordering ignores newer, parked, terminal and unrelated rows", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-barrier-predicate-"));
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "dm-barrier";
	const otherChannelId = "dm-barrier-other";
	const now = Date.now();
	const current = snowflakeFromTimestamp(now - 30_000);
	const newer = snowflakeFromTimestamp(now - 10_000);
	const deferredId = snowflakeFromTimestamp(now - 70_000);
	const terminalId = snowflakeFromTimestamp(now - 60_000);
	const otherId = snowflakeFromTimestamp(now - 50_000);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		await writeFile(
			join(home, "image-outbox.json"),
			JSON.stringify([
				{ messageId: deferredId, channelId, deferred: true },
				{ messageId: terminalId, channelId, terminal: true, audited: true },
				{ messageId: newer, channelId },
				{ messageId: otherId, channelId: otherChannelId },
			]),
		);
		const adapter = gateway(cursorPath, async () => ({ messages: { fetch: async () => [] } }), requests);
		// Parked, terminal, newer, and other-conversation rows all release the barrier.
		await bounded(adapter.awaitImagePredecessors(current, channelId, channelId));
		expect(requests).toEqual([]);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("a restored image destination in this thread holds newer live text posted there", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-barrier-thread-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const parentId = "channel-parent";
	const otherParentId = "channel-parent-other";
	const threadId = "thread-reply";
	const unrelatedChannelId = "dm-unrelated";
	const now = Date.now();
	const olderId = snowflakeFromTimestamp(now - 80_000);
	const newestId = snowflakeFromTimestamp(now - 40_000);
	const liveTextId = snowflakeFromTimestamp(now - 10_000);
	const origin = (parent: string) => ({
		platform: "discord",
		kind: "thread",
		conversationId: threadId,
		parentId: parent,
		threadVisibility: "public",
	});
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		await writeFile(
			join(home, "image-outbox.json"),
			JSON.stringify([
				// Destination recorded on the resolved intent itself.
				{ messageId: olderId, channelId: parentId, origin: origin(parentId) },
				// Older persisted rows may carry the destination only inside the request.
				{
					messageId: newestId,
					channelId: otherParentId,
					request: { messageId: newestId, text: "describe", origin: origin(otherParentId) },
				},
			]),
		);
		const adapter = gateway(cursorPath, async () => ({ messages: { fetch: async () => [] } }), requests);
		const barrier = adapter.awaitImagePredecessors(liveTextId, threadId, threadId);
		let resolved = false;
		void barrier.then(() => {
			resolved = true;
		});
		await delay(150);
		expect(resolved).toBe(false);
		// An unrelated conversation is never held by these rows.
		await bounded(adapter.awaitImagePredecessors(liveTextId, unrelatedChannelId, unrelatedChannelId));
		// A row never blocks on itself.
		await bounded(adapter.awaitImagePredecessors(olderId, parentId, threadId));
		await adapter.invalidateImageSource(olderId, "image source message was deleted");
		await adapter.invalidateImageSource(newestId, "image source message was deleted");
		await bounded(barrier);
		expect(resolved).toBe(true);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
});

test("a restored parent-channel image targeting this thread gates a newer live image posted there", async () => {
	const parentId = "channel-live-image-parent";
	const threadId = "thread-live-image";
	const now = Date.now();
	const restoredId = snowflakeFromTimestamp(now - 120_000);
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const liveImageId = snowflakeFromTimestamp(now - 20_000);
	const liveImage = liveThreadImage(liveImageId, threadId, parentId);
	const request = threadImageRequest(restoredId, threadId, parentId);
	let restoredAttempts = 0;
	let releaseRestored!: () => void;
	const restoredGate = new Promise<void>((resolve) => {
		releaseRestored = resolve;
	});
	const fetchSpy = spyOn(globalThis, "fetch").mockImplementation(
		(async () => new Response(png, { headers: { "content-type": "image/png" } })) as unknown as typeof fetch,
	);
	const adapter = await startRestartedAdapter({
		imageId: restoredId,
		channels: { [parentId]: { engagement: "open" } },
		sources: { [liveImageId]: liveImage },
		cursor: {
			...emptyCursors(),
			recoveredThrough: { [parentId]: watermark },
			sequence: 1,
		},
		outbox: [{ messageId: restoredId, channelId: parentId, request, createdAt: now - 120_000 }],
		chatSend: async (messageId) => {
			if (messageId === restoredId) {
				restoredAttempts++;
				// Hold the restored image in flight while the live thread image arrives.
				await restoredGate;
			}
			return { engaged: true, turnId: `turn-${messageId}` };
		},
	});
	try {
		await eventually(() => restoredAttempts === 1);
		adapter.discord()!.emit("messageCreate", liveImage as never);
		await delay(250);
		// The live image's turn in this thread stays closed behind the restored predecessor.
		expect(adapter.chatSends.some((entry) => entry.messageId === liveImageId)).toBe(false);
		releaseRestored();
		await eventually(
			() =>
				adapter.chatSends.some((entry) => entry.messageId === restoredId) &&
				adapter.chatSends.some((entry) => entry.messageId === liveImageId),
			12_000,
		);
		const order = adapter.chatSends.map((entry) => entry.messageId);
		expect(order.indexOf(restoredId)).toBeLessThan(order.indexOf(liveImageId));
		const live = adapter.chatSends.find((entry) => entry.messageId === liveImageId)?.params;
		expect(live).toMatchObject({
			messageId: liveImageId,
			origin: { platform: "discord", kind: "thread", conversationId: threadId, parentId },
			images: [{ mimeType: "image/jpeg", data: expect.any(String) }],
		});
	} finally {
		await adapter.restore();
		fetchSpy.mockRestore();
	}
}, 20_000);

test("a retry stays behind a cross-source durable image targeting this thread, then releases", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-retry-destination-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const parentId = "channel-retry-parent";
	const threadId = "thread-retry-target";
	const now = Date.now();
	const predecessorId = snowflakeFromTimestamp(now - 90_000);
	const currentId = snowflakeFromTimestamp(now - 60_000);
	const watermark = snowflakeFromTimestamp(now - 30_000);
	const requests: Array<{ verb: string; params: any }> = [];
	const sent: string[] = [];
	let predecessorAttempts = 0;
	let releasePredecessor!: () => void;
	const predecessorGate = new Promise<void>((resolve) => {
		releasePredecessor = resolve;
	});
	const channel = {
		messages: {
			fetch: async (query: unknown) => {
				const single = singleFetchId(query);
				if (single !== undefined) return dmMessage(single, single === predecessorId ? parentId : threadId, true);
				return [];
			},
		},
	};
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [parentId]: watermark, [threadId]: watermark },
			sequence: 1,
		});
		await writeFile(
			join(home, "image-outbox.json"),
			JSON.stringify([
				// The thread intent is replayed first, but it must stay behind this
				// parent-channel intent that targets the same thread.
				{ messageId: currentId, channelId: threadId, request: threadImageRequest(currentId, threadId, parentId) },
				{
					messageId: predecessorId,
					channelId: parentId,
					request: threadImageRequest(predecessorId, threadId, parentId),
				},
			]),
		);
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{},
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const messageId = (params as { messageId: string }).messageId;
				if (messageId === predecessorId) {
					predecessorAttempts++;
					await predecessorGate;
				}
				sent.push(messageId);
				return { engaged: true, turnId: `turn-${messageId}` };
			},
		);
		const pass = adapter.recoverMissedMessages();
		// The thread intent's retry already ran: the cross-source predecessor in another
		// channel but the same thread destination holds it instead of dispatching.
		await eventually(() => predecessorAttempts === 1);
		expect(sent).toEqual([]);
		releasePredecessor();
		await bounded(pass);
		// Resolved evidence releases the retry on the next pass.
		await bounded(adapter.recoverMissedMessages());
		await eventually(() => sent.includes(currentId));
		expect(sent).toEqual([predecessorId, currentId]);
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([
			predecessorId,
			currentId,
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
});

test("recovered thread text waits for a restored declined parent image's context repair", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-restored-thread-text-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const parentId = "channel-restored-declined-parent";
	const threadId = "thread-restored-declined-text";
	const now = Date.now();
	const imageId = snowflakeFromTimestamp(now - 150_000);
	const watermark = snowflakeFromTimestamp(now - 100_000);
	const textId = snowflakeFromTimestamp(now - 60_000);
	const origin = {
		platform: "discord",
		kind: "thread",
		conversationId: threadId,
		parentId,
		threadVisibility: "public",
	};
	const imageSource = {
		id: imageId,
		content: "from the parent channel",
		author: { id: "human", username: "human", bot: false },
		channel: { id: parentId, isDMBased: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const threadText = {
		id: textId,
		content: "what about the picture?",
		author: { id: "human", username: "human", bot: false },
		channel: { id: threadId, parentId, type: 11, isDMBased: () => false, isThread: () => true },
		attachments: [],
	};
	let parentReadable = false;
	const sent: Array<{ messageId: string; contextOnly: boolean }> = [];
	const channelById: Record<string, unknown> = {
		[parentId]: {
			messages: {
				fetch: async (query: unknown) => {
					if (!parentReadable) throw new Error("Discord API temporarily unavailable");
					if (singleFetchId(query) !== undefined) return imageSource;
					const after = historyAfter(query);
					return !after || BigInt(after) < BigInt(imageId) ? [imageSource] : [];
				},
			},
		},
		[threadId]: {
			messages: {
				fetch: async (query: unknown) => {
					const after = historyAfter(query);
					return !after || BigInt(after) < BigInt(textId) ? [threadText] : [];
				},
			},
		},
	};
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: "old-db",
			recoveredThrough: { [parentId]: watermark, [threadId]: watermark },
			knownDms: { [threadId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(
			join(home, "image-outbox.json"),
			JSON.stringify([
				{
					messageId: imageId,
					channelId: parentId,
					completed: true,
					completedAt: now - 140_000,
					declined: true,
					origin,
				},
			]),
		);
		const adapter = gateway(
			cursorPath,
			async (id) => channelById[id],
			[],
			{ [parentId]: { engagement: "open" } },
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "new-db" } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const { messageId, engagement } = params as { messageId: string; engagement?: { contextOnly?: boolean } };
				const contextOnly = engagement?.contextOnly === true;
				sent.push({ messageId, contextOnly });
				return contextOnly ? { engaged: false, turnId: null } : { engaged: true, turnId: `turn-${messageId}` };
			},
		);
		await bounded(adapter.recoverMissedMessages());
		// The repair source is unreadable, so the newer thread text must not open a turn yet.
		expect(sent).toEqual([]);
		parentReadable = true;
		await bounded(adapter.recoverMissedMessages());
		await bounded(adapter.recoverMissedMessages());
		expect(sent).toEqual([
			{ messageId: imageId, contextOnly: true },
			{ messageId: textId, contextOnly: false },
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
});

test("recovered thread text cannot overtake an older parent-channel image targeting that thread", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-recovered-thread-text-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const parentId = "channel-recovered-parent";
	const threadId = "thread-recovered-text";
	const unrelatedId = "dm-recovered-unrelated";
	const now = Date.now();
	const imageId = snowflakeFromTimestamp(now - 150_000);
	const parentWatermark = snowflakeFromTimestamp(now - 100_000);
	const threadWatermark = snowflakeFromTimestamp(now - 100_000);
	const unrelatedWatermark = snowflakeFromTimestamp(now - 100_000);
	const textId = snowflakeFromTimestamp(now - 60_000);
	const unrelatedTextId = snowflakeFromTimestamp(now - 30_000);
	const request = threadImageRequest(imageId, threadId, parentId);
	const imageSource = {
		id: imageId,
		content: "from the parent channel",
		author: { id: "human", username: "human", bot: false },
		channel: { id: parentId, isDMBased: () => false },
		attachments: [
			{
				name: "photo.png",
				contentType: "image/png",
				url: "https://cdn.discordapp.com/attachments/1/2/parent-photo.png",
			},
		],
	};
	// The newer recovered text lives in the thread the older image targets from its parent.
	const threadText = {
		id: textId,
		content: "what about the picture?",
		author: { id: "human", username: "human", bot: false },
		channel: { id: threadId, parentId, type: 11, isDMBased: () => false, isThread: () => true },
		attachments: [],
	};
	const unrelatedText = dmMessage(unrelatedTextId, unrelatedId);
	let sourceReadable = false;
	let sourceReads = 0;
	const requests: Array<{ verb: string; params: any }> = [];
	const sent: string[] = [];
	const channelById: Record<string, unknown> = {
		[parentId]: {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single !== undefined) {
						sourceReads++;
						// Unresolved, not rejected: the source read keeps failing so the intent
						// stays in the journal with its destination intact.
						if (!sourceReadable) throw new Error("Discord API temporarily unavailable");
						return imageSource;
					}
					return [];
				},
			},
		},
		[threadId]: {
			messages: {
				fetch: async (query: unknown) => {
					const after = historyAfter(query);
					return !after || BigInt(after) < BigInt(textId) ? [threadText] : [];
				},
			},
		},
		[unrelatedId]: {
			messages: {
				fetch: async (query: unknown) => {
					const after = historyAfter(query);
					return !after || BigInt(after) < BigInt(unrelatedTextId) ? [unrelatedText] : [];
				},
			},
		},
	};
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [parentId]: parentWatermark, [threadId]: threadWatermark, [unrelatedId]: unrelatedWatermark },
			knownDms: {
				[threadId]: { lastSeenAt: new Date().toISOString(), seq: 1 },
				[unrelatedId]: { lastSeenAt: new Date().toISOString(), seq: 2 },
			},
			sequence: 2,
		});
		await writeFile(
			join(home, "image-outbox.json"),
			JSON.stringify([{ messageId: imageId, channelId: parentId, request }]),
		);
		const adapter = gateway(
			cursorPath,
			async (id) => channelById[id],
			requests,
			{},
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const messageId = (params as { messageId: string }).messageId;
				sent.push(messageId);
				return { engaged: true, turnId: `turn-${messageId}` };
			},
		);
		await bounded(adapter.recoverMissedMessages());
		// The image is genuinely unresolved: its forced source read ran and failed.
		expect(sourceReads).toBeGreaterThan(0);
		// The unrelated conversation recovered. The thread's older text did not dispatch,
		// even though only another source channel's image holds it back.
		expect(sent).toEqual([unrelatedTextId]);
		const held = await loadRecoveryCursors(cursorPath);
		// The blocked conversation's watermark stays behind its first blocked message.
		expect(held.recoveredThrough[threadId]).toBe(threadWatermark);
		expect(held.recoveredThrough[unrelatedId]).toBe(unrelatedTextId);
		// Repairing the image source lets the same pass deliver the image first, then text.
		sourceReadable = true;
		await bounded(adapter.recoverMissedMessages());
		expect(sent).toEqual([unrelatedTextId, imageId, textId]);
		const acknowledged = requests.find((entry) => entry.verb === "chat.send" && entry.params.messageId === imageId);
		expect(acknowledged?.params).toEqual(request);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
});

test.each([
	true,
	false,
] as const)("a requestless parent starter blocks discovered thread history until preparation succeeds (live=%s)", async (live) => {
	const home = await mkdtemp(join(tmpdir(), "discord-requestless-starter-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const now = Date.now();
	const parentId = snowflakeFromTimestamp(now - 86_400_000);
	const imageId = snowflakeFromTimestamp(now - 120_000);
	// Message-created threads have the starter's ID, not a separately allocated ID.
	const threadId = imageId;
	const textId = snowflakeFromTimestamp(now - 30_000);
	const watermark = snowflakeFromTimestamp(now - 180_000);
	const thread = {
		id: threadId,
		parentId,
		type: 11,
		isThread: () => true,
		isDMBased: () => false,
		messages: {
			fetch: async (query: unknown): Promise<unknown[]> => {
				const after = historyAfter(query);
				return after && BigInt(after) < BigInt(textId) ? [text] : [];
			},
		},
	};
	const text = { ...dmMessage(textId, threadId), channel: thread };
	const source = {
		...dmMessage(imageId, parentId, true),
		content: "<@bot> describe this",
		channel: { id: parentId, isDMBased: () => false },
		hasThread: true,
		thread,
		startThread: async () => {
			throw Object.assign(new Error("A thread has already been created for this message"), { code: 160004 });
		},
	};
	const parent = {
		messages: {
			fetch: async (query: unknown) => {
				if (singleFetchId(query)) return source;
				const after = historyAfter(query);
				return after && BigInt(after) < BigInt(imageId) ? [source] : [];
			},
		},
		threads: {
			fetchActive: async () => ({ threads: new Map([[threadId, thread]]) }),
			fetchArchived: async () => ({ threads: new Map(), hasMore: false }),
		},
	};
	let ready = false;
	let preparations = 0;
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, { ...emptyCursors(), recoveredThrough: { [parentId]: watermark } });
		await writeFile(
			join(home, "image-outbox.json"),
			JSON.stringify([
				{ messageId: imageId, channelId: parentId, ...(live ? { live: true } : {}), createdAt: now - 120_000 },
			]),
		);
		const adapter = gateway(
			cursorPath,
			async (id) => (id === parentId ? parent : thread),
			requests,
			{ [parentId]: { engagement: "open", threadOnMention: true } },
			undefined,
			async () => {
				preparations++;
				if (!ready) throw new DiscordImagePreparationError("retryable", undefined, true);
				return { images: [image], notice: "" };
			},
		);
		await bounded(adapter.recoverMissedMessages());
		expect(preparations).toBeGreaterThan(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		const blocked = await loadRecoveryCursors(cursorPath);
		expect(blocked.recoveredThrough[threadId]).not.toBe(textId);
		const pending = JSON.parse(await readFile(join(home, "image-outbox.json"), "utf8"))[0];
		expect(pending.request).toBeUndefined();
		expect(pending.origin).toBeUndefined();
		ready = true;
		await bounded(adapter.recoverMissedMessages());
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([
			imageId,
			textId,
		]);
		expect(
			requests.find((entry) => entry.verb === "chat.send" && entry.params.messageId === imageId)?.params.origin,
		).toMatchObject({ kind: "thread", conversationId: threadId, parentId });
		expect((await loadRecoveryCursors(cursorPath)).recoveredThrough[threadId]).toBe(textId);
	} finally {
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
});

test("an image message with a /model control caption is rejected before preparation and releases later history", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-control-combo-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "control-dm";
	const now = Date.now();
	const imageId = snowflakeFromTimestamp(now - 120_000);
	const textId = snowflakeFromTimestamp(now - 60_000);
	const watermark = snowflakeFromTimestamp(now - 180_000);
	const imageMessage = { ...dmMessage(imageId, channelId, true), content: "/model set fast" };
	const textMessage = dmMessage(textId, channelId);
	const messages = [imageMessage, textMessage];
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(outboxPath, "[]");
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return messages.find((message) => message.id === single);
						const after = historyAfter(query);
						return messages.filter((message) => !after || BigInt(message.id) > BigInt(after));
					},
				},
			}),
			requests,
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "test-db" } } : { engaged: true, turnId: "turn-text" },
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([
			textId,
		]);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toMatchObject([
			{ messageId: imageId, completed: true, declined: true },
		]);
		expect(adapter.deadLetters.find((entry) => entry.messageId === imageId)?.summary).toContain(
			"image input cannot be combined with a control command",
		);
		expect((await loadRecoveryCursors(cursorPath)).recoveredThrough[channelId]).toBe(textId);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a live control-command image releases its ordered ingress waiter before preparation", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-control-live-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "live-control-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = { ...dmMessage(id, channelId, true), content: "/model set fast" };
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => [] } }),
			requests,
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "test-db" } } : { engaged: true, turnId: "turn" },
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		const first = adapter.processImage(message as never, engagement!);
		const waiter = adapter.waitForImage(message as never, first);
		expect(await bounded(first)).toBe("skip");
		await bounded(waiter, 2_000);
		expect(preparations).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toMatchObject([
			{ messageId: id, completed: true, declined: true },
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a pre-authorization control-caption image keeps the channel's terminal quota", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-control-quota-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "control-quota-dm";
	const now = Date.now();
	const terminalIds = Array.from({ length: 499 }, (_, index) => snowflakeFromTimestamp(now - 600_000 + index));
	const controlId = snowflakeFromTimestamp(now - 60_000);
	const authorizedId = snowflakeFromTimestamp(now - 30_000);
	const controlMessage = { ...dmMessage(controlId, channelId, true), content: "/new" };
	const authorizedMessage = dmMessage(authorizedId, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		await writeFile(
			outboxPath,
			JSON.stringify(terminalIds.map((messageId) => ({ messageId, channelId, terminal: true, audited: true }))),
		);
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						return single === controlId ? controlMessage : single === authorizedId ? authorizedMessage : [];
					},
				},
			}),
			requests,
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "test-db" } } : { engaged: true, turnId: "turn" },
		);
		const controlEngagement = decideInbound(controlMessage as never, bot, {});
		expect(controlEngagement).toBeDefined();
		expect(await bounded(adapter.processImage(controlMessage as never, controlEngagement!))).toBe("skip");
		let rows = JSON.parse(await readFile(outboxPath, "utf8")) as PendingImage[];
		// The refusal is a reclaimable declined fence: it stops a replay but does
		// not consume the channel's terminal evidence budget.
		expect(rows.find((entry) => entry.messageId === controlId)).toMatchObject({
			completed: true,
			declined: true,
		});
		expect(rows.filter((entry) => entry.terminal)).toHaveLength(499);

		const engagement = decideInbound(authorizedMessage as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(authorizedMessage as never, engagement!))).toBe("acked");
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([
			authorizedId,
		]);
		rows = JSON.parse(await readFile(outboxPath, "utf8")) as PendingImage[];
		expect(rows.filter((entry) => entry.terminal)).toHaveLength(499);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

for (const command of ["/new", "/reset", "/restart"] as const) {
	test(`an image message with a ${command} control caption is rejected before preparation and releases later history`, async () => {
		const home = await mkdtemp(join(tmpdir(), "discord-image-control-combo-"));
		const cleanupTimers = trackTimers();
		const cursorPath = join(home, "recovery-cursor.json");
		const outboxPath = join(home, "image-outbox.json");
		const channelId = "control-dm";
		const now = Date.now();
		const imageId = snowflakeFromTimestamp(now - 120_000);
		const textId = snowflakeFromTimestamp(now - 60_000);
		const watermark = snowflakeFromTimestamp(now - 180_000);
		const imageMessage = { ...dmMessage(imageId, channelId, true), content: command };
		const textMessage = dmMessage(textId, channelId);
		const messages = [imageMessage, textMessage];
		const requests: Array<{ verb: string; params: any }> = [];
		let preparations = 0;
		try {
			await saveRecoveryCursors(cursorPath, {
				...emptyCursors(),
				recoveredThrough: { [channelId]: watermark },
				knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
				sequence: 1,
			});
			await writeFile(outboxPath, "[]");
			const adapter = gateway(
				cursorPath,
				async () => ({
					messages: {
						fetch: async (query: unknown) => {
							const single = singleFetchId(query);
							if (single !== undefined) return messages.find((message) => message.id === single);
							const after = historyAfter(query);
							return messages.filter((message) => !after || BigInt(message.id) > BigInt(after));
						},
					},
				}),
				requests,
				{},
				async (verb) =>
					verb === "gateway.status" ? { database: { identity: "test-db" } } : { engaged: true, turnId: "turn-text" },
				async () => {
					preparations++;
					return { images: [image], notice: "" };
				},
			);
			await bounded(adapter.recoverMissedMessages());
			await adapter.cursorsFlushed;
			expect(preparations).toBe(0);
			expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([
				textId,
			]);
			expect(JSON.parse(await readFile(outboxPath, "utf8"))).toMatchObject([
				{ messageId: imageId, completed: true, declined: true },
			]);
			expect(adapter.deadLetters.find((entry) => entry.messageId === imageId)?.summary).toContain(
				"image input cannot be combined with a control command",
			);
			expect((await loadRecoveryCursors(cursorPath)).recoveredThrough[channelId]).toBe(textId);
		} finally {
			cleanupTimers();
			await rm(home, { recursive: true, force: true });
		}
	}, 12_000);

	test(`a live ${command} control-command image releases its ordered ingress waiter before preparation`, async () => {
		const home = await mkdtemp(join(tmpdir(), "discord-image-control-live-"));
		const cleanupTimers = trackTimers();
		const cursorPath = join(home, "recovery-cursor.json");
		const outboxPath = join(home, "image-outbox.json");
		const channelId = "live-control-dm";
		const id = snowflakeFromTimestamp(Date.now() - 60_000);
		const message = { ...dmMessage(id, channelId, true), content: command };
		const requests: Array<{ verb: string; params: any }> = [];
		let preparations = 0;
		try {
			await saveRecoveryCursors(cursorPath, emptyCursors());
			const adapter = gateway(
				cursorPath,
				async () => ({ messages: { fetch: async () => [] } }),
				requests,
				{},
				async (verb) =>
					verb === "gateway.status" ? { database: { identity: "test-db" } } : { engaged: true, turnId: "turn" },
				async () => {
					preparations++;
					return { images: [image], notice: "" };
				},
			);
			const engagement = decideInbound(message as never, bot, {});
			expect(engagement).toBeDefined();
			const first = adapter.processImage(message as never, engagement!);
			const waiter = adapter.waitForImage(message as never, first);
			expect(await bounded(first)).toBe("skip");
			await bounded(waiter, 2_000);
			expect(preparations).toBe(0);
			expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
			expect(JSON.parse(await readFile(outboxPath, "utf8"))).toMatchObject([
				{ messageId: id, completed: true, declined: true },
			]);
		} finally {
			cleanupTimers();
			await rm(home, { recursive: true, force: true });
		}
	}, 12_000);

	test(`a persisted ${command} control-command image request is terminated without sending`, async () => {
		const home = await mkdtemp(join(tmpdir(), "discord-image-control-request-"));
		const cleanupTimers = trackTimers();
		const cursorPath = join(home, "recovery-cursor.json");
		const outboxPath = join(home, "image-outbox.json");
		const channelId = "persisted-control-dm";
		const now = Date.now();
		const imageId = snowflakeFromTimestamp(now - 120_000);
		const watermark = snowflakeFromTimestamp(now - 60_000);
		const requests: Array<{ verb: string; params: any }> = [];
		let preparations = 0;
		try {
			await saveRecoveryCursors(cursorPath, {
				...emptyCursors(),
				recoveredThrough: { [channelId]: watermark },
				knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
				sequence: 1,
			});
			await writeFile(
				outboxPath,
				JSON.stringify([
					{
						messageId: imageId,
						channelId,
						request: { ...imageRequest(imageId, channelId), text: `${command}\n[image · photo.png]` },
					},
				]),
			);
			const adapter = gateway(
				cursorPath,
				async (id) => ({
					messages: {
						fetch: async (query: unknown) => {
							const single = singleFetchId(query);
							if (single !== undefined)
								return single === imageId ? { ...dmMessage(imageId, id, true), content: command } : undefined;
							return [];
						},
					},
				}),
				requests,
				{},
				async (verb) =>
					verb === "gateway.status" ? { database: { identity: "test-db" } } : { engaged: true, turnId: "turn" },
				async () => {
					preparations++;
					return { images: [image], notice: "" };
				},
			);
			await bounded(adapter.recoverMissedMessages());
			await adapter.cursorsFlushed;
			await bounded(adapter.recoverMissedMessages());
			expect(preparations).toBe(0);
			expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
			expect(JSON.parse(await readFile(outboxPath, "utf8"))).toMatchObject([
				{ messageId: imageId, completed: true, declined: true },
			]);
			expect(adapter.deadLetters.find((entry) => entry.messageId === imageId)?.summary).toContain(
				"image input cannot be combined with a control command",
			);
		} finally {
			cleanupTimers();
			await rm(home, { recursive: true, force: true });
		}
	}, 12_000);
}

test("a persisted control-command image request is terminated without sending", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-control-request-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "persisted-control-dm";
	const now = Date.now();
	const imageId = snowflakeFromTimestamp(now - 120_000);
	const watermark = snowflakeFromTimestamp(now - 60_000);
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: imageId,
					channelId,
					request: { ...imageRequest(imageId, channelId), text: "/model set fast\n[image · photo.png]" },
				},
			]),
		);
		const adapter = gateway(
			cursorPath,
			async (id) => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined)
							return single === imageId ? { ...dmMessage(imageId, id, true), content: "/model set fast" } : undefined;
						return [];
					},
				},
			}),
			requests,
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "test-db" } } : { engaged: true, turnId: "turn" },
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		await bounded(adapter.recoverMissedMessages());
		expect(preparations).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toMatchObject([
			{ messageId: imageId, completed: true, declined: true },
		]);
		expect(adapter.deadLetters.find((entry) => entry.messageId === imageId)?.summary).toContain(
			"image input cannot be combined with a control command",
		);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a generic invalid_params image failure remains retryable", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-generic-invalid-params-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "generic-invalid-dm";
	const now = Date.now();
	const imageId = snowflakeFromTimestamp(now - 120_000);
	const watermark = snowflakeFromTimestamp(now - 60_000);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(
			outboxPath,
			JSON.stringify([{ messageId: imageId, channelId, request: imageRequest(imageId, channelId) }]),
		);
		const adapter = gateway(
			cursorPath,
			async (id) => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === imageId ? dmMessage(imageId, id, true) : undefined;
						return [];
					},
				},
			}),
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				throw Object.assign(new Error("non-loopback chat.send requires engagement"), { code: "invalid_params" });
			},
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(1);
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(rows[0]).toMatchObject({ messageId: imageId });
		expect(rows[0]?.terminal).toBeUndefined();
		expect(rows[0]?.request).toBeDefined();
		expect(adapter.deadLetters).toEqual([]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

for (const scenario of [
	"legacy-known-dm-missing-outbox",
	"legacy-known-dm-empty-outbox",
	"replaced-configured-channel",
] as const) {
	test(`${scenario} recovers history older than the bootstrap window`, async () => {
		const home = await mkdtemp(join(tmpdir(), "discord-restore-floor-regression-"));
		const cleanupTimers = trackTimers();
		const cursorPath = join(home, "recovery-cursor.json");
		const now = Date.now();
		const channelId = snowflakeFromTimestamp(now - 40 * 86_400_000);
		const id = snowflakeFromTimestamp(now - 20 * 86_400_000);
		const configured = scenario === "replaced-configured-channel";
		const message = configured
			? { ...dmMessage(id, channelId), channel: { id: channelId, isDMBased: () => false } }
			: dmMessage(id, channelId);
		const afters: string[] = [];
		const requests: Array<{ verb: string; params: any }> = [];
		try {
			await saveRecoveryCursors(cursorPath, {
				...emptyCursors(),
				gatewayDbIdentity: configured ? "old-db" : undefined,
				knownDms: configured ? {} : { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
				sequence: configured ? 0 : 1,
			});
			if (scenario !== "legacy-known-dm-missing-outbox") await writeFile(join(home, "image-outbox.json"), "[]");
			const adapter = gateway(
				cursorPath,
				async () => ({
					messages: {
						fetch: async (query: unknown) => {
							const after = historyAfter(query);
							if (after) afters.push(after);
							return after && BigInt(after) < BigInt(id) ? [message] : [];
						},
					},
				}),
				requests,
				configured ? { [channelId]: { engagement: "open" } } : {},
				async (verb) =>
					verb === "gateway.status" ? { database: { identity: "new-db" } } : { engaged: true, turnId: "turn-1" },
			);
			await bounded(adapter.recoverMissedMessages());
			await adapter.cursorsFlushed;
			expect(afters.length).toBeGreaterThan(0);
			expect(BigInt(afters[0]!)).toBeLessThan(BigInt(snowflakeFromTimestamp(now - 29 * 86_400_000)));
			expect(BigInt(afters[0]!)).toBeGreaterThan(BigInt(snowflakeFromTimestamp(now - 31 * 86_400_000)));
			expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([
				id,
			]);
			const cursors = await loadRecoveryCursors(cursorPath);
			expect(cursors.gatewayDbIdentity).toBe("new-db");
			expect(cursors.recoveredThrough[channelId]).toBe(id);
		} finally {
			cleanupTimers();
			await rm(home, { recursive: true, force: true });
		}
	});
}

test("an owner settling after ACK during restore persistence cannot suppress image replay", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-restore-owner-settlement-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "restore-settlement-dm";
	const now = Date.now();
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = dmMessage(id, channelId, true);
	const completionEntered = deferred();
	const completionRelease = deferred();
	const rewindEntered = deferred();
	const rewindRelease = deferred();
	let identity = "test-db";
	let blockCompletion = true;
	let blockRewind = false;
	const requests: Array<{ verb: string; params: any }> = [];
	const realPut = ImageOutbox.prototype.put;
	const putSpy = spyOn(ImageOutbox.prototype, "put").mockImplementation(async function (
		this: ImageOutbox,
		entry: PendingImage,
	) {
		if (entry.messageId === id && entry.completed && blockCompletion) {
			blockCompletion = false;
			// This write is reached only after the inbound ACK has returned, not while
			// the gateway request (and its ACK generation guard) is still pending.
			completionEntered.release();
			await completionRelease.promise;
		}
		return realPut.call(this, entry);
	});
	let live: Promise<ImageOutcome> | undefined;
	let recovery: Promise<void> | undefined;
	try {
		await saveRecoveryCursors(cursorPath, { ...emptyCursors(), recoveredThrough: { [channelId]: id } });
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						if (singleFetchId(query)) return message;
						const after = historyAfter(query);
						return after && BigInt(after) < BigInt(id) ? [message] : [];
					},
				},
			}),
			requests,
			{},
			async (verb) => (verb === "gateway.status" ? { database: { identity } } : { engaged: true, turnId: "turn-1" }),
		);
		const flushed = Object.getOwnPropertyDescriptor(ReconnectingGateway.prototype, "cursorsFlushed")!.get!;
		Object.defineProperty(adapter, "cursorsFlushed", {
			configurable: true,
			get() {
				const durable = flushed.call(adapter) as Promise<void>;
				if (!blockRewind) return durable;
				blockRewind = false;
				rewindEntered.release();
				return Promise.all([durable, rewindRelease.promise]).then(() => {});
			},
		});
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		live = adapter.processImage(message as never, engagement!);
		await bounded(completionEntered.promise);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(1);
		identity = "restored-db";
		blockRewind = true;
		recovery = adapter.recoverMissedMessages();
		await bounded(rewindEntered.promise);
		completionRelease.release();
		expect(await bounded(live)).toBe("unavailable");
		rewindRelease.release();
		await bounded(recovery);
		await adapter.cursorsFlushed;
		expect(requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId)).toEqual([
			id,
			id,
		]);
		expect((await loadRecoveryCursors(cursorPath)).gatewayDbIdentity).toBe("restored-db");
		expect((await loadRecoveryCursors(cursorPath)).recoveredThrough[channelId]).toBe(id);
	} finally {
		completionRelease.release();
		rewindRelease.release();
		await Promise.allSettled([live, recovery]);
		putSpy.mockRestore();
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
});

test("live dispatch waits for restore reconciliation before passing a completed image predecessor", async () => {
	const channelId = "dm-restore-window";
	const now = Date.now();
	const imageId = snowflakeFromTimestamp(now - 120_000);
	const liveId = snowflakeFromTimestamp(now - 20_000);
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const invalidateEntered = deferred();
	const invalidateRelease = deferred();
	const realInvalidate = ImageOutbox.prototype.invalidateCompleted;
	const invalidateSpy = spyOn(ImageOutbox.prototype, "invalidateCompleted").mockImplementation(async function (
		this: ImageOutbox,
		retainGuild: (entry: PendingImage) => boolean,
	) {
		invalidateEntered.release();
		await invalidateRelease.promise;
		return realInvalidate.call(this, retainGuild);
	});
	const fetchSpy = spyOn(globalThis, "fetch").mockImplementation(
		(async () => new Response(png, { headers: { "content-type": "image/png" } })) as unknown as typeof fetch,
	);
	const adapter = await startRestartedAdapter({
		imageId,
		cursor: {
			...emptyCursors(),
			gatewayDbIdentity: "old-db",
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			sequence: 1,
		},
		outbox: [
			{
				messageId: imageId,
				channelId,
				completed: true,
				completedAt: now - 60_000,
				origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
			},
		],
		// After the rewind, sorted history rediscovers the older image and replays it.
		history: (_channelId, after) =>
			!after || BigInt(after) < BigInt(imageId) ? [dmMessage(imageId, channelId, true)] : [],
		chatSend: async (messageId) => ({ engaged: true, turnId: `turn-${messageId}` }),
	});
	try {
		// Hold the rewind before completed rows become replay intents.
		await bounded(invalidateEntered.promise);
		adapter.discord()!.emit("messageCreate", liveDmText(liveId, channelId, "what about this next?") as never);
		await delay(300);
		// The live text must not be dispatched while the older image is still a
		// completed row that reconciliation has not yet requeued.
		expect(adapter.chatSends).toHaveLength(0);
		invalidateRelease.release();
		await eventually(
			() =>
				adapter.chatSends.some((entry) => entry.messageId === imageId) &&
				adapter.chatSends.some((entry) => entry.messageId === liveId),
			15_000,
		);
		const order = adapter.chatSends.map((entry) => entry.messageId);
		expect(order.indexOf(imageId)).toBeLessThan(order.indexOf(liveId));
	} finally {
		invalidateRelease.release();
		await adapter.restore();
		invalidateSpy.mockRestore();
		fetchSpy.mockRestore();
	}
}, 20_000);

test("live image dispatch rechecks a predecessor requeued during preparation", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-restore-prep-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "dm-restore-prep";
	const now = Date.now();
	const imageId = snowflakeFromTimestamp(now - 120_000);
	const liveId = snowflakeFromTimestamp(now - 20_000);
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const prepareEntered = deferred();
	const prepareRelease = deferred();
	const oldSendEntered = deferred();
	const oldSendRelease = deferred();
	const sends: string[] = [];
	let identity = "old-db";
	let prepareCalls = 0;
	const liveMessage = dmMessage(liveId, channelId, true);
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: "old-db",
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: imageId,
					channelId,
					completed: true,
					completedAt: now - 60_000,
					origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
				},
			]),
		);
		const adapter = gateway(
			cursorPath,
			async (id: string) => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single === imageId) return dmMessage(imageId, channelId, true);
						if (single === liveId) return liveMessage;
						const after = historyAfter(query);
						return after === undefined || BigInt(after) < BigInt(imageId) ? [dmMessage(imageId, channelId, true)] : [];
					},
				},
			}),
			[],
			{},
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const messageId = (params as { messageId: string }).messageId;
				if (messageId === imageId) {
					oldSendEntered.release();
					await oldSendRelease.promise;
				}
				sends.push(messageId);
				return { engaged: true, turnId: `turn-${messageId}` };
			},
			async () => {
				prepareCalls++;
				if (prepareCalls === 1) {
					prepareEntered.release();
					await prepareRelease.promise;
				}
				return { images: [image], notice: "" };
			},
		);
		const engagement = decideInbound(liveMessage as never, bot, {});
		expect(engagement).toBeDefined();
		const live = adapter.processImage(liveMessage as never, engagement!);
		await bounded(prepareEntered.promise);
		// The live owner already passed its one-time predecessor check while the
		// older image was still a completed row. A database restore during
		// preparation requeues that older image; the live send must not override it.
		identity = "new-db";
		const recovery = adapter.recoverMissedMessages();
		await bounded(oldSendEntered.promise);
		prepareRelease.release();
		expect(await bounded(live)).toBe("unavailable");
		expect(sends).toEqual([]);
		oldSendRelease.release();
		await bounded(recovery);
		await eventually(() => sends.includes(imageId), 5_000);
		await eventually(() => sends.includes(liveId), 15_000);
		expect(sends.indexOf(imageId)).toBeLessThan(sends.indexOf(liveId));
	} finally {
		prepareRelease.release();
		oldSendRelease.release();
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 25_000);

test("an active recovery pass unwinds and reconciles a newly installed client epoch", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-client-epoch-pass-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "dm-client-epoch-pass";
	const now = Date.now();
	const imageId = snowflakeFromTimestamp(now - 120_000);
	const watermark = snowflakeFromTimestamp(now - 60_000);
	const statusStarted = deferred();
	const statusRelease = deferred();
	const oldRequests: Array<{ verb: string; params: any }> = [];
	const newRequests: Array<{ verb: string; params: any }> = [];
	let newStatusCalls = 0;
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: "old-db",
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: imageId,
					channelId,
					dm: true,
					request: imageRequest(imageId, channelId),
				},
			]),
		);
		const adapter = gateway(
			cursorPath,
			async () => ({
				isDMBased: () => true,
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === imageId ? dmMessage(imageId, channelId, true) : undefined;
						const after = historyAfter(query);
						return after === undefined || BigInt(after) < BigInt(imageId) ? [dmMessage(imageId, channelId, true)] : [];
					},
				},
			}),
			oldRequests,
			{},
			async (verb) => {
				if (verb === "gateway.status") {
					statusStarted.release();
					await statusRelease.promise;
					return { database: { identity: "old-db" } };
				}
				return { engaged: false, turnId: null };
			},
		);
		const pass = adapter.recoverMissedMessages();
		await bounded(statusStarted.promise);
		// A reconnect installs a new client while the pass owns the recovery latch.
		// The guarded status check cannot reconcile it until the pass unwinds.
		adapter.adoptClient({
			request: async (verb: string, params: unknown) => {
				if (verb === "gateway.status") {
					newStatusCalls++;
					return { database: { identity: "new-db" } };
				}
				if (verb === "chat.preflight") return { engaged: true };
				newRequests.push({ verb, params });
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const messageId = (params as { messageId: string }).messageId;
				return { engaged: true, turnId: `turn-${messageId}` };
			},
		} as never);
		// The reconnect-triggered pass observes the active latch, arms a retry, and
		// returns instead of taking ownership away from the pass that must unwind.
		await bounded(adapter.recoverMissedMessages());
		statusRelease.release();
		await bounded(pass);
		await eventually(() =>
			newRequests.some((entry) => entry.verb === "chat.send" && entry.params.messageId === imageId),
		);
		expect(newStatusCalls).toBeGreaterThan(0);
		expect(oldRequests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		// Cursor writes are serialized and fire-and-forget, so chat.send can be observed
		// before the reconciled identity has reached disk.
		await eventuallyAsync(async () => (await loadRecoveryCursors(cursorPath)).gatewayDbIdentity === "new-db");
		expect((await loadRecoveryCursors(cursorPath)).gatewayDbIdentity).toBe("new-db");
	} finally {
		statusRelease.release();
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 20_000);

test("old image owner waits for a newly installed client's identity reconciliation", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-client-epoch-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "dm-client-epoch";
	const now = Date.now();
	const imageId = snowflakeFromTimestamp(now - 120_000);
	const liveId = snowflakeFromTimestamp(now - 20_000);
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const prepareEntered = deferred();
	const prepareRelease = deferred();
	const statusEntered = deferred();
	const statusRelease = deferred();
	const newSends: string[] = [];
	let prepareCalls = 0;
	const liveMessage = dmMessage(liveId, channelId, true);
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: "old-db",
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: imageId,
					channelId,
					completed: true,
					completedAt: now - 60_000,
					origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
				},
			]),
		);
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single === imageId) return dmMessage(imageId, channelId, true);
						if (single === liveId) return liveMessage;
						const after = historyAfter(query);
						return after === undefined || BigInt(after) < BigInt(imageId) ? [dmMessage(imageId, channelId, true)] : [];
					},
				},
			}),
			[],
			{},
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "old-db" } } : { engaged: false, turnId: null },
			async () => {
				prepareCalls++;
				if (prepareCalls === 1) {
					prepareEntered.release();
					await prepareRelease.promise;
				}
				return { images: [image], notice: "" };
			},
		);
		const engagement = decideInbound(liveMessage as never, bot, {});
		expect(engagement).toBeDefined();
		const live = adapter.processImage(liveMessage as never, engagement!);
		await bounded(prepareEntered.promise);
		// A reconnect installs a new client before identity reconciliation runs. An
		// owner that started on the old client must not use the new one until the
		// gateway status check settles (and any requeued predecessor is observed).
		adapter.adoptClient({
			request: async (verb: string, params: unknown) => {
				if (verb === "gateway.status") {
					statusEntered.release();
					await statusRelease.promise;
					return { database: { identity: "new-db" } };
				}
				if (verb === "chat.preflight") return { engaged: true };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const messageId = (params as { messageId: string }).messageId;
				newSends.push(messageId);
				return { engaged: true, turnId: `turn-${messageId}` };
			},
		} as never);
		await bounded(statusEntered.promise);
		const recovery = adapter.recoverMissedMessages();
		prepareRelease.release();
		await delay(100);
		expect(newSends).toEqual([]);
		statusRelease.release();
		expect(await bounded(live)).toBe("unavailable");
		await bounded(recovery);
		await eventually(() => newSends.includes(imageId), 5_000);
		await eventually(() => newSends.includes(liveId), 15_000);
		expect(newSends.indexOf(imageId)).toBeLessThan(newSends.indexOf(liveId));
	} finally {
		statusRelease.release();
		prepareRelease.release();
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 25_000);

test("recovered text is fail-closed while the image journal is unreadable", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-recovered-text-unreadable-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "thread-unreadable-authority";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const textId = snowflakeFromTimestamp(now - 60_000);
	const text = {
		id: textId,
		content: "is this still queued?",
		author: { id: "human", username: "human", bot: false },
		channel: {
			id: channelId,
			parentId: "channel-unreadable-parent",
			type: 11,
			isDMBased: () => false,
			isThread: () => true,
		},
		attachments: [],
	};
	const channel = {
		messages: {
			fetch: async (query: unknown) => {
				const after = historyAfter(query);
				return !after || BigInt(after) < BigInt(textId) ? [text] : [];
			},
		},
	};
	const sent: string[] = [];
	const realLoad = ImageOutbox.prototype.load;
	let readable = false;
	const loadSpy = spyOn(ImageOutbox.prototype, "load").mockImplementation(function (this: ImageOutbox) {
		if (!readable) return Promise.reject(new Error("image journal unreadable in test"));
		return realLoad.call(this);
	});
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: watermark },
		});
		const adapter = gateway(
			cursorPath,
			async () => channel,
			[],
			{ [channelId]: { engagement: "open" } },
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const messageId = (params as { messageId: string }).messageId;
				sent.push(messageId);
				return { engaged: true, turnId: `turn-${messageId}` };
			},
		);
		await bounded(adapter.recoverMissedMessages());
		// An unreadable journal cannot prove no older image targets this conversation, so
		// recovered text fails closed and the cursor never moves past it.
		expect(sent).toEqual([]);
		expect((await loadRecoveryCursors(cursorPath)).recoveredThrough[channelId]).toBe(watermark);
		readable = true;
		await bounded(adapter.recoverMissedMessages());
		expect(sent).toEqual([textId]);
		expect((await loadRecoveryCursors(cursorPath)).recoveredThrough[channelId]).toBe(textId);
	} finally {
		loadSpy.mockRestore();
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
});

test("a persisted declinedPending guild image recovers context-only on restart without channel config", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-unconfigured-guild-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "unconfigured-declined-guild";
	const now = Date.now();
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const disposition = {
		messageId: id,
		channelId,
		completed: true,
		completedAt: now,
		declined: true,
		declinedPending: true,
		origin: { platform: "discord", kind: "channel", conversationId: channelId },
	};
	const requests: Array<{ verb: string; params: any }> = [];
	let failSend = true;
	let preparations = 0;
	try {
		await writeFile(outboxPath, JSON.stringify([disposition]));
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(now - 90_000) },
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []),
				},
			}),
			requests,
			{},
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
				if (contextOnly && failSend) throw new ProtocolError("verb_failed", "gateway temporarily unavailable");
				return { engaged: false, turnId: null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		adapter.cancelRecoveryRetry();
		expect(preparations).toBe(0);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([disposition]);

		failSend = false;
		await eventuallyAsync(async () => {
			try {
				const sends = requests.filter((entry) => entry.verb === "chat.send");
				const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
				return sends.length === 2 && rows.every((row) => row.declinedPending !== true);
			} catch {
				return false;
			}
		}, 4_000);
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(2);
		for (const send of sends) {
			expect(send.params).toMatchObject({
				messageId: id,
				origin: { platform: "discord", kind: "channel", conversationId: channelId },
				text: "look at this\n[image · photo.png]",
				engagement: { contextOnly: true },
			});
			expect(send.params.images).toBeUndefined();
		}
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
			{
				messageId: id,
				channelId,
				completed: true,
				completedAt: expect.any(Number),
				declined: true,
				origin: { platform: "discord", kind: "channel", conversationId: channelId },
			},
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a first-seen preflight-declined DM persists its fence before awaiting ordering", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-dm-early-fence-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-dm-early";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		await writeFile(outboxPath, "[]\n");
		await saveRecoveryCursors(cursorPath, emptyCursors());
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => [] } }),
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				return { engaged: false, turnId: null };
			},
			undefined,
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: false }),
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		const turn = new Promise<void>(() => {});
		void adapter.processImage(message as never, engagement!, undefined, turn);
		await eventuallyAsync(async () => {
			try {
				const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
				return rows.some((row) => row.messageId === id && row.declinedPending === true);
			} catch {
				return false;
			}
		}, 4_000);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(0);
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
			{
				messageId: id,
				channelId,
				completed: true,
				completedAt: expect.any(Number),
				declined: true,
				declinedPending: true,
				dm: true,
				sourceIdentity: imageSourceIdentity(message),
				sourceText: "describe this",
			},
		]);
		// Simulate the adapter exiting while the ordering turn is still open.
		adapter.dispose();

		const restartedRequests: Array<{ verb: string; params: any }> = [];
		const restarted = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []),
				},
			}),
			restartedRequests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				return { engaged: false, turnId: null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
		);
		await bounded(restarted.recoverMissedMessages());
		await restarted.cursorsFlushed;
		expect(preparations).toBe(0);
		const sends = restartedRequests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params).toMatchObject({
			messageId: id,
			text: "describe this\n[image · photo.png]",
			engagement: { contextOnly: true },
		});
		expect(sends[0]?.params.images).toBeUndefined();
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([
			{
				messageId: id,
				channelId,
				completed: true,
				completedAt: expect.any(Number),
				declined: true,
				dm: true,
				sourceIdentity: imageSourceIdentity(message),
				sourceText: "describe this",
			},
		]);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("a delete during a declined-pending context repair suppresses stale context persistence", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-pending-delete-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-pending-delete-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await writeFile(outboxPath, "[]\n");
		await saveRecoveryCursors(cursorPath, emptyCursors());
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async () => {
						throw Object.assign(new Error("Unknown Message"), { code: 10008 });
					},
				},
			}),
			requests,
			{},
			undefined,
			undefined,
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: false }),
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		const turn = deferred();
		const live = adapter.processImage(message as never, engagement!, undefined, turn.promise);
		await eventuallyAsync(async () => {
			try {
				const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
				return rows.some((row) => row.messageId === id && row.declinedPending === true);
			} catch {
				return false;
			}
		}, 4_000);
		await bounded(adapter.invalidateImageSource(id, "image source message was deleted"));
		turn.release();
		expect(await bounded(live)).toBe("skip");
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(0);
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(rows).toHaveLength(1);
		expect(rows[0]).toMatchObject({ messageId: id, channelId, completed: true, declined: true, dm: true });
		expect(rows[0]?.declinedPending).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("an image edit during a declined-pending context repair persists the current source instead of the stale snapshot", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-pending-edit-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-pending-edit-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const stale = dmMessage(id, channelId, true);
	const edited = { ...dmMessage(id, channelId, true), content: "fresh caption" };
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await writeFile(outboxPath, "[]\n");
		await saveRecoveryCursors(cursorPath, emptyCursors());
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						if (singleFetchId(query) !== id) throw Object.assign(new Error("Unknown Message"), { code: 10008 });
						return edited;
					},
				},
			}),
			requests,
			{},
			undefined,
			undefined,
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: false }),
		);
		const engagement = decideInbound(stale as never, bot, {});
		expect(engagement).toBeDefined();
		const turn = deferred();
		const live = adapter.processImage(stale as never, engagement!, undefined, turn.promise);
		await eventuallyAsync(async () => {
			try {
				const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
				return rows.some((row) => row.messageId === id && row.declinedPending === true);
			} catch {
				return false;
			}
		}, 4_000);
		await bounded(adapter.invalidateImageSource(id, "image source message was edited"));
		turn.release();
		expect(await bounded(live)).toBe("acked");
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
		expect(sends[0]?.params.text).toContain("fresh caption");
		expect(sends[0]?.params.text).not.toContain("describe this");
		expect(sends[0]?.params.images).toBeUndefined();
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(rows[0]).toMatchObject({ messageId: id, completed: true, declined: true });
		expect(rows[0]?.declinedPending).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

test("an image removal during a declined-pending context repair does not persist the stale snapshot", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-declined-pending-removal-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-pending-removal-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const stale = dmMessage(id, channelId, true);
	const edited = { ...dmMessage(id, channelId, false), content: "fresh caption" };
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await writeFile(outboxPath, "[]\n");
		await saveRecoveryCursors(cursorPath, emptyCursors());
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						if (singleFetchId(query) !== id) throw Object.assign(new Error("Unknown Message"), { code: 10008 });
						return edited;
					},
				},
			}),
			requests,
			{},
			undefined,
			undefined,
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: false }),
		);
		const engagement = decideInbound(stale as never, bot, {});
		expect(engagement).toBeDefined();
		const turn = deferred();
		const live = adapter.processImage(stale as never, engagement!, undefined, turn.promise);
		await eventuallyAsync(async () => {
			try {
				const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
				return rows.some((row) => row.messageId === id && row.declinedPending === true);
			} catch {
				return false;
			}
		}, 4_000);
		expect(await bounded(adapter.reconcileImageSourceUpdate(edited as never))).toBe(true);
		turn.release();
		expect(await bounded(live)).toBe("acked");
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
		expect(sends[0]?.params.text).toContain("fresh caption");
		expect(sends[0]?.params.text).not.toContain("describe this");
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(rows[0]).toMatchObject({ messageId: id, completed: true, declined: true });
		expect(rows[0]?.declinedPending).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 12_000);

for (const scenario of [
	{
		label: "delete",
		summary: "image source message was deleted",
		forcedDelete: true,
	},
	{
		label: "edit",
		summary: "image source message was edited",
		forcedDelete: false,
	},
] as const) {
	test(`recovery revalidates a declined context source on ${scenario.label} during history delivery`, async () => {
		const home = await mkdtemp(join(tmpdir(), `discord-declined-recovery-${scenario.label}-`));
		const cleanupTimers = trackTimers();
		const cursorPath = join(home, "recovery-cursor.json");
		const outboxPath = join(home, "image-outbox.json");
		const channelId = `declined-recovery-${scenario.label}-guild`;
		const now = Date.now();
		const id = snowflakeFromTimestamp(now - 60_000);
		const watermark = snowflakeFromTimestamp(now - 120_000);
		const stale = {
			id,
			content: "stale caption",
			author: { id: "human", username: "human", bot: false },
			channel: { id: channelId, name: "general", isDMBased: () => false },
			mentions: { has: () => false },
			attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
		};
		const edited = { ...stale, content: "fresh caption" };
		const requests: Array<{ verb: string; params: any }> = [];
		let adapter: ReconnectingGateway | undefined;
		let invalidated = false;
		const channel = {
			messages: {
				fetch: async (query: unknown) => {
					const single = singleFetchId(query);
					if (single !== undefined) {
						if (single !== id || scenario.forcedDelete)
							throw Object.assign(new Error("Unknown Message"), { code: 10008 });
						return edited;
					}
					const after = historyAfter(query);
					if (after === undefined || BigInt(after) < BigInt(id)) {
						if (!invalidated) {
							invalidated = true;
							await adapter!.invalidateImageSource(id, scenario.summary);
						}
						return [stale];
					}
					return [];
				},
			},
		};
		try {
			await writeFile(
				outboxPath,
				JSON.stringify([
					{
						messageId: id,
						channelId,
						completed: true,
						completedAt: now - 50_000,
						declined: true,
						origin: { platform: "discord", kind: "channel", conversationId: channelId },
					},
				]),
			);
			await saveRecoveryCursors(cursorPath, {
				...emptyCursors(),
				recoveredThrough: { [channelId]: watermark },
				gatewayDbIdentity: "test-db",
			});
			adapter = gateway(
				cursorPath,
				async () => channel,
				requests,
				{ [channelId]: { engagement: "open" } },
				async (verb) => {
					if (verb === "gateway.status") return { database: { identity: "test-db" } };
					return { engaged: false, turnId: null };
				},
				undefined,
				true,
				"unused-socket",
				async () => {},
				async () => ({ engaged: false }),
			);
			await bounded(adapter.recoverMissedMessages());
			await adapter.cursorsFlushed;
			const sends = requests.filter((entry) => entry.verb === "chat.send");
			if (scenario.forcedDelete) {
				expect(sends).toHaveLength(0);
			} else {
				expect(sends).toHaveLength(1);
				expect(sends[0]?.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
				expect(sends[0]?.params.text).toContain("fresh caption");
				expect(sends[0]?.params.text).not.toContain("stale caption");
			}
			const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
			expect(rows).toHaveLength(1);
			expect(rows[0]).toMatchObject({ messageId: id, channelId, completed: true, declined: true });
			expect(rows[0]?.declinedPending).toBeUndefined();
		} finally {
			cleanupTimers();
			await rm(home, { recursive: true, force: true });
		}
	}, 12_000);
}

test("a first-seen DM image intent and registration survive a preflight interruption", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-preflight-persist-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "preflight-interrupted-dm";
	const id = snowflakeFromTimestamp(Date.now() - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	let startedResolve!: () => void;
	const started = new Promise<void>((resolve) => {
		startedResolve = resolve;
	});
	const gate = new Promise<void>(() => {});
	let preparations = 0;
	let running: Promise<ImageOutcome> | undefined;
	try {
		await saveRecoveryCursors(cursorPath, emptyCursors());
		await writeFile(outboxPath, "[]\n");
		const adapter = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => [] } }),
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				return { engaged: true, turnId: "turn-1" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => {
				startedResolve();
				await gate;
				return { engaged: true };
			},
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		running = adapter.processImage(message as never, engagement!);
		void running.catch(() => {});
		await started;
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(rows).toMatchObject([{ messageId: id, channelId, dm: true, preflight: "pending" }]);
		expect(rows[0]?.completed).toBeUndefined();
		expect((await loadRecoveryCursors(cursorPath))?.knownDms[channelId]).toBeDefined();
		expect(preparations).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(0);
		// Simulate an adapter stop while preflight is in flight, then recover from the
		// durable intent and known-DM registration on a fresh instance.
		adapter.dispose();
		requests.length = 0;
		const restarted = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						return single === undefined ? [message] : single === id ? message : undefined;
					},
				},
			}),
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				return { engaged: true, turnId: "turn-1" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
		);
		await bounded(restarted.recoverMissedMessages());
		await restarted.cursorsFlushed;
		expect(preparations).toBe(1);
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params).toMatchObject({ messageId: id, images: [image] });
		expect(sends[0]?.params.engagement?.contextOnly).not.toBe(true);
	} finally {
		void running?.catch(() => {});
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("a legacy ACK for an accepted image replays when the restored gateway lacks its row and receipt", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-legacy-ack-accepted-missing-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "legacy-accepted-missing-dm";
	const now = Date.now();
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: id,
					channelId,
					completed: true,
					completedAt: now - 50_000,
					dm: true,
					sourceIdentity: imageSourceIdentity(message),
					sourceText: message.content,
					origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
				},
			]),
		);
		const { gatewayDbIdentity: _identity, ...legacy } = emptyCursors();
		await saveRecoveryCursors(cursorPath, {
			...legacy,
			recoveredThrough: { [channelId]: snowflakeFromTimestamp(now - 90_000) },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			acknowledged: { [id]: { seq: 1 } },
			sequence: 1,
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === id ? message : undefined;
						const after = historyAfter(query);
						return !after || BigInt(after) < BigInt(id) ? [message] : [];
					},
				},
			}),
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "first-db" } };
				if (verb === "gateway.adapterRecovery") return { recorded: true, acceptedMessageIds: [] };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				return { engaged: true, turnId: "turn-replayed" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			undefined,
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(preparations).toBe(1);
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params).toMatchObject({ messageId: id, images: [image] });
		expect(sends[0]?.params.engagement?.contextOnly).not.toBe(true);
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors?.acknowledged[id]?.declined).toBeUndefined();
		expect(cursors?.acknowledged[id]?.legacyUnresolved).toBeUndefined();
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<PendingImage>;
		expect(rows).toMatchObject([{ messageId: id, completed: true }]);
		expect(rows[0]?.declined).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("a base legacy ACK for an image missing restored evidence stays unresolved with no turn", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-legacy-base-ack-missing-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "legacy-base-missing-dm";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	const errors: string[] = [];
	const consoleError = console.error;
	console.error = ((...args: unknown[]) => {
		errors.push(args.map(String).join(" "));
	}) as typeof console.error;
	try {
		// The base adapter wrote only this cursor and had no image outbox file at all.
		const { gatewayDbIdentity: _identity, ...base } = emptyCursors();
		await saveRecoveryCursors(cursorPath, {
			...base,
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			acknowledged: { [id]: { seq: 2 } },
			sequence: 2,
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === id ? message : undefined;
						const after = historyAfter(query);
						return !after || BigInt(after) < BigInt(id) ? [message] : [];
					},
				},
			}),
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "restored-db" } };
				if (verb === "gateway.adapterRecovery") return { recorded: true, acceptedMessageIds: [] };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				return { engaged: true, turnId: "turn-unexpected" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			undefined,
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		// A second pass must neither retry nor repeat the unresolved log.
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		const cursors = await loadRecoveryCursors(cursorPath);
		const acknowledged = cursors.acknowledged[id];
		expect(acknowledged).toMatchObject({ seq: 2, legacyUnresolved: true });
		expect(acknowledged?.declined).toBeUndefined();
		expect(acknowledged?.contextRepair).toBeUndefined();
		expect(await readFile(outboxPath, "utf8").catch(() => undefined)).toBeUndefined();
		const unresolvedLogs = errors.filter((line) => line.includes("legacy acknowledgement remains unresolved"));
		expect(unresolvedLogs).toHaveLength(1);
		expect(unresolvedLogs[0]).toContain(id);
		expect(unresolvedLogs[0]).not.toContain("describe this");
	} finally {
		console.error = consoleError;
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("an unresolved base-format ACK holds the recovery cursor before the ambiguous message", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-legacy-ack-hold-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "legacy-hold-dm";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		const { gatewayDbIdentity: _identity, ...base } = emptyCursors();
		await saveRecoveryCursors(cursorPath, {
			...base,
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			acknowledged: { [id]: { seq: 2 } },
			sequence: 2,
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === id ? message : undefined;
						const after = historyAfter(query);
						return !after || BigInt(after) < BigInt(id) ? [message] : [];
					},
				},
			}),
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "restored-db" } };
				if (verb === "gateway.adapterRecovery")
					return { recorded: true, acceptedMessageIds: [], declinedMessageIds: [] };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				return { engaged: true, turnId: "turn-unexpected" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			undefined,
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors.acknowledged[id]).toMatchObject({ seq: 2, legacyUnresolved: true });
		const advanced = cursors.recoveredThrough[channelId] as string;
		expect(advanced).toBeDefined();
		// The durable cursor stays before the ambiguous ACK so a later accepted-image
		// replay or disposition resolution can still reach the message.
		expect(snowflakeIsAfter(id, advanced)).toBe(true);
		expect(await readFile(outboxPath, "utf8").catch(() => undefined)).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("a base-format ACK for an accepted image replays after a supported DB restore lacks its row", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-legacy-unresolved-accepted-restore-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "legacy-unresolved-accepted-restore-dm";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: id,
					channelId,
					completed: true,
					completedAt: now - 50_000,
					dm: true,
					sourceIdentity: imageSourceIdentity(message),
					sourceText: message.content,
					origin: { platform: "discord", kind: "dm", conversationId: channelId, peerId: "human" },
				},
			]),
		);
		const { gatewayDbIdentity: _identity, ...legacy } = emptyCursors();
		await saveRecoveryCursors(cursorPath, {
			...legacy,
			// The restored gateway snapshot predates this accepted image, so the earlier
			// restore pass kept the base-format ACK explicitly unresolved.
			gatewayDbIdentity: "old-db",
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			acknowledged: { [id]: { seq: 2, legacyUnresolved: true } },
			sequence: 2,
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === id ? message : undefined;
						const after = historyAfter(query);
						return !after || BigInt(after) < BigInt(id) ? [message] : [];
					},
				},
			}),
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "restored-db" } };
				if (verb === "gateway.adapterRecovery")
					return { recorded: true, acceptedMessageIds: [], declinedMessageIds: [] };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				return { engaged: true, turnId: "turn-replayed" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			undefined,
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(preparations).toBe(1);
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params).toMatchObject({ messageId: id, images: [image] });
		expect(sends[0]?.params.engagement?.contextOnly).not.toBe(true);
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors.acknowledged[id]?.declined).toBeUndefined();
		expect(cursors.acknowledged[id]?.legacyUnresolved).toBeUndefined();
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<PendingImage>;
		expect(rows).toMatchObject([{ messageId: id, completed: true }]);
		expect(rows[0]?.declined).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("an unresolved legacy ACK survives restart without becoming a turn", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-legacy-unresolved-restart-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "legacy-unresolved-restart-dm";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			gatewayDbIdentity: "restored-db",
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			acknowledged: { [id]: { seq: 2, legacyUnresolved: true } },
			sequence: 2,
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === id ? message : undefined;
						const after = historyAfter(query);
						return !after || BigInt(after) < BigInt(id) ? [message] : [];
					},
				},
			}),
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "restored-db" } };
				if (verb === "gateway.adapterRecovery") return { recorded: true, acceptedMessageIds: [] };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				return { engaged: true, turnId: "turn-unexpected" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			undefined,
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(preparations).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors.acknowledged[id]).toMatchObject({ seq: 2, legacyUnresolved: true });
		expect(cursors.acknowledged[id]?.declined).toBeUndefined();
		expect(await readFile(outboxPath, "utf8").catch(() => undefined)).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("later accepted evidence resolves an unresolved legacy ACK without a turn", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-legacy-unresolved-accepted-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "legacy-unresolved-accepted-dm";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		const { gatewayDbIdentity: _identity, ...base } = emptyCursors();
		await saveRecoveryCursors(cursorPath, {
			...base,
			gatewayDbIdentity: "restored-db",
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			acknowledged: { [id]: { seq: 2, legacyUnresolved: true } },
			sequence: 2,
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === id ? message : undefined;
						const after = historyAfter(query);
						return !after || BigInt(after) < BigInt(id) ? [message] : [];
					},
				},
			}),
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "restored-db" } };
				if (verb === "gateway.adapterRecovery") return { recorded: true, acceptedMessageIds: [id] };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				return { engaged: true, turnId: "turn-unexpected" };
			},
			async () => ({ images: [image], notice: "" }),
			true,
			"unused-socket",
			async () => {},
			undefined,
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(requests.filter((entry) => entry.verb === "chat.send")).toEqual([]);
		const acknowledged = (await loadRecoveryCursors(cursorPath)).acknowledged[id];
		expect(acknowledged).toMatchObject({ seq: 2 });
		expect(acknowledged?.declined).toBeUndefined();
		expect(acknowledged?.legacyUnresolved).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("later decline-receipt evidence resolves an unresolved legacy ACK to context-only", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-legacy-unresolved-declined-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "legacy-unresolved-declined-dm";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		const { gatewayDbIdentity: _identity, ...base } = emptyCursors();
		await saveRecoveryCursors(cursorPath, {
			...base,
			gatewayDbIdentity: "restored-db",
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			acknowledged: { [id]: { seq: 2, legacyUnresolved: true } },
			sequence: 2,
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === id ? message : undefined;
						const after = historyAfter(query);
						return !after || BigInt(after) < BigInt(id) ? [message] : [];
					},
				},
			}),
			requests,
			{},
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "restored-db" } };
				if (verb === "gateway.adapterRecovery")
					return { recorded: true, acceptedMessageIds: [], declinedMessageIds: [id] };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
				return contextOnly ? { engaged: false, turnId: null } : { engaged: true, turnId: "turn-unexpected" };
			},
			async () => ({ images: [image], notice: "" }),
			true,
			"unused-socket",
			async () => {},
			undefined,
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
		expect(sends[0]?.params.images).toBeUndefined();
		const acknowledged = (await loadRecoveryCursors(cursorPath)).acknowledged[id];
		expect(acknowledged).toMatchObject({ seq: 2, declined: true });
		expect(acknowledged?.legacyUnresolved).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("later legacy context-only evidence resolves an unresolved legacy ACK to context repair", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-legacy-unresolved-legacy-context-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "legacy-unresolved-legacy-context-dm";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		const { gatewayDbIdentity: _identity, ...base } = emptyCursors();
		await saveRecoveryCursors(cursorPath, {
			...base,
			gatewayDbIdentity: "restored-db",
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			acknowledged: { [id]: { seq: 2, legacyUnresolved: true } },
			sequence: 2,
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === id ? message : undefined;
						const after = historyAfter(query);
						return !after || BigInt(after) < BigInt(id) ? [message] : [];
					},
				},
			}),
			requests,
			{},
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "restored-db" } };
				if (verb === "gateway.adapterRecovery") {
					const ids = (params as { messageIds?: string[] }).messageIds;
					if (ids !== undefined)
						return {
							recorded: true,
							acceptedMessageIds: [],
							declinedMessageIds: [],
							legacyContextMessageIds: ids.filter((candidate) => candidate === id),
						};
					return { recorded: true, pendingThreadRoots: [] };
				}
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
				return contextOnly ? { engaged: false, turnId: null } : { engaged: true, turnId: "turn-unexpected" };
			},
			async () => ({ images: [image], notice: "" }),
			true,
			"unused-socket",
			async () => {},
			undefined,
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
		expect(sends[0]?.params.images).toBeUndefined();
		const acknowledged = (await loadRecoveryCursors(cursorPath)).acknowledged[id];
		expect(acknowledged).toMatchObject({ seq: 2, declined: true, contextRepair: true });
		expect(acknowledged?.legacyUnresolved).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("a base context-only image ACK rebuilds its context after a restore predating that row", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-base-context-restore-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "base-context-restore-dm";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const id = snowflakeFromTimestamp(now - 60_000);
	const message = dmMessage(id, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	const contextSends: Array<{ messageId?: string; contextOnly?: boolean; images?: unknown }> = [];
	const otherSends: string[] = [];
	let identity = "first-db";
	let restoredDbHasRow = true;
	try {
		const { gatewayDbIdentity: _identity, ...base } = emptyCursors();
		await saveRecoveryCursors(cursorPath, {
			...base,
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			acknowledged: { [id]: { seq: 2 } },
			sequence: 2,
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === id ? message : undefined;
						const after = historyAfter(query);
						return !after || BigInt(after) < BigInt(id) ? [message] : [];
					},
				},
			}),
			requests,
			{},
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity } };
				if (verb === "gateway.adapterRecovery") {
					const ids = (params as { messageIds?: string[] }).messageIds ?? [];
					return {
						recorded: true,
						acceptedMessageIds: [],
						declinedMessageIds: [],
						legacyContextMessageIds: restoredDbHasRow ? ids.filter((candidate) => candidate === id) : [],
					};
				}
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const payload = params as {
					messageId?: string;
					engagement?: { contextOnly?: boolean };
					images?: unknown;
				};
				if (payload.engagement?.contextOnly === true) {
					contextSends.push({
						messageId: payload.messageId,
						contextOnly: true,
						images: payload.images,
					});
					restoredDbHasRow = true;
					return { engaged: false, turnId: null };
				}
				otherSends.push(payload.messageId ?? "missing");
				return { engaged: true, turnId: "turn-unexpected" };
			},
			async () => ({ images: [image], notice: "" }),
			true,
			"unused-socket",
			async () => {},
			undefined,
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		// The base ACK is classified against the pre-restore legacy context row and
		// persisted as a context-repair fence, not left unresolved or turned into a turn.
		expect(otherSends).toEqual([]);
		expect(contextSends).toHaveLength(1);
		expect(contextSends[0]).toMatchObject({ messageId: id, contextOnly: true, images: undefined });
		let cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors.gatewayDbIdentity).toBe("first-db");
		expect(cursors.acknowledged[id]).toMatchObject({ seq: 2, declined: true, contextRepair: true });
		expect(cursors.acknowledged[id]?.legacyUnresolved).toBeUndefined();
		// Restore a backup from before the context row existed: the evidence query no
		// longer sees a legacy context row, but the durable repair disposition survives.
		identity = "restored-db";
		restoredDbHasRow = false;
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		expect(otherSends).toEqual([]);
		expect(contextSends).toHaveLength(2);
		expect(contextSends[1]).toMatchObject({ messageId: id, contextOnly: true, images: undefined });
		cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors.gatewayDbIdentity).toBe("restored-db");
		expect(cursors.acknowledged[id]).toMatchObject({ seq: 2, declined: true, contextRepair: true });
		expect(cursors.acknowledged[id]?.legacyUnresolved).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("an unresolved legacy ACK does not block newer messages in its conversation", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-legacy-unresolved-newer-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "legacy-unresolved-newer-dm";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 90_000);
	const olderId = snowflakeFromTimestamp(now - 60_000);
	const newerId = snowflakeFromTimestamp(now - 30_000);
	const older = dmMessage(olderId, channelId, true);
	const newer = dmMessage(newerId, channelId, false);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		const { gatewayDbIdentity: _identity, ...base } = emptyCursors();
		await saveRecoveryCursors(cursorPath, {
			...base,
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			acknowledged: { [olderId]: { seq: 2 } },
			sequence: 2,
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === olderId ? older : single === newerId ? newer : undefined;
						const after = historyAfter(query);
						return !after || BigInt(after) < BigInt(olderId)
							? [older, newer]
							: BigInt(after) < BigInt(newerId)
								? [newer]
								: [];
					},
				},
			}),
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "restored-db" } };
				if (verb === "gateway.adapterRecovery") return { recorded: true, acceptedMessageIds: [] };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				return { engaged: true, turnId: "turn-newer" };
			},
			async () => ({ images: [image], notice: "" }),
			true,
			"unused-socket",
			async () => {},
			undefined,
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends.map((entry) => entry.params.messageId)).toEqual([newerId]);
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors.acknowledged[olderId]).toMatchObject({ legacyUnresolved: true });
		expect(cursors.acknowledged[olderId]?.declined).toBeUndefined();
		expect(snowflakeIsAfter(olderId, cursors.recoveredThrough[channelId] as string)).toBe(true);
		expect(await readFile(outboxPath, "utf8").catch(() => undefined)).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("an expired unresolved legacy ACK checkpoints past its message and is not replayed as a new turn", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-legacy-unresolved-expired-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "legacy-unresolved-expired-dm";
	const now = Date.now();
	const expiredId = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS - 60_000);
	const watermark = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS - 120_000);
	const newerId = snowflakeFromTimestamp(now - 30_000);
	const expired = dmMessage(expiredId, channelId, false);
	const newer = dmMessage(newerId, channelId, false);
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		await writeFile(outboxPath, "[]\n");
		const { gatewayDbIdentity: _identity, ...base } = emptyCursors();
		await saveRecoveryCursors(cursorPath, {
			...base,
			gatewayDbIdentity: "restored-db",
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			// Persisted when the restored database lacked evidence for this base ACK.
			acknowledged: {
				[expiredId]: {
					seq: 2,
					legacyUnresolved: true,
					originKey: `discord/dm/${channelId}/peer=human`,
				},
			},
			sequence: 2,
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === expiredId ? expired : single === newerId ? newer : undefined;
						const after = historyAfter(query);
						return !after || BigInt(after) < BigInt(expiredId)
							? [expired, newer]
							: BigInt(after) < BigInt(newerId)
								? [newer]
								: [];
					},
				},
			}),
			requests,
			{},
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "restored-db" } };
				if (verb === "gateway.adapterRecovery") return { recorded: true, acceptedMessageIds: [] };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				// Policy now admits the previously context-only message if it were replayed.
				return { engaged: true, turnId: (params as { messageId?: string }).messageId };
			},
			async () => ({ images: [image], notice: "" }),
			true,
			"unused-socket",
			async () => {},
			undefined,
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends.map((entry) => entry.params.messageId)).toEqual([newerId]);
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors.acknowledged[expiredId]).toBeUndefined();
		expect(snowflakeIsAfter(cursors.recoveredThrough[channelId] as string, expiredId)).toBe(true);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("expiring an unresolved legacy ACK clears held recovery resume state and recovers newer messages", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-legacy-unresolved-expiry-resume-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "legacy-unresolved-expiry-resume-dm";
	const realNow = Date.now;
	let clock = realNow();
	const expiredId = snowflakeFromTimestamp(clock - IMAGE_REPLAY_RETENTION_MS + 60_000);
	const watermark = snowflakeFromTimestamp(clock - IMAGE_REPLAY_RETENTION_MS + 30_000);
	const newerId = snowflakeFromTimestamp(clock - 30_000);
	const expired = dmMessage(expiredId, channelId, false);
	const newer = dmMessage(newerId, channelId, false);
	const requests: Array<{ verb: string; params: any }> = [];
	let failNewer = true;
	try {
		Date.now = () => clock;
		await writeFile(outboxPath, "[]\n");
		const { gatewayDbIdentity: _identity, ...base } = emptyCursors();
		await saveRecoveryCursors(cursorPath, {
			...base,
			gatewayDbIdentity: "restored-db",
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(clock).toISOString(), seq: 1 } },
			acknowledged: { [expiredId]: { seq: 2, legacyUnresolved: true } },
			sequence: 2,
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return single === expiredId ? expired : single === newerId ? newer : undefined;
						const after = historyAfter(query);
						return !after || BigInt(after) < BigInt(expiredId)
							? [expired, newer]
							: BigInt(after) < BigInt(newerId)
								? [newer]
								: [];
					},
				},
			}),
			requests,
			{},
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "restored-db" } };
				if (verb === "gateway.adapterRecovery") return { recorded: true, acceptedMessageIds: [] };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				if ((params as { messageId?: string }).messageId === newerId && failNewer)
					throw Object.assign(new Error("temporary timeout"), { code: "ETIMEDOUT" });
				return { engaged: true, turnId: (params as { messageId?: string }).messageId };
			},
			async () => ({ images: [image], notice: "" }),
			true,
			"unused-socket",
			async () => {},
			undefined,
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		// First pass holds the unresolved ACK and fails on the newer message, leaving
		// in-memory held-scan resume state for this channel.
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		let cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors.acknowledged[expiredId]).toMatchObject({
			legacyUnresolved: true,
			originKey: `discord/dm/${channelId}/peer=human`,
		});
		failNewer = false;
		// Move past the unresolved ACK's 30-day horizon; expiry must checkpoint the
		// cursor and drop the held resume state instead of replaying the old message.
		clock += 120_000;
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		const sendsAfterExpiry = requests
			.filter((entry) => entry.verb === "chat.send")
			.map((entry) => entry.params.messageId);
		expect(sendsAfterExpiry).not.toContain(expiredId);
		expect(sendsAfterExpiry.at(-1)).toBe(newerId);
		cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors.acknowledged[expiredId]).toBeUndefined();
		expect(snowflakeIsAfter(cursors.recoveredThrough[channelId] as string, expiredId)).toBe(true);
	} finally {
		Date.now = realNow;
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("an unresolved legacy ACK does not strand messages beyond the recovery page bound", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-legacy-unresolved-pages-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "legacy-unresolved-pages-dm";
	const now = Date.now();
	const watermark = snowflakeFromTimestamp(now - 3_600_000);
	const ids = Array.from({ length: 620 }, (_, index) => snowflakeFromTimestamp(now - 3_000_000 + index * 1_000));
	const heldId = ids[0] as string;
	const history = ids.map((id) => dmMessage(id, channelId, id === heldId));
	const requests: Array<{ verb: string; params: any }> = [];
	try {
		const { gatewayDbIdentity: _identity, ...base } = emptyCursors();
		await saveRecoveryCursors(cursorPath, {
			...base,
			recoveredThrough: { [channelId]: watermark },
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			acknowledged: { [heldId]: { seq: 2 } },
			sequence: 2,
		});
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						if (single !== undefined) return history.find((message) => message.id === single);
						const after = historyAfter(query) ?? "0";
						return history.filter((message) => BigInt(message.id) > BigInt(after)).slice(0, 100);
					},
				},
			}),
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "restored-db" } };
				if (verb === "gateway.adapterRecovery") return { recorded: true, acceptedMessageIds: [] };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				return { engaged: true, turnId: "turn-paged" };
			},
			async () => ({ images: [image], notice: "" }),
			true,
			"unused-socket",
			async () => {},
			undefined,
			undefined,
			["chat.thread-root-reconcile", "gateway.adapterRecovery.inboundEvidence"],
		);
		await bounded(adapter.recoverMissedMessages());
		await bounded(adapter.recoverMissedMessages());
		await adapter.cursorsFlushed;
		const sent = requests.filter((entry) => entry.verb === "chat.send").map((entry) => entry.params.messageId);
		expect(sent).toEqual(ids.slice(1));
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(snowflakeIsAfter(heldId, cursors.recoveredThrough[channelId] as string)).toBe(true);
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 30_000);

test("restarted ingress waits for an unfinished declined-image context repair", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-declined-pending-restart-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "declined-pending-restart-dm";
	const now = Date.now();
	const olderId = snowflakeFromTimestamp(now - 120_000);
	const newerId = snowflakeFromTimestamp(now - 60_000);
	const olderMessage = dmMessage(olderId, channelId, true);
	const requests: Array<{ verb: string; params: any }> = [];
	let sendStartedResolve!: () => void;
	const sendStarted = new Promise<void>((resolve) => {
		sendStartedResolve = resolve;
	});
	let releaseSendResolve!: () => void;
	const sendGate = new Promise<void>((resolve) => {
		releaseSendResolve = resolve;
	});
	let sendReleased = false;
	try {
		await saveRecoveryCursors(cursorPath, {
			...emptyCursors(),
			knownDms: { [channelId]: { lastSeenAt: new Date(now).toISOString(), seq: 1 } },
			sequence: 1,
		});
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: olderId,
					channelId,
					completed: true,
					completedAt: now - 100_000,
					declined: true,
					declinedPending: true,
					dm: true,
					sourceIdentity: imageSourceIdentity(olderMessage),
					sourceText: olderMessage.content,
				},
			]),
		);
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => {
						const single = singleFetchId(query);
						return single === undefined ? [olderMessage] : single === olderId ? olderMessage : undefined;
					},
				},
			}),
			requests,
			{},
			async (verb) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb === "chat.send") {
					sendStartedResolve();
					await sendGate;
					return { engaged: false, turnId: null };
				}
				return {};
			},
		);
		let resolved = false;
		const barrier = adapter.awaitImagePredecessors(newerId, channelId, channelId).then(() => {
			resolved = true;
		});
		await bounded(sendStarted);
		await delay(20);
		expect(resolved).toBe(false);
		sendReleased = true;
		releaseSendResolve();
		await bounded(barrier);
		expect(resolved).toBe(true);
		const sends = requests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params).toMatchObject({ messageId: olderId, engagement: { contextOnly: true } });
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<PendingImage>;
		expect(rows).toMatchObject([{ messageId: olderId, completed: true, declined: true }]);
		expect(rows[0]?.declinedPending).toBeUndefined();
	} finally {
		if (sendReleased) releaseSendResolve();
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("authorized promotion refuses dispatch when both ordinary and context-only declined budgets are full", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-authorized-reserve-exhausted-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "exhausted-declined-channel";
	const now = Date.now();
	const id = snowflakeFromTimestamp(now - 30_000);
	const message = {
		id,
		content: `<@${bot.id}> look`,
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: (user: unknown) => user === bot },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	try {
		const fences = Array.from({ length: 2_000 }, (_, index) => ({
			messageId: snowflakeFromTimestamp(now - 120_000 - (2_000 - index)),
			channelId,
			completed: true,
			completedAt: now,
			declined: true,
		}));
		const contextOnly = Array.from({ length: 2_000 }, (_, index) => ({
			messageId: snowflakeFromTimestamp(now - 240_000 - (2_000 - index)),
			channelId,
			completed: true,
			completedAt: now,
			declined: true,
			contextOnly: true,
		}));
		await writeFile(outboxPath, JSON.stringify([...fences, ...contextOnly]));
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []),
				},
			}),
			requests,
			{ [channelId]: { engagement: "mention-open" } },
			async () => ({ engaged: false, turnId: null }),
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: true }),
		);
		const engagement = decideInbound(message as never, bot, {});
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		expect(preparations).toBe(0);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(0);
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<PendingImage>;
		const persisted = rows.find((entry) => entry.messageId === id);
		expect(persisted).toMatchObject({ messageId: id, channelId, preflight: "pending" });
		expect(persisted?.request).toBeUndefined();
	} finally {
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("preflight decline persists declined marker before awaiting decline completion and cannot be promoted after restart", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-preflight-declined-window-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "preflight-decline-window";
	const id = snowflakeFromTimestamp(Date.now() - 30_000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const requests: Array<{ verb: string; params: any }> = [];
	let policyEngages = false;
	let preparations = 0;
	let preflightCalls = 0;
	const originalPut = ImageOutbox.prototype.put;
	let abortOnDeclinedPending = true;
	let persistedOnDiskBeforeCompletion: PendingImage | undefined;
	const putSpy = spyOn(ImageOutbox.prototype, "put").mockImplementation(async function (
		this: ImageOutbox,
		entry: PendingImage,
		admission?: { readonly authorized?: boolean },
	) {
		if (abortOnDeclinedPending && entry.messageId === id && entry.declinedPending === true) {
			const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<PendingImage>;
			persistedOnDiskBeforeCompletion = rows.find((row) => row.messageId === id);
			throw new ImageOutboxClosedError();
		}
		return originalPut.call(this, entry, admission);
	});
	try {
		const channel = {
			messages: {
				fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []),
			},
		};
		const adapter = gateway(
			cursorPath,
			async () => channel,
			requests,
			{ [channelId]: { engagement: "mention-open" } },
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
				if (contextOnly) return { engaged: false, turnId: null };
				return { engaged: policyEngages, turnId: policyEngages ? "promoted" : null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => {
				preflightCalls++;
				return { engaged: policyEngages };
			},
		);
		const engagement = decideInbound(message as never, bot, { [channelId]: { engagement: "open" } });
		expect(engagement).toBeDefined();
		// Interruption before finishDeclinedImage writes its declinedPending fence must already
		// have persisted preflight=declined on disk immediately after chat.preflight returned false.
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		expect(preflightCalls).toBe(1);
		expect(preparations).toBe(0);
		expect(persistedOnDiskBeforeCompletion).toMatchObject({ messageId: id, channelId, preflight: "declined" });

		// After restart with an open engagement policy, recovery must repair context only
		// without re-probing preflight or promoting the image into a turn.
		abortOnDeclinedPending = false;
		policyEngages = true;
		const restartedRequests: Array<{ verb: string; params: any }> = [];
		let restartedPreflights = 0;
		const restarted = gateway(
			cursorPath,
			async () => channel,
			restartedRequests,
			{ [channelId]: { engagement: "open" } },
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
				if (contextOnly) return { engaged: false, turnId: null };
				return { engaged: policyEngages, turnId: policyEngages ? "promoted" : null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => {
				restartedPreflights++;
				return { engaged: policyEngages };
			},
		);
		expect(await bounded(restarted.processImage(message as never, engagement!))).toBe("acked");
		expect(restartedPreflights).toBe(0);
		expect(preparations).toBe(0);
		const sends = restartedRequests.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params).toMatchObject({ messageId: id, engagement: { contextOnly: true } });
		expect(sends[0]?.params.images).toBeUndefined();
	} finally {
		putSpy.mockRestore();
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("preflight decline stays fail-closed on same-process retry when both local write and gateway context fail", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-preflight-declined-fail-closed-"));
	const cleanupTimers = trackTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "preflight-decline-fail-closed";
	const id = snowflakeFromTimestamp(Date.now() - 30_000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const requests: Array<{ verb: string; params: any }> = [];
	let policyEngages = false;
	let failDeclinedWrite = true;
	let failGatewayContext = true;
	let preparations = 0;
	let preflightCalls = 0;
	const originalPut = ImageOutbox.prototype.put;
	const putSpy = spyOn(ImageOutbox.prototype, "put").mockImplementation(async function (
		this: ImageOutbox,
		entry: PendingImage,
		admission?: { readonly authorized?: boolean },
	) {
		if (failDeclinedWrite && entry.messageId === id && entry.preflight === "declined")
			throw Object.assign(new Error("EIO: disk full"), { code: "EIO" });
		return originalPut.call(this, entry, admission);
	});
	try {
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []),
				},
			}),
			requests,
			{ [channelId]: { engagement: "open" } },
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
				if (contextOnly) {
					if (failGatewayContext) throw new ProtocolError("verb_failed", "gateway temporarily unavailable");
					return { engaged: false, turnId: null };
				}
				return { engaged: policyEngages, turnId: policyEngages ? "promoted" : null };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => {
				preflightCalls++;
				return { engaged: policyEngages };
			},
		);
		const engagement = decideInbound(message as never, bot, { [channelId]: { engagement: "open" } });
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		expect(preflightCalls).toBe(1);
		expect(preparations).toBe(0);

		// Even after policy flips to engaged and storage recovers, retry must stay context-only.
		policyEngages = true;
		failDeclinedWrite = false;
		failGatewayContext = false;
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("acked");
		expect(preflightCalls).toBe(1);
		expect(preparations).toBe(0);
		const engagedSends = requests.filter(
			(entry) => entry.verb === "chat.send" && entry.params.engagement?.contextOnly !== true,
		);
		expect(engagedSends).toHaveLength(0);
	} finally {
		putSpy.mockRestore();
		cleanupTimers();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("preflight decline fallback expires past the 24-hour deadline and releases later ingress", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-preflight-declined-deadline-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "preflight-decline-deadline";
	const realNow = Date.now;
	let clock = realNow();
	const id = snowflakeFromTimestamp(clock - 60_000);
	const laterId = snowflakeFromTimestamp(clock - 30_000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const requests: Array<{ verb: string; params: any }> = [];
	let preparations = 0;
	let preflightCalls = 0;
	const originalPut = ImageOutbox.prototype.put;
	const putSpy = spyOn(ImageOutbox.prototype, "put").mockImplementation(async function (
		this: ImageOutbox,
		entry: PendingImage,
		admission?: { readonly authorized?: boolean },
	) {
		// The declined marker and its failureAt update both keep failing; the durable
		// cursor attempt clock is the only remaining deadline evidence.
		if (entry.messageId === id && (entry.preflight === "declined" || entry.failureAt !== undefined))
			throw Object.assign(new Error("EIO: disk full"), { code: "EIO" });
		return originalPut.call(this, entry, admission);
	});
	try {
		Date.now = () => clock;
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []),
				},
			}),
			requests,
			{ [channelId]: { engagement: "open" } },
			async (verb, params) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				if (verb !== "chat.send") return { engaged: false, turnId: null };
				const contextOnly = (params as { engagement?: { contextOnly?: boolean } }).engagement?.contextOnly === true;
				if (contextOnly) throw new ProtocolError("verb_failed", "gateway temporarily unavailable");
				return { engaged: true, turnId: "unexpected-turn" };
			},
			async () => {
				preparations++;
				return { images: [image], notice: "" };
			},
			true,
			"unused-socket",
			async () => {},
			async () => {
				preflightCalls++;
				return { engaged: false };
			},
		);
		const engagement = decideInbound(message as never, bot, { [channelId]: { engagement: "open" } });
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		expect(preflightCalls).toBe(1);
		expect(preparations).toBe(0);
		// The declined marker write failed, so no failureAt landed in the outbox; the
		// durable cursor attempt ledger must still carry the deadline clock.
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as PendingImage[];
		expect(rows.find((row) => row.messageId === id)?.failureAt).toBeUndefined();
		await adapter.cursorsFlushed;
		const cursors = await loadRecoveryCursors(cursorPath);
		expect(cursors.attempts[id]?.firstAt).toBeNumber();

		// Before the deadline, later ingress in the same conversation stays held.
		let laterResolved = false;
		const laterBarrier = adapter.awaitImagePredecessors(laterId, channelId, channelId).then(() => {
			laterResolved = true;
		});
		await delay(100);
		expect(laterResolved).toBe(false);

		// Past the 24h deadline, retrying the expired intent terminates it and releases later ingress.
		clock += 25 * 60 * 60 * 1000;
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("skip");
		await bounded(laterBarrier, 2_000);
		expect(laterResolved).toBe(true);
		await bounded(adapter.waitForImage(message as never, Promise.resolve("unavailable")), 2_000);
		const finalRows = JSON.parse(await readFile(outboxPath, "utf8")) as PendingImage[];
		expect(finalRows.find((row) => row.messageId === id)).toMatchObject({
			messageId: id,
			channelId,
			terminal: true,
			audited: true,
		});
		expect(adapter.deadLetters.map((entry) => entry.messageId)).toEqual([id]);
		expect(
			requests.filter((entry) => entry.verb === "chat.send" && entry.params.engagement?.contextOnly !== true),
		).toHaveLength(0);
		expect(preparations).toBe(0);
		expect(preflightCalls).toBe(1);
	} finally {
		Date.now = realNow;
		putSpy.mockRestore();
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("expired preflight decline keeps its deadline clock when the terminal write also fails", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-preflight-declined-deadline-tombstone-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const outboxPath = join(home, "image-outbox.json");
	const channelId = "preflight-decline-deadline-tombstone";
	const realNow = Date.now;
	let clock = realNow();
	const id = snowflakeFromTimestamp(clock - 60_000);
	const laterId = snowflakeFromTimestamp(clock - 30_000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const requests: Array<{ verb: string; params: any }> = [];
	const originalPut = ImageOutbox.prototype.put;
	const putSpy = spyOn(ImageOutbox.prototype, "put").mockImplementation(async function (
		this: ImageOutbox,
		entry: PendingImage,
		admission?: { readonly authorized?: boolean },
	) {
		if (
			entry.messageId === id &&
			(entry.preflight === "declined" || entry.failureAt !== undefined || entry.terminal === true)
		)
			throw Object.assign(new Error("EIO: disk full"), { code: "EIO" });
		return originalPut.call(this, entry, admission);
	});
	try {
		Date.now = () => clock;
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async (query: unknown) => (singleFetchId(query) === id ? message : []),
				},
			}),
			requests,
			{ [channelId]: { engagement: "open" } },
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "test-db" } } : { engaged: false, turnId: null },
			async () => ({ images: [image], notice: "" }),
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: false }),
		);
		const engagement = decideInbound(message as never, bot, { [channelId]: { engagement: "open" } });
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		await adapter.cursorsFlushed;
		const before = await loadRecoveryCursors(cursorPath);
		const firstAt = before.attempts[id]?.firstAt;
		expect(firstAt).toBeNumber();

		clock += 25 * 60 * 60 * 1000;
		// The deadline release still succeeds even though persisting the terminal tombstone fails.
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("skip");
		await adapter.cursorsFlushed;
		const after = await loadRecoveryCursors(cursorPath);
		expect(after.attempts[id]?.firstAt).toBe(firstAt);
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as PendingImage[];
		const persisted = rows.find((row) => row.messageId === id);
		expect(persisted?.terminal).toBeUndefined();
		expect(persisted?.failureAt).toBeUndefined();
		expect(adapter.deadLetters.map((entry) => entry.messageId)).toEqual([id]);

		// A restarted adapter still sees the preserved cursor clock and does not hold later ingress.
		const restarted = gateway(
			cursorPath,
			async () => ({ messages: { fetch: async () => [] } }),
			[],
			{ [channelId]: { engagement: "open" } },
			undefined,
			undefined,
			false,
		);
		await bounded(restarted.awaitImagePredecessors(laterId, channelId, channelId), 2_000);
	} finally {
		Date.now = realNow;
		putSpy.mockRestore();
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);

test("a deleted preflight-declined image whose marker write keeps failing still expires after 24 hours", async () => {
	const home = await mkdtemp(join(tmpdir(), "discord-image-preflight-declined-deleted-deadline-"));
	const held = holdRetryTimers();
	const cursorPath = join(home, "recovery-cursor.json");
	const channelId = "preflight-decline-deleted-deadline";
	const realNow = Date.now;
	let clock = realNow();
	const id = snowflakeFromTimestamp(clock - 60_000);
	const laterId = snowflakeFromTimestamp(clock - 30_000);
	const message = {
		id,
		content: "look at this",
		author: { id: "human", username: "human", bot: false },
		channel: { id: channelId, name: "general", isDMBased: () => false },
		mentions: { has: () => false },
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	};
	const requests: Array<{ verb: string; params: any }> = [];
	const originalPut = ImageOutbox.prototype.put;
	const putSpy = spyOn(ImageOutbox.prototype, "put").mockImplementation(async function (
		this: ImageOutbox,
		entry: PendingImage,
		admission?: { readonly authorized?: boolean },
	) {
		if (
			entry.messageId === id &&
			(entry.preflight === "declined" || entry.declined === true || entry.failureAt !== undefined)
		)
			throw Object.assign(new Error("EIO: disk full"), { code: "EIO" });
		return originalPut.call(this, entry, admission);
	});
	try {
		Date.now = () => clock;
		const adapter = gateway(
			cursorPath,
			async () => ({
				messages: {
					fetch: async () => {
						throw Object.assign(new Error("Unknown Message"), { code: 10008 });
					},
				},
			}),
			requests,
			{ [channelId]: { engagement: "open" } },
			async (verb) =>
				verb === "gateway.status" ? { database: { identity: "test-db" } } : { engaged: false, turnId: null },
			async () => ({ images: [image], notice: "" }),
			true,
			"unused-socket",
			async () => {},
			async () => ({ engaged: false }),
		);
		const engagement = decideInbound(message as never, bot, { [channelId]: { engagement: "open" } });
		expect(engagement).toBeDefined();
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("unavailable");
		await adapter.cursorsFlushed;
		expect((await loadRecoveryCursors(cursorPath)).attempts[id]?.firstAt).toBeNumber();

		clock += 25 * 60 * 60 * 1000;
		expect(await bounded(adapter.processImage(message as never, engagement!))).toBe("skip");
		await bounded(adapter.awaitImagePredecessors(laterId, channelId, channelId), 2_000);
		expect(requests.filter((entry) => entry.verb === "chat.send")).toHaveLength(0);
	} finally {
		Date.now = realNow;
		putSpy.mockRestore();
		held.cleanup();
		await rm(home, { recursive: true, force: true });
	}
}, 15_000);
