import { afterAll, afterEach, beforeAll, expect, spyOn, test } from "bun:test";
import { mkdir, mkdtemp, open, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { ImagePreparationBudget } from "@gajae-gateway/images";
import { encodeFrame, MAX_FRAME_BYTES, originKey, PROFILE_VERSION, ProtocolError } from "@gajae-gateway/protocol";
import {
	createDiscordImagePreparer,
	DiscordImagePreparationError,
	type prepareDiscordImages,
} from "../src/attachments";
import { IMAGE_REPLAY_RETENTION_MS } from "../src/image-outbox";
import type { DiscordInboundMessage } from "../src/main";
import {
	createDiscordMessageCreateHandler,
	decideInbound,
	describeMessageEdit,
	JoinedThreadHistoryCache,
	LruSet,
	monitorFailureDecision,
	ReconnectingGateway,
} from "../src/main";
import {
	classifyRecoveryFailure,
	expireUnresolvedLegacyAcknowledgements,
	loadRecoveryCursors,
	RECOVERY_ACKNOWLEDGED_CAP,
	RECOVERY_BOOTSTRAP_LOOKBACK_MS,
	RECOVERY_DEAD_LETTER_CAP,
	RECOVERY_DECLINED_ACKNOWLEDGED_CAP,
	RECOVERY_KNOWN_DM_CAP,
	RECOVERY_KNOWN_DM_TTL_MS,
	RECOVERY_MAX_ATTEMPTS,
	RECOVERY_MAX_PAGES,
	RECOVERY_PAGE_LIMIT,
	RECOVERY_RETRY_BASE_MS,
	RECOVERY_UNIFORM_FAILURE_LIMIT,
	type RecoverableChannel,
	type RecoveryCursorState,
	RecoveryGate,
	recordAcknowledged,
	recordAttempt,
	recordDeadLetter,
	recordDeclinedAcknowledged,
	recordPayloadUnknownAcknowledged,
	recoverConversation,
	recoveryCursorPath,
	rememberKnownDm,
	retainRecoveryCursors,
	saveRecoveryCursors,
	snowflakeFromTimestamp,
	snowflakeIsAfter,
} from "../src/recovery";

const bot = { id: "bot-9" };
/** discord.js accepts a bare id or `{ message, force }`; the fake must accept both. */
const singleFetchId = (query: unknown): string | undefined =>
	typeof query === "string" ? query : (query as { message?: string } | undefined)?.message;

/** Full cursor-store state from just its watermarks. */
function cursorState(recoveredThrough: Record<string, string>): RecoveryCursorState {
	return {
		recoveredThrough,
		quarantined: {},
		knownDms: {},
		attempts: {},
		acknowledged: {},
		deadLetters: [],
		deadLetterDigest: {},
		sequence: 0,
		gatewayDbIdentity: "test-db",
	};
}

/** Quarantined watermarks without their ordering metadata, for readable assertions. */
function watermarks(parked: Readonly<Record<string, { watermark: string }>>): Record<string, string> {
	return Object.fromEntries(Object.entries(parked).map(([id, entry]) => [id, entry.watermark]));
}

function message(id: string, overrides: Partial<DiscordInboundMessage> = {}): DiscordInboundMessage {
	return {
		id,
		content: `hello <@${bot.id}>`,
		author: { id: `author-${id}` },
		channel: { id: "channel-1", name: "general" },
		guild: { name: "guild" },
		mentions: { has: (user: unknown) => user === bot },
		...overrides,
	} as DiscordInboundMessage;
}

/**
 * Fake Discord channel: forward-paginates from `after` (ascending) for recovery,
 * and returns the newest page (descending, like the REST API) when no cursor is given.
 */
function fakeChannel(
	all: DiscordInboundMessage[],
): RecoverableChannel & { fetches: Array<{ after?: string; limit?: number; message?: string; force?: boolean }> } {
	const fetches: Array<{ after?: string; limit?: number; message?: string; force?: boolean }> = [];
	return {
		fetches,
		messages: {
			async fetch(options: { after?: string; limit?: number; message?: string; force?: boolean }) {
				fetches.push(options);
				if (options.message !== undefined) {
					const found = all.find((candidate) => candidate.id === options.message);
					if (!found) throw Object.assign(new Error("Unknown Message"), { code: 10008 });
					return found as never;
				}
				const ascending = [...all].sort((a, b) => (BigInt(a.id) < BigInt(b.id) ? -1 : 1));
				if (options.after !== undefined) {
					return ascending.filter((m) => BigInt(m.id) > BigInt(options.after as string)).slice(0, options.limit);
				}
				return ascending.slice(-(options.limit ?? all.length)).reverse();
			},
		},
	} as never;
}

/** Fake gateway with the same durable contract as chat.send: dedupe by message id. */
function fakeGateway() {
	const sent: Array<{ messageId: string; engagement: unknown }> = [];
	const seen = new Set<string>();
	return {
		sent,
		send(messageId: string, engagement: unknown): "acked" | "duplicate" {
			if (seen.has(messageId)) return "duplicate";
			seen.add(messageId);
			sent.push({ messageId, engagement });
			return "acked";
		},
	};
}

/** Mirrors the live path: adapter LRU + decideInbound + gateway durable dedupe. */
function wiredDeliver(
	gateway: ReturnType<typeof fakeGateway>,
	lru: LruSet,
	channels?: Record<string, { engagement?: "open" }>,
) {
	return async (m: ReturnType<typeof message>) => {
		if (!lru.addIfAbsent(m.id)) return "duplicate";
		const engagement = decideInbound(m, bot, channels);
		if (!engagement) return "duplicate";
		return gateway.send(m.id, engagement);
	};
}

let home: string;
beforeAll(async () => {
	home = await mkdtemp(join(tmpdir(), "gajaeway-discord-recovery-"));
});
afterAll(async () => {
	await rm(home, { recursive: true, force: true });
});

test("cursor path lives under the adapter home", () => {
	expect(recoveryCursorPath(home)).toBe(join(home, "adapters", "discord", "recovery-cursor.json"));
});

test("cursor store round-trips and ignores malformed state", async () => {
	const path = recoveryCursorPath(home);
	const expectedEmpty: RecoveryCursorState = {
		recoveredThrough: {},
		quarantined: {},
		knownDms: {},
		attempts: {},
		acknowledged: {},
		deadLetters: [],
		deadLetterDigest: {},
		sequence: 0,
	};
	const missing = await loadRecoveryCursors(join(home, "missing.json"));
	expect(missing).toEqual(expectedEmpty);
	expect(missing.gatewayDbIdentity).toBeUndefined();
	await saveRecoveryCursors(path, cursorState({ "channel-1": "1000", bad: "x" }));
	const state = await loadRecoveryCursors(path);
	expect(state.recoveredThrough["channel-1"]).toBe("1000");
	expect(state.recoveredThrough.bad).toBeUndefined();
	await writeFile(path, "not json{", "utf8");
	const malformed = await loadRecoveryCursors(path);
	expect(malformed).toEqual(expectedEmpty);
	expect(malformed.gatewayDbIdentity).toBeUndefined();
});

test("known DM recovery origins are capped, refreshed, and expired", () => {
	const now = Date.UTC(2026, 8, 4, 0, 0, 0);
	let state = cursorState({});
	state = rememberKnownDm(state, "dm-old", now - RECOVERY_KNOWN_DM_TTL_MS - 1, 2);
	state = rememberKnownDm(state, "dm-1", now - 1_000, 2);
	state = rememberKnownDm(state, "dm-2", now, 2);
	expect(Object.keys(state.knownDms).sort()).toEqual(["dm-1", "dm-2"]);
	state = rememberKnownDm(state, "dm-1", now + 1_000, RECOVERY_KNOWN_DM_CAP);
	expect(state.knownDms["dm-1"].seq).toBeGreaterThan(state.knownDms["dm-2"].seq);
});

test("snowflake ordering and bootstrap cursor are time-correct", () => {
	expect(snowflakeIsAfter("2000", "1000")).toBe(true);
	expect(snowflakeIsAfter("1000", "2000")).toBe(false);
	const at = Date.UTC(2026, 7, 28, 3, 49, 13);
	const cursor = snowflakeFromTimestamp(at);
	expect(Number((BigInt(cursor) >> 22n) + 1_420_070_400_000n)).toBe(at);
});

test("non-engaged missed message is delivered exactly once and advances the cursor", async () => {
	const gateway = fakeGateway();
	const lru = new LruSet();
	const channel = fakeChannel([
		message("100", { content: "talking to <@other-bot> here", mentions: { has: () => false } }),
	]);
	const deliver = wiredDeliver(gateway, lru);
	const first = await recoverConversation(channel, { nowMs: 0, deliver });
	expect(first).toEqual({
		advancedTo: "100",
		delivered: 1,
		duplicates: 0,
		skipped: 0,
		discarded: 0,
		held: 0,
		truncated: false,
		failed: false,
	});
	const [send] = gateway.sent;
	expect(send.messageId).toBe("100");
	expect((send.engagement as { mentioned: boolean }).mentioned).toBe(false);
	// A second recovery run (e.g. restart with a stale in-memory LRU) must not re-deliver.
	const second = await recoverConversation(channel, { cursor: first.advancedTo, nowMs: 0, deliver });
	expect(second.delivered).toBe(0);
	expect(gateway.sent).toHaveLength(1);
});

test("self-addressed missed message creates exactly one turn when authorized", async () => {
	const gateway = fakeGateway();
	const lru = new LruSet();
	const channel = fakeChannel([message("200")]);
	const outcome = await recoverConversation(channel, { nowMs: 0, deliver: wiredDeliver(gateway, lru) });
	expect(outcome.delivered).toBe(1);
	expect((gateway.sent[0].engagement as { mentioned: boolean }).mentioned).toBe(true);
	expect(gateway.sent).toHaveLength(1);
});

test("other-bot mention stays context-only and never triggers engagement", async () => {
	const gateway = fakeGateway();
	const lru = new LruSet();
	const channel = fakeChannel([message("300", { content: "hey <@999> do a thing", mentions: { has: () => false } })]);
	await recoverConversation(channel, { nowMs: 0, deliver: wiredDeliver(gateway, lru) });
	expect((gateway.sent[0].engagement as { mentioned: boolean }).mentioned).toBe(false);
});

test("live/backfill race delivers exactly once by message id", async () => {
	const gateway = fakeGateway();
	const lru = new LruSet();
	const channel = fakeChannel([message("400")]);
	const deliver = wiredDeliver(gateway, lru, { "channel-1": { engagement: "open" } });
	// Live messageCreate wins the race; recovery replays the same id moments later.
	const engagement = decideInbound(message("400"), bot, { "channel-1": { engagement: "open" } });
	expect(gateway.send("400", engagement)).toBe("acked");
	const outcome = await recoverConversation(channel, { cursor: "0", nowMs: 0, deliver });
	expect(outcome.delivered).toBe(0);
	expect(outcome.duplicates).toBe(1);
	expect(gateway.sent).toHaveLength(1);
});

test("shared gate joins live and backfill attempts and retries a rejected send", async () => {
	const gate = new RecoveryGate(2);
	let attempts = 0;
	let reject = true;
	const attempt = async () => {
		attempts++;
		await Promise.resolve();
		if (reject) {
			reject = false;
			return "unavailable" as const;
		}
		return "acked" as const;
	};
	await Promise.all([gate.join("401", attempt), gate.join("401", attempt)]);
	expect(attempts).toBe(1);
	expect(gate.acked("401")).toBe(false);
	expect(await gate.join("401", attempt)).toBe("acked");
	expect(attempts).toBe(2);
	expect(await gate.join("401", attempt)).toBe("duplicate");
	expect(attempts).toBe(2);
});

test("interrupted recovery before ack leaves the message retryable", async () => {
	const gateway = fakeGateway();
	const attempted: string[] = [];
	const deliver = async (m: ReturnType<typeof message>) => {
		attempted.push(m.id);
		if (m.id === "502" && attempted.filter((id) => id === "502").length === 1) return "unavailable";
		return gateway.send(m.id, { mentioned: true });
	};
	const channel = fakeChannel([message("501"), message("502"), message("503")]);
	const outcome = await recoverConversation(channel, { cursor: "0", nowMs: 0, deliver });
	expect(outcome).toEqual({
		advancedTo: "501",
		delivered: 1,
		duplicates: 0,
		skipped: 0,
		discarded: 0,
		held: 0,
		truncated: false,
		failed: true,
	});
	// Retry after reconnect: the failed message is still first, later ones still pending.
	const retry = await recoverConversation(channel, { cursor: outcome.advancedTo, nowMs: 0, deliver });
	expect(attempted.filter((id) => id === "502")).toHaveLength(2);
	expect(retry.failed).toBe(false);
	expect(retry.delivered).toBe(2);
});

test("an acknowledgement still in flight across a database restore cannot suppress replay", async () => {
	const gate = new RecoveryGate();
	let release!: () => void;
	const held = new Promise<void>((resolve) => {
		release = resolve;
	});
	let attempts = 0;
	const first = gate.join("message-1", async () => {
		attempts++;
		await held;
		return "acked";
	});
	await Promise.resolve();
	gate.resetAcknowledged();
	const joined = gate.join("message-1", async () => {
		attempts++;
		return "acked";
	});
	release();
	expect(await first).toBe("unavailable");
	expect(await joined).toBe("unavailable");
	expect(attempts).toBe(1);
	expect(gate.acked("message-1")).toBe(false);
	expect(await gate.join("message-1", async () => "acked")).toBe("acked");
});
test("gateway rejection is retried inside the pass and a duplicate ack advances the cursor", async () => {
	const cursorPath = join(home, "retry", "recovery-cursor.json");
	const inbound = message(snowflakeFromTimestamp(Date.now()));
	const channel = fakeChannel([inbound]);
	const requests: string[] = [];
	const requestParams: unknown[] = [];
	let reject = true;
	const client = {
		request: async (verb: string, params: unknown) => {
			requests.push(verb);
			requestParams.push(params);
			if (verb === "chat.send" && reject) {
				reject = false;
				throw new Error("gateway unavailable");
			}
			return { engaged: true, turnId: null };
		},
	};
	const firstGateway = wiredGateway(channel, client, cursorPath);
	const first = await firstGateway.recoverMissedMessages();
	expect(first).toBeUndefined();
	// The rejected send burned one attempt and the in-pass retry acked it: two chat.sends,
	// one watermark. A reconnect afterwards has nothing left to replay. (The first status
	// poll of the database identity is a separate, additive request.)
	expect(requests.filter((verb) => verb !== "gateway.status")).toEqual(["chat.send", "chat.send"]);
	for (const params of requestParams) {
		expect(params).toMatchObject({ messageId: inbound.id, recovery: true });
	}
	await settle();
	const persisted = await loadRecoveryCursors(cursorPath);
	expect(persisted.recoveredThrough).toEqual({ "channel-1": inbound.id });
	// The ledger entry for the retried message is released once it lands.
	expect(persisted.attempts).toEqual({});
	const secondGateway = wiredGateway(fakeChannel([inbound]), client, cursorPath);
	await secondGateway.recoverMissedMessages();
	await secondGateway.recoverMissedMessages();
	expect(requests.filter((verb) => verb !== "gateway.status")).toEqual(["chat.send", "chat.send"]);
});

test("cold-start recovery waits for both gateway client and Discord user", async () => {
	const cursorPath = join(home, "cold-start", "recovery-cursor.json");
	const inbound = message(snowflakeFromTimestamp(Date.now()));
	let fetches = 0;
	let botUser: unknown;
	const channel = fakeChannel([inbound]);
	const client = {
		request: async (verb: string) => (verb === "gateway.status" ? { database: { identity: "test-db" } } : {}),
		onChatMessage: () => () => {},
	};
	const config = {
		tokenFile: "token",
		token: "redacted",
		configPath: "config",
		channels: { "channel-1": {} },
	} as const;
	const gateway = new ReconnectingGateway(
		"socket",
		{
			channels: {
				fetch: async () => {
					fetches++;
					return channel;
				},
			},
		},
		config,
		undefined,
		undefined,
		cursorPath,
		() => botUser,
		client as never,
	);
	await gateway.recoverMissedMessages();
	expect(fetches).toBe(0);
	botUser = bot;
	await Promise.all([gateway.recoverMissedMessages(), gateway.recoverMissedMessages()]);
	expect(fetches).toBe(1);
});

test("an active thread gap is recovered once through its configured parent", async () => {
	await exerciseThreadGap(false);
});

test("a thread first discovered after restore and restart replays beyond bootstrap", async () => {
	await exerciseThreadGap(true);
});

for (const type of ["public", "private"] as const) {
	for (const count of [101, 200, 201]) {
		test(`archived ${type} discovery paginates ${count} threads and preserves incomplete recovery at the cap`, async () => {
			const cursorPath = join(home, `archived-${type}-${count}`, "recovery-cursor.json");
			const now = Date.now();
			const threads = Array.from({ length: count }, (_, index) => {
				const id = snowflakeFromTimestamp(now - 60_000 - index * 1000);
				const missed = message(snowflakeFromTimestamp(now - 25 * 86400_000 - index * 1000), {
					channel: { id, parentId: "channel-1", isThread: () => true },
				});
				return Object.assign(fakeChannel([missed]), {
					id,
					parentId: "channel-1",
					archiveTimestamp: now - index * 1000,
					missed,
				});
			});
			const calls: Array<{ type: string; limit: number; before?: Date | string }> = [];
			const parent = Object.assign(fakeChannel([]), {
				threads: {
					fetchActive: async () => ({ threads: [] }),
					fetchArchived: async (options: { type: string; limit: number; before?: Date | string }) => {
						calls.push(options);
						if (options.type !== type) return { threads: new Map(), hasMore: false };
						const before = options.before;
						if (before !== undefined) {
							if (type === "public") expect(before).toBeInstanceOf(Date);
							else expect(typeof before).toBe("string");
						}
						const remaining = threads.filter((thread) =>
							before === undefined
								? true
								: before instanceof Date
									? thread.archiveTimestamp < before.getTime()
									: BigInt(thread.id) < BigInt(before),
						);
						return {
							threads: new Map(remaining.slice(0, options.limit).map((thread) => [thread.id, thread])),
							hasMore: remaining.length > options.limit,
						};
					},
				},
			});
			await saveRecoveryCursors(cursorPath, { ...cursorState({}), gatewayDbIdentity: "previous" });
			const sent: string[] = [];
			const gateway = new ReconnectingGateway(
				"socket",
				{ channels: { fetch: async (id: string) => threads.find((thread) => thread.id === id) ?? parent } },
				{ tokenFile: "token", token: "redacted", configPath: "config", channels: { "channel-1": {} } } as never,
				undefined,
				undefined,
				cursorPath,
				() => bot,
				{
					request: async (verb: string, params?: unknown) => {
						if (verb === "gateway.status") return { database: { identity: "test-db" } };
						sent.push((params as { messageId: string }).messageId);
						return {};
					},
					onChatMessage: () => () => {},
				} as never,
				async () => {},
			);
			const cleanupTimers = trackTimers();
			try {
				await gateway.recoverMissedMessages();
				await gateway.cursorsFlushed;
				const pages = calls.filter((call) => call.type === type);
				expect(pages).toHaveLength(2);
				expect(pages.map((page) => page.limit)).toEqual([100, 100]);
				expect(pages[1]?.before).toEqual(type === "public" ? new Date(threads[99]!.archiveTimestamp) : threads[99]!.id);
				expect(sent).toEqual(threads.slice(0, 200).map((thread) => thread.missed.id));
				expect(gateway.recoveryRetryPending).toBe(count > 200);
				const state = await loadRecoveryCursors(cursorPath);
				expect(state.recoveredThrough[threads[100]!.id]).toBe(threads[100]!.missed.id);
				if (count > 200) {
					expect(state.recoveredThrough[threads[200]!.id]).toBeUndefined();
					expect(state.restoredThreadParents).toContain("channel-1");
				}
			} finally {
				cleanupTimers();
			}
		}, 12_000);
	}
}

async function exerciseThreadGap(restore: boolean) {
	const cursorPath = join(home, restore ? "thread-restore" : "thread-gap", "recovery-cursor.json");
	const missed = message(snowflakeFromTimestamp(Date.now() - (restore ? 25 * 86400_000 : 60_000)), {
		channel: { id: "thread-1", parentId: "channel-1", isThread: () => true, name: "monitor" },
	});
	const thread = Object.assign(fakeChannel([missed]), { id: "thread-1", parentId: "channel-1" });
	let visible = !restore;
	const parent = Object.assign(fakeChannel([]), {
		threads: {
			fetchActive: async () => ({ threads: visible ? [thread] : [] }),
			fetchArchived: async () => ({ threads: [], hasMore: false }),
		},
	});
	const sent: string[] = [];
	const connect = () =>
		new ReconnectingGateway(
			"socket",
			{ channels: { fetch: async (id: string) => (id === "thread-1" ? thread : parent) } },
			{ tokenFile: "token", token: "redacted", configPath: "config", channels: { "channel-1": {} } } as never,
			undefined,
			undefined,
			cursorPath,
			() => bot,
			{
				request: async (verb: string, params?: unknown) => {
					if (verb === "gateway.status") return { database: { identity: "test-db" } };
					sent.push((params as { messageId: string }).messageId);
					return {};
				},
				onChatMessage: () => () => {},
			} as never,
			async () => {},
		);
	if (restore) {
		await saveRecoveryCursors(cursorPath, { ...cursorState({}), gatewayDbIdentity: "previous" });
		const initial = connect();
		await initial.recoverMissedMessages();
		await initial.cursorsFlushed;
		expect((await loadRecoveryCursors(cursorPath)).gatewayDbIdentity).toBe("test-db");
		visible = true;
	}
	const gateway = connect();
	await gateway.recoverMissedMessages();
	expect(sent).toEqual([missed.id]);
	expect((await loadRecoveryCursors(cursorPath)).recoveredThrough["thread-1"]).toBe(missed.id);
	await gateway.recoverMissedMessages();
	expect(sent).toEqual([missed.id]);
}

test("a rejected identity probe holds recovery instead of advancing a stale cursor", async () => {
	const cursorPath = join(home, "identity-probe-failure", "recovery-cursor.json");
	const missed = message(snowflakeFromTimestamp(Date.now() - 60_000));
	const channel = fakeChannel([missed]);
	const afterProbe: string[] = [];
	let probes = 0;
	await saveRecoveryCursors(cursorPath, cursorState({}));
	const gateway = wiredGateway(
		channel,
		{
			request: async (verb: string) => {
				if (verb === "gateway.status") {
					probes++;
					throw new Error("status unavailable");
				}
				afterProbe.push(verb);
				return {};
			},
		},
		cursorPath,
		{ "channel-1": {} },
		() => bot,
		undefined,
		null,
	);
	const cleanupTimers = trackTimers();
	try {
		await gateway.recoverMissedMessages();
		// A rejected probe must abort before the pass reads history or sends anything.
		expect(probes).toBe(1);
		expect(afterProbe).toEqual([]);
		expect(channel.fetches).toEqual([]);
		expect((await loadRecoveryCursors(cursorPath)).recoveredThrough["channel-1"]).toBeUndefined();
		expect(gateway.recoveryRetryPending).toBe(true);
	} finally {
		cleanupTimers();
	}
});

test("a permission-dead thread keeps its gap and does not block sibling recovery", async () => {
	const cursorPath = join(home, "thread-permission", "recovery-cursor.json");
	const healthyMessage = message(snowflakeFromTimestamp(Date.now() - 60_000), {
		channel: { id: "thread-good", parentId: "channel-1", isThread: () => true },
	});
	const blocked = Object.assign(fakeChannel([]), { id: "thread-blocked", parentId: "channel-1" });
	const healthy = Object.assign(fakeChannel([healthyMessage]), { id: "thread-good", parentId: "channel-1" });
	const parent = Object.assign(fakeChannel([]), {
		threads: {
			fetchActive: async () => ({ threads: [blocked, healthy] }),
			fetchArchived: async () => ({ threads: [], hasMore: false }),
		},
	});
	const permission = Object.assign(new Error("Missing Access"), { code: 50_001 });
	const gateway = new ReconnectingGateway(
		"socket",
		{
			channels: {
				fetch: async (id: string) => {
					if (id === "thread-blocked") throw permission;
					return id === "thread-good" ? healthy : parent;
				},
			},
		},
		{ tokenFile: "token", token: "redacted", configPath: "config", channels: { "channel-1": {} } } as never,
		undefined,
		undefined,
		cursorPath,
		() => bot,
		{
			request: async (verb: string) => (verb === "gateway.status" ? { database: { identity: "test-db" } } : {}),
			onChatMessage: () => () => {},
		} as never,
		async () => {},
	);
	await gateway.recoverMissedMessages();
	await gateway.recoverMissedMessages();
	await gateway.recoverMissedMessages();
	const state = await loadRecoveryCursors(cursorPath);
	expect(state.recoveredThrough["thread-good"]).toBe(healthyMessage.id);
	expect(BigInt(state.recoveredThrough["thread-blocked"]!)).toBeLessThan(
		BigInt(snowflakeFromTimestamp(Date.now() - 29 * 86400000)),
	);
	expect(gateway.recoveryRetryPending).toBe(false);
});

test("a known DM gap survives restart without a configured channel", async () => {
	const cursorPath = join(home, "dm-gap", "recovery-cursor.json");
	const liveId = snowflakeFromTimestamp(Date.now());
	const dmOrigin = { platform: "discord", kind: "dm", conversationId: "dm-1", peerId: "author-live" } as const;
	const seen = new Set<string>();
	const sent: string[] = [];
	const client = {
		request: async (_verb: string, params?: unknown) => {
			const id = (params as { messageId: string }).messageId;
			if (!seen.has(id)) sent.push(id);
			seen.add(id);
			return {};
		},
		onChatMessage: () => () => {},
	};
	const first = wiredGateway(fakeChannel([]), client, cursorPath, {});
	await first.requestInbound(liveId, dmOrigin, "live", { mentioned: false, group: false, authorId: "author-live" });
	await first.cursorsFlushed;
	expect((await loadRecoveryCursors(cursorPath)).knownDms["dm-1"]).toBeDefined();
	const missed = message(snowflakeFromTimestamp(Date.now() - 60_000), {
		author: { id: "author-live" },
		channel: { id: "dm-1", isDMBased: () => true },
	});
	const restarted = wiredGateway(fakeChannel([missed]), client, cursorPath, {});
	await restarted.recoverMissedMessages();
	expect(sent).toEqual([liveId, missed.id]);
	expect((await loadRecoveryCursors(cursorPath)).recoveredThrough["dm-1"]).toBe(missed.id);
});

test("long gaps paginate forward and report truncation at the page bound", async () => {
	const ids = ["10", "20", "30", "40", "50", "60"];
	const channel = fakeChannel(ids.map((id) => message(id)));
	const delivered: string[] = [];
	const outcome = await recoverConversation(channel, {
		nowMs: 0,
		pageLimit: 2,
		maxPages: 2,
		deliver: async (m) => {
			delivered.push(m.id);
			return "acked";
		},
	});
	expect(outcome.truncated).toBe(true);
	expect(outcome.delivered).toBe(4);
	expect(outcome.advancedTo).toBe("40");
	expect(delivered).toEqual(["10", "20", "30", "40"]);
	expect(channel.fetches[1].after).toBe("20");
	// Defaults stay bounded.
	expect(RECOVERY_PAGE_LIMIT).toBe(100);
	expect(RECOVERY_MAX_PAGES).toBeLessThanOrEqual(10);
});

test("a held tail candidate does not refetch the processed page prefix", async () => {
	const channel = fakeChannel([message("10"), message("20"), message("30"), message("40")]);
	const delivered: string[] = [];
	const outcome = await recoverConversation(channel, {
		cursor: "0",
		nowMs: 0,
		pageLimit: 2,
		maxPages: 2,
		uniformFailureLimit: 3,
		deliver: async (item) => {
			delivered.push(item.id);
			return item.id === "20" ? "discard-candidate" : "duplicate";
		},
	});
	expect(channel.fetches).toEqual([
		{ after: "0", limit: 2 },
		{ after: "20", limit: 2 },
	]);
	expect(delivered).toEqual(["10", "20", "30", "40"]);
	expect(outcome).toMatchObject({ advancedTo: "10", delivered: 0, duplicates: 3, held: 1, failed: true });
});

test("normalizes Discord Collections and delivers every page in ascending snowflake order", async () => {
	const values = [message("901"), message("903"), message("902")];
	const channel: RecoverableChannel = {
		messages: {
			async fetch(options) {
				const after = options.after ?? "0";
				return new Map(
					values
						.filter((item) => BigInt(item.id) > BigInt(after))
						.toReversed()
						.map((item) => [item.id, item]),
				);
			},
		},
	};
	const delivered: string[] = [];
	const outcome = await recoverConversation(channel, {
		cursor: "0",
		nowMs: 0,
		pageLimit: 3,
		deliver: async (item) => {
			delivered.push(item.id);
			return "acked";
		},
	});
	expect(delivered).toEqual(["901", "902", "903"]);
	expect(outcome.advancedTo).toBe("903");
});

test("bootstrap lookback bounds the first-run gap to 24h", async () => {
	const now = Date.UTC(2026, 7, 28, 3, 0, 0);
	const inside = message(snowflakeFromTimestamp(now - 3600_000));
	const outside = message(snowflakeFromTimestamp(now - 48 * 3600_000));
	const channel = fakeChannel([outside, inside]);
	const delivered: string[] = [];
	const outcome = await recoverConversation(channel, {
		nowMs: now,
		deliver: async (m) => {
			delivered.push(m.id);
			return "acked";
		},
	});
	expect(delivered).toEqual([inside.id]);
	expect(outcome.truncated).toBe(false);
});

test("cursor file survives an interrupted persist without truncation", async () => {
	const path = join(home, "atomic", "recovery-cursor.json");
	await saveRecoveryCursors(path, cursorState({ c: "777" }));
	expect(await readFile(path, "utf8")).toContain("777");
	expect(await loadRecoveryCursors(path)).toEqual(cursorState({ c: "777" }));
});

test("first cursor save fsyncs its new ancestor directories", async () => {
	const root = join(await realpath(home), "durable-existing");
	await mkdir(root);
	const directory = join(root, "adapters", "discord");
	const path = join(directory, "recovery-cursor.json");
	const synced: string[] = [];
	const recordingOpen = (async (candidate: string, flags: string, mode?: number) => {
		if (flags === "r") synced.push(candidate);
		return open(candidate, flags as "r", mode);
	}) as typeof open;
	await saveRecoveryCursors(path, cursorState({ c: "888" }), recordingOpen);
	expect(synced.slice(-3)).toEqual([root, join(root, "adapters"), directory]);
	expect(await loadRecoveryCursors(path)).toEqual(cursorState({ c: "888" }));
});

const gateways: ReconnectingGateway[] = [];

afterEach(() => {
	// Unref'ed retries still run while other suites are active, logging and recreating cursor files.
	for (const gateway of gateways.splice(0)) gateway.dispose();
});

/** Fake gateway client + custom Discord channel fetch behind a real ReconnectingGateway. */
function gatewayWithDiscord(
	discord: { channels: { fetch: (id: string) => Promise<unknown> } },
	client: {
		request: (verb: string, params?: unknown) => Promise<unknown>;
		readonly negotiatedCapabilities?: readonly string[];
	},
	cursorPath: string,
	channels: Record<string, Record<string, never>> = { "channel-1": {} },
	getBotUser: () => unknown = () => bot,
	prepareImages?: typeof prepareDiscordImages,
	joinedThreadHistoryMaxBytes?: number,
	statusIdentity: string | null = "test-db",
	preflight?: (params: unknown) => Promise<unknown> | unknown,
): ReconnectingGateway {
	const request = async (verb: string, params?: unknown) => {
		if (statusIdentity !== null && verb === "gateway.status") return { database: { identity: statusIdentity } };
		// Engagement preflight is a read-only prerequisite probe, not a send.
		if (verb === "chat.preflight") return preflight ? await preflight(params) : { engaged: true };
		return client.request(verb, params);
	};
	const gateway = new ReconnectingGateway(
		"socket",
		discord as never,
		{ tokenFile: "token", token: "redacted", configPath: "config", channels } as never,
		undefined,
		undefined,
		cursorPath,
		getBotUser,
		{ ...client, request, onChatMessage: () => () => {} } as never,
		async () => {},
		undefined,
		undefined,
		prepareImages,
		joinedThreadHistoryMaxBytes,
	);
	gateways.push(gateway);
	return gateway;
}

/** Fake gateway client + one fake Discord channel behind a real ReconnectingGateway. */
function wiredGateway(
	channel: RecoverableChannel,
	client: {
		request: (verb: string, params?: unknown) => Promise<unknown>;
		readonly negotiatedCapabilities?: readonly string[];
	},
	cursorPath: string,
	channels: Record<string, Record<string, never>> = { "channel-1": {} },
	getBotUser: () => unknown = () => bot,
	prepareImages?: typeof prepareDiscordImages,
	joinedThreadHistoryMaxBytesOrStatus?: number | null,
): ReconnectingGateway {
	return gatewayWithDiscord(
		{ channels: { fetch: async () => channel } },
		client,
		cursorPath,
		channels,
		getBotUser,
		prepareImages,
		typeof joinedThreadHistoryMaxBytesOrStatus === "number" ? joinedThreadHistoryMaxBytesOrStatus : undefined,
		joinedThreadHistoryMaxBytesOrStatus === null ? null : "test-db",
	);
}

/**
 * Simulates the link coming back with `client`. A failed chat.send already armed
 * scheduleReconnect()'s real timer; route its connect() back to this client so
 * the timer cannot dial the fake socket path and drop the adopted link.
 */
function reconnectClient(
	gateway: ReconnectingGateway,
	client: { request: (verb: string, params?: unknown) => Promise<unknown> },
): void {
	gateway.connect = async () => {
		gateway.adoptClient(client as never);
	};
	gateway.adoptClient(client as never);
}

function joinRaceTrigger(id: string, content = `<@${bot.id}> check the thread`) {
	const trigger = message(id, { content });
	(trigger as unknown as { startThread: () => Promise<{ id: string }> }).startThread = async () => {
		throw Object.assign(new Error("Thread already created"), { code: 160004 });
	};
	return trigger;
}

function gatewayDiscoveredRootFixture(options: {
	readonly cursorPath: string;
	readonly channelId: string;
	readonly rootId: string;
	readonly childId: string;
	readonly now: number;
	readonly parentMessages: DiscordInboundMessage[];
	readonly delivered: string[];
	readonly pendingRoots?: () => ReadonlyArray<{ readonly messageId: string; readonly channelId: string }>;
	readonly rootError?: () => Error | undefined;
	readonly channelError?: () => Error | undefined;
	readonly onRootAttempt?: () => void;
}) {
	const { channelId, rootId, childId, now, parentMessages, delivered } = options;
	const parent = fakeChannel(parentMessages);
	const thread = Object.assign(fakeChannel([]), { id: rootId, parentId: channelId });
	const client = {
		negotiatedCapabilities: ["chat.thread-root-reconcile"],
		request: async (verb: string, params?: unknown) => {
			if (verb === "gateway.adapterRecovery") {
				return (params as { readonly complete?: boolean }).complete === true
					? { recorded: true }
					: { recorded: true, pendingThreadRoots: options.pendingRoots?.() ?? [] };
			}
			if (verb !== "chat.send") return {};
			const id = (params as ChatSendParamsLite).messageId as string;
			if (id === rootId) {
				const failure = options.rootError?.();
				if (failure) {
					options.onRootAttempt?.();
					throw failure;
				}
			}
			delivered.push(id);
			return { engaged: true, turnId: "turn-1" };
		},
	};
	const gateway = gatewayWithDiscord(
		{
			channels: {
				fetch: async (id: string) => {
					if (id === channelId) {
						const failure = options.channelError?.();
						if (failure) throw failure;
						return parent;
					}
					return id === rootId ? thread : undefined;
				},
			},
		},
		client as never,
		options.cursorPath,
		{ "channel-1": {} },
		() => bot,
	);
	const handler = createDiscordMessageCreateHandler(gateway, {
		getBotUser: () => bot,
		channels: { "channel-1": {} },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	const root = Object.assign(
		message(rootId, {
			content: `<@${bot.id}> root`,
			author: { id: "human-1" },
			channel: { id: channelId, name: "hidden" } as never,
			mentions: { has: (user: unknown) => user === bot },
		}),
		{ createdTimestamp: now - 60_001 },
	);
	const child = Object.assign(
		message(childId, {
			content: `ping <@${bot.id}> child`,
			author: { id: "human-1" },
			channel: { id: rootId, type: 11, parentId: channelId } as never,
			mentions: { has: (user: unknown) => user === bot },
		}),
		{ createdTimestamp: now - 30_000 },
	);
	return { gateway, handler, root, child };
}

function nonEngagingReply(
	id: string,
	content: string,
	triggerId: string,
	overrides: Partial<DiscordInboundMessage> = {},
): DiscordInboundMessage {
	return message(id, {
		content,
		author: { id: "helper-bot", bot: true },
		channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
		mentions: { has: () => false },
		...overrides,
	});
}

/**
 * Lets a fire-and-forget persist chain finish. A resolved recovery pass has
 * already flushed its own writes, so this only covers the live-send path, whose
 * persists are not tied to a pass a caller can await.
 */
function settle(ms = 10): Promise<void> {
	return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Cancels adapter timers (image retry, reconnect) before the state directory is removed. */
function trackTimers(): () => void {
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

const channelOrigin = { platform: "discord", kind: "channel", conversationId: "channel-1" } as const;

test("live sends never advance the recovery watermark past an unrecovered gap", async () => {
	const cursorPath = join(home, "live-vs-recovery", "recovery-cursor.json");
	const base = Date.now() - 60 * 60 * 1000;
	const missedFirst = message(snowflakeFromTimestamp(base));
	const missedSecond = message(snowflakeFromTimestamp(base + 1_000));
	const liveId = snowflakeFromTimestamp(Date.now());
	const sent: string[] = [];
	let gatewayHealthy = false;
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb === "gateway.status") {
				if (!gatewayHealthy) throw new Error("gateway down");
				return {};
			}
			const id = (params as { messageId: string }).messageId;
			if (id === missedSecond.id && !gatewayHealthy) throw new Error("gateway down");
			sent.push(id);
			return { engaged: false };
		},
	};
	const live = wiredGateway(fakeChannel([missedFirst, missedSecond]), client, cursorPath);
	// Long-running process: the cursor store is already loaded when live traffic arrives.
	await settle();
	expect(live.cursorFault).toBeUndefined();
	// A live message arrives while the backfill is still incomplete: it must not be mistaken
	// for recovery progress (issue #33 recurrence).
	await live.requestInbound(liveId, channelOrigin, "live traffic", { mentioned: true } as never);
	await live.recoverMissedMessages();
	await settle();
	expect(sent).toContain(liveId);
	expect((await loadRecoveryCursors(cursorPath)).recoveredThrough["channel-1"]).toBe(missedFirst.id);
	// Restart with a healthy gateway: the gap behind the live message is still recovered.
	gatewayHealthy = true;
	const restarted = wiredGateway(fakeChannel([missedFirst, missedSecond]), client, cursorPath);
	await restarted.recoverMissedMessages();
	await settle();
	expect(sent).toContain(missedSecond.id);
	expect((await loadRecoveryCursors(cursorPath)).recoveredThrough["channel-1"]).toBe(missedSecond.id);
});

test("unrecoverable watermarks are quarantined, bounded, and never deleted", async () => {
	const retained = retainRecoveryCursors(cursorState({ "channel-1": "10", "thread-7": "20", "dm-3": "30" }), [
		"channel-1",
	]);
	expect(retained.recoveredThrough).toEqual({ "channel-1": "10" });
	expect(watermarks(retained.quarantined)).toEqual({ "thread-7": "20", "dm-3": "30" });
	const cursorPath = join(home, "prune", "recovery-cursor.json");
	const inbound = message(snowflakeFromTimestamp(Date.now() - 60_000));
	// Boundary: a thread key already on disk moves to quarantine, not into recoveredThrough.
	await saveRecoveryCursors(cursorPath, cursorState({ "thread-7": "1", "channel-1": "2" }));
	const gateway = wiredGateway(fakeChannel([inbound]), { request: async () => ({}) }, cursorPath);
	await gateway.requestInbound(
		snowflakeFromTimestamp(Date.now()),
		{ platform: "discord", kind: "thread", conversationId: "thread-9", parentId: "channel-1" },
		"in a thread",
		{ mentioned: true } as never,
	);
	await gateway.recoverMissedMessages();
	await settle();
	const state = await loadRecoveryCursors(cursorPath);
	expect(state.recoveredThrough).toEqual({ "channel-1": inbound.id });
	// A live thread send never creates a key at all; the pre-existing thread key survives.
	expect(watermarks(state.quarantined)).toEqual({ "thread-7": "1" });
});

test("quarantine pruning uses insertion sequence, not JS key order", async () => {
	// Numeric-looking conversation ids: JS object key order sorts these numerically, so a
	// cap that trusted key order would prune "2" (newest) and keep "10" (oldest).
	let state = cursorState({});
	for (const id of ["10", "9", "2"]) {
		state = retainRecoveryCursors({ ...state, recoveredThrough: { ...state.recoveredThrough, [id]: "1000" } }, [id]);
		state = retainRecoveryCursors(state, []);
	}
	expect(Object.keys(watermarks(state.quarantined)).sort()).toEqual(["10", "2", "9"]);
	const capped = retainRecoveryCursors(state, [], 2);
	// Oldest insertion ("10") is the one pruned; the two newest survive.
	expect(Object.keys(capped.quarantined).sort()).toEqual(["2", "9"]);
	const path = join(home, "quarantine-order", "recovery-cursor.json");
	await saveRecoveryCursors(path, capped);
	const reloaded = await loadRecoveryCursors(path);
	expect(Object.keys(reloaded.quarantined).sort()).toEqual(["2", "9"]);
	// A restart must not restart the sequence, or new entries would tie with old ones.
	expect(reloaded.sequence).toBeGreaterThanOrEqual(3);
});

test("skip-heavy gap keeps durable progress across the page bound", async () => {
	const cursorPath = join(home, "skip-heavy", "recovery-cursor.json");
	const base = Date.now() - 12 * 60 * 60 * 1000;
	// Empty content = skipped without a send: the durable watermark must still advance, or a
	// gap longer than the page bound stays truncated forever.
	const all = Array.from({ length: RECOVERY_PAGE_LIMIT * RECOVERY_MAX_PAGES + 20 }, (_, index) =>
		message(snowflakeFromTimestamp(base + index * 10), { content: "   " }),
	);
	const bound = all[RECOVERY_PAGE_LIMIT * RECOVERY_MAX_PAGES - 1];
	const gateway = wiredGateway(fakeChannel(all), { request: async () => ({}) }, cursorPath);
	await gateway.recoverMissedMessages();
	await settle();
	expect((await loadRecoveryCursors(cursorPath)).recoveredThrough["channel-1"]).toBe(bound.id);
	await gateway.recoverMissedMessages();
	await settle();
	expect((await loadRecoveryCursors(cursorPath)).recoveredThrough["channel-1"]).toBe(all[all.length - 1].id);
}, 12_000);

test("a terminal message is discarded after the attempt threshold and dead-lettered", async () => {
	const cursorPath = join(home, "poison", "recovery-cursor.json");
	const base = Date.now() - 60 * 60 * 1000;
	const good = message(snowflakeFromTimestamp(base));
	const poison = message(snowflakeFromTimestamp(base + 1_000));
	const later = message(snowflakeFromTimestamp(base + 2_000));
	const sends: string[] = [];
	const client = {
		request: async (_verb: string, params?: unknown) => {
			const id = (params as { messageId: string }).messageId;
			sends.push(id);
			if (id === poison.id) throw Object.assign(new Error("content exceeds limit"), { code: "payload_too_large" });
			return {};
		},
	};
	const gateway = wiredGateway(fakeChannel([good, poison, later]), client, cursorPath);
	await gateway.recoverMissedMessages();
	await settle();
	expect(sends.filter((id) => id === poison.id)).toHaveLength(RECOVERY_MAX_ATTEMPTS);
	// Head-of-line block broken: the message after the discarded one still gets delivered.
	expect(sends).toContain(later.id);
	const state = await loadRecoveryCursors(cursorPath);
	expect(state.recoveredThrough["channel-1"]).toBe(later.id);
	expect(state.deadLetters).toHaveLength(1);
	expect(state.deadLetters[0]).toMatchObject({
		messageId: poison.id,
		conversationId: "channel-1",
		classification: "terminal-message",
		attempts: RECOVERY_MAX_ATTEMPTS,
	});
	expect(state.deadLetters[0].summary).toContain("payload_too_large");
	expect(Date.parse(state.deadLetters[0].at)).toBeGreaterThan(0);
	expect(gateway.deadLetters).toHaveLength(1);
});

test("repeated-page bail logs the cursor as unchanged instead of claiming progress", async () => {
	const cursorPath = join(home, "repeated-page", "recovery-cursor.json");
	const base = Date.now() - 60 * 60 * 1000;
	const page = Array.from({ length: RECOVERY_PAGE_LIMIT }, (_, index) =>
		message(snowflakeFromTimestamp(base + index * 10)),
	);
	const stuck = page[page.length - 1].id;
	await saveRecoveryCursors(cursorPath, cursorState({ "channel-1": stuck }));
	// A channel that ignores `after` returns the same full page forever.
	const channel: RecoverableChannel = { messages: { fetch: async () => page } };
	const errors: string[] = [];
	const original = console.error;
	console.error = (...args: unknown[]) => {
		errors.push(args.map(String).join(" "));
	};
	try {
		await wiredGateway(channel, { request: async () => ({}) }, cursorPath).recoverMissedMessages();
	} finally {
		console.error = original;
	}
	expect(errors.some((line) => line.includes(`cursor unchanged at ${stuck}`))).toBe(true);
	expect(errors.some((line) => line.includes("cursor advanced to"))).toBe(false);
});

test("an unreadable cursor store fails recovery closed and stays observable", async () => {
	// A directory where the cursor file belongs: readFile fails with EISDIR, not ENOENT.
	const cursorPath = join(home, "unreadable", "recovery-cursor.json");
	await mkdir(cursorPath, { recursive: true });
	const channel = fakeChannel([message(snowflakeFromTimestamp(Date.now() - 60_000))]);
	const gateway = wiredGateway(channel, { request: async () => ({}) }, cursorPath);
	await gateway.recoverMissedMessages();
	expect(channel.fetches).toHaveLength(0);
	expect(gateway.cursorFault).toContain("EISDIR");
});

/** Fails every chat.send with `error`, recording the ids it was asked to send. */
function failingClient(error: unknown, sends: string[]) {
	return {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			sends.push((params as { messageId: string }).messageId);
			throw error;
		},
	};
}

test("failure classification never guesses in favour of discarding", () => {
	expect(classifyRecoveryFailure(Object.assign(new Error("nope"), { code: "payload_too_large" }))).toBe(
		"terminal-message",
	);
	expect(classifyRecoveryFailure(new Error("chat.send: message too long for this platform"))).toBe("terminal-message");
	for (const code of ["EPIPE", "ECONNRESET"]) {
		expect(classifyRecoveryFailure(Object.assign(new Error("peer disconnected"), { code }))).toBe("retryable");
	}
	expect(classifyRecoveryFailure(Object.assign(new Error("unexpected I/O failure"), { code: "EIO" }))).toBe(
		"write-path-unknown",
	);
	expect(classifyRecoveryFailure(new Error("request timed out after 5000ms"))).toBe("retryable");
	expect(classifyRecoveryFailure(new Error("SQLITE_BUSY: database is locked"))).toBe("retryable");
	expect(classifyRecoveryFailure(Object.assign(new Error("boom"), { code: "verb_failed" }))).toBe("write-path-unknown");
	expect(classifyRecoveryFailure(new Error("gateway said no"))).toBe("write-path-unknown");
});

test("a transient failure outlasting the in-pass budget neither advances nor discards", async () => {
	const cursorPath = join(home, "transient", "recovery-cursor.json");
	const inbound = message(snowflakeFromTimestamp(Date.now() - 60 * 60 * 1000));
	const sends: string[] = [];
	const client = failingClient(Object.assign(new Error("connection reset"), { code: "ECONNRESET" }), sends);
	const gateway = wiredGateway(fakeChannel([inbound]), client, cursorPath);
	await gateway.recoverMissedMessages();
	await settle();
	expect(sends).toHaveLength(RECOVERY_MAX_ATTEMPTS);
	const state = await loadRecoveryCursors(cursorPath);
	// The cursor may record the bootstrap floor it scanned from, but never the failed message.
	expect(BigInt(state.recoveredThrough["channel-1"] ?? "0") < BigInt(inbound.id)).toBe(true);
	expect(state.deadLetters).toEqual([]);
	expect(gateway.recoveryRetryPending).toBe(true);
});

test("an unclassifiable failure never advances the cursor and is never dead-lettered", async () => {
	const cursorPath = join(home, "unknown-class", "recovery-cursor.json");
	const inbound = message(snowflakeFromTimestamp(Date.now() - 60 * 60 * 1000));
	const sends: string[] = [];
	const client = failingClient(Object.assign(new Error("write path did something"), { code: "verb_failed" }), sends);
	const gateway = wiredGateway(fakeChannel([inbound]), client, cursorPath);
	await gateway.recoverMissedMessages();
	await settle();
	expect(sends).toHaveLength(RECOVERY_MAX_ATTEMPTS);
	const state = await loadRecoveryCursors(cursorPath);
	expect(BigInt(state.recoveredThrough["channel-1"] ?? "0") < BigInt(inbound.id)).toBe(true);
	expect(state.deadLetters).toEqual([]);
});

test("cancelling recovery prevents a pending retry from fetching after teardown", async () => {
	const channel = fakeChannel([message(snowflakeFromTimestamp(Date.now() - 60_000))]);
	let botUser: unknown;
	const cursorPath = join(home, "cancel-retry", "recovery-cursor.json");
	const gateway = wiredGateway(channel, { request: async () => ({}) }, cursorPath, { "channel-1": {} }, () => botUser);
	await gateway.recoverMissedMessages();
	expect(gateway.recoveryRetryPending).toBe(true);
	gateway.cancelRecoveryRetry();
	botUser = bot;
	await settle(RECOVERY_RETRY_BASE_MS + 200);
	expect(gateway.recoveryRetryPending).toBe(false);
	expect(channel.fetches).toHaveLength(0);
});

test("a scheduled retry that cannot proceed reschedules itself", async () => {
	const cursorPath = join(home, "reschedule", "recovery-cursor.json");
	const channel = fakeChannel([message(snowflakeFromTimestamp(Date.now() - 60_000))]);
	let botUser: unknown;
	const gateway = wiredGateway(channel, { request: async () => ({}) }, cursorPath, { "channel-1": {} }, () => botUser);
	await gateway.recoverMissedMessages();
	expect(channel.fetches).toHaveLength(0);
	expect(gateway.recoveryRetryPending).toBe(true);
	// Discord becomes ready: the armed retry resumes the pass instead of evaporating.
	botUser = bot;
	await new Promise((resolve) => setTimeout(resolve, RECOVERY_RETRY_BASE_MS + 200));
	expect(channel.fetches.length).toBeGreaterThan(0);
}, 12_000);

test("a channel dropped from config and re-added resumes from its quarantined watermark", async () => {
	const cursorPath = join(home, "readd", "recovery-cursor.json");
	const base = Date.now() - 60 * 60 * 1000;
	const first = message(snowflakeFromTimestamp(base));
	const second = message(snowflakeFromTimestamp(base + 1_000));
	const client = { request: async () => ({}) };
	await wiredGateway(fakeChannel([first]), client, cursorPath).recoverMissedMessages();
	await settle();
	// Config edit: channel-1 is gone, so its watermark is quarantined on the next save.
	await wiredGateway(fakeChannel([first]), client, cursorPath, { "channel-2": {} }).recoverMissedMessages();
	await settle();
	expect((await loadRecoveryCursors(cursorPath)).quarantined["channel-1"].watermark).toBe(first.id);
	// Re-added: recovery resumes after the retained watermark, not from the 24h bootstrap.
	const channel = fakeChannel([first, second]);
	await wiredGateway(channel, client, cursorPath).recoverMissedMessages();
	await settle();
	expect(channel.fetches[0].after).toBe(first.id);
	expect((await loadRecoveryCursors(cursorPath)).recoveredThrough["channel-1"]).toBe(second.id);
});

test("mass discards keep an audit digest after the dead-letter cap evicts records", async () => {
	const cursorPath = join(home, "dead-letter-cap", "recovery-cursor.json");
	const base = Date.now() - 6 * 60 * 60 * 1000;
	// Alternating oversized/deliverable pairs: every oversized message is provably
	// message-specific (the next one lands), so each discard commits.
	const pairs = RECOVERY_DEAD_LETTER_CAP + 3;
	const all = Array.from({ length: pairs * 2 }, (_, index) =>
		message(snowflakeFromTimestamp(base + index * 10), {
			content: index % 2 === 0 ? `oversized ${index}` : `hello <@${bot.id}>`,
		}),
	);
	const oversized = all.filter((_, index) => index % 2 === 0);
	const client = {
		request: async (_verb: string, params?: unknown) => {
			const id = (params as { messageId: string }).messageId;
			if (oversized.some((item) => item.id === id)) {
				throw Object.assign(new Error("message too long for this platform"), { code: "payload_too_large" });
			}
			return {};
		},
	};
	const gateway = wiredGateway(fakeChannel(all), client, cursorPath);
	await gateway.recoverMissedMessages();
	expect(gateway.deadLetters).toHaveLength(RECOVERY_DEAD_LETTER_CAP);
	// The aggregate survives eviction: the mass event stays auditable.
	expect(gateway.deadLetterDigest["channel-1"]).toMatchObject({
		conversationId: "channel-1",
		classification: "terminal-message",
		count: pairs,
		firstMessageId: oversized[0].id,
		lastMessageId: oversized[oversized.length - 1].id,
	});
	// One serialized persist per discard: give the chain room to drain before reading.
	await settle(1_000);
	const state = await loadRecoveryCursors(cursorPath);
	expect(state.deadLetters).toHaveLength(RECOVERY_DEAD_LETTER_CAP);
	expect(state.deadLetters[0].messageId).toBe(oversized[3].id);
	expect(state.deadLetters[RECOVERY_DEAD_LETTER_CAP - 1].messageId).toBe(oversized[oversized.length - 1].id);
	expect(state.deadLetterDigest["channel-1"].count).toBe(pairs);
}, 12_000);

test("a contract-level invalid_params failure is never treated as message-specific", async () => {
	const cursorPath = join(home, "contract-regression", "recovery-cursor.json");
	const base = Date.now() - 60 * 60 * 1000;
	const all = Array.from({ length: 5 }, (_, index) => message(snowflakeFromTimestamp(base + index * 10)));
	const sends: string[] = [];
	// Exactly what the gateway raises for a contract regression: every message fails.
	const client = failingClient(
		Object.assign(new Error("non-loopback chat.send requires engagement"), { code: "invalid_params" }),
		sends,
	);
	const gateway = wiredGateway(fakeChannel(all), client, cursorPath);
	await gateway.recoverMissedMessages();
	await settle();
	expect(classifyRecoveryFailure(Object.assign(new Error("requires a valid origin"), { code: "invalid_params" }))).toBe(
		"write-path-unknown",
	);
	expect(gateway.deadLetters).toEqual([]);
	const state = await loadRecoveryCursors(cursorPath);
	expect(BigInt(state.recoveredThrough["channel-1"] ?? "0") < BigInt(all[0].id)).toBe(true);
	expect(gateway.recoveryRetryPending).toBe(true);
});

test("a uniform terminal-looking failure across messages discards nothing", async () => {
	const cursorPath = join(home, "uniform-terminal", "recovery-cursor.json");
	const base = Date.now() - 60 * 60 * 1000;
	const all = Array.from({ length: 6 }, (_, index) => message(snowflakeFromTimestamp(base + index * 10)));
	const sends: string[] = [];
	// payload_too_large IS per-payload evidence, but here it hits every message: that is a
	// write-path problem, so the uniform-failure guard must refuse to discard anything.
	const client = failingClient(Object.assign(new Error("message too long"), { code: "payload_too_large" }), sends);
	const gateway = wiredGateway(fakeChannel(all), client, cursorPath);
	await gateway.recoverMissedMessages();
	await settle();
	expect(gateway.deadLetters).toEqual([]);
	expect(gateway.deadLetterDigest).toEqual({});
	// Bailed out at the uniform-failure limit instead of grinding through the whole page.
	expect(new Set(sends).size).toBe(RECOVERY_UNIFORM_FAILURE_LIMIT);
	const state = await loadRecoveryCursors(cursorPath);
	expect(BigInt(state.recoveredThrough["channel-1"] ?? "0") < BigInt(all[0].id)).toBe(true);
	expect(gateway.recoveryRetryPending).toBe(true);
});

test("a fresh acked for a later message in the same pass commits the held discard", async () => {
	const cursorPath = join(home, "oversized-one", "recovery-cursor.json");
	const base = Date.now() - 60 * 60 * 1000;
	// The oversized message is FIRST: head-of-line, with no earlier success to lean on.
	const oversized = message(snowflakeFromTimestamp(base), { content: "oversized payload" });
	const good = message(snowflakeFromTimestamp(base + 1_000));
	const client = {
		request: async (_verb: string, params?: unknown) => {
			if ((params as { messageId: string }).messageId === oversized.id) {
				throw Object.assign(new Error("content too long"), { code: "payload_too_large" });
			}
			return {};
		},
	};
	const gateway = wiredGateway(fakeChannel([oversized, good]), client, cursorPath);
	await gateway.recoverMissedMessages();
	await settle();
	expect(gateway.deadLetters).toHaveLength(1);
	expect(gateway.deadLetters[0]).toMatchObject({ messageId: oversized.id, classification: "terminal-message" });
	const state = await loadRecoveryCursors(cursorPath);
	expect(state.recoveredThrough["channel-1"]).toBe(good.id);
	// The ledger entry is released once the message is resolved.
	expect(state.attempts[oversized.id]).toBeUndefined();
});

test("a throwing history fetch leaves other channels recovered and arms a retry", async () => {
	const cursorPath = join(home, "history-throw", "recovery-cursor.json");
	const inbound = message(snowflakeFromTimestamp(Date.now() - 60_000));
	const healthy = fakeChannel([inbound]);
	const broken: RecoverableChannel = {
		messages: {
			fetch: async () => {
				throw new Error("discord history 500");
			},
		},
	};
	const gateway = new ReconnectingGateway(
		"socket",
		{ channels: { fetch: async (id: string) => (id === "channel-broken" ? broken : healthy) } },
		{
			tokenFile: "token",
			token: "redacted",
			configPath: "config",
			channels: { "channel-broken": {}, "channel-1": {} },
		} as never,
		undefined,
		undefined,
		cursorPath,
		() => bot,
		{
			request: async (verb: string) => (verb === "gateway.status" ? { database: { identity: "test-db" } } : {}),
			onChatMessage: () => () => {},
		} as never,
		async () => {},
	);
	await gateway.recoverMissedMessages();
	await settle();
	// The broken channel did not abort the pass: the channel behind it still backfilled.
	expect((await loadRecoveryCursors(cursorPath)).recoveredThrough["channel-1"]).toBe(inbound.id);
	expect(gateway.recoveryRetryPending).toBe(true);
});

test("a throwing history fetch is contained in the outcome instead of thrown", async () => {
	const channel: RecoverableChannel = {
		messages: {
			fetch: async () => {
				throw new Error("discord history 500");
			},
		},
	};
	const outcome = await recoverConversation(channel, { cursor: "10", nowMs: 0, deliver: async () => "acked" });
	expect(outcome.failed).toBe(true);
	expect(outcome.fetchError).toBe("discord history 500");
	expect(outcome.fetchErrorPermanent).toBe(false);
	expect(outcome.advancedTo).toBe("10");
});

test("one channel's unexpected throw leaves later channels recovered and arms a retry", async () => {
	const cursorPath = join(home, "channel-throw", "recovery-cursor.json");
	const inbound = message(snowflakeFromTimestamp(Date.now() - 60_000));
	// A thread message with no parentId makes origin normalization throw inside deliver: an
	// unexpected error from the middle of one channel's replay, not a guarded fetch.
	const poisonOrigin = message(snowflakeFromTimestamp(Date.now() - 120_000), {
		channel: { id: "channel-broken", isThread: () => true, parentId: null },
	} as Partial<DiscordInboundMessage>);
	const gateway = new ReconnectingGateway(
		"socket",
		{
			channels: {
				fetch: async (id: string) => (id === "channel-broken" ? fakeChannel([poisonOrigin]) : fakeChannel([inbound])),
			},
		},
		{
			tokenFile: "token",
			token: "redacted",
			configPath: "config",
			channels: { "channel-broken": {}, "channel-1": {} },
		} as never,
		undefined,
		undefined,
		cursorPath,
		() => bot,
		{
			request: async (verb: string) => (verb === "gateway.status" ? { database: { identity: "test-db" } } : {}),
			onChatMessage: () => () => {},
		} as never,
		async () => {},
	);
	await gateway.recoverMissedMessages();
	await settle();
	expect((await loadRecoveryCursors(cursorPath)).recoveredThrough["channel-1"]).toBe(inbound.id);
	expect(gateway.recoveryRetryPending).toBe(true);
});

test("cross-pass accounting discards a message that alternates terminal and transient failures", async () => {
	const cursorPath = join(home, "alternating", "recovery-cursor.json");
	const base = Date.now() - 60 * 60 * 1000;
	const flaky = message(snowflakeFromTimestamp(base), { content: "oversized payload" });
	const good = message(snowflakeFromTimestamp(base + 1_000));
	let call = 0;
	const client = {
		request: async (_verb: string, params?: unknown) => {
			if ((params as { messageId: string }).messageId !== flaky.id) return {};
			call++;
			// Alternates: no single pass ever collects RECOVERY_MAX_ATTEMPTS terminal failures.
			throw call % 2 === 1
				? Object.assign(new Error("content too long"), { code: "payload_too_large" })
				: Object.assign(new Error("connection reset"), { code: "ECONNRESET" });
		},
	};
	const gateway = wiredGateway(fakeChannel([flaky, good]), client, cursorPath);
	await gateway.recoverMissedMessages();
	expect(gateway.deadLetters).toEqual([]);
	expect(gateway.deadLetters).toHaveLength(0);
	// Later passes keep accumulating the terminal half of the alternation. No sleep
	// between the pass and the read: an awaited pass has already flushed its cursor,
	// and a 10ms guess raced the write on a loaded runner.
	await gateway.recoverMissedMessages();
	await gateway.recoverMissedMessages();
	expect(gateway.deadLetters).toHaveLength(1);
	expect(gateway.deadLetters[0].messageId).toBe(flaky.id);
	expect(gateway.deadLetters[0].attempts).toBeGreaterThanOrEqual(RECOVERY_MAX_ATTEMPTS);
	expect((await loadRecoveryCursors(cursorPath)).recoveredThrough["channel-1"]).toBe(good.id);
});

test("deterministic native image failures use bounded terminal recovery without a text-only send", async () => {
	const cursorPath = join(home, "image-terminal", "recovery-cursor.json");
	const base = Date.now() - 60 * 60 * 1000;
	const rejected = message(snowflakeFromTimestamp(base), {
		content: "",
		attachments: [
			{ name: "replacement.png", contentType: "image/png", url: "https://cdn.discordapp.com/image?sig=secret" },
		],
	});
	const requests: Array<{ verb: string; params?: unknown }> = [];
	const errors: string[] = [];
	let prepareCalls = 0;
	const originalError = console.error;
	console.error = (line: unknown) => void errors.push(String(line));
	try {
		const rejectImages: typeof prepareDiscordImages = async () => {
			prepareCalls++;
			throw new DiscordImagePreparationError("terminal");
		};
		const gateway = wiredGateway(
			fakeChannel([rejected]),
			{
				request: async (verb, params) => {
					requests.push({ verb, params });
					return { engaged: false };
				},
			},
			cursorPath,
			undefined,
			() => bot,
			rejectImages,
		);
		await gateway.recoverMissedMessages();
		await gateway.cursorsFlushed;
		const state = await loadRecoveryCursors(cursorPath);
		expect(requests.filter((entry) => entry.verb !== "gateway.status")).toEqual([]);
		expect(prepareCalls).toBe(1);
		expect(state.deadLetters).toHaveLength(1);
		expect(state.deadLetters[0]).toMatchObject({
			messageId: rejected.id,
			classification: "terminal-message",
			summary: "image input rejected",
		});
		expect(state.recoveredThrough["channel-1"]).toBe(rejected.id);
		expect(errors.some((line) => line.includes("dead-lettered without chat.send"))).toBe(true);
		expect(errors.some((line) => line.includes("sig=secret"))).toBe(false);
	} finally {
		console.error = originalError;
	}
});

test("transient image download failures keep recovery retryable without dispatching text", async () => {
	const cursorPath = join(home, "image-retryable", "recovery-cursor.json");
	const priorWatermark = snowflakeFromTimestamp(Date.now() - 2 * 24 * 60 * 60 * 1000);
	await saveRecoveryCursors(cursorPath, cursorState({ "channel-1": priorWatermark }));
	const inbound = message(snowflakeFromTimestamp(Date.now() - 60_000), {
		content: "",
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo?sig=secret" }],
	});
	const requests: string[] = [];
	let prepareCalls = 0;
	const failDownload: typeof prepareDiscordImages = async () => {
		prepareCalls++;
		throw new DiscordImagePreparationError("retryable");
	};
	const gateway = wiredGateway(
		fakeChannel([inbound]),
		{
			request: async (_verb, params) => {
				requests.push((params as { messageId: string }).messageId);
				return {};
			},
		},
		cursorPath,
		undefined,
		() => bot,
		failDownload,
	);
	await gateway.recoverMissedMessages();
	const state = await loadRecoveryCursors(cursorPath);
	expect(requests).toEqual([]);
	expect(prepareCalls).toBe(RECOVERY_MAX_ATTEMPTS);
	expect(state.deadLetters).toEqual([]);
	expect(state.recoveredThrough["channel-1"]).toBe(priorWatermark);
	expect(gateway.recoveryRetryPending).toBe(true);
});

test("recovery advances past a live-delivered image without preparing it again", async () => {
	const cursorPath = join(home, "image-live-duplicate", "recovery-cursor.json");
	const budget = new ImagePreparationBudget();
	let downloads = 0;
	let prepares = 0;
	const basePreparer = createDiscordImagePreparer(budget);
	const ports = {
		download: async () => {
			downloads++;
			return Uint8Array.of(1);
		},
		prepare: async () => ({ images: [{ data: "AQ==", mimeType: "image/jpeg" as const }] }),
	};
	const prepareImages = (inbound: Parameters<typeof basePreparer>[0]) => {
		prepares++;
		return basePreparer(inbound, ports);
	};
	const inbound = message(snowflakeFromTimestamp(Date.now() - 60_000), {
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo" }],
	});
	const sends: string[] = [];
	const gateway = wiredGateway(
		fakeChannel([inbound]),
		{
			request: async (verb, params) => {
				if (verb === "chat.send") sends.push((params as { messageId: string }).messageId);
				return { engaged: false };
			},
		},
		cursorPath,
		undefined,
		() => bot,
		prepareImages,
	);
	// Live ingress prepares under the shared budget and records the id as acked.
	const live = await gateway.requestPrepared(
		inbound.id,
		async () => {
			const prepared = await prepareImages(inbound);
			return gateway.requestRecovered(
				inbound.id,
				channelOrigin,
				inbound.content,
				{ mentioned: true } as never,
				prepared.images,
			);
		},
		true,
	);
	expect(live.verdict).toBe("acked");
	expect(prepares).toBe(1);
	expect(downloads).toBe(1);
	// Recovery re-walks the same id from the bootstrap window: the duplicate check
	// runs before preparing, so no second download or budget slot is spent.
	await gateway.recoverMissedMessages();
	expect(prepares).toBe(1);
	expect(downloads).toBe(1);
	expect(sends).toEqual([inbound.id]);
	expect((await loadRecoveryCursors(cursorPath)).recoveredThrough["channel-1"]).toBe(inbound.id);
});

test("recovery skips preparing acked image ids so the shared budget still admits new images", async () => {
	const cursorPath = join(home, "image-budget-duplicates", "recovery-cursor.json");
	const budget = new ImagePreparationBudget();
	let downloads = 0;
	let prepares = 0;
	const basePreparer = createDiscordImagePreparer(budget);
	const ports = {
		download: async () => {
			downloads++;
			return Uint8Array.of(1);
		},
		prepare: async () => ({ images: [{ data: "AQ==", mimeType: "image/jpeg" as const }] }),
	};
	const prepareImages = (inbound: Parameters<typeof basePreparer>[0]) => {
		prepares++;
		return basePreparer(inbound, ports);
	};
	const base = Date.now() - 60 * 60 * 1000;
	const acked = Array.from({ length: 8 }, (_, index) =>
		message(snowflakeFromTimestamp(base + index * 1_000), {
			attachments: [{ name: "photo.png", contentType: "image/png", url: `https://cdn.discordapp.com/old-${index}` }],
		}),
	);
	const fresh = message(snowflakeFromTimestamp(base + 9_000), {
		attachments: [{ name: "new.png", contentType: "image/png", url: "https://cdn.discordapp.com/new" }],
	});
	const sends: string[] = [];
	const gateway = wiredGateway(
		fakeChannel([...acked, fresh]),
		{
			request: async (verb, params) => {
				if (verb === "chat.send") sends.push((params as { messageId: string }).messageId);
				return { engaged: false };
			},
		},
		cursorPath,
		undefined,
		() => bot,
		prepareImages,
	);
	// Eight ids already acknowledged before this recovery pass would fill every
	// per-minute budget slot if recovery prepared them again.
	for (const item of acked)
		await gateway.requestRecovered(item.id, channelOrigin, item.content, { mentioned: true } as never);
	sends.length = 0;
	await gateway.recoverMissedMessages();
	expect(prepares).toBe(1);
	expect(downloads).toBe(1);
	expect(sends).toEqual([fresh.id]);
	expect((await loadRecoveryCursors(cursorPath)).recoveredThrough["channel-1"]).toBe(fresh.id);
});

test("live and recovery share one in-flight image preparation for the same id", async () => {
	const cursorPath = join(home, "image-shared-preparation", "recovery-cursor.json");
	let release!: () => void;
	const held = new Promise<void>((resolve) => {
		release = resolve;
	});
	let started!: () => void;
	const downloading = new Promise<void>((resolve) => {
		started = resolve;
	});
	let prepares = 0;
	const prepareImages: typeof prepareDiscordImages = async () => {
		prepares++;
		started();
		await held;
		return { images: [{ data: "AQ==", mimeType: "image/jpeg" }] };
	};
	const inbound = message(snowflakeFromTimestamp(Date.now() - 60_000), {
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo" }],
	});
	const sends: string[] = [];
	const gateway = wiredGateway(
		fakeChannel([inbound]),
		{
			request: async (verb, params) => {
				if (verb === "chat.send") sends.push((params as { messageId: string }).messageId);
				return { engaged: false };
			},
		},
		cursorPath,
		undefined,
		() => bot,
		prepareImages,
	);
	try {
		const recovery = gateway.recoverMissedMessages();
		await downloading;
		const live = gateway.requestPrepared(
			inbound.id,
			async () => {
				const prepared = await prepareImages(inbound);
				return gateway.requestRecovered(
					inbound.id,
					channelOrigin,
					inbound.content,
					{ mentioned: true } as never,
					prepared.images,
				);
			},
			true,
		);
		expect(prepares).toBe(1);
		expect(sends).toEqual([]);
		release();
		expect((await live).verdict).toBe("duplicate");
		await recovery;
		expect(prepares).toBe(1);
		expect(sends).toEqual([inbound.id]);
		expect((await loadRecoveryCursors(cursorPath)).recoveredThrough["channel-1"]).toBe(inbound.id);
	} finally {
		release();
	}
});

test("recovery-first mention still creates one thread while a live duplicate skips preparation", async () => {
	const cursorPath = join(home, "mention-thread-race", "recovery-cursor.json");
	let release!: () => void;
	const held = new Promise<void>((resolve) => {
		release = resolve;
	});
	let started!: () => void;
	const downloading = new Promise<void>((resolve) => {
		started = resolve;
	});
	let prepares = 0;
	const prepareImages: typeof prepareDiscordImages = async () => {
		prepares++;
		started();
		await held;
		return { images: [{ data: "AQ==", mimeType: "image/jpeg" }] };
	};
	let threadCreations = 0;
	const inbound = message(snowflakeFromTimestamp(Date.now() - 60_000), {
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo" }],
	});
	(inbound as unknown as { startThread: (options: { name: string }) => Promise<{ id: string }> }).startThread =
		async () => {
			threadCreations++;
			return { id: "thread-mention-1" };
		};
	const sends: Array<{ messageId: string; origin: unknown }> = [];
	const gateway = wiredGateway(
		fakeChannel([inbound]),
		{
			request: async (verb, params) => {
				if (verb === "chat.send") {
					const payload = params as { messageId: string; origin: unknown };
					sends.push({ messageId: payload.messageId, origin: payload.origin });
				}
				return { engaged: false };
			},
		},
		cursorPath,
		undefined,
		() => bot,
		prepareImages,
	);
	const engagement = decideInbound(inbound, bot, undefined);
	if (!engagement) throw new Error("expected mention engagement");
	try {
		const recovery = gateway.recoverMissedMessages();
		await downloading;
		const live = gateway.requestPrepared(
			inbound.id,
			async () => {
				const prepared = await prepareImages(inbound);
				const origin = await gateway.prepareThreadOrigin(inbound, engagement, channelOrigin);
				return gateway.requestInboundResult(
					inbound.id,
					origin,
					inbound.content,
					engagement,
					undefined,
					undefined,
					"channel-1",
					prepared.images,
				);
			},
			true,
		);
		await Promise.resolve();
		expect(prepares).toBe(1);
		release();
		expect((await live).verdict).toBe("duplicate");
		await recovery;
		expect(prepares).toBe(1);
		expect(threadCreations).toBe(1);
		expect(sends).toEqual([
			{
				messageId: inbound.id,
				origin: {
					platform: "discord",
					kind: "thread",
					conversationId: "thread-mention-1",
					parentId: "channel-1",
					threadVisibility: "public",
				},
			},
		]);
		expect((await loadRecoveryCursors(cursorPath)).recoveredThrough["channel-1"]).toBe(inbound.id);
	} finally {
		release();
	}
});

type ChatHistoryEntryLite = {
	readonly messageId: string;
	readonly authorId?: string;
	readonly authorName?: string;
	readonly authorIsBot?: boolean;
	readonly body: string;
	readonly receivedAt: string;
};

type ChatSendParamsLite = {
	readonly messageId?: string;
	readonly origin?: unknown;
	readonly engagement?: { readonly contextOnly?: boolean; readonly mentioned?: boolean };
	readonly history?: readonly ChatHistoryEntryLite[];
	readonly images?: readonly unknown[];
};

function framedChatSend(params: unknown): string {
	return encodeFrame({ v: PROFILE_VERSION, type: "request", id: "0", verb: "chat.send", params });
}

/** Fake SDK client that enforces the real frame limit before acknowledging a send. */
function framedGateway(
	channel: RecoverableChannel,
	cursorPath: string,
): { readonly gateway: ReconnectingGateway; readonly attempts: ChatSendParamsLite[] } {
	const attempts: ChatSendParamsLite[] = [];
	const gateway = wiredGateway(
		channel,
		{
			request: async (verb, params) => {
				if (verb !== "chat.send") return {};
				attempts.push(params as ChatSendParamsLite);
				framedChatSend(params);
				return { engaged: true, turnId: "turn-1" };
			},
		},
		cursorPath,
	);
	return { gateway, attempts };
}

test("joined-thread history snapshot attaches existing replies to the trigger without acking them", async () => {
	const cursorPath = join(home, "joined-thread-snapshot", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const helperId = snowflakeFromTimestamp(now - 50_000);
	const followUpId = snowflakeFromTimestamp(now - 40_000);
	const mentionId = snowflakeFromTimestamp(now - 30_000);
	const trigger = joinRaceTrigger(triggerId);
	const helperReply = Object.assign(nonEngagingReply(helperId, "helper reply", triggerId), {
		createdTimestamp: now - 50_000,
	});
	const followUp = Object.assign(
		nonEngagingReply(followUpId, "human follow up", triggerId, {
			author: { id: "human-2", username: "bob" },
		}),
		{ createdTimestamp: now - 40_000 },
	);
	const mention = Object.assign(
		nonEngagingReply(mentionId, `<@${bot.id}> also fix`, triggerId, {
			author: { id: "human-1", username: "alice" },
			mentions: { has: (user: unknown) => user === bot },
		}),
		{ createdTimestamp: now - 30_000 },
	);
	const thread = Object.assign(fakeChannel([helperReply, followUp, mention]), {
		id: triggerId,
		parentId: "channel-1",
	});
	const requests: Array<{ verb: string; params?: unknown }> = [];
	const gateway = wiredGateway(
		thread,
		{
			request: async (verb, params) => {
				requests.push({ verb, params });
				return { engaged: true, turnId: "turn-1" };
			},
		},
		cursorPath,
	);
	const engagement = decideInbound(trigger, bot, undefined);
	if (!engagement) throw new Error("expected mention engagement");
	const origin = await gateway.prepareThreadOrigin(trigger, engagement, channelOrigin);
	expect(origin).toMatchObject({ kind: "thread", conversationId: triggerId, parentId: "channel-1" });
	const sent = await gateway.requestInboundResult(triggerId, origin, trigger.content, engagement);
	expect(sent.verdict).toBe("acked");
	// Existing replies are reference history for the trigger; none of them is
	// preflighted or acknowledged as a context-only send.
	expect(requests.map((request) => request.verb)).toEqual(["chat.send"]);
	const params = requests[0]?.params as ChatSendParamsLite;
	expect(params.messageId).toBe(triggerId);
	expect(params.engagement?.contextOnly).not.toBe(true);
	expect(params.history?.map((entry) => entry.messageId)).toEqual([helperId, followUpId, mentionId]);
	expect(params.history?.[0]).toMatchObject({
		messageId: helperId,
		authorId: "helper-bot",
		authorIsBot: true,
		body: "helper reply",
		receivedAt: new Date(now - 50_000).toISOString(),
	});
	expect(params.history?.[1]).toMatchObject({ messageId: followUpId, authorName: "bob", body: "human follow up" });
});

test("joined-thread history keeps image replies as text while normal delivery still sends the image", async () => {
	const cursorPath = join(home, "joined-thread-image-history", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const imageId = snowflakeFromTimestamp(now - 30_000);
	const trigger = joinRaceTrigger(triggerId);
	const imageReply = Object.assign(
		nonEngagingReply(imageId, "see attached", triggerId, {
			author: { id: "human-2", username: "bob" },
			attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo" }],
		}),
		{ createdTimestamp: now - 30_000 },
	);
	const thread = Object.assign(fakeChannel([imageReply]), { id: triggerId, parentId: "channel-1" });
	const snapshotRequests: Array<{ verb: string; params?: unknown }> = [];
	const gateway = wiredGateway(
		thread,
		{
			request: async (verb, params) => {
				snapshotRequests.push({ verb, params });
				return { engaged: true, turnId: "turn-1" };
			},
		},
		cursorPath,
	);
	const engagement = decideInbound(trigger, bot, undefined);
	if (!engagement) throw new Error("expected mention engagement");
	const origin = await gateway.prepareThreadOrigin(trigger, engagement, channelOrigin);
	await gateway.requestInboundResult(triggerId, origin, trigger.content, engagement);
	const triggerSend = snapshotRequests.find(
		(request) => request.verb === "chat.send" && (request.params as ChatSendParamsLite).messageId === triggerId,
	)?.params as ChatSendParamsLite;
	expect(triggerSend.history).toHaveLength(1);
	expect(triggerSend.history?.[0]?.body).toContain("[image");
	expect(triggerSend.history?.[0]?.body).toContain("photo.png");
	expect(triggerSend.history?.[0]?.body).toContain("see attached");
	expect((triggerSend.history?.[0] as { images?: unknown } | undefined)?.images).toBeUndefined();

	// The same reply still arrives through normal thread recovery with its image attached.
	const recoverySends: ChatSendParamsLite[] = [];
	const recovery = gatewayWithDiscord(
		{ channels: { fetch: async () => thread } },
		{
			request: async (verb, params) => {
				if (verb === "chat.send") recoverySends.push(params as ChatSendParamsLite);
				return { engaged: true, turnId: "turn-image" };
			},
		},
		join(home, "joined-thread-image-delivery", "recovery-cursor.json"),
		{ [triggerId]: {} },
		() => bot,
		async () => ({ images: [{ data: "AQ==", mimeType: "image/jpeg" as const }] }),
	);
	await recovery.recoverMissedMessages();
	expect(recoverySends).toHaveLength(1);
	expect(recoverySends[0]?.messageId).toBe(imageId);
	expect(recoverySends[0]?.images).toEqual([{ data: "AQ==", mimeType: "image/jpeg" }]);
	expect(recoverySends[0]?.history).toBeUndefined();
});

test("an image reply with more than four images stays in history without blocking the trigger", async () => {
	const cursorPath = join(home, "joined-thread-many-images", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const imageId = snowflakeFromTimestamp(now - 30_000);
	const trigger = joinRaceTrigger(triggerId);
	const imageReply = Object.assign(
		nonEngagingReply(imageId, "too many images", triggerId, {
			attachments: Array.from({ length: 5 }, (_, index) => ({
				name: `photo-${index}.png`,
				contentType: "image/png",
				url: `https://cdn.discordapp.com/photo-${index}`,
			})),
		}),
		{ createdTimestamp: now - 30_000 },
	);
	const thread = Object.assign(fakeChannel([imageReply]), { id: triggerId, parentId: "channel-1" });
	let preparedHistory = false;
	const requests: ChatSendParamsLite[] = [];
	const gateway = wiredGateway(
		thread,
		{
			request: async (verb, params) => {
				if (verb === "chat.send") requests.push(params as ChatSendParamsLite);
				return { engaged: true, turnId: "turn-1" };
			},
		},
		cursorPath,
		undefined,
		() => bot,
		async (inbound) => {
			if ((inbound as { id?: string }).id === imageId) preparedHistory = true;
			return { images: [] };
		},
	);
	const engagement = decideInbound(trigger, bot, undefined);
	if (!engagement) throw new Error("expected mention engagement");
	const origin = await gateway.prepareThreadOrigin(trigger, engagement, channelOrigin);
	await gateway.requestInboundResult(triggerId, origin, trigger.content, engagement);
	expect(preparedHistory).toBe(false);
	expect(requests).toHaveLength(1);
	expect(requests[0]?.messageId).toBe(triggerId);
	expect(requests[0]?.history).toHaveLength(1);
	expect(requests[0]?.history?.[0]?.body).toContain("photo-0.png");
	expect(requests[0]?.history?.[0]?.body).toContain("photo-4.png");
});

test("a transient history fetch failure retries in-call and includes the snapshot", async () => {
	const cursorPath = join(home, "joined-thread-transient-fetch", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const replyId = snowflakeFromTimestamp(now - 30_000);
	const trigger = joinRaceTrigger(triggerId);
	const reply = Object.assign(nonEngagingReply(replyId, "helper reply", triggerId), {
		createdTimestamp: now - 30_000,
	});
	const thread = Object.assign(fakeChannel([reply]), { id: triggerId, parentId: "channel-1" });
	let threadFetches = 0;
	const discord = {
		channels: {
			fetch: async (id: string) => {
				if (id !== triggerId) throw new Error(`unexpected channel ${id}`);
				threadFetches++;
				if (threadFetches === 1) throw Object.assign(new Error("HTTP 503"), { status: 503 });
				return thread;
			},
		},
	};
	const requests: ChatSendParamsLite[] = [];
	const gateway = gatewayWithDiscord(
		discord,
		{
			request: async (verb, params) => {
				if (verb === "chat.send") requests.push(params as ChatSendParamsLite);
				return { engaged: true, turnId: "turn-1" };
			},
		},
		cursorPath,
	);
	const engagement = decideInbound(trigger, bot, undefined);
	if (!engagement) throw new Error("expected mention engagement");
	const origin = await gateway.prepareThreadOrigin(trigger, engagement, channelOrigin);
	expect(threadFetches).toBe(2);
	await gateway.requestInboundResult(triggerId, origin, trigger.content, engagement);
	expect(requests).toHaveLength(1);
	expect(requests[0]?.history?.map((entry) => entry.messageId)).toEqual([replyId]);
});

test("a transient history-page failure retries in-call and includes the snapshot", async () => {
	const cursorPath = join(home, "joined-thread-transient-history", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const replyId = snowflakeFromTimestamp(now - 30_000);
	const trigger = joinRaceTrigger(triggerId);
	const reply = Object.assign(nonEngagingReply(replyId, "helper reply", triggerId), {
		createdTimestamp: now - 30_000,
	});
	const thread = Object.assign(fakeChannel([reply]), { id: triggerId, parentId: "channel-1" });
	let historyFetches = 0;
	const originalFetch = thread.messages.fetch;
	thread.messages.fetch = async (options) => {
		historyFetches++;
		if (historyFetches === 1) throw Object.assign(new Error("HTTP 503"), { status: 503 });
		return originalFetch(options);
	};
	const requests: ChatSendParamsLite[] = [];
	const gateway = wiredGateway(
		thread,
		{
			request: async (verb, params) => {
				if (verb === "chat.send") requests.push(params as ChatSendParamsLite);
				return { engaged: true, turnId: "turn-1" };
			},
		},
		cursorPath,
	);
	const engagement = decideInbound(trigger, bot, undefined);
	if (!engagement) throw new Error("expected mention engagement");
	const origin = await gateway.prepareThreadOrigin(trigger, engagement, channelOrigin);
	expect(historyFetches).toBe(2);
	await gateway.requestInboundResult(triggerId, origin, trigger.content, engagement);
	expect(requests).toHaveLength(1);
	expect(requests[0]?.history?.map((entry) => entry.messageId)).toEqual([replyId]);
});

test("repeated transient history failures still answer the trigger exactly once without history", async () => {
	const cursorPath = join(home, "joined-thread-transient-exhausted", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const trigger = joinRaceTrigger(triggerId);
	let threadFetches = 0;
	const discord = {
		channels: {
			fetch: async (id: string) => {
				if (id !== triggerId) throw new Error(`unexpected channel ${id}`);
				threadFetches++;
				throw Object.assign(new Error("HTTP 503"), { status: 503 });
			},
		},
	};
	const requests: ChatSendParamsLite[] = [];
	const gateway = gatewayWithDiscord(
		discord,
		{
			request: async (verb, params) => {
				if (verb === "chat.send") requests.push(params as ChatSendParamsLite);
				return { engaged: true, turnId: "turn-1" };
			},
		},
		cursorPath,
	);
	const engagement = decideInbound(trigger, bot, undefined);
	if (!engagement) throw new Error("expected mention engagement");
	const errors: string[] = [];
	const originalError = console.error;
	console.error = (...args: unknown[]) => void errors.push(args.map(String).join(" "));
	try {
		const origin = await gateway.prepareThreadOrigin(trigger, engagement, channelOrigin);
		const sent = await gateway.requestInboundResult(triggerId, origin, trigger.content, engagement);
		expect(sent.verdict).toBe("acked");
	} finally {
		console.error = originalError;
	}
	expect(threadFetches).toBe(RECOVERY_MAX_ATTEMPTS);
	expect(requests).toHaveLength(1);
	expect(requests[0]?.messageId).toBe(triggerId);
	expect(requests[0]?.history).toBeUndefined();
	expect(errors.some((line) => line.includes("history snapshot unavailable"))).toBe(true);
	expect(errors.some((line) => line.includes("sending trigger without thread history"))).toBe(true);
});

test("permanent history read failures answer the trigger exactly once without history", async () => {
	const cursorPath = join(home, "joined-thread-permanent-history", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const trigger = joinRaceTrigger(triggerId);
	let threadFetches = 0;
	const discord = {
		channels: {
			fetch: async (id: string) => {
				if (id !== triggerId) throw new Error(`unexpected channel ${id}`);
				threadFetches++;
				throw Object.assign(new Error("Missing Access"), { code: 50_013 });
			},
		},
	};
	const requests: ChatSendParamsLite[] = [];
	const gateway = gatewayWithDiscord(
		discord,
		{
			request: async (verb, params) => {
				if (verb === "chat.send") requests.push(params as ChatSendParamsLite);
				return { engaged: true, turnId: "turn-1" };
			},
		},
		cursorPath,
	);
	const engagement = decideInbound(trigger, bot, undefined);
	if (!engagement) throw new Error("expected mention engagement");
	const errors: string[] = [];
	const originalError = console.error;
	console.error = (...args: unknown[]) => void errors.push(args.map(String).join(" "));
	try {
		const origin = await gateway.prepareThreadOrigin(trigger, engagement, channelOrigin);
		const sent = await gateway.requestInboundResult(triggerId, origin, trigger.content, engagement);
		expect(sent.verdict).toBe("acked");
	} finally {
		console.error = originalError;
	}
	expect(threadFetches).toBe(1);
	expect(requests).toHaveLength(1);
	expect(requests[0]?.messageId).toBe(triggerId);
	expect(requests[0]?.history).toBeUndefined();
	expect(errors.some((line) => line.includes("history snapshot unavailable"))).toBe(true);
});

test("a live mention in a channel absent from config still answers when joined-thread history fails", async () => {
	const cursorPath = join(home, "joined-thread-unconfigured-live", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const trigger = joinRaceTrigger(triggerId);
	const discord = {
		channels: {
			fetch: async (id: string) => {
				if (id !== triggerId) throw new Error(`unexpected channel ${id}`);
				throw Object.assign(new Error("HTTP 503"), { status: 503 });
			},
		},
	};
	const requests: ChatSendParamsLite[] = [];
	const gateway = gatewayWithDiscord(
		discord,
		{
			request: async (verb, params) => {
				if (verb === "chat.send") requests.push(params as ChatSendParamsLite);
				return { engaged: true, turnId: "turn-1" };
			},
		},
		cursorPath,
		{}, // channel-1 is not configured; recovery would never revisit this trigger
	);
	const engagement = decideInbound(trigger, bot, undefined);
	if (!engagement) throw new Error("expected mention engagement");
	let failure: unknown;
	let result: { readonly verdict: string } | undefined;
	try {
		result = await gateway.requestPrepared(
			triggerId,
			async () => {
				const origin = await gateway.prepareThreadOrigin(trigger, engagement, channelOrigin);
				return gateway.requestInboundResult(triggerId, origin, trigger.content, engagement);
			},
			true,
		);
	} catch (error) {
		failure = error;
		await gateway.recoverMissedMessages();
	}
	expect(failure).toBeUndefined();
	expect(result).toMatchObject({ verdict: "acked" });
	expect(requests.filter((params) => params.messageId === triggerId)).toHaveLength(1);
});

test("a live thread reply overlapping the joined-thread snapshot waits until the root trigger is accepted", async () => {
	const cursorPath = join(home, "joined-thread-overlap", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const mentionId = snowflakeFromTimestamp(now - 30_000);
	const trigger = joinRaceTrigger(triggerId);
	const mention = Object.assign(
		message(mentionId, {
			content: `ping <@${bot.id}> again`,
			author: { id: "human-1" },
			channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
			mentions: { has: (user: unknown) => user === bot },
		}),
		{ createdTimestamp: now - 30_000 },
	);
	const thread = Object.assign(fakeChannel([mention]), { id: triggerId, parentId: "channel-1" });
	const threadOrigin = {
		platform: "discord",
		kind: "thread",
		conversationId: triggerId,
		parentId: "channel-1",
		threadVisibility: "public",
	} as const;
	let historyFetchStarted!: () => void;
	const started = new Promise<void>((resolve) => {
		historyFetchStarted = resolve;
	});
	let release!: () => void;
	const gate = new Promise<void>((resolve) => {
		release = resolve;
	});
	let rootSendStarted!: () => void;
	const rootStarted = new Promise<void>((resolve) => {
		rootSendStarted = resolve;
	});
	let releaseRootAck!: () => void;
	const rootAck = new Promise<void>((resolve) => {
		releaseRootAck = resolve;
	});
	const originalFetch = thread.messages.fetch;
	let held = false;
	thread.messages.fetch = async (options) => {
		if (!held) {
			held = true;
			historyFetchStarted();
			await gate;
		}
		return originalFetch(options);
	};
	const requests: Array<{ verb: string; params?: unknown }> = [];
	const gateway = wiredGateway(
		thread,
		{
			request: async (verb, params) => {
				requests.push({ verb, params });
				if (verb === "chat.send" && (params as ChatSendParamsLite).messageId === triggerId) {
					rootSendStarted();
					await rootAck;
				}
				return { engaged: true, turnId: "turn-1" };
			},
		},
		cursorPath,
	);
	const triggerEngagement = decideInbound(trigger, bot, undefined);
	const mentionEngagement = decideInbound(mention, bot, undefined);
	if (!triggerEngagement || !mentionEngagement) throw new Error("expected engagement");
	try {
		const snapshot = gateway.prepareThreadOrigin(trigger, triggerEngagement, channelOrigin);
		await started;
		const live = gateway.requestInboundResult(mentionId, threadOrigin, mention.content, mentionEngagement);
		await settle();
		expect(
			requests.filter(
				(request) => request.verb === "chat.send" && (request.params as ChatSendParamsLite).messageId === mentionId,
			),
		).toHaveLength(0);
		release();
		const origin = await snapshot;
		const rootSend = gateway.requestInboundResult(triggerId, origin, trigger.content, triggerEngagement);
		await rootStarted;
		// The root has reached chat.send but is not acknowledged yet: the child still waits.
		expect(
			requests.filter(
				(request) => request.verb === "chat.send" && (request.params as ChatSendParamsLite).messageId === mentionId,
			),
		).toHaveLength(0);
		releaseRootAck();
		expect(await rootSend).toMatchObject({ verdict: "acked", engaged: true });
		expect(await live).toMatchObject({ verdict: "acked", engaged: true });
		const mentionSends = requests.filter(
			(request) => request.verb === "chat.send" && (request.params as ChatSendParamsLite).messageId === mentionId,
		);
		expect(mentionSends).toHaveLength(1);
		expect((mentionSends[0]?.params as ChatSendParamsLite).engagement?.contextOnly).not.toBe(true);
		const triggerSends = requests.filter(
			(request) => request.verb === "chat.send" && (request.params as ChatSendParamsLite).messageId === triggerId,
		);
		expect(triggerSends).toHaveLength(1);
		expect((triggerSends[0]?.params as ChatSendParamsLite).history?.map((entry) => entry.messageId)).toEqual([
			mentionId,
		]);
		const sendOrder = requests
			.filter((request) => request.verb === "chat.send")
			.map((request) => (request.params as ChatSendParamsLite).messageId);
		expect(sendOrder).toEqual([triggerId, mentionId]);
	} finally {
		release();
		releaseRootAck();
	}
});

test("joined-thread history cache enforces count and byte budgets and releases entries", () => {
	const entry = (id: string, size: number) => ({
		messageId: id,
		body: "x".repeat(size),
		receivedAt: "2026-01-01T00:00:00.000Z",
	});
	const one = [entry("1", 40)];
	const two = [entry("2", 40)];
	const three = [entry("3", 40)];
	const oneBytes = Buffer.byteLength(JSON.stringify(one), "utf8");
	const twoBytes = Buffer.byteLength(JSON.stringify(two), "utf8");
	const threeBytes = Buffer.byteLength(JSON.stringify(three), "utf8");
	const cache = new JoinedThreadHistoryCache(2, oneBytes + twoBytes);
	expect(cache.set("a", one)).toBe(true);
	expect(cache.set("b", two)).toBe(true);
	expect(cache.bytes).toBe(oneBytes + twoBytes);
	// Byte budget evicts the oldest entry before retaining the third snapshot.
	expect(cache.set("c", three)).toBe(true);
	expect(cache.get("a")).toBeUndefined();
	expect(cache.get("b")).toEqual(two);
	expect(cache.get("c")).toEqual(three);
	expect(cache.size).toBe(2);
	expect(cache.bytes).toBe(twoBytes + threeBytes);
	// A single snapshot beyond the whole budget is refused before retention.
	const huge = [entry("huge", (oneBytes + twoBytes) * 2)];
	expect(cache.set("huge", huge)).toBe(false);
	expect(cache.get("huge")).toBeUndefined();
	expect(cache.size).toBe(2);
	// Replacing an entry charges only the new bytes, and delete frees them.
	const replacement = [entry("1", 10)];
	const replacementBytes = Buffer.byteLength(JSON.stringify(replacement), "utf8");
	expect(cache.set("b", replacement)).toBe(true);
	expect(cache.size).toBe(2);
	expect(cache.bytes).toBe(threeBytes + replacementBytes);
	cache.delete("c");
	expect(cache.bytes).toBe(replacementBytes);
	// Count bound evicts independently of bytes.
	const countBound = new JoinedThreadHistoryCache(1, oneBytes * 10);
	expect(countBound.set("a", one)).toBe(true);
	expect(countBound.set("b", two)).toBe(true);
	expect(countBound.get("a")).toBeUndefined();
	expect(countBound.size).toBe(1);
});

test("joined-thread history snapshots release on ack and duplicate but survive retryable failure", async () => {
	const cursorPath = join(home, "joined-thread-cache-release", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const replyId = snowflakeFromTimestamp(now - 30_000);
	const trigger = joinRaceTrigger(triggerId);
	const reply = Object.assign(nonEngagingReply(replyId, "existing reply", triggerId), {
		createdTimestamp: now - 30_000,
	});
	const thread = Object.assign(fakeChannel([reply]), { id: triggerId, parentId: "channel-1" });
	const requests: ChatSendParamsLite[] = [];
	let fail = true;
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			if (fail) throw new Error("gateway down");
			requests.push(params as ChatSendParamsLite);
			return { engaged: true, turnId: "turn-1" };
		},
	};
	const gateway = gatewayWithDiscord(
		{ channels: { fetch: async (id: string) => (id === triggerId ? thread : undefined) } },
		client,
		cursorPath,
	);
	const engagement = decideInbound(trigger, bot, undefined);
	if (!engagement) throw new Error("expected mention engagement");
	const origin = await gateway.prepareThreadOrigin(trigger, engagement, channelOrigin);
	const retained = gateway.joinedThreadHistoryUsage();
	expect(retained.entries).toBe(1);
	expect(retained.bytes).toBeGreaterThan(0);
	const unavailable = await gateway.requestInboundResult(triggerId, origin, trigger.content, engagement);
	expect(unavailable).toMatchObject({ verdict: "unavailable" });
	// Retryable state keeps the snapshot for recovery.
	expect(gateway.joinedThreadHistoryUsage()).toEqual(retained);
	reconnectClient(gateway, client);
	fail = false;
	const recovered = await gateway.requestRecovered(triggerId, origin, trigger.content, engagement);
	expect(recovered).toMatchObject({ verdict: "acked" });
	expect(requests[0]?.history?.map((entry) => entry.messageId)).toEqual([replyId]);
	expect(gateway.joinedThreadHistoryUsage()).toEqual({ entries: 0, bytes: 0 });
	await gateway.cursorsFlushed;

	// A durably acknowledged message whose snapshot is captured again by a restarted
	// adapter is released by the duplicate early-return too.
	let duplicateSends = 0;
	const restarted = gatewayWithDiscord(
		{ channels: { fetch: async (id: string) => (id === triggerId ? thread : undefined) } },
		{
			request: async () => {
				duplicateSends++;
				return { engaged: true, turnId: "turn-duplicate" };
			},
		},
		cursorPath,
	);
	await restarted.prepareThreadOrigin(trigger, engagement, channelOrigin);
	expect(restarted.joinedThreadHistoryUsage().entries).toBe(1);
	const duplicate = await restarted.requestPrepared(triggerId, async () => {
		duplicateSends++;
		return { verdict: "acked" };
	});
	expect(duplicate).toEqual({ verdict: "duplicate" });
	expect(duplicateSends).toBe(0);
	expect(restarted.joinedThreadHistoryUsage()).toEqual({ entries: 0, bytes: 0 });
});

test("a parent-origin ACK does not skip a root barrier whose recovery resolves the joined thread", async () => {
	const cursorPath = join(home, "parent-ack-thread-destination", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const replyId = snowflakeFromTimestamp(now - 30_000);
	const trigger = joinRaceTrigger(triggerId);
	const reply = Object.assign(nonEngagingReply(replyId, "existing reply", triggerId), {
		createdTimestamp: now - 30_000,
	});
	const thread = Object.assign(fakeChannel([reply]), { id: triggerId, parentId: "channel-1" });
	const requests: ChatSendParamsLite[] = [];
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			requests.push(params as ChatSendParamsLite);
			return { engaged: true, turnId: "turn-reconciled" };
		},
	};
	const saved: RecoveryCursorState = {
		...cursorState({}),
		sequence: 1,
		acknowledged: { [triggerId]: { seq: 1, originKey: originKey(channelOrigin) } },
	};
	await saveRecoveryCursors(cursorPath, saved);
	const gateway = gatewayWithDiscord(
		{ channels: { fetch: async (id: string) => (id === triggerId ? thread : undefined) } },
		client,
		cursorPath,
	);
	const engagement = decideInbound(trigger, bot, undefined);
	if (!engagement) throw new Error("expected mention engagement");
	const origin = await gateway.prepareThreadOrigin(trigger, engagement, channelOrigin);
	let sends = 0;
	const result = await gateway.requestPrepared(
		triggerId,
		async () => {
			sends++;
			return gateway.requestRecovered(triggerId, origin, trigger.content, engagement);
		},
		false,
		undefined,
		async () => origin,
	);
	expect(result).toMatchObject({ verdict: "acked" });
	expect(sends).toBe(1);
	expect(requests).toHaveLength(1);
	expect(requests[0]?.origin).toMatchObject({ platform: "discord", kind: "thread", conversationId: triggerId });
	expect(requests[0]?.history?.map((entry) => entry.messageId)).toEqual([replyId]);
	expect(gateway.joinedThreadHistoryUsage()).toEqual({ entries: 0, bytes: 0 });
});

test("an older gateway cannot acknowledge a thread-root retry without the reconcile capability", async () => {
	const cursorPath = join(home, "old-gateway-root-reconcile", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const replyId = snowflakeFromTimestamp(now - 30_000);
	const trigger = joinRaceTrigger(triggerId);
	const reply = Object.assign(nonEngagingReply(replyId, "existing reply", triggerId), {
		createdTimestamp: now - 30_000,
	});
	const thread = Object.assign(fakeChannel([reply]), { id: triggerId, parentId: "channel-1" });
	const requests: ChatSendParamsLite[] = [];
	const client = {
		negotiatedCapabilities: [],
		request: async (verb: string, params?: unknown) => {
			if (verb === "chat.send") requests.push(params as ChatSendParamsLite);
			return { engaged: true, turnId: "must-not-run" };
		},
	};
	const saved: RecoveryCursorState = {
		...cursorState({}),
		sequence: 1,
		acknowledged: { [triggerId]: { seq: 1, originKey: originKey(channelOrigin) } },
	};
	await saveRecoveryCursors(cursorPath, saved);
	const gateway = gatewayWithDiscord(
		{ channels: { fetch: async (id: string) => (id === triggerId ? thread : undefined) } },
		client,
		cursorPath,
	);
	const engagement = decideInbound(trigger, bot, undefined);
	if (!engagement) throw new Error("expected mention engagement");
	const origin = await gateway.prepareThreadOrigin(trigger, engagement, channelOrigin);
	let sends = 0;
	const result = await gateway.requestPrepared(
		triggerId,
		async () => {
			sends++;
			return gateway.requestRecovered(triggerId, origin, trigger.content, engagement);
		},
		false,
		undefined,
		async () => origin,
	);
	expect(result).toMatchObject({ verdict: "unavailable", failure: "retryable" });
	expect(sends).toBe(0);
	expect(requests).toEqual([]);
	expect(gateway.joinedThreadHistoryUsage().entries).toBe(1);
});

test("joined-thread history over the byte budget is dropped before the trigger send", async () => {
	const cursorPath = join(home, "joined-thread-cache-budget", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const replyId = snowflakeFromTimestamp(now - 30_000);
	const trigger = joinRaceTrigger(triggerId);
	const reply = Object.assign(nonEngagingReply(replyId, "z".repeat(400), triggerId), {
		createdTimestamp: now - 30_000,
	});
	const thread = Object.assign(fakeChannel([reply]), { id: triggerId, parentId: "channel-1" });
	const requests: ChatSendParamsLite[] = [];
	const gateway = wiredGateway(
		thread,
		{
			request: async (verb, params) => {
				if (verb === "chat.send") requests.push(params as ChatSendParamsLite);
				return { engaged: true, turnId: "turn-1" };
			},
		},
		cursorPath,
		{ "channel-1": {} },
		() => bot,
		undefined,
		128,
	);
	const engagement = decideInbound(trigger, bot, undefined);
	if (!engagement) throw new Error("expected mention engagement");
	const origin = await gateway.prepareThreadOrigin(trigger, engagement, channelOrigin);
	expect(gateway.joinedThreadHistoryUsage()).toEqual({ entries: 0, bytes: 0 });
	const sent = await gateway.requestInboundResult(triggerId, origin, trigger.content, engagement);
	expect(sent).toMatchObject({ verdict: "acked" });
	expect(requests).toHaveLength(1);
	expect(requests[0]?.history).toBeUndefined();
});

test("a concurrent child messageCreate in a joined thread waits for the root trigger acceptance", async () => {
	const cursorPath = join(home, "message-create-thread-barrier", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const mentionId = snowflakeFromTimestamp(now - 30_000);
	const trigger = Object.assign(joinRaceTrigger(triggerId), { createdTimestamp: now - 60_001 });
	const mention = Object.assign(
		message(mentionId, {
			content: `ping <@${bot.id}> again`,
			author: { id: "human-1" },
			channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
			mentions: { has: (user: unknown) => user === bot },
		}),
		{ createdTimestamp: now - 30_000 },
	);
	const thread = Object.assign(fakeChannel([mention]), { id: triggerId, parentId: "channel-1" });
	let fetchedStarted!: () => void;
	const fetchStarted = new Promise<void>((resolve) => {
		fetchedStarted = resolve;
	});
	let releaseFetch!: () => void;
	const fetchGate = new Promise<void>((resolve) => {
		releaseFetch = resolve;
	});
	const originalFetch = thread.messages.fetch;
	let held = false;
	thread.messages.fetch = async (options) => {
		if (!held) {
			held = true;
			fetchedStarted();
			await fetchGate;
		}
		return originalFetch(options);
	};
	let rootStarted!: () => void;
	const rootStart = new Promise<void>((resolve) => {
		rootStarted = resolve;
	});
	let releaseRootAck!: () => void;
	const rootAck = new Promise<void>((resolve) => {
		releaseRootAck = resolve;
	});
	const requests: ChatSendParamsLite[] = [];
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			requests.push(params as ChatSendParamsLite);
			if ((params as ChatSendParamsLite).messageId === triggerId) {
				rootStarted();
				await rootAck;
			}
			return { engaged: true, turnId: "turn-1" };
		},
	};
	const gateway = gatewayWithDiscord(
		{ channels: { fetch: async (id: string) => (id === triggerId ? thread : undefined) } },
		client,
		cursorPath,
	);
	const handler = createDiscordMessageCreateHandler(gateway, {
		getBotUser: () => bot,
		channels: { "channel-1": {} },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	try {
		handler(trigger);
		await fetchStarted;
		handler(mention);
		await settle();
		expect(requests).toHaveLength(0);
		releaseFetch();
		await rootStart;
		// Root reached chat.send but has not been acknowledged yet: child stays behind it.
		expect(requests.map((params) => params.messageId)).toEqual([triggerId]);
		releaseRootAck();
		for (let attempt = 0; attempt < 200 && requests.length < 2; attempt++) await Bun.sleep(5);
		expect(requests.map((params) => params.messageId)).toEqual([triggerId, mentionId]);
		expect(requests[0]?.history?.map((entry) => entry.messageId)).toEqual([mentionId]);
	} finally {
		releaseFetch();
		releaseRootAck();
	}
});

test("a fresh-thread image reply waits for root acceptance before preflight and delivery", async () => {
	const cursorPath = join(home, "image-reply-root-barrier", "recovery-cursor.json");
	const cleanupTimers = trackTimers();
	const originalError = console.error;
	console.error = () => {};
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const imageId = snowflakeFromTimestamp(now - 30_000);
	const trigger = Object.assign(joinRaceTrigger(triggerId), { createdTimestamp: now - 60_001 });
	const imageReply = Object.assign(
		message(imageId, {
			content: "look at this",
			author: { id: "human-1" },
			channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
			mentions: { has: () => false },
			attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
		} as never),
		{ createdTimestamp: now - 30_000 },
	);
	const thread = Object.assign(fakeChannel([imageReply]), { id: triggerId, parentId: "channel-1" });
	let rootStarted!: () => void;
	const rootStartedPromise = new Promise<void>((resolve) => {
		rootStarted = resolve;
	});
	let releaseRoot!: () => void;
	const rootAck = new Promise<void>((resolve) => {
		releaseRoot = resolve;
	});
	let rootAccepted = false;
	let preflightCalls = 0;
	let preparations = 0;
	const sent: ChatSendParamsLite[] = [];
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			const parsed = params as ChatSendParamsLite;
			sent.push(parsed);
			if (parsed.messageId === triggerId) {
				rootStarted();
				await rootAck;
				rootAccepted = true;
				return { engaged: true, turnId: "turn-root" };
			}
			return { engaged: true, turnId: "turn-image" };
		},
	};
	const gateway = gatewayWithDiscord(
		{
			channels: {
				fetch: async (id: string) => (id === triggerId ? thread : undefined),
			},
		},
		client,
		cursorPath,
		{ "channel-1": {} },
		() => bot,
		async () => {
			preparations++;
			return { images: [{ data: "AQID", mimeType: "image/jpeg" as const }], notice: "" };
		},
		undefined,
		"test-db",
		async () => {
			preflightCalls++;
			return { engaged: rootAccepted };
		},
	);
	const handler = createDiscordMessageCreateHandler(gateway, {
		getBotUser: () => bot,
		channels: { "channel-1": {} },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	try {
		handler(trigger);
		await rootStartedPromise;
		await settle();
		handler(imageReply);
		await settle(30);
		expect(rootAccepted).toBe(false);
		expect(preflightCalls).toBe(0);
		expect(sent.map((entry) => entry.messageId)).toEqual([triggerId]);
		expect(preparations).toBe(0);
		releaseRoot();
		for (let attempt = 0; attempt < 200 && sent.length < 2; attempt++) await Bun.sleep(5);
		expect(sent.map((entry) => entry.messageId)).toEqual([triggerId, imageId]);
		const imageSend = sent.find((entry) => entry.messageId === imageId);
		expect(imageSend?.engagement?.contextOnly).not.toBe(true);
		expect(imageSend?.images).toHaveLength(1);
		expect(preflightCalls).toBe(1);
		expect(preparations).toBe(1);
		await settle(30);
		const rows = JSON.parse(await readFile(join(dirname(cursorPath), "image-outbox.json"), "utf8")) as Array<{
			messageId: string;
			declined?: boolean;
			completed?: boolean;
		}>;
		const imageRow = rows.find((row) => row.messageId === imageId);
		expect(imageRow).toMatchObject({ messageId: imageId, completed: true });
		expect(imageRow?.declined).toBeUndefined();
	} finally {
		releaseRoot();
		console.error = originalError;
		cleanupTimers();
	}
});

test("a fresh-thread image reply commits a decline only after root acceptance settles", async () => {
	const cursorPath = join(home, "image-reply-root-barrier-decline", "recovery-cursor.json");
	const cleanupTimers = trackTimers();
	const originalError = console.error;
	console.error = () => {};
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const imageId = snowflakeFromTimestamp(now - 30_000);
	const trigger = Object.assign(joinRaceTrigger(triggerId), { createdTimestamp: now - 60_001 });
	const imageReply = Object.assign(
		message(imageId, {
			content: "look at this",
			author: { id: "human-1" },
			channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
			mentions: { has: () => false },
			attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
		} as never),
		{ createdTimestamp: now - 30_000 },
	);
	const thread = Object.assign(fakeChannel([imageReply]), { id: triggerId, parentId: "channel-1" });
	let rootStarted!: () => void;
	const rootStartedPromise = new Promise<void>((resolve) => {
		rootStarted = resolve;
	});
	let releaseRoot!: () => void;
	const rootAck = new Promise<void>((resolve) => {
		releaseRoot = resolve;
	});
	let preflightCalls = 0;
	let preparations = 0;
	const sent: ChatSendParamsLite[] = [];
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			const parsed = params as ChatSendParamsLite;
			sent.push(parsed);
			if (parsed.messageId === triggerId) {
				rootStarted();
				await rootAck;
				return { engaged: true, turnId: "turn-root" };
			}
			return { engaged: false, turnId: null };
		},
	};
	const gateway = gatewayWithDiscord(
		{ channels: { fetch: async (id: string) => (id === triggerId ? thread : undefined) } },
		client,
		cursorPath,
		{ "channel-1": {} },
		() => bot,
		async () => {
			preparations++;
			return { images: [{ data: "AQID", mimeType: "image/jpeg" as const }], notice: "" };
		},
		undefined,
		"test-db",
		async (params) => {
			preflightCalls++;
			const contextOnly =
				(params as { readonly engagement?: { readonly contextOnly?: boolean } }).engagement?.contextOnly === true;
			return { engaged: false, turnId: null, contextOnly };
		},
	);
	const handler = createDiscordMessageCreateHandler(gateway, {
		getBotUser: () => bot,
		channels: { "channel-1": {} },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	try {
		handler(trigger);
		await rootStartedPromise;
		await settle();
		handler(imageReply);
		await settle(30);
		expect(preflightCalls).toBe(0);
		expect(sent.map((entry) => entry.messageId)).toEqual([triggerId]);
		expect(preparations).toBe(0);
		releaseRoot();
		for (let attempt = 0; attempt < 200 && sent.length < 2; attempt++) await Bun.sleep(5);
		expect(sent.map((entry) => entry.messageId)).toEqual([triggerId, imageId]);
		const imageSend = sent.find((entry) => entry.messageId === imageId);
		expect(imageSend?.engagement?.contextOnly).toBe(true);
		expect(imageSend?.images).toBeUndefined();
		expect(preflightCalls).toBe(1);
		expect(preparations).toBe(0);
		await settle(30);
		const rows = JSON.parse(await readFile(join(dirname(cursorPath), "image-outbox.json"), "utf8")) as Array<{
			messageId: string;
			declined?: boolean;
			completed?: boolean;
		}>;
		const imageRow = rows.find((row) => row.messageId === imageId);
		expect(imageRow).toMatchObject({ messageId: imageId, completed: true, declined: true });
	} finally {
		releaseRoot();
		console.error = originalError;
		cleanupTimers();
	}
});

test("a recovered thread image defers across an unsettled root without blocking recovery", async () => {
	const directory = join(home, "recovered-thread-image-root-wait");
	const cursorPath = join(directory, "recovery-cursor.json");
	const outboxPath = join(directory, "image-outbox.json");
	const cleanupTimers = trackTimers();
	const originalError = console.error;
	console.error = () => {};
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const imageId = snowflakeFromTimestamp(now - 30_000);
	const trigger = Object.assign(joinRaceTrigger(triggerId), { createdTimestamp: now - 60_001 });
	const imageReply = Object.assign(
		message(imageId, {
			content: "look at this",
			author: { id: "human-1" },
			channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
			mentions: { has: () => false },
			attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
		} as never),
		{ createdTimestamp: now - 30_000 },
	);
	const thread = Object.assign(fakeChannel([imageReply]), { id: triggerId, parentId: "channel-1" });
	const parent = Object.assign(fakeChannel([trigger]), {
		id: "channel-1",
		threads: {
			fetchActive: async () => ({ threads: [] }),
			fetchArchived: async () => ({ threads: [], hasMore: false }),
		},
	});
	let rootFails = true;
	let rootAccepted = false;
	let preflightCalls = 0;
	let preflightBeforeRoot = 0;
	let preparations = 0;
	const sent: ChatSendParamsLite[] = [];
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			const parsed = params as ChatSendParamsLite;
			sent.push(parsed);
			if (parsed.messageId === triggerId) {
				if (rootFails) throw new Error("gateway down");
				rootAccepted = true;
				return { engaged: true, turnId: "turn-root" };
			}
			return { engaged: true, turnId: "turn-image" };
		},
	};
	const gateway = gatewayWithDiscord(
		{
			channels: {
				fetch: async (id: string) => {
					if (id === "channel-1") return parent;
					return id === triggerId ? thread : undefined;
				},
			},
		},
		client,
		cursorPath,
		{ "channel-1": {} },
		() => bot,
		async (raw: unknown) => {
			const attachments = (raw as { readonly attachments?: readonly unknown[] } | undefined)?.attachments;
			if (!attachments || attachments.length === 0) return { images: [], notice: "" } as never;
			preparations++;
			return { images: [{ data: "AQID", mimeType: "image/jpeg" as const }], notice: "" };
		},
		undefined,
		"test-db",
		async () => {
			preflightCalls++;
			if (!rootAccepted) preflightBeforeRoot++;
			return { engaged: rootAccepted };
		},
	);
	try {
		await mkdir(directory, { recursive: true });
		await writeFile(
			outboxPath,
			JSON.stringify([{ messageId: imageId, channelId: triggerId, createdAt: now, preflight: "pending" }]),
		);
		await saveRecoveryCursors(cursorPath, {
			...cursorState({ [triggerId]: snowflakeFromTimestamp(now - 10_000) }),
			gatewayDbIdentity: "test-db",
		});
		const first = await Promise.race([
			gateway.recoverMissedMessages().then(() => "completed" as const),
			Bun.sleep(1_000).then(() => "stalled" as const),
		]);
		expect(first).toBe("completed");
		await settle(20);
		expect(preflightBeforeRoot).toBe(0);
		expect(sent.filter((entry) => entry.messageId === imageId)).toHaveLength(0);
		expect(preparations).toBe(0);

		rootFails = false;
		await gateway.recoverMissedMessages();
		for (let attempt = 0; attempt < 200 && sent.filter((entry) => entry.messageId === imageId).length === 0; attempt++)
			await Bun.sleep(5);
		expect(sent.some((entry) => entry.messageId === triggerId)).toBe(true);
		const imageSend = sent.find((entry) => entry.messageId === imageId);
		expect(imageSend?.engagement?.contextOnly).not.toBe(true);
		expect(imageSend?.images).toHaveLength(1);
		expect(preflightCalls).toBeGreaterThan(0);
		expect(preflightBeforeRoot).toBe(0);
		expect(preparations).toBe(1);
		await settle(20);
		const rows = JSON.parse(await readFile(outboxPath, "utf8")) as Array<{
			messageId: string;
			completed?: boolean;
			declined?: boolean;
		}>;
		const imageRow = rows.find((row) => row.messageId === imageId);
		expect(imageRow).toMatchObject({ messageId: imageId, completed: true });
		expect(imageRow?.declined).toBeUndefined();
	} finally {
		console.error = originalError;
		cleanupTimers();
	}
}, 12_000);

test("a recovered declined thread image waits for its parent channel scan", async () => {
	const directory = join(home, "recovered-declined-thread-image-parent-scan");
	const cursorPath = join(directory, "recovery-cursor.json");
	const outboxPath = join(directory, "image-outbox.json");
	const cleanupTimers = trackTimers();
	const originalError = console.error;
	console.error = () => {};
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const imageId = snowflakeFromTimestamp(now - 30_000);
	const imageReply = Object.assign(
		message(imageId, {
			content: "look at this",
			author: { id: "human-1" },
			channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
			mentions: { has: () => false },
			attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
		} as never),
		{ createdTimestamp: now - 30_000 },
	);
	const thread = Object.assign(fakeChannel([imageReply]), { id: triggerId, parentId: "channel-1" });
	const parent = Object.assign(fakeChannel([]), {
		id: "channel-1",
		threads: {
			fetchActive: async () => ({ threads: [] }),
			fetchArchived: async () => ({ threads: [], hasMore: false }),
		},
	});
	let queryFails = true;
	let contextSends = 0;
	const client = {
		negotiatedCapabilities: ["chat.thread-root-reconcile"],
		request: async (verb: string, params?: unknown) => {
			if (verb === "gateway.adapterRecovery") {
				if (queryFails) throw new Error("query failed");
				return { pendingThreadRoots: [] };
			}
			if (verb !== "chat.send") return {};
			const parsed = params as ChatSendParamsLite;
			if (parsed.engagement?.contextOnly === true) {
				contextSends++;
				return { engaged: false, turnId: null };
			}
			return { engaged: true, turnId: "turn-1" };
		},
	};
	const gateway = gatewayWithDiscord(
		{
			channels: {
				fetch: async (id: string) => {
					if (id === "channel-1") return parent;
					return id === triggerId ? thread : undefined;
				},
			},
		},
		client,
		cursorPath,
	);
	try {
		await mkdir(directory, { recursive: true });
		await saveRecoveryCursors(cursorPath, { ...cursorState({}), gatewayDbIdentity: "test-db" });
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: imageId,
					channelId: triggerId,
					createdAt: now,
					completed: true,
					completedAt: now,
					declined: true,
					declinedPending: true,
					origin: {
						platform: "discord",
						kind: "thread",
						conversationId: triggerId,
						parentId: "channel-1",
						threadVisibility: "public",
					},
				},
			]),
		);
		await gateway.recoverMissedMessages();
		expect(contextSends).toBe(0);
		const before = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(before[0]).toMatchObject({ messageId: imageId, declined: true, declinedPending: true });

		queryFails = false;
		await gateway.recoverMissedMessages();
		for (let attempt = 0; attempt < 200 && contextSends === 0; attempt++) await Bun.sleep(5);
		expect(contextSends).toBe(1);
		const after = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		expect(after[0]).toMatchObject({ messageId: imageId, declined: true });
		expect(after[0]?.declinedPending).toBeUndefined();
	} finally {
		console.error = originalError;
		cleanupTimers();
	}
}, 12_000);

test("a capacity-refused accepted completion finalizes a declined pending fence", async () => {
	const directory = join(home, "capacity-refused-declined-pending-accepted");
	const cursorPath = join(directory, "recovery-cursor.json");
	const outboxPath = join(directory, "image-outbox.json");
	const cleanupTimers = trackTimers();
	const originalError = console.error;
	console.error = () => {};
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const imageId = snowflakeFromTimestamp(now - 30_000);
	const imageReply = Object.assign(
		message(imageId, {
			content: "look at this",
			author: { id: "human-1" },
			channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
			mentions: { has: () => false },
			attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
		} as never),
		{ createdTimestamp: now - 30_000 },
	);
	const thread = Object.assign(fakeChannel([imageReply]), { id: triggerId, parentId: "channel-1" });
	const parent = Object.assign(fakeChannel([]), {
		id: "channel-1",
		threads: {
			fetchActive: async () => ({ threads: [] }),
			fetchArchived: async () => ({ threads: [], hasMore: false }),
		},
	});
	let contextSends = 0;
	const client = {
		negotiatedCapabilities: ["chat.thread-root-reconcile"],
		request: async (verb: string, params?: unknown) => {
			if (verb === "gateway.adapterRecovery") return { pendingThreadRoots: [] };
			if (verb !== "chat.send") return {};
			const parsed = params as ChatSendParamsLite;
			if (parsed.engagement?.contextOnly === true) {
				contextSends++;
				return { duplicate: true, engaged: false, turnId: null };
			}
			return { engaged: true, turnId: "turn-1" };
		},
	};
	const gateway = gatewayWithDiscord(
		{
			channels: {
				fetch: async (id: string) => {
					if (id === "channel-1") return parent;
					return id === triggerId ? thread : undefined;
				},
			},
		},
		client,
		cursorPath,
	);
	try {
		await mkdir(directory, { recursive: true });
		await saveRecoveryCursors(cursorPath, { ...cursorState({}), gatewayDbIdentity: "test-db" });
		const blockers = Array.from({ length: 2_000 }, (_, index) => ({
			messageId: snowflakeFromTimestamp(now - 10 * 60_000 - index),
			channelId: triggerId,
			terminal: true,
			audited: true,
		}));
		await writeFile(
			outboxPath,
			JSON.stringify([
				{
					messageId: imageId,
					channelId: triggerId,
					createdAt: now,
					completed: true,
					completedAt: now,
					declined: true,
					declinedPending: true,
					origin: {
						platform: "discord",
						kind: "thread",
						conversationId: triggerId,
						parentId: "channel-1",
						threadVisibility: "public",
					},
				},
				...blockers,
			]),
		);
		await gateway.recoverMissedMessages();
		for (let attempt = 0; attempt < 200 && contextSends === 0; attempt++) await Bun.sleep(5);
		expect(contextSends).toBe(1);
		const after = JSON.parse(await readFile(outboxPath, "utf8")) as Array<Record<string, unknown>>;
		const imageRow = after.find((row) => row.messageId === imageId);
		// The accepted conversion is refused at the completion cap, but the declined
		// fence is finalized so it cannot keep blocking newer ingress as a pending repair.
		expect(imageRow).toMatchObject({ messageId: imageId, completed: true, declined: true });
		expect(imageRow?.declinedPending).toBeUndefined();
		expect(after.filter((row) => row.messageId !== imageId)).toHaveLength(2_000);
		expect(after.filter((row) => row.completed === true && row.declined !== true)).toHaveLength(0);
	} finally {
		console.error = originalError;
		cleanupTimers();
	}
}, 12_000);

test("an unrecoverable root send failure releases the barrier so thread replies proceed", async () => {
	const cursorPath = join(home, "message-create-thread-barrier-unconfigured", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const mentionId = snowflakeFromTimestamp(now - 30_000);
	const channelId = "channel-9";
	const trigger = Object.assign(joinRaceTrigger(triggerId), {
		channel: { id: channelId, name: "general" } as never,
		createdTimestamp: now - 60_001,
	});
	const mention = Object.assign(
		message(mentionId, {
			content: `ping <@${bot.id}> again`,
			author: { id: "human-1" },
			channel: { id: triggerId, type: 11, parentId: channelId } as never,
			mentions: { has: (user: unknown) => user === bot },
		}),
		{ createdTimestamp: now - 30_000 },
	);
	const thread = Object.assign(fakeChannel([mention]), { id: triggerId, parentId: channelId });
	let rootAttempted!: () => void;
	const rootSendAttempted = new Promise<void>((resolve) => {
		rootAttempted = resolve;
	});
	const sends: string[] = [];
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			const id = (params as ChatSendParamsLite).messageId;
			sends.push(id as string);
			if (id === triggerId) {
				rootAttempted();
				throw new Error("gateway down");
			}
			return { engaged: true, turnId: "turn-1" };
		},
	};
	const gateway = gatewayWithDiscord(
		{ channels: { fetch: async (id: string) => (id === triggerId ? thread : undefined) } },
		client,
		cursorPath,
		{}, // channel-9 is not a recovery target, so no later pass retries this root.
	);
	const handler = createDiscordMessageCreateHandler(gateway, {
		getBotUser: () => bot,
		channels: {},
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	const originalError = console.error;
	console.error = () => {};
	try {
		handler(trigger);
		await rootSendAttempted;
		await settle(20);
		// Reconnect with a healthy gateway. The root cannot be recovered in an
		// unconfigured channel, so the next live reply must not wait forever.
		reconnectClient(gateway, client);
		handler(mention);
		for (let attempt = 0; attempt < 200 && sends.length < 2; attempt++) await Bun.sleep(5);
		expect(sends).toEqual([triggerId, mentionId]);
	} finally {
		console.error = originalError;
	}
});

test("a recoverable root send failure keeps the barrier until recovery accepts the root", async () => {
	const cursorPath = join(home, "message-create-thread-barrier-configured", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const mentionId = snowflakeFromTimestamp(now - 30_000);
	const trigger = Object.assign(joinRaceTrigger(triggerId), { createdTimestamp: now - 60_001 });
	const mention = Object.assign(
		message(mentionId, {
			content: `ping <@${bot.id}> again`,
			author: { id: "human-1" },
			channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
			mentions: { has: (user: unknown) => user === bot },
		}),
		{ createdTimestamp: now - 30_000 },
	);
	const thread = Object.assign(fakeChannel([mention]), { id: triggerId, parentId: "channel-1" });
	let rootAttempted!: () => void;
	const rootSendAttempted = new Promise<void>((resolve) => {
		rootAttempted = resolve;
	});
	let rootFails = true;
	const attempts: string[] = [];
	const delivered: string[] = [];
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			const id = (params as ChatSendParamsLite).messageId as string;
			attempts.push(id);
			if (id === triggerId && rootFails) {
				rootAttempted();
				throw new Error("gateway down");
			}
			delivered.push(id);
			return { engaged: true, turnId: "turn-1" };
		},
	};
	const gateway = gatewayWithDiscord(
		{ channels: { fetch: async (id: string) => (id === triggerId ? thread : undefined) } },
		client,
		cursorPath,
	);
	const handler = createDiscordMessageCreateHandler(gateway, {
		getBotUser: () => bot,
		channels: { "channel-1": {} },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	const engagement = decideInbound(trigger, bot, undefined);
	if (!engagement) throw new Error("expected mention engagement");
	const originalError = console.error;
	console.error = () => {};
	try {
		handler(trigger);
		await rootSendAttempted;
		await settle(20);
		const threadOrigin = await gateway.prepareThreadOrigin(trigger, engagement, channelOrigin);
		// channel-1 is configured, so recovery can retry the root; the child must stay held.
		reconnectClient(gateway, client);
		handler(mention);
		await settle(30);
		expect(attempts).toEqual([triggerId]);
		expect(delivered).toEqual([]);
		rootFails = false;
		const recovered = await gateway.requestRecovered(triggerId, threadOrigin, trigger.content, engagement);
		expect(recovered).toMatchObject({ verdict: "acked" });
		for (let attempt = 0; attempt < 200 && delivered.length < 2; attempt++) await Bun.sleep(5);
		expect(delivered).toEqual([triggerId, mentionId]);
	} finally {
		console.error = originalError;
	}
});

test("a deleted root message releases its barrier so live and recovered thread replies proceed", async () => {
	const cursorPath = join(home, "message-create-thread-barrier-deleted-root", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const liveReplyId = snowflakeFromTimestamp(now - 30_000);
	const recoveredReplyId = snowflakeFromTimestamp(now - 20_000);
	const trigger = Object.assign(joinRaceTrigger(triggerId), { createdTimestamp: now - 60_001 });
	const liveReply = Object.assign(
		message(liveReplyId, {
			content: `ping <@${bot.id}> live`,
			author: { id: "human-1" },
			channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
			mentions: { has: (user: unknown) => user === bot },
		}),
		{ createdTimestamp: now - 30_000 },
	);
	const recoveredReply = Object.assign(
		message(recoveredReplyId, {
			content: `ping <@${bot.id}> recovered`,
			author: { id: "human-1" },
			channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
			mentions: { has: (user: unknown) => user === bot },
		}),
		{ createdTimestamp: now - 20_000 },
	);
	// The user deleted the starter message before recovery: the parent history
	// no longer contains the root, while the thread and its replies still exist.
	const thread = Object.assign(fakeChannel([recoveredReply]), { id: triggerId, parentId: "channel-1" });
	const parent = Object.assign(fakeChannel([]), {
		threads: {
			fetchActive: async () => ({ threads: [thread] }),
			fetchArchived: async () => ({ threads: [], hasMore: false }),
		},
	});
	let rootAttempted!: () => void;
	const rootSendAttempted = new Promise<void>((resolve) => {
		rootAttempted = resolve;
	});
	const delivered: string[] = [];
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			const id = (params as ChatSendParamsLite).messageId as string;
			if (id === triggerId) {
				rootAttempted();
				throw new Error("gateway down");
			}
			delivered.push(id);
			return { engaged: true, turnId: "turn-1" };
		},
	};
	const gateway = gatewayWithDiscord(
		{
			channels: {
				fetch: async (id: string) => {
					if (id === "channel-1") return parent;
					return id === triggerId ? thread : undefined;
				},
			},
		},
		client,
		cursorPath,
	);
	const handler = createDiscordMessageCreateHandler(gateway, {
		getBotUser: () => bot,
		channels: { "channel-1": {} },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	const originalError = console.error;
	console.error = () => {};
	try {
		handler(trigger);
		await rootSendAttempted;
		await settle(20);
		reconnectClient(gateway, client);
		handler(liveReply);
		await settle(30);
		expect(delivered).toEqual([]);
		await gateway.recoverMissedMessages();
		for (let attempt = 0; attempt < 200 && delivered.length < 2; attempt++) await Bun.sleep(5);
		expect(delivered.sort()).toEqual([liveReplyId, recoveredReplyId].sort());
	} finally {
		console.error = originalError;
	}
});

test("a retryable image preparation failure keeps the root barrier until recovery accepts the root", async () => {
	const cursorPath = join(home, "message-create-thread-barrier-retryable-prep", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const childId = snowflakeFromTimestamp(now - 30_000);
	const trigger = Object.assign(joinRaceTrigger(triggerId), { createdTimestamp: now - 60_001 });
	const child = Object.assign(
		message(childId, {
			content: `ping <@${bot.id}> child`,
			author: { id: "human-1" },
			channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
			mentions: { has: (user: unknown) => user === bot },
		}),
		{ createdTimestamp: now - 30_000 },
	);
	const thread = Object.assign(fakeChannel([]), { id: triggerId, parentId: "channel-1" });
	const parent = fakeChannel([trigger]);
	let liveRootPrepareAttempted!: () => void;
	const liveRootPrepare = new Promise<void>((resolve) => {
		liveRootPrepareAttempted = resolve;
	});
	let failRootPreparation = true;
	const delivered: string[] = [];
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			delivered.push((params as ChatSendParamsLite).messageId as string);
			return { engaged: true, turnId: "turn-1" };
		},
	};
	const gateway = gatewayWithDiscord(
		{
			channels: {
				fetch: async (id: string) => {
					if (id === "channel-1") return parent;
					return id === triggerId ? thread : undefined;
				},
			},
		},
		client,
		cursorPath,
	);
	const handler = createDiscordMessageCreateHandler(gateway, {
		getBotUser: () => bot,
		channels: { "channel-1": {} },
		voice: undefined,
		prepareImages: async () => {
			if (failRootPreparation) {
				failRootPreparation = false;
				liveRootPrepareAttempted();
				throw new DiscordImagePreparationError("retryable");
			}
			return { images: [] };
		},
	});
	const originalError = console.error;
	console.error = () => {};
	try {
		handler(trigger);
		await liveRootPrepare;
		await settle(20);
		handler(child);
		await settle(30);
		// The root is eligible for recovery retry in channel-1: its child stays held.
		expect(delivered).toEqual([]);
		await gateway.recoverMissedMessages();
		for (let attempt = 0; attempt < 200 && delivered.length < 2; attempt++) await Bun.sleep(5);
		expect(delivered).toEqual([triggerId, childId]);
	} finally {
		console.error = originalError;
	}
});

test("a live retryable image preparation failure schedules recovery without a direct pass call", async () => {
	const cursorPath = join(home, "message-create-thread-barrier-retryable-prep-automatic", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const childId = snowflakeFromTimestamp(now - 30_000);
	const trigger = Object.assign(joinRaceTrigger(triggerId), { createdTimestamp: now - 60_001 });
	const child = Object.assign(
		message(childId, {
			content: `ping <@${bot.id}> child`,
			author: { id: "human-1" },
			channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
			mentions: { has: (user: unknown) => user === bot },
		}),
		{ createdTimestamp: now - 30_000 },
	);
	const thread = Object.assign(fakeChannel([]), { id: triggerId, parentId: "channel-1" });
	const parentMessages: DiscordInboundMessage[] = [];
	const parent = fakeChannel(parentMessages);
	let liveRootPrepareAttempted!: () => void;
	const liveRootPrepare = new Promise<void>((resolve) => {
		liveRootPrepareAttempted = resolve;
	});
	let failRootPreparation = true;
	const delivered: string[] = [];
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			delivered.push((params as ChatSendParamsLite).messageId as string);
			return { engaged: true, turnId: "turn-1" };
		},
	};
	const gateway = gatewayWithDiscord(
		{
			channels: {
				fetch: async (id: string) => {
					if (id === "channel-1") return parent;
					return id === triggerId ? thread : undefined;
				},
			},
		},
		client,
		cursorPath,
	);
	const handler = createDiscordMessageCreateHandler(gateway, {
		getBotUser: () => bot,
		channels: { "channel-1": {} },
		voice: undefined,
		prepareImages: async () => {
			if (failRootPreparation) {
				failRootPreparation = false;
				liveRootPrepareAttempted();
				throw new DiscordImagePreparationError("retryable");
			}
			return { images: [] };
		},
	});
	const originalError = console.error;
	console.error = () => {};
	try {
		// Startup recovery has already completed and left no retry armed.
		await gateway.recoverMissedMessages();
		expect(gateway.recoveryRetryPending).toBe(false);
		parentMessages.push(trigger);
		handler(trigger);
		await liveRootPrepare;
		await settle(20);
		// The retained barrier itself must arm recovery; failed preparation does not reconnect.
		expect(gateway.recoveryRetryPending).toBe(true);
		handler(child);
		await settle(30);
		expect(delivered).toEqual([]);
		// No direct recoverMissedMessages(): the armed backoff naturally advances the barrier.
		for (let attempt = 0; attempt < 400 && delivered.length < 2; attempt++) await Bun.sleep(5);
		expect(delivered).toEqual([triggerId, childId]);
		expect(gateway.recoveryRetryPending).toBe(false);
	} finally {
		console.error = originalError;
	}
});

test("retained barrier recovery scheduling is deduplicated and backs off across failures", async () => {
	const cursorPath = join(home, "message-create-thread-barrier-retry-backoff", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const trigger = Object.assign(joinRaceTrigger(triggerId), { createdTimestamp: now - 60_001 });
	const thread = Object.assign(fakeChannel([]), { id: triggerId, parentId: "channel-1" });
	const parentMessages: DiscordInboundMessage[] = [];
	const parent = fakeChannel(parentMessages);
	let liveRootPrepareAttempted!: () => void;
	const liveRootPrepare = new Promise<void>((resolve) => {
		liveRootPrepareAttempted = resolve;
	});
	let failedOnce = false;
	const failPrepareImages: typeof prepareDiscordImages = async () => {
		if (!failedOnce) {
			failedOnce = true;
			liveRootPrepareAttempted();
		}
		throw new DiscordImagePreparationError("retryable");
	};
	const gateway = gatewayWithDiscord(
		{
			channels: {
				fetch: async (id: string) => {
					if (id === "channel-1") return parent;
					return id === triggerId ? thread : undefined;
				},
			},
		},
		{ request: async () => ({}) },
		cursorPath,
		undefined,
		undefined,
		failPrepareImages,
	);
	const handler = createDiscordMessageCreateHandler(gateway, {
		getBotUser: () => bot,
		channels: { "channel-1": {} },
		voice: undefined,
		prepareImages: failPrepareImages,
	});
	const originalError = console.error;
	console.error = () => {};
	try {
		await gateway.recoverMissedMessages();
		expect(gateway.recoveryRetryPending).toBe(false);
		expect(gateway.recoveryRetryDelayMs).toBeUndefined();
		parentMessages.push(trigger);
		handler(trigger);
		await liveRootPrepare;
		await settle(20);
		expect(gateway.recoveryRetryPending).toBe(true);
		expect(gateway.recoveryRetryDelayMs).toBe(1000);
		// Repeated failures while the timer is armed must not schedule a duplicate.
		gateway.threadRootFailed(triggerId, "retryable");
		gateway.threadRootFailed(triggerId, "retryable");
		expect(gateway.recoveryRetryPending).toBe(true);
		expect(gateway.recoveryRetryDelayMs).toBe(1000);
		// The failed automatic pass arms a longer, bounded backoff.
		for (let attempt = 0; attempt < 500 && gateway.recoveryRetryDelayMs !== 2000; attempt++) await Bun.sleep(5);
		expect(gateway.recoveryRetryDelayMs).toBe(2000);
		expect(gateway.recoveryRetryPending).toBe(true);
	} finally {
		gateway.cancelRecoveryRetry();
		console.error = originalError;
	}
});

test("a live DM retryable gateway rejection schedules recovery and is delivered automatically after startup recovery", async () => {
	const cursorPath = join(home, "live-dm-rejection-auto-recovery", "recovery-cursor.json");
	const dmId = snowflakeFromTimestamp(Date.now());
	const dm = message(dmId, {
		content: `ping <@${bot.id}> dm`,
		author: { id: "human-dm" },
		channel: { id: "dm-1", type: 1 } as never,
		guild: undefined,
	});
	const dmMessages: DiscordInboundMessage[] = [];
	const dmChannel = Object.assign(fakeChannel(dmMessages), { id: "dm-1" });
	let firstAttemptFailed!: () => void;
	const failed = new Promise<void>((resolve) => {
		firstAttemptFailed = resolve;
	});
	let fail = true;
	const delivered: string[] = [];
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			const id = (params as ChatSendParamsLite).messageId as string;
			if (fail) {
				fail = false;
				firstAttemptFailed();
				throw new ProtocolError("verb_failed", "gateway request failed");
			}
			delivered.push(id);
			return { engaged: true, turnId: "turn-1" };
		},
	};
	const gateway = gatewayWithDiscord(
		{ channels: { fetch: async (id: string) => (id === "dm-1" ? dmChannel : undefined) } },
		client,
		cursorPath,
		{},
		() => bot,
		async () => ({ images: [] }),
	);
	const handler = createDiscordMessageCreateHandler(gateway, {
		getBotUser: () => bot,
		channels: {},
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	const originalError = console.error;
	console.error = () => {};
	try {
		await gateway.recoverMissedMessages();
		expect(gateway.recoveryRetryPending).toBe(false);
		dmMessages.push(dm);
		handler(dm);
		await failed;
		await settle(20);
		// The connection stays up and recovery is armed for the non-root DM failure.
		expect(gateway.gatewayAvailable()).toBe(true);
		expect(gateway.recoveryRetryPending).toBe(true);
		for (let attempt = 0; attempt < 600 && delivered.length < 1; attempt++) await Bun.sleep(5);
		expect(delivered).toEqual([dmId]);
		expect(gateway.recoveryRetryPending).toBe(false);
		await settle(50);
		expect(delivered).toEqual([dmId]);
	} finally {
		console.error = originalError;
	}
});

test("a live thread reply retryable gateway rejection schedules recovery and is delivered automatically after startup recovery", async () => {
	const cursorPath = join(home, "live-thread-reply-rejection-auto-recovery", "recovery-cursor.json");
	const now = Date.now();
	const threadId = snowflakeFromTimestamp(now - 60_000);
	const replyId = snowflakeFromTimestamp(now - 30_000);
	const reply = message(replyId, {
		content: `ping <@${bot.id}> reply`,
		author: { id: "human-1" },
		channel: { id: threadId, type: 11, parentId: "channel-1" } as never,
		mentions: { has: (user: unknown) => user === bot },
	});
	const threadMessages: DiscordInboundMessage[] = [];
	const thread = Object.assign(fakeChannel(threadMessages), { id: threadId, parentId: "channel-1" });
	const parent = Object.assign(fakeChannel([]), {
		threads: {
			fetchActive: async () => ({ threads: [thread] }),
			fetchArchived: async () => ({ threads: [], hasMore: false }),
		},
	});
	let firstAttemptFailed!: () => void;
	const failed = new Promise<void>((resolve) => {
		firstAttemptFailed = resolve;
	});
	let fail = true;
	const delivered: string[] = [];
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			const id = (params as ChatSendParamsLite).messageId as string;
			if (fail) {
				fail = false;
				firstAttemptFailed();
				throw new ProtocolError("verb_failed", "gateway request failed");
			}
			delivered.push(id);
			return { engaged: true, turnId: "turn-1" };
		},
	};
	const gateway = gatewayWithDiscord(
		{
			channels: {
				fetch: async (id: string) => {
					if (id === "channel-1") return parent;
					return id === threadId ? thread : undefined;
				},
			},
		},
		client,
		cursorPath,
		{ "channel-1": {} },
		() => bot,
		async () => ({ images: [] }),
	);
	const handler = createDiscordMessageCreateHandler(gateway, {
		getBotUser: () => bot,
		channels: { "channel-1": {} },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	const originalError = console.error;
	console.error = () => {};
	try {
		await gateway.recoverMissedMessages();
		expect(gateway.recoveryRetryPending).toBe(false);
		threadMessages.push(reply);
		handler(reply);
		await failed;
		await settle(20);
		// The connection stays up and recovery is armed for the non-root thread reply.
		expect(gateway.gatewayAvailable()).toBe(true);
		expect(gateway.recoveryRetryPending).toBe(true);
		for (let attempt = 0; attempt < 600 && delivered.length < 1; attempt++) await Bun.sleep(5);
		expect(delivered).toEqual([replyId]);
		expect(gateway.recoveryRetryPending).toBe(false);
		await settle(50);
		expect(delivered).toEqual([replyId]);
	} finally {
		console.error = originalError;
	}
});

test("live chat.send timeout reconnects while permanent gateway rejections do not arm recovery", async () => {
	const originalError = console.error;
	const originalLog = console.log;
	console.error = () => {};
	console.log = () => {};
	try {
		const timeoutGateway = wiredGateway(
			fakeChannel([]),
			{
				request: async (verb: string) => {
					if (verb === "chat.send")
						throw new ProtocolError("verb_failed", "request timed out after 30000ms (chat.send)");
					return {};
				},
			},
			join(home, "live-chat-send-timeout", "recovery-cursor.json"),
		);
		await timeoutGateway.requestInbound("9001", channelOrigin, `<@${bot.id}> hi`, {
			mentioned: true,
			group: true,
			authorId: "human-1",
		} as never);
		expect(timeoutGateway.gatewayAvailable()).toBe(false);
		expect(timeoutGateway.recoveryRetryPending).toBe(false);
		for (const code of ["invalid_params", "unauthorized", "action_execution_disabled"] as const) {
			const gateway = wiredGateway(
				fakeChannel([]),
				{
					request: async (verb: string) => {
						if (verb === "chat.send") throw new ProtocolError(code, "rejected");
						return {};
					},
				},
				join(home, `live-chat-send-rejected-${code}`, "recovery-cursor.json"),
			);
			await gateway.requestInbound("9002", channelOrigin, `<@${bot.id}> hi`, {
				mentioned: true,
				group: true,
				authorId: "human-1",
			} as never);
			expect(gateway.gatewayAvailable()).toBe(true);
			expect(gateway.recoveryRetryPending).toBe(false);
		}
	} finally {
		console.error = originalError;
		console.log = originalLog;
	}
});

test("an unreadable history scan keeps the root barrier so a live child still waits", async () => {
	const cursorPath = join(home, "message-create-thread-barrier-unreadable-history", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const childId = snowflakeFromTimestamp(now - 30_000);
	const trigger = Object.assign(joinRaceTrigger(triggerId), { createdTimestamp: now - 60_001 });
	const child = Object.assign(
		message(childId, {
			content: `ping <@${bot.id}> child`,
			author: { id: "human-1" },
			channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
			mentions: { has: (user: unknown) => user === bot },
		}),
		{ createdTimestamp: now - 30_000 },
	);
	const thread = Object.assign(fakeChannel([]), { id: triggerId, parentId: "channel-1" });
	const parent = fakeChannel([trigger]);
	const forbidden = Object.assign(new Error("Missing Access"), { code: 50_001 });
	let historyReadable = false;
	const originalParentFetch = parent.messages.fetch;
	parent.messages.fetch = async (options) => {
		if (!historyReadable) throw forbidden;
		return originalParentFetch(options);
	};
	let rootAttempted!: () => void;
	const rootSendAttempted = new Promise<void>((resolve) => {
		rootAttempted = resolve;
	});
	let rootFails = true;
	const delivered: string[] = [];
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			const id = (params as ChatSendParamsLite).messageId as string;
			if (id === triggerId && rootFails) {
				rootAttempted();
				throw new Error("gateway down");
			}
			delivered.push(id);
			return { engaged: true, turnId: "turn-1" };
		},
	};
	const gateway = gatewayWithDiscord(
		{
			channels: {
				fetch: async (id: string) => {
					if (id === "channel-1") return parent;
					return id === triggerId ? thread : undefined;
				},
			},
		},
		client,
		cursorPath,
	);
	const handler = createDiscordMessageCreateHandler(gateway, {
		getBotUser: () => bot,
		channels: { "channel-1": {} },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	const originalError = console.error;
	const originalWarn = console.warn;
	console.error = () => {};
	console.warn = () => {};
	try {
		handler(trigger);
		await rootSendAttempted;
		await settle(20);
		reconnectClient(gateway, client);
		await gateway.recoverMissedMessages();
		gateway.cancelRecoveryRetry();
		handler(child);
		await settle(30);
		// The denied history fetch did not prove the root absent: the child stays held.
		expect(delivered).toEqual([]);
		historyReadable = true;
		rootFails = false;
		await gateway.recoverMissedMessages();
		for (let attempt = 0; attempt < 200 && delivered.length < 2; attempt++) await Bun.sleep(5);
		expect(delivered).toEqual([triggerId, childId]);
	} finally {
		console.error = originalError;
		console.warn = originalWarn;
	}
});

test("quarantining an unreadable parent releases root barriers and preserves late-root duplicates", async () => {
	const cursorPath = join(home, "message-create-thread-barrier-quarantined-parent", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const childId = snowflakeFromTimestamp(now - 30_000);
	const followupId = snowflakeFromTimestamp(now - 20_000);
	const lateChildId = snowflakeFromTimestamp(now - 5_000);
	const trigger = Object.assign(joinRaceTrigger(triggerId), { createdTimestamp: now - 60_001 });
	const threadMessage = (id: string, content: string, timestamp: number) =>
		Object.assign(
			message(id, {
				content,
				author: { id: "human-1" },
				channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
				mentions: { has: (user: unknown) => user === bot },
			}),
			{ createdTimestamp: timestamp },
		);
	const child = threadMessage(childId, `ping <@${bot.id}> child`, now - 30_000);
	const followup = threadMessage(followupId, `ping <@${bot.id}> follow-up`, now - 20_000);
	const lateChild = threadMessage(lateChildId, `ping <@${bot.id}> late child`, now - 5_000);
	const thread = Object.assign(fakeChannel([child, followup, lateChild]), { id: triggerId, parentId: "channel-1" });
	const forbidden = Object.assign(new Error("Missing Access"), { code: 50_001 });
	let parentHistoryReadable = false;
	let threadsDiscoverable = false;
	const parent = fakeChannel([trigger]);
	const originalParentFetch = parent.messages.fetch;
	parent.messages.fetch = async (options) => {
		if (!parentHistoryReadable) throw forbidden;
		return originalParentFetch(options);
	};
	Object.defineProperty(parent, "threads", {
		configurable: true,
		get: () =>
			threadsDiscoverable
				? {
						fetchActive: async () => ({ threads: [thread] }),
						fetchArchived: async () => ({ threads: [], hasMore: false }),
					}
				: undefined,
	});
	let rootAttempted!: () => void;
	const rootSendAttempted = new Promise<void>((resolve) => {
		rootAttempted = resolve;
	});
	let rootFails = true;
	const delivered: string[] = [];
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			const id = (params as ChatSendParamsLite).messageId as string;
			if (id === triggerId && rootFails) {
				rootAttempted();
				throw new Error("gateway down");
			}
			delivered.push(id);
			return { engaged: true, turnId: "turn-1" };
		},
	};
	const gateway = gatewayWithDiscord(
		{
			channels: {
				fetch: async (id: string) => {
					if (id === "channel-1") return parent;
					return id === triggerId ? thread : undefined;
				},
			},
		},
		client,
		cursorPath,
	);
	const handler = createDiscordMessageCreateHandler(gateway, {
		getBotUser: () => bot,
		channels: { "channel-1": {} },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	const originalError = console.error;
	const originalWarn = console.warn;
	console.error = () => {};
	console.warn = () => {};
	try {
		handler(trigger);
		await rootSendAttempted;
		await settle(20);
		reconnectClient(gateway, client);
		handler(child);
		handler(followup);
		await settle(30);
		// Before the quarantine threshold, the unreadable parent still visits recovery:
		// the live child and the message queued behind it stay behind the root barrier.
		expect(delivered).toEqual([]);
		await gateway.recoverMissedMessages();
		gateway.cancelRecoveryRetry();
		await gateway.recoverMissedMessages();
		gateway.cancelRecoveryRetry();
		await settle(20);
		expect(delivered).toEqual([]);
		// The third unreadable pass quarantines the target. Recovery has given up on
		// retrying it, so the barrier must release and OrderedIngress must drain.
		await gateway.recoverMissedMessages();
		gateway.cancelRecoveryRetry();
		for (let attempt = 0; attempt < 200 && delivered.length < 2; attempt++) await Bun.sleep(5);
		expect(delivered).toEqual([childId, followupId]);
		// New live messages in the quarantined channel's thread also proceed.
		handler(lateChild);
		for (let attempt = 0; attempt < 200 && delivered.length < 3; attempt++) await Bun.sleep(5);
		expect(delivered).toEqual([childId, followupId, lateChildId]);
		// Once the parent is readable again, the late root is delivered exactly once
		// after the replies that already went out, and recovery does not resend them.
		parentHistoryReadable = true;
		rootFails = false;
		threadsDiscoverable = true;
		await gateway.recoverMissedMessages();
		gateway.cancelRecoveryRetry();
		await settle(30);
		expect(delivered).toEqual([childId, followupId, lateChildId, triggerId]);
		await gateway.recoverMissedMessages();
		gateway.cancelRecoveryRetry();
		await settle(30);
		expect(delivered).toEqual([childId, followupId, lateChildId, triggerId]);
	} finally {
		console.error = originalError;
		console.warn = originalWarn;
	}
});

test("an already quarantined channel releases a new root failure's barrier", async () => {
	const cursorPath = join(home, "message-create-thread-barrier-already-quarantined", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 30_000);
	const replyId = snowflakeFromTimestamp(now - 10_000);
	const trigger = Object.assign(joinRaceTrigger(triggerId), { createdTimestamp: now - 30_001 });
	const reply = Object.assign(
		message(replyId, {
			content: `ping <@${bot.id}> reply`,
			author: { id: "human-1" },
			channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
			mentions: { has: (user: unknown) => user === bot },
		}),
		{ createdTimestamp: now - 10_000 },
	);
	const thread = Object.assign(fakeChannel([]), { id: triggerId, parentId: "channel-1" });
	const forbidden = Object.assign(new Error("Missing Access"), { code: 50_001 });
	const parent = fakeChannel([]);
	parent.messages.fetch = async () => {
		throw forbidden;
	};
	let rootAttempted!: () => void;
	const rootSendAttempted = new Promise<void>((resolve) => {
		rootAttempted = resolve;
	});
	const delivered: string[] = [];
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			const id = (params as ChatSendParamsLite).messageId as string;
			if (id === triggerId) {
				rootAttempted();
				throw new Error("gateway down");
			}
			delivered.push(id);
			return { engaged: true, turnId: "turn-1" };
		},
	};
	const gateway = gatewayWithDiscord(
		{
			channels: {
				fetch: async (id: string) => {
					if (id === "channel-1") return parent;
					return id === triggerId ? thread : undefined;
				},
			},
		},
		client,
		cursorPath,
	);
	const handler = createDiscordMessageCreateHandler(gateway, {
		getBotUser: () => bot,
		channels: { "channel-1": {} },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	const originalError = console.error;
	const originalWarn = console.warn;
	console.error = () => {};
	console.warn = () => {};
	try {
		for (let pass = 0; pass < 3; pass++) {
			await gateway.recoverMissedMessages();
			gateway.cancelRecoveryRetry();
		}
		expect(gateway.recoveryRetryPending).toBe(false);
		handler(trigger);
		await rootSendAttempted;
		await settle(20);
		reconnectClient(gateway, client);
		handler(reply);
		for (let attempt = 0; attempt < 200 && delivered.length < 1; attempt++) await Bun.sleep(5);
		expect(delivered).toEqual([replyId]);
	} finally {
		console.error = originalError;
		console.warn = originalWarn;
	}
});

test("recovery does not join a live child blocked on a root barrier when parent history is unreadable", async () => {
	const cursorPath = join(home, "message-create-thread-barrier-blocked-live-child", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const childId = snowflakeFromTimestamp(now - 30_000);
	const trigger = Object.assign(joinRaceTrigger(triggerId), { createdTimestamp: now - 60_001 });
	const child = Object.assign(
		message(childId, {
			content: `ping <@${bot.id}> child`,
			author: { id: "human-1" },
			channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
			mentions: { has: (user: unknown) => user === bot },
		}),
		{ createdTimestamp: now - 30_000 },
	);
	const thread = Object.assign(fakeChannel([child]), { id: triggerId, parentId: "channel-1" });
	const parent = Object.assign(fakeChannel([trigger]), {
		threads: {
			fetchActive: async () => ({ threads: [thread] }),
			fetchArchived: async () => ({ threads: [], hasMore: false }),
		},
	});
	let parentHistoryReadable = false;
	const originalParentFetch = parent.messages.fetch;
	parent.messages.fetch = async (options) => {
		if (!parentHistoryReadable) throw new Error("temporary history outage");
		return originalParentFetch(options);
	};
	let rootAttempted!: () => void;
	const rootSendAttempted = new Promise<void>((resolve) => {
		rootAttempted = resolve;
	});
	let rootFails = true;
	const delivered: string[] = [];
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			const id = (params as ChatSendParamsLite).messageId as string;
			if (id === triggerId && rootFails) {
				rootAttempted();
				throw new Error("gateway down");
			}
			delivered.push(id);
			return { engaged: true, turnId: "turn-1" };
		},
	};
	const gateway = gatewayWithDiscord(
		{
			channels: {
				fetch: async (id: string) => {
					if (id === "channel-1") return parent;
					return id === triggerId ? thread : undefined;
				},
			},
		},
		client,
		cursorPath,
	);
	const handler = createDiscordMessageCreateHandler(gateway, {
		getBotUser: () => bot,
		channels: { "channel-1": {} },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	const originalError = console.error;
	const originalWarn = console.warn;
	console.error = () => {};
	console.warn = () => {};
	try {
		handler(trigger);
		await rootSendAttempted;
		await settle(20);
		reconnectClient(gateway, client);
		handler(child);
		await settle(30);
		expect(delivered).toEqual([]);
		// While the parent history is unreadable, recovery discovers the thread but
		// the live child is blocked on the root barrier; the pass must still finish.
		const outcome = await Promise.race([
			gateway.recoverMissedMessages().then(() => "completed" as const),
			Bun.sleep(1_000).then(() => "stalled" as const),
		]);
		expect(outcome).toBe("completed");
		gateway.cancelRecoveryRetry();
		expect(delivered).toEqual([]);
		parentHistoryReadable = true;
		rootFails = false;
		await gateway.recoverMissedMessages();
		for (let attempt = 0; attempt < 200 && delivered.length < 2; attempt++) await Bun.sleep(5);
		expect(delivered).toEqual([triggerId, childId]);
	} finally {
		console.error = originalError;
		console.warn = originalWarn;
	}
});

test("recovery registers the root barrier before awaiting image preparation", async () => {
	const cursorPath = join(home, "message-create-thread-barrier-recovery-prep", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const childId = snowflakeFromTimestamp(now - 30_000);
	const trigger = Object.assign(joinRaceTrigger(triggerId), { createdTimestamp: now - 60_001 });
	const child = Object.assign(
		message(childId, {
			content: `ping <@${bot.id}> child`,
			author: { id: "human-1" },
			channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
			mentions: { has: (user: unknown) => user === bot },
		}),
		{ createdTimestamp: now - 30_000 },
	);
	const thread = Object.assign(fakeChannel([]), { id: triggerId, parentId: "channel-1" });
	const parent = fakeChannel([trigger]);
	let recoveryPrepareStarted!: () => void;
	const recoveryPrepareStart = new Promise<void>((resolve) => {
		recoveryPrepareStarted = resolve;
	});
	let releaseRecoveryPrepare!: () => void;
	const recoveryPrepareGate = new Promise<void>((resolve) => {
		releaseRecoveryPrepare = resolve;
	});
	let heldRecoveryPrepare = false;
	const delivered: string[] = [];
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			delivered.push((params as ChatSendParamsLite).messageId as string);
			return { engaged: true, turnId: "turn-1" };
		},
	};
	const gateway = gatewayWithDiscord(
		{
			channels: {
				fetch: async (id: string) => {
					if (id === "channel-1") return parent;
					return id === triggerId ? thread : undefined;
				},
			},
		},
		client,
		cursorPath,
		{ "channel-1": {} },
		() => bot,
		async () => {
			if (!heldRecoveryPrepare) {
				heldRecoveryPrepare = true;
				recoveryPrepareStarted();
				await recoveryPrepareGate;
			}
			return { images: [] };
		},
	);
	const handler = createDiscordMessageCreateHandler(gateway, {
		getBotUser: () => bot,
		channels: { "channel-1": {} },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	const originalError = console.error;
	console.error = () => {};
	const recovery = gateway.recoverMissedMessages();
	try {
		await recoveryPrepareStart;
		handler(child);
		await settle(30);
		expect(delivered).toEqual([]);
		releaseRecoveryPrepare();
		await recovery;
		for (let attempt = 0; attempt < 200 && delivered.length < 2; attempt++) await Bun.sleep(5);
		expect(delivered).toEqual([triggerId, childId]);
	} finally {
		releaseRecoveryPrepare();
		await recovery;
		console.error = originalError;
	}
});

test("a gateway-discovered pending root in an unconfigured channel holds its barrier until the retry delivers it", async () => {
	const cursorPath = join(home, "gateway-root-unconfigured-retry", "recovery-cursor.json");
	const now = Date.now();
	const rootId = snowflakeFromTimestamp(now - 60_000);
	const childId = snowflakeFromTimestamp(now - 30_000);
	const parentMessages: DiscordInboundMessage[] = [];
	const delivered: string[] = [];
	let rootFails = true;
	const fixture = gatewayDiscoveredRootFixture({
		cursorPath,
		channelId: "channel-2",
		rootId,
		childId,
		now,
		parentMessages,
		delivered,
		pendingRoots: () => [{ messageId: rootId, channelId: "channel-2" }],
		rootError: () => (rootFails ? new Error("gateway temporarily unavailable") : undefined),
	});
	parentMessages.push(fixture.root);
	const originalError = console.error;
	console.error = () => {};
	try {
		await fixture.gateway.recoverMissedMessages();
		fixture.gateway.cancelRecoveryRetry();
		expect(delivered).toEqual([]);
		fixture.handler(fixture.child);
		await settle(30);
		expect(delivered).toEqual([]);
		rootFails = false;
		await fixture.gateway.recoverMissedMessages();
		for (let attempt = 0; attempt < 200 && delivered.length < 2; attempt++) await Bun.sleep(5);
		expect(delivered).toEqual([rootId, childId]);
	} finally {
		fixture.gateway.cancelRecoveryRetry();
		console.error = originalError;
	}
});

test("a gateway-discovered root absent from the next complete query releases its barrier", async () => {
	const cursorPath = join(home, "gateway-root-unconfigured-absent", "recovery-cursor.json");
	const now = Date.now();
	const rootId = snowflakeFromTimestamp(now - 60_000);
	const childId = snowflakeFromTimestamp(now - 30_000);
	const parentMessages: DiscordInboundMessage[] = [];
	const delivered: string[] = [];
	let reported = true;
	const fixture = gatewayDiscoveredRootFixture({
		cursorPath,
		channelId: "channel-2",
		rootId,
		childId,
		now,
		parentMessages,
		delivered,
		pendingRoots: () => (reported ? [{ messageId: rootId, channelId: "channel-2" }] : []),
		rootError: () => new Error("gateway temporarily unavailable"),
	});
	parentMessages.push(fixture.root);
	const originalError = console.error;
	console.error = () => {};
	try {
		await fixture.gateway.recoverMissedMessages();
		fixture.gateway.cancelRecoveryRetry();
		fixture.handler(fixture.child);
		await settle(30);
		expect(delivered).toEqual([]);
		reported = false;
		await fixture.gateway.recoverMissedMessages();
		for (let attempt = 0; attempt < 200 && delivered.length < 1; attempt++) await Bun.sleep(5);
		expect(delivered).toEqual([childId]);
	} finally {
		fixture.gateway.cancelRecoveryRetry();
		console.error = originalError;
	}
});

test("a gateway-discovered root in a quarantined channel does not strand a live child", async () => {
	const cursorPath = join(home, "gateway-root-unconfigured-quarantined", "recovery-cursor.json");
	const now = Date.now();
	const rootId = snowflakeFromTimestamp(now - 60_000);
	const childId = snowflakeFromTimestamp(now - 30_000);
	const parentMessages: DiscordInboundMessage[] = [];
	const delivered: string[] = [];
	const forbidden = Object.assign(new Error("Missing Access"), { code: 50_001 });
	const fixture = gatewayDiscoveredRootFixture({
		cursorPath,
		channelId: "channel-2",
		rootId,
		childId,
		now,
		parentMessages,
		delivered,
		pendingRoots: () => [{ messageId: rootId, channelId: "channel-2" }],
		channelError: () => forbidden,
	});
	parentMessages.push(fixture.root);
	const originalError = console.error;
	const originalWarn = console.warn;
	console.error = () => {};
	console.warn = () => {};
	try {
		for (let pass = 0; pass < 4; pass++) {
			await fixture.gateway.recoverMissedMessages();
			fixture.gateway.cancelRecoveryRetry();
		}
		fixture.handler(fixture.child);
		for (let attempt = 0; attempt < 200 && delivered.length < 1; attempt++) await Bun.sleep(5);
		expect(delivered).toEqual([childId]);
	} finally {
		fixture.gateway.cancelRecoveryRetry();
		console.error = originalError;
		console.warn = originalWarn;
	}
});

for (const mode of ["deleted", "terminal"] as const) {
	test(`a gateway-discovered root in an unconfigured channel releases its barrier when the root is ${mode}`, async () => {
		const cursorPath = join(home, `gateway-root-unconfigured-${mode}`, "recovery-cursor.json");
		const now = Date.now();
		const rootId = snowflakeFromTimestamp(now - 60_000);
		const childId = snowflakeFromTimestamp(now - 30_000);
		const parentMessages: DiscordInboundMessage[] = [];
		const delivered: string[] = [];
		let failure = new Error("gateway temporarily unavailable");
		const fixture = gatewayDiscoveredRootFixture({
			cursorPath,
			channelId: "channel-2",
			rootId,
			childId,
			now,
			parentMessages,
			delivered,
			pendingRoots: () => [{ messageId: rootId, channelId: "channel-2" }],
			rootError: () => failure,
		});
		parentMessages.push(fixture.root);
		const originalError = console.error;
		console.error = () => {};
		try {
			await fixture.gateway.recoverMissedMessages();
			fixture.gateway.cancelRecoveryRetry();
			fixture.handler(fixture.child);
			await settle(30);
			expect(delivered).toEqual([]);
			if (mode === "deleted") parentMessages.length = 0;
			else failure = new Error("payload too large");
			await fixture.gateway.recoverMissedMessages();
			for (let attempt = 0; attempt < 200 && delivered.length < 1; attempt++) await Bun.sleep(5);
			expect(delivered).toEqual([childId]);
		} finally {
			fixture.gateway.cancelRecoveryRetry();
			console.error = originalError;
		}
	});
}

test("a failed live root in an unconfigured channel not reported by the gateway releases its barrier", async () => {
	const cursorPath = join(home, "gateway-root-unconfigured-undiscovered", "recovery-cursor.json");
	const now = Date.now();
	const rootId = snowflakeFromTimestamp(now - 60_000);
	const childId = snowflakeFromTimestamp(now - 30_000);
	const parentMessages: DiscordInboundMessage[] = [];
	const delivered: string[] = [];
	let rootAttempted!: () => void;
	const rootSendAttempted = new Promise<void>((resolve) => {
		rootAttempted = resolve;
	});
	const fixture = gatewayDiscoveredRootFixture({
		cursorPath,
		channelId: "channel-2",
		rootId,
		childId,
		now,
		parentMessages,
		delivered,
		pendingRoots: () => [],
		rootError: () => new ProtocolError("verb_failed", "gateway temporarily unavailable"),
		onRootAttempt: () => rootAttempted(),
	});
	parentMessages.push(fixture.root);
	const originalError = console.error;
	console.error = () => {};
	try {
		await fixture.gateway.recoverMissedMessages();
		fixture.gateway.cancelRecoveryRetry();
		fixture.handler(fixture.root);
		await rootSendAttempted;
		await settle(20);
		fixture.handler(fixture.child);
		for (let attempt = 0; attempt < 200 && delivered.length < 1; attempt++) await Bun.sleep(5);
		expect(delivered).toEqual([childId]);
	} finally {
		fixture.gateway.cancelRecoveryRetry();
		console.error = originalError;
	}
});

for (const withImages of [false, true]) {
	test(`oversized Korean joined-thread history keeps the newest fitting entries${withImages ? " with prepared images" : ""}`, async () => {
		const cursorPath = join(home, `joined-thread-oversized-${withImages ? "images" : "text"}`, "recovery-cursor.json");
		const now = Date.now();
		const triggerId = snowflakeFromTimestamp(now - 200_000);
		const trigger = joinRaceTrigger(triggerId);
		const body = "가".repeat(4_000);
		const replies = Array.from({ length: 200 }, (_, index) => {
			const at = now - 100_000 + index;
			return Object.assign(nonEngagingReply(snowflakeFromTimestamp(at), `${body}${index}`, triggerId), {
				createdTimestamp: at,
			});
		});
		const thread = Object.assign(fakeChannel(replies), { id: triggerId, parentId: "channel-1" });
		const { gateway, attempts } = framedGateway(thread, cursorPath);
		const engagement = decideInbound(trigger, bot, undefined);
		if (!engagement) throw new Error("expected mention engagement");
		const origin = await gateway.prepareThreadOrigin(trigger, engagement, channelOrigin);
		const images = withImages ? [{ data: "A".repeat(150_000), mimeType: "image/jpeg" as const }] : undefined;
		const sent = await gateway.requestInboundResult(
			triggerId,
			origin,
			trigger.content,
			engagement,
			undefined,
			undefined,
			undefined,
			images,
		);
		expect(sent.verdict).toBe("acked");
		expect(attempts).toHaveLength(1);
		const params = attempts[0] as ChatSendParamsLite & Record<string, unknown>;
		expect(params.messageId).toBe(triggerId);
		if (withImages) expect(params.images).toEqual(images);
		else expect(params.images).toBeUndefined();
		const history = params.history ?? [];
		const allIds = replies.map((reply) => reply.id).sort((a, b) => (BigInt(a) < BigInt(b) ? -1 : 1));
		expect(history.length).toBeGreaterThan(0);
		expect(history.length).toBeLessThan(RECOVERY_PAGE_LIMIT);
		expect(history.map((entry) => entry.messageId)).toEqual(allIds.slice(-history.length));
		expect(() => framedChatSend(params)).not.toThrow();
		const olderIndex = allIds.length - history.length - 1;
		const olderBody = replies[olderIndex]?.content ?? "";
		const olderEntry = {
			messageId: allIds[olderIndex] as string,
			authorId: "helper-bot",
			authorIsBot: true,
			body: olderBody,
			receivedAt: new Date(now - 100_000 + olderIndex).toISOString(),
		};
		expect(Buffer.byteLength(framedChatSend(params), "utf8")).toBeLessThanOrEqual(MAX_FRAME_BYTES + 1);
		expect(() => framedChatSend({ ...params, history: [olderEntry, ...history] })).toThrow();
	});
}

test("a thread longer than the page bound puts the newest replies in the snapshot in order", async () => {
	const cursorPath = join(home, "joined-thread-newest-page", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 700_000);
	const trigger = joinRaceTrigger(triggerId);
	const replies = Array.from({ length: 550 }, (_, index) => {
		const at = now - 600_000 + index;
		return Object.assign(nonEngagingReply(snowflakeFromTimestamp(at), `reply ${index}`, triggerId), {
			createdTimestamp: at,
		});
	});
	const thread = Object.assign(fakeChannel(replies), { id: triggerId, parentId: "channel-1" });
	const { gateway, attempts } = framedGateway(thread, cursorPath);
	const engagement = decideInbound(trigger, bot, undefined);
	if (!engagement) throw new Error("expected mention engagement");
	const origin = await gateway.prepareThreadOrigin(trigger, engagement, channelOrigin);
	const sent = await gateway.requestInboundResult(triggerId, origin, trigger.content, engagement);
	expect(sent.verdict).toBe("acked");
	expect(attempts).toHaveLength(1);
	const history = attempts[0]?.history ?? [];
	expect(history.map((entry) => entry.messageId)).toEqual(replies.slice(-RECOVERY_PAGE_LIMIT).map((reply) => reply.id));
});

test("a trigger that leaves no room for joined-thread history is still sent without it", async () => {
	const cursorPath = join(home, "joined-thread-no-room", "recovery-cursor.json");
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 200_000);
	const triggerText = `<@${bot.id}> ${"가".repeat(200_000)}`;
	const trigger = joinRaceTrigger(triggerId, triggerText);
	const reply = Object.assign(
		nonEngagingReply(snowflakeFromTimestamp(now - 100_000), "나".repeat(200_000), triggerId),
		{ createdTimestamp: now - 100_000 },
	);
	const thread = Object.assign(fakeChannel([reply]), { id: triggerId, parentId: "channel-1" });
	const { gateway, attempts } = framedGateway(thread, cursorPath);
	const engagement = decideInbound(trigger, bot, undefined);
	if (!engagement) throw new Error("expected mention engagement");
	const errors: string[] = [];
	const originalError = console.error;
	console.error = (...args: unknown[]) => void errors.push(args.map(String).join(" "));
	try {
		const origin = await gateway.prepareThreadOrigin(trigger, engagement, channelOrigin);
		const sent = await gateway.requestInboundResult(triggerId, origin, trigger.content, engagement);
		expect(sent.verdict).toBe("acked");
	} finally {
		console.error = originalError;
	}
	expect(attempts).toHaveLength(1);
	expect(attempts[0]?.messageId).toBe(triggerId);
	expect(attempts[0]?.history).toBeUndefined();
	expect(errors.some((line) => line.includes("sending trigger without history"))).toBe(true);
});

test("thread rename runs once when live and recovery share the same message id", async () => {
	const cursorPath = join(home, "thread-rename-once", "recovery-cursor.json");
	const gateway = wiredGateway(fakeChannel([]), { request: async () => ({ engaged: false }) }, cursorPath);
	const bare = message("bare-1", { content: "<@123>" });
	(bare as unknown as { startThread: (options: { name: string }) => Promise<{ id: string }> }).startThread =
		async () => ({
			id: "thread-unnamed-1",
		});
	const bareEngagement = decideInbound(bare, bot, undefined);
	if (!bareEngagement) throw new Error("expected mention engagement");
	const opened = await gateway.prepareThreadOrigin(bare, bareEngagement, channelOrigin);
	expect(opened.kind).toBe("thread");
	const renames: string[] = [];
	const followUp = message("follow-up-1", {
		content: "new title",
		channel: {
			id: "thread-unnamed-1",
			name: "thread",
			setName: async (name: string) => void renames.push(name),
		} as never,
	});
	const threadOrigin = {
		platform: "discord",
		kind: "thread",
		conversationId: "thread-unnamed-1",
		parentId: "channel-1",
	} as const;
	const followUpEngagement = decideInbound(followUp, bot, undefined);
	if (!followUpEngagement) throw new Error("expected engagement");
	await Promise.all([
		gateway.prepareThreadOrigin(followUp, followUpEngagement, threadOrigin),
		gateway.prepareThreadOrigin(followUp, followUpEngagement, threadOrigin),
	]);
	await settle();
	expect(renames).toEqual(["new title"]);
});

test("restart recovery skips prior-process acknowledged images before preparation", async () => {
	const cursorPath = join(home, "restart-acknowledged-images", "recovery-cursor.json");
	const base = Date.now() - 60 * 60 * 1000;
	const acked = Array.from({ length: 8 }, (_, index) =>
		message(snowflakeFromTimestamp(base + index * 1_000), {
			attachments: [{ name: "photo.png", contentType: "image/png", url: `https://cdn.discordapp.com/old-${index}` }],
		}),
	);
	const fresh = message(snowflakeFromTimestamp(base + 9_000), {
		attachments: [{ name: "new.png", contentType: "image/png", url: "https://cdn.discordapp.com/new" }],
	});
	const makePreparer = () => {
		const budget = new ImagePreparationBudget();
		let downloads = 0;
		let prepares = 0;
		const basePreparer = createDiscordImagePreparer(budget);
		const ports = {
			download: async () => {
				downloads++;
				return Uint8Array.of(1);
			},
			prepare: async () => ({ images: [{ data: "AQ==", mimeType: "image/jpeg" as const }] }),
		};
		const prepareImages = (inbound: Parameters<typeof basePreparer>[0]) => {
			prepares++;
			return basePreparer(inbound, ports);
		};
		return { prepareImages, downloads: () => downloads, prepares: () => prepares };
	};
	const previous = makePreparer();
	const liveSends: string[] = [];
	const gateway = wiredGateway(
		fakeChannel([]),
		{
			request: async (verb, params) => {
				if (verb === "chat.send") liveSends.push((params as { messageId: string }).messageId);
				return { engaged: false };
			},
		},
		cursorPath,
		undefined,
		() => bot,
		previous.prepareImages,
	);
	for (const item of acked) {
		const engagement = decideInbound(item, bot, undefined);
		if (!engagement) throw new Error("expected engagement");
		const sent = await gateway.requestPrepared(
			item.id,
			async () => {
				const prepared = await previous.prepareImages(item);
				return gateway.requestInboundResult(
					item.id,
					channelOrigin,
					item.content,
					engagement,
					undefined,
					undefined,
					undefined,
					prepared.images,
				);
			},
			true,
		);
		expect(sent.verdict).toBe("acked");
	}
	await gateway.cursorsFlushed;
	expect(previous.prepares()).toBe(8);
	expect(previous.downloads()).toBe(8);
	expect(liveSends).toEqual(acked.map((item) => item.id));
	const afterLive = await loadRecoveryCursors(cursorPath);
	expect(afterLive.recoveredThrough["channel-1"]).toBeUndefined();
	expect(afterLive.acknowledged[acked[0].id]).toBeDefined();
	// The head version records the database identity on connect; persist it here so the
	// restart fixture represents same-database acknowledgements rather than a legacy cursor.
	await saveRecoveryCursors(cursorPath, { ...afterLive, gatewayDbIdentity: "test-db" });
	// New process: in-memory gate and pending map are empty, only durable state survives.
	const restart = makePreparer();
	const recoveredSends: string[] = [];
	const restarted = wiredGateway(
		fakeChannel([...acked, fresh]),
		{
			request: async (verb, params) => {
				if (verb === "chat.send") recoveredSends.push((params as { messageId: string }).messageId);
				return { engaged: false };
			},
		},
		cursorPath,
		undefined,
		() => bot,
		restart.prepareImages,
	);
	await restarted.recoverMissedMessages();
	expect(restart.prepares()).toBe(1);
	expect(restart.downloads()).toBe(1);
	expect(recoveredSends).toEqual([fresh.id]);
	expect((await loadRecoveryCursors(cursorPath)).recoveredThrough["channel-1"]).toBe(fresh.id);
});

test("recovered image resize notice is sent only for a fresh engaged acknowledgement", async () => {
	const cursorPath = join(home, "image-notice", "recovery-cursor.json");
	const inbound = message(snowflakeFromTimestamp(Date.now() - 60_000), {
		content: "look",
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo?sig=secret" }],
	});
	const visibleNotices: unknown[] = [];
	(inbound as unknown as { channel: { send: (payload: unknown) => Promise<void> } }).channel.send = async (payload) => {
		visibleNotices.push(payload);
	};
	const requests: Array<{ verb: string; params?: unknown }> = [];
	const gateway = wiredGateway(
		fakeChannel([inbound]),
		{
			request: async (verb, params) => {
				requests.push({ verb, params });
				return { engaged: true, turnId: "turn-image-accepted" };
			},
		},
		cursorPath,
		undefined,
		() => bot,
		async () => ({ images: [{ data: "AQ==", mimeType: "image/jpeg" }], notice: "Images resized/compressed." }),
	);
	await gateway.recoverMissedMessages();
	const send = requests.find((request) => request.verb === "chat.send");
	expect(send?.params).toMatchObject({
		images: [{ data: "AQ==", mimeType: "image/jpeg" }],
		text: "look\n[image · photo.png]",
	});
	expect((send?.params as { text: string }).text).not.toContain("Image processing:");
	// Image notice was removed in PR #832; no notice is expected
	expect(visibleNotices).toEqual([]);
	expect(await gateway.requestRecovered(inbound.id, channelOrigin, "look", { mentioned: true } as never)).toEqual({
		verdict: "duplicate",
	});
	expect(visibleNotices).toHaveLength(0);
});

test("unsupported images and ordinary attachments reach chat.send as captioned text", async () => {
	const cursorPath = join(home, "unsupported-image-text", "recovery-cursor.json");
	const inbound = message(snowflakeFromTimestamp(Date.now() - 60_000), {
		content: "look at these",
		attachments: [
			{
				name: "animation.gif",
				contentType: "image/gif",
				url: "https://cdn.discordapp.com/animation.gif?sig=gif-secret",
			},
			{
				name: "notes.txt",
				contentType: "text/plain",
				url: "https://cdn.discordapp.com/notes.txt?sig=file-secret",
			},
		],
	});
	const requests: Array<{ verb: string; params?: unknown }> = [];
	const gateway = wiredGateway(
		fakeChannel([inbound]),
		{
			request: async (verb, params) => {
				requests.push({ verb, params });
				return { engaged: true, turnId: "turn-text-attachments" };
			},
		},
		cursorPath,
	);
	await gateway.recoverMissedMessages();
	const send = requests.find((request) => request.verb === "chat.send");
	expect(send?.params).toMatchObject({
		text: [
			"look at these",
			"[image · animation.gif · https://cdn.discordapp.com/animation.gif?sig=gif-secret]",
			"[file · notes.txt · https://cdn.discordapp.com/notes.txt?sig=file-secret]",
		].join("\n"),
	});
	expect(send?.params).not.toHaveProperty("images");
});

test("a duplicate backfill acknowledgement with a null turn id does not repeat its notice", async () => {
	const cursorPath = join(home, "image-notice-duplicate", "recovery-cursor.json");
	const priorWatermark = snowflakeFromTimestamp(Date.now() - 2 * 24 * 60 * 60 * 1000);
	const inbound = message(snowflakeFromTimestamp(Date.now() - 60_000), {
		content: "look",
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo?sig=secret" }],
	});
	await saveRecoveryCursors(cursorPath, cursorState({ "channel-1": priorWatermark }));
	const visibleNotices: unknown[] = [];
	(inbound as unknown as { channel: { send: (payload: unknown) => Promise<void> } }).channel.send = async (payload) => {
		visibleNotices.push(payload);
	};
	const gateway = wiredGateway(
		fakeChannel([inbound]),
		{
			request: async () => ({ engaged: true, turnId: null }),
		},
		cursorPath,
		undefined,
		() => bot,
		async () => ({ images: [{ data: "AQ==", mimeType: "image/jpeg" }], notice: "Images resized/compressed." }),
	);
	await gateway.recoverMissedMessages();
	expect(visibleNotices).toEqual([]);
});

test("a declined recovered image does not post its resize notice", async () => {
	const cursorPath = join(home, "image-notice-declined", "recovery-cursor.json");
	const inbound = message(snowflakeFromTimestamp(Date.now() - 60_000), {
		content: "look",
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo" }],
	});
	const visibleNotices: unknown[] = [];
	(inbound as unknown as { channel: { send: (payload: unknown) => Promise<void> } }).channel.send = async (payload) => {
		visibleNotices.push(payload);
	};
	const gateway = wiredGateway(
		fakeChannel([inbound]),
		{ request: async () => ({ engaged: false }) },
		cursorPath,
		undefined,
		() => bot,
		async () => ({ images: [{ data: "AQ==", mimeType: "image/jpeg" }], notice: "Images resized/compressed." }),
	);
	await gateway.recoverMissedMessages();
	expect(visibleNotices).toEqual([]);
});

test("an edit that removes a prior image is rejected instead of retaining its old native bytes", () => {
	const before = {
		content: "look",
		attachments: [{ name: "old.png", contentType: "image/png", url: "https://cdn.discordapp.com/old" }],
		partial: false,
	};
	const after = message("edit-image-removal", {
		content: "look, edited",
		editedTimestamp: Date.now(),
		attachments: [],
	});
	expect(describeMessageEdit(after, bot, { "channel-1": { engagement: "open" } }, before)).toBeUndefined();
	const replacement = message("edit-image-replacement", {
		content: "look, edited",
		editedTimestamp: Date.now(),
		attachments: [{ name: "new.png", contentType: "image/png", url: "https://cdn.discordapp.com/new" }],
	});
	expect(describeMessageEdit(replacement, bot, { "channel-1": { engagement: "open" } })).toBeUndefined();
});

test("dead-letter recording is idempotent per message id", async () => {
	const entry = {
		messageId: "42",
		conversationId: "channel-1",
		classification: "terminal-message",
		attempts: 3,
		at: new Date().toISOString(),
		summary: "content too long",
	} as const;
	const once = recordDeadLetter(cursorState({}), entry);
	const twice = recordDeadLetter(once, { ...entry, at: new Date().toISOString() });
	expect(twice).toBe(once);
	expect(twice.deadLetters).toHaveLength(1);
	expect(twice.deadLetterDigest["channel-1"].count).toBe(1);
});

test("a replayed discard after a crash does not double-count the dead letter", async () => {
	const cursorPath = join(home, "replay-discard", "recovery-cursor.json");
	const base = Date.now() - 60 * 60 * 1000;
	const oversized = message(snowflakeFromTimestamp(base), { content: "oversized payload" });
	const good = message(snowflakeFromTimestamp(base + 1_000));
	const client = {
		request: async (_verb: string, params?: unknown) => {
			if ((params as { messageId: string }).messageId === oversized.id) {
				throw Object.assign(new Error("content too long"), { code: "payload_too_large" });
			}
			return {};
		},
	};
	await wiredGateway(fakeChannel([oversized, good]), client, cursorPath).recoverMissedMessages();
	await settle();
	const afterCrash = await loadRecoveryCursors(cursorPath);
	expect(afterCrash.deadLetters).toHaveLength(1);
	// "Crash" before the watermark advanced: rewind the cursor and replay the same window.
	await saveRecoveryCursors(cursorPath, { ...afterCrash, recoveredThrough: {} });
	await wiredGateway(fakeChannel([oversized, good]), client, cursorPath).recoverMissedMessages();
	await settle();
	const replayed = await loadRecoveryCursors(cursorPath);
	expect(replayed.deadLetters).toHaveLength(1);
	expect(replayed.deadLetterDigest["channel-1"].count).toBe(1);
});

const channelOrigin1 = { platform: "discord", kind: "channel", conversationId: "channel-1" } as const;

test("a duplicate from an already-acked id never authorizes a discard", async () => {
	const cursorPath = join(home, "duplicate-evidence", "recovery-cursor.json");
	const base = Date.now() - 60 * 60 * 1000;
	const all = Array.from({ length: 5 }, (_, index) => message(snowflakeFromTimestamp(base + index * 1_000)));
	const sends: string[] = [];
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			const id = (params as { messageId: string }).messageId;
			sends.push(id);
			// The pre-acked id is the only one that ever succeeds; everything else looks
			// per-payload terminal. Uniform terminal failure + one stale ack in the window.
			if (id === all[2].id) return {};
			throw Object.assign(new Error("message too long"), { code: "payload_too_large" });
		},
	};
	const gateway = wiredGateway(fakeChannel(all), client, cursorPath);
	await settle();
	// A send that landed BEFORE this pass: the in-process gate now answers "duplicate" for it.
	expect(await gateway.requestRecovered(all[2].id, channelOrigin1, "earlier", { mentioned: true } as never)).toEqual({
		verdict: "acked",
	});
	await gateway.recoverMissedMessages();
	await settle();
	// The stale ack was never re-sent, so the pass only ever saw a cached duplicate.
	expect(sends.filter((id) => id === all[2].id)).toHaveLength(1);
	expect(gateway.deadLetters).toEqual([]);
	expect(gateway.deadLetterDigest).toEqual({});
	const state = await loadRecoveryCursors(cursorPath);
	expect(BigInt(state.recoveredThrough["channel-1"] ?? "0") < BigInt(all[0].id)).toBe(true);
	expect(gateway.recoveryRetryPending).toBe(true);
});

test("a success from a previous pass does not authorize a discard in this pass", async () => {
	const cursorPath = join(home, "stale-evidence", "recovery-cursor.json");
	const base = Date.now() - 60 * 60 * 1000;
	const oversized = message(snowflakeFromTimestamp(base), { content: "oversized payload" });
	const good = message(snowflakeFromTimestamp(base + 1_000));
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			if ((params as { messageId: string }).messageId === oversized.id) {
				throw Object.assign(new Error("content too long"), { code: "payload_too_large" });
			}
			return {};
		},
	};
	const gateway = wiredGateway(fakeChannel([oversized, good]), client, cursorPath);
	await settle();
	// `good` landed in an earlier pass, so this pass gets "duplicate" for it: stale evidence.
	await gateway.requestRecovered(good.id, channelOrigin1, good.content, { mentioned: true } as never);
	await gateway.recoverMissedMessages();
	await settle();
	expect(gateway.deadLetters).toEqual([]);
	const state = await loadRecoveryCursors(cursorPath);
	expect(BigInt(state.recoveredThrough["channel-1"] ?? "0") < BigInt(oversized.id)).toBe(true);
	expect(gateway.recoveryRetryPending).toBe(true);
});

test("a repeated page never retries held candidates inside the same pass", async () => {
	// A channel that ignores `after`: every fetch is the same two ids. Recovery scans each
	// candidate once, then detects the non-progressing page instead of multiplying send attempts.
	const page = [message("100"), message("200")];
	let fetches = 0;
	const channel: RecoverableChannel = {
		messages: {
			fetch: async () => {
				fetches++;
				return page;
			},
		},
	};
	const attempts: string[] = [];
	const discards: string[] = [];
	const outcome = await recoverConversation(channel, {
		cursor: "10",
		nowMs: 0,
		pageLimit: 2,
		maxPages: 3,
		uniformFailureLimit: 3,
		deliver: async (item) => {
			attempts.push(item.id);
			return "discard-candidate";
		},
		onDiscard: (item) => discards.push(item.id),
	});
	expect(fetches).toBe(2);
	expect(attempts).toEqual(["100", "200"]);
	expect(discards).toEqual([]);
	expect(outcome).toMatchObject({
		advancedTo: "10",
		delivered: 0,
		duplicates: 0,
		held: 2,
		truncated: true,
		failed: true,
	});
});

test("ledger cap eviction preserves the active head-of-line entry", () => {
	let state = cursorState({});
	// "100" is the head-of-line blocker: two terminal attempts already recorded.
	state = recordAttempt(state, "100", "channel-1", "terminal-message", "content too long", 3);
	state = recordAttempt(state, "100", "channel-1", "terminal-message", "content too long", 3);
	state = recordAttempt(state, "200", "channel-1", "retryable", "reset", 3);
	state = recordAttempt(state, "300", "channel-1", "retryable", "reset", 3);
	state = recordAttempt(state, "400", "channel-1", "retryable", "reset", 3);
	expect(Object.keys(state.attempts)).toHaveLength(3);
	expect(state.attempts["100"]).toMatchObject({ attempts: 2, terminalAttempts: 2 });
	// The oldest INACTIVE entry is the one evicted, never the blocked head-of-line message.
	expect(state.attempts["200"]).toBeUndefined();
	expect(state.attempts["400"]).toBeDefined();
	// Cap reached with every entry active: keep them and say so loudly.
	const errors: string[] = [];
	const original = console.error;
	console.error = (...args: unknown[]) => {
		errors.push(args.map(String).join(" "));
	};
	let tight = cursorState({});
	try {
		tight = recordAttempt(tight, "100", "channel-1", "terminal-message", "content too long", 1);
		tight = recordAttempt(tight, "500", "channel-2", "terminal-message", "content too long", 1);
	} finally {
		console.error = original;
	}
	expect(Object.keys(tight.attempts).sort()).toEqual(["100", "500"]);
	expect(tight.attempts["100"].terminalAttempts).toBe(1);
	expect(errors.some((line) => line.includes("over its 1-entry cap"))).toBe(true);
});

test("a channel that lost access is quarantined without blocking healthy recovery", async () => {
	const cursorPath = join(home, "lost-access", "recovery-cursor.json");
	const inbound = message(snowflakeFromTimestamp(Date.now() - 60_000));
	const gateway = new ReconnectingGateway(
		"socket",
		// A deleted channel / revoked permission resolves to nothing fetchable.
		{ channels: { fetch: async (id: string) => (id === "channel-gone" ? null : fakeChannel([inbound])) } },
		{
			tokenFile: "token",
			token: "redacted",
			configPath: "config",
			channels: { "channel-gone": {}, "channel-1": {} },
		} as never,
		undefined,
		undefined,
		cursorPath,
		() => bot,
		{
			request: async (verb: string) => (verb === "gateway.status" ? { database: { identity: "test-db" } } : {}),
			onChatMessage: () => () => {},
		} as never,
		async () => {},
	);
	await gateway.recoverMissedMessages();
	await settle();
	const state = await loadRecoveryCursors(cursorPath);
	expect(state.recoveredThrough["channel-1"]).toBe(inbound.id);
	expect(BigInt(state.recoveredThrough["channel-gone"]!)).toBeLessThan(
		BigInt(snowflakeFromTimestamp(Date.now() - 29 * 86400000)),
	);
	expect(state.quarantined["channel-gone"]).toBeUndefined();
	expect(gateway.recoveryRetryPending).toBe(true);
	await gateway.recoverMissedMessages();
	expect(gateway.recoveryRetryPending).toBe(true);
	await gateway.recoverMissedMessages();
	expect(gateway.recoveryRetryPending).toBe(false);
	const retained = await loadRecoveryCursors(cursorPath);
	expect(retained.recoveredThrough["channel-1"]).toBe(inbound.id);
});

test("a forbidden history read is quarantined instead of retried every pass", async () => {
	const cursorPath = join(home, "history-forbidden", "recovery-cursor.json");
	// discord.js surfaces the REST failure with its code; recovery must classify it as the
	// kind of error a retry cannot fix (live: a channel the bot lost access to kept the
	// pass loop and its "could not read history" line running for days).
	const forbidden = Object.assign(new Error("Missing Access"), { code: 50_001 });
	const channel: RecoverableChannel = {
		messages: {
			fetch: async () => {
				throw forbidden;
			},
		},
	};
	const gateway = wiredGateway(channel, { request: async () => ({}) }, cursorPath);
	const errors: string[] = [];
	const warnings: string[] = [];
	const originalError = console.error;
	const originalWarn = console.warn;
	console.error = (...args: unknown[]) => void errors.push(args.map(String).join(" "));
	console.warn = (...args: unknown[]) => void warnings.push(args.map(String).join(" "));
	try {
		await gateway.recoverMissedMessages();
		expect(gateway.recoveryRetryPending).toBe(true);
		await gateway.recoverMissedMessages();
		expect(gateway.recoveryRetryPending).toBe(true);
		// The third unreadable pass reaches the quarantine bound: the pass completes and the
		// 60s retry loop stops, while the conversation stays probeable on reconnect.
		await gateway.recoverMissedMessages();
		expect(gateway.recoveryRetryPending).toBe(false);
		expect(warnings.some((line) => line.includes("quarantined unreadable conversation"))).toBe(true);
		expect(errors.filter((line) => line.includes("could not read conversation"))).toHaveLength(2);
		await gateway.recoverMissedMessages();
		expect(gateway.recoveryRetryPending).toBe(false);
		expect(errors.filter((line) => line.includes("could not read conversation"))).toHaveLength(2);
	} finally {
		console.error = originalError;
		console.warn = originalWarn;
	}
});

test("gateway liveness monitor reconnects only after three consecutive status failures", () => {
	expect(monitorFailureDecision(0)).toEqual({ action: "retry", strikes: 1 });
	expect(monitorFailureDecision(1)).toEqual({ action: "retry", strikes: 2 });
	expect(monitorFailureDecision(2)).toEqual({ action: "reconnect" });
});

test("a rejected engagement.reaction is logged, never a reconnect (live: 313 reconnects replaying one poisoned delivery)", async () => {
	const cursorPath = join(home, "reaction-no-reconnect", "recovery-cursor.json");
	const logs: string[] = [];
	const original = console.error;
	console.error = (line: unknown) => void logs.push(String(line));
	let reactions = 0;
	try {
		const gateway = wiredGateway(
			fakeChannel([]),
			{
				request: async (verb: string) => {
					if (verb === "engagement.reaction" && ++reactions === 1) throw new Error("unhealthy_failed_closed");
					return {};
				},
			},
			cursorPath,
		);
		const reaction = {
			emoji: { name: "👍" },
			message: { id: "154471973767270411", channel: { id: "channel-1", name: "general" } },
		};
		expect(gateway.gatewayAvailable()).toBe(true);
		gateway.sendReaction(reaction, { id: "user-1" }, "add", bot);
		// sendReaction is fire-and-forget; wait for the observable, not a fixed
		// 20 ms (that lost the race on loaded CI runners - three PRs in a row).
		const failed = () => logs.some((line) => line.includes("engagement.reaction failed: unhealthy_failed_closed"));
		for (let attempt = 0; attempt < 200 && !failed(); attempt++) await settle(5);
		expect(failed()).toBe(true);
		// Scheduling a reconnect drops this client immediately. Probe it directly:
		// other Discord gateways can log reconnects during the same test.
		gateway.sendReaction(reaction, { id: "user-1" }, "remove", bot);
		expect(reactions).toBe(2);
		// scheduleReconnect clears this gateway's client synchronously. Other
		// Discord instances can log reconnects while the rejection is pending.
		expect(gateway.gatewayAvailable()).toBe(true);
		// Only THIS adapter's reconnects count. The reconnect log line is
		// process-global and identical for every adapter, so a leaked timer from an
		// earlier test file can fire into this window (CI, linux-arm64:
		// "Discord adapter gateway reconnecting in 4452ms."). The instance counter
		// cannot observe another adapter's reconnect, so it stays deterministic.
		expect(gateway.reconnectCount).toBe(0);
	} finally {
		console.error = original;
	}
});

test("partial reactor hydration retries transient failures and dispatches once", async () => {
	const requests: Array<{ verb: string; params: unknown }> = [];
	const gateway = wiredGateway(
		fakeChannel([]),
		{
			request: async (verb: string, params?: unknown) => {
				requests.push({ verb, params });
				return {};
			},
		},
		join(home, "reaction-retry", "recovery-cursor.json"),
	);
	const original = console.error;
	console.error = () => {};
	try {
		let fetched = 0;
		await gateway.sendReaction(
			{
				emoji: { name: "👍" },
				message: { id: "target-2", channel: { id: "channel-1", name: "general" } },
			},
			{
				id: "transient-user",
				bot: null,
				partial: true,
				fetch: async () => {
					fetched++;
					if (fetched === 1) throw new Error("Discord 500");
					return { id: "transient-user", username: "human", bot: false };
				},
			},
			"add",
			bot,
		);
		expect(fetched).toBe(2);
		const reactions = requests.filter((entry) => entry.verb === "engagement.reaction");
		expect(reactions).toHaveLength(1);
		expect(reactions[0]?.params).toMatchObject({
			action: "add",
			engagement: { authorId: "transient-user", authorIsBot: false },
		});
	} finally {
		console.error = original;
	}
});

test("partial reaction removers are hydrated before bot classification and unresolved identities are dropped", async () => {
	const cursorPath = join(home, "reaction-partial", "recovery-cursor.json");
	const cursorStatePath = cursorPath;
	const requests: Array<{ verb: string; params: unknown }> = [];
	const gateway = wiredGateway(
		fakeChannel([]),
		{
			request: async (verb: string, params?: unknown) => {
				requests.push({ verb, params });
				return {};
			},
		},
		cursorStatePath,
	);
	const errors: string[] = [];
	const originalError = console.error;
	console.error = (...args: unknown[]) => void errors.push(args.map(String).join(" "));
	try {
		const reaction = {
			emoji: { name: "👍" },
			message: { id: "target-1", channel: { id: "channel-1", name: "general" } },
		};
		let fetched = 0;
		await gateway.sendReaction(
			reaction,
			{
				id: "other-bot",
				bot: null,
				partial: true,
				fetch: async () => {
					fetched++;
					return { id: "other-bot", username: "otherbot", bot: true };
				},
			},
			"remove",
			bot,
		);
		expect(fetched).toBe(1);
		expect(requests.find((entry) => entry.verb === "engagement.reaction")?.params).toMatchObject({
			action: "remove",
			engagement: { authorId: "other-bot", authorIsBot: true },
		});
		requests.length = 0;
		await gateway.sendReaction(
			reaction,
			{
				id: "unknown-user",
				bot: null,
				partial: true,
				fetch: async () => {
					throw new Error("Discord 500");
				},
			},
			"remove",
			bot,
		);
		expect(requests).toEqual([]);
		expect(errors.some((line) => line.includes("user fetch failed"))).toBe(true);
	} finally {
		console.error = originalError;
	}
});

test("a live chat.send the gateway rejects is logged with its message and channel, never swallowed (#176)", async () => {
	const cursorPath = join(home, "live-send-failure", "recovery-cursor.json");
	const logs: string[] = [];
	const original = console.error;
	console.error = (line: unknown) => void logs.push(String(line));
	const originalLog = console.log;
	console.log = () => {};
	try {
		const gateway = wiredGateway(
			fakeChannel([]),
			{
				request: async (verb: string) => {
					if (verb === "chat.send") throw Object.assign(new Error("gateway request failed"), { code: "verb_failed" });
					return {};
				},
			},
			cursorPath,
		);
		const result = await gateway.requestInbound("1546123517383286824", channelOrigin, "<@bot-9> handoff", {
			mentioned: true,
			group: true,
			authorId: "quant-gajae",
		} as never);
		expect(result).toBeUndefined();
		expect(logs).toContain(
			"Discord chat.send failed message=1546123517383286824 channel=channel-1: verb_failed: gateway request failed; left for recovery.",
		);
	} finally {
		console.error = original;
		console.log = originalLog;
	}
});

test("typing begins for all engaged turns: overheard public-channel, mentioned group, and DMs all show typing", async () => {
	const cursorPath = join(home, "typing-addressed", "recovery-cursor.json");
	const began: string[] = [];
	const typing = { begin: (id: string) => void began.push(id), refresh: () => {}, end: () => {} };
	const client = { request: async () => ({ engaged: true }) };
	const gateway = new ReconnectingGateway(
		"socket",
		{ channels: { fetch: async () => fakeChannel([]) } },
		{ tokenFile: "token", token: "redacted", configPath: "config", channels: { "channel-1": {} } } as never,
		typing,
		undefined,
		cursorPath,
		() => bot,
		{ ...client, onChatMessage: () => () => {} } as never,
		async () => {},
	);
	const channelOrigin = { platform: "discord", kind: "channel", conversationId: "channel-1" } as const;
	const threadOrigin = {
		platform: "discord",
		kind: "thread",
		conversationId: "thread-1",
		parentId: "channel-1",
	} as const;
	const dmOrigin = { platform: "discord", kind: "dm", conversationId: "dm-1" } as const;
	// Overheard channel: engaged but not mentioned. The gateway engaged, so typing shows.
	await gateway.requestInbound("m-1", channelOrigin, "just chatting", {
		group: true,
		mentioned: false,
		authorId: "u",
	} as never);
	expect(began).toEqual(["channel-1"]); // Now shows typing for engaged overheard turns
	// Mentioned in a group: typed.
	await gateway.requestInbound("m-2", channelOrigin, "@bot hey", {
		group: true,
		mentioned: true,
		authorId: "u",
	} as never);
	// Thread follow-up without mention: engaged, shows typing.
	await gateway.requestInbound("m-3", threadOrigin, "reply", {
		group: true,
		mentioned: false,
		authorId: "u",
	} as never);
	// DM: typed.
	await gateway.requestInbound("m-4", dmOrigin, "hi", { group: false, mentioned: false, authorId: "u" } as never);
	expect(began).toEqual(["channel-1", "channel-1", "thread-1", "dm-1"]);
});

test("a channel mention answered in a new thread types in the thread and arms presence on the parent message", async () => {
	const cursorPath = join(home, "typing-new-thread", "recovery-cursor.json");
	const began: string[] = [];
	const armed: unknown[][] = [];
	const typing = { begin: (id: string) => void began.push(id), refresh: () => {}, end: () => {} };
	const status = { arm: (...args: unknown[]) => void armed.push(args) };
	const gateway = new ReconnectingGateway(
		"socket",
		{ channels: { fetch: async () => fakeChannel([]) } },
		{ tokenFile: "token", token: "redacted", configPath: "config", channels: { "channel-1": {} } } as never,
		typing,
		status as never,
		cursorPath,
		() => bot,
		{ request: async () => ({ engaged: true }), onChatMessage: () => () => {} } as never,
		async () => {},
	);
	const threadOrigin = {
		platform: "discord",
		kind: "thread",
		conversationId: "thread-1",
		parentId: "channel-1",
	} as const;
	const engagement = { group: true, mentioned: true, authorId: "u" } as never;
	await gateway.requestInbound("m-1", threadOrigin, "<@bot> hey", engagement, undefined, undefined, "channel-1");
	expect(began).toEqual(["thread-1"]);
	expect(armed).toEqual([["thread-1", "m-1", engagement, "channel-1"]]);
});

test("a live image retry adopts the thread destination the first attempt never persisted", async () => {
	const cursorPath = join(home, "live-image-thread-retry", "recovery-cursor.json");
	await saveRecoveryCursors(cursorPath, { ...cursorState({}), gatewayDbIdentity: "test-db" });
	const cleanupTimers = trackTimers();
	// Older than the bootstrap window, so recovery resolves this durable intent
	// directly instead of waiting for a later history page.
	const id = snowflakeFromTimestamp(Date.now() - RECOVERY_BOOTSTRAP_LOOKBACK_MS - 60_000);
	const started: string[] = [];
	const sent: Array<{ verb: string; params: Record<string, any> }> = [];
	let preparations = 0;
	const inbound = Object.assign(
		message(id, {
			content: `<@${bot.id}> describe this`,
			attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
		}),
		{
			startThread: async () => {
				started.push(id);
				return { id: "thread-1" };
			},
		},
	);
	const channel = {
		messages: {
			fetch: async (query: unknown) => (singleFetchId(query) !== undefined ? inbound : []),
		},
	};
	const gateway = new ReconnectingGateway(
		"socket",
		{ channels: { fetch: async () => channel } } as never,
		{ tokenFile: "token", token: "redacted", configPath: "config", channels: { "channel-1": {} } } as never,
		undefined,
		undefined,
		cursorPath,
		() => bot,
		{
			request: async (verb: string, params: unknown) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				sent.push({ verb, params: params as Record<string, any> });
				return { engaged: true, turnId: "turn-1" };
			},
			onChatMessage: () => () => {},
		} as never,
		async () => {},
		undefined,
		undefined,
		async () => {
			preparations++;
			if (preparations <= RECOVERY_MAX_ATTEMPTS) throw new Error("temporary CDN failure");
			return { images: [{ data: "AQID", mimeType: "image/jpeg" as const }], notice: "" };
		},
	);
	try {
		const engagement = decideInbound(inbound, bot, {});
		expect(engagement).toBeDefined();
		expect(await gateway.processImage(inbound, engagement!)).toBe("unavailable");
		// Preparation failed before any destination was chosen; the live retry must
		// still answer in the mention's thread instead of falling back to the parent.
		expect(started).toEqual([]);

		await gateway.recoverMissedMessages();
		expect(started).toEqual([id]);
		const sends = sent.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params.origin).toMatchObject({
			platform: "discord",
			kind: "thread",
			conversationId: "thread-1",
			parentId: "channel-1",
		});
	} finally {
		cleanupTimers();
	}
});

test("a stale completed DM tombstone never refreshes retention or evicts a recent DM", async () => {
	const cursorPath = join(home, "stale-dm-tombstone", "recovery-cursor.json");
	const cleanupTimers = trackTimers();
	const recent = new Date(Date.now() - 60_000).toISOString();
	const knownDms = Object.fromEntries(
		Array.from({ length: RECOVERY_KNOWN_DM_CAP }, (_, index) => [
			`dm-${index}`,
			{ lastSeenAt: recent, seq: index + 1 },
		]),
	);
	await saveRecoveryCursors(cursorPath, {
		...cursorState({}),
		knownDms,
		sequence: RECOVERY_KNOWN_DM_CAP,
	});
	// A retained tombstone for an old, never-configured DM. It must not be stamped
	// with `now` and take the newest retention slot from a live DM.
	await writeFile(
		join(dirname(cursorPath), "image-outbox.json"),
		JSON.stringify([
			{
				messageId: "123456789012345678",
				channelId: "dm-old-tombstone",
				completed: true,
				completedAt: Date.now() - 24 * 60 * 60 * 1000,
				dm: true,
			},
		]),
	);
	const gateway = wiredGateway(fakeChannel([]), { request: async () => ({}) }, cursorPath);
	try {
		await gateway.recoverMissedMessages();
		await gateway.cursorsFlushed;
		const state = await loadRecoveryCursors(cursorPath);
		expect(state.knownDms["dm-old-tombstone"]).toBeUndefined();
		expect(Object.keys(state.knownDms)).toHaveLength(RECOVERY_KNOWN_DM_CAP);
		for (let index = 0; index < RECOVERY_KNOWN_DM_CAP; index++) expect(state.knownDms[`dm-${index}`]).toBeDefined();
	} finally {
		cleanupTimers();
	}
});

test("a populated legacy cursor state is rewound before its first database identity is adopted", async () => {
	const directory = join(home, "legacy-db-identity");
	const cursorPath = join(directory, "recovery-cursor.json");
	const cleanupTimers = trackTimers();
	const recent = snowflakeFromTimestamp(Date.now() - 60_000);
	await saveRecoveryCursors(cursorPath, {
		...cursorState({ "channel-1": recent }),
		gatewayDbIdentity: undefined,
		quarantined: { "thread-7": { watermark: recent, seq: 1 } },
		sequence: 1,
	});
	const outboxPath = join(directory, "image-outbox.json");
	await writeFile(
		outboxPath,
		JSON.stringify([{ messageId: "123456789012345679", channelId: "dm-1", completed: true, completedAt: Date.now() }]),
	);
	const gateway = wiredGateway(fakeChannel([]), { request: async () => ({}) }, cursorPath);
	const adopt = async () =>
		gateway.adoptClient({
			request: async (verb: string) => (verb === "gateway.status" ? { database: { identity: "8:42" } } : {}),
		} as never);
	try {
		await adopt();
		let state = await loadRecoveryCursors(cursorPath);
		for (let attempt = 0; attempt < 200 && state.gatewayDbIdentity === undefined; attempt++) {
			await settle(5);
			state = await loadRecoveryCursors(cursorPath);
		}
		expect(state.gatewayDbIdentity).toBe("8:42");
		// The legacy watermark is rewound to the replay floor, not adopted as-is.
		expect(state.recoveredThrough["channel-1"]).not.toBe(recent);
		expect(snowflakeIsAfter(recent, state.recoveredThrough["channel-1"] as string)).toBe(true);
		expect(snowflakeIsAfter(recent, state.quarantined["thread-7"]?.watermark as string)).toBe(true);
		// Completion evidence from the unknown baseline is invalidated with it.
		expect(JSON.parse(await readFile(outboxPath, "utf8"))).toEqual([]);
	} finally {
		cleanupTimers();
	}
});

test("an acknowledgement-only legacy cursor reconciles accepted evidence and replays fresh messages", async () => {
	const directory = join(home, "ack-only-legacy-db");
	const cursorPath = join(directory, "recovery-cursor.json");
	const cleanupTimers = trackTimers();
	const recent = snowflakeFromTimestamp(Date.now() - 60_000);
	const fresh = snowflakeFromTimestamp(Date.now() - 30_000);
	const staleAcknowledgement = 1;
	const sent: string[] = [];
	const evidenceQueries: string[][] = [];
	await mkdir(directory, { recursive: true });
	await writeFile(join(directory, "image-outbox.json"), "[]");
	await saveRecoveryCursors(cursorPath, {
		...cursorState({}),
		acknowledged: { [recent]: { seq: staleAcknowledgement } },
		gatewayDbIdentity: undefined,
	});
	const channel = fakeChannel([
		message(recent, { content: "accepted context", mentions: { has: () => false } }),
		message(fresh),
	]);
	const gateway = wiredGateway(
		channel,
		{
			negotiatedCapabilities: ["gateway.adapterRecovery.inboundEvidence"],
			request: async (verb: string, params: unknown) => {
				if (verb === "gateway.adapterRecovery") {
					const ids = (params as { messageIds?: string[] }).messageIds ?? [];
					evidenceQueries.push(ids);
					return { recorded: true, acceptedMessageIds: ids.filter((id) => id === recent) };
				}
				if (verb === "chat.send") sent.push((params as { messageId: string }).messageId);
				return { engaged: true, turnId: "turn" };
			},
		},
		cursorPath,
	);
	try {
		await gateway.recoverMissedMessages();
		await gateway.cursorsFlushed;
		const state = await loadRecoveryCursors(cursorPath);
		expect(state.gatewayDbIdentity).toBe("test-db");
		expect(evidenceQueries).toEqual([[recent]]);
		// The verified accepted id stays acknowledged and is not re-sent; the fresh
		// unacknowledged message still replays after the rewind.
		expect(state.acknowledged[recent]?.seq).toBe(staleAcknowledgement);
		expect(state.acknowledged[recent]?.declined).toBeUndefined();
		expect(sent).toEqual([fresh]);
		expect(state.acknowledged[fresh]?.seq).toBeGreaterThan(staleAcknowledgement);
	} finally {
		cleanupTimers();
	}
});

test("a legacy ACK-only context message is not promoted when policy now admits it", async () => {
	const directory = join(home, "ack-only-legacy-context");
	const cursorPath = join(directory, "recovery-cursor.json");
	const cleanupTimers = trackTimers();
	const recent = snowflakeFromTimestamp(Date.now() - 60_000);
	const sent: string[] = [];
	await mkdir(directory, { recursive: true });
	await writeFile(join(directory, "image-outbox.json"), "[]");
	await saveRecoveryCursors(cursorPath, {
		...cursorState({}),
		acknowledged: { [recent]: { seq: 1 } },
		gatewayDbIdentity: undefined,
	});
	const channel = fakeChannel([message(recent)]);
	const gateway = wiredGateway(
		channel,
		{
			negotiatedCapabilities: ["gateway.adapterRecovery.inboundEvidence"],
			request: async (verb: string, params: unknown) => {
				if (verb === "gateway.adapterRecovery") return { recorded: true, acceptedMessageIds: [] };
				if (verb === "chat.send") sent.push((params as { messageId: string }).messageId);
				return { engaged: true, turnId: "turn" };
			},
		},
		cursorPath,
	);
	try {
		await gateway.recoverMissedMessages();
		await gateway.cursorsFlushed;
		const state = await loadRecoveryCursors(cursorPath);
		expect(sent).toEqual([]);
		// Missing evidence is unresolved, never a fabricated declined disposition.
		expect(state.acknowledged[recent]).toMatchObject({ legacyUnresolved: true });
		expect(state.acknowledged[recent]?.declined).toBeUndefined();
		expect(state.acknowledged[recent]?.contextRepair).toBeUndefined();
	} finally {
		cleanupTimers();
	}
});

test("positive legacy context-only evidence resolves a base ACK to context repair", async () => {
	const directory = join(home, "ack-only-legacy-context-evidence");
	const cursorPath = join(directory, "recovery-cursor.json");
	const cleanupTimers = trackTimers();
	const recent = snowflakeFromTimestamp(Date.now() - 60_000);
	const sent: Array<{ messageId?: string; contextOnly?: boolean; images?: unknown }> = [];
	await mkdir(directory, { recursive: true });
	await writeFile(join(directory, "image-outbox.json"), "[]");
	await saveRecoveryCursors(cursorPath, {
		...cursorState({}),
		acknowledged: { [recent]: { seq: 1 } },
		gatewayDbIdentity: undefined,
	});
	const gateway = wiredGateway(
		fakeChannel([message(recent)]),
		{
			negotiatedCapabilities: ["gateway.adapterRecovery.inboundEvidence"],
			request: async (verb: string, params: unknown) => {
				if (verb === "gateway.adapterRecovery") {
					const ids = (params as { messageIds: string[] }).messageIds;
					return {
						recorded: true,
						acceptedMessageIds: [],
						declinedMessageIds: [],
						legacyContextMessageIds: ids.filter((id) => id === recent),
					};
				}
				if (verb === "chat.send") {
					const payload = params as {
						messageId?: string;
						engagement?: { contextOnly?: boolean };
						images?: unknown;
					};
					sent.push({
						messageId: payload.messageId,
						contextOnly: payload.engagement?.contextOnly === true,
						images: payload.images,
					});
					return { engaged: false, turnId: null };
				}
				return {};
			},
		},
		cursorPath,
	);
	try {
		await gateway.recoverMissedMessages();
		await gateway.cursorsFlushed;
		const state = await loadRecoveryCursors(cursorPath);
		expect(state.gatewayDbIdentity).toBe("test-db");
		expect(state.acknowledged[recent]).toMatchObject({ seq: 1, declined: true, contextRepair: true });
		expect(state.acknowledged[recent]?.legacyUnresolved).toBeUndefined();
		expect(sent).toEqual([{ messageId: recent, contextOnly: true, images: undefined }]);
		// Non-image context repair uses only the gateway receipt, not the bounded image fences.
		expect(JSON.parse(await readFile(join(directory, "image-outbox.json"), "utf8"))).toEqual([]);
	} finally {
		cleanupTimers();
	}
});

test("accepted evidence outranks overlapping legacy context evidence for a base ACK", async () => {
	const directory = join(home, "ack-only-legacy-context-accepted-precedence");
	const cursorPath = join(directory, "recovery-cursor.json");
	const cleanupTimers = trackTimers();
	const recent = snowflakeFromTimestamp(Date.now() - 60_000);
	const sent: string[] = [];
	await mkdir(directory, { recursive: true });
	await writeFile(join(directory, "image-outbox.json"), "[]");
	await saveRecoveryCursors(cursorPath, {
		...cursorState({}),
		acknowledged: { [recent]: { seq: 1 } },
		gatewayDbIdentity: undefined,
	});
	const gateway = wiredGateway(
		fakeChannel([]),
		{
			negotiatedCapabilities: ["gateway.adapterRecovery.inboundEvidence"],
			request: async (verb: string, params: unknown) => {
				if (verb === "gateway.adapterRecovery") {
					const ids = (params as { messageIds: string[] }).messageIds;
					return {
						recorded: true,
						acceptedMessageIds: ids.filter((id) => id === recent),
						declinedMessageIds: [],
						legacyContextMessageIds: ids.filter((id) => id === recent),
					};
				}
				if (verb === "chat.send") sent.push((params as { messageId: string }).messageId);
				return { engaged: true, turnId: "turn" };
			},
		},
		cursorPath,
	);
	try {
		await gateway.recoverMissedMessages();
		await gateway.cursorsFlushed;
		const state = await loadRecoveryCursors(cursorPath);
		expect(state.acknowledged[recent]).toMatchObject({ seq: 1 });
		expect(state.acknowledged[recent]?.declined).toBeUndefined();
		expect(state.acknowledged[recent]?.contextRepair).toBeUndefined();
		expect(sent).toEqual([]);
	} finally {
		cleanupTimers();
	}
});

test("legacy ACK-only ids stay unresolved when the gateway lacks evidence capability", async () => {
	const directory = join(home, "ack-only-legacy-no-capability");
	const cursorPath = join(directory, "recovery-cursor.json");
	const cleanupTimers = trackTimers();
	const recent = snowflakeFromTimestamp(Date.now() - 60_000);
	const sent: string[] = [];
	await mkdir(directory, { recursive: true });
	await writeFile(join(directory, "image-outbox.json"), "[]");
	await saveRecoveryCursors(cursorPath, {
		...cursorState({}),
		acknowledged: { [recent]: { seq: 1 } },
		gatewayDbIdentity: undefined,
	});
	const gateway = wiredGateway(
		fakeChannel([message(recent)]),
		{
			request: async (verb: string, params: unknown) => {
				if (verb === "chat.send") sent.push((params as { messageId: string }).messageId);
				return { engaged: true, turnId: "turn" };
			},
		},
		cursorPath,
	);
	try {
		await gateway.recoverMissedMessages();
		await gateway.cursorsFlushed;
		const state = await loadRecoveryCursors(cursorPath);
		expect(sent).toEqual([]);
		expect(state.acknowledged[recent]).toMatchObject({ legacyUnresolved: true });
		expect(state.acknowledged[recent]?.declined).toBeUndefined();
	} finally {
		cleanupTimers();
	}
});

test("legacy evidence query failures hold the rewind and retry instead of fencing", async () => {
	const directory = join(home, "ack-only-legacy-query-failure");
	const cursorPath = join(directory, "recovery-cursor.json");
	const cleanupTimers = trackTimers();
	const recent = snowflakeFromTimestamp(Date.now() - 60_000);
	let fail = true;
	const queries: string[][] = [];
	await mkdir(directory, { recursive: true });
	await writeFile(join(directory, "image-outbox.json"), "[]");
	await saveRecoveryCursors(cursorPath, {
		...cursorState({}),
		acknowledged: { [recent]: { seq: 1 } },
		gatewayDbIdentity: undefined,
	});
	const gateway = wiredGateway(
		fakeChannel([]),
		{
			negotiatedCapabilities: ["gateway.adapterRecovery.inboundEvidence"],
			request: async (verb: string, params: unknown) => {
				if (verb === "gateway.adapterRecovery") {
					const ids = (params as { messageIds?: string[] }).messageIds ?? [];
					queries.push(ids);
					if (fail) {
						fail = false;
						throw new Error("query unavailable");
					}
					return { recorded: true, acceptedMessageIds: ids };
				}
				return {};
			},
		},
		cursorPath,
	);
	try {
		await gateway.recoverMissedMessages();
		await gateway.cursorsFlushed;
		let state = await loadRecoveryCursors(cursorPath);
		expect(state.gatewayDbIdentity).toBeUndefined();
		expect(state.acknowledged[recent]?.declined).toBeUndefined();
		await gateway.recoverMissedMessages();
		await gateway.cursorsFlushed;
		state = await loadRecoveryCursors(cursorPath);
		expect(queries).toEqual([[recent], [recent]]);
		expect(state.gatewayDbIdentity).toBe("test-db");
		expect(state.acknowledged[recent]).toBeDefined();
		expect(state.acknowledged[recent]?.declined).toBeUndefined();
		gateway.cancelRecoveryRetry();
	} finally {
		cleanupTimers();
	}
});

test("concurrent live ACKs survive the legacy evidence query rewind merge", async () => {
	const directory = join(home, "ack-only-legacy-concurrent-live");
	const cursorPath = join(directory, "recovery-cursor.json");
	const cleanupTimers = trackTimers();
	const recent = snowflakeFromTimestamp(Date.now() - 60_000);
	const liveId = snowflakeFromTimestamp(Date.now() - 30_000);
	let releaseQuery!: () => void;
	const queryGate = new Promise<void>((resolve) => {
		releaseQuery = resolve;
	});
	let queryStarted!: () => void;
	const queryStartedPromise = new Promise<void>((resolve) => {
		queryStarted = resolve;
	});
	await mkdir(directory, { recursive: true });
	await writeFile(join(directory, "image-outbox.json"), "[]");
	await saveRecoveryCursors(cursorPath, {
		...cursorState({}),
		acknowledged: { [recent]: { seq: 1 } },
		gatewayDbIdentity: undefined,
	});
	const gateway = wiredGateway(
		fakeChannel([]),
		{
			negotiatedCapabilities: ["gateway.adapterRecovery.inboundEvidence"],
			request: async (verb: string, params: unknown) => {
				if (verb === "gateway.adapterRecovery") {
					queryStarted();
					await queryGate;
					return { recorded: true, acceptedMessageIds: (params as { messageIds: string[] }).messageIds };
				}
				return { engaged: true, turnId: "turn" };
			},
		},
		cursorPath,
	);
	try {
		const recovery = gateway.recoverMissedMessages();
		await queryStartedPromise;
		const live = await gateway.requestInboundResult(
			liveId,
			{ platform: "discord", kind: "dm", conversationId: "dm-concurrent", peerId: "human" },
			"live message",
			{ mentioned: false, group: false, authorId: "human" },
		);
		expect(live.verdict).toBe("acked");
		releaseQuery();
		await recovery;
		await gateway.cursorsFlushed;
		const state = await loadRecoveryCursors(cursorPath);
		expect(state.gatewayDbIdentity).toBe("test-db");
		expect(state.acknowledged[recent]?.declined).toBeUndefined();
		expect(state.acknowledged[liveId]).toBeDefined();
		expect(state.acknowledged[liveId]?.declined).toBeUndefined();
		gateway.cancelRecoveryRetry();
	} finally {
		cleanupTimers();
	}
});

test("legacy acknowledgement evidence queries batch at the protocol limit", async () => {
	const directory = join(home, "ack-only-legacy-batches");
	const cursorPath = join(directory, "recovery-cursor.json");
	const cleanupTimers = trackTimers();
	const now = Date.now();
	const ids = Array.from({ length: 501 }, (_, index) => snowflakeFromTimestamp(now - 200_000 + index * 10));
	const last = ids.at(-1) as string;
	const first = ids[0] as string;
	const batchSizes: number[] = [];
	await mkdir(directory, { recursive: true });
	await writeFile(join(directory, "image-outbox.json"), "[]");
	await saveRecoveryCursors(cursorPath, {
		...cursorState({}),
		acknowledged: Object.fromEntries(ids.map((id, index) => [id, { seq: index + 1 }])),
		gatewayDbIdentity: undefined,
	});
	const gateway = wiredGateway(
		fakeChannel([]),
		{
			negotiatedCapabilities: ["gateway.adapterRecovery.inboundEvidence"],
			request: async (verb: string, params: unknown) => {
				if (verb !== "gateway.adapterRecovery") return {};
				const batch = (params as { messageIds: string[] }).messageIds;
				batchSizes.push(batch.length);
				return { recorded: true, acceptedMessageIds: batch.filter((id) => id === last) };
			},
		},
		cursorPath,
	);
	try {
		await gateway.recoverMissedMessages();
		await gateway.cursorsFlushed;
		const state = await loadRecoveryCursors(cursorPath);
		expect(batchSizes).toEqual([500, 1]);
		expect(state.acknowledged[last]?.declined).toBeUndefined();
		expect(state.acknowledged[first]).toMatchObject({ legacyUnresolved: true });
		expect(state.acknowledged[first]?.declined).toBeUndefined();
		gateway.cancelRecoveryRetry();
	} finally {
		cleanupTimers();
	}
});

test("an empty legacy store seeds the replay floor on first identity adoption", async () => {
	const cursorPath = join(home, "fresh-db-identity", "recovery-cursor.json");
	const cleanupTimers = trackTimers();
	const gateway = wiredGateway(fakeChannel([]), { request: async () => ({}) }, cursorPath);
	try {
		gateway.adoptClient({
			request: async (verb: string) => (verb === "gateway.status" ? { database: { identity: "9:99" } } : {}),
		} as never);
		let state = await loadRecoveryCursors(cursorPath);
		for (let attempt = 0; attempt < 200 && state.gatewayDbIdentity === undefined; attempt++) {
			await settle(5);
			state = await loadRecoveryCursors(cursorPath);
		}
		expect(state.gatewayDbIdentity).toBe("9:99");
		expect(BigInt(state.recoveredThrough["channel-1"]!)).toBeLessThan(
			BigInt(snowflakeFromTimestamp(Date.now() - 29 * 86400000)),
		);
	} finally {
		cleanupTimers();
	}
});

test("a live image retry adopts the thread a crashed attempt already created", async () => {
	const directory = join(home, "live-image-thread-adopt");
	const cursorPath = join(directory, "recovery-cursor.json");
	await saveRecoveryCursors(cursorPath, { ...cursorState({}), gatewayDbIdentity: "test-db" });
	const cleanupTimers = trackTimers();
	const id = snowflakeFromTimestamp(Date.now() - RECOVERY_BOOTSTRAP_LOOKBACK_MS - 60_000);
	const inbound = Object.assign(
		message(id, {
			content: `<@${bot.id}> describe this`,
			attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
		}),
		{
			startThread: async () => {
				// The previous attempt created the thread and crashed before persisting the
				// request; Discord reports the duplicate instead of returning the thread.
				throw Object.assign(new Error("A thread has already been created for this message"), { code: 16_0004 });
			},
		},
	);
	const parent = { messages: { fetch: async (query: unknown) => (singleFetchId(query) !== undefined ? inbound : []) } };
	const adopted = { id, parentId: "channel-1", messages: { fetch: async () => [] } };
	const sent: Array<{ verb: string; params: Record<string, any> }> = [];
	const gateway = new ReconnectingGateway(
		"socket",
		{
			channels: { fetch: async (channelId: string) => (channelId === id ? adopted : parent) },
		} as never,
		{ tokenFile: "token", token: "redacted", configPath: "config", channels: { "channel-1": {} } } as never,
		undefined,
		undefined,
		cursorPath,
		() => bot,
		{
			request: async (verb: string, params: unknown) => {
				if (verb === "gateway.status") return { database: { identity: "test-db" } };
				sent.push({ verb, params: params as Record<string, any> });
				return { engaged: true, turnId: "turn-1" };
			},
			onChatMessage: () => () => {},
		} as never,
		async () => {},
		undefined,
		undefined,
		async () => ({ images: [{ data: "AQID", mimeType: "image/jpeg" as const }], notice: "" }),
	);
	try {
		await mkdir(directory, { recursive: true });
		await writeFile(
			join(directory, "image-outbox.json"),
			JSON.stringify([{ messageId: id, channelId: "channel-1", createdAt: Date.now(), live: true }]),
		);
		await gateway.recoverMissedMessages();
		const sends = sent.filter((entry) => entry.verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params.origin).toMatchObject({
			platform: "discord",
			kind: "thread",
			conversationId: id,
			parentId: "channel-1",
		});
	} finally {
		cleanupTimers();
	}
});

test("a database-identity rewind never lands inside a running recovery pass", async () => {
	const cursorPath = join(home, "rewind-during-pass", "recovery-cursor.json");
	const cleanupTimers = trackTimers();
	const legacy = snowflakeFromTimestamp(Date.now() - 60_000);
	await saveRecoveryCursors(cursorPath, { ...cursorState({ "channel-1": legacy }), gatewayDbIdentity: "test-db" });
	let releaseHistory!: () => void;
	const historyGate = new Promise<void>((resolve) => {
		releaseHistory = resolve;
	});
	let historyStarted!: () => void;
	const started = new Promise<void>((resolve) => {
		historyStarted = resolve;
	});
	const channel = {
		messages: {
			fetch: async (query: unknown) => {
				if (singleFetchId(query) !== undefined) return undefined;
				historyStarted();
				await historyGate;
				return [];
			},
		},
	};
	const gateway = wiredGateway(channel as never, { request: async () => ({}) }, cursorPath);
	try {
		const pass = gateway.recoverMissedMessages();
		await started;
		// A status poll observes the new identity while the pass is in flight. It must
		// not rewind now: the pass still holds the pre-rewind watermark and would
		// re-advance the channel after the rewind.
		gateway.adoptClient({
			request: async (verb: string) => (verb === "gateway.status" ? { database: { identity: "4:2" } } : {}),
		} as never);
		await settle(50);
		expect((await loadRecoveryCursors(cursorPath)).gatewayDbIdentity).toBe("test-db");
		releaseHistory();
		await pass;
		expect((await loadRecoveryCursors(cursorPath)).gatewayDbIdentity).toBe("test-db");

		// The next pass reconciles first, then walks history from the rewound floor.
		await gateway.recoverMissedMessages();
		await gateway.cursorsFlushed;
		const state = await loadRecoveryCursors(cursorPath);
		expect(state.gatewayDbIdentity).toBe("4:2");
		expect(state.recoveredThrough["channel-1"]).not.toBe(legacy);
		expect(snowflakeIsAfter(legacy, state.recoveredThrough["channel-1"] as string)).toBe(true);
	} finally {
		releaseHistory();
		cleanupTimers();
	}
});

test("two recovery triggers sharing an identity check start one pass", async () => {
	const cursorPath = join(home, "single-flight-pass", "recovery-cursor.json");
	const cleanupTimers = trackTimers();
	let historyFetches = 0;
	const channel = {
		messages: {
			fetch: async (query: unknown) => {
				if (singleFetchId(query) !== undefined) return undefined;
				historyFetches++;
				return [];
			},
		},
	};
	let releaseStatus!: () => void;
	const statusGate = new Promise<void>((resolve) => {
		releaseStatus = resolve;
	});
	let statusStarted!: () => void;
	const started = new Promise<void>((resolve) => {
		statusStarted = resolve;
	});
	const gateway = wiredGateway(channel as never, { request: async () => ({}) }, cursorPath);
	try {
		gateway.adoptClient({
			request: async (verb: string) => {
				if (verb === "gateway.status") {
					statusStarted();
					await statusGate;
					return { database: { identity: "test-db" } };
				}
				return {};
			},
		} as never);
		await started;
		// Both triggers wait on the same in-flight identity check. The first to resume
		// owns the pass; the second must re-test the latch rather than start a second.
		const first = gateway.recoverMissedMessages();
		const second = gateway.recoverMissedMessages();
		await settle(20);
		releaseStatus();
		await Promise.all([first, second]);
		await settle(50);
		expect(historyFetches).toBe(1);
	} finally {
		releaseStatus();
		cleanupTimers();
	}
});

test("resetting acknowledged ids allows a restored database to replay them", async () => {
	const gate = new RecoveryGate();
	expect(await gate.join("message-1", async () => "acked")).toBe("acked");
	expect(gate.acked("message-1")).toBe(true);
	gate.resetAcknowledged();
	expect(gate.acked("message-1")).toBe(false);
	expect(await gate.join("message-1", async () => "acked")).toBe("acked");
});

test("a persisted image request replays joined-thread history verbatim after restart", async () => {
	const cursorPath = join(home, "joined-thread-image-restart", "recovery-cursor.json");
	const cleanupTimers = trackTimers();
	await saveRecoveryCursors(cursorPath, cursorState({}));
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const replyId = snowflakeFromTimestamp(now - 45_000);
	const trigger = Object.assign(joinRaceTrigger(triggerId, `<@${bot.id}> inspect image`), {
		createdTimestamp: now - 60_001,
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	});
	const reply = Object.assign(
		nonEngagingReply(replyId, "before the trigger", triggerId, {
			author: { id: "human-2", username: "bob" },
			createdTimestamp: now - 45_000,
		}),
		{ createdTimestamp: now - 45_000 },
	);
	const parent = fakeChannel([trigger]);
	const joinedThread = Object.assign(fakeChannel([trigger, reply]), { id: triggerId, parentId: "channel-1" });
	const firstSends: ChatSendParamsLite[] = [];
	const replaySends: ChatSendParamsLite[] = [];
	let preparations = 0;
	const prepareImages = async () => {
		preparations++;
		return { images: [{ data: "AQID", mimeType: "image/jpeg" as const }], notice: "" };
	};
	const first = gatewayWithDiscord(
		{
			channels: {
				fetch: async (id: string) => {
					if (id === "channel-1") return parent;
					return id === triggerId ? joinedThread : undefined;
				},
			},
		},
		{
			request: async (verb: string, params?: unknown) => {
				if (verb !== "chat.send") return {};
				firstSends.push(params as ChatSendParamsLite);
				throw new Error("connection lost before gateway acceptance");
			},
		},
		cursorPath,
		{ "channel-1": {} },
		() => bot,
		prepareImages,
	);
	try {
		const engagement = decideInbound(trigger, bot, undefined);
		if (!engagement) throw new Error("expected mention engagement");
		expect(await first.processImage(trigger, engagement)).toBe("unavailable");
		expect(preparations).toBe(1);
		expect(firstSends).toHaveLength(1);
		expect(firstSends[0]?.history?.map((entry) => entry.messageId)).toEqual([replyId]);

		const outboxPath = join(dirname(cursorPath), "image-outbox.json");
		const persisted = JSON.parse(await readFile(outboxPath, "utf8")) as Array<{
			request?: { history?: ChatHistoryEntryLite[] };
		}>;
		const persistedHistory = persisted.find((entry) => entry.request?.history)?.request?.history;
		expect(persistedHistory).toEqual(firstSends[0]?.history ? [...firstSends[0].history] : undefined);

		const restarted = gatewayWithDiscord(
			{
				channels: {
					fetch: async (id: string) => {
						if (id === "channel-1") return parent;
						return id === triggerId ? joinedThread : undefined;
					},
				},
			},
			{
				request: async (verb: string, params?: unknown) => {
					if (verb !== "chat.send") return {};
					replaySends.push(params as ChatSendParamsLite);
					return { engaged: true, turnId: "turn-replay" };
				},
			},
			cursorPath,
			{ "channel-1": {} },
			() => bot,
			async () => {
				throw new Error("persisted requests must not be prepared again");
			},
		);
		await restarted.recoverMissedMessages();
		expect(preparations).toBe(1);
		expect(replaySends).toHaveLength(1);
		expect(replaySends[0]).toEqual(firstSends[0]);
		expect(replaySends[0]?.history?.map((entry) => entry.messageId)).toEqual([replyId]);
	} finally {
		first.cancelRecoveryRetry();
		cleanupTimers();
	}
});

test("a live image that loses the thread-creation race retries into the joined thread and releases its child barrier", async () => {
	const cursorPath = join(home, "image-thread-race", "recovery-cursor.json");
	const cleanupTimers = trackTimers();
	const originalError = console.error;
	console.error = () => {};
	const now = Date.now();
	const triggerId = snowflakeFromTimestamp(now - 60_000);
	const existingId = snowflakeFromTimestamp(now - 45_000);
	const childId = snowflakeFromTimestamp(now - 30_000);
	let startThreadCalls = 0;
	const trigger = Object.assign(joinRaceTrigger(triggerId, `<@${bot.id}> inspect image`), {
		createdTimestamp: now - 60_001,
		attachments: [{ name: "photo.png", contentType: "image/png", url: "https://cdn.discordapp.com/photo.png" }],
	});
	const race = trigger as unknown as { startThread: () => Promise<{ id: string }> };
	const originalStartThread = race.startThread;
	race.startThread = async () => {
		startThreadCalls++;
		return originalStartThread();
	};
	const existingReply = message(existingId, {
		content: `before the trigger <@${bot.id}>`,
		author: { id: "human-1", username: "human-1", bot: false } as never,
		channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
		mentions: { has: (user: unknown) => user === bot },
	});
	const child = message(childId, {
		content: `<@${bot.id}> follow up`,
		author: { id: "human-1" },
		channel: { id: triggerId, type: 11, parentId: "channel-1" } as never,
		mentions: { has: (user: unknown) => user === bot },
	});
	const parent = fakeChannel([trigger]);
	const joinedThread = Object.assign(fakeChannel([existingReply]), { id: triggerId, parentId: "channel-1" });
	const sent: ChatSendParamsLite[] = [];
	let rootAttempted!: () => void;
	const rootAttemptedPromise = new Promise<void>((resolve) => {
		rootAttempted = resolve;
	});
	let failFirstTriggerSend = true;
	const client = {
		request: async (verb: string, params?: unknown) => {
			if (verb !== "chat.send") return {};
			const parsed = params as ChatSendParamsLite;
			sent.push(parsed);
			const messageId = parsed.messageId as string;
			if (messageId === triggerId && failFirstTriggerSend) {
				failFirstTriggerSend = false;
				rootAttempted();
				throw new Error("gateway down");
			}
			return { engaged: true, turnId: messageId === triggerId ? "turn-root" : "turn-child" };
		},
	};
	let preparations = 0;
	const gateway = gatewayWithDiscord(
		{
			channels: {
				fetch: async (id: string) => {
					if (id === "channel-1") return parent;
					return id === triggerId ? joinedThread : undefined;
				},
			},
		},
		client,
		cursorPath,
		{ "channel-1": {} },
		() => bot,
		async () => {
			preparations++;
			return { images: [{ data: "AQID", mimeType: "image/jpeg" as const }], notice: "" };
		},
	);
	const handler = createDiscordMessageCreateHandler(gateway, {
		getBotUser: () => bot,
		channels: { "channel-1": {} },
		voice: undefined,
		prepareImages: async () => ({ images: [] }),
	});
	try {
		handler(trigger);
		await rootAttemptedPromise;
		await settle(20);
		expect(startThreadCalls).toBe(1);
		// Reconnect after the failed root send. The joined thread origin is already
		// durable in the image outbox, so the retry must not start a second thread.
		gateway.adoptClient(client as never);
		handler(child);
		await settle(30);
		expect(sent.map((entry) => entry.messageId)).toEqual([triggerId]);
		await gateway.recoverMissedMessages();
		for (let attempt = 0; attempt < 200 && sent.length < 3; attempt++) await Bun.sleep(5);
		expect(sent.map((entry) => entry.messageId)).toEqual([triggerId, triggerId, childId]);
		for (const rootAttempt of sent.filter((entry) => entry.messageId === triggerId)) {
			expect(rootAttempt.origin).toMatchObject({
				platform: "discord",
				kind: "thread",
				conversationId: triggerId,
				parentId: "channel-1",
			});
			expect(rootAttempt.images).toHaveLength(1);
			expect(rootAttempt.history?.map((entry) => entry.messageId)).toEqual([existingId]);
		}
		expect(startThreadCalls).toBe(1);
		expect(preparations).toBe(1);
	} finally {
		gateway.cancelRecoveryRetry();
		cleanupTimers();
		console.error = originalError;
	}
});

test("declined acknowledgement overflow is bounded by count and bytes", () => {
	const now = Date.now();
	const originKey = "discord/channel/channel-1";
	const ids = Array.from({ length: RECOVERY_DECLINED_ACKNOWLEDGED_CAP }, (_, index) =>
		snowflakeFromTimestamp(now - 120_000 + index),
	);
	const acknowledged = Object.fromEntries(
		ids.map((id, index) => [id, { seq: index + 1, declined: true as const, originKey }]),
	);
	const full: RecoveryCursorState = {
		...cursorState({}),
		sequence: ids.length,
		acknowledged,
	};
	const fresh = snowflakeFromTimestamp(now - 10_000);
	const refused = recordDeclinedAcknowledged(full, fresh, originKey);
	expect(refused.acknowledged[fresh]).toBeUndefined();
	expect(Object.keys(refused.acknowledged)).toHaveLength(RECOVERY_DECLINED_ACKNOWLEDGED_CAP);

	const { [ids[0] as string]: _removed, ...underCapAcknowledged } = acknowledged;
	const underCap: RecoveryCursorState = { ...full, acknowledged: underCapAcknowledged };
	const admitted = recordDeclinedAcknowledged(underCap, fresh, originKey);
	expect(admitted.acknowledged[fresh]).toMatchObject({ declined: true, originKey });

	const bytesCap = 200;
	const tooLarge = recordDeclinedAcknowledged(
		cursorState({}),
		fresh,
		"x".repeat(400),
		RECOVERY_ACKNOWLEDGED_CAP,
		RECOVERY_DECLINED_ACKNOWLEDGED_CAP,
		bytesCap,
	);
	expect(tooLarge.acknowledged[fresh]).toBeUndefined();
	const withinBytes = recordDeclinedAcknowledged(
		cursorState({}),
		fresh,
		originKey,
		RECOVERY_ACKNOWLEDGED_CAP,
		RECOVERY_DECLINED_ACKNOWLEDGED_CAP,
		bytesCap,
	);
	expect(withinBytes.acknowledged[fresh]).toMatchObject({ declined: true, originKey });

	const cumulativeCap = 150;
	const firstBytes = recordDeclinedAcknowledged(
		cursorState({}),
		snowflakeFromTimestamp(now - 20_000),
		originKey,
		RECOVERY_ACKNOWLEDGED_CAP,
		RECOVERY_DECLINED_ACKNOWLEDGED_CAP,
		cumulativeCap,
	);
	expect(firstBytes.acknowledged[snowflakeFromTimestamp(now - 20_000)]).toBeDefined();
	const overCumulativeBytes = recordDeclinedAcknowledged(
		firstBytes,
		snowflakeFromTimestamp(now - 15_000),
		originKey,
		RECOVERY_ACKNOWLEDGED_CAP,
		RECOVERY_DECLINED_ACKNOWLEDGED_CAP,
		cumulativeCap,
	);
	expect(overCumulativeBytes.acknowledged[snowflakeFromTimestamp(now - 15_000)]).toBeUndefined();
	expect(overCumulativeBytes.acknowledged[snowflakeFromTimestamp(now - 20_000)]).toBeDefined();

	const expiredId = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS - 60_000);
	const expired = recordDeclinedAcknowledged(cursorState({}), expiredId, originKey);
	expect(expired.acknowledged[expiredId]).toBeUndefined();
});

test("a declined acknowledgement fallback is not evicted by later acknowledgements within the replay horizon", () => {
	const now = Date.now();
	const declinedId = snowflakeFromTimestamp(now - 60_000);
	const laterOne = snowflakeFromTimestamp(now - 50_000);
	const laterTwo = snowflakeFromTimestamp(now - 40_000);
	const initial: RecoveryCursorState = {
		recoveredThrough: {},
		quarantined: {},
		knownDms: {},
		attempts: {},
		acknowledged: {},
		deadLetters: [],
		deadLetterDigest: {},
		sequence: 0,
	};
	let state = recordDeclinedAcknowledged(initial, declinedId, "discord/channel/channel-1", 2);
	state = recordAcknowledged(state, laterOne, "discord/channel/channel-1", 2);
	state = recordAcknowledged(state, laterTwo, "discord/channel/channel-1", 2);
	expect(state.acknowledged[declinedId]).toMatchObject({
		declined: true,
		originKey: "discord/channel/channel-1",
	});
	expect(state.acknowledged[laterOne]).toBeUndefined();
	expect(state.acknowledged[laterTwo]).toBeDefined();
});

test("expiring unresolved legacy ACKs checkpoints only their own conversation boundary before dropping them", () => {
	const now = Date.now();
	const expired = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS - 60_000);
	const expiredLater = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS - 30_000);
	const recent = snowflakeFromTimestamp(now - 60_000);
	const staleA = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS - 120_000);
	const staleB = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS - 180_000);
	const staleThreadB = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS - 150_000);
	const aheadA = snowflakeFromTimestamp(now - 120_000);
	const initial: RecoveryCursorState = {
		...cursorState({ "channel-a": staleA, "channel-b": staleB, "channel-ahead": aheadA }),
		quarantined: { "thread-b": { watermark: staleThreadB, seq: 1 } },
		acknowledged: {
			[expired]: { seq: 1, legacyUnresolved: true, originKey: "discord/channel/channel-a" },
			[expiredLater]: { seq: 2, legacyUnresolved: true, originKey: "discord/channel/channel-a" },
			[recent]: { seq: 3, legacyUnresolved: true, originKey: "discord/channel/channel-a" },
		},
		sequence: 3,
	};
	const next = expireUnresolvedLegacyAcknowledgements(initial, now);
	expect(next.acknowledged[expired]).toBeUndefined();
	expect(next.acknowledged[expiredLater]).toBeUndefined();
	expect(next.acknowledged[recent]).toMatchObject({ seq: 3, legacyUnresolved: true });
	expect(next.recoveredThrough["channel-a"]).toBe(expiredLater);
	expect(next.recoveredThrough["channel-b"]).toBe(staleB);
	expect(next.recoveredThrough["channel-ahead"]).toBe(aheadA);
	expect(next.quarantined["thread-b"]?.watermark).toBe(staleThreadB);
	expect(next.deadLetters).toMatchObject([
		{
			messageId: expiredLater,
			conversationId: "discord/channel/channel-a",
			summary: expect.stringContaining("2 message(s)"),
		},
	]);
	expect(expireUnresolvedLegacyAcknowledgements(next, now)).toBe(next);
	// Recording a new acknowledgement after expiry preserves the same scoped state.
	const fresh = snowflakeFromTimestamp(now - 10_000);
	const recorded = recordAcknowledged(initial, fresh, "discord/channel/channel-b");
	expect(recorded.acknowledged[expired]).toBeUndefined();
	expect(recorded.acknowledged[fresh]).toBeDefined();
	expect(recorded.recoveredThrough["channel-a"]).toBe(expiredLater);
	expect(recorded.recoveredThrough["channel-b"]).toBe(staleB);
	expect(recorded.quarantined["thread-b"]?.watermark).toBe(staleThreadB);
});

test("expiring an unresolved legacy ACK without origin provenance leaves every watermark untouched", () => {
	const now = Date.now();
	const expired = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS - 60_000);
	const staleA = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS - 120_000);
	const staleB = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS - 180_000);
	const initial: RecoveryCursorState = {
		...cursorState({ "channel-a": staleA, "channel-b": staleB }),
		quarantined: { "thread-b": { watermark: staleB, seq: 1 } },
		acknowledged: { [expired]: { seq: 1, legacyUnresolved: true } },
		sequence: 1,
	};
	const next = expireUnresolvedLegacyAcknowledgements(initial, now);
	expect(next).toBe(initial);
	expect(next.acknowledged[expired]).toMatchObject({ seq: 1, legacyUnresolved: true });
	expect(next.recoveredThrough).toEqual({ "channel-a": staleA, "channel-b": staleB });
	expect(next.quarantined["thread-b"]?.watermark).toBe(staleB);
});

test("expiring a Discord thread-starter ACK advances its thread and parent-channel aliases", () => {
	const now = Date.now();
	const messageId = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS - 60_000);
	const staleThread = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS - 120_000);
	const staleParent = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS - 180_000);
	const untouched = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS - 240_000);
	const threadOrigin = `discord/thread/${messageId}/parent=parent-chan`;
	const threadState: RecoveryCursorState = {
		...cursorState({ [messageId]: staleThread, "parent-chan": staleParent, untouched }),
		acknowledged: { [messageId]: { seq: 1, legacyUnresolved: true, originKey: threadOrigin } },
		sequence: 1,
	};
	const afterThread = expireUnresolvedLegacyAcknowledgements(threadState, now);
	expect(afterThread.acknowledged[messageId]).toBeUndefined();
	expect(afterThread.recoveredThrough[messageId]).toBe(messageId);
	expect(afterThread.recoveredThrough["parent-chan"]).toBe(messageId);
	expect(afterThread.recoveredThrough.untouched).toBe(untouched);
	expect(afterThread.deadLetters).toMatchObject([{ messageId, conversationId: threadOrigin }]);

	const channelState: RecoveryCursorState = {
		...cursorState({ "parent-chan": staleParent, [messageId]: staleThread, untouched }),
		acknowledged: {
			[messageId]: { seq: 1, legacyUnresolved: true, originKey: "discord/channel/parent-chan" },
		},
		sequence: 1,
	};
	const afterChannel = expireUnresolvedLegacyAcknowledgements(channelState, now);
	expect(afterChannel.recoveredThrough["parent-chan"]).toBe(messageId);
	expect(afterChannel.recoveredThrough[messageId]).toBe(messageId);
	expect(afterChannel.recoveredThrough.untouched).toBe(untouched);

	const nonStarterThread = `discord/thread/thread-42/parent=parent-chan`;
	const nonStarterState: RecoveryCursorState = {
		...cursorState({ "thread-42": staleThread, "parent-chan": staleParent, untouched }),
		acknowledged: {
			[messageId]: { seq: 1, legacyUnresolved: true, originKey: nonStarterThread },
		},
		sequence: 1,
	};
	const afterNonStarter = expireUnresolvedLegacyAcknowledgements(nonStarterState, now);
	expect(afterNonStarter.recoveredThrough["thread-42"]).toBe(messageId);
	expect(afterNonStarter.recoveredThrough["parent-chan"]).toBe(staleParent);
	expect(afterNonStarter.recoveredThrough.untouched).toBe(untouched);
});

test("expiring an unresolved legacy ACK with malformed origin provenance is held unchanged", () => {
	const now = Date.now();
	const expired = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS - 60_000);
	const staleA = snowflakeFromTimestamp(now - IMAGE_REPLAY_RETENTION_MS - 120_000);
	const initial: RecoveryCursorState = {
		...cursorState({ "channel-a": staleA }),
		acknowledged: {
			[expired]: { seq: 1, legacyUnresolved: true, originKey: "discord/channel" },
		},
		sequence: 1,
	};
	const next = expireUnresolvedLegacyAcknowledgements(initial, now);
	expect(next).toBe(initial);
	expect(next.recoveredThrough["channel-a"]).toBe(staleA);
	expect(next.acknowledged[expired]).toMatchObject({ legacyUnresolved: true, originKey: "discord/channel" });
});

test("unknown-payload fences are bounded by count and replay horizon and then age out as ordinary acknowledgements", () => {
	const now = Date.now();
	const idAt = (ms: number) => String((BigInt(ms) - 1_420_070_400_000n) << 22n);
	const aged = idAt(now - 31 * 24 * 60 * 60 * 1000);
	const recent = [3, 2, 1].map((minutes) => idAt(now - minutes * 60_000));
	let state = cursorState({});
	for (const id of [aged, ...recent]) state = recordAcknowledged(state, id, "discord/dm/one");
	for (const id of [aged, ...recent]) state = recordPayloadUnknownAcknowledged(state, id, 2, now);
	const fenced = () => Object.keys(state.acknowledged).filter((id) => state.acknowledged[id]?.payloadUnknown === true);
	expect(Object.keys(state.acknowledged).sort()).toEqual([aged, ...recent].sort());
	expect(fenced().sort()).toEqual(recent.slice(1).sort());

	// The ordinary cap evicts released fences first and keeps the protected ones.
	state = recordAcknowledged(state, idAt(now), "discord/dm/one", 3);
	expect(state.acknowledged[aged]).toBeUndefined();
	expect(state.acknowledged[recent[0] as string]).toBeUndefined();
	expect(fenced().sort()).toEqual(recent.slice(1).sort());
});
