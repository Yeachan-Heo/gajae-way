import { expect, test } from "bun:test";
import type { ChatMessagePayload, ChatProgressPayload, OriginRef } from "@gajae-gateway/protocol";
import { SlackApiError } from "../src/api";
import { LIVE_REPLY_MAX_ENTRIES, LIVE_REPLY_TTL_MS, type LiveDeliveryInput, LiveReplyTracker } from "../src/live-reply";
import { type GatewayClientLike, settleSlackDelivery, subscribeSlackProgress } from "../src/main";
import { SLACK_MESSAGE_LIMIT } from "../src/mrkdwn";

const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C1" };

class LiveApi {
	readonly posts: unknown[][] = [];
	readonly updates: unknown[][] = [];
	postFailure?: Error;
	updateFailure?: Error;
	#seq = 0;
	async postMessage(channel: string, text: string, threadTs?: string) {
		this.posts.push([channel, text, threadTs]);
		if (this.postFailure) throw this.postFailure;
		this.#seq += 1;
		return { channel, ts: `1.00${this.#seq}` };
	}
	async updateMessage(channel: string, ts: string, text: string) {
		this.updates.push([channel, ts, text]);
		if (this.updateFailure) throw this.updateFailure;
	}
	async addReaction(_channel: string, _ts: string, _name: string) {}
	async removeReaction(_channel: string, _ts: string, _name: string) {}
}

const part = (extra: Partial<LiveDeliveryInput> = {}): LiveDeliveryInput => ({
	turnId: "turn",
	deliveryId: "d1",
	channel: "C1",
	text: "one",
	final: false,
	...extra,
});

const tracker = (api: LiveApi, now: () => number = Date.now) => new LiveReplyTracker(api, { error: () => {} }, now);

test("live reply posts the first mid-turn part and folds later parts in order", async () => {
	const api = new LiveApi();
	const live = tracker(api);
	expect(await live.deliver(part())).toEqual({ kind: "posted", message: { channel: "C1", ts: "1.001", text: "one" } });
	expect(api.posts).toEqual([["C1", "one", undefined]]);
	expect(await live.deliver(part({ deliveryId: "d2", text: "two" }))).toEqual({
		kind: "folded",
		message: { channel: "C1", ts: "1.001", text: "one\n\ntwo" },
	});
	expect(api.updates).toEqual([["C1", "1.001", "one\n\ntwo"]]);
	expect(await live.deliver(part({ deliveryId: "d3", text: "three", final: true }))).toMatchObject({ kind: "folded" });
	expect(api.updates.at(-1)).toEqual(["C1", "1.001", "one\n\ntwo\n\nthree"]);
	expect(live.tracked("turn")).toBe(false);
	// The turn is over: a further part posts as an ordinary message.
	expect(await live.deliver(part({ deliveryId: "d4", text: "late" }))).toEqual({ kind: "untracked" });
	expect(api.updates).toHaveLength(2);
});

test("live reply threads the first post and ignores later threading directives", async () => {
	const api = new LiveApi();
	const live = tracker(api);
	await live.deliver(part({ text: "one", threadTs: "1.000" }));
	expect(api.posts).toEqual([["C1", "one", "1.000"]]);
	await live.deliver(part({ deliveryId: "d2", text: "two", threadTs: "9.999" }));
	expect(api.updates).toEqual([["C1", "1.001", "one\n\ntwo"]]);
});

test("a single-part turn never opens an entry", async () => {
	const api = new LiveApi();
	const live = tracker(api);
	expect(await live.deliver(part({ text: "the answer", final: true }))).toEqual({ kind: "untracked" });
	expect(api.posts).toEqual([]);
	expect(api.updates).toEqual([]);
});

test("a ledger replay of an applied part re-confirms without a platform call", async () => {
	const api = new LiveApi();
	const live = tracker(api);
	await live.deliver(part());
	await live.deliver(part({ deliveryId: "d2", text: "two" }));
	await live.close("turn");
	// The turn ended but d2's confirm may have been lost: the replay is answered
	// with the original live message so the caller can confirm its platform id.
	expect(await live.deliver(part({ deliveryId: "d2", text: "[recovered - may be a duplicate] two" }))).toEqual({
		kind: "replayed",
		message: { channel: "C1", ts: "1.001", text: "one\n\ntwo" },
	});
	expect(api.updates).toHaveLength(1);
});

test("an unapplied middle part retries into its stored position, not after its neighbours", async () => {
	const api = new LiveApi();
	const live = tracker(api);
	await live.deliver(part());
	// d2's edit fails ambiguously: the part is not applied, the delivery fails upstream.
	api.updateFailure = new Error("transport died before the response");
	await expect(live.deliver(part({ deliveryId: "d2", text: "two" }))).rejects.toThrow("transport died");
	api.updateFailure = undefined;
	// d3 applies without the missing part.
	await live.deliver(part({ deliveryId: "d3", text: "three" }));
	expect(api.updates.at(-1)).toEqual(["C1", "1.001", "one\n\nthree"]);
	// The ledger retries d2 with a duplicate-warning prefix; the stored position
	// and the original (unprefixed) text are used, so nothing is duplicated.
	await live.deliver(part({ deliveryId: "d2", text: "[recovered - may be a duplicate] two" }));
	expect(api.updates.at(-1)).toEqual(["C1", "1.001", "one\n\ntwo\n\nthree"]);
});

test("a render that would exceed the message limit seals the entry", async () => {
	const api = new LiveApi();
	const live = tracker(api);
	await live.deliver(part({ text: "short" }));
	const huge = "x".repeat(SLACK_MESSAGE_LIMIT);
	expect(await live.deliver(part({ deliveryId: "d2", text: huge }))).toEqual({ kind: "untracked" });
	expect(api.updates).toEqual([]);
	// Sealed: later parts post as ordinary messages too.
	expect(await live.deliver(part({ deliveryId: "d3", text: "tail" }))).toEqual({ kind: "untracked" });
	expect(live.tracked("turn")).toBe(false);
});

test("a Slack refusal to edit seals the entry", async () => {
	const api = new LiveApi();
	const live = tracker(api);
	await live.deliver(part());
	api.updateFailure = new SlackApiError(200, "message_not_found");
	expect(await live.deliver(part({ deliveryId: "d2", text: "two" }))).toEqual({ kind: "untracked" });
	api.updateFailure = undefined;
	expect(await live.deliver(part({ deliveryId: "d3", text: "three" }))).toEqual({ kind: "untracked" });
	// Only the refused d2 edit was attempted; the sealed entry never edits again.
	expect(api.updates).toHaveLength(1);
});

test("a first-part post failure drops the reservation so a retry can re-open", async () => {
	const api = new LiveApi();
	const live = tracker(api);
	api.postFailure = new Error("post rejected");
	await expect(live.deliver(part())).rejects.toThrow("post rejected");
	api.postFailure = undefined;
	// The ledger retries the same delivery: it opens a fresh live message.
	expect(await live.deliver(part())).toMatchObject({ kind: "posted" });
	// The stub records the refused attempt too: rejection, then the retry's post.
	expect(api.posts).toHaveLength(2);
});

test("concurrent parts of one turn apply in arrival order", async () => {
	const api = new LiveApi();
	const live = tracker(api);
	await live.deliver(part());
	await Promise.all([
		live.deliver(part({ deliveryId: "d2", text: "two" })),
		live.deliver(part({ deliveryId: "d3", text: "three" })),
	]);
	expect(api.updates.map((update) => update[2])).toEqual(["one\n\ntwo", "one\n\ntwo\n\nthree"]);
});

test("close drains an opening post and queued edits before sealing and preserving replay", async () => {
	let release!: () => void;
	const blocked = new Promise<void>((resolve) => {
		release = resolve;
	});
	const api = new LiveApi();
	const post = api.postMessage.bind(api);
	api.postMessage = async (...args) => {
		await blocked;
		return post(...args);
	};
	const live = tracker(api);
	const opening = live.deliver(part());
	const second = live.deliver(part({ deliveryId: "d2", text: "two" }));
	const third = live.deliver(part({ deliveryId: "d3", text: "three" }));
	let closed = false;
	const closing = live.close("turn").then(() => {
		closed = true;
	});
	const late = live.deliver(part({ deliveryId: "late", text: "late" }));
	await Promise.resolve();
	expect(closed).toBe(false);
	release();
	expect(await opening).toMatchObject({ kind: "posted" });
	expect(await second).toMatchObject({ kind: "folded" });
	expect(await third).toMatchObject({ kind: "folded" });
	await closing;
	expect(await late).toEqual({ kind: "untracked" });
	expect(api.updates.map((update) => update[2])).toEqual(["one\n\ntwo", "one\n\ntwo\n\nthree"]);
	expect(await live.deliver(part({ deliveryId: "d2", text: "replayed" }))).toEqual({
		kind: "replayed",
		message: { channel: "C1", ts: "1.001", text: "one\n\ntwo\n\nthree" },
	});
	expect(api.updates).toHaveLength(2);
});

test("close waits for a failed in-flight edit and keeps applied parts replayable", async () => {
	let release!: () => void;
	const blocked = new Promise<void>((resolve) => {
		release = resolve;
	});
	const api = new LiveApi();
	const live = tracker(api);
	await live.deliver(part());
	api.updateMessage = async () => {
		await blocked;
		throw new Error("edit failed");
	};
	const editing = live.deliver(part({ deliveryId: "d2", text: "two" }));
	const failed = editing.catch((error: unknown) => error);
	await Promise.resolve();
	let closed = false;
	const closing = live.close("turn").then(() => {
		closed = true;
	});
	await Promise.resolve();
	expect(closed).toBe(false);
	release();
	const error = await failed;
	expect(error).toBeInstanceOf(Error);
	expect((error as Error).message).toBe("edit failed");
	await closing;
	expect(await live.deliver(part())).toEqual({
		kind: "replayed",
		message: { channel: "C1", ts: "1.001", text: "one" },
	});
	expect(await live.deliver(part({ deliveryId: "d2", text: "two" }))).toEqual({ kind: "untracked" });
});

test("entries expire after the TTL and the table evicts the least recently touched", async () => {
	let clock = 1_000;
	const api = new LiveApi();
	const live = tracker(api, () => clock);
	await live.deliver(part({ turnId: "old" }));
	clock += LIVE_REPLY_TTL_MS + 1;
	// The sweep runs on the next deliver; the expired turn opens a fresh message.
	expect(await live.deliver(part({ turnId: "old", deliveryId: "d2", text: "again" }))).toMatchObject({
		kind: "posted",
	});
	expect(api.posts).toHaveLength(2);
	for (let index = 0; index < LIVE_REPLY_MAX_ENTRIES; index += 1) {
		await live.deliver(part({ turnId: `fill-${index}`, deliveryId: `f${index}`, text: "x" }));
	}
	// The table is at capacity: the next open evicts the least recently touched
	// turn, while a turn still inside the table keeps folding.
	await live.deliver(part({ turnId: "one-more", deliveryId: "m1", text: "x" }));
	expect(await live.deliver(part({ turnId: "one-more", deliveryId: "m2", text: "y" }))).toMatchObject({
		kind: "folded",
	});
	expect(await live.deliver(part({ turnId: "fill-0", deliveryId: "f0b", text: "z" }))).toMatchObject({
		kind: "posted",
	});
});

class Gateway implements GatewayClientLike {
	readonly requests: { verb: string; params: unknown }[] = [];
	readonly progressHandlers = new Set<(progress: ChatProgressPayload) => void>();
	async request<T = unknown>(verb: string, params?: unknown): Promise<T> {
		this.requests.push({ verb, params });
		return {} as T;
	}
	onChatMessage() {
		return () => {};
	}
	onChatProgress(handler: (progress: ChatProgressPayload) => void) {
		this.progressHandlers.add(handler);
		return () => {
			this.progressHandlers.delete(handler);
		};
	}
}

const delivery = (extra: Partial<ChatMessagePayload> = {}): ChatMessagePayload => ({
	turnId: "turn",
	origin,
	role: "assistant",
	text: "hello",
	final: true,
	deliveryId: "delivery",
	...extra,
});

test("settleSlackDelivery folds a streaming turn into one message", async () => {
	const api = new LiveApi();
	const live = tracker(api);
	const gateway = new Gateway();
	await settleSlackDelivery(
		gateway,
		api,
		delivery({ text: "starting", deliveryId: "d1", final: false }),
		console,
		undefined,
		undefined,
		live,
	);
	await settleSlackDelivery(
		gateway,
		api,
		delivery({ text: "middle", deliveryId: "d2", final: false }),
		console,
		undefined,
		undefined,
		live,
	);
	await settleSlackDelivery(
		gateway,
		api,
		delivery({ text: "done", deliveryId: "d3", final: true }),
		console,
		undefined,
		undefined,
		live,
	);
	expect(api.posts).toEqual([["C1", "starting", undefined]]);
	expect(api.updates.map((update) => update[2])).toEqual(["starting\n\nmiddle", "starting\n\nmiddle\n\ndone"]);
	expect(gateway.requests).toEqual([
		{ verb: "delivery.confirm", params: { deliveryId: "d1", platformMessageId: "C1:1.001" } },
		{
			verb: "delivery.confirm",
			params: { deliveryId: "d2", platformMessageId: "C1:1.001", contextText: "starting\n\nmiddle" },
		},
		{
			verb: "delivery.confirm",
			params: { deliveryId: "d3", platformMessageId: "C1:1.001", contextText: "starting\n\nmiddle\n\ndone" },
		},
	]);
});

test("settleSlackDelivery posts normally when the tracker declines", async () => {
	const api = new LiveApi();
	const live = tracker(api);
	const gateway = new Gateway();
	// Single-part turn: untracked, ordinary post.
	await settleSlackDelivery(
		gateway,
		api,
		delivery({ text: "answer", final: true }),
		console,
		undefined,
		undefined,
		live,
	);
	expect(api.posts).toEqual([["C1", "answer", undefined]]);
	expect(api.updates).toEqual([]);
	expect(gateway.requests).toEqual([
		{ verb: "delivery.confirm", params: { deliveryId: "delivery", platformMessageId: "C1:1.001" } },
	]);
});

test("a reconnect replay confirms with the original live platform id when the first confirmation was not processed", async () => {
	const api = new LiveApi();
	const live = tracker(api);
	const gateway = new Gateway();
	let dropped = false;
	const request = gateway.request.bind(gateway);
	gateway.request = async <T = unknown>(verb: string, params?: unknown): Promise<T> => {
		if (verb === "delivery.confirm" && !dropped) {
			dropped = true;
			throw new Error("connection reset before confirmation");
		}
		return request<T>(verb, params);
	};
	await settleSlackDelivery(
		gateway,
		api,
		delivery({ text: "starting", deliveryId: "d1", final: false }),
		console,
		undefined,
		undefined,
		live,
	);
	gateway.requests.length = 0;
	// Reconnect replays the same delivery; the tracker already applied it.
	await settleSlackDelivery(
		gateway,
		api,
		delivery({ text: "[recovered - may be a duplicate] starting", deliveryId: "d1", final: false }),
		console,
		undefined,
		undefined,
		live,
	);
	expect(api.posts).toEqual([["C1", "starting", undefined]]);
	expect(gateway.requests).toEqual([
		{ verb: "delivery.confirm", params: { deliveryId: "d1", platformMessageId: "C1:1.001" } },
	]);
});

test("a live opening that posts one chunk before a definite refusal fails ambiguously", async () => {
	for (const refusedChunk of [1, 2]) {
		const api = new LiveApi();
		const live = tracker(api);
		const gateway = new Gateway();
		const post = api.postMessage.bind(api);
		let calls = 0;
		api.postMessage = async (...args) => {
			calls++;
			if (calls === refusedChunk) throw new SlackApiError(200, "channel_not_found");
			return post(...args);
		};
		await settleSlackDelivery(
			gateway,
			api,
			delivery({ text: "x".repeat(SLACK_MESSAGE_LIMIT + 10), final: false }),
			console,
			undefined,
			undefined,
			live,
		);
		expect(gateway.requests).toEqual([
			{
				verb: "delivery.fail",
				params: {
					deliveryId: "delivery",
					reason: expect.stringContaining("channel_not_found"),
					ambiguous: refusedChunk === 2,
				},
			},
		]);
		expect(api.posts).toHaveLength(refusedChunk - 1);
		expect(live.tracked("turn")).toBe(false);
	}
});

test("a partially posted live opening retains the Slack refusal as its cause", async () => {
	const api = new LiveApi();
	const live = tracker(api);
	const post = api.postMessage.bind(api);
	const refusal = new SlackApiError(200, "channel_not_found");
	let calls = 0;
	api.postMessage = async (...args) => {
		if (++calls === 2) throw refusal;
		return post(...args);
	};
	const error = await live.deliver(part({ text: "x".repeat(SLACK_MESSAGE_LIMIT + 10) })).catch((caught) => caught);
	expect(error).toBeInstanceOf(Error);
	expect(error.cause).toBe(refusal);
});

test("the final progress tick closes the live entry even without a terminal delivery", async () => {
	const api = new LiveApi();
	const live = tracker(api);
	const gateway = new Gateway();
	await live.deliver(part({ text: "working" }));
	const off = subscribeSlackProgress(gateway, undefined, { error: () => {} }, live);
	for (const handler of gateway.progressHandlers)
		handler({
			turnId: "turn",
			origin,
			elapsedMs: 1_000,
			toolCalls: 0,
			outputTokens: 0,
			final: true,
		});
	off();
	for (let attempt = 0; attempt < 100 && live.tracked("turn"); attempt++) await Bun.sleep(5);
	expect(live.tracked("turn")).toBe(false);
	expect(await live.deliver(part({ deliveryId: "d2", text: "late" }))).toEqual({ kind: "untracked" });
});

test("a live message is reported to the posted-message hook when it opens and each time it folds", async () => {
	const api = new LiveApi();
	const live = tracker(api);
	const remembered: unknown[][] = [];
	const posted = { remember: (...args: unknown[]) => void remembered.push(args) };
	const requests: unknown[] = [];
	const gateway = { request: async (verb: string, params: unknown) => void requests.push([verb, params]) } as never;
	const message = (deliveryId: string, text: string, final = false): ChatMessagePayload => ({
		turnId: "turn",
		origin,
		role: "assistant",
		text,
		final,
		deliveryId,
	});
	await settleSlackDelivery(gateway, api, message("d1", "one"), console, undefined, undefined, live, posted);
	await settleSlackDelivery(gateway, api, message("d2", "two"), console, undefined, undefined, live, posted);
	expect(remembered).toEqual([
		[origin, "C1", "1.001", "one", undefined],
		[origin, "C1", "1.001", "one\n\ntwo", undefined],
	]);
});

test("every chunk of a long live opening is reported as it lands, even when a later chunk fails", async () => {
	const api = new LiveApi();
	const live = tracker(api);
	const landed: unknown[] = [];
	let posts = 0;
	const post = api.postMessage.bind(api);
	api.postMessage = async (channel: string, text: string, threadTs?: string) => {
		if (++posts === 3) throw new SlackApiError(200, "ratelimited");
		return post(channel, text, threadTs);
	};
	const long = "x".repeat(SLACK_MESSAGE_LIMIT * 2 + 10);
	await expect(live.deliver(part({ text: long, onPosted: (message) => void landed.push(message) }))).rejects.toThrow(
		"partially posted",
	);
	expect(landed).toEqual([
		{ channel: "C1", ts: "1.001", text: expect.any(String) },
		{ channel: "C1", ts: "1.002", text: expect.any(String) },
	]);
});

test("a long top-level live opening confirms every chunk id as a possible thread root", async () => {
	const api = new LiveApi();
	const live = tracker(api);
	const gateway = new Gateway();
	const long = "x".repeat(SLACK_MESSAGE_LIMIT + 10);
	const outcome = await settleSlackDelivery(
		gateway,
		api,
		delivery({ text: long, deliveryId: "d1", final: false }),
		console,
		undefined,
		undefined,
		live,
	);
	expect(outcome).toBeUndefined();
	expect(api.posts).toHaveLength(2);
	expect(gateway.requests).toEqual([
		{
			verb: "delivery.confirm",
			params: {
				deliveryId: "d1",
				platformMessageId: "C1:1.002",
				platformMessageIds: ["C1:1.001", "C1:1.002"],
			},
		},
	]);
});
