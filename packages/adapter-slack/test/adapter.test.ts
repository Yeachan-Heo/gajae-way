import { expect, spyOn, test } from "bun:test";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { ImageFetch } from "@gajae-gateway/images";
import {
	type ChatMessagePayload,
	type EngagementContext,
	type OriginRef,
	ProtocolError,
} from "@gajae-gateway/protocol";
import { SlackApiError, type SlackHistoryPage, SlackWebApi } from "../src/api";
import { panelAction } from "../src/interactions";
import {
	decideInbound,
	describeMessageEdit,
	engagementForMessage,
	extractBotCommand,
	type GatewayClientLike,
	LruSet,
	monitorFailureDecision,
	OrderedIngress,
	renderInboundText,
	replyThreadTs,
	SKIPPED_SUBTYPES,
	type SlackInboundMessage,
	settleSlackDelivery,
	settleSlackReaction,
	slackHeartbeatDetails,
	startSlackAdapter,
	subscribeSlackDeliveries,
	subscribeSlackProgress,
} from "../src/main";
import { slackMessageOrigin } from "../src/origin";
import { loadRecoveryCursors } from "../src/recovery";
import type { WebSocketLike } from "../src/socket";
import { liveGateway, stopLiveGatewaysAfterEach } from "./live-gateways";

stopLiveGatewaysAfterEach();

// The adapter defaults its recovery store to $GAJAEWAY_HOME; a test must never
// be able to reach a real operator home, whatever a fixture forgets to pass.
process.env.GAJAEWAY_HOME = join(tmpdir(), `slack-test-home-${crypto.randomUUID()}`);

const ONE_PIXEL_PNG = Uint8Array.from(
	Buffer.from(
		"iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAIAAAD91JpzAAAAEklEQVR4nGP4z8DAAMIM/4EAAB/uBfsL2WiLAAAAAElFTkSuQmCC",
		"base64",
	),
);

const origin: OriginRef = { platform: "slack", kind: "channel", conversationId: "C1" };
const engagement: EngagementContext = { mentioned: false, group: true, authorId: "U1" };
const identity = { botUserId: "UBOT", botId: "B1", teamName: "Workspace" };
const names = {
	userName: (id: string) => (id === "U1" ? "Alice" : undefined),
	userHandle: (id: string) => (id === "U1" ? "alice" : undefined),
	channelName: () => "general",
};
const inbound = (extra: Partial<SlackInboundMessage> = {}): SlackInboundMessage => ({
	type: "message",
	channel: "C1",
	ts: "1700000000.123456",
	user: "U1",
	text: "hello",
	...extra,
});
const delivery = (extra: Partial<ChatMessagePayload> = {}): ChatMessagePayload => ({
	turnId: "turn",
	origin,
	role: "assistant",
	text: "hello",
	final: true,
	deliveryId: "delivery",
	...extra,
});
async function flush() {
	for (let i = 0; i < 40; ++i) await Promise.resolve();
}

class Gateway implements GatewayClientLike {
	readonly requests: { verb: string; params: unknown }[] = [];
	readonly handlers = new Set<(message: ChatMessagePayload) => void>();
	engaged = true;
	turnId: string | null = "accepted-turn";
	failure?: Error;
	closed = 0;
	async close(): Promise<void> {
		this.closed++;
	}
	async request<T = unknown>(verb: string, params?: unknown): Promise<T> {
		this.requests.push({ verb, params });
		if (this.failure) throw this.failure;
		return { engaged: this.engaged, turnId: this.engaged ? this.turnId : null } as T;
	}
	onChatMessage(handler: (message: ChatMessagePayload) => void) {
		this.handlers.add(handler);
		return () => {
			this.handlers.delete(handler);
		};
	}
}
test("Slack raw bot commands preserve arguments and author without creating a top-level thread", async () => {
	const f = await fixture();
	try {
		for (const [index, command] of ["/new", "/reset", "/stop", "/model provider/model", "/restart"].entries()) {
			await f.event({ ...inbound({ ts: `170000000${index}.000001`, text: `<@UBOT> ${command}` }) });
			expect(chatSends(f.client).at(-1)).toMatchObject({ origin, text: command, engagement: { authorId: "U1" } });
		}
		await f.event({
			...inbound({ ts: "1700000010.000001", thread_ts: "1699999999.000001", text: "<@UBOT> /model x" }),
		});
		expect(chatSends(f.client).at(-1)).toMatchObject({
			origin: { kind: "thread", conversationId: "C1:1699999999.000001" },
			text: "/model x",
		});
	} finally {
		f.socket.stop();
	}
});

test("Slack bot-addressed model commands normalize tabs before gateway dispatch", async () => {
	const f = await fixture(undefined, { autoRecover: false });
	try {
		await f.event({ ...inbound({ text: "<@UBOT>\t/model\tprovider/model" }) });
		expect(chatSends(f.client)).toHaveLength(1);
		expect(chatSends(f.client)[0]).toMatchObject({ origin, text: "/model provider/model" });
	} finally {
		f.socket.stop();
	}
});

test("Slack command extraction ignores quoted code, prose, attachments, and foreign mentions", () => {
	for (const text of [
		"`<@UBOT> /new`",
		"> <@UBOT> /new",
		"please <@UBOT> /new",
		"<@OTHER> /new",
		"<@UBOT> /unknown",
		"<@UBOT> /new\nprose",
		"<@UBOT> /new <@OTHER>",
	]) {
		expect(extractBotCommand(inbound({ text }), "UBOT")).toBeUndefined();
	}
	expect(extractBotCommand(inbound({ text: "<@UBOT> /new", files: [{ id: "F1" }] }), "UBOT")).toBeUndefined();
	expect(extractBotCommand(inbound({ text: "<@UBOT> /model model_with_underscores" }), "UBOT")).toBe(
		"/model model_with_underscores",
	);
	expect(extractBotCommand(inbound({ text: "<@UBOT> /monitor model digest cheap-fast" }), "UBOT")).toBe(
		"/monitor model digest cheap-fast",
	);
});

test("Slack live and recovered top-level mentions and bot commands choose identical origins", async () => {
	for (const text of ["<@UBOT> hello", "<@UBOT> /new", "<@UBOT> /model provider/model"]) {
		const live = await fixture({ C1: { engagement: "mention-open" } }, { autoRecover: false });
		const recovered = await fixture({ C1: { engagement: "mention-open" } }, { autoRecover: false });
		try {
			const message = inbound({ text });
			await live.event({ ...message });
			recovered.api.history.C1 = [{ ...message }];
			await recovered.recoverMissedMessages();
			expect(chatSends(recovered.client)).toHaveLength(1);
			expect(chatSends(recovered.client)[0]).toEqual(chatSends(live.client)[0]);
		} finally {
			live.socket.stop();
			recovered.socket.stop();
		}
	}
});

test("Slack edits retain previous origin when mentions are added or removed", () => {
	for (const [before, after, kind] of [
		["hello", "<@UBOT> hello", "channel"],
		["<@UBOT> hello", "hello", "thread"],
	] as const) {
		const edit = describeMessageEdit(
			{
				...inbound(),
				subtype: "message_changed",
				message: inbound({ text: after }),
				previous_message: inbound({ text: before }),
			},
			identity,
			names,
			undefined,
		);
		expect(edit?.origin.kind).toBe(kind);
		expect(edit?.engagement.explicitMention).toBe(after.includes("<@UBOT>"));
	}
});

test("Slack successive mention edits retain the first observed conversation", async () => {
	const f = await fixture();
	try {
		await f.event({ ...inbound({ text: "hello" }) });
		let previous = inbound({ text: "hello" });
		for (const text of ["<@UBOT> hello", "hello again", "<@UBOT> final"]) {
			const message = inbound({ text });
			await f.event({
				type: "message",
				subtype: "message_changed",
				channel: "C1",
				ts: "1700000002.000001",
				message,
				previous_message: previous,
			});
			previous = message;
		}
		const edits = f.client.requests.filter((request) => request.verb === "chat.edit");
		expect(edits).toHaveLength(3);
		for (const edit of edits) expect(edit.params).toMatchObject({ origin });
	} finally {
		f.socket.stop();
	}
});

test("Slack partial chunk success makes a later definitive failure uncertain", async () => {
	const client = new Gateway();
	const api = new Api();
	let calls = 0;
	api.postMessage = async (channel) => {
		if (++calls === 2) throw new SlackApiError(200, "invalid_blocks");
		return { channel, ts: "2.000" };
	};
	await settleSlackDelivery(client, api, delivery({ text: "x".repeat(9000) }));
	expect(calls).toBe(2);
	expect(client.requests).toEqual([
		{ verb: "delivery.fail", params: { deliveryId: "delivery", reason: expect.any(String), ambiguous: true } },
	]);
});

test("Slack reports every post, plain or panel, with its origin to the posted-message hook", async () => {
	const client = new Gateway();
	const api = new Api();
	const remembered: unknown[][] = [];
	const posted = { remember: (...args: unknown[]) => void remembered.push(args) };
	let next = 0;
	api.postMessage = async (channel) => ({ channel, ts: `${++next}.000` });
	const settle = (message: ChatMessagePayload) =>
		settleSlackDelivery(client, api, message, console, undefined, undefined, undefined, posted);
	await settle(delivery({ text: "x".repeat(9000) }));
	// Each chunk is recorded; the first, a possible thread root, carries the whole text.
	expect(remembered[0]).toEqual([origin, "C1", "1.000", "x".repeat(9000), undefined]);
	expect(remembered).toHaveLength(next);
	expect(remembered.slice(1).every(([recorded, , , text]) => recorded === origin && text !== "x".repeat(9000))).toBe(
		true,
	);
	const threaded = { platform: "slack" as const, kind: "thread" as const, conversationId: "C1:1.000", parentId: "C1" };
	await settle(delivery({ origin: threaded, text: "in thread" }));
	expect(remembered.at(-1)).toEqual([threaded, "C1", `${next}.000`, "in thread", "1.000"]);
	await settle(
		delivery({
			askUserPanel: {
				panelId: "q_1",
				question: "Choose",
				expiresAt: "2099-01-01T00:00:00Z",
				options: [{ id: "a", label: "A" }],
			},
		}),
	);
	expect(remembered.at(-1)).toEqual([origin, "C1", `${next}.000`, expect.stringContaining("Choose"), undefined]);
});

test("Slack complete settlements serialize one origin while unrelated origins continue after failure", async () => {
	const client = new Gateway();
	const api = new Api();
	const order: string[] = [];
	let release!: () => void;
	const blocked = new Promise<void>((resolve) => {
		release = resolve;
	});
	let first = true;
	api.postMessage = async (channel, text) => {
		order.push(`${channel}:${text[0]}`);
		if (channel === "C1" && first) {
			first = false;
			await blocked;
		}
		if (text === "fail") throw new SlackApiError(200, "invalid_auth");
		return { channel, ts: "2.000" };
	};
	const off = subscribeSlackDeliveries(client, api);
	const emit = (message: ChatMessagePayload) => {
		for (const handler of client.handlers) handler(message);
	};
	emit(delivery({ text: "A".repeat(9000), deliveryId: "A" }));
	emit(delivery({ text: "fail", deliveryId: "fail" }));
	emit(delivery({ text: "B", deliveryId: "B" }));
	emit(delivery({ origin: { ...origin, conversationId: "C2" }, text: "other", deliveryId: "other" }));
	await flush();
	expect(order).toEqual(["C1:A", "C2:o"]);
	release();
	await flush();
	expect(order.filter((entry) => entry.startsWith("C1:"))).toEqual(["C1:A", "C1:A", "C1:A", "C1:f", "C1:B"]);
	expect(
		client.requests.filter((request) => request.verb === "delivery.confirm").map((request) => request.params),
	).toContainEqual({ deliveryId: "B", platformMessageId: "C1:2.000" });
	off();
});

test("Slack terminal progress waits for complete queued settlements before closing live replies", async () => {
	let progressHandler!: Parameters<NonNullable<GatewayClientLike["onChatProgress"]>>[0];
	const client = new Gateway() as Gateway & { onChatProgress: NonNullable<GatewayClientLike["onChatProgress"]> };
	client.onChatProgress = (handler) => {
		progressHandler = handler;
		return () => {};
	};
	const api = new Api();
	let release!: () => void;
	const pending = new Promise<void>((resolve) => {
		release = resolve;
	});
	const order: string[] = [];
	api.postMessage = async (channel) => {
		order.push("post");
		await pending;
		return { channel, ts: "2.000" };
	};
	const off = subscribeSlackDeliveries(client, api);
	const progressOff = subscribeSlackProgress(client, undefined, console, {
		close: async () => {
			order.push("close");
		},
	});
	for (const handler of client.handlers) handler(delivery());
	progressHandler({ turnId: "turn", origin, elapsedMs: 1, toolCalls: 0, outputTokens: 1, final: true });
	await flush();
	expect(order).toEqual(["post"]);
	release();
	await flush();
	expect(order).toEqual(["post", "close"]);
	off();
	progressOff();
});

test("Slack settlement ordering survives gateway client replacement", async () => {
	const f = await fixture(undefined, { autoRecover: false });
	let release!: () => void;
	const blocked = new Promise<void>((resolve) => {
		release = resolve;
	});
	const order: string[] = [];
	f.api.postMessage = async (channel, text) => {
		order.push(text);
		if (text === "first") await blocked;
		return { channel, ts: "2.000" };
	};
	try {
		for (const handler of f.client.handlers) handler(delivery({ text: "first", deliveryId: "first" }));
		await flush();
		const replacement = new Gateway();
		f.gateway.adoptClient(replacement);
		for (const handler of replacement.handlers) handler(delivery({ text: "second", deliveryId: "second" }));
		await flush();
		expect(order).toEqual(["first"]);
		release();
		await flush();
		expect(order).toEqual(["first", "second"]);
	} finally {
		release();
		f.socket.stop();
	}
});

test("Slack client replacement closes the old client only after its settlement drains", async () => {
	const f = await fixture(undefined, { autoRecover: false });
	const old = f.client;
	const events: string[] = [];
	let release!: () => void;
	const blocked = new Promise<void>((resolve) => {
		release = resolve;
	});
	old.close = async () => {
		events.push("close");
	};
	f.api.postMessage = async (channel) => {
		events.push("post");
		await blocked;
		return { channel, ts: "2.000" };
	};
	try {
		for (const handler of old.handlers) handler(delivery({ text: "first", deliveryId: "first" }));
		await flush();
		expect(events).toEqual(["post"]);
		f.gateway.adoptClient(new Gateway());
		await flush();
		// The settlement still owns the old connection: it posts, then confirms through it.
		expect(events).toEqual(["post"]);
		expect(old.requests).toEqual([]);
		release();
		await flush();
		expect(old.requests.map((request) => request.params)).toEqual([
			{ deliveryId: "first", platformMessageId: "C1:2.000" },
		]);
		expect(events).toEqual(["post", "close"]);
	} finally {
		release();
		f.socket.stop();
	}
});

test("Slack client replacement retirement ignores work queued for the replacement client", async () => {
	const f = await fixture(undefined, { autoRecover: false });
	const old = f.client;
	const events: string[] = [];
	let releaseFirst!: () => void;
	let releaseSecond!: () => void;
	const firstBlocked = new Promise<void>((resolve) => {
		releaseFirst = resolve;
	});
	const secondBlocked = new Promise<void>((resolve) => {
		releaseSecond = resolve;
	});
	let posts = 0;
	old.close = async () => {
		events.push("close");
	};
	f.api.postMessage = async (channel) => {
		const index = ++posts;
		events.push(`post-${index}`);
		await (index === 1 ? firstBlocked : secondBlocked);
		return { channel, ts: `${index}.000` };
	};
	try {
		for (const handler of old.handlers) handler(delivery({ text: "first", deliveryId: "first" }));
		await flush();
		expect(events).toEqual(["post-1"]);
		const replacement = new Gateway();
		f.gateway.adoptClient(replacement);
		await flush();
		// Replacement-client work joins the shared settlement queue for the same conversation.
		for (const handler of replacement.handlers) handler(delivery({ text: "second", deliveryId: "second" }));
		await flush();
		expect(events).toEqual(["post-1"]);
		releaseFirst();
		// The retired client closes after its pre-detach settlement even while the replacement's
		// queued settlement is still blocked.
		for (let i = 0; i < 100 && !events.includes("close"); i++) await Bun.sleep(5);
		expect(events).toContain("close");
		expect(old.requests.map((request) => request.params)).toEqual([
			{ deliveryId: "first", platformMessageId: "C1:1.000" },
		]);
		releaseSecond();
		for (let i = 0; i < 100 && !replacement.requests.some((request) => request.verb === "delivery.confirm"); i++)
			await Bun.sleep(5);
		expect(replacement.requests.map((request) => request.params)).toEqual([
			{ deliveryId: "second", platformMessageId: "C1:2.000" },
		]);
	} finally {
		releaseFirst();
		releaseSecond();
		f.socket.stop();
	}
});

test("a lost gateway link drains its settlement before closing the stale client", async () => {
	const f = await fixture(undefined, { autoRecover: false });
	const old = f.client;
	const events: string[] = [];
	let release!: () => void;
	const blocked = new Promise<void>((resolve) => {
		release = resolve;
	});
	old.close = async () => {
		events.push("close");
	};
	f.api.postMessage = async (channel) => {
		events.push("post");
		await blocked;
		return { channel, ts: "2.000" };
	};
	old.failure = new Error("gateway link lost");
	try {
		for (const handler of old.handlers) handler(delivery({ text: "first", deliveryId: "first" }));
		await flush();
		expect(events).toEqual(["post"]);
		await expect(f.gateway.request("gateway.status")).rejects.toThrow("gateway link lost");
		await flush();
		expect(events).toEqual(["post"]);
		release();
		await flush();
		expect(old.requests.map((request) => request.verb)).toContain("delivery.confirm");
		expect(events).toEqual(["post", "close"]);
	} finally {
		release();
		f.socket.stop();
	}
});

test("a retired Slack client waits for an in-flight engagement reaction before closing", async () => {
	const api = new Api();
	const old = new Gateway();
	const gateway = liveGateway("unused", api, old);
	let release!: () => void;
	const blocked = new Promise<void>((resolve) => {
		release = resolve;
	});
	let entered!: () => void;
	const started = new Promise<void>((resolve) => {
		entered = resolve;
	});
	const events: string[] = [];
	const originalRequest = old.request.bind(old);
	old.request = async (verb, params) => {
		if (verb === "engagement.reaction") {
			events.push("reaction-start");
			entered();
			await blocked;
			events.push("reaction-sent");
		}
		return originalRequest(verb, params);
	};
	old.close = async () => {
		events.push("close");
	};
	try {
		gateway.sendReaction({ origin, targetMessageId: "C1:1.000", emoji: "👍", action: "add", engagement });
		await started;
		gateway.adoptClient(new Gateway());
		await flush();
		expect(events).toEqual(["reaction-start"]);
		release();
		for (let i = 0; i < 100 && !events.includes("close"); i++) await Bun.sleep(5);
		expect(events).toEqual(["reaction-start", "reaction-sent", "close"]);
	} finally {
		release();
	}
});

test("Slack file, reaction and panel deliveries share the complete settlement queue", async () => {
	const { mkdtemp, writeFile, realpath, rm } = await import("node:fs/promises");
	const home = await mkdtemp(join(tmpdir(), "slack-settlement-"));
	const path = join(home, "reply.txt");
	await writeFile(path, "file");
	const api = new Api();
	const client = new Gateway();
	const order: string[] = [];
	let release!: () => void;
	const blocked = new Promise<void>((resolve) => {
		release = resolve;
	});
	api.uploadFile = async () => {
		order.push("file");
		await blocked;
	};
	api.addReaction = async () => {
		order.push("reaction");
	};
	api.postMessage = async (channel) => {
		order.push("panel");
		return { channel, ts: "2.000" };
	};
	const off = subscribeSlackDeliveries(client, api);
	try {
		const file = { path: await realpath(path), name: "reply.txt", size: 4 };
		const messages = [
			delivery({ deliveryId: "file", file }),
			delivery({
				deliveryId: "reaction",
				reaction: { targetMessageId: "C1:1.000", emoji: "👍", emojiName: "thumbsup" },
			}),
			delivery({
				deliveryId: "panel",
				duplicateWarning: true,
				askUserPanel: {
					panelId: "q_1",
					question: "Choose",
					expiresAt: "2099-01-01T00:00:00Z",
					options: [{ id: "opt_a", label: "A" }],
				},
			}),
		];
		for (const message of messages) for (const handler of client.handlers) handler(message);
		// Wait for the asynchronous file read without relying on a fixed microtask count.
		for (let i = 0; i < 100 && order.length === 0; i++) await Bun.sleep(1);
		expect(order).toEqual(["file"]);
		expect(client.requests).toEqual([]);
		release();
		await flush();
		expect(order).toEqual(["file", "reaction", "panel"]);
		expect(client.requests.map((request) => request.params)).toEqual([
			{ deliveryId: "file" },
			{ deliveryId: "reaction" },
			{ deliveryId: "panel", platformMessageId: "C1:2.000" },
		]);
	} finally {
		release();
		off();
		await rm(home, { recursive: true, force: true });
	}
});

class Api extends SlackWebApi {
	readonly posts: unknown[][] = [];
	readonly reactions: unknown[][] = [];
	readonly responses: unknown[][] = [];
	readonly users: string[] = [];
	readonly conversations: string[] = [];
	failure?: Error;
	constructor() {
		super("unused", async () => {
			throw new Error("Slack test must not fetch");
		});
	}
	override async postMessage(channel: string, text: string, threadTs?: string) {
		this.posts.push([channel, text, threadTs]);
		if (this.failure) throw this.failure;
		return { channel, ts: "2.000" };
	}
	override async addReaction(channel: string, ts: string, name: string) {
		this.reactions.push([channel, ts, name]);
		if (this.failure) throw this.failure;
	}
	override async authTest() {
		return { user_id: "UBOT", bot_id: "B1", user: "bot", team_id: "T1", team: "Workspace" };
	}
	override async usersInfo(id: string) {
		this.users.push(id);
		return { id, name: id === "U1" ? "alice" : id, profile: { display_name: id === "U1" ? "Alice" : id } };
	}
	override async conversationsInfo(id: string) {
		this.conversations.push(id);
		return { id, name: "general" };
	}
	override async connectionsOpen() {
		return { url: "wss://slack.test" };
	}
	/** Recovery pages, keyed by channel; newest-first like Slack. */
	history: Record<string, Record<string, unknown>[]> = {};
	readonly historyCalls: string[] = [];
	override async conversationsHistory(channel: string) {
		this.historyCalls.push(channel);
		const messages = this.history[channel];
		if (!messages) throw new SlackApiError(200, "channel_not_found");
		return { messages, has_more: false };
	}
	override async conversationsReplies(_channel: string, _ts: string): Promise<SlackHistoryPage> {
		return { messages: [], has_more: false };
	}
	override async respond(url: string, payload: Record<string, unknown>) {
		this.responses.push([url, payload]);
	}
}
class Socket implements WebSocketLike {
	onopen: WebSocketLike["onopen"] = null;
	onmessage: WebSocketLike["onmessage"] = null;
	onclose: WebSocketLike["onclose"] = null;
	onerror: WebSocketLike["onerror"] = null;
	send() {}
	close() {}
}
async function fixture(
	channels?: Record<string, { engagement: "open" | "mention-open" | "closed" }>,
	options: {
		readonly autoRecover?: boolean;
		readonly now?: () => number;
		readonly imageFetch?: ImageFetch;
		readonly fileFetch?: typeof fetch;
		readonly inboundFilesDir?: string;
		readonly recoveryCursorPath?: string;
	} = {},
) {
	const api = new Api();
	const sockets: Socket[] = [];
	const logs: string[] = [];
	const gateway = new Gateway();
	const recoveryCursorPath =
		options.recoveryCursorPath ??
		join(tmpdir(), `slack-recovery-${crypto.randomUUID()}`, "adapters/slack/recovery-cursor.json");
	const adapter = await startSlackAdapter(
		{
			botToken: "xoxb-test",
			appToken: "xapp-test",
			botTokenFile: "bot",
			appTokenFile: "app",
			configPath: "test",
			gatewaySocket: `/tmp/slack-missing-${crypto.randomUUID()}.sock`,
			...(channels ? { channels } : {}),
			...(options.inboundFilesDir ? { inboundFiles: true } : {}),
		},
		{
			api,
			connectGateway: async () => {},
			...(options.inboundFilesDir ? { inboundFilesDir: options.inboundFilesDir } : {}),
			...(options.fileFetch ? { fileFetch: options.fileFetch } : {}),
			recoveryCursorPath,
			now: options.now ?? (() => 1_700_000_100_000),
			log: { log: (line) => logs.push(String(line)), error: (line) => logs.push(String(line)) },
			...(options.imageFetch ? { imageFetch: options.imageFetch } : {}),
			socketFactory: () => {
				const socket = new Socket();
				sockets.push(socket);
				queueMicrotask(() => socket.onopen?.({}));
				return socket;
			},
		},
	);
	// Recovery passes run on every connect; tests that drive passes by hand opt out
	// so the fixture's own adoptClient cannot race their counts.
	if (options.autoRecover === false) adapter.gateway.onConnected = undefined;
	adapter.gateway.adoptClient(gateway);
	// One stop covers all background loops and timers so no test can leak a scheduler.
	const socket = { ...adapter.socket, stop: () => {} };
	const stopAll = () => {
		adapter.socket.stop();
		adapter.recovery.stop();
		adapter.gateway.stop();
	};
	return {
		...adapter,
		socket: Object.assign(socket, { stop: stopAll }) as typeof adapter.socket,
		api,
		client: gateway,
		recoveryCursorPath,
		sockets,
		logs,
		/** The real socket mode; `socket` above is a stop-wrapping copy without its getters. */
		mode: adapter.socket,
		async event(event: Record<string, unknown>) {
			await adapter.handleEvent(event);
			await adapter.ingress.drain();
			await flush();
		},
	};
}

function panelClickEnvelope() {
	return {
		envelope_id: "panel-click",
		type: "interactive",
		payload: {
			type: "block_actions",
			user: { id: "U1", name: "Alice" },
			channel: { id: "C1" },
			message: { ts: "1700000000.000001" },
			actions: [{ type: "button", ...panelAction("ask_user", "pending_panel", "choice_1", origin, "option_selected") }],
		},
	};
}

test.each([
	["closed connection", new Error("gateway connection lost")],
	["local request timeout", new ProtocolError("verb_failed", "request timed out after 30ms")],
	[
		"uncertain coordinator failure",
		new ProtocolError("verb_failed", "Failed to submit panel response: response_error"),
	],
] as const)("Slack panel clicks retry %s without ACK until gateway acceptance", async (_reason, failure) => {
	const f = await fixture(undefined, { autoRecover: false });
	const acknowledgements: string[] = [];
	const socket = f.sockets[0] as WebSocketLike;
	socket.send = (data) => {
		acknowledgements.push(data);
	};
	const frame = panelClickEnvelope();
	const click = async () => {
		socket.onmessage?.({ data: JSON.stringify(frame) });
		await flush();
	};
	const requests = () => f.client.requests.filter((request) => request.verb === "engagement.panel_response");
	try {
		f.client.failure = failure;
		await click();
		expect(requests()).toHaveLength(1);
		expect(f.gateway.connected).toBe(false);
		expect(acknowledgements).toEqual([]);
		await click();
		expect(requests()).toHaveLength(1);
		expect(acknowledgements).toEqual([]);

		f.client.failure = undefined;
		f.gateway.adoptClient(f.client);
		await click();
		expect(requests()).toHaveLength(2);
		expect(requests()[1]?.params).toMatchObject({
			origin,
			panelId: "pending_panel",
			selectedOptionId: "choice_1",
			responderId: "U1",
		});
		expect(acknowledgements).toEqual([JSON.stringify({ envelope_id: "panel-click" })]);
		await click();
		expect(requests()).toHaveLength(2);
		expect(acknowledgements).toHaveLength(2);
	} finally {
		f.socket.stop();
	}
});

test.each([
	["unauthorized", "Failed to submit panel response: unauthorized_responder"],
	["invalid_params", "Failed to submit panel response: panel_not_found"],
] as const)("Slack %s panel rejection is ACKed without reconnect or replay", async (code, message) => {
	const f = await fixture(undefined, { autoRecover: false });
	const acknowledgements: string[] = [];
	const socket = f.sockets[0] as WebSocketLike;
	socket.send = (data) => {
		acknowledgements.push(data);
	};
	let disconnects = 0;
	f.gateway.onDisconnected = () => {
		disconnects++;
	};
	const frame = panelClickEnvelope();
	const click = async () => {
		socket.onmessage?.({ data: JSON.stringify(frame) });
		await flush();
	};
	try {
		f.client.failure = new ProtocolError(code, message);
		await click();
		expect(acknowledgements).toEqual([JSON.stringify({ envelope_id: "panel-click" })]);
		expect(f.gateway.connected).toBe(true);
		expect(disconnects).toBe(0);
		f.client.failure = undefined;
		await click();
		expect(acknowledgements).toHaveLength(2);
		expect(f.client.requests.filter((request) => request.verb === "engagement.panel_response")).toHaveLength(1);
		await f.gateway.request("gateway.status");
		expect(f.client.requests.at(-1)?.verb).toBe("gateway.status");
		expect(disconnects).toBe(0);
	} finally {
		f.socket.stop();
	}
});

test("Slack send and edit arm presence only for engaged responses with a real turn ID", async () => {
	const f = await fixture(undefined, { autoRecover: false });
	try {
		f.client.turnId = null;
		const sent = await f.gateway.requestRecovered("C1:1.000", origin, "hello", engagement);
		expect(sent.result).toEqual({ engaged: true, turnId: null });
		f.gateway.sendEdit("C1:1.000", origin, "edited", engagement);
		await flush();
		expect(f.api.reactions).toEqual([]);
		f.client.turnId = "real-turn";
		await f.gateway.requestRecovered("C1:2.000", origin, "hello", engagement);
		await flush();
		expect(f.api.reactions).toEqual([["C1", "2.000", "hourglass_flowing_sand"]]);
		f.gateway.sendEdit("C1:3.000", origin, "edited", engagement);
		await flush();
		expect(f.api.reactions).toContainEqual(["C1", "3.000", "hourglass_flowing_sand"]);
	} finally {
		f.socket.stop();
	}
});

for (const shape of [
	{ channel: "D1" },
	{ channel: "C1" },
	{ channel: "C1", thread_ts: "1699999999.000001" },
	{ channel: "C1", thread_ts: "1699999999.000001", parent_user_id: "U2" },
	{ channel: "C1", thread_ts: "1699999999.000001", parent_user_id: "UBOT" },
])
	test(`Slack exact inbound routing ${JSON.stringify(shape)}`, async () => {
		const f = await fixture();
		try {
			await f.event({ ...inbound(shape) });
			const dm = shape.channel === "D1";
			const thread = "thread_ts" in shape;
			// Every reply keeps its thread session, including one under the bot's own message.
			const threadSession = thread;
			expect(f.client.requests).toEqual([
				{
					verb: "chat.send",
					params: {
						origin: dm
							? { platform: "slack", kind: "dm", conversationId: "D1", peerId: "U1" }
							: threadSession
								? { platform: "slack", kind: "thread", conversationId: `C1:${shape.thread_ts}`, parentId: "C1" }
								: origin,
						messageId: `${shape.channel}:1700000000.123456`,
						text: "hello",
						receivedAt: "2023-11-14T22:13:20.123Z",
						engagement: {
							mentioned: shape.parent_user_id === "UBOT",
							explicitMention: false,
							group: !dm,
							authorId: "U1",
							authorName: "Alice",
							authorHandle: "alice",
							serverLabel: "Workspace",
							trust: "member",
							...(!dm ? { channelLabel: "#general" } : {}),
							...(thread
								? {
										replyTo: {
											messageId: `C1:${shape.thread_ts}`,
											...(shape.parent_user_id
												? { authorId: shape.parent_user_id, fromSelf: shape.parent_user_id === "UBOT" }
												: {}),
										},
									}
								: {}),
						},
					},
				},
			]);
			if (dm) expect(f.api.conversations).toEqual([]);
		} finally {
			f.socket.stop();
		}
	});

test("Slack rejects self, service, hidden, authorless and empty messages and self app_mention", async () => {
	const f = await fixture();
	try {
		for (const extra of [
			{ user: "UBOT" },
			{ bot_id: "B1" },
			{ hidden: true },
			{ user: undefined },
			{ ts: "" },
			{ text: "" },
			{ subtype: "message_changed" },
			...[...SKIPPED_SUBTYPES].map((subtype) => ({ subtype })),
		]) {
			await f.event({ ...inbound(extra) });
		}
		await f.event({ ...inbound({ user: "UBOT" }), type: "app_mention", text: "<@UBOT>" });
		expect(f.client.requests).toEqual([]);
	} finally {
		f.socket.stop();
	}
});

// Slack sends app_mention without channel_type, subtype or parent_user_id.
const appMention = (extra: Record<string, unknown> = {}) => ({
	type: "app_mention",
	channel: "C1",
	user: "U1",
	ts: "1700000000.123456",
	event_ts: "1700000000.123456",
	text: "<@UBOT> hello",
	...extra,
});
const chatSends = (gateway: Gateway) =>
	gateway.requests.filter((r) => r.verb === "chat.send").map((r) => r.params as Record<string, unknown>);

test("Slack forwards prepared native images without posting an extra message", async () => {
	const f = await fixture(undefined, {
		imageFetch: async () => new Response(ONE_PIXEL_PNG, { status: 200, headers: { "content-type": "image/png" } }),
	});
	const file = {
		id: "F123456",
		name: "photo.png",
		mimetype: "image/png",
		url_private: "https://files.slack.com/files-pri/T1-F123456/photo.png",
	};
	try {
		f.client.engaged = false;
		await f.event({
			...inbound({
				ts: "1700000000.123456",
				thread_ts: "1699999999.000001",
				parent_user_id: "UBOT",
				files: [file],
			}),
		});
		expect(f.api.posts).toEqual([]);

		f.client.engaged = true;
		await f.event({
			...inbound({
				ts: "1700000001.123456",
				thread_ts: "1699999999.000001",
				parent_user_id: "UBOT",
				files: [file],
			}),
		});
		const sends = chatSends(f.client);
		expect(sends).toHaveLength(2);
		expect(sends[0]?.images).toHaveLength(1);
		expect(sends[1]?.images).toHaveLength(1);
		expect(sends[0]?.text).not.toContain("files.slack.com");
		expect(f.api.posts).toEqual([]);
		await f.event({
			...inbound({
				ts: "1700000001.123456",
				thread_ts: "1699999999.000001",
				parent_user_id: "UBOT",
				files: [file],
			}),
		});
		expect(chatSends(f.client)).toHaveLength(2);
		expect(f.api.posts).toEqual([]);
		f.client.turnId = null;
		await f.event({
			...inbound({ ts: "1700000002.123456", thread_ts: "1699999999.000001", parent_user_id: "UBOT", files: [file] }),
		});
		expect(chatSends(f.client)).toHaveLength(3);
		expect(f.api.posts).toEqual([]);
	} finally {
		f.socket.stop();
	}
});

test("Slack image preparation failures skip chat.send and log no private URL", async () => {
	const f = await fixture();
	const privateUrl = "https://files.slack.com/files-pri/T1-F123456/private-image.png";
	try {
		await f.event({
			...inbound({
				files: [{ id: "F123456", name: "photo.png", mimetype: "image/png", permalink: privateUrl }],
			}),
		});
		expect(chatSends(f.client)).toEqual([]);
		expect(f.api.posts).toEqual([]);
		expect(f.logs.join("\n")).toContain("Slack image input preparation failed; chat.send was not dispatched.");
		expect(f.logs.join("\n")).not.toContain(privateUrl);
	} finally {
		f.socket.stop();
	}
});

test("Slack message edits that add or remove native images are rejected without chat.edit", async () => {
	const f = await fixture();
	try {
		for (const mimetype of ["image/png", "image/jpeg"]) {
			const imageFile = { id: "F123456", mimetype, url_private: "https://files.slack.com/private" };
			for (const [files, previousFiles] of [
				[[], [imageFile]],
				[[imageFile], []],
			] as const) {
				await f.event({
					type: "message",
					subtype: "message_changed",
					channel: "C1",
					ts: "1700000000.123456",
					message: inbound({ text: "updated caption", files }),
					previous_message: inbound({ text: "old caption", files: previousFiles }),
				});
			}
		}
		expect(f.client.requests.filter(({ verb }) => verb === "chat.edit" || verb === "chat.send")).toEqual([]);
		expect(f.logs.filter((line) => line.includes("Slack image edit rejected"))).toHaveLength(4);
		expect(f.logs.join("\n")).not.toContain("files.slack.com");
	} finally {
		f.socket.stop();
	}
});

test("Slack text edits retain unsupported GIF and WebP attachments", async () => {
	const f = await fixture();
	try {
		for (const format of ["gif", "webp"]) {
			const file = {
				name: `image.${format}`,
				mimetype: `image/${format}`,
				url_private: `https://files.slack.com/image.${format}`,
			};
			for (const [files, previousFiles] of [
				[[], [file]],
				[[file], []],
			] as const) {
				await f.event({
					type: "message",
					subtype: "message_changed",
					channel: "C1",
					ts: "1700000000.123456",
					message: inbound({ text: "updated caption", files }),
					previous_message: inbound({ text: "old caption", files: previousFiles }),
				});
			}
		}
		const edits = f.client.requests.filter(({ verb }) => verb === "chat.edit");
		expect(edits).toHaveLength(4);
		expect(edits.map(({ params }) => (params as { text: string }).text)).toEqual([
			"updated caption",
			"updated caption\n[image · image.gif · https://files.slack.com/image.gif]",
			"updated caption",
			"updated caption\n[image · image.webp · https://files.slack.com/image.webp]",
		]);
	} finally {
		f.socket.stop();
	}
});

test("Slack app_mention alone (bot invited from the mention prompt) becomes exactly one threaded turn", async () => {
	const f = await fixture();
	try {
		await f.event(appMention());
		const sends = chatSends(f.client);
		expect(sends).toHaveLength(1);
		expect(sends[0]).toMatchObject({
			messageId: "C1:1700000000.123456",
			// A channel mention auto-threads at the mention, same as the message path.
			origin: { platform: "slack", kind: "thread", conversationId: "C1:1700000000.123456", parentId: "C1" },
			text: "@UBOT hello",
			engagement: { mentioned: true, explicitMention: true, group: true, authorId: "U1" },
		});
		await f.event(appMention());
		expect(chatSends(f.client)).toHaveLength(1);
	} finally {
		f.socket.stop();
	}
});

for (const order of ["message-first", "app_mention-first"] as const)
	test(`Slack message + app_mention for one ts is one turn (${order})`, async () => {
		const f = await fixture();
		try {
			const message = inbound({ text: "<@UBOT> hello", channel_type: "channel" });
			const events = order === "message-first" ? [message, appMention()] : [appMention(), message];
			for (const event of events) await f.event({ ...event });
			const sends = chatSends(f.client);
			expect(sends).toHaveLength(1);
			expect(sends[0]?.messageId).toBe("C1:1700000000.123456");
		} finally {
			f.socket.stop();
		}
	});

test("Slack message + app_mention delivered concurrently still forward once", async () => {
	const f = await fixture();
	try {
		await Promise.all([f.handleEvent({ ...inbound({ text: "<@UBOT> hello" }) }), f.handleEvent(appMention())]);
		await f.ingress.drain();
		await flush();
		expect(chatSends(f.client)).toHaveLength(1);
	} finally {
		f.socket.stop();
	}
});

test("Slack app_mention-only inside a thread is one turn in that thread, not a new one", async () => {
	const f = await fixture();
	try {
		const mention = appMention({
			ts: "1700000000.200000",
			event_ts: "1700000000.200000",
			thread_ts: "1699999999.000001",
		});
		await f.event(mention);
		const sends = chatSends(f.client);
		expect(sends).toHaveLength(1);
		// The existing thread is the session; the reply is never re-rooted at the mention.
		expect(sends[0]).toMatchObject({
			messageId: "C1:1700000000.200000",
			origin: { platform: "slack", kind: "thread", conversationId: "C1:1699999999.000001", parentId: "C1" },
			engagement: { mentioned: true, replyTo: { messageId: "C1:1699999999.000001" } },
		});
		// A late message twin of the same ts stays deduped.
		await f.event({ ...inbound({ ts: "1700000000.200000", thread_ts: "1699999999.000001", text: "<@UBOT> hello" }) });
		expect(chatSends(f.client)).toHaveLength(1);
	} finally {
		f.socket.stop();
	}
});

test("Slack mention, open-channel and parent-bot promotion; bot authors remain metadata", () => {
	for (const extra of [
		{ text: "<@UBOT> hi" },
		{ text: "<@UBOT|name> hi" },
		{ thread_ts: "1.000", parent_user_id: "UBOT" },
	]) {
		const message = inbound(extra);
		expect(engagementForMessage(message, slackMessageOrigin(message), identity, names, undefined).mentioned).toBe(true);
	}
	expect(
		engagementForMessage(inbound({ text: "<@UBOT> hi" }), origin, identity, names, undefined).explicitMention,
	).toBe(true);
	expect(engagementForMessage(inbound({ text: "<@UBOT2>" }), origin, identity, names, undefined).mentioned).toBe(false);
	const openChannel = engagementForMessage(inbound(), origin, identity, names, { C1: { engagement: "open" } });
	expect(openChannel.mentioned).toBe(true);
	expect(openChannel.explicitMention).toBe(false);
	expect(
		engagementForMessage(
			inbound({ channel: "D1" }),
			{ platform: "slack", kind: "dm", conversationId: "D1", peerId: "U1" },
			identity,
			names,
			{ D1: { engagement: "open" } },
		).mentioned,
	).toBe(false);
	const bot = decideInbound(
		inbound({ user: undefined, bot_id: "B2", subtype: "bot_message", username: "Other" }),
		identity,
		names,
		undefined,
	);
	expect(bot?.engagement).toEqual({
		mentioned: false,
		explicitMention: false,
		group: true,
		authorId: "B2",
		authorIsBot: true,
		authorName: "Other",
		channelLabel: "#general",
		serverLabel: "Workspace",
	});
});

test("Slack thread replies keep their own thread session whoever posted the root", () => {
	// Reply threaded under the bot's answer: its own thread session, never the channel's, and
	// replyTo marks the root as ours.
	const underBot = decideInbound(
		inbound({ ts: "1700000002.000000", thread_ts: "1700000001.000000", parent_user_id: "UBOT", text: "and then?" }),
		identity,
		names,
		undefined,
	);
	expect(underBot?.origin).toEqual({
		platform: "slack",
		kind: "thread",
		conversationId: "C1:1700000001.000000",
		parentId: "C1",
	});
	expect(underBot?.engagement.replyTo).toEqual({ messageId: "C1:1700000001.000000", authorId: "UBOT", fromSelf: true });
	expect(underBot?.engagement.mentioned).toBe(true);
	expect(underBot?.engagement.explicitMention).toBe(false);
	// Thread a human started on their own message: its own origin and session.
	const underHuman = decideInbound(
		inbound({ ts: "1700000002.000000", thread_ts: "1700000001.000000", parent_user_id: "U9", text: "side talk" }),
		identity,
		names,
		undefined,
	);
	expect(underHuman?.origin).toEqual({
		platform: "slack",
		kind: "thread",
		conversationId: "C1:1700000001.000000",
		parentId: "C1",
	});
	// Thread with no parent author info (Slack omitted parent_user_id): unchanged, isolated.
	const unknownRoot = decideInbound(
		inbound({ ts: "1700000002.000000", thread_ts: "1700000001.000000", text: "?" }),
		identity,
		names,
		undefined,
	);
	expect(unknownRoot?.origin.kind).toBe("thread");
});

test("Slack rendering preserves attachments and primes at most ten mentioned users", async () => {
	const f = await fixture();
	try {
		await f.event({ ...inbound({ text: Array.from({ length: 12 }, (_, i) => `<@W${i}>`).join(" ") }) });
		expect(f.api.users.filter((id) => id.startsWith("W"))).toHaveLength(10);
		expect(renderInboundText(inbound({ text: "<@U1>", files: [{ name: "x", mimetype: "image/png" }] }), names)).toBe(
			"@Alice\n[image · x]",
		);
	} finally {
		f.socket.stop();
	}
});

test("Slack edits use nested identity, edited timestamp and rendered body equality", async () => {
	const f = await fixture();
	try {
		const event = {
			type: "message",
			subtype: "message_changed",
			channel: "C1",
			ts: "1700000002.000000",
			message: { ts: "1700000000.123456", user: "U1", text: "updated", edited: { ts: "1700000001.500000" } },
			previous_message: { text: "hello" },
		};
		await f.event(event);
		expect(f.client.requests).toEqual([
			{
				verb: "chat.edit",
				params: {
					origin,
					messageId: "C1:1700000000.123456",
					text: "updated",
					receivedAt: "2023-11-14T22:13:21.500Z",
					engagement: {
						...engagement,
						explicitMention: false,
						authorName: "Alice",
						authorHandle: "alice",
						channelLabel: "#general",
						serverLabel: "Workspace",
						trust: "member",
					},
				},
			},
		]);
		await f.event({ ...event, previous_message: { text: "updated" } });
		expect(f.client.requests).toHaveLength(1);
		const fallback = describeMessageEdit(
			{ ...inbound(), subtype: "message_changed", message: inbound({ text: "new" }) },
			identity,
			names,
			undefined,
		);
		expect(fallback).toBeUndefined();
		expect(
			describeMessageEdit(
				{ ...inbound(), subtype: "message_changed", message: inbound({ text: "" }) },
				identity,
				names,
				undefined,
			),
		).toBeUndefined();
	} finally {
		f.socket.stop();
	}
});

test("Slack edit outbox replays oldest first, supersedes live edits, and caps at 256", async () => {
	const log = spyOn(console, "error").mockImplementation(() => {});
	try {
		const api = new Api();
		const gateway = liveGateway("/tmp/slack-not-connected.sock", api);
		for (let i = 0; i < 257; ++i) gateway.sendEdit(`C1:${i}.000`, origin, String(i), engagement);
		expect(gateway.pendingEdits).toHaveLength(256);
		expect(gateway.pendingEdits[0]?.messageId).toBe("C1:1.000");
		expect(log).toHaveBeenCalledWith("Slack edit outbox full; dropped the oldest queued edit (message C1:0.000).");
		await flush();
		const client = new Gateway();
		gateway.adoptClient(client);
		for (let i = 0; i < 300; ++i) await Promise.resolve();
		expect(client.requests.map((r) => (r.params as { text: string }).text)).toEqual(
			Array.from({ length: 256 }, (_, i) => String(i + 1)),
		);
		expect(gateway.pendingEdits).toEqual([]);
		let release!: () => void;
		const requests: unknown[] = [];
		gateway.adoptClient({
			onChatMessage: () => () => {},
			async request<T>(_verb: string, params?: unknown) {
				requests.push(params);
				if (requests.length === 1)
					await new Promise<void>((resolve) => {
						release = resolve;
					});
				return {} as T;
			},
		});
		gateway.sendEdit("C1:1.000", origin, "first", engagement);
		await flush();
		gateway.sendEdit("C1:1.000", origin, "latest", engagement);
		gateway.sendEdit("C1:2.000", origin, "second", engagement);
		release();
		await flush();
		expect(requests.map((r) => (r as { text: string }).text)).toEqual(["first", "latest", "second"]);
		expect(gateway.pendingEdits).toEqual([]);
	} finally {
		log.mockRestore();
	}
});

test("Slack failed edit stays queued until a fresh client acknowledges it", async () => {
	const log = spyOn(console, "error").mockImplementation(() => {});
	try {
		const bad = new Gateway();
		bad.failure = new Error("Slack offline");
		const gateway = liveGateway("/tmp/slack-not-connected.sock", new Api(), bad);
		gateway.sendEdit("C1:1.000", origin, "edit", engagement);
		await flush();
		expect(gateway.pendingEdits).toHaveLength(1);
		const good = new Gateway();
		gateway.adoptClient(good);
		await flush();
		expect(good.requests[0]?.verb).toBe("chat.edit");
		expect(gateway.pendingEdits).toEqual([]);
	} finally {
		log.mockRestore();
	}
});

test("Slack LRU refreshes duplicates and gateway never re-sends a duplicate message id", async () => {
	const lru = new LruSet(2);
	expect(() => new LruSet(0)).toThrow("Slack");
	expect(lru.addIfAbsent("a")).toBe(true);
	lru.addIfAbsent("b");
	expect(lru.addIfAbsent("a")).toBe(false);
	lru.addIfAbsent("c");
	expect(lru.addIfAbsent("b")).toBe(true);
	const client = new Gateway();
	const gateway = liveGateway("unused", new Api(), client);
	await gateway.requestInbound("C1:1.000", origin, "hi", engagement);
	expect(await gateway.requestInbound("C1:1.000", origin, "hi", engagement)).toBeUndefined();
	expect(client.requests).toHaveLength(1);
});

test("Slack OrderedIngress preserves per-conversation ordering and isolates failures", async () => {
	const log = spyOn(console, "error").mockImplementation(() => {});
	try {
		const ingress = new OrderedIngress();
		const order: string[] = [];
		let release!: () => void;
		ingress.run("a", async () => {
			await new Promise<void>((resolve) => {
				release = resolve;
			});
			order.push("a1");
			throw new Error("Slack test");
		});
		ingress.run("a", async () => {
			order.push("a2");
		});
		ingress.run("b", async () => {
			order.push("b");
		});
		await flush();
		expect(order).toEqual(["b"]);
		release();
		await ingress.drain();
		expect(order).toEqual(["b", "a1", "a2"]);
	} finally {
		log.mockRestore();
	}
});

test("Slack delivery converts markdown, warns of duplicates, ignores voice and confirms", async () => {
	const api = new Api();
	const gateway = new Gateway();
	await settleSlackDelivery(
		gateway,
		api,
		delivery({ text: "**bold** & [link](https://x)", duplicateWarning: true, voiceText: "spoken" }),
	);
	expect(api.posts).toEqual([["C1", "[recovered - may be a duplicate] *bold* &amp; <https://x|link>", undefined]]);
	expect(gateway.requests).toEqual([
		{ verb: "delivery.confirm", params: { deliveryId: "delivery", platformMessageId: "C1:2.000" } },
	]);
});

test("Slack delivery repairs leaked mentions through the directory before mrkdwn conversion", async () => {
	const api = new Api();
	const gateway = new Gateway();
	const mentions = {
		knownUsers: () => [{ id: "U0C2GSKTA6M", name: "bellman", profile: { display_name: "Bellman" } }],
	};
	await settleSlackDelivery(
		gateway,
		api,
		delivery({ text: "`<@U0C2GSKTA6M>` / @bellman / @U0BT1S5UGS1 / @unknown / **ok**" }),
		console,
		undefined,
		mentions,
	);
	expect(api.posts).toEqual([["C1", "<@U0C2GSKTA6M> / <@U0C2GSKTA6M> / <@U0BT1S5UGS1> / @unknown / *ok*", undefined]]);
	// Without a directory nothing is repaired: the delivery is still posted as-is.
	const plain = new Api();
	await settleSlackDelivery(new Gateway(), plain, delivery({ text: "@bellman hi" }));
	expect(plain.posts).toEqual([["C1", "@bellman hi", undefined]]);
});

test("Slack threaded delivery keeps every chunk in the thread; explicit same-channel replies thread", async () => {
	for (const extra of [
		{ origin: { platform: "slack", kind: "thread", conversationId: "C1:1.000", parentId: "C1" } as OriginRef },
		{ replyToMessageId: "C1:1.000" },
	]) {
		const api = new Api();
		await settleSlackDelivery(new Gateway(), api, delivery({ ...extra, text: "a".repeat(8001) }));
		expect(api.posts).toHaveLength(3);
		expect(api.posts.map((p) => p[2])).toEqual(["1.000", "1.000", "1.000"]);
		expect(api.posts.map((p) => p[1]).join("")).toBe("a".repeat(8001));
	}
	// A reply target in another channel is a definitive failure with no post at
	// all: answering here would confirm a reply to a message nobody here saw.
	{
		const api = new Api();
		const gateway = new Gateway();
		await settleSlackDelivery(gateway, api, delivery({ replyToMessageId: "C2:1.000" }));
		expect(api.posts).toEqual([]);
		expect(gateway.requests).toEqual([
			{
				verb: "delivery.fail",
				params: { deliveryId: "delivery", reason: expect.stringMatching(/foreign/), ambiguous: false },
			},
		]);
		expect(() => replyThreadTs(delivery({ replyToMessageId: "C2:1.000" }))).toThrow(SlackApiError);
	}
	// A thread origin whose id is not channel:ts is refused the same way: the
	// thread is the conversation itself, so the top level is the wrong place.
	const api = new Api();
	const gateway = new Gateway();
	await settleSlackDelivery(
		gateway,
		api,
		delivery({ origin: { platform: "slack", kind: "thread", conversationId: "garbage", parentId: "C1" } }),
	);
	expect(api.posts).toEqual([]);
	expect(gateway.requests[0]?.verb).toBe("delivery.fail");
});

test("Slack bare-ts reply targets thread in the origin channel; malformed targets post unthreaded", async () => {
	// Observed live: models drop the `channel:` prefix of a header id, and a
	// numeric round trip trims the ts. Both name a message in the origin channel.
	const dm: OriginRef = { platform: "slack", kind: "dm", conversationId: "D1", peerId: "U1" };
	for (const [extra, channel, ts] of [
		[{ replyToMessageId: "1790575366.547779" }, "C1", "1790575366.547779"],
		[{ replyToMessageId: "1790575366.547000" }, "C1", "1790575366.547000"],
		[{ origin: dm, replyToMessageId: "1790575366.547779" }, "D1", "1790575366.547779"],
	] as const) {
		const api = new Api();
		const gateway = new Gateway();
		await settleSlackDelivery(gateway, api, delivery(extra));
		expect(api.posts).toEqual([[channel, "hello", ts]]);
		expect(gateway.requests).toEqual([
			{ verb: "delivery.confirm", params: { deliveryId: "delivery", platformMessageId: `${channel}:2.000` } },
		]);
	}
	// A target that is not a message id at all carries no routing intent: the
	// answer lands at the top level of its own conversation instead of vanishing.
	for (const replyToMessageId of ["bad", "C1:", ":1.0", "1790575366"]) {
		const api = new Api();
		const gateway = new Gateway();
		await settleSlackDelivery(gateway, api, delivery({ replyToMessageId }));
		expect(api.posts).toEqual([["C1", "hello", undefined]]);
		expect(gateway.requests).toEqual([
			{ verb: "delivery.confirm", params: { deliveryId: "delivery", platformMessageId: "C1:2.000" } },
		]);
		expect(replyThreadTs(delivery({ replyToMessageId }))).toBeUndefined();
	}
	// A thread origin ignores the reply target: the bare ts cannot move it.
	const thread: OriginRef = { platform: "slack", kind: "thread", conversationId: "C1:1.000", parentId: "C1" };
	expect(replyThreadTs(delivery({ origin: thread, replyToMessageId: "9.999" }))).toBe("1.000");
});

for (const error of [new TypeError("Slack network lost"), new SlackApiError(403, "not_allowed")])
	test(`Slack delivery failure classifies ${error.name}`, async () => {
		const api = new Api();
		api.failure = error;
		const gateway = new Gateway();
		await settleSlackDelivery(gateway, api, delivery());
		expect(gateway.requests).toEqual([
			{
				verb: "delivery.fail",
				params: { deliveryId: "delivery", reason: error.message, ambiguous: error instanceof TypeError },
			},
		]);
	});

test("Slack delivery ignores foreign origins and absent delivery ids", async () => {
	const api = new Api();
	const gateway = new Gateway();
	await settleSlackDelivery(
		gateway,
		api,
		delivery({ origin: { platform: "discord", kind: "channel", conversationId: "C1" } }),
	);
	await settleSlackDelivery(gateway, api, delivery({ deliveryId: undefined }));
	expect(api.posts).toEqual([]);
	expect(gateway.requests).toEqual([]);
});

for (const [emoji, emojiName, name] of [
	["👍", "thumbsup", "+1"],
	["🦞", "lobster", "lobster"],
] as const)
	test(`Slack reaction ${emoji} maps without a text fallback`, async () => {
		const api = new Api();
		const gateway = new Gateway();
		await settleSlackDelivery(gateway, api, delivery({ reaction: { targetMessageId: "C1:1.000", emoji, emojiName } }));
		expect(api.reactions).toEqual([["C1", "1.000", name]]);
		expect(api.posts).toEqual([]);
		expect(gateway.requests).toEqual([{ verb: "delivery.confirm", params: { deliveryId: "delivery" } }]);
	});

for (const [target, reason] of [
	["broken", "malformed"],
	["C2:1.000", "foreign channel"],
])
	test(`Slack reaction rejects ${reason} target definitively`, async () => {
		const api = new Api();
		const gateway = new Gateway();
		await settleSlackReaction(
			gateway,
			api,
			delivery({ reaction: { targetMessageId: target as string, emoji: "👍", emojiName: "thumbsup" } }),
		);
		expect(api.reactions).toEqual([]);
		expect(gateway.requests).toEqual([
			{
				verb: "delivery.fail",
				params: { deliveryId: "delivery", ambiguous: false, reason: expect.stringContaining(reason as string) },
			},
		]);
	});

for (const code of ["already_reacted", "not_reactable"])
	test(`Slack real API reaction settlement handles ${code}`, async () => {
		const api = new SlackWebApi("test", async () => Response.json({ ok: false, error: code }));
		const gateway = new Gateway();
		await settleSlackReaction(
			gateway,
			api,
			delivery({ reaction: { targetMessageId: "C1:1.000", emoji: "👍", emojiName: "thumbsup" } }),
		);
		expect(gateway.requests).toEqual([
			{
				verb: code === "already_reacted" ? "delivery.confirm" : "delivery.fail",
				params: {
					deliveryId: "delivery",
					...(code === "already_reacted"
						? {}
						: { ambiguous: false, reason: "Slack API request failed: not_reactable" }),
				},
			},
		]);
	});

test("Slack inbound reactions carry action metadata and ignore the bot", async () => {
	const f = await fixture();
	try {
		for (const type of ["reaction_added", "reaction_removed"])
			await f.event({
				type,
				user: "U1",
				reaction: "+1",
				item: { type: "message", channel: "C1", ts: "1.000" },
				event_ts: "2.000",
			});
		await f.event({
			type: "reaction_added",
			user: "UBOT",
			reaction: "+1",
			item: { type: "message", channel: "C1", ts: "1.000" },
			event_ts: "2.000",
		});
		expect(f.client.requests).toEqual(
			["add", "remove"].map((action) => ({
				verb: "engagement.reaction",
				params: {
					origin,
					targetMessageId: "C1:1.000",
					emoji: "👍",
					action,
					engagement: { ...engagement, authorIsBot: false, authorName: "Alice" },
				},
			})),
		);
	} finally {
		f.socket.stop();
	}
});

test("Slack cold-cache bot reactions resolve classification before forwarding", async () => {
	const f = await fixture(undefined, { autoRecover: false });
	const calls: string[] = [];
	f.api.usersInfo = async (id) => {
		calls.push(id);
		return { id, name: "otherbot", is_bot: true, profile: { display_name: "otherbot" } };
	};
	try {
		await f.event({
			type: "reaction_removed",
			user: "UOTHER",
			reaction: "+1",
			item: { type: "message", channel: "C1", ts: "1.000" },
			event_ts: "2.000",
		});
		expect(calls).toEqual(["UOTHER"]);
		const reactions = f.client.requests.filter((request) => request.verb === "engagement.reaction");
		expect(reactions).toHaveLength(1);
		expect(reactions[0]?.params).toMatchObject({
			action: "remove",
			engagement: { authorId: "UOTHER", authorIsBot: true },
		});
	} finally {
		f.socket.stop();
	}
});

test("Slack uncached human reactions are retained and retried after transient users.info failure", async () => {
	const f = await fixture(undefined, { autoRecover: false });
	let calls = 0;
	f.api.usersInfo = async (id) => {
		calls++;
		if (calls === 1) throw new Error("Slack unavailable");
		return { id, name: "human", profile: { display_name: "Human" } };
	};
	try {
		await f.event({
			type: "reaction_added",
			user: "UFAIL",
			reaction: "+1",
			item: { type: "message", channel: "C1", ts: "1.000" },
			event_ts: "2.000",
		});
		let reactions = f.client.requests.filter((request) => request.verb === "engagement.reaction");
		for (let attempt = 0; attempt < 100 && reactions.length === 0; attempt++) {
			await Bun.sleep(10);
			reactions = f.client.requests.filter((request) => request.verb === "engagement.reaction");
		}
		expect(calls).toBe(2);
		expect(reactions).toHaveLength(1);
		expect(reactions[0]?.params).toMatchObject({
			action: "add",
			engagement: { authorId: "UFAIL", authorIsBot: false },
		});
	} finally {
		f.socket.stop();
	}
});

test("Slack permanently unclassified reactor is logged and not forwarded as human", async () => {
	const f = await fixture(undefined, { autoRecover: false });
	f.api.usersInfo = async () => {
		throw new Error("Slack unavailable");
	};
	try {
		await f.event({
			type: "reaction_added",
			user: "UFAIL",
			reaction: "+1",
			item: { type: "message", channel: "C1", ts: "1.000" },
			event_ts: "2.000",
		});
		for (let attempt = 0; attempt < 100; attempt++) {
			if (f.logs.some((line) => line.includes("reactor identity lookup failed"))) break;
			await Bun.sleep(10);
		}
		expect(f.client.requests.filter((request) => request.verb === "engagement.reaction")).toHaveLength(0);
		expect(f.logs.some((line) => line.includes("reactor identity lookup failed"))).toBe(true);
	} finally {
		f.socket.stop();
	}
});

test("Slack reactions follow the session their target message was routed to", async () => {
	const f = await fixture();
	try {
		const root = "1700000001.000000";
		const thread = { platform: "slack", kind: "thread", conversationId: `C1:${root}`, parentId: "C1" };
		await f.event({ ...inbound({ ts: "1700000002.000001", text: "reply", thread_ts: root, parent_user_id: "UBOT" }) });
		const react = (ts: string) =>
			f.event({
				type: "reaction_added",
				user: "U1",
				reaction: "+1",
				item: { type: "message", channel: "C1", ts },
				event_ts: "1700000009.000000",
			});
		await react("1700000002.000001");
		// A message the adapter never routed keeps the channel fallback.
		await react("1700000003.000001");
		const reactions = f.client.requests.filter((request) => request.verb === "engagement.reaction");
		expect(reactions.map((request) => (request.params as { origin: unknown }).origin)).toEqual([thread, origin]);
	} finally {
		f.socket.stop();
	}
});

test("Slack reactions to the bot's own file share follow the delivery that uploaded it, matched by file id", async () => {
	const { mkdir, mkdtemp, writeFile, realpath, rm } = await import("node:fs/promises");
	const home = await mkdtemp(join(tmpdir(), "slack-file-share-"));
	const f = await fixture();
	try {
		// Same name and destination; only the bytes tell the two uploads apart.
		const fileWith = async (dir: string, body: string) => {
			await mkdir(join(home, dir));
			const path = join(home, dir, "reply.txt");
			await writeFile(path, body);
			return { path: await realpath(path), name: "reply.txt", size: body.length };
		};
		const threadFile = await fileWith("t", "thread");
		const channelFile = await fileWith("c", "channel");
		const root = "1700000001.000000";
		const thread = { platform: "slack", kind: "thread", conversationId: `C1:${root}`, parentId: "C1" } as const;
		// Both uploads reserve an id and then hang: Slack's share events arrive before either HTTP response.
		const pending: (() => void)[] = [];
		const reservedOrder: string[] = [];
		f.api.uploadFile = (
			_channel: string,
			upload: { readonly bytes: Uint8Array },
			_threadTs?: string,
			_comment?: string,
			onReserved?: (fileId: string) => void,
		) => {
			const fileId = new TextDecoder().decode(upload.bytes) === "thread" ? "F1" : "F2";
			reservedOrder.push(fileId);
			onReserved?.(fileId);
			const { promise, resolve } = Promise.withResolvers<void>();
			pending.push(resolve);
			return promise;
		};
		const push = (message: ChatMessagePayload) => {
			for (const handler of f.client.handlers) handler(message);
		};
		// A thread-session upload, and a channel-session turn uploading the same name into that same thread.
		push(delivery({ deliveryId: "thread-file", origin: thread, file: threadFile }));
		push(delivery({ deliveryId: "channel-file", replyToMessageId: `C1:${root}`, file: channelFile }));
		for (let i = 0; i < 200 && pending.length < 2; i++) await Bun.sleep(5);
		expect(pending).toHaveLength(2);
		const share = (ts: string, id: string) =>
			f.event({
				...inbound({ ts, text: "", thread_ts: root, user: "UBOT" }),
				subtype: "file_share",
				files: [{ id, name: "reply.txt" }],
			});
		// The events land in the reverse of upload order, and before either upload answers.
		const [first = "", second = ""] = reservedOrder;
		await share("1700000004.000001", second);
		await share("1700000004.000002", first);
		// An own share with no recorded upload stays unknown.
		await share("1700000004.000003", "F9");
		for (const resolve of pending) resolve();
		const react = (ts: string) =>
			f.event({
				type: "reaction_added",
				user: "U1",
				reaction: "+1",
				item: { type: "message", channel: "C1", ts },
				event_ts: "1700000009.000000",
			});
		await react("1700000004.000001");
		await react("1700000004.000002");
		await react("1700000004.000003");
		expect(chatSends(f.client)).toHaveLength(0);
		const reactions = f.client.requests.filter((request) => request.verb === "engagement.reaction");
		const originOf = (fileId: string) => (fileId === "F1" ? thread : origin);
		expect(reactions.map((request) => (request.params as { origin: unknown }).origin)).toEqual([
			originOf(second),
			originOf(first),
			origin,
		]);
		const deliveryOf = (fileId: string) => (fileId === "F1" ? "thread-file" : "channel-file");
		const confirms = f.client.requests
			.filter((request) => request.verb === "delivery.confirm")
			.map((request) => request.params);
		expect(confirms).toEqual(
			expect.arrayContaining([
				{ deliveryId: deliveryOf(second), platformMessageId: "C1:1700000004.000001" },
				{ deliveryId: deliveryOf(first), platformMessageId: "C1:1700000004.000002" },
			]),
		);
	} finally {
		f.socket.stop();
		await rm(home, { recursive: true, force: true });
	}
});

test("a file share event arriving after upload confirmation still attaches the delivery platform id", async () => {
	const { mkdir, mkdtemp, writeFile, realpath, rm } = await import("node:fs/promises");
	const home = await mkdtemp(join(tmpdir(), "slack-file-share-late-"));
	const f = await fixture();
	try {
		await mkdir(join(home, "late"));
		const path = join(home, "late", "reply.txt");
		await writeFile(path, "late");
		const file = { path: await realpath(path), name: "reply.txt", size: 4 };
		f.api.uploadFile = async (_channel, _upload, _threadTs, _comment, onReserved?: (fileId: string) => void) => {
			onReserved?.("F3");
		};
		for (const handler of f.client.handlers) handler(delivery({ deliveryId: "late-file", file }));
		for (let i = 0; i < 100 && !f.client.requests.some((request) => request.verb === "delivery.confirm"); i++)
			await Bun.sleep(5);
		expect(f.client.requests.filter((request) => request.verb === "delivery.confirm")).toEqual([
			{ verb: "delivery.confirm", params: { deliveryId: "late-file" } },
		]);
		await f.event({
			...inbound({ ts: "1700000005.000001", text: "", user: "UBOT" }),
			subtype: "file_share",
			files: [{ id: "F3", name: "reply.txt" }],
		});
		expect(f.client.requests.filter((request) => request.verb === "delivery.confirm")).toEqual([
			{ verb: "delivery.confirm", params: { deliveryId: "late-file" } },
			{ verb: "delivery.confirm", params: { deliveryId: "late-file", platformMessageId: "C1:1700000005.000001" } },
		]);
	} finally {
		f.socket.stop();
		await rm(home, { recursive: true, force: true });
	}
});

test("a failed late file-share confirmation is retained and replayed after an adapter restart", async () => {
	const { mkdir, mkdtemp, writeFile, realpath, rm } = await import("node:fs/promises");
	const home = await mkdtemp(join(tmpdir(), "slack-file-share-retry-"));
	const f = await fixture();
	let restartedAdapter: Awaited<ReturnType<typeof fixture>> | undefined;
	try {
		await mkdir(join(home, "retry"));
		const path = join(home, "retry", "reply.txt");
		await writeFile(path, "retry");
		const file = { path: await realpath(path), name: "reply.txt", size: 5 };
		f.api.uploadFile = async (_channel, _upload, _threadTs, _comment, onReserved?: (fileId: string) => void) => {
			onReserved?.("F4");
		};
		for (const handler of f.client.handlers) handler(delivery({ deliveryId: "retry-file", file }));
		for (let i = 0; i < 100 && !f.client.requests.some((request) => request.verb === "delivery.confirm"); i++)
			await Bun.sleep(5);
		f.client.failure = new Error("gateway unavailable");
		await f.event({
			...inbound({ ts: "1700000006.000001", text: "", user: "UBOT" }),
			subtype: "file_share",
			files: [{ id: "F4", name: "reply.txt" }],
		});
		const persisted = await loadRecoveryCursors(f.recoveryCursorPath);
		expect(persisted.pendingDeliveryConfirms["retry-file"]).toBe("C1:1700000006.000001");
		f.socket.stop();
		f.client.failure = undefined;

		restartedAdapter = await fixture(undefined, { autoRecover: false, recoveryCursorPath: f.recoveryCursorPath });
		for (
			let i = 0;
			i < 200 &&
			!restartedAdapter.client.requests.some(
				(request) =>
					request.verb === "delivery.confirm" &&
					(request.params as { platformMessageId?: string }).platformMessageId === "C1:1700000006.000001",
			);
			i++
		)
			await Bun.sleep(5);
		expect(restartedAdapter.client.requests.filter((request) => request.verb === "delivery.confirm")).toContainEqual({
			verb: "delivery.confirm",
			params: { deliveryId: "retry-file", platformMessageId: "C1:1700000006.000001" },
		});
		// The pending entry is persisted clear after the confirmed request settles,
		// so wait for that write instead of racing it with a single file read.
		for (let i = 0; i < 200; i++) {
			const persistedState = await loadRecoveryCursors(f.recoveryCursorPath);
			if (persistedState.pendingDeliveryConfirms["retry-file"] === undefined) break;
			await Bun.sleep(5);
		}
		expect((await loadRecoveryCursors(f.recoveryCursorPath)).pendingDeliveryConfirms["retry-file"]).toBeUndefined();
	} finally {
		f.socket.stop();
		restartedAdapter?.socket.stop();
		await rm(home, { recursive: true, force: true });
	}
});

test("Slack reaction request rejection does not reconnect the healthy client", async () => {
	const log = spyOn(console, "error").mockImplementation(() => {});
	try {
		const client = new Gateway();
		const gateway = liveGateway("unused", new Api(), client);
		client.failure = new Error("Slack metadata rejected");
		gateway.sendReaction({ origin, targetMessageId: "C1:1.000", emoji: "👍", action: "add", engagement });
		await flush();
		client.failure = undefined;
		await gateway.requestInbound("C1:2.000", origin, "hi", engagement);
		expect(client.requests.map((r) => r.verb)).toEqual(["engagement.reaction", "chat.send"]);
	} finally {
		log.mockRestore();
	}
});

test("Slack subscription and adopted client handlers unsubscribe cleanly", async () => {
	const api = new Api();
	const client = new Gateway();
	const off = subscribeSlackDeliveries(client, api);
	for (const handler of client.handlers) handler(delivery());
	await flush();
	expect(api.posts).toHaveLength(1);
	off();
	expect(client.handlers.size).toBe(0);
	const gateway = liveGateway("unused", api, client);
	const seen: ChatMessagePayload[] = [];
	const unlisten = gateway.onChatMessage((message) => seen.push(message));
	for (const handler of client.handlers) handler(delivery({ deliveryId: undefined }));
	expect(seen).toHaveLength(1);
	unlisten();
	const next = new Gateway();
	gateway.adoptClient(next);
	expect(client.handlers.size).toBe(0);
});

test("Slack monitor tolerates two strikes and reconnects on the third", () => {
	expect(monitorFailureDecision(0)).toEqual({ action: "retry", strikes: 1 });
	expect(monitorFailureDecision(1)).toEqual({ action: "retry", strikes: 2 });
	expect(monitorFailureDecision(2)).toEqual({ action: "reconnect" });
});

test("Slack adapter stop clears monitor and reconnect timers", async () => {
	// Observe this gateway's own reconnect attempts. Earlier tests leave adapters
	// whose default-backoff reconnect logs land in this window on a slow runner, so
	// a shared console.log count is not evidence about this instance.
	const log = spyOn(console, "log").mockImplementation(() => {});
	try {
		const gateway = liveGateway(
			"/tmp/unused.sock",
			new Api(),
			undefined,
			undefined,
			undefined,
			{ healthy: 10, degraded: 5 },
			10,
		);
		const connect = spyOn(gateway, "connect");
		const client = new Gateway();
		client.failure = new Error("status failed");
		gateway.adoptClient(client);
		// Three failed status probes schedule a reconnect; its timer firing proves
		// both timers ran before stop.
		const deadline = Date.now() + 5_000;
		while (connect.mock.calls.length === 0 && Date.now() < deadline) await Bun.sleep(1);
		expect(connect.mock.calls.length).toBeGreaterThan(0);
		gateway.stop();
		const connects = connect.mock.calls.length;
		const probes = client.requests.length;
		// Several reconnect (10-20ms) and monitor (5-10ms) periods.
		await Bun.sleep(100);
		expect(connect.mock.calls.length).toBe(connects);
		expect(client.requests.length).toBe(probes);
	} finally {
		log.mockRestore();
	}
});

for (const command of ["/new", "/reset", "/stop", "/restart", "/model", "/monitor", "/unknown"])
	test(`Slack slash ${command} delegates authorization and responds honestly`, async () => {
		const f = await fixture();
		try {
			for (const engaged of [true, false]) {
				f.client.engaged = engaged;
				await f.handleSlashCommand({
					command,
					text: "",
					user_id: "U1",
					user_name: "alice",
					channel_id: "D1",
					trigger_id: String(engaged),
					response_url: "https://hooks.slack.test/response",
				});
				expect(f.api.responses.at(-1)).toEqual([
					"https://hooks.slack.test/response",
					{
						response_type: "ephemeral",
						text:
							command === "/unknown"
								? "unknown command"
								: engaged
									? command === "/restart"
										? "🦞 restarting the gateway"
										: command === "/model"
											? "🦞 model command accepted"
											: command === "/monitor"
												? "🦞 monitor command accepted"
												: command === "/stop"
													? "🦞 stop command accepted"
													: "🦞 session reset"
									: "not authorized for session commands here",
					},
				]);
			}
			expect(f.client.requests).toEqual(
				command === "/unknown"
					? []
					: [true, false].map((engaged) => ({
							verb: "chat.send",
							params: {
								messageId: `slash-${engaged}`,
								origin: { platform: "slack", kind: "dm", conversationId: "D1", peerId: "U1" },
								text: command,
								engagement: { mentioned: true, group: false, authorId: "U1", authorHandle: "alice", trust: "member" },
							},
						})),
			);
		} finally {
			f.socket.stop();
		}
	});

test("Slack slash arguments reach the gateway as one command line", async () => {
	const f = await fixture();
	try {
		const send = async (text: string, trigger: string) =>
			await f.handleSlashCommand({
				command: "/model",
				text,
				user_id: "U1",
				user_name: "alice",
				channel_id: "D1",
				trigger_id: trigger,
				response_url: "https://hooks.slack.test/response",
			});
		// An argument must survive: a bare `/model` only READS the selection, so a
		// dropped argument silently turns a rebind into a no-op that acks success.
		await send("  preset frontier-default  ", "with-argument");
		await send("", "bare");
		expect(f.client.requests.map((request) => (request.params as { text: string }).text)).toEqual([
			"/model preset frontier-default",
			"/model",
		]);
	} finally {
		f.socket.stop();
	}
});

test("Slack startup awaits Socket Mode start and slow name lookup cannot reorder a conversation", async () => {
	const api = new Api();
	let releaseUser!: () => void;
	const usersInfo = api.usersInfo.bind(api);
	api.usersInfo = async (id) => {
		if (id === "U1")
			await new Promise<void>((resolve) => {
				releaseUser = resolve;
			});
		return usersInfo(id);
	};
	let created!: (socket: Socket) => void;
	const socketReady = new Promise<Socket>((resolve) => {
		created = resolve;
	});
	let resolved = false;
	const starting = startSlackAdapter(
		{
			botToken: "unused",
			appToken: "unused",
			botTokenFile: "bot",
			appTokenFile: "app",
			configPath: "test",
			gatewaySocket: `/tmp/slack-missing-${crypto.randomUUID()}.sock`,
		},
		{
			api,
			connectGateway: async () => {},
			// Never the ambient $GAJAEWAY_HOME store: this process may be a real host.
			recoveryCursorPath: join(tmpdir(), `slack-recovery-${crypto.randomUUID()}.json`),
			log: { log() {}, error() {} },
			socketFactory: () => {
				const socket = new Socket();
				created(socket);
				return socket;
			},
		},
	).then((adapter) => {
		resolved = true;
		return adapter;
	});
	const socket = await socketReady;
	await flush();
	expect(resolved).toBe(false);
	socket.onopen?.({});
	const adapter = await starting;
	const client = new Gateway();
	adapter.gateway.adoptClient(client);
	try {
		await adapter.handleEvent({ ...inbound() });
		await adapter.handleEvent({ ...inbound({ ts: "1700000001.000", user: "U2", text: "second" }) });
		await adapter.handleEvent({ ...inbound({ channel: "C2", user: "U3", text: "parallel" }) });
		await flush();
		expect(client.requests.map((r) => (r.params as { text: string }).text)).toEqual(["parallel"]);
		releaseUser();
		await adapter.ingress.drain();
		expect(client.requests.map((r) => (r.params as { text: string }).text)).toEqual(["parallel", "hello", "second"]);
	} finally {
		adapter.socket.stop();
		adapter.recovery.stop();
	}
});

test("Slack recovery replays a configured channel's gap through chat.send and advances the watermark only on ack", async () => {
	const f = await fixture({ C1: { engagement: "open" } }, { autoRecover: false });
	try {
		// Newest first, as Slack pages them; one of ours, one from a human, one edit-free repeat.
		f.api.history.C1 = [
			{ type: "message", user: "U1", ts: "1700000050.000002", text: "second" },
			{ type: "message", user: "UBOT", ts: "1700000050.000001", text: "ours" },
			{ type: "message", user: "U1", ts: "1700000040.000001", text: "first" },
		];
		expect(await f.recoverMissedMessages()).toBe(true);
		const sends = f.client.requests.filter((request) => request.verb === "chat.send");
		expect(sends.map((request) => (request.params as { messageId: string; text: string }).text)).toEqual([
			"first",
			"second",
		]);
		expect((sends[0]?.params as { messageId: string }).messageId).toBe("C1:1700000040.000001");
		const cursors = await loadRecoveryCursors(f.recoveryCursorPath);
		expect(cursors.recoveredThrough.C1).toBe("1700000050.000002");
		// A second pass is a no-op: everything is behind the watermark.
		f.client.requests.length = 0;
		expect(await f.recoverMissedMessages()).toBe(true);
		expect(f.client.requests.filter((request) => request.verb === "chat.send")).toHaveLength(0);
	} finally {
		f.socket.stop();
		f.recovery.stop();
	}
});

test("Slack recovery keeps the watermark when the gateway is unavailable and quarantines unreadable channels", async () => {
	const f = await fixture({ C1: { engagement: "open" }, C9: { engagement: "open" } }, { autoRecover: false });
	try {
		f.api.history.C1 = [{ type: "message", user: "U1", ts: "1700000040.000001", text: "first" }];
		f.client.failure = new Error("gateway down");
		expect(await f.recoverMissedMessages()).toBe(false);
		let cursors = await loadRecoveryCursors(f.recoveryCursorPath);
		expect(cursors.recoveredThrough.C1).toBeUndefined();
		// C9 has no history at all: channel_not_found is permanent and counted.
		expect(cursors.quarantined.C9?.failures).toBe(1);
		// A failed send detaches the link; without one a pass refuses to run at all.
		expect(f.gateway.connected).toBe(false);
		expect(await f.recoverMissedMessages()).toBe(false);
		expect(f.api.historyCalls).toHaveLength(2);
		// The link comes back: the same message is retried, not remembered as seen.
		f.client.failure = undefined;
		f.gateway.adoptClient(f.client);
		expect(await f.recoverMissedMessages()).toBe(false);
		cursors = await loadRecoveryCursors(f.recoveryCursorPath);
		expect(cursors.recoveredThrough.C1).toBe("1700000040.000001");
		expect(cursors.quarantined.C9?.failures).toBe(2);
		// Three strikes: the channel is skipped until the next connect probes it again.
		for (let pass = 0; pass < 4; pass++) await f.recoverMissedMessages();
		cursors = await loadRecoveryCursors(f.recoveryCursorPath);
		expect(cursors.quarantined.C9?.failures).toBe(3);
		expect(f.api.historyCalls.filter((channel) => channel === "C9")).toHaveLength(3);
	} finally {
		f.socket.stop();
		f.recovery.stop();
	}
});

test("Slack shares image admission between live conversations and recovery without blocking text", async () => {
	let release!: () => void;
	const held = new Promise<void>((resolve) => {
		release = resolve;
	});
	let started!: () => void;
	const bothStarted = new Promise<void>((resolve) => {
		started = resolve;
	});
	let downloads = 0;
	const f = await fixture(
		{ C1: { engagement: "open" } },
		{
			autoRecover: false,
			imageFetch: async () => {
				downloads++;
				if (downloads === 2) started();
				if (downloads <= 2) await held;
				return new Response(ONE_PIXEL_PNG, { headers: { "content-type": "image/png" } });
			},
		},
	);
	const file = { name: "photo.png", mimetype: "image/png", url_private: "https://files.slack.com/photo.png" };
	try {
		await f.handleEvent({ ...inbound({ channel: "C2", files: [file] }) });
		await f.handleEvent({ ...inbound({ channel: "C3", files: [file] }) });
		await bothStarted;
		f.api.history.C1 = [{ type: "message", user: "U1", ts: "1700000040.000001", text: "recovered", files: [file] }];
		for (let i = 0; i < 4; ++i) expect(await f.recoverMissedMessages()).toBe(false);
		expect(downloads).toBe(2);
		expect((await loadRecoveryCursors(f.recoveryCursorPath)).recoveredThrough.C1).toBeUndefined();
		expect(chatSends(f.client)).toEqual([]);

		await f.handleEvent({ ...inbound({ channel: "C4", text: "plain text" }) });
		await f.handleEvent({
			...inbound({ channel: "C5", text: "unsupported", files: [{ name: "image.gif", mimetype: "image/gif" }] }),
		});
		await f.handleEvent({ ...inbound({ channel: "C6", text: "rejected image", files: [file] }) });
		await flush();
		expect(
			chatSends(f.client)
				.map((send) => send.text)
				.sort(),
		).toEqual(["plain text", "unsupported\n[image · image.gif]"]);
		expect(downloads).toBe(2);
		expect(f.logs).toContain("Slack image input preparation failed; chat.send was not dispatched.");

		release();
		await f.ingress.drain();
		expect(await f.recoverMissedMessages()).toBe(true);
		expect(downloads).toBe(3);
		expect((await loadRecoveryCursors(f.recoveryCursorPath)).recoveredThrough.C1).toBe("1700000040.000001");
		const recovered = chatSends(f.client).filter((send) => send.text === "recovered\n[image · photo.png]");
		expect(recovered).toHaveLength(1);
		expect(recovered[0]?.images).toHaveLength(1);
		expect(f.api.posts).toEqual([]);
	} finally {
		release();
		f.socket.stop();
	}
});

test("Slack retains a failed image job's slot until its sibling download settles", async () => {
	let release!: () => void;
	const held = new Promise<void>((resolve) => {
		release = resolve;
	});
	let started!: () => void;
	const bothStarted = new Promise<void>((resolve) => {
		started = resolve;
	});
	let downloads = 0;
	const f = await fixture(undefined, {
		autoRecover: false,
		imageFetch: async (input) => {
			if (String(input).endsWith("/fail.png")) return new Response("unavailable", { status: 503 });
			if (++downloads === 2) started();
			await held;
			return new Response(ONE_PIXEL_PNG);
		},
	});
	const file = { name: "photo.png", mimetype: "image/png", url_private: "https://files.slack.com/photo.png" };
	try {
		await f.handleEvent({
			...inbound({
				channel: "C2",
				files: [{ mimetype: "image/png", url_private: "https://files.slack.com/fail.png" }, file],
			}),
		});
		await f.handleEvent({ ...inbound({ channel: "C3", files: [file] }) });
		await bothStarted;
		await flush();
		await f.handleEvent({ ...inbound({ channel: "C4", files: [file] }) });
		await flush();
		expect(downloads).toBe(2);
		expect(chatSends(f.client)).toEqual([]);
		expect(f.logs).toContain("Slack image input preparation failed; chat.send was not dispatched.");
	} finally {
		release();
		await f.ingress.drain();
		f.socket.stop();
	}
});

test("Slack recovery advances past a live-delivered image without downloading it again", async () => {
	let downloads = 0;
	const f = await fixture(
		{ C1: { engagement: "open" } },
		{
			autoRecover: false,
			imageFetch: async () => {
				downloads++;
				return downloads === 1 ? new Response(ONE_PIXEL_PNG) : new Response("expired", { status: 404 });
			},
		},
	);
	const message = inbound({
		ts: "1700000040.000001",
		files: [{ name: "photo.png", mimetype: "image/png", url_private: "https://files.slack.com/photo.png" }],
	});
	try {
		await f.event({ ...message });
		f.api.history.C1 = [{ ...message }];
		expect(await f.recoverMissedMessages()).toBe(true);
		expect(downloads).toBe(1);
		expect(chatSends(f.client)).toHaveLength(1);
		const cursors = await loadRecoveryCursors(f.recoveryCursorPath);
		expect(cursors.recoveredThrough.C1).toBe(message.ts);
		expect(cursors.deadLetters).toHaveLength(0);
	} finally {
		f.socket.stop();
	}
});

test("Slack recovery skips acknowledged images when a budget-limited pass is retried", async () => {
	let clock = 0;
	const monotonic = spyOn(performance, "now").mockImplementation(() => clock);
	let downloads = 0;
	const f = await fixture(
		{ C1: { engagement: "open" } },
		{
			autoRecover: false,
			imageFetch: async () => {
				downloads++;
				return new Response(ONE_PIXEL_PNG);
			},
		},
	);
	try {
		f.client.engaged = false;
		f.api.history.C1 = Array.from({ length: 9 }, (_, index) => ({
			...inbound({ ts: `17000000${String(40 + index)}.000001` }),
			files: [{ name: "photo.png", mimetype: "image/png", url_private: "https://files.slack.com/photo.png" }],
		})).reverse();
		expect(await f.recoverMissedMessages()).toBe(false);
		expect(downloads).toBe(8);
		expect((await loadRecoveryCursors(f.recoveryCursorPath)).recoveredThrough.C1).toBeUndefined();
		expect(await f.recoverMissedMessages()).toBe(false);
		expect(downloads).toBe(8);
		clock = 60_001;
		expect(await f.recoverMissedMessages()).toBe(true);
		expect(downloads).toBe(9);
		expect(chatSends(f.client)).toHaveLength(9);
		expect((await loadRecoveryCursors(f.recoveryCursorPath)).recoveredThrough.C1).toBe("1700000048.000001");
	} finally {
		f.socket.stop();
		monotonic.mockRestore();
	}
});

test.each([true, false])("Slack recovery joins live image preparation, success=%s", async (succeeds) => {
	let release!: () => void;
	const held = new Promise<void>((resolve) => {
		release = resolve;
	});
	let started!: () => void;
	const downloading = new Promise<void>((resolve) => {
		started = resolve;
	});
	let downloads = 0;
	const f = await fixture(
		{ C1: { engagement: "open" } },
		{
			autoRecover: false,
			imageFetch: async () => {
				downloads++;
				started();
				await held;
				return succeeds || downloads > 1 ? new Response(ONE_PIXEL_PNG) : new Response("unavailable", { status: 503 });
			},
		},
	);
	const message = inbound({
		ts: "1700000040.000001",
		files: [{ name: "photo.png", mimetype: "image/png", url_private: "https://files.slack.com/photo.png" }],
	});
	try {
		await f.handleEvent({ ...message });
		await downloading;
		let joined!: () => void;
		const joining = new Promise<void>((resolve) => {
			joined = resolve;
		});
		const requestPrepared = f.gateway.requestPrepared.bind(f.gateway);
		spyOn(f.gateway, "requestPrepared").mockImplementation((...args) => {
			const result = requestPrepared(...args);
			joined();
			return result;
		});
		f.api.history.C1 = [{ ...message }];
		const recovery = f.recoverMissedMessages();
		await joining;
		expect(downloads).toBe(1);
		expect(chatSends(f.client)).toHaveLength(0);
		expect((await loadRecoveryCursors(f.recoveryCursorPath)).recoveredThrough.C1).toBeUndefined();
		release();
		expect(await recovery).toBe(succeeds);
		await f.ingress.drain();
		if (!succeeds) {
			expect((await loadRecoveryCursors(f.recoveryCursorPath)).recoveredThrough.C1).toBeUndefined();
			expect(await f.recoverMissedMessages()).toBe(true);
		}
		expect(downloads).toBe(succeeds ? 1 : 2);
		expect(chatSends(f.client)).toHaveLength(1);
		expect((await loadRecoveryCursors(f.recoveryCursorPath)).recoveredThrough.C1).toBe(message.ts);
	} finally {
		release();
		await f.ingress.drain();
		f.socket.stop();
	}
});

test.each([404, 503])("Slack live image survives recovery's failed snapshot, status=%s", async (status) => {
	let release!: () => void;
	const held = new Promise<void>((resolve) => {
		release = resolve;
	});
	let started!: () => void;
	const downloading = new Promise<void>((resolve) => {
		started = resolve;
	});
	const urls: string[] = [];
	const f = await fixture(
		{ C1: { engagement: "open" } },
		{
			autoRecover: false,
			imageFetch: async (input) => {
				urls.push(String(input));
				if (String(input).endsWith("/old.png")) {
					started();
					await held;
					return new Response("unavailable", { status });
				}
				return new Response(ONE_PIXEL_PNG);
			},
		},
	);
	const image = { name: "photo.png", mimetype: "image/png" };
	const message = inbound({
		ts: "1700000040.000001",
		files: [{ ...image, url_private: "https://files.slack.com/old.png" }],
	});
	try {
		f.api.history.C1 = [{ ...message }];
		const recovery = f.recoverMissedMessages();
		await downloading;
		let joined!: () => void;
		const joining = new Promise<void>((resolve) => {
			joined = resolve;
		});
		const requestPrepared = f.gateway.requestPrepared.bind(f.gateway);
		spyOn(f.gateway, "requestPrepared").mockImplementation((...args) => {
			const result = requestPrepared(...args);
			joined();
			return result;
		});
		await f.handleEvent({ ...message, files: [{ ...image, url_private: "https://files.slack.com/new.png" }] });
		await joining;
		release();
		expect(await recovery).toBe(false);
		await f.ingress.drain();
		expect(urls).toEqual(["https://files.slack.com/old.png", "https://files.slack.com/new.png"]);
		expect(chatSends(f.client)).toHaveLength(1);
		expect(await f.recoverMissedMessages()).toBe(true);
		const cursors = await loadRecoveryCursors(f.recoveryCursorPath);
		expect(cursors.recoveredThrough.C1).toBe(message.ts);
		expect(cursors.deadLetters).toHaveLength(0);
	} finally {
		release();
		await f.ingress.drain();
		f.socket.stop();
	}
});

test("Slack recovery bounds terminal image failures before discarding", async () => {
	const f = await fixture({ C1: { engagement: "open" } }, { autoRecover: false });
	try {
		f.api.history.C1 = [
			{
				type: "message",
				user: "U1",
				ts: "1700000040.000001",
				text: "bad image",
				files: [{ name: "photo.png", mimetype: "image/png" }],
			},
		];
		for (let i = 0; i < 2; ++i) {
			expect(await f.recoverMissedMessages()).toBe(false);
			expect((await loadRecoveryCursors(f.recoveryCursorPath)).recoveredThrough.C1).toBeUndefined();
		}
		expect(await f.recoverMissedMessages()).toBe(true);
		const cursors = await loadRecoveryCursors(f.recoveryCursorPath);
		expect(cursors.recoveredThrough.C1).toBe("1700000040.000001");
		expect(cursors.deadLetters).toHaveLength(1);
		expect(chatSends(f.client)).toEqual([]);
	} finally {
		f.socket.stop();
	}
});

test("Slack recovery retains image messages and the watermark after a transient download failure", async () => {
	let imageAvailable = false;
	const f = await fixture(
		{ C1: { engagement: "open" } },
		{
			autoRecover: false,
			imageFetch: async () =>
				imageAvailable
					? new Response(ONE_PIXEL_PNG, { status: 200, headers: { "content-type": "image/png" } })
					: new Response("unavailable", { status: 503 }),
		},
	);
	try {
		f.api.history.C1 = [
			{
				type: "message",
				user: "U1",
				ts: "1700000040.000001",
				text: "inspect this",
				files: [
					{
						id: "F123456",
						name: "photo.png",
						mimetype: "image/png",
						url_private: "https://files.slack.com/files-pri/T1-F123456/photo.png",
					},
				],
			},
		];

		expect(await f.recoverMissedMessages()).toBe(false);
		expect((await loadRecoveryCursors(f.recoveryCursorPath)).recoveredThrough.C1).toBeUndefined();
		expect(f.client.requests.filter(({ verb }) => verb === "chat.send")).toEqual([]);
		expect(f.api.posts).toEqual([]);

		imageAvailable = true;
		expect(await f.recoverMissedMessages()).toBe(true);
		expect((await loadRecoveryCursors(f.recoveryCursorPath)).recoveredThrough.C1).toBe("1700000040.000001");
		const sends = f.client.requests.filter(({ verb }) => verb === "chat.send");
		expect(sends).toHaveLength(1);
		expect(sends[0]?.params).toMatchObject({
			text: expect.stringContaining("inspect this"),
			images: [{ mimeType: "image/jpeg" }],
		});
		expect(f.api.posts).toEqual([]);
	} finally {
		f.socket.stop();
		f.recovery.stop();
	}
});

test("Slack recovery revisits DMs seen live and a reconnect triggers a pass", async () => {
	const f = await fixture();
	try {
		await f.event({ type: "message", channel: "D1", channel_type: "im", user: "U1", ts: "1700000000.5", text: "hi" });
		f.api.history.D1 = [{ type: "message", user: "U1", ts: "1700000001.000000", text: "missed while down" }];
		f.client.requests.length = 0;
		expect(await f.recoverMissedMessages()).toBe(true);
		const sent = f.client.requests.find((request) => request.verb === "chat.send")?.params as {
			origin: OriginRef;
			text: string;
		};
		expect(sent.origin).toEqual({ platform: "slack", kind: "dm", conversationId: "D1", peerId: "U1" });
		expect(sent.text).toBe("missed while down");
		// Reconnect: the scheduler runs another pass, deduped by the LRU and the watermark.
		f.client.requests.length = 0;
		f.gateway.adoptClient(f.client);
		await flush();
		expect(f.api.historyCalls.filter((channel) => channel === "D1").length).toBeGreaterThanOrEqual(2);
		expect(f.client.requests.filter((request) => request.verb === "chat.send")).toHaveLength(0);
	} finally {
		f.socket.stop();
		f.recovery.stop();
	}
});

test("Slack recovery joins a still-pending live send instead of calling it a duplicate", async () => {
	// ARCH-02: the id must not be marked seen until the gateway acknowledges it.
	const f = await fixture({ C1: { engagement: "open" } }, { autoRecover: false });
	try {
		let release!: (error?: Error) => void;
		const held = new Promise<void>((resolve, reject) => {
			release = (error) => (error ? reject(error) : resolve());
		});
		const request = f.client.request.bind(f.client);
		f.client.request = async <T>(verb: string, params?: unknown): Promise<T> => {
			if (verb === "chat.send") await held;
			return request<T>(verb, params);
		};
		const live = f.gateway.requestInbound("C1:1700000040.000001", origin, "live", engagement);
		const recovered = f.gateway.requestRecovered("C1:1700000040.000001", origin, "live", engagement);
		await flush();
		// The live send fails before acceptance: recovery must see "unavailable", never "duplicate".
		release(new Error("gateway connection closed"));
		expect(await live).toBeUndefined();
		expect((await recovered).verdict).toBe("unavailable");
		// Now it is retried and acknowledged; a later join reports duplicate. The failed
		// send detached the link (as a real closed socket would), so it reconnects first.
		f.client.request = request;
		f.client.failure = undefined;
		f.gateway.adoptClient(f.client);
		expect((await f.gateway.requestRecovered("C1:1700000040.000001", origin, "live", engagement)).verdict).toBe(
			"acked",
		);
		expect((await f.gateway.requestRecovered("C1:1700000040.000001", origin, "live", engagement)).verdict).toBe(
			"duplicate",
		);
	} finally {
		f.socket.stop();
		f.recovery.stop();
	}
});

test("Slack never looks up a cold root for a reply the gateway refused", async () => {
	const f = await fixture();
	try {
		let lookups = 0;
		f.api.conversationsReplies = async (_channel: string, _ts: string, options?: { oldest?: string }) => {
			if (options?.oldest === undefined) lookups++;
			return { messages: [], has_more: false };
		};
		f.client.engaged = false;
		await f.event({
			...inbound({ ts: "1700000002.000001", text: "hi", thread_ts: "1700000001.000000", parent_user_id: "UBOT" }),
		});
		await Bun.sleep(0);
		expect(chatSends(f.client)).toHaveLength(1);
		expect(lookups).toBe(0);
	} finally {
		f.socket.stop();
	}
});

test("Slack bot-root replies never wait for the root text; later replies quote it once fetched", async () => {
	const f = await fixture();
	try {
		const root = "1700000001.000000";
		let lookups = 0;
		const { promise: rootFetched, resolve: releaseRoot } = Promise.withResolvers<void>();
		f.api.conversationsReplies = async (_channel: string, ts: string, options?: { oldest?: string }) => {
			// Thread recovery reads the root too (from `oldest`); count only the header lookup.
			if (options?.oldest === undefined) lookups++;
			await rootFetched;
			return {
				messages: ts === root ? [{ type: "message", user: "UBOT", ts: root, text: "IOPS-1 work\nthread" }] : [],
				has_more: false,
			};
		};
		const reply = (ts: string, text: string) => inbound({ ts, text, thread_ts: root, parent_user_id: "UBOT" });
		// The lookup is still pending: both replies are delivered at once, without a quote.
		await f.event({ ...reply("1700000002.000001", "first") });
		await f.event({ ...reply("1700000003.000001", "second") });
		expect(chatSends(f.client).map((send) => (send.engagement as { replyTo?: unknown }).replyTo)).toEqual([
			{ messageId: `C1:${root}`, authorId: "UBOT", fromSelf: true },
			{ messageId: `C1:${root}`, authorId: "UBOT", fromSelf: true },
		]);
		expect(lookups).toBe(1);
		releaseRoot();
		await Bun.sleep(0);
		await f.event({ ...reply("1700000004.000001", "third") });
		expect((chatSends(f.client).at(-1)?.engagement as { replyTo?: unknown } | undefined)?.replyTo).toEqual({
			messageId: `C1:${root}`,
			authorId: "UBOT",
			fromSelf: true,
			excerpt: "IOPS-1 work thread",
		});
		expect(lookups).toBe(1);
	} finally {
		f.socket.stop();
	}
});

test("Slack bot-root threads keep their thread session and stay recoverable after a restart", async () => {
	for (const initial of ["live", "recovered"]) {
		const channels = { C1: { engagement: "mention-open" as const } };
		const f = await fixture(channels, { autoRecover: false });
		let resumed: Awaited<ReturnType<typeof fixture>> | undefined;
		const root = "1700000001.000000";
		const threadOrigin = { platform: "slack", kind: "thread", conversationId: `C1:${root}`, parentId: "C1" };
		const rootMessage = { type: "message", user: "UBOT", ts: root, text: "bot parent", reply_count: 1 };
		const firstReply = inbound({
			ts: "1700000030.000001",
			text: "<@UBOT> first reply",
			thread_ts: root,
			parent_user_id: "UBOT",
		});
		try {
			f.api.conversationsReplies = async (_channel, ts) => ({
				messages: ts === root ? [rootMessage, { ...firstReply }] : [],
				has_more: false,
			});
			if (initial === "live") await f.event({ ...firstReply });
			f.api.history.C1 = [{ ...inbound({ ts: "1700000050.000001", text: "later channel context" }) }, rootMessage];
			expect(await f.recoverMissedMessages()).toBe(true);
			expect(chatSends(f.client).find((send) => send.text === "@UBOT first reply")).toMatchObject({
				origin: threadOrigin,
				engagement: { replyTo: { fromSelf: true } },
			});
			const saved = await loadRecoveryCursors(f.recoveryCursorPath);
			expect(saved.recoveredThrough.C1).toBe("1700000050.000001");
			expect(saved.participatedThreads[`C1:${root}`]).toBeDefined();
			f.socket.stop();

			resumed = await fixture(channels, { autoRecover: false, recoveryCursorPath: f.recoveryCursorPath });
			resumed.api.history.C1 = [];
			resumed.api.conversationsReplies = async (_channel, ts) => ({
				messages:
					ts === root
						? [rootMessage, { ...firstReply }, { ...inbound({ ts: "1700000060.000001", text: "<@UBOT> late reply" }) }]
						: [],
				has_more: false,
			});
			expect(await resumed.recoverMissedMessages()).toBe(true);
			expect(chatSends(resumed.client)).toHaveLength(1);
			expect(chatSends(resumed.client)[0]).toMatchObject({ origin: threadOrigin, text: "@UBOT late reply" });
			const recovered = await loadRecoveryCursors(resumed.recoveryCursorPath);
			expect(recovered.participatedThreads[`C1:${root}`]?.through).toBe("1700000060.000001");
		} finally {
			f.socket.stop();
			resumed?.socket.stop();
		}
	}
});

test("Slack recovery revisits a thread the persona joined after its parent fell behind the watermark", async () => {
	// ARCH-03: history only lists parents; replies to an old parent are found per thread.
	const f = await fixture({ C1: { engagement: "open" } }, { autoRecover: false });
	try {
		const replies: Record<string, Record<string, unknown>[]> = {};
		f.api.conversationsReplies = async (channel: string, ts: string) => ({
			messages: replies[`${channel}:${ts}`] ?? [],
			has_more: false,
		});
		// The persona is engaged in a thread rooted at 1.0 (live traffic).
		await f.event({ ...inbound({ ts: "1700000010.000001", thread_ts: "1700000001.000000", text: "in thread" }) });
		f.api.history.C1 = [{ type: "message", user: "U1", ts: "1700000050.000001", text: "unrelated newer" }];
		expect(await f.recoverMissedMessages()).toBe(true);
		let cursors = await loadRecoveryCursors(f.recoveryCursorPath);
		expect(cursors.recoveredThrough.C1).toBe("1700000050.000001");
		expect(Object.keys(cursors.participatedThreads)).toEqual(["C1:1700000001.000000", "C1:1700000050.000001"]);
		// A reply lands in that old thread while the adapter is down; history shows no parent.
		replies["C1:1700000001.000000"] = [
			{ type: "message", user: "U1", ts: "1700000001.000000", text: "root" },
			{ type: "message", user: "U1", ts: "1700000060.000001", text: "late reply" },
		];
		f.api.history.C1 = [];
		f.client.requests.length = 0;
		expect(await f.recoverMissedMessages()).toBe(true);
		const sent = f.client.requests.filter((request) => request.verb === "chat.send");
		expect(sent).toHaveLength(1);
		expect((sent[0]?.params as { origin: OriginRef; text: string }).text).toBe("late reply");
		expect((sent[0]?.params as { origin: OriginRef }).origin).toEqual({
			platform: "slack",
			kind: "thread",
			conversationId: "C1:1700000001.000000",
			parentId: "C1",
		});
		cursors = await loadRecoveryCursors(f.recoveryCursorPath);
		expect(cursors.participatedThreads["C1:1700000001.000000"]?.through).toBe("1700000060.000001");
	} finally {
		f.socket.stop();
		f.recovery.stop();
	}
});

test("Slack recovery drains an oversized gap across passes and only then moves the watermark", async () => {
	// ARCH-04: a truncated newest-first window resumes below what it delivered.
	const f = await fixture({ C1: { engagement: "open" } }, { autoRecover: false });
	try {
		const all = Array.from({ length: 6 }, (_, index) => ({
			type: "message",
			user: "U1",
			ts: `17000000${10 + index}.000001`,
			text: `m${index}`,
		})).reverse(); // newest first, as Slack returns them
		f.api.conversationsHistory = async (
			_channel: string,
			options: { oldest?: string; latest?: string; cursor?: string; limit?: number } = {},
		) => {
			const window = all.filter(
				(message) =>
					Number(message.ts) > Number(options.oldest ?? 0) &&
					(!options.latest || Number(message.ts) < Number(options.latest)),
			);
			const page = options.cursor === "p2" ? window.slice(2, 4) : window.slice(0, 2);
			const hasMore = options.cursor === "p2" ? window.length > 4 : window.length > 2;
			return {
				messages: page,
				has_more: hasMore,
				...(hasMore ? { next_cursor: options.cursor === "p2" ? "p3" : "p2" } : {}),
			};
		};
		const texts = () =>
			f.client.requests.filter((r) => r.verb === "chat.send").map((r) => (r.params as { text: string }).text);
		// Pass 1: two pages of two, truncated; delivers the newest four, no watermark yet.
		expect(await f.recoverMissedMessages()).toBe(false);
		expect(texts()).toEqual(["m2", "m3", "m4", "m5"]);
		let cursors = await loadRecoveryCursors(f.recoveryCursorPath);
		expect(cursors.recoveredThrough.C1).toBeUndefined();
		expect(cursors.continuation.C1).toEqual({ olderThan: "1700000012.000001", through: "1700000015.000001" });
		// Pass 2 resumes below m2 and closes the gap: watermark becomes the newest of the whole gap.
		expect(await f.recoverMissedMessages()).toBe(true);
		expect(texts()).toEqual(["m2", "m3", "m4", "m5", "m0", "m1"]);
		cursors = await loadRecoveryCursors(f.recoveryCursorPath);
		expect(cursors.continuation.C1).toBeUndefined();
		expect(cursors.recoveredThrough.C1).toBe("1700000015.000001");
	} finally {
		f.socket.stop();
		f.recovery.stop();
	}
});

test("Slack recovery dead-letters a payload the gateway keeps refusing but never a link outage", async () => {
	// ARCH-12: only terminal, payload-specific refusals burn the budget.
	const f = await fixture({ C1: { engagement: "open" } }, { autoRecover: false });
	try {
		f.api.history.C1 = [{ type: "message", user: "U1", ts: "1700000040.000001", text: "poison" }];
		const refused = Object.assign(new Error("chat.send requires non-empty text"), { code: "invalid_params" });
		// Every failed send detaches the link as a real closed socket would; each pass
		// therefore starts by re-adopting the client, like a reconnect.
		const pass = async (failure?: Error) => {
			f.client.failure = failure;
			f.gateway.adoptClient(f.client);
			return f.recoverMissedMessages();
		};
		expect(await pass(refused)).toBe(false);
		expect(await pass(refused)).toBe(false);
		let cursors = await loadRecoveryCursors(f.recoveryCursorPath);
		expect(cursors.attempts["C1:1700000040.000001"]?.attempts).toBe(2);
		expect(cursors.recoveredThrough.C1).toBeUndefined();
		// An outage in between does not count against the message.
		expect(await pass(new Error("gateway connection closed"))).toBe(false);
		cursors = await loadRecoveryCursors(f.recoveryCursorPath);
		expect(cursors.attempts["C1:1700000040.000001"]?.attempts).toBe(2);
		// Third terminal refusal: dead-lettered, digest recorded, channel moves on.
		expect(await pass(refused)).toBe(true);
		cursors = await loadRecoveryCursors(f.recoveryCursorPath);
		expect(cursors.deadLetters).toHaveLength(1);
		expect(cursors.deadLetters[0]).toMatchObject({
			messageId: "C1:1700000040.000001",
			classification: "terminal-message",
			attempts: 3,
		});
		expect(cursors.deadLetterDigest.C1?.count).toBe(1);
		expect(cursors.attempts["C1:1700000040.000001"]).toBeUndefined();
		expect(cursors.recoveredThrough.C1).toBe("1700000040.000001");
	} finally {
		f.socket.stop();
		f.recovery.stop();
	}
});

test("Slack recovery keeps retrying until its cursor state is actually on disk", async () => {
	// ARCH-14: in-memory progress that failed to persist is not completion.
	const f = await fixture({ C1: { engagement: "open" } }, { autoRecover: false });
	try {
		f.api.history.C1 = [{ type: "message", user: "U1", ts: "1700000040.000001", text: "first" }];
		const path = f.recoveryCursorPath;
		// Make the store unwritable by putting a FILE where its directory must go.
		const { mkdir, rm, writeFile } = await import("node:fs/promises");
		const { dirname } = await import("node:path");
		const storeDir = dirname(path);
		expect(storeDir.startsWith(join(tmpdir(), "slack-recovery-"))).toBe(true);
		await mkdir(dirname(storeDir), { recursive: true });
		await writeFile(storeDir, "not a directory");
		expect(await f.recoverMissedMessages()).toBe(false);
		await rm(storeDir, { force: true });
		await mkdir(storeDir, { recursive: true });
		expect(await f.recoverMissedMessages()).toBe(true);
		expect((await loadRecoveryCursors(path)).recoveredThrough.C1).toBe("1700000040.000001");
	} finally {
		f.socket.stop();
		f.recovery.stop();
	}
});

test("Slack first-contact DMs arriving together are all remembered for recovery", async () => {
	// ARCH-06: concurrent first loads must not overwrite each other's registration.
	const f = await fixture(undefined, { autoRecover: false });
	try {
		await Promise.all([
			f.handleEvent({ type: "message", channel: "D1", channel_type: "im", user: "U1", ts: "1700000000.1", text: "a" }),
			f.handleEvent({ type: "message", channel: "D2", channel_type: "im", user: "U2", ts: "1700000000.2", text: "b" }),
			f.handleEvent({ type: "message", channel: "D3", channel_type: "im", user: "U3", ts: "1700000000.3", text: "c" }),
		]);
		await f.ingress.drain();
		await flush();
		await f.recoverMissedMessages();
		expect(Object.keys((await loadRecoveryCursors(f.recoveryCursorPath)).knownDms).sort()).toEqual(["D1", "D2", "D3"]);
	} finally {
		f.socket.stop();
		f.recovery.stop();
	}
});

test("Slack drains queued edits before a reconnect starts recovery", async () => {
	// ARCH-15: a backfilled message must not overtake an edit made before the outage.
	const f = await fixture({ C1: { engagement: "open" } }, { autoRecover: false });
	try {
		f.api.history.C1 = [{ type: "message", user: "U1", ts: "1700000040.000001", text: "recovered" }];
		const disconnected = new Gateway();
		disconnected.failure = new Error("gateway connection closed");
		f.gateway.adoptClient(disconnected);
		f.gateway.sendEdit("C1:1700000001.000001", origin, "edited while down", engagement);
		await flush();
		expect(f.gateway.pendingEdits).toHaveLength(1);
		const order: string[] = [];
		const client = new Gateway();
		const request = client.request.bind(client);
		client.request = async <T>(verb: string, params?: unknown): Promise<T> => {
			order.push(`${verb}:${(params as { text?: string }).text ?? ""}`);
			if (verb === "chat.edit") await flush();
			return request<T>(verb, params);
		};
		f.gateway.onConnected = () => f.recovery.trigger();
		f.gateway.adoptClient(client);
		// The edit is slow on purpose; recovery may not start until it is acknowledged.
		while (f.gateway.pendingEdits.length > 0) await flush();
		expect(order).toEqual(["chat.edit:edited while down"]);
		for (let i = 0; i < 20 && !order.includes("chat.send:recovered"); i++) {
			await flush();
			await f.recovery.idle();
		}
		expect(order).toContain("chat.send:recovered");
		expect(order.indexOf("chat.edit:edited while down")).toBeGreaterThanOrEqual(0);
		expect(order.indexOf("chat.edit:edited while down")).toBeLessThan(order.indexOf("chat.send:recovered"));
	} finally {
		f.socket.stop();
		f.recovery.stop();
	}
});

test("Slack recovery drains an unengaged truncated thread across passes instead of re-walking its prefix", async () => {
	// G3-THREAD-CONTINUATION: a pending root carries its own cursor.
	const f = await fixture({ C1: { engagement: "open" } }, { autoRecover: false });
	try {
		f.client.engaged = false; // nobody engages: no participatedThreads entry ever appears
		const replies = Array.from({ length: 5 }, (_, i) => ({
			type: "message",
			user: "U1",
			ts: `1700000001.00000${i + 1}`,
			text: `reply ${i + 1}`,
		}));
		f.api.history.C1 = [{ type: "message", user: "U1", ts: "1700000001.000000", text: "root", reply_count: 5 }];
		f.api.conversationsReplies = async (
			_channel: string,
			_ts: string,
			options: { oldest?: string; cursor?: string; limit?: number } = {},
		) => {
			const after = replies.filter((r) => Number(r.ts) > Number(options.oldest ?? 0));
			const page = options.cursor === "p2" ? after.slice(2, 4) : after.slice(0, 2);
			const more = options.cursor === "p2" ? after.length > 4 : after.length > 2;
			return {
				messages: page,
				has_more: more,
				...(more ? { next_cursor: options.cursor === "p2" ? "p3" : "p2" } : {}),
			};
		};
		const sent = () =>
			f.client.requests.filter((r) => r.verb === "chat.send").map((r) => (r.params as { text: string }).text);
		expect(await f.recoverMissedMessages()).toBe(false);
		let cursors = await loadRecoveryCursors(f.recoveryCursorPath);
		expect(Object.keys(cursors.participatedThreads)).toEqual([]);
		expect(cursors.pendingThreads["C1:1700000001.000000"]?.through).toBe("1700000001.000004");
		expect(sent()).toEqual(["root", "reply 1", "reply 2", "reply 3", "reply 4"]);
		// The next pass resumes after reply 4, never re-sending 1-4.
		expect(await f.recoverMissedMessages()).toBe(true);
		cursors = await loadRecoveryCursors(f.recoveryCursorPath);
		expect(cursors.pendingThreads["C1:1700000001.000000"]).toBeUndefined();
		expect(sent()).toEqual(["root", "reply 1", "reply 2", "reply 3", "reply 4", "reply 5"]);
	} finally {
		f.socket.stop();
	}
});

test("Slack recovery gate times socket and gateway outages independently", async () => {
	// G4-OVERLAPPING-OUTAGES: a quick gateway reconnect must not erase a long socket outage.
	let clock = 1_700_000_100_000;
	const api = new Api();
	const gateway = new Gateway();
	const adapter = await startSlackAdapter(
		{
			botToken: "xoxb-test",
			appToken: "xapp-test",
			botTokenFile: "bot",
			appTokenFile: "app",
			configPath: "test",
			gatewaySocket: `/tmp/slack-missing-${crypto.randomUUID()}.sock`,
			channels: { C1: { engagement: "open" } },
		},
		{
			api,
			connectGateway: async () => {},
			recoveryCursorPath: join(
				tmpdir(),
				`slack-recovery-${crypto.randomUUID()}`,
				"adapters/slack/recovery-cursor.json",
			),
			now: () => clock,
			log: { log() {}, error() {} },
			socketFactory: () => {
				const socket = new Socket();
				queueMicrotask(() => socket.onopen?.({}));
				return socket;
			},
		},
	);
	try {
		adapter.gateway.onConnected = undefined;
		adapter.gateway.adoptClient(gateway);
		api.history.C1 = [];
		expect(await adapter.recoverMissedMessages()).toBe(true); // clean pass now
		const calls = () => api.historyCalls.length;
		const before = calls();
		// Socket drops at t+1s; gateway drops at t+2s and is back at t+3s; socket back at t+10s.
		clock += 1_000;
		adapter.links.disconnected("socket");
		clock += 1_000;
		adapter.links.disconnected("gateway");
		clock += 1_000;
		adapter.links.reconnected("gateway");
		await adapter.recovery.idle();
		// Gateway blip of 1s after a clean pass 3s ago: gated, no history reads.
		expect(calls()).toBe(before);
		clock += 7_000;
		adapter.links.reconnected("socket");
		await adapter.recovery.idle();
		// The socket was down 9s: that outage earns a pass even though the gateway blip did not.
		expect(calls()).toBeGreaterThan(before);
	} finally {
		adapter.socket.stop();
		adapter.recovery.stop();
	}
});

test("#710: recovery that finds messages the connected socket never delivered flags deaf events and restarts the socket once", async () => {
	let clock = 1_700_000_000_000;
	const f = await fixture({ C1: { engagement: "open" } }, { autoRecover: false, now: () => clock });
	try {
		f.sockets[0]!.onmessage?.({ data: JSON.stringify({ type: "hello" }) });
		expect(f.mode.connected).toBe(true);
		// One message arrives live; two later ones never reach the socket.
		f.sockets[0]!.onmessage?.({
			data: JSON.stringify({
				envelope_id: "env-live",
				type: "events_api",
				payload: { event_id: "ev-live", event: { ...inbound({ ts: "1700000010.000001", text: "live" }) } },
			}),
		});
		await f.ingress.drain();
		await flush();
		clock = 1_700_000_600_000;
		f.api.history.C1 = [
			{ type: "message", user: "U1", ts: "1700000300.000002", text: "missed two" },
			{ type: "message", user: "U1", ts: "1700000200.000001", text: "missed one" },
			{ type: "message", user: "U1", ts: "1700000010.000001", text: "live" },
		];
		expect(f.eventsSuspect()).toBeUndefined();
		expect(await f.recoverMissedMessages()).toBe(true);
		const sends = () =>
			f.client.requests
				.filter((request) => request.verb === "chat.send")
				.map((request) => (request.params as { text: string }).text);
		expect(sends()).toEqual(["live", "missed one", "missed two"]);
		const warnings = () => f.logs.filter((line) => line.startsWith("slack_events_possibly_disabled"));
		expect(warnings()).toHaveLength(1);
		expect(warnings()[0]).toContain("missed=2");
		expect(warnings()[0]).toContain("Event Subscriptions");
		expect(f.eventsSuspect()).toEqual({ since: 1_700_000_600_000, missed: 2 });
		// The socket is replaced through the ordinary reconnect path.
		expect(f.mode.connected).toBe(false);
		expect(f.logs).toContain("Slack socket disconnected: Slack events possibly disabled");
		// Nothing new: no second warning, no duplicate inbound.
		expect(await f.recoverMissedMessages()).toBe(true);
		expect(warnings()).toHaveLength(1);
		expect(sends()).toEqual(["live", "missed one", "missed two"]);
	} finally {
		f.socket.stop();
		f.recovery.stop();
	}
});

test("#710: recovered messages are not blamed on the socket when it was not yet greeted or the message is too fresh", async () => {
	let clock = 1_700_000_000_000;
	const f = await fixture({ C1: { engagement: "open" } }, { autoRecover: false, now: () => clock });
	try {
		clock = 1_700_000_600_000;
		f.api.history.C1 = [{ type: "message", user: "U1", ts: "1700000100.000001", text: "while not greeted" }];
		// No hello yet: an ordinary outage backfill.
		expect(await f.recoverMissedMessages()).toBe(true);
		f.sockets[0]!.onmessage?.({ data: JSON.stringify({ type: "hello" }) });
		clock = 1_700_000_700_000;
		// Posted 1 minute ago: may still be on its way.
		f.api.history.C1 = [{ type: "message", user: "U1", ts: "1700000640.000001", text: "fresh" }];
		expect(await f.recoverMissedMessages()).toBe(true);
		expect(f.logs.some((line) => line.startsWith("slack_events_possibly_disabled"))).toBe(false);
		expect(f.eventsSuspect()).toBeUndefined();
		expect(f.mode.connected).toBe(true);
	} finally {
		f.socket.stop();
		f.recovery.stop();
	}
});

test("#710: service_alive reports socket state, last envelope age and a deaf-events flag", () => {
	expect(slackHeartbeatDetails({ connected: true, connections: 3, lastEnvelopeAt: 1_000 }, undefined, 61_000)).toBe(
		"socket=connected connections=3 last_envelope_age=60s",
	);
	expect(
		slackHeartbeatDetails(
			{ connected: false, connections: 1, lastEnvelopeAt: undefined },
			{ since: Date.parse("2026-10-27T07:16:00.000Z"), missed: 4 },
			0,
		),
	).toBe(
		"socket=disconnected connections=1 last_envelope_age=never events_possibly_disabled_since=2026-10-27T07:16:00.000Z",
	);
});

test("#710: slash-command envelope after missed message still counts as a gap (Events API tracked separately)", async () => {
	let clock = 1_700_000_000_000;
	const f = await fixture({ C1: { engagement: "open" } }, { autoRecover: false, now: () => clock });
	try {
		// Socket connects and receives hello
		f.sockets[0]!.onmessage?.({ data: JSON.stringify({ type: "hello" }) });
		expect(f.mode.connected).toBe(true);

		// One message arrives live via events_api
		f.sockets[0]!.onmessage?.({
			data: JSON.stringify({
				envelope_id: "env-live",
				type: "events_api",
				payload: { event_id: "ev-live", event: { ...inbound({ ts: "1700000010.000001", text: "live" }) } },
			}),
		});
		await f.ingress.drain();
		await flush();

		// Advance time past grace period
		clock = 1_700_000_600_000;

		// Another message arrives but we never receive its events_api envelope
		// Instead, we receive a slash_command envelope (which should NOT update lastEnvelopeAt for deaf-socket detection)
		f.sockets[0]!.onmessage?.({
			data: JSON.stringify({
				envelope_id: "env-slash",
				type: "slash_commands",
				payload: { response_url: "https://hooks.slack.com/test", trigger_id: "test" },
			}),
		});
		await flush();

		// Set up history with a message that arrived after the socket connected but never via events_api
		f.api.history.C1 = [
			{ type: "message", user: "U1", ts: "1700000200.000001", text: "missed" },
			{ type: "message", user: "U1", ts: "1700000010.000001", text: "live" },
		];

		// Recovery should detect that the socket never delivered the message
		// even though a slash_command came in (which shouldn't count as proof of delivery)
		expect(f.eventsSuspect()).toBeUndefined();
		expect(await f.recoverMissedMessages()).toBe(true);

		const sends = () =>
			f.client.requests
				.filter((request) => request.verb === "chat.send")
				.map((request) => (request.params as { text: string }).text);

		expect(sends()).toEqual(["live", "missed"]);

		const warnings = () => f.logs.filter((line) => line.startsWith("slack_events_possibly_disabled"));
		expect(warnings()).toHaveLength(1);
		expect(warnings()[0]).toContain("missed=1");
		expect(f.eventsSuspect()).toBeDefined();
		expect(f.eventsSuspect()?.missed).toBe(1);
	} finally {
		f.socket.stop();
		f.recovery.stop();
	}
});

test("#710: messages within grace period are not blamed on deaf socket", async () => {
	let clock = 1_700_000_000_000;
	const f = await fixture({ C1: { engagement: "open" } }, { autoRecover: false, now: () => clock });
	try {
		// Socket connects but says hello (proves it's connected)
		f.sockets[0]!.onmessage?.({ data: JSON.stringify({ type: "hello" }) });
		expect(f.mode.connected).toBe(true);

		// Advance time to within grace period
		clock = 1_700_000_130_000;

		// A message is posted but never reaches the socket (within grace period, 60 seconds after posting)
		f.api.history.C1 = [{ type: "message", user: "U1", ts: "1700000070.000001", text: "fresh" }];

		// Recovery attempt within grace period should succeed but NOT flag as deaf
		expect(f.eventsSuspect()).toBeUndefined();
		const pass1 = await f.recoverMissedMessages();
		expect(pass1).toBe(true);

		const sends1 = () =>
			f.client.requests
				.filter((request) => request.verb === "chat.send")
				.map((request) => (request.params as { text: string }).text);

		// Message should be recovered
		expect(sends1()).toContain("fresh");

		// Should NOT flag as deaf (within grace period)
		const warnings1 = () => f.logs.filter((line) => line.startsWith("slack_events_possibly_disabled"));
		expect(warnings1()).toHaveLength(0);
		expect(f.eventsSuspect()).toBeUndefined();
	} finally {
		f.socket.stop();
		f.recovery.stop();
	}
});

test("#710: Event Subscriptions stay off after forced reconnect; suspect flag clears only when events_api arrives", async () => {
	let clock = 1_700_000_000_000;
	const f = await fixture({ C1: { engagement: "open" } }, { autoRecover: false, now: () => clock });
	try {
		// Socket connects and receives hello
		f.sockets[0]!.onmessage?.({ data: JSON.stringify({ type: "hello" }) });
		expect(f.mode.connected).toBe(true);

		// One message arrives live via events_api to set initial lastEnvelopeAt
		clock = 1_700_000_010_000;
		f.sockets[0]!.onmessage?.({
			data: JSON.stringify({
				envelope_id: "env-live-1",
				type: "events_api",
				payload: { event_id: "ev-live-1", event: { ...inbound({ ts: "1700000010.000001", text: "live" }) } },
			}),
		});
		await f.ingress.drain();
		await flush();

		// Advance time past grace period
		clock = 1_700_000_600_000;

		// Set up history with a message that arrived after the socket connected but never via events_api
		f.api.history.C1 = [
			{ type: "message", user: "U1", ts: "1700000200.000001", text: "missed" },
			{ type: "message", user: "U1", ts: "1700000010.000001", text: "live" },
		];

		// Recovery detects that the socket never delivered the message
		expect(f.eventsSuspect()).toBeUndefined();
		expect(await f.recoverMissedMessages()).toBe(true);
		expect(f.eventsSuspect()).toBeDefined();
		const suspectSince = f.eventsSuspect()!.since;
		// Verify suspect was set due to missed message
		expect(suspectSince).toBe(1_700_000_600_000);

		// Socket is disconnected and will reconnect asynchronously
		expect(f.mode.connected).toBe(false);

		// Set up history: next pass is empty (message was already sent in recovery)
		f.api.history.C1 = [];

		// An empty recovery pass should NOT clear the suspect flag
		expect(await f.recoverMissedMessages()).toBe(true);
		expect(f.eventsSuspect()).toBeDefined();
		expect(f.eventsSuspect()!.since).toBe(suspectSince);
	} finally {
		f.socket.stop();
		f.recovery.stop();
	}
});

test("Slack recovery states author trust: every author is classified, a failed lookup is unverified", async () => {
	const f = await fixture({ C1: { engagement: "open" } }, { autoRecover: false });
	try {
		const usersInfo = f.api.usersInfo.bind(f.api);
		f.api.usersInfo = async (id: string) => {
			if (id === "UGUEST") return { ...(await usersInfo(id)), is_restricted: true };
			if (id === "UFAIL") throw new Error("ratelimited");
			return await usersInfo(id);
		};
		f.api.history.C1 = [
			{ type: "message", user: "UFAIL", ts: "1700000050.000003", text: "unknown" },
			{ type: "message", user: "UGUEST", ts: "1700000050.000002", text: "guest" },
			{ type: "message", user: "U1", ts: "1700000040.000001", text: "member" },
		];
		expect(await f.recoverMissedMessages()).toBe(true);
		const trust = Object.fromEntries(
			f.client.requests
				.filter((request) => request.verb === "chat.send")
				.map((request) => {
					const params = request.params as { text: string; engagement: { trust?: string } };
					return [params.text, params.engagement.trust];
				}),
		);
		expect(trust).toEqual({ member: "member", guest: "guest", unknown: "unverified" });
	} finally {
		f.socket.stop();
		f.recovery.stop();
	}
});

test("Slack saves opted-in files only for messages the gateway would answer", async () => {
	const { rm } = await import("node:fs/promises");
	const inboundFilesDir = join(tmpdir(), `slack-files-${crypto.randomUUID()}`);
	let downloads = 0;
	const f = await fixture(
		{ C1: { engagement: "open" } },
		{
			autoRecover: false,
			inboundFilesDir,
			fileFetch: (async () => {
				downloads++;
				return new Response("hello");
			}) as unknown as typeof fetch,
		},
	);
	const file = {
		id: "F0000001",
		name: "notes.txt",
		mimetype: "text/plain",
		size: 5,
		url_private: "https://files.slack.com/notes.txt",
	};
	const saved = `[file saved · id F0000001 · ${join(inboundFilesDir, "F0000001", "notes.txt")}]`;
	try {
		f.client.engaged = false;
		await f.event({ ...inbound({ ts: "1700000001.000001", text: "ignored", files: [file] }) });
		expect(downloads).toBe(0);
		expect(chatSends(f.client).at(-1)?.text).not.toContain("file saved");

		f.client.engaged = true;
		await f.event({ ...inbound({ ts: "1700000003.000001", text: "read this", files: [file] }) });
		expect(downloads).toBe(1);
		expect(chatSends(f.client).at(-1)?.text).toEndWith(`\n${saved}`);

		f.api.history.C1 = [
			{ type: "message", user: "U1", ts: "1700000040.000001", text: "while you were away", files: [file] },
		];
		expect(await f.recoverMissedMessages()).toBe(true);
		expect(chatSends(f.client).at(-1)?.text).toStartWith("while you were away");
		expect(chatSends(f.client).at(-1)?.text).toEndWith(saved);
	} finally {
		f.socket.stop();
		await rm(inboundFilesDir, { recursive: true, force: true });
	}
});

test("Slack removes newly saved files when the authoritative send declines admission", async () => {
	const { readdir, rm } = await import("node:fs/promises");
	const inboundFilesDir = join(tmpdir(), `slack-files-declined-${crypto.randomUUID()}`);
	let downloads = 0;
	let engaged = true;
	const f = await fixture(
		{ C1: { engagement: "open" } },
		{
			autoRecover: false,
			inboundFilesDir,
			fileFetch: (async () => {
				downloads++;
				return new Response("hello");
			}) as unknown as typeof fetch,
		},
	);
	f.client.request = (async <T>(verb: string, params?: unknown): Promise<T> => {
		f.client.requests.push({ verb, params });
		if (verb === "chat.send") return { engaged, turnId: engaged ? "turn" : null } as T;
		return { engaged: true, turnId: "turn" } as T;
	}) as typeof f.client.request;
	const first = {
		id: "F0000001",
		name: "one.txt",
		mimetype: "text/plain",
		size: 5,
		url_private: "https://files.slack.com/one.txt",
	};
	const second = {
		id: "F0000002",
		name: "two.txt",
		mimetype: "text/plain",
		size: 5,
		url_private: "https://files.slack.com/two.txt",
	};
	try {
		await f.event({ ...inbound({ ts: "1700000100.000001", text: "keep", files: [first] }) });
		await flush();
		expect(await readdir(join(inboundFilesDir, "F0000001"))).toEqual(["one.txt"]);

		engaged = false;
		await f.event({ ...inbound({ ts: "1700000101.000001", text: "reuse", files: [first] }) });
		await flush();
		expect(downloads).toBe(1);
		expect(await readdir(join(inboundFilesDir, "F0000001"))).toEqual(["one.txt"]);

		await f.event({ ...inbound({ ts: "1700000102.000001", text: "declined", files: [second] }) });
		await flush();
		expect(downloads).toBe(2);
		expect(await readdir(inboundFilesDir)).toEqual(["F0000001"]);
	} finally {
		f.socket.stop();
		await rm(inboundFilesDir, { recursive: true, force: true });
	}
});
