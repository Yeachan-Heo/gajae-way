import { expect, spyOn, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ProtocolError } from "@gajae-gateway/protocol";
import { GajaewayClient } from "@gajae-gateway/sdk";
import {
	describeTelegramCallback,
	type GatewayClientLike,
	ReconnectingGateway,
	TelegramAdapter,
	TelegramBotApi,
	type TelegramCallbackQuery,
} from "../src/main";
import { TelegramAdapterState } from "../src/state";

test("asks Telegram for callback_query updates while keeping plain messages and reactions", async () => {
	const bodies: Array<Record<string, unknown>> = [];
	const bot = new TelegramBotApi("not-a-real-token", async (_url, init) => {
		bodies.push(JSON.parse(String(init?.body)));
		return Response.json({ ok: true, result: [] });
	});
	await bot.getUpdates(12);
	expect(bodies[0]).toEqual({
		timeout: 30,
		allowed_updates: ["message", "message_reaction", "callback_query"],
		offset: 12,
	});
});

test("describes a callback_query on a bot message", () => {
	const callback = describeTelegramCallback(callbackUpdate(555, "approve:light"), "900");
	expect(callback).toEqual({
		sourceEventId: "callback_1",
		origin: { platform: "telegram", kind: "dm", conversationId: "22", peerId: "44" },
		targetMessageId: "22:555",
		data: "approve:light",
		engagement: { mentioned: false, group: false, authorId: "44", authorName: "caller" },
	});
});

test("ignores callback_query from the bot itself", () => {
	const callback = describeTelegramCallback(
		{ ...callbackUpdate(555, "approve:light"), from: { id: 900, username: "agent" } },
		"900",
	);
	expect(callback).toBeUndefined();
});

test("ignores callback_query without data", () => {
	const callback = describeTelegramCallback(
		{ ...callbackUpdate(555, ""), from: { id: 44, username: "caller" } },
		"900",
	);
	expect(callback).toBeUndefined();
});

test("ignores callback_query on a message the bot did not send (no message in update)", () => {
	const callback = describeTelegramCallback(
		{
			id: "callback_1",
			from: { id: 44, username: "caller" },
			chat_instance: "-9999999999999",
			data: "approve:light",
		},
		"900",
	);
	expect(callback).toBeUndefined();
});

test("handleUpdate reports a callback_query as engagement and answers it immediately", async () => {
	const home = await temporaryHome();
	try {
		const state = await TelegramAdapterState.load(home);
		const adapter = new TelegramAdapter(
			state,
			"agent",
			"900",
			{ chats: { "22": { engagement: "open" } } },
			{ save: async () => Promise.reject(new Error("callback never carries an attachment")) },
		);
		const answered: Array<{ callbackQueryId: string; text?: string }> = [];
		const bot = {
			answerCallbackQuery: async (callbackQueryId: string, text?: string) =>
				void answered.push({ callbackQueryId, text }),
		};
		const requests: Array<{ verb: string; params: unknown }> = [];
		const accepted = await adapter.handleUpdate(
			mockGateway(requests),
			{
				update_id: 5,
				callback_query: callbackUpdate(555, "approve:light"),
			} as any,
			bot as any,
		);
		expect(accepted).toBe(true);
		expect(requests.map((request) => request.verb)).toEqual(["engagement.callback"]);
		expect(requests[0]?.params).toEqual({
			sourceEventId: "callback_1",
			origin: { platform: "telegram", kind: "dm", conversationId: "22", peerId: "44" },
			targetMessageId: "22:555",
			data: "approve:light",
			engagement: { mentioned: false, group: false, authorId: "44", authorName: "caller" },
		});
		expect(answered.length).toBe(1);
		expect(answered[0]?.callbackQueryId).toBe("callback_1");
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test.each(["invalid_params", "unauthorized"] as const)("answerCallbackQuery consumes %s", async (code) => {
	const home = await temporaryHome();
	try {
		const state = await TelegramAdapterState.load(home);
		const adapter = new TelegramAdapter(
			state,
			"agent",
			"900",
			{ chats: { "22": { engagement: "open" } } },
			{ save: async () => Promise.reject(new Error("callback never carries an attachment")) },
		);
		const answered: Array<{ callbackQueryId: string }> = [];
		const bot = {
			answerCallbackQuery: async (callbackQueryId: string) => void answered.push({ callbackQueryId }),
		};
		const failingGateway: GatewayClientLike = {
			request: async () => {
				throw new ProtocolError(code, "gateway rejected the engagement");
			},
			onChatMessage: () => () => {},
		};
		const accepted = await adapter.handleUpdate(
			failingGateway,
			{
				update_id: 5,
				callback_query: callbackUpdate(555, "approve:light"),
			} as any,
			bot as any,
		);
		expect(accepted).toBe(true);
		expect(answered.length).toBe(1);
		expect(answered[0]?.callbackQueryId).toBe("callback_1");
		const reloaded = await TelegramAdapterState.load(home);
		expect(reloaded.updateId).toBe(5);
		expect(reloaded.lastRejection).toEqual({ updateId: 5, verb: "engagement.callback", code });
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("callback denial keeps the gateway connected for the next request", async () => {
	const home = await temporaryHome();
	const denial = new ProtocolError("unauthorized", "not the owner");
	const client = {
		...mockGateway([]),
		request: async (verb: string) => {
			if (verb === "engagement.callback") throw denial;
			return "ok";
		},
	};
	const connect = spyOn(GajaewayClient, "connectSocket").mockResolvedValue(client as unknown as GajaewayClient);
	try {
		const gateway = new ReconnectingGateway(
			"unused",
			new TelegramBotApi("unused"),
			await TelegramAdapterState.load(home),
		);
		// Keep background timers out of this request-path test.
		const lifecycle = gateway as unknown as { monitor(): void; scheduleReconnect(): void };
		spyOn(lifecycle, "monitor").mockImplementation(() => {});
		const reconnect = spyOn(lifecycle, "scheduleReconnect").mockImplementation(() => {});
		await gateway.connect();
		await expect(gateway.request("engagement.callback")).rejects.toBe(denial);
		expect(reconnect).not.toHaveBeenCalled();
		expect(await gateway.request<string>("gateway.status")).toBe("ok");
	} finally {
		connect.mockRestore();
		await rm(home, { recursive: true, force: true });
	}
});

test("transient callback failure still acknowledges Telegram and leaves the update retryable", async () => {
	const home = await temporaryHome();
	try {
		const state = await TelegramAdapterState.load(home);
		const adapter = new TelegramAdapter(
			state,
			"agent",
			"900",
			{ chats: { "22": { engagement: "open" } } },
			{
				save: async () => Promise.reject(new Error("unexpected attachment")),
			},
		);
		const failure = new Error("offline");
		const update = { update_id: 5, callback_query: callbackUpdate(555, "approve:light") };
		const answered: string[] = [];
		const bot = { answerCallbackQuery: async (id: string) => void answered.push(id) };
		await expect(
			adapter.handleUpdate(
				{
					request: async () => {
						throw failure;
					},
				},
				update,
				bot,
			),
		).rejects.toBe(failure);
		expect(answered).toEqual(["callback_1"]);
		expect(state.updateId).toBeUndefined();
		expect(state.lastRejection).toBeUndefined();
		expect(await adapter.handleUpdate(mockGateway([]), update, bot)).toBe(true);
		expect(state.updateId).toBe(5);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("answerCallbackQuery failure does not block polling", async () => {
	const home = await temporaryHome();
	try {
		const state = await TelegramAdapterState.load(home);
		const adapter = new TelegramAdapter(
			state,
			"agent",
			"900",
			{ chats: { "22": { engagement: "open" } } },
			{ save: async () => Promise.reject(new Error("callback never carries an attachment")) },
		);
		const answered: Array<{ callbackQueryId: string }> = [];
		const bot = {
			answerCallbackQuery: async (callbackQueryId: string) => {
				answered.push({ callbackQueryId });
				throw new Error("network error");
			},
		};
		const requests: Array<{ verb: string; params: unknown }> = [];
		const accepted = await adapter.handleUpdate(
			mockGateway(requests),
			{
				update_id: 5,
				callback_query: callbackUpdate(555, "approve:light"),
			} as any,
			bot as any,
		);
		expect(accepted).toBe(true);
		expect(answered.length).toBe(1);
		expect(requests.length).toBe(1);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("callback from user outside allowlist is answered but not forwarded to gateway", async () => {
	const home = await temporaryHome();
	try {
		const state = await TelegramAdapterState.load(home);
		const adapter = new TelegramAdapter(
			state,
			"agent",
			"900",
			{ chats: {} },
			{ save: async () => Promise.reject(new Error("callback never carries an attachment")) },
		);
		const answered: Array<{ callbackQueryId: string }> = [];
		const bot = {
			answerCallbackQuery: async (callbackQueryId: string) => void answered.push({ callbackQueryId }),
		};
		const requests: Array<{ verb: string; params: unknown }> = [];
		const accepted = await adapter.handleUpdate(
			mockGateway(requests),
			{
				update_id: 5,
				callback_query: callbackUpdate(555, "approve:light"),
			} as any,
			bot as any,
		);
		expect(accepted).toBe(true);
		expect(requests.length).toBe(0);
		expect(answered.length).toBe(1);
		expect(answered[0]?.callbackQueryId).toBe("callback_1");
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("duplicate callback_query update_id is not redelivered", async () => {
	const home = await temporaryHome();
	try {
		const state = await TelegramAdapterState.load(home);
		const adapter = new TelegramAdapter(
			state,
			"agent",
			"900",
			{ chats: { "22": { engagement: "open" } } },
			{ save: async () => Promise.reject(new Error("callback never carries an attachment")) },
		);
		const answered: Array<{ callbackQueryId: string }> = [];
		const bot = {
			answerCallbackQuery: async (callbackQueryId: string) => void answered.push({ callbackQueryId }),
		};
		const requests: Array<{ verb: string; params: unknown }> = [];
		const gateway = mockGateway(requests);

		const firstUpdate = { update_id: 5, callback_query: callbackUpdate(555, "approve:light") } as any;
		const accepted1 = await adapter.handleUpdate(gateway, firstUpdate, bot as any);
		expect(accepted1).toBe(true);
		expect(requests.length).toBe(1);
		expect(answered.length).toBe(1);

		const secondUpdate = { update_id: 5, callback_query: callbackUpdate(556, "approve:deep") } as any;
		const accepted2 = await adapter.handleUpdate(gateway, secondUpdate, bot as any);
		expect(accepted2).toBe(false);
		expect(requests.length).toBe(1);
		expect(answered.length).toBe(1);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("callback in a forum topic preserves the topic origin", async () => {
	const callback = describeTelegramCallback(
		{
			id: "callback_1",
			from: { id: 44, username: "caller" },
			chat_instance: "-9999999999999",
			message: {
				message_id: 555,
				date: Math.floor(Date.now() / 1000),
				chat: { id: -100123, type: "supergroup" },
				is_topic_message: true,
				message_thread_id: 789,
			},
			data: "approve:light",
		},
		"900",
	);
	expect(callback).toEqual({
		sourceEventId: "callback_1",
		origin: {
			platform: "telegram",
			kind: "topic",
			conversationId: "-100123.789",
			parentId: "-100123",
		},
		targetMessageId: "-100123:555",
		data: "approve:light",
		engagement: { mentioned: false, group: true, authorId: "44", authorName: "caller" },
	});
});

test("routes a channel callback through the configured chat gate and gateway", async () => {
	const home = await temporaryHome();
	try {
		const state = await TelegramAdapterState.load(home);
		const adapter = new TelegramAdapter(
			state,
			"agent",
			"900",
			{ chats: { "-100123": { engagement: "open" } } },
			{ save: async () => Promise.reject(new Error("callback never carries an attachment")) },
		);
		const answered: string[] = [];
		const bot = { answerCallbackQuery: async (id: string) => void answered.push(id) };
		const requests: Array<{ verb: string; params: unknown }> = [];
		const update = {
			update_id: 7,
			callback_query: {
				...callbackUpdate(555, "approve:light"),
				message: {
					message_id: 555,
					date: Math.floor(Date.now() / 1000),
					chat: { id: -100123, type: "channel" },
				},
			},
		} as any;
		expect(await adapter.handleUpdate(mockGateway(requests), update, bot)).toBe(true);
		expect(answered).toEqual(["callback_1"]);
		expect(requests).toEqual([
			{
				verb: "engagement.callback",
				params: {
					sourceEventId: "callback_1",
					origin: { platform: "telegram", kind: "channel", conversationId: "-100123" },
					targetMessageId: "-100123:555",
					data: "approve:light",
					engagement: { mentioned: false, group: true, authorId: "44", authorName: "caller" },
				},
			},
		]);
		expect(state.updateId).toBe(7);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("acknowledges and consumes a channel callback when its chat gate is closed", async () => {
	const home = await temporaryHome();
	try {
		const state = await TelegramAdapterState.load(home);
		const adapter = new TelegramAdapter(
			state,
			"agent",
			"900",
			{ chats: {} },
			{ save: async () => Promise.reject(new Error("callback never carries an attachment")) },
		);
		const answered: string[] = [];
		const bot = { answerCallbackQuery: async (id: string) => void answered.push(id) };
		const requests: Array<{ verb: string; params: unknown }> = [];
		const update = {
			update_id: 7,
			callback_query: {
				...callbackUpdate(555, "approve:light"),
				message: {
					message_id: 555,
					date: Math.floor(Date.now() / 1000),
					chat: { id: -100123, type: "channel" },
				},
			},
		} as any;
		expect(await adapter.handleUpdate(mockGateway(requests), update, bot)).toBe(true);
		expect(answered).toEqual(["callback_1"]);
		expect(requests).toHaveLength(0);
		expect(state.updateId).toBe(7);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test.each([
	["missing data", { ...callbackUpdate(555, ""), id: "callback_no_data" }],
	["no message", { id: "callback_no_message", from: { id: 44 }, chat_instance: "x", data: "approve" }],
	["bot-authored callback", { ...callbackUpdate(555, "approve:light"), id: "callback_bot", from: { id: 900 } }],
])("acknowledges every unrouteable callback before filtering: %s", async (_label, callbackQuery) => {
	const home = await temporaryHome();
	try {
		const state = await TelegramAdapterState.load(home);
		const adapter = new TelegramAdapter(
			state,
			"agent",
			"900",
			{ chats: { "22": { engagement: "open" } } },
			{ save: async () => Promise.reject(new Error("callback never carries an attachment")) },
		);
		const answered: string[] = [];
		const bot = { answerCallbackQuery: async (id: string) => void answered.push(id) };
		const requests: Array<{ verb: string; params: unknown }> = [];
		expect(
			await adapter.handleUpdate(mockGateway(requests), { update_id: 8, callback_query: callbackQuery } as any, bot),
		).toBe(true);
		expect(answered).toEqual([callbackQuery.id]);
		expect(requests).toHaveLength(0);
		expect(state.updateId).toBe(8);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test.each([
	["ordinary group", { id: -100123, type: "group" }],
	["non-forum supergroup", { id: -100123, type: "supergroup", is_forum: false }],
	["supergroup without forum flag", { id: -100123, type: "supergroup" }],
] as const)("routes an inaccessible callback from a %s by chat/message_id", (_label, chat) => {
	const callback = describeTelegramCallback(
		{
			...callbackUpdate(555, "approve:light"),
			message: { message_id: 555, date: 0, chat },
		},
		"900",
	);
	expect(callback).toEqual({
		sourceEventId: "callback_1",
		origin: { platform: "telegram", kind: "channel", conversationId: "-100123" },
		targetMessageId: "-100123:555",
		data: "approve:light",
		engagement: { mentioned: false, group: true, authorId: "44", authorName: "caller" },
	});
});

test("rejects inaccessible forum callbacks and ambiguous topic metadata", () => {
	expect(
		describeTelegramCallback(
			{
				...callbackUpdate(555, "approve:light"),
				message: {
					message_id: 555,
					date: 0,
					chat: { id: -100123, type: "supergroup", is_forum: true },
				},
			},
			"900",
		),
	).toBeUndefined();
	expect(
		describeTelegramCallback(
			{
				...callbackUpdate(555, "approve:light"),
				message: {
					message_id: 555,
					date: 0,
					chat: { id: -100123, type: "supergroup", is_forum: true },
					is_topic_message: true,
					message_thread_id: 789,
				},
			},
			"900",
		),
	).toBeUndefined();
	expect(
		describeTelegramCallback(
			{
				...callbackUpdate(555, "approve:light"),
				message: {
					message_id: 555,
					date: Math.floor(Date.now() / 1000),
					chat: { id: -100123, type: "supergroup", is_forum: true },
				},
			},
			"900",
		),
	).toBeUndefined();
	expect(
		describeTelegramCallback(
			{
				...callbackUpdate(555, "approve:light"),
				message: {
					message_id: 555,
					date: Math.floor(Date.now() / 1000),
					chat: { id: -100123, type: "supergroup" },
					is_topic_message: true,
				},
			},
			"900",
		),
	).toBeUndefined();
});

test("routes an inaccessible callback from a non-forum group instead of consuming it", async () => {
	const home = await temporaryHome();
	try {
		const state = await TelegramAdapterState.load(home);
		const adapter = new TelegramAdapter(
			state,
			"agent",
			"900",
			{ chats: { "-100123": { engagement: "open" } } },
			{ save: async () => Promise.reject(new Error("callback never carries an attachment")) },
		);
		const answered: string[] = [];
		const bot = { answerCallbackQuery: async (id: string) => void answered.push(id) };
		const requests: Array<{ verb: string; params: unknown }> = [];
		const inaccessible = {
			...callbackUpdate(555, "approve:light"),
			message: {
				message_id: 555,
				date: 0,
				chat: { id: -100123, type: "supergroup", is_forum: false },
			},
		};
		expect(
			await adapter.handleUpdate(mockGateway(requests), { update_id: 9, callback_query: inaccessible } as any, bot),
		).toBe(true);
		expect(answered).toEqual(["callback_1"]);
		expect(requests).toEqual([
			{
				verb: "engagement.callback",
				params: {
					sourceEventId: "callback_1",
					origin: { platform: "telegram", kind: "channel", conversationId: "-100123" },
					targetMessageId: "-100123:555",
					data: "approve:light",
					engagement: { mentioned: false, group: true, authorId: "44", authorName: "caller" },
				},
			},
		]);
		expect(state.updateId).toBe(9);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("acknowledges and consumes an inaccessible forum callback as ambiguous", async () => {
	const home = await temporaryHome();
	try {
		const state = await TelegramAdapterState.load(home);
		const adapter = new TelegramAdapter(
			state,
			"agent",
			"900",
			{ chats: { "-100123": { engagement: "open" } } },
			{ save: async () => Promise.reject(new Error("callback never carries an attachment")) },
		);
		const answered: string[] = [];
		const bot = { answerCallbackQuery: async (id: string) => void answered.push(id) };
		const requests: Array<{ verb: string; params: unknown }> = [];
		const inaccessibleForum = {
			...callbackUpdate(555, "approve:light"),
			message: {
				message_id: 555,
				date: 0,
				chat: { id: -100123, type: "supergroup", is_forum: true },
			},
		};
		expect(
			await adapter.handleUpdate(
				mockGateway(requests),
				{ update_id: 9, callback_query: inaccessibleForum } as any,
				bot,
			),
		).toBe(true);
		expect(answered).toEqual(["callback_1"]);
		expect(requests).toHaveLength(0);
		expect(state.updateId).toBe(9);
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

function callbackUpdate(messageId: number, data: string): TelegramCallbackQuery {
	return {
		id: "callback_1",
		from: { id: 44, username: "caller" },
		chat_instance: "-9999999999999",
		message: {
			message_id: messageId,
			date: Math.floor(Date.now() / 1000),
			chat: { id: 22, type: "private" },
		},
		data,
	};
}

async function temporaryHome(): Promise<string> {
	return mkdtemp(join(tmpdir(), "gajaeway-telegram-callback-"));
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
